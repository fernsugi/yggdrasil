//! Turns an e-mail file (RFC 5322, `.eml`) into a raw event.

use chrono::{DateTime, SecondsFormat, Utc};
use mail_parser::{HeaderName, Message, MessageParser, MessagePart, PartFlags, PartKind};
use ygg_core::event::{EventKind, MAX_EVENT_BYTES, MAX_ID_BYTES, MAX_PEOPLE};
use ygg_core::ids::sha256_hex;
use ygg_core::{Error, Result};

use crate::sandbox::RawEvent;

/// What stands in the text in place of an address of the sender or a receiver.
const HIDDEN: &str = "[address]";

/// Read an e-mail. The id is the Message-ID, or the hash of the file when
/// there is none, so the same e-mail always gives the same id. A Message-ID
/// with the address of a person becomes its hash. `fallback` is the time
/// when the e-mail has no good date.
///
/// The people are the addresses of From, To and Cc in lower case. The
/// caller maps them to person ids. The same addresses are taken out of the
/// subject and the text (a reply often quotes them).
pub fn read(bytes: &[u8], fallback: DateTime<Utc>) -> Result<RawEvent> {
    // The parser has limits for the parts, for the messages inside of messages
    // and for the headers, so a small file cannot fill the memory or the stack.
    let message = MessageParser::default()
        .parse(bytes)
        .filter(|m| !m.headers().is_empty())
        .ok_or_else(|| Error::invalid("this is not an e-mail"))?;
    if message
        .root_part()
        .flags()
        .contains(PartFlags::HEADER_LIMIT)
    {
        // An address that is not read could not be taken out of the text.
        return Err(Error::invalid("the e-mail has too many headers"));
    }
    let people = addresses(&message)?;
    let id = message
        .message_id()
        .map(str::trim)
        .filter(|id| {
            !id.is_empty() && id.len() <= MAX_ID_BYTES && !id.chars().any(char::is_control)
        })
        .map_or_else(
            || sha256_hex(bytes),
            // The id is on record in many places. It must not name a person.
            |id| match hide(id, &people) == id {
                true => id.to_string(),
                false => sha256_hex(id),
            },
        );
    let time = message
        .date()
        .filter(|d| d.is_valid())
        .and_then(|d| DateTime::from_timestamp(d.to_timestamp(), 0))
        .unwrap_or(fallback);
    let content = text(&message);
    if content.len() > MAX_EVENT_BYTES {
        return Err(Error::invalid(format!(
            "the text is larger than {MAX_EVENT_BYTES} bytes"
        )));
    }
    let content = hide(&content, &people);
    if content.trim().is_empty() {
        return Err(Error::invalid("the e-mail has no text"));
    }
    let title = message
        .subject()
        .map(|s| hide(s.trim(), &people))
        .filter(|s| !s.is_empty());
    Ok(RawEvent {
        kind: EventKind::Email,
        id,
        time: time.to_rfc3339_opts(SecondsFormat::Secs, true),
        people,
        lang: None,
        team: None,
        title,
        content,
        links: Vec::new(),
    })
}

/// The body as text: the plain parts, or the HTML part when the e-mail has
/// no plain one. (`text_body` gives the HTML part in that case.)
fn text(message: &Message) -> String {
    let out = join(message.text_body());
    if !out.trim().is_empty() {
        return out;
    }
    // Some senders add an empty plain part to an HTML e-mail.
    join(message.html_body().filter(is_html))
}

fn is_html(part: &MessagePart) -> bool {
    matches!(part.kind(), PartKind::Html)
}

fn join<'m>(parts: impl Iterator<Item = MessagePart<'m>>) -> String {
    let texts = parts.filter_map(|part| {
        let text = part.text()?;
        Some(match is_html(&part) {
            true => plain(&text),
            false => text.trim_end().to_string(),
        })
    });
    texts.collect::<Vec<_>>().join("\n\n")
}

/// HTML as plain text.
fn plain(html: &str) -> String {
    let text = mail_parser::decoders::html::html_to_text(html);
    // Nested blocks end together: keep one empty line at most.
    let mut out = String::with_capacity(text.len());
    let mut empty = 0;
    for line in text.lines().map(str::trim_end) {
        empty = if line.is_empty() { empty + 1 } else { 0 };
        if empty < 2 {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.trim().to_string()
}

fn addresses(message: &Message) -> Result<Vec<String>> {
    let mut out: Vec<String> = Vec::new();
    for name in [HeaderName::From, HeaderName::To, HeaderName::Cc] {
        for header in message.headers().all(name) {
            let list = header.value().as_address();
            let mailboxes = list.iter().flat_map(|l| l.mailboxes());
            for address in mailboxes.filter_map(|m| m.address()) {
                let address = address.trim().to_lowercase();
                if !address.is_empty() && !out.contains(&address) {
                    out.push(address);
                }
                if out.len() > MAX_PEOPLE {
                    return Err(Error::invalid(format!(
                        "the e-mail has more than {MAX_PEOPLE} people"
                    )));
                }
            }
        }
    }
    Ok(out)
}

/// A letter without its case.
fn fold(c: char) -> impl Iterator<Item = char> {
    // Greek has a second small sigma for the end of a word.
    let c = if c == 'ς' { 'σ' } else { c };
    c.to_lowercase()
}

/// Replace addresses in a text. The case of the letters does not matter.
fn hide(text: &str, addresses: &[String]) -> String {
    // The small letters, and for each of their bytes the place of the
    // letter in the text. A small letter can have another length.
    let mut small = String::with_capacity(text.len());
    let mut places: Vec<(usize, usize)> = Vec::with_capacity(text.len());
    for (at, c) in text.char_indices() {
        for l in fold(c) {
            small.push(l);
            places.resize(small.len(), (at, at + c.len_utf8()));
        }
    }
    let mut found: Vec<(usize, usize)> = Vec::new();
    for address in addresses.iter().filter(|a| a.contains('@')) {
        let address: String = address.chars().flat_map(fold).collect();
        for (at, _) in small.match_indices(&address) {
            found.push((places[at].0, places[at + address.len() - 1].1));
        }
    }
    found.sort_unstable();
    let mut out = String::with_capacity(text.len());
    let mut from = 0;
    for (start, end) in found {
        if start >= from {
            out.push_str(&text[from..start]);
            out.push_str(HIDDEN);
        }
        // One address can be a part of another one.
        from = from.max(end);
    }
    out.push_str(&text[from..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mail(headers: &str, body: &[u8]) -> Vec<u8> {
        let mut out = headers.trim_start().replace('\n', "\r\n").into_bytes();
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(body);
        out
    }

    fn now() -> DateTime<Utc> {
        "2026-12-10T09:00:00Z".parse().unwrap()
    }

    fn b64(bytes: &[u8]) -> String {
        const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for c in bytes.chunks(3) {
            let n = c.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - c.len()));
            for i in 0..4 {
                if i <= c.len() {
                    out.push(T[(n >> (18 - 6 * i) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    fn qp(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("={b:02X}")).collect()
    }

    #[test]
    fn addresses_are_found_in_every_case_and_in_the_id() {
        // The first letters of these names have no ASCII form.
        let raw = mail(
            "
From: Ölçer.Σ@Example.com
To: a@b.example, xa@b.example, a@b.example.org
Message-ID: <2026.xa@b.example-7@mail.example>
Subject: from ölÇer.ς@example.com
",
            "İ ÖLÇER.Σ@EXAMPLE.COM, XA@B.EXAMPLE and A@b.Example.Org or a@b.examplea@b.example é"
                .as_bytes(),
        );
        let e = read(&raw, now()).unwrap();
        assert_eq!(e.title.as_deref(), Some("from [address]"));
        assert_eq!(
            e.content,
            "İ [address], [address] and [address] or [address][address] é"
        );
        // The id says nothing about the people, and it stays the same.
        assert_eq!(e.id, sha256_hex("2026.xa@b.example-7@mail.example"));
    }

    #[test]
    fn plain_text_with_people_and_time() {
        let raw = mail(
            "
From: Sam Example <Sam@Example.com>
To: Team: lee@example.com, kim@example.com;
Cc: \"Example, Lee\" <LEE@example.com>, ops@example.org
Message-ID: <abc-1@example.com>
Date: Tue, 8 Dec 2026 10:30:00 +0900
Subject: Timeout (was: sam@example.com)
",
            b"We agreed on 10 seconds.\r\n\r\nOn Monday Sam <SAM@example.com> wrote:\r\n> Hello\r\n",
        );
        let e = read(&raw, now()).unwrap();
        assert_eq!(e.kind, EventKind::Email);
        assert_eq!(e.id, "abc-1@example.com");
        assert_eq!(e.time, "2026-12-08T01:30:00Z");
        assert_eq!(
            e.people,
            [
                "sam@example.com",
                "lee@example.com",
                "kim@example.com",
                "ops@example.org"
            ]
        );
        assert_eq!(e.title.as_deref(), Some("Timeout (was: [address])"));
        assert!(e.content.starts_with("We agreed on 10 seconds."));
        assert!(e.content.contains("On Monday Sam <[address]> wrote:"));
    }

    #[test]
    fn charsets_and_encodings() {
        // The subject and the text in the charset, both ways to encode them.
        let cases = [
            ("utf-8", "決定事項", "タイムアウトは10秒にします。"),
            ("utf-8", "القرار", "اتفقنا على عشر ثوان."),
            ("shift_jis", "決定事項", "タイムアウトは10秒にします。"),
            ("euc-kr", "결정", "제한 시간은 10초로 합니다."),
            ("gb18030", "决定", "超时设为十秒。"),
            ("windows-1251", "Решение", "Мы выбрали десять секунд."),
            (
                "iso-8859-1",
                "Décision",
                "Le délai est fixé à dix secondes.",
            ),
        ];
        for (charset, subject, body) in cases {
            let encoding = encoding_rs::Encoding::for_label(charset.as_bytes()).unwrap();
            let bytes = |s: &str| {
                let (out, _, lost) = encoding.encode(s);
                assert!(!lost, "{charset}");
                out.into_owned()
            };
            let (subject_bytes, body_bytes) = (bytes(subject), bytes(body));
            for way in ["base64", "quoted-printable", "8bit"] {
                let (word, text) = match way {
                    "base64" => (
                        format!("=?{charset}?B?{}?=", b64(&subject_bytes)),
                        b64(&body_bytes).into_bytes(),
                    ),
                    "quoted-printable" => (
                        format!("=?{charset}?Q?{}?=", qp(&subject_bytes)),
                        qp(&body_bytes).into_bytes(),
                    ),
                    _ => (
                        format!("=?{charset}?B?{}?=", b64(&subject_bytes)),
                        body_bytes.clone(),
                    ),
                };
                let headers = format!(
                    "From: a@example.com\nSubject: {word}\nContent-Type: text/plain; charset={charset}\nContent-Transfer-Encoding: {way}\n"
                );
                let e = read(&mail(&headers, &text), now()).unwrap();
                assert_eq!(e.title.as_deref(), Some(subject), "{charset} {way}");
                assert_eq!(e.content.trim(), body, "{charset} {way}");
            }
        }
    }

    #[test]
    fn iso_2022_jp_mail() {
        let mut body = b"\x1b$B7hDj\x1b(B 10\r\n".to_vec();
        body.extend_from_slice(b"ok");
        let headers = "From: a@example.com\nSubject: =?ISO-2022-JP?B?GyRCN2hEahsoQg==?=\nContent-Type: text/plain; charset=ISO-2022-JP\nContent-Transfer-Encoding: 7bit\n";
        let e = read(&mail(headers, &body), now()).unwrap();
        assert_eq!(e.title.as_deref(), Some("決定"));
        assert!(e.content.starts_with("決定 10"), "{:?}", e.content);
    }

    #[test]
    fn plain_part_before_html_and_html_alone() {
        let html = "<html><head><title>no</title><style>p{color:red}</style></head><body><div>Wir nehmen <b>PostgreSQL</b>.</div><div>Gr&uuml;&szlig;e</div><ul><li>eins</li><li>zwei</li></ul><table><tr><td>a</td><td>b</td></tr></table><script>no()</script></body></html>";
        let both = format!(
            "--x\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nThe plain part.\r\n--x\r\nContent-Type: text/html; charset=utf-8\r\n\r\n{html}\r\n--x\r\nContent-Type: text/plain\r\nContent-Disposition: attachment; filename=\"a.txt\"\r\n\r\nattached\r\n--x--\r\n"
        );
        let headers = "From: a@example.com\nMIME-Version: 1.0\nContent-Type: multipart/alternative; boundary=x\n";
        let e = read(&mail(headers, both.as_bytes()), now()).unwrap();
        assert!(e.content.contains("The plain part."), "{:?}", e.content);
        assert!(!e.content.contains("PostgreSQL"), "{:?}", e.content);

        let headers = "From: a@example.com\nContent-Type: text/html; charset=utf-8\n";
        let e = read(&mail(headers, html.as_bytes()), now()).unwrap();
        let lines: Vec<&str> = e.content.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(
            lines,
            ["Wir nehmen PostgreSQL.", "Grüße", "eins", "zwei", "a b"],
            "{:?}",
            e.content
        );
    }

    /// Read an e-mail with the stack of a worker of yggd.
    fn read_there(raw: Vec<u8>) -> Result<RawEvent> {
        let there = std::thread::Builder::new().stack_size(2 << 20);
        let handle = there.spawn(move || read(&raw, now())).unwrap();
        handle.join().unwrap()
    }

    /// A small file must not use up the stack or the memory: that would stop
    /// the whole server.
    #[test]
    fn messages_inside_of_messages_have_an_end() {
        let inside = |times: usize| "Content-Type: message/rfc822\r\n\r\n".repeat(times);
        assert!(read_there(inside(100_000).into_bytes()).is_err());
        let lists =
            |i: usize| format!("Content-Type: multipart/mixed; boundary=b{i}\r\n\r\n--b{i}\r\n");
        let lists: String = (0..50_000).map(lists).collect();
        let _ = read_there(lists.into_bytes());

        // The same in an attachment of a good e-mail, also when it is encoded.
        let mut hidden = inside(20_000).into_bytes();
        for _ in 0..5 {
            let head = "Content-Type: message/rfc822\r\nContent-Transfer-Encoding: base64\r\n\r\n";
            hidden = [head.as_bytes(), b64(&hidden).as_bytes()].concat();
            let body = [
                b"--x\r\nContent-Type: text/plain\r\n\r\nWe agreed on 10 seconds.\r\n--x\r\n"
                    .as_slice(),
                &hidden,
                b"\r\n--x--\r\n",
            ];
            let headers = "From: a@example.com\nContent-Type: multipart/mixed; boundary=x\n";
            let e = read_there(mail(headers, &body.concat())).unwrap();
            assert_eq!(e.content, "We agreed on 10 seconds.");
        }
    }

    #[test]
    fn a_forwarded_e_mail_is_an_attachment() {
        let body = "--x\r\nContent-Type: text/plain\r\n\r\nSee below: b@example.com\r\n--x\r\nContent-Type: message/rfc822\r\n\r\nFrom: b@example.com\r\nSubject: old\r\n\r\nWe agreed on 5 seconds.\r\n--x--\r\n";
        let headers =
            "From: a@example.com\nSubject: new\nContent-Type: multipart/mixed; boundary=x\n";
        let e = read(&mail(headers, body.as_bytes()), now()).unwrap();
        assert_eq!(e.title.as_deref(), Some("new"));
        assert_eq!(e.people, ["a@example.com"]);
        assert_eq!(e.content, "See below: b@example.com");
    }

    /// Nobody hides an address behind so many headers that it is not read.
    #[test]
    fn too_many_headers_are_an_error() {
        for filler in ["X-A: b\n".repeat(70_000), "X-A: b c\n d\n".repeat(120_000)] {
            let raw = mail(&format!("{filler}From: a@example.com\n"), b"a@example.com");
            let e = read_there(raw).unwrap_err().to_string();
            assert!(e.contains("too many headers"), "{e}");
        }
        let people = |n: usize| {
            let all: Vec<String> = (0..n).map(|i| format!("p{i}@example.com")).collect();
            mail(&format!("To: {}\n", all.join(",\n ")), b"p7@example.com")
        };
        assert_eq!(read_there(people(MAX_PEOPLE)).unwrap().content, "[address]");
        assert!(read_there(people(40_000)).is_err());
    }

    #[test]
    fn missing_headers_have_a_fallback() {
        let raw = mail("From: a@example.com\n", b"Text without id and date.");
        let e = read(&raw, now()).unwrap();
        assert_eq!(e.id, sha256_hex(&raw));
        assert_eq!(e.time, "2026-12-10T09:00:00Z");
        assert_eq!(e.title, None);
        let e = read(&mail("From: a@example.com\n", b"  "), now()).unwrap_err();
        assert!(e.to_string().contains("no text"));
        assert!(read(b"", now()).is_err());
    }

    #[test]
    fn an_address_inside_another_one() {
        let list = ["a@example.com".to_string(), "aa@example.com".to_string()];
        assert_eq!(
            hide("x aA@example.com y a@EXAMPLE.com 日本", &list),
            "x [address] y [address] 日本"
        );
    }
}
