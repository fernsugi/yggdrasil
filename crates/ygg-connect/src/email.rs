//! Turns an e-mail file (RFC 5322, `.eml`) into a raw event.

use chrono::{DateTime, SecondsFormat, Utc};
use mail_parser::{Address, HeaderName, Message, MessageParser, PartType};
use ygg_core::event::{EventKind, MAX_EVENT_BYTES};
use ygg_core::ids::sha256_hex;
use ygg_core::{Error, Result};

use crate::ingest::MAX_PEOPLE;
use crate::sandbox::RawEvent;

/// What stands in the text in place of an address of the sender or a receiver.
const HIDDEN: &str = "[address]";

/// Longest id of an event, in bytes.
const MAX_ID_BYTES: usize = 256;

/// Read an e-mail. The id is the Message-ID, or the hash of the file when
/// there is none, so the same e-mail always gives the same id. A Message-ID
/// with the address of a person becomes its hash. `fallback` is the time
/// when the e-mail has no good date.
///
/// The people are the addresses of From, To and Cc in lower case. The
/// caller maps them to person ids. The same addresses are taken out of the
/// subject and the text (a reply often quotes them).
pub fn read(bytes: &[u8], fallback: DateTime<Utc>) -> Result<RawEvent> {
    let message = MessageParser::default()
        .parse(bytes)
        .filter(|m| !m.headers().is_empty())
        .ok_or_else(|| Error::invalid("this is not an e-mail"))?;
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
/// no plain one. (`text_bodies` gives the HTML part in that case.)
fn text(message: &Message) -> String {
    let join = |parts: Vec<String>| parts.join("\n\n");
    let out = join(
        message
            .text_bodies()
            .filter_map(|p| match &p.body {
                PartType::Text(text) => Some(text.trim_end().to_string()),
                PartType::Html(html) => Some(plain(html)),
                _ => None,
            })
            .collect(),
    );
    if !out.trim().is_empty() {
        return out;
    }
    // Some senders add an empty plain part to an HTML e-mail.
    join(
        message
            .html_bodies()
            .filter_map(|p| match &p.body {
                PartType::Html(html) => Some(plain(html)),
                _ => None,
            })
            .collect(),
    )
}

/// Tags whose end starts a new line in the text.
const BLOCKS: [&str; 20] = [
    "div",
    "li",
    "tr",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "ul",
    "ol",
    "dt",
    "dd",
    "pre",
    "table",
    "blockquote",
    "section",
    "article",
    "header",
    "footer",
];

/// HTML as plain text. The parser breaks lines only at `br` and `p`, so the
/// end of each other block gets a `br` first. Else the last word of one
/// block and the first word of the next one become one word.
fn plain(html: &str) -> String {
    let mut marked = String::with_capacity(html.len() + 64);
    let mut from = 0;
    for (at, _) in html.match_indices("</") {
        let name: String = html[at + 2..]
            .chars()
            .take(12)
            .take_while(char::is_ascii_alphanumeric)
            .collect::<String>()
            .to_ascii_lowercase();
        let mark = if BLOCKS.contains(&name.as_str()) {
            "<br>"
        } else if name == "td" || name == "th" {
            " "
        } else {
            continue;
        };
        marked.push_str(&html[from..at]);
        marked.push_str(mark);
        from = at;
    }
    marked.push_str(&html[from..]);
    let text = mail_parser::decoders::html::html_to_text(&marked);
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
        for value in message.header_values(name) {
            let list = value.as_address().into_iter().flat_map(Address::iter);
            for address in list.filter_map(|a| a.address.as_deref()) {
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
