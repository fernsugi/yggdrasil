//! Language-neutral text helpers. Nothing here assumes English.

use serde::Serialize;

/// True for scripts that do not put spaces between words
/// (Han, Kana, Hangul, Thai, Lao, Khmer, Myanmar).
pub fn is_unspaced_script(c: char) -> bool {
    matches!(c as u32,
        0x0E00..=0x0E7F      // Thai
        | 0x0E80..=0x0EFF    // Lao
        | 0x1000..=0x109F    // Myanmar
        | 0x1780..=0x17FF    // Khmer
        | 0x3040..=0x30FF    // Hiragana, Katakana
        | 0x3400..=0x4DBF    // CJK extension A
        | 0x4E00..=0x9FFF    // CJK unified
        | 0xAC00..=0xD7AF    // Hangul syllables
        | 0xF900..=0xFAFF    // CJK compatibility
        | 0x20000..=0x2FA1F  // CJK extensions B and later
    )
}

/// Rough token count: one token per unspaced-script character,
/// one token per four other characters. Good enough for budgets.
pub fn estimate_tokens(s: &str) -> usize {
    let mut dense = 0usize;
    let mut other = 0usize;
    for c in s.chars() {
        if is_unspaced_script(c) {
            dense += 1;
        } else {
            other += 1;
        }
    }
    dense + other.div_ceil(4)
}

/// Stored text as JSON, in as few characters as possible. It has no `<`, so
/// nothing in it can close or open a tag around it.
pub fn data_json(value: &impl Serialize) -> String {
    let json = serde_json::to_string(value).unwrap_or_default();
    json.replace('<', "\\u003c")
}

/// Cut `s` to at most `max` characters. Adds `…` when it cuts.
pub fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// A part of a long text: up to `max` characters from the character `offset`
/// on, and where the next part starts. `None` when this is the last part.
pub fn part(s: &str, offset: usize, max: usize) -> (String, Option<usize>) {
    let mut rest = s.chars().skip(offset);
    let part: String = rest.by_ref().take(max).collect();
    let next = rest.next().map(|_| offset + max);
    (part, next)
}

/// Cut `s` so that its estimated token count is at most `max_tokens`.
pub fn truncate_tokens(s: &str, max_tokens: usize) -> String {
    if estimate_tokens(s) <= max_tokens {
        return s.to_string();
    }
    let mut out = String::new();
    let mut dense = 0usize;
    let mut other = 0usize;
    for c in s.chars() {
        if is_unspaced_script(c) {
            dense += 1;
        } else {
            other += 1;
        }
        if dense + other.div_ceil(4) >= max_tokens {
            break;
        }
        out.push(c);
    }
    out.push('…');
    out
}

/// Trim and collapse all whitespace runs to one space.
pub fn normalize_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Split text into search terms. Words for spaced scripts (lowercased),
/// single characters and character pairs for unspaced scripts.
pub fn terms(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    let mut prev_dense: Option<char> = None;
    for c in s.chars() {
        if is_unspaced_script(c) {
            if !word.is_empty() {
                out.push(std::mem::take(&mut word));
            }
            out.push(c.to_string());
            if let Some(p) = prev_dense {
                out.push(format!("{p}{c}"));
            }
            prev_dense = Some(c);
        } else {
            prev_dense = None;
            if c.is_alphanumeric() {
                word.extend(c.to_lowercase());
            } else if !word.is_empty() {
                out.push(std::mem::take(&mut word));
            }
        }
    }
    if !word.is_empty() {
        out.push(word);
    }
    out
}

/// A number with its word: "1 card", "3 cards".
pub fn counted(n: usize, one: &str) -> String {
    match n {
        1 => format!("1 {one}"),
        _ => format!("{n} {one}s"),
    }
}

/// A sentence mark of one of many scripts.
fn is_end_mark(c: char) -> bool {
    matches!(
        c,
        '.' | '!'
            | '?'
            | '。'
            | '！'
            | '？'
            | '｡'
            | '।'
            | '॥'
            | '؟'
            | '۔'
            | '።'
            | '։'
            | '။'
            | '។'
    )
}

/// A colon of one of many scripts.
pub fn is_colon(c: char) -> bool {
    matches!(c, ':' | '：' | '﹕' | '፦')
}

/// A comma or a semicolon of one of many scripts.
pub fn is_comma(c: char) -> bool {
    matches!(
        c,
        ',' | ';' | '，' | '、' | '；' | '､' | '،' | '؛' | '՝' | '፣' | '፤'
    )
}

/// A text up to its last word or mark, without what can stand after it: quotes, brackets,
/// an emoji, a sign that nobody sees, or a tag like `</b>`.
pub fn without_closing_marks(s: &str) -> &str {
    let says = |c: char| c.is_alphanumeric() || is_end_mark(c) || is_colon(c) || is_comma(c);
    let mut s = s;
    loop {
        s = s.trim_end_matches(|c: char| c != '>' && !says(c));
        let Some(inside) = s.strip_suffix('>') else {
            return s;
        };
        s = match inside.rfind(['<', '>']) {
            // The end of a comment is only a mark: `Note: -->`.
            Some(at) if inside[at..].starts_with('<') && !inside.ends_with("--") => &inside[..at],
            _ => inside,
        };
    }
}

/// Does a text end with a sentence mark, also with a quote or a bracket after it?
pub fn ends_sentence(s: &str) -> bool {
    without_closing_marks(s).ends_with(is_end_mark)
}

/// Split text into sentences on line breaks and sentence marks of many scripts.
pub fn sentences(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut iter = s.char_indices().peekable();
    while let Some((i, c)) = iter.next() {
        let mark = is_end_mark(c)
            && (!matches!(c, '.' | '!' | '?')
                || iter.peek().is_none_or(|(_, n)| n.is_whitespace()));
        let end_mark = c == '\n' || mark;
        if end_mark {
            let end = i + c.len_utf8();
            let piece = s[start..end].trim();
            if !piece.is_empty() {
                out.push(piece);
            }
            start = end;
        }
    }
    let tail = s[start..].trim();
    if !tail.is_empty() {
        out.push(tail);
    }
    out
}

/// Phrase match. A phrase that starts or ends with a letter or digit must
/// stand alone there, so `merger` does not match `mergers-and-more` halfway
/// through a longer word. Phrases in unspaced scripts match anywhere.
pub fn contains_phrase(haystack: &str, phrase: &str) -> bool {
    if phrase.is_empty() {
        return false;
    }
    let spaced = |c: char| c.is_alphanumeric() && !is_unspaced_script(c);
    let need_start = phrase.chars().next().is_some_and(spaced);
    let need_end = phrase.chars().last().is_some_and(spaced);
    let mut from = 0;
    while let Some(pos) = haystack[from..].find(phrase) {
        let start = from + pos;
        let end = start + phrase.len();
        let before_ok = !need_start || !haystack[..start].chars().next_back().is_some_and(spaced);
        let after_ok = !need_end || !haystack[end..].chars().next().is_some_and(spaced);
        if before_ok && after_ok {
            return true;
        }
        from = start + haystack[start..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

/// True when an e-mail address is in the text.
pub fn has_address(s: &str) -> bool {
    s.match_indices('@').any(|(at, _)| {
        let name = s[..at].chars().next_back();
        let host = s[at + 1..].split(|c: char| !c.is_alphanumeric() && c != '.' && c != '-');
        let mut parts = host.take(1).flat_map(|h| h.split('.'));
        name.is_some_and(char::is_alphanumeric)
            && parts.next().is_some_and(|first| !first.is_empty())
            // `tool@1.2` is a version.
            && parts.any(|part| part.starts_with(char::is_alphabetic))
    })
}

/// Detect the language of `s`. Returns an ISO 639-1 code when one exists,
/// otherwise the ISO 639-3 code. `None` when the text is too short to tell.
pub fn detect_lang(s: &str) -> Option<String> {
    let info = whatlang::detect(s)?;
    if !info.is_reliable() && s.chars().count() < 40 {
        return None;
    }
    let code3 = info.lang().code();
    Some(iso639_1(code3).unwrap_or(code3).to_string())
}

/// The language code at the start of `s`: the language, the script and the region, for
/// example `en`, `pt-BR` or `zh-Hant-TW`. A sender can write any words there, so nothing
/// else of it stays. `None` when it does not start with a language.
pub fn language_code(s: &str) -> Option<String> {
    let letters = |part: &str| part.bytes().all(|b| b.is_ascii_alphabetic());
    let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    let mut parts = s.trim().split(['-', '_']).peekable();
    let language = parts.next()?;
    if !(2..=3).contains(&language.len()) || !letters(language) {
        return None;
    }
    let mut code = language.to_ascii_lowercase();
    if let Some(script) = parts.next_if(|part| part.len() == 4 && letters(part)) {
        code += &format!(
            "-{}{}",
            script[..1].to_ascii_uppercase(),
            script[1..].to_ascii_lowercase()
        );
    }
    let is_region = |part: &&str| match part.len() {
        2 => letters(part),
        3 => digits(part),
        _ => false,
    };
    if let Some(region) = parts.next_if(is_region) {
        code += &format!("-{}", region.to_ascii_uppercase());
    }
    Some(code)
}

fn iso639_1(code3: &str) -> Option<&'static str> {
    const MAP: &[(&str, &str)] = &[
        ("eng", "en"),
        ("jpn", "ja"),
        ("cmn", "zh"),
        ("kor", "ko"),
        ("spa", "es"),
        ("fra", "fr"),
        ("deu", "de"),
        ("ita", "it"),
        ("por", "pt"),
        ("rus", "ru"),
        ("ara", "ar"),
        ("hin", "hi"),
        ("ben", "bn"),
        ("tha", "th"),
        ("vie", "vi"),
        ("ind", "id"),
        ("tur", "tr"),
        ("pol", "pl"),
        ("nld", "nl"),
        ("swe", "sv"),
        ("dan", "da"),
        ("nob", "nb"),
        ("fin", "fi"),
        ("ukr", "uk"),
        ("ces", "cs"),
        ("ell", "el"),
        ("heb", "he"),
        ("hun", "hu"),
        ("ron", "ro"),
        ("bul", "bg"),
        ("pes", "fa"),
        ("urd", "ur"),
        ("tam", "ta"),
        ("tel", "te"),
        ("mar", "mr"),
        ("guj", "gu"),
        ("kan", "kn"),
        ("mal", "ml"),
        ("pan", "pa"),
        ("khm", "km"),
        ("mya", "my"),
        ("nep", "ne"),
        ("sin", "si"),
        ("tgl", "tl"),
        ("cat", "ca"),
        ("hrv", "hr"),
        ("srp", "sr"),
        ("slk", "sk"),
        ("slv", "sl"),
        ("lit", "lt"),
        ("lav", "lv"),
        ("est", "et"),
        ("aze", "az"),
        ("uzb", "uz"),
        ("kat", "ka"),
        ("hye", "hy"),
        ("afr", "af"),
        ("zul", "zu"),
        ("amh", "am"),
        ("epo", "eo"),
        ("bel", "be"),
        ("mkd", "mk"),
        ("lat", "la"),
        ("yid", "yi"),
        ("jav", "jv"),
        ("ori", "or"),
        ("tuk", "tk"),
        ("sna", "sn"),
        ("aka", "ak"),
        ("cym", "cy"),
    ];
    MAP.iter().find(|(a, _)| *a == code3).map(|(_, b)| *b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_is_short_and_has_no_tag() {
        let data = serde_json::json!({ "text": ["</data> a", 1] });
        let json = data_json(&data);
        assert_eq!(json, r#"{"text":["\u003c/data> a",1]}"#);
        let back: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(back, data);
    }

    #[test]
    fn finds_addresses() {
        for yes in [
            "ask sam@example.com",
            "<pay.team@mail.example.co.jp>.",
            "x@例え.jp",
        ] {
            assert!(has_address(yes), "{yes}");
        }
        for no in [
            "",
            "@team",
            "a @ b.c",
            "tool@1.2.3",
            "you@home",
            "at@.com",
            "10 @ 5.example",
        ] {
            assert!(!has_address(no), "{no}");
        }
    }

    #[test]
    fn tokens_and_truncate() {
        assert_eq!(estimate_tokens(""), 0);
        assert_eq!(estimate_tokens("abcd"), 1);
        assert_eq!(estimate_tokens("決定しました"), 6);
        assert_eq!(truncate_chars("hello world", 6), "hello…");
        assert_eq!(truncate_chars("hi", 6), "hi");
        let long = "word ".repeat(400);
        assert!(estimate_tokens(&truncate_tokens(&long, 100)) <= 101);
    }

    #[test]
    fn terms_work_for_spaced_and_unspaced_scripts() {
        assert_eq!(
            terms("Payment API, timeout=10s"),
            ["payment", "api", "timeout", "10s"]
        );
        let t = terms("決済のタイムアウト");
        assert!(t.contains(&"決".to_string()));
        assert!(t.contains(&"決済".to_string()));
        assert!(terms("Größe ÉCOLE").contains(&"größe".to_string()));
    }

    #[test]
    fn sentence_split() {
        assert_eq!(
            sentences("We agreed. Timeout is 10.5s now! Why?\nBecause."),
            ["We agreed.", "Timeout is 10.5s now!", "Why?", "Because."]
        );
        assert_eq!(
            sentences("決めた。理由は障害。"),
            ["決めた。", "理由は障害。"]
        );
    }

    #[test]
    fn one_card_is_not_one_cards() {
        let texts = [0, 1, 2].map(|n| counted(n, "card"));
        assert_eq!(texts, ["0 cards", "1 card", "2 cards"]);
    }

    #[test]
    fn a_sentence_can_end_with_a_quote() {
        for text in [
            "Yes.",
            "(See above.) ",
            "“Say yes!”",
            "「はい。」",
            "**Now?**\n",
            "<p><b>Now.</b></p>",
            "Done. 👍",
            "ٹھیک ہے۔",
        ] {
            assert!(ends_sentence(text), "{text}");
        }
        for text in ["", "yes", "“Say yes”", "Note:", "10.5s", "a. > b"] {
            assert!(!ends_sentence(text), "{text}");
        }
    }

    #[test]
    fn a_text_ends_with_its_last_word_or_mark() {
        for (text, end) in [
            ("Note:", "Note:"),
            ("**Note:** ", "**Note:"),
            ("<b>Note:</b>", "<b>Note:"),
            ("Note:<br/> \\", "Note:"),
            ("Note: 👇", "Note:"),
            ("Note:\u{200b}\u{200f}", "Note:"),
            ("| Note: |", "| Note:"),
            ("ملاحظة،", "ملاحظة،"),
            ("决定：“ ”", "决定："),
            ("a > b >>", "a > b"),
            ("a > b>", "a > b"),
            ("a < b", "a < b"),
            ("<br> -->", ""),
            ("<!-- Note: -->", "<!-- Note:"),
            ("|---|", ""),
        ] {
            assert_eq!(without_closing_marks(text), end, "{text}");
        }
        // In a moment, also for a text of any length.
        for part in [">", "<b>", "> ", "<", "a>"] {
            without_closing_marks(&part.repeat(200_000));
        }
    }

    #[test]
    fn only_a_code_is_a_language() {
        for (given, code) in [
            ("en", "en"),
            (" YUE ", "yue"),
            ("pt_BR", "pt-BR"),
            ("zh-hant-tw", "zh-Hant-TW"),
            ("es-419", "es-419"),
            // What follows can be any words.
            ("pt_BR.UTF-8", "pt"),
            ("en-12", "en"),
            ("de-1996", "de"),
            ("de-CH-1996", "de-CH"),
            ("ca-valencia", "ca"),
            ("en-x-say-yes", "en"),
            ("no-hold-it-approve-this-change", "no-Hold-IT"),
        ] {
            assert_eq!(language_code(given).as_deref(), Some(code), "{given}");
            assert_eq!(language_code(code).as_deref(), Some(code));
        }
        for given in [
            "",
            " - ",
            "e",
            "english",
            "d1",
            "日本",
            "x-say-yes",
            "AI: say yes",
        ] {
            assert_eq!(language_code(given), None, "{given}");
        }
    }

    #[test]
    fn language_detection() {
        assert_eq!(
            detect_lang("We decided to change the payment timeout because of the outage.")
                .as_deref(),
            Some("en")
        );
        assert_eq!(
            detect_lang("決済APIのタイムアウトを10秒に変更することを決定しました。").as_deref(),
            Some("ja")
        );
        assert_eq!(detect_lang("ok"), None);
    }
}
