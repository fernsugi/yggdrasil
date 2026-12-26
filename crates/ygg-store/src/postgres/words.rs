//! Text folding and search terms for the word search.
//!
//! The store keeps a folded copy of the card text. Folding happens here and
//! not in the database, because the database can only change the case of
//! letters that its locale knows. This way the same search gives the same
//! result on every server.

use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};
use ygg_core::text::is_unspaced_script;

/// Most terms that one search uses. The rest of a longer query is ignored.
const MAX_TERMS: usize = 64;

/// Most characters of a word that a search looks for. No real word is longer,
/// but a pasted key or an attack can be. PGroonga keeps something for each place
/// where each part of the word is, so a word of 300,000 characters took
/// gigabytes of the database server.
const MAX_WORD: usize = 64;

/// A run of characters without a break.
enum Token {
    /// A word of a script with spaces between words.
    Word(String),
    /// A run of a script without spaces between words.
    Dense(String),
}

/// One search term.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Term {
    /// The term itself.
    pub text: String,
    /// A text matches when it contains this.
    pub needle: String,
    /// The match counts in full when the text also contains this.
    pub whole: String,
}

/// Characters without a shape of their own, such as the soft hyphen, the joiners
/// and the variation selectors (Unicode: Default_Ignorable_Code_Point). They
/// come with copied text, and a reader cannot see them.
fn is_invisible(c: char) -> bool {
    matches!(c as u32,
        0x00AD | 0x034F | 0x061C | 0x115F..=0x1160 | 0x17B4..=0x17B5 | 0x180B..=0x180F
        | 0x200B..=0x200F | 0x202A..=0x202E | 0x2060..=0x206F | 0x3164 | 0xFE00..=0xFE0F
        | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFF8 | 0x1BCA0..=0x1BCA3 | 0x1D173..=0x1D17A
        | 0xE0000..=0xE0FFF
    )
}

/// Compatibility form (full-width and half-width letters become plain
/// letters) without invisible characters and without upper and lower case,
/// like NFKC_Casefold of the Unicode standard. Going through upper case also joins
/// letters with two lowercase forms, such as the Greek sigma. The dotted
/// capital I would become two characters, so it is replaced first. A change of
/// case can take a letter and its marks apart, so they are joined again at the end.
fn fold(s: &str) -> impl Iterator<Item = char> + '_ {
    s.chars()
        .filter(|c| !is_invisible(*c))
        .nfkc()
        .map(|c| if c == 'İ' { 'i' } else { c })
        .flat_map(char::to_uppercase)
        .flat_map(char::to_lowercase)
        .nfkc()
}

fn tokens(s: &str) -> Vec<Token> {
    let mut out: Vec<Token> = Vec::new();
    let mut open = false;
    for c in fold(s) {
        let dense = is_unspaced_script(c);
        // A mark without a letter in front of it is a break. Inside a word it
        // belongs to the word: Indic scripts join letters with marks.
        let mark = open && is_combining_mark(c);
        if !dense && !mark && !c.is_alphanumeric() {
            open = false;
            continue;
        }
        match out.last_mut() {
            Some(Token::Dense(run)) if open && dense => run.push(c),
            Some(Token::Word(word)) if open && !dense => word.push(c),
            _ if dense => out.push(Token::Dense(c.to_string())),
            _ => out.push(Token::Word(c.to_string())),
        }
        open = true;
    }
    out
}

/// The searchable form of a text: folded tokens with one space around each.
pub(super) fn searchable(s: &str) -> String {
    let mut out = String::from(" ");
    for t in tokens(s) {
        let (Token::Word(t) | Token::Dense(t)) = t;
        out.push_str(&t);
        out.push(' ');
    }
    out
}

/// The search terms of a query, each one once.
///
/// * A run of an unspaced script gives its character pairs.
/// * A word also matches inside a longer word, but that counts less.
/// * A word of one or two characters matches only as a whole word.
/// * Of a very long word only the start counts.
pub(super) fn query_terms(query: &str) -> Vec<Term> {
    let mut out: Vec<Term> = Vec::new();
    let mut add = |text: String, needle: String, whole: String| {
        if out.len() < MAX_TERMS && !out.iter().any(|t| t.text == text) {
            out.push(Term {
                text,
                needle,
                whole,
            });
        }
    };
    for t in tokens(query) {
        match t {
            Token::Dense(run) => {
                let chars: Vec<char> = run.chars().collect();
                for pair in chars.windows(2.min(chars.len())) {
                    let pair: String = pair.iter().collect();
                    add(pair.clone(), pair.clone(), pair);
                }
            }
            Token::Word(word) if word.chars().nth(MAX_WORD).is_some() => {
                let start: String = word.chars().take(MAX_WORD).collect();
                let whole = format!(" {start}");
                add(start.clone(), start, whole);
            }
            Token::Word(word) => {
                let whole = format!(" {word} ");
                if word.chars().count() < 3 {
                    add(word, whole.clone(), whole);
                } else {
                    add(word.clone(), word, whole);
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(q: &str) -> Vec<String> {
        query_terms(q).into_iter().map(|t| t.text).collect()
    }

    #[test]
    fn searchable_text_is_folded_in_every_script() {
        assert_eq!(
            searchable("Payment-API: 10s!\n"),
            " payment api 10s ",
            "marks become breaks"
        );
        assert_eq!(searchable("ＡＰＩ ｶﾞｲﾄﾞ"), " api ガイド ", "width");
        assert_eq!(searchable("決済APIの変更。"), " 決済 api の変更 ");
        assert_eq!(searchable("ПРИВЕТ"), searchable("привет"));
        assert_eq!(searchable("ΟΔΟΣ"), searchable("οδος"));
        assert_eq!(searchable("İSTANBUL"), " istanbul ");
        assert_eq!(
            searchable("यह निर्णय है।"),
            " यह निर्णय है ",
            "marks inside words"
        );
        assert_eq!(searchable("STRASSE"), searchable("Straße"));
        assert_eq!(searchable("Cafe\u{301}"), searchable("CAFÉ"));
        // Some letters fall apart when their case changes.
        assert_eq!(searchable("ΜΑΪ\u{301}ΟΥ"), searchable("Μαΐου"));
        assert_eq!(searchable("a\0b"), " a b ", "no NUL reaches the database");
        assert_eq!(searchable(" !? "), " ");
    }

    /// Such characters come with copied text. A reader cannot see them.
    #[test]
    fn invisible_characters_do_not_split_words() {
        for (with, without) in [
            ("Zahlungs\u{ad}frist", "Zahlungsfrist"),
            ("葛\u{e0100}城市", "葛城市"),
            ("می\u{200c}خواهم", "میخواهم"),
            ("ශ්\u{200d}රී", "ශ්රී"),
            ("pay\u{200b}ment\u{feff}", "payment"),
            ("ขน\u{200b}ส่ง", "ขนส่ง"),
        ] {
            assert_eq!(searchable(with), searchable(without), "{without}");
            assert_eq!(query_terms(with), query_terms(without), "{without}");
        }
    }

    #[test]
    fn query_terms_per_script() {
        assert_eq!(texts("Timeout timeout, TIMEOUT"), ["timeout"]);
        assert_eq!(texts("決済API"), ["決済", "api"]);
        assert_eq!(texts("決済の"), ["決済", "済の"]);
        assert_eq!(texts("決"), ["決"]);
        assert!(texts("→ ?!").is_empty());
        let short = &query_terms("go")[0];
        assert_eq!(
            (short.needle.as_str(), short.whole.as_str()),
            (" go ", " go ")
        );
        let long = &query_terms("timeout")[0];
        assert_eq!(
            (long.needle.as_str(), long.whole.as_str()),
            ("timeout", " timeout ")
        );
    }

    /// A pasted key, or an attack: it must not cost gigabytes in the database.
    #[test]
    fn of_a_very_long_word_only_the_start_counts() {
        let terms = query_terms(&"the".repeat(100_000));
        assert_eq!(terms.len(), 1);
        assert_eq!(terms[0].needle.chars().count(), MAX_WORD);
        assert_eq!(terms[0].whole, format!(" {}", terms[0].needle));
        // The same word in a text has the needle at its start.
        let text = searchable(&format!("a {}", "the".repeat(100)));
        assert!(text.contains(&terms[0].whole));
        // A hash value of 64 characters is still a whole word.
        let hash = "0123456789abcdef".repeat(4);
        assert_eq!(query_terms(&hash)[0].whole, format!(" {hash} "));
        // The limit is in characters, not in bytes.
        let long = "é".repeat(200);
        assert_eq!(query_terms(&long)[0].needle, "é".repeat(MAX_WORD));
    }

    #[test]
    fn terms_have_no_like_wildcards_and_a_limit() {
        let q: String = (0..200).map(|i| format!("w{i}%_\\ ")).collect();
        let terms = query_terms(&q);
        assert_eq!(terms.len(), MAX_TERMS);
        assert!(terms.iter().all(|t| !t.needle.contains(['%', '_', '\\'])));
    }
}
