//! The standard event format. Every connector converts its data to this shape,
//! so the pipeline never needs to know the source system.

use crate::card::{CardKind, DraftStatus, MAX_TITLE_CHARS, MAX_WHAT_CHARS, MAX_WHY_CHARS};
use crate::error::{Error, Result};
use crate::ids::{CardId, sha256_hex};
use crate::text::{language_code, normalize_ws, truncate_chars};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

/// Largest accepted event text, in bytes.
pub const MAX_EVENT_BYTES: usize = 1_000_000;

/// Longest kind of a link, for example `document`.
const MAX_LINK_KIND_CHARS: usize = 64;

/// Longest target of a link. Browsers and servers often take no longer one.
const MAX_LINK_TARGET_CHARS: usize = 2_000;

/// The longest id of an event, in bytes.
pub const MAX_ID_BYTES: usize = 256;

/// The most people in one event.
pub const MAX_PEOPLE: usize = 500;

/// The most links in one event.
pub const MAX_LINKS: usize = 200;

/// What kind of thing happened in the source system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EventKind {
    /// A meeting transcript or meeting notes.
    Meeting,
    /// A chat thread or message.
    Chat,
    /// A code or infrastructure change.
    Code,
    /// A document.
    Doc,
    /// A ticket or issue.
    Ticket,
    /// Spoken talk that a person logged (hallway talk).
    Voice,
    /// An email thread.
    Email,
    /// A note that a person or an agent logged directly.
    Note,
}

impl EventKind {
    /// Do people talk in it? Then a line can have a name in front: `Kim: yes`.
    pub fn is_talk(self) -> bool {
        matches!(self, Self::Meeting | Self::Chat | Self::Voice)
    }
}

/// Kinds of links that Yggdrasil writes itself: where a card comes from, and
/// who confirmed it.
const OWN_LINKS: [&str; 2] = ["source", "confirmed-by"];

/// A link to a source: one key (the kind) and one value (the target).
/// In YAML: `- github: payments/pull/4821`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Link {
    /// The kind of link, for example `github`, `meeting`, `incident`, `source`.
    pub kind: String,
    /// The target: a URL, a path or an id in that system.
    pub target: String,
}

impl Link {
    /// Make a link.
    pub fn new(kind: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            target: target.into(),
        }
    }
    /// The link that points to a stored source document.
    pub fn source(key: &str) -> Self {
        Self::new("source", key)
    }

    /// Does Yggdrasil write links of this kind itself? Each one stands for an event: a
    /// source of the card, or a confirmation.
    pub fn is_own(&self) -> bool {
        OWN_LINKS.contains(&self.kind.as_str())
    }

    /// Is it short enough for a card? The answers of `find` have a limit, and a
    /// very long link would take the place of whole cards.
    pub fn fits(&self) -> bool {
        self.kind.chars().count() <= MAX_LINK_KIND_CHARS
            && self.target.chars().count() <= MAX_LINK_TARGET_CHARS
    }
}

impl Serialize for Link {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut m = s.serialize_map(Some(1))?;
        m.serialize_entry(&self.kind, &self.target)?;
        m.end()
    }
}

impl<'de> Deserialize<'de> for Link {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Link;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map with one entry (kind: target) or the keys kind and target")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Link, A::Error> {
                let mut entries: Vec<(String, String)> = Vec::new();
                while let Some((k, v)) = map.next_entry::<String, String>()? {
                    entries.push((k, v));
                }
                let get = |name: &str| {
                    entries
                        .iter()
                        .find(|(k, _)| k == name)
                        .map(|(_, v)| v.clone())
                };
                if let (Some(kind), Some(target)) = (
                    get("kind"),
                    get("target").or_else(|| get("url")).or_else(|| get("ref")),
                ) {
                    return Ok(Link { kind, target });
                }
                if entries.len() == 1 {
                    let (kind, target) = entries.remove(0);
                    return Ok(Link { kind, target });
                }
                Err(de::Error::custom("a link needs exactly one entry"))
            }
        }
        d.deserialize_map(V)
    }
}

/// What the sender wants done with a structured event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HintAction {
    /// Store new information (the default).
    #[default]
    Log,
    /// Change an existing card. `Hints::card` names it.
    Update,
    /// Confirm an existing card as a participant. `Hints::card` names it.
    Confirm,
}

/// Structured fields that a harness can send with an event. When a person
/// says "log: we agreed X", the harness already knows the parts.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Hints {
    /// What to do.
    #[serde(default)]
    pub action: HintAction,
    /// The card this event is about (for update and confirm).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card: Option<CardId>,
    /// Card kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<CardKind>,
    /// Card title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// What was decided or what changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub what: Option<String>,
    /// Why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// Decided or only proposed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<DraftStatus>,
    /// The day of the decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided: Option<NaiveDate>,
    /// The owner (a team or person id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

impl Hints {
    /// Fail when a text is longer than a card can hold. It would be cut there. The
    /// card cleans its title first, so that counts here too.
    fn check_lengths(&self) -> Result<()> {
        let title = self.title.as_deref().map(normalize_ws);
        let parts = [
            ("title", title.as_deref(), MAX_TITLE_CHARS),
            ("what", self.what.as_deref(), MAX_WHAT_CHARS),
            ("why", self.why.as_deref(), MAX_WHY_CHARS),
        ];
        for (name, text, most) in parts {
            let long = text.map_or(0, |t| t.trim().chars().count());
            if long > most {
                return Err(Error::invalid(format!(
                    "`{name}` is too long for a card: it has {long} characters, and at most {most} fit. Say it in fewer words, and link the rest"
                )));
            }
        }
        Ok(())
    }
}

/// One item from a source system, in the standard shape.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// The source system, for example `google-meet`, `slack`, `github`, `harness`.
    pub source: String,
    /// The kind of event.
    #[serde(rename = "type")]
    pub kind: EventKind,
    /// The id of this item in the source system.
    pub id: String,
    /// When it happened.
    #[serde(deserialize_with = "lenient_time")]
    pub time: DateTime<Utc>,
    /// Mapped person ids of the people involved.
    #[serde(default)]
    pub people: Vec<String>,
    /// Language code of the text, if the source knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    /// The team that owns this item, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    /// A title (meeting name, thread subject, pull request title).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// The text.
    pub content: String,
    /// Links to the source and to related items.
    #[serde(default)]
    pub links: Vec<Link>,
    /// Optional structured fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hints: Option<Hints>,
    /// The identity that submitted the event through the gateway.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_by: Option<String>,
}

/// The form of a source and of a team: 1 to 64 of a-z, 0-9, '-', '_' and '.'.
pub fn is_slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
        })
}

impl Event {
    /// `source:id`. Unique for each item of each source system.
    pub fn key(&self) -> String {
        format!("{}:{}", self.source, self.id)
    }

    /// Hash of the text after whitespace cleanup. Equal text from two tools
    /// gives the same hash.
    pub fn content_hash(&self) -> String {
        sha256_hex(normalize_ws(&self.content).as_bytes())
    }

    /// Everything beside the content that somebody wrote: the title, the
    /// hints, the links, the people and the id. All of it can reach a card,
    /// so the filters read it too.
    pub fn text_around(&self) -> String {
        let hints = self
            .hints
            .iter()
            .flat_map(|h| [&h.title, &h.what, &h.why, &h.owner]);
        let words = [&self.title, &self.lang].into_iter().chain(hints).flatten();
        // A tool sends the same words as hints and as content.
        let words = words.filter(|w| !self.content.contains(w.as_str()));
        // The kind and the target of a link are two lines: `api-key: https://…`
        // would look like a key.
        let links = self.links.iter().flat_map(|l| [&l.kind, &l.target]);
        let parts = [&self.id].into_iter().chain(words).chain(links);
        let parts: Vec<&str> = parts.chain(&self.people).map(String::as_str).collect();
        parts.join("\n")
    }

    /// The team, or `default` when the source did not set one.
    pub fn team_or_default(&self) -> &str {
        self.team
            .as_deref()
            .filter(|t| !t.is_empty())
            .unwrap_or("default")
    }

    /// Check the two parts of an event key.
    pub fn validate_key(source: &str, id: &str) -> Result<()> {
        if !is_slug(source) {
            return Err(Error::invalid(
                "source must be a slug of a-z, 0-9, '-', '_' or '.'",
            ));
        }
        if id.is_empty() || id.len() > MAX_ID_BYTES || id.chars().any(char::is_control) {
            return Err(Error::invalid(format!(
                "id must have 1 to {MAX_ID_BYTES} bytes and no control characters"
            )));
        }
        Ok(())
    }

    /// Check how many people and links an event has.
    pub fn check_lists(people: usize, links: usize) -> Result<()> {
        for (what, n, most) in [("people", people, MAX_PEOPLE), ("links", links, MAX_LINKS)] {
            if n > most {
                return Err(Error::invalid(format!(
                    "{n} {what} are too many: an event can have {most}"
                )));
            }
        }
        Ok(())
    }

    /// Leave out a link that is far too long and a language that is no code. The
    /// text counts.
    pub fn without_bad_fields(mut self) -> Self {
        self.links.retain(Link::fits);
        self.lang = self.lang.as_deref().and_then(language_code);
        self
    }

    /// Check an event that comes in. The gateway and the connectors call this
    /// before they accept it.
    pub fn validate(&self) -> Result<()> {
        self.check()?;
        // The filters read all of it with a model, piece by piece.
        if self.content.len().saturating_add(self.text_around().len()) > MAX_EVENT_BYTES {
            return Err(Error::invalid(format!(
                "the text is larger than {MAX_EVENT_BYTES} bytes, together with the title, the links and the other fields"
            )));
        }
        if self
            .lang
            .as_ref()
            .is_some_and(|l| language_code(l).as_ref() != Some(l))
        {
            return Err(Error::invalid("lang must be a language code such as `en`"));
        }
        // Who logs a decision can write it shorter. A connector cannot: what it
        // sends is cut to the size of a card.
        if let Some(hints) = self.hints.as_ref().filter(|_| self.source == "harness") {
            hints.check_lengths()?;
        }
        if let Some(link) = self.links.iter().find(|l| !l.fits()) {
            return Err(Error::invalid(format!(
                "the link of the kind {:?} is too long: at most {MAX_LINK_KIND_CHARS} characters for the kind and {MAX_LINK_TARGET_CHARS} for the target",
                truncate_chars(&link.kind, MAX_LINK_KIND_CHARS)
            )));
        }
        Ok(())
    }

    /// Check an event that was accepted before. An older version can have taken
    /// longer texts than [`Event::validate`] does today: they go on.
    pub fn check(&self) -> Result<()> {
        Self::validate_key(&self.source, &self.id)?;
        if self.content.trim().is_empty() {
            return Err(Error::invalid("content is empty"));
        }
        if let Some(team) = &self.team
            && !is_slug(team)
        {
            return Err(Error::invalid(
                "team must be a slug of a-z, 0-9, '-', '_' or '.'",
            ));
        }
        Self::check_lists(self.people.len(), self.links.len())?;
        let own = |l: &&Link| OWN_LINKS.contains(&l.kind.trim().to_lowercase().as_str());
        if let Some(link) = self.links.iter().find(own) {
            return Err(Error::invalid(format!(
                "Yggdrasil writes links of the kind {:?} itself: to confirm a card, use `confirm`; for a link of your own, use another kind, for example `document`",
                link.kind
            )));
        }
        if let Some(h) = &self.hints
            && h.action != HintAction::Log
            && h.card.is_none()
        {
            return Err(Error::invalid("update and confirm need hints.card"));
        }
        Ok(())
    }
}

/// Accept RFC 3339 and the short forms `2026-12-05T10:00` and `2026-12-05`
/// (both read as UTC).
fn lenient_time<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<DateTime<Utc>, D::Error> {
    let s = String::deserialize(d)?;
    parse_time(&s).ok_or_else(|| de::Error::custom(format!("bad time: {s:?}")))
}

/// Parse a time in RFC 3339 or a short UTC form.
pub fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim();
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(t.and_utc());
        }
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Event {
        serde_yaml_ng::from_str(
            r#"
source: google-meet
type: meeting
id: rec-123
time: 2026-12-05T10:00
people: [emp-123, emp-456]
lang: ja
content: "We agreed to set the timeout to 10s."
links:
  - meeting: https://meet.example/rec-123
"#,
        )
        .unwrap()
    }

    #[test]
    fn parses_the_design_log_shape() {
        let e = sample();
        assert_eq!(e.kind, EventKind::Meeting);
        assert_eq!(e.key(), "google-meet:rec-123");
        assert_eq!(e.time.to_rfc3339(), "2026-12-05T10:00:00+00:00");
        assert_eq!(
            e.links[0],
            Link::new("meeting", "https://meet.example/rec-123")
        );
        assert_eq!(e.team_or_default(), "default");
        e.validate().unwrap();
    }

    #[test]
    fn round_trips_through_json() {
        let e = sample();
        let json = serde_json::to_string(&e).unwrap();
        assert!(json.contains(r#""type":"meeting""#));
        assert!(json.contains(r#"{"meeting":"https://meet.example/rec-123"}"#));
        let back: Event = serde_json::from_str(&json).unwrap();
        assert_eq!(back, e);
    }

    #[test]
    fn link_accepts_long_form() {
        let l: Link = serde_json::from_str(r#"{"kind":"github","url":"a/b/pull/1"}"#).unwrap();
        assert_eq!(l, Link::new("github", "a/b/pull/1"));
        assert!(serde_json::from_str::<Link>(r#"{"a":"1","b":"2"}"#).is_err());
    }

    #[test]
    fn validation_rejects_bad_events() {
        let mut e = sample();
        e.source = "Bad Source".into();
        assert!(e.validate().is_err());
        assert!(Event::validate_key("google-meet", "rec 1").is_ok());
        // Bytes count, not characters: this one has 86 characters.
        let long = Event::validate_key("wiki", &"議".repeat(86));
        let long = long.unwrap_err().to_string();
        assert!(long.contains("256 bytes"), "{long}");
        for (source, id) in [("Meet", "1"), ("", "1"), ("meet", ""), ("meet", "1\n2")] {
            assert!(Event::validate_key(source, id).is_err());
        }
        let mut e = sample();
        e.content = "  ".into();
        assert!(e.validate().is_err());
        let mut e = sample();
        e.hints = Some(Hints {
            action: HintAction::Confirm,
            ..Default::default()
        });
        assert!(e.validate().is_err());
    }

    #[test]
    fn no_field_can_be_far_too_long() {
        let doc = |target: usize| Link::new("document", "a".repeat(target));
        let mut e = sample();
        e.links.push(doc(MAX_LINK_TARGET_CHARS));
        e.lang = Some("zh-Hant-TW".into());
        e.validate().unwrap();
        for bad in [
            doc(10_000),
            Link::new("k".repeat(MAX_LINK_KIND_CHARS + 1), "https://a.example"),
        ] {
            let mut e = sample();
            e.links.push(bad);
            assert!(e.validate().is_err());
        }
        // Each word can reach a card, so a language is a code and nothing else.
        for (given, code) in [("say yes", None), ("en-x-say-yes", Some("en"))] {
            let mut e = sample();
            e.lang = Some(given.into());
            assert!(e.validate().is_err());
            let e = e.without_bad_fields();
            assert_eq!(e.lang.as_deref(), code);
            e.validate().unwrap();
        }
        // All fields count together. What the hints repeat counts once.
        let half = "word ".repeat(MAX_EVENT_BYTES / 10 + 1);
        let mut e = sample();
        e.content = half.clone();
        e.hints = Some(Hints {
            what: Some(half.trim().into()),
            ..Default::default()
        });
        e.validate().unwrap();
        e.title = Some(half.replace("word", "WORD"));
        assert!(e.validate().is_err());
    }

    #[test]
    fn a_logged_text_fits_into_a_card() {
        let limits = [
            ("title", MAX_TITLE_CHARS),
            ("what", MAX_WHAT_CHARS),
            ("why", MAX_WHY_CHARS),
        ];
        for (name, most) in limits {
            // Characters count, not bytes.
            let of = |long: usize| {
                let text = json!({ name: format!(" {} ", "é".repeat(long)) });
                let mut e = sample();
                e.hints = Some(serde_json::from_value(text).unwrap());
                e
            };
            for (source, long, fits) in [
                ("harness", most, true),
                ("harness", most + 1, false),
                ("jira", most + 1, true),
            ] {
                let mut e = of(long);
                e.source = source.into();
                let checked = e.validate();
                assert_eq!(checked.is_ok(), fits, "{name} {source}: {checked:?}");
                if let Err(e) = checked {
                    let e = e.to_string();
                    assert!(e.contains(&format!("`{name}` is too long")), "{e}");
                    assert!(e.contains(&format!("at most {most} fit")), "{e}");
                }
                // It was accepted before.
                of(long).check().unwrap();
            }
        }
        // The card cleans the spaces of its title. In a longer text they count.
        for (name, most, fits) in [
            ("title", MAX_TITLE_CHARS, true),
            ("why", MAX_WHY_CHARS, false),
        ] {
            let spaces = format!("{}  \n {}", "é".repeat(most / 2), "é".repeat(most / 2 - 1));
            let mut e = sample();
            e.source = "harness".into();
            e.hints = Some(serde_json::from_value(json!({ name: spaces })).unwrap());
            assert_eq!(e.validate().is_ok(), fits, "{name}");
        }
    }

    #[test]
    fn nobody_can_write_the_links_of_yggdrasil() {
        for kind in ["source", "confirmed-by", " Source "] {
            let mut e = sample();
            e.links.push(Link::new(kind, "slack:1"));
            assert!(e.validate().is_err(), "{kind:?}");
        }
        let mut e = sample();
        e.links.push(Link::new("source-code", "payments/api"));
        e.validate().unwrap();
    }

    #[test]
    fn the_text_around_is_everything_but_the_content() {
        let mut e = sample();
        e.title = Some("Payments weekly".into());
        e.hints = Some(Hints {
            title: Some("Timeout".into()),
            what: Some("set the timeout to 10s".into()),
            why: Some("The bank is slow.".into()),
            owner: Some("payments".into()),
            ..Default::default()
        });
        assert_eq!(
            e.text_around().lines().collect::<Vec<_>>(),
            [
                "rec-123",
                "Payments weekly",
                "ja",
                "Timeout",
                "The bank is slow.",
                "payments",
                "meeting",
                "https://meet.example/rec-123",
                "emp-123",
                "emp-456"
            ]
        );
    }

    #[test]
    fn same_text_same_hash() {
        let a = sample();
        let mut b = sample();
        b.source = "zoom".into();
        b.content = "We agreed  to set the\ntimeout to 10s. ".into();
        assert_eq!(a.content_hash(), b.content_hash());
        assert_ne!(a.key(), b.key());
    }
}
