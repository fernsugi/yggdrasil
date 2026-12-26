//! Reads the standard event format (docs/connectors.md, section 2) from
//! JSON and YAML. The webhook receiver and the drop folders use it.
//!
//! One document holds one event or a list of events. A list is taken as a
//! whole or not at all.
//!
//! The reasons why an event is bad go to the log, the audit log and the
//! admins. So they name the field and what belongs there, never what the
//! sender wrote: it can be an address or a signed link.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{self, DeserializeOwned, Deserializer, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use ygg_core::Error;
use ygg_core::event::{Event, EventKind, Hints, Link};

use crate::ingest::Ingest;
use crate::sandbox::RawEvent;

/// What a source sets for events that do not say it themselves.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Defaults {
    /// The kind of event. Without it, every event must have a `type`.
    pub kind: Option<EventKind>,
    /// The team that owns the events.
    pub team: Option<String>,
}

/// Why a document was not taken. Nothing of it was submitted.
#[derive(Debug)]
pub enum Fault {
    /// The document or one of its events is bad. Sending it again does not help.
    Bad {
        /// Place of the event in the list, from 0. `None` for the document.
        index: Option<usize>,
        /// What is wrong.
        reason: String,
    },
    /// The store does not work now. Try again later.
    Later(Error),
}

impl Fault {
    /// A fault of the whole document.
    pub fn document(reason: impl fmt::Display) -> Self {
        Self::Bad {
            index: None,
            reason: reason.to_string(),
        }
    }
}

/// An id as text. Many systems have numbers as ids.
#[derive(Debug)]
struct Id(String);

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = Id;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an id: text or a whole number")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Id, E> {
                Ok(Id(v.to_string()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Id, E> {
                Ok(Id(v.to_string()))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Id, E> {
                Ok(Id(v.to_string()))
            }
        }
        d.deserialize_any(V)
    }
}

/// What belongs into `type`.
const KINDS: &str = "one of meeting, chat, code, doc, ticket, voice, email and note";

/// Split a document into its events.
pub fn items(document: Value) -> Vec<Value> {
    match document {
        Value::Array(list) => list,
        one => vec![one],
    }
}

/// Read and check all events of a document. The first bad event refuses all.
pub async fn prepare(
    ingest: &Ingest,
    defaults: &Defaults,
    items: Vec<Value>,
) -> Result<Vec<Event>, Fault> {
    let mut out = Vec::with_capacity(items.len());
    let mut ids = BTreeSet::new();
    for (i, item) in items.into_iter().enumerate() {
        let bad = |reason: String| Fault::Bad {
            index: Some(i),
            reason,
        };
        let (raw, hints) = read(ingest.source(), defaults, item).map_err(bad)?;
        let event = match ingest.prepare(raw, hints).await {
            Ok(event) => event,
            Err(Error::Invalid(reason)) => return Err(bad(reason)),
            Err(e) => return Err(Fault::Later(e)),
        };
        if !ids.insert(event.id.clone()) {
            // The queue would drop the second one without a word.
            return Err(bad(
                "the id is there twice: an event before it has it too".into()
            ));
        }
        out.push(event);
    }
    Ok(out)
}

/// Take a field out of an event. `null` counts as missing.
fn take<T: DeserializeOwned>(
    fields: &mut Map<String, Value>,
    name: &str,
    what: &str,
) -> Result<Option<T>, String> {
    match fields.remove(name) {
        None | Some(Value::Null) => Ok(None),
        // The error of the parser repeats the value.
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .map_err(|_| format!("the value of `{name}` is not {what}")),
    }
}

/// The hints of an event.
fn take_hints(fields: &mut Map<String, Value>) -> Result<Option<Hints>, String> {
    let given: Option<Map<String, Value>> = take(fields, "hints", "a map of fields")?;
    let Some(given) = given else {
        return Ok(None);
    };
    // One after the other, to know which one is bad.
    for (name, value) in &given {
        let one = Map::from_iter([(name.clone(), value.clone())]);
        if serde_json::from_value::<Hints>(Value::Object(one)).is_err() {
            let what = match name.as_str() {
                "action" => "`log` or `update`",
                "kind" => "one of decision, change and info",
                "status" => "`decided` or `proposed`",
                "decided" => "a day such as 2026-12-05",
                "card" => "the id of a card",
                _ => "a text",
            };
            return Err(format!("the value of `hints.{name}` is not {what}"));
        }
    }
    serde_json::from_value(Value::Object(given))
        .map(Some)
        .map_err(|_| "the hints are not valid".into())
}

fn read(
    source: &str,
    defaults: &Defaults,
    item: Value,
) -> Result<(RawEvent, Option<Hints>), String> {
    let Value::Object(mut fields) = item else {
        return Err("an event must be a map of fields".into());
    };
    let f = &mut fields;
    let missing = |name: &str| format!("the event has no `{name}`");
    if take::<String>(f, "source", "a text")?.is_some_and(|named| named != source) {
        return Err(format!(
            "the event names another source, but this is the source {source:?}"
        ));
    }
    let id: Id = take(f, "id", "a text or a whole number")?.ok_or_else(|| missing("id"))?;
    let people: Option<Vec<Id>> = take(f, "people", "a list of texts or whole numbers")?;
    let links: Option<Vec<Link>> = take(f, "links", "a list of links such as {\"wiki\": \"a/b\"}")?;
    let team: Option<String> = take(f, "team", "a text")?;
    let raw = RawEvent {
        kind: take(f, "type", KINDS)?
            .or(defaults.kind)
            .ok_or("the event has no type, and this source has no default")?,
        id: id.0,
        time: take(f, "time", "a text")?.ok_or_else(|| missing("time"))?,
        people: people
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.0)
            .collect(),
        lang: take(f, "lang", "a text")?,
        team: team.filter(|t| !t.is_empty()).or(defaults.team.clone()),
        title: take(f, "title", "a text")?,
        content: take(f, "content", "a text")?.ok_or_else(|| missing("content"))?,
        links: links
            .unwrap_or_default()
            .into_iter()
            .map(|l| (l.kind, l.target))
            .collect(),
    };
    let hints = take_hints(f)?;
    match f.keys().next() {
        None => Ok((raw, hints)),
        Some(name) if is_name(name) => Err(format!("the field `{name}` is not known")),
        Some(_) => Err("the event has a field that is not known".into()),
    }
}

/// True when a key looks like the name of a field. Another one can be a text
/// that landed in the wrong place.
fn is_name(key: &str) -> bool {
    key.chars().count() <= 40 && key.chars().all(|c| c.is_alphanumeric() || "_-".contains(c))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn one(v: Value) -> Result<RawEvent, String> {
        let defaults = Defaults {
            kind: Some(EventKind::Doc),
            team: Some("payments".into()),
        };
        read("legacy-wiki", &defaults, v).map(|(raw, _)| raw)
    }

    #[test]
    fn defaults_fill_only_what_is_missing() {
        let e = one(json!({"id": 42, "time": "2026-12-05", "content": "x", "people": ["a", 7]}))
            .unwrap();
        assert_eq!((e.id.as_str(), e.kind), ("42", EventKind::Doc));
        assert_eq!(e.team.as_deref(), Some("payments"));
        assert_eq!(e.people, ["a", "7"]);
        let e = one(json!({
            "source": "legacy-wiki", "type": "chat", "team": "ops",
            "id": "a", "time": "2026-12-05", "content": "x",
            "links": [{"url": "https://wiki.example.com/a"}],
        }))
        .unwrap();
        assert_eq!((e.kind, e.team.as_deref()), (EventKind::Chat, Some("ops")));
        assert_eq!(e.links[0].0, "url");
    }

    #[test]
    fn bad_events_name_the_field_and_not_the_value() {
        let base = |field: &str, value: Value| {
            let mut v = json!({"id": "a", "time": "2026-12-05", "content": "x"});
            v[field] = value;
            one(v).unwrap_err()
        };
        let hints = |field: &str| base("hints", json!({"title": "x", field: ["MARK"]}));
        for (error, want) in [
            (base("source", json!("MARK")), "another source"),
            (base("source", json!(["MARK"])), "`source` is not a text"),
            (base("tema", json!("MARK")), "`tema` is not known"),
            (base("MARK MARK", json!(1)), "a field that is not known"),
            (
                base("type", json!("MARK")),
                "`type` is not one of meeting, ",
            ),
            (
                base("id", json!(1.5)),
                "`id` is not a text or a whole number",
            ),
            (base("id", json!({"MARK": 1})), "`id` is not"),
            (base("id", Value::Null), "no `id`"),
            (base("time", json!(["MARK"])), "`time` is not a text"),
            (
                base("content", json!({"MARK": 1})),
                "`content` is not a text",
            ),
            (base("title", json!(["MARK"])), "`title` is not a text"),
            (base("people", json!("MARK")), "`people` is not a list"),
            (
                base("people", json!([{"MARK": 1}])),
                "`people` is not a list",
            ),
            (base("links", json!("MARK")), "`links` is not a list"),
            (
                base("links", json!([{"MARK": ["MARK"]}])),
                "`links` is not a list",
            ),
            (
                base("submitted_by", json!("emp-1")),
                "`submitted_by` is not known",
            ),
            (base("hints", json!("MARK")), "`hints` is not a map"),
            (
                base("hints", json!({"action": "MARK"})),
                "`hints.action` is not `log`",
            ),
            (hints("card"), "`hints.card` is not the id of a card"),
            (
                base("hints", json!({"card": "MARK"})),
                "`hints.card` is not the id of a card",
            ),
            (hints("kind"), "`hints.kind` is not one of"),
            (hints("status"), "`hints.status` is not `decided`"),
            (hints("decided"), "`hints.decided` is not a day"),
            (hints("owner"), "`hints.owner` is not a text"),
        ] {
            assert!(error.contains(want), "{want}: {error}");
            assert!(!error.contains("MARK"), "{error}");
        }
        assert!(one(json!("text")).unwrap_err().contains("map of fields"));
        let v = json!({"id": "a", "time": "2026-12-05", "content": "x"});
        let e = read("s", &Defaults::default(), v).unwrap_err();
        assert!(e.contains("no type"), "{e}");
    }

    /// The parser knows all types. The list for people must have them too.
    #[test]
    fn the_list_of_types_is_complete() {
        let e = serde_json::from_value::<EventKind>(json!("?")).unwrap_err();
        let known = e.to_string();
        let known: Vec<&str> = known.split('`').skip(3).step_by(2).collect();
        assert_eq!(known.len(), 8, "{e}");
        for kind in known {
            assert!(KINDS.contains(kind), "{kind}");
        }
    }
}
