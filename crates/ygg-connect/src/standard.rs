//! Reads the standard event format (docs/connectors.md, section 2) from
//! JSON and YAML. The webhook receiver and the drop folders use it.
//!
//! One document holds one event or a list of events. A list is taken as a
//! whole or not at all.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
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

/// One event as an in-house system writes it.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    source: Option<String>,
    #[serde(rename = "type")]
    kind: Option<EventKind>,
    id: Id,
    time: String,
    people: Option<Vec<Id>>,
    lang: Option<String>,
    team: Option<String>,
    title: Option<String>,
    content: String,
    links: Option<Vec<Link>>,
    hints: Option<Hints>,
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
            return Err(bad(format!("the id {:?} is there twice", event.id)));
        }
        out.push(event);
    }
    Ok(out)
}

fn read(
    source: &str,
    defaults: &Defaults,
    item: Value,
) -> Result<(RawEvent, Option<Hints>), String> {
    if !item.is_object() {
        return Err("an event must be a map of fields".into());
    }
    let e: Incoming = serde_json::from_value(item).map_err(|e| e.to_string())?;
    if let Some(named) = &e.source
        && named != source
    {
        return Err(format!(
            "the event names the source {named:?}, but this is the source {source:?}"
        ));
    }
    let kind = e
        .kind
        .or(defaults.kind)
        .ok_or("the event has no type, and this source has no default")?;
    let raw = RawEvent {
        kind,
        id: e.id.0,
        time: e.time,
        people: e
            .people
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.0)
            .collect(),
        lang: e.lang,
        team: e.team.filter(|t| !t.is_empty()).or(defaults.team.clone()),
        title: e.title,
        content: e.content,
        links: e
            .links
            .unwrap_or_default()
            .into_iter()
            .map(|l| (l.kind, l.target))
            .collect(),
    };
    Ok((raw, e.hints))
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
    fn bad_events_say_why() {
        let base = |extra: Value| {
            let mut v = json!({"id": "a", "time": "2026-12-05", "content": "x"});
            for (k, x) in extra.as_object().unwrap() {
                v[k] = x.clone();
            }
            one(v).unwrap_err()
        };
        assert!(base(json!({"source": "other"})).contains("names the source"));
        assert!(base(json!({"tema": "x"})).contains("tema"));
        assert!(base(json!({"type": "gossip"})).contains("gossip"));
        assert!(base(json!({"id": 1.5})).contains("whole number"));
        assert!(base(json!({"submitted_by": "emp-1"})).contains("submitted_by"));
        assert!(one(json!("text")).unwrap_err().contains("map of fields"));
        let v = json!({"id": "a", "time": "2026-12-05", "content": "x"});
        let e = read("s", &Defaults::default(), v).unwrap_err();
        assert!(e.contains("no type"), "{e}");
    }
}
