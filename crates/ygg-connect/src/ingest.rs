//! The one way in for the events of every connector kind.
//!
//! The host sets the source, never the connector. People ids of the source
//! system are mapped to person ids, so raw account names and e-mail
//! addresses never reach cards. The caller of the engine holds only the
//! ingest permission.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use ygg_core::event::{Event, HintAction, Hints, Link, parse_time};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, Scope};

use crate::sandbox::RawEvent;

/// Source names that connectors cannot use: `harness` marks what people and
/// agents log through the gateway.
pub const RESERVED_SOURCES: [&str; 1] = ["harness"];

/// Link kinds that connectors cannot use. Yggdrasil writes them itself to
/// say where a card comes from and who confirmed it.
pub const RESERVED_LINKS: [&str; 2] = ["source", "confirmed-by"];

/// Most people and most links of one event.
pub(crate) const MAX_PEOPLE: usize = 500;
const MAX_LINKS: usize = 200;

/// Longest person id, in bytes.
const MAX_PERSON_BYTES: usize = 128;

/// What the people ids in the events of a source are.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum People {
    /// Ids of the source system. The engine maps them to person ids, and an
    /// unknown id becomes an opaque `ext-` id.
    #[default]
    External,
    /// Person ids already. They are used as they are.
    Mapped,
}

/// Submits events for one source.
#[derive(Clone)]
pub struct Ingest {
    engine: Arc<Engine>,
    source: String,
    actor: Actor,
    people: People,
}

/// What happened to a batch of events.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Submitted {
    /// Events that the engine took. The queue drops the ones it already has.
    pub accepted: usize,
    /// Events that can never be taken: their id and the reason.
    pub refused: Vec<(String, String)>,
}

/// Why [`Ingest::submit_prepared`] stopped.
#[derive(Debug)]
pub struct Stopped {
    /// Keys of the events that the queue has now. The next event in the list
    /// caused the error.
    pub taken: Vec<String>,
    /// [`Error::Invalid`] when the queue can never take the event, for
    /// example because it is too large. With any other error, submit the
    /// whole list again later: the queue drops the repeats.
    pub error: Error,
}

impl Ingest {
    /// Submit events for `source`. The engine sees a caller with the same
    /// name that holds only the ingest permission.
    pub fn new(engine: Arc<Engine>, source: &str) -> Result<Self> {
        if RESERVED_SOURCES.contains(&source) {
            return Err(Error::invalid(format!(
                "the source name {source:?} is reserved"
            )));
        }
        Ok(Self {
            engine,
            source: source.to_string(),
            actor: Actor {
                id: source.to_string(),
                groups: BTreeSet::new(),
                scopes: [Scope::Ingest].into(),
            },
            people: People::External,
        })
    }

    /// Say what the people ids in the events are.
    pub fn with_people(mut self, people: People) -> Self {
        self.people = people;
        self
    }

    /// The source of all events that go through here.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Submit events in order. An event with bad fields is refused and the
    /// others go on, so one bad item cannot block a source for ever. Any
    /// other error stops the batch: submit the whole batch again later.
    pub async fn submit(&self, events: Vec<RawEvent>) -> Result<Submitted> {
        let mut out = Submitted::default();
        for raw in events {
            let id = raw.id.clone();
            let result = match self.prepare(raw, None).await {
                Ok(event) => self.engine.submit(&self.actor, event).await,
                Err(e) => Err(e),
            };
            match result {
                Ok(_) => out.accepted += 1,
                Err(Error::Invalid(reason)) => out.refused.push((id, reason)),
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    /// Submit events that [`Ingest::prepare`] made, in order. Gives their
    /// keys (`source:id`).
    pub async fn submit_prepared(
        &self,
        events: Vec<Event>,
    ) -> std::result::Result<Vec<String>, Stopped> {
        let mut taken = Vec::with_capacity(events.len());
        for event in events {
            match self.engine.submit(&self.actor, event).await {
                Ok(key) => taken.push(key),
                Err(error) => return Err(Stopped { taken, error }),
            }
        }
        Ok(taken)
    }

    /// Turn a raw event into a standard event: set the source, map the
    /// people and check every field. Nothing is submitted. A bad field gives
    /// [`Error::Invalid`]; any other error comes from the store.
    pub async fn prepare(&self, raw: RawEvent, hints: Option<Hints>) -> Result<Event> {
        let time = parse_time(&raw.time)
            .ok_or_else(|| Error::invalid(format!("the time {:?} is not RFC 3339", raw.time)))?;
        if raw.people.len() > MAX_PEOPLE || raw.links.len() > MAX_LINKS {
            return Err(Error::invalid("too many people or links"));
        }
        if let Some((kind, _)) = raw
            .links
            .iter()
            .find(|(k, _)| RESERVED_LINKS.contains(&k.trim().to_lowercase().as_str()))
        {
            return Err(Error::invalid(format!(
                "the link kind {kind:?} is reserved"
            )));
        }
        if let Some(h) = &hints {
            if h.action == HintAction::Confirm {
                return Err(Error::invalid(
                    "only a person can confirm a card, a source system cannot",
                ));
            }
            if h.owner.as_deref().is_some_and(|o| o.contains('@')) {
                return Err(Error::invalid("hints.owner must be a team or person id"));
            }
        }
        let event = Event {
            source: self.source.clone(),
            kind: raw.kind,
            id: raw.id,
            time,
            people: self.people_ids(&raw.people).await?,
            lang: raw.lang.filter(|l| !l.is_empty()),
            team: raw.team.filter(|t| !t.is_empty()),
            title: raw.title.filter(|t| !t.is_empty()),
            content: raw.content,
            links: raw
                .links
                .into_iter()
                .map(|(kind, target)| Link::new(kind, target))
                .collect(),
            hints,
            submitted_by: None,
        };
        event.validate()?;
        Ok(event)
    }

    /// The person ids, each one once and in the given order.
    async fn people_ids(&self, given: &[String]) -> Result<Vec<String>> {
        let ids = match self.people {
            People::External => self.engine.resolve_people(&self.source, given).await?,
            People::Mapped => {
                let bad = |p: &&String| {
                    p.trim().is_empty()
                        || p.len() > MAX_PERSON_BYTES
                        || p.contains('@')
                        || p.chars().any(char::is_control)
                };
                if given.iter().any(|p| bad(&p)) {
                    // The text does not repeat the id: it can be an address.
                    return Err(Error::invalid(
                        "people must be person ids, not e-mail addresses or empty text",
                    ));
                }
                given.to_vec()
            }
        };
        let mut seen = BTreeSet::new();
        Ok(ids
            .into_iter()
            .filter(|id| seen.insert(id.clone()))
            .collect())
    }
}
