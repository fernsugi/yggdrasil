//! The one way in for the events of every connector kind.
//!
//! The host sets the source, never the connector. People ids of the source
//! system are mapped to person ids, so raw account names and e-mail
//! addresses never reach cards. The caller of the engine holds only the
//! ingest permission.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use ygg_core::event::{Event, HintAction, Hints, Link, MAX_ID_BYTES, parse_time};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, Scope, check_person};

use crate::sandbox::{RawEvent, Redactor};

/// Source names that connectors cannot use: `harness` marks what people and
/// agents log through the gateway.
pub const RESERVED_SOURCES: [&str; 1] = ["harness"];

/// Link kinds that connectors cannot use. Yggdrasil writes them itself to
/// say where a card comes from and who confirmed it.
pub const RESERVED_LINKS: [&str; 2] = ["source", "confirmed-by"];

/// Most reasons that one batch keeps, and the size of a reason in bytes. The
/// events come from outside: what is written about them must not need more
/// memory than they do.
const MAX_REASONS: usize = 10;
const MAX_REASON_BYTES: usize = 500;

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
    /// Number of events that can never be taken.
    pub refused_count: usize,
    /// The first of them: the start of their id and the reason.
    pub refused: Vec<(String, String)>,
}

impl Submitted {
    /// Count events that were refused, and keep the first reasons.
    pub(crate) fn refuse(&mut self, events: Vec<(String, String)>) {
        self.refused_count += events.len();
        let room = MAX_REASONS.saturating_sub(self.refused.len());
        self.refused.extend(events.into_iter().take(room));
    }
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
        self.submit_from(events, &Redactor::default()).await
    }

    /// The same for events of a caller that has read `secrets`. The ids and
    /// the reasons do not have them.
    pub(crate) async fn submit_from(
        &self,
        events: Vec<RawEvent>,
        secrets: &Redactor,
    ) -> Result<Submitted> {
        let mut out = Submitted::default();
        for raw in events {
            let id = secrets.clean_start(&raw.id, MAX_ID_BYTES);
            let result = match self.prepare(raw, None).await {
                Ok(event) => self.engine.submit(&self.actor, event).await,
                Err(e) => Err(e),
            };
            match result {
                Ok(_) => out.accepted += 1,
                Err(Error::Invalid(reason)) => {
                    let reason = secrets.clean_start(&reason, MAX_REASON_BYTES);
                    out.refuse(vec![(id, reason)]);
                }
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
            .ok_or_else(|| Error::invalid("the time is not in RFC 3339"))?
            // Nothing is said later than it comes in. With a wrong date in the
            // future it would win against every later decision.
            .min(self.engine.now());
        Event::check_lists(raw.people.len(), raw.links.len())?;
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
            lang: raw.lang,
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
        }
        .without_long_fields();
        event.validate()?;
        Ok(event)
    }

    /// The person ids, each one once and in the given order.
    async fn people_ids(&self, given: &[String]) -> Result<Vec<String>> {
        let ids = match self.people {
            People::External => self.engine.resolve_people(&self.source, given).await?,
            People::Mapped => {
                given.iter().try_for_each(|p| check_person(p))?;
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
