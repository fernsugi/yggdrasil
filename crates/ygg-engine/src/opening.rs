//! A pull request is opened in the forge, and then it goes on record. Between
//! the two the process can stop, or the answer of the forge can get lost. So
//! what we ask for is noted first. With the note the pull request is found
//! again, with its events and texts, and nobody else's is taken for ours: the
//! name of a branch is no proof.

use crate::admin::{Refused, noted_card};
use crate::again::hold_id;
use crate::engine::{Engine, ns};
use crate::off_record::forget_event;
use crate::review::{GAVE, OUTDATED, REJECTED, brought_by, described, released};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::Result;
use ygg_core::card::CardContent;
use ygg_core::event::Event;
use ygg_core::ids::{ContentHash, from_store, sha256_hex};
use ygg_core::ports::{Delivery, PrInfo, PrKind, PrRecord, PrState};
use ygg_core::repo::FileChange;

/// A branch for this change when its own name is taken.
pub(crate) fn other_name(name: &str) -> String {
    let end = uuid::Uuid::new_v4().simple().to_string();
    format!("{name}-{}", &end[..6])
}

/// What we ask the forge for.
#[derive(Serialize, Deserialize)]
struct Opening {
    /// The record. Only the forge knows the id and the commit.
    record: PrRecord,
    /// The files that it writes, with a hash of the content. `None`: deleted.
    files: BTreeMap<String, Option<String>>,
}

impl Opening {
    /// A note that another version wrote can be unreadable. It does not count.
    fn read(note: serde_json::Value) -> Option<Self> {
        serde_json::from_value(note).ok()
    }
}

impl Engine {
    /// Note what we ask the forge for next. `name` stands for the change: the
    /// same change has the same name in each try.
    pub(crate) async fn note_opening(
        &self,
        name: &str,
        record: &PrRecord,
        changes: &[FileChange],
    ) -> Result<()> {
        let files = changes.iter().map(|c| {
            let hash = c.content.as_deref().map(sha256_hex);
            (c.path.clone(), hash)
        });
        let opening = Opening {
            record: record.clone(),
            files: files.collect(),
        };
        let note = serde_json::to_value(opening)?;
        let before = self.store.kv_get(ns::OPENING, name).await?;
        self.store.kv_put(ns::OPENING, name, note).await?;
        // The forge did not have the earlier try. From now on nobody would take
        // it for ours.
        match before.and_then(Opening::read) {
            Some(before) => self.discard(&before.record.staged, None).await,
            None => Ok(()),
        }
    }

    /// The texts that the forge can have in a pull request that is not on record. A note
    /// about one that is on record goes: the store went away before that, or the process
    /// stopped. From then on the record says which texts are needed.
    pub(crate) async fn asked_for(&self) -> Result<BTreeSet<ContentHash>> {
        let mut asked = BTreeSet::new();
        let notes = self.store.kv_list(ns::OPENING).await?;
        if notes.is_empty() {
            return Ok(asked);
        }
        let open = self.store.list_prs(true).await?;
        for (name, note) in notes {
            let Some(Opening { record, .. }) = Opening::read(note) else {
                continue;
            };
            if open.iter().any(|known| known.branch == record.branch) {
                self.store.kv_delete(ns::OPENING, &name).await?;
            } else {
                asked.extend(record.staged);
            }
        }
        Ok(asked)
    }

    /// The forge has the pull request: put it on record.
    pub(crate) async fn put_opened(
        &self,
        name: &str,
        mut record: PrRecord,
        info: &PrInfo,
    ) -> Result<PrRecord> {
        if let Some(known) = self.store.get_pr(&info.id).await? {
            // Another worker found it. It can even be merged by now.
            self.store.kv_delete(ns::OPENING, name).await?;
            return Ok(known);
        }
        record.id = info.id.clone();
        record.head = info.head_commit.clone();
        described(&mut record);
        self.audit(
            record.author.as_deref().unwrap_or("pipeline"),
            "pr.open",
            &record.id,
            json!({ "kind": record.kind.as_str(), "team": record.team, "branch": record.branch, "ops": record.ops.len() }),
        )
        .await;
        // Before the record is there: when this one replaces another pull
        // request, the end of that one must not delete the text.
        for hash in &record.staged {
            self.store.set_version_pr(hash, Some(&record.id)).await?;
        }
        self.store.put_pr(&record).await?;
        self.check_sources(record.sources.iter().map(String::as_str))
            .await?;
        self.store.kv_delete(ns::OPENING, name).await?;
        Ok(record)
    }

    /// The open pull request of an earlier try, when the forge has it and we
    /// did not hear about it.
    pub(crate) async fn opened_before(&self, name: &str) -> Result<Option<PrRecord>> {
        let note = self.store.kv_get(ns::OPENING, name).await?;
        let Some(Opening { record, files }) = note.and_then(Opening::read) else {
            return Ok(None);
        };
        let Some(info) = self.forge.find_pr(&record.branch).await? else {
            // The forge can still work on it, so the note stays.
            return Ok(None);
        };
        let known = self.store.get_pr(&info.id).await?;
        if known.is_none() && info.state == PrState::Closed {
            // It was never on record, so nobody decided about it. That is no
            // refusal: the change gets another one.
            return Ok(None);
        }
        if known.is_none() && self.has_files(&info, &files).await? {
            let record = self.put_opened(name, record, &info).await?;
            if let Some(hold) = released(&record) {
                // Its owner heard only that something went wrong. But the
                // release worked, so there is nothing left to decide.
                self.move_sources(None, &record).await?;
                self.store.remove_hold(hold).await?;
            }
            return Ok(Some(record));
        }
        self.store.kv_delete(ns::OPENING, name).await?;
        match known {
            Some(known) => self.if_same(&known, &record).await,
            None => Ok(None),
        }
    }

    /// The open pull request that is on record for this change already. Its branch can
    /// have an end of its own, see [`other_name`].
    pub(crate) async fn on_record_as(
        &self,
        name: &str,
        asked: &PrRecord,
    ) -> Result<Option<PrRecord>> {
        for known in self.store.list_prs(true).await? {
            let end = known.branch.strip_prefix(name);
            if end.is_some_and(|end| end.is_empty() || end.starts_with('-'))
                && let Some(known) = self.if_same(&known, asked).await?
            {
                return Ok(Some(known));
            }
        }
        Ok(None)
    }

    /// This pull request, or the last one that it was built again as, if it brings what we
    /// ask for. An older one with the same name can wait for its end: people refused it, it
    /// does not fit any more, its events left it, or what they gave went to its owner.
    async fn if_same(&self, known: &PrRecord, asked: &PrRecord) -> Result<Option<PrRecord>> {
        let Some(known) = self.last_rebuild(&known.id).await? else {
            return Ok(None);
        };
        let ends = |mark: &&str| known.flags.contains(*mark);
        let same = known.kind != PrKind::External
            && known.state == PrState::Open
            && ![OUTDATED, REJECTED].iter().any(ends)
            && asked.sources.iter().all(|key| known.sources.contains(key))
            && (asked.kind != PrKind::Ingest || self.has_what_they_gave(&known, asked).await?);
        Ok(same.then_some(known))
    }

    /// Does each event that gives a card in the change that we ask for give one in the
    /// known pull request too?
    async fn has_what_they_gave(&self, known: &PrRecord, asked: &PrRecord) -> Result<bool> {
        let (has, wants) = (self.contents(known).await?, self.contents(asked).await?);
        let backs = |texts: &[CardContent], key: &str| {
            texts.iter().any(|c| c.source_keys().any(|k| k == key))
        };
        let mut events = asked.sources.iter();
        Ok(events.all(|key| backs(&has, key) || !backs(&wants, key)))
    }

    /// Does a pull request have the files that we asked for, and no others?
    async fn has_files(
        &self,
        info: &PrInfo,
        files: &BTreeMap<String, Option<String>>,
    ) -> Result<bool> {
        let changed = self.forge.pr_paths(&info.id).await?;
        if !changed.iter().all(|path| files.contains_key(path)) {
            return Ok(false);
        }
        for (path, hash) in files {
            let content = self.forge.read(&info.head_commit, path).await?;
            if content.map(sha256_hex) != *hash {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Find the pull requests that these events have already. The events are in
    /// our hands now, so nobody else still works on them. Gives the ids.
    pub(crate) async fn find_opened(&self, deliveries: &[Delivery]) -> Result<Vec<String>> {
        let mut found = Vec::new();
        let notes = self.store.kv_list(ns::OPENING).await?;
        if notes.is_empty() {
            return Ok(found);
        }
        let events = deliveries.iter().map(|d| from_store::<Event>(&d.payload));
        let events = events.filter_map(|e| e.ok());
        let keys: BTreeSet<String> = events.map(|e| e.key()).collect();
        for (name, note) in notes {
            let sources = Opening::read(note).map(|o| o.record.sources);
            if !sources.into_iter().flatten().any(|key| keys.contains(&key)) {
                continue;
            }
            match self.opened_before(&name).await {
                Ok(record) => found.extend(record.map(|r| r.id)),
                // One bad pull request does not stop the other events.
                Err(e) => self.note_error("pipeline.find_opened", &name, &e).await,
            }
        }
        Ok(found)
    }

    /// A pull request has a branch name of ours and is not on record. Did we
    /// ask for it? Then it goes on record as what it is.
    pub(crate) async fn is_opening(&self, info: &PrInfo) -> Result<bool> {
        for (name, note) in self.store.kv_list(ns::OPENING).await? {
            if Opening::read(note).is_some_and(|o| o.record.branch == info.branch) {
                return Ok(self.opened_before(&name).await?.is_some());
            }
        }
        Ok(false)
    }

    /// An event is off the record. So the notes do not say who sent it.
    pub(crate) async fn forget_sender(&self, key: &str) -> Result<()> {
        for (name, note) in self.store.kv_list(ns::OPENING).await? {
            if let Some(mut opening) = Opening::read(note)
                && opening.record.sources.iter().any(|k| k == key)
                && forget_event(&mut opening.record)
            {
                let note = serde_json::to_value(opening)?;
                self.store.kv_put(ns::OPENING, &name, note).await?;
            }
        }
        Ok(())
    }

    /// Forget what never got an answer. The texts of these changes are deleted
    /// at the same time.
    pub(crate) async fn forget_openings(&self, before: DateTime<Utc>) -> Result<()> {
        for (name, note) in self.store.kv_list(ns::OPENING).await? {
            if Opening::read(note).is_none_or(|o| o.record.created < before) {
                self.store.kv_delete(ns::OPENING, &name).await?;
            }
        }
        // So a release that nobody heard of is not found any more either.
        let open = self.store.list_prs(true).await?;
        let gave = |r: &PrRecord, hold: &str| {
            let cards = brought_by(r).into_iter().filter(|_| r.flags.contains(GAVE));
            cards
                .into_iter()
                .any(|c| hold_id(&r.id, c.as_str()) == hold)
        };
        for (hold, at) in self.store.kv_list(ns::TAKEN_BACK).await? {
            let new = serde_json::from_value(at).is_ok_and(|at: DateTime<Utc>| at >= before);
            let waits = |r: &PrRecord| released(r) == Some(&hold) || gave(r, &hold);
            if !new && !open.iter().any(waits) {
                self.store.kv_delete(ns::TAKEN_BACK, &hold).await?;
            }
        }
        for (key, note) in self.store.kv_list(ns::REFUSED).await? {
            let new = serde_json::from_value::<Refused>(note).is_ok_and(|r| r.at >= before);
            let has_it = |r: &PrRecord| r.names().contains(noted_card(&key));
            if !new && !open.iter().any(has_it) {
                self.store.kv_delete(ns::REFUSED, &key).await?;
            }
        }
        Ok(())
    }
}
