//! The store as the engine reads it: the text of a card counts only while it
//! fits its hash. Git has the same hash. So a text that somebody changed in the
//! database, past all pull requests, is found the next time it is read.
//!
//! Such a text is like a missing one: nobody gets it, and no review uses it.
//! The first read that finds it writes it to the audit log. The merge bot tells
//! the admins, and [`Engine::health`] shows it until the text is right again or
//! gone.
//!
//! The pointer of such a card is still good. What needs only pointers reads
//! `Engine::unchecked`, so the card can still be moved, hidden and deleted.
//!
//! What changes the store also goes through here: a pass does it only in its
//! turn (see [`crate::turn`]). And no vector gets in that the model of the other
//! vectors did not make (see [`crate::vectors`]).

use crate::engine::{Engine, audit_entry, ns};
use crate::turn::still_ours;
use crate::vectors;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardContent, CardRecord, CardVersion, Pointer};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Clock, Embedder, Hit, Hold, Notice, PrRecord, SearchScope,
    SourceDoc, Store,
};
use ygg_core::text::counted;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};

/// The note about a text that does not fit its hash. The hash is its key.
#[derive(Serialize, Deserialize)]
struct Changed {
    card: CardId,
    /// The admins know about it.
    told: bool,
}

/// True when the text of a merged card is not the one that was merged.
pub(crate) fn is_changed(card: &CardRecord) -> bool {
    card.content.hash() != card.pointer.hash
}

pub(crate) struct Checked {
    pub inner: Arc<dyn Store>,
    pub clock: Arc<dyn Clock>,
    pub embedder: Arc<dyn Embedder>,
}

impl Checked {
    async fn fits(&self, hash: &ContentHash, card: &CardId, content: &CardContent) -> bool {
        let fits = content.hash() == *hash;
        if !fits && let Err(e) = self.note(hash, card).await {
            tracing::error!(card = %card, error = %e, "cannot note that a text was changed");
        }
        fits
    }

    async fn note(&self, hash: &ContentHash, card: &CardId) -> Result<()> {
        let known = self.inner.kv_get(ns::CHANGED, hash.as_str()).await?;
        if known.is_some() {
            return Ok(());
        }
        tracing::error!(card = %card, hash = %hash, "the text of a card does not fit its hash: somebody changed it in the database");
        let what = "error.changed_content";
        let detail = json!({ "hash": hash });
        let entry = audit_entry(self.clock.now(), "system", what, card.as_str(), detail);
        self.inner.audit(entry).await?;
        let note = json!(Changed {
            card: card.clone(),
            told: false
        });
        self.inner.kv_put(ns::CHANGED, hash.as_str(), note).await
    }

    async fn only_fitting(&self, cards: Vec<CardRecord>) -> Vec<CardRecord> {
        let mut out = Vec::with_capacity(cards.len());
        for card in cards {
            let p = &card.pointer;
            if self.fits(&p.hash, &p.id, &card.content).await {
                out.push(card);
            }
        }
        out
    }
}

macro_rules! store {
    (
        checked { $($checked:tt)* }
        in_turn { $($change:ident($($what:ident: $kind:ty),*);)* }
        passed_on { $($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)* }
    ) => {
        #[async_trait]
        impl Store for Checked {
            $($checked)*
            $(async fn $change(&self, $($what: $kind),*) -> Result<()> {
                still_ours().await?;
                self.inner.$change($($what),*).await
            })*
            $(async fn $name(&self, $($arg: $ty),*) -> Result<$out> {
                self.inner.$name($($arg),*).await
            })*
        }
    };
}

store! {
    checked {
        async fn get_version(&self, hash: &ContentHash) -> Result<Option<CardVersion>> {
            let Some(version) = self.inner.get_version(hash).await? else {
                return Ok(None);
            };
            let fits = self.fits(hash, &version.content.id, &version.content).await;
            Ok(fits.then_some(version))
        }

        async fn put_version(&self, v: CardVersion) -> Result<()> {
            still_ours().await?;
            if !v.embedding.is_empty() {
                vectors::check_model(&*self.inner, &*self.embedder).await?;
            }
            self.inner.put_version(v).await
        }

        async fn without_vector(&self, limit: usize) -> Result<Vec<(ContentHash, CardContent)>> {
            let versions = self.inner.without_vector(limit).await?;
            for (hash, content) in &versions {
                self.fits(hash, &content.id, content).await;
            }
            Ok(versions)
        }

        async fn get_card(&self, id: &CardId) -> Result<Option<CardRecord>> {
            let card = self.inner.get_card(id).await?;
            Ok(self.only_fitting(card.into_iter().collect()).await.pop())
        }

        async fn get_cards(&self, ids: &[CardId]) -> Result<Vec<CardRecord>> {
            let cards = self.inner.get_cards(ids).await?;
            Ok(self.only_fitting(cards).await)
        }

        async fn cards_in_node(&self, node: &NodeId) -> Result<Vec<CardRecord>> {
            let cards = self.inner.cards_in_node(node).await?;
            Ok(self.only_fitting(cards).await)
        }

        async fn replaced_by(&self, id: &CardId) -> Result<Vec<CardRecord>> {
            let cards = self.inner.replaced_by(id).await?;
            Ok(self.only_fitting(cards).await)
        }

        async fn apply_pointer(&self, node: &NodeId, pointer: &Pointer) -> Result<Applied> {
            still_ours().await?;
            self.inner.apply_pointer(node, pointer).await
        }

        async fn replace_source(&self, doc: SourceDoc, known: Option<&SourceDoc>) -> Result<bool> {
            still_ours().await?;
            self.inner.replace_source(doc, known).await
        }
    }
    in_turn {
        forget_vectors();
        set_vector(hash: &ContentHash, vector: Vec<f32>);
        forget_zero_vectors();
        set_version_pr(hash: &ContentHash, pr: Option<&str>);
        discard_version(hash: &ContentHash);
        drop_old_versions(id: &CardId);
        remove_card(id: &CardId, at: DateTime<Utc>);
        set_hidden(id: &CardId, hidden: bool);
        put_source(doc: SourceDoc);
        delete_source(key: &str);
        put_node(node: &NodeMeta);
        remove_node(id: &NodeId);
        put_hold(hold: Hold);
        remove_hold(id: &str);
        put_pr(record: &PrRecord);
        kv_put(ns: &str, key: &str, value: Value);
        kv_delete(ns: &str, key: &str);
    }
    passed_on {
        staged_before(before: DateTime<Utc>) -> Vec<(ContentHash, Option<String>)>;
        has_versions() -> bool;
        count_without_vector() -> u64;
        count_zero_vectors() -> u64;
        deleted_cards(ids: &[CardId]) -> Vec<CardId>;
        card_count() -> u64;
        search_vector(query: &[f32], k: usize, scope: SearchScope) -> Vec<Hit>;
        search_nodes(query: &[f32], nodes: &[NodeId]) -> Vec<Hit>;
        search_cards(query: &[f32], cards: &[CardId]) -> Vec<Hit>;
        search_text(query: &str, k: usize, also: &[CardId], scope: SearchScope) -> Vec<Hit>;
        get_source(key: &str) -> Option<SourceDoc>;
        find_source_by_hash(content_hash: &str) -> Option<SourceDoc>;
        nodes() -> Vec<NodeMeta>;
        get_hold(id: &str) -> Option<Hold>;
        list_holds() -> Vec<Hold>;
        hold_ids(owners: Option<&[String]>) -> Vec<String>;
        holds_about(names: &[String]) -> Vec<Hold>;
        get_pr(id: &str) -> Option<PrRecord>;
        list_prs(pending: bool) -> Vec<PrRecord>;
        prs_about(names: &[String]) -> Vec<PrRecord>;
        audit(entry: AuditEntry) -> ();
        audit_query(query: &AuditQuery) -> Vec<AuditEntry>;
        drop_reads_before(before: DateTime<Utc>) -> u64;
        kv_get(ns: &str, key: &str) -> Option<Value>;
        kv_list(ns: &str) -> Vec<(String, Value)>;
        incr(key: &str, by: u64, ttl: Duration) -> u64;
        try_lease(name: &str, holder: &str, ttl: Duration) -> bool;
    }
}

impl Engine {
    /// The error for a card that nobody can read. It says why, when somebody
    /// changed the text.
    pub(crate) async fn no_card(&self, id: &CardId) -> Error {
        let why = match self.unchecked.get_card(id).await {
            Ok(Some(_)) => {
                ": its text was changed in the database. An admin must restore or delete it"
            }
            _ => "",
        };
        Error::not_found(format!("card {id}{why}"))
    }

    /// The merged cards that nobody can read, because their text was changed.
    pub(crate) async fn changed_cards(&self) -> Result<BTreeSet<CardId>> {
        let mut out = BTreeSet::new();
        for (_, note) in self.store.kv_list(ns::CHANGED).await? {
            // The note can be about an older or a waiting text of the card.
            let id = serde_json::from_value::<Changed>(note)?.card;
            let card = self.unchecked.get_card(&id).await?;
            if card.is_some_and(|card| is_changed(&card)) {
                out.insert(id);
            }
        }
        Ok(out)
    }

    /// A text that is gone counts as long as its card needs it.
    async fn still_changed(&self, hash: &str, card: &CardId) -> Result<bool> {
        let hash = ContentHash::parse(hash)?;
        if let Some(version) = self.unchecked.get_version(&hash).await? {
            return Ok(version.content.hash() != hash);
        }
        let card = self.unchecked.get_card(card).await?;
        Ok(card.is_some_and(|c| c.pointer.hash == hash))
    }

    /// Tell the admins one time about each text that was found changed. The
    /// note about it goes when the text is right again or gone.
    pub(crate) async fn tell_changed(&self) -> Result<()> {
        let mut new = Vec::new();
        for (hash, note) in self.store.kv_list(ns::CHANGED).await? {
            let note: Changed = serde_json::from_value(note)?;
            if !note.told {
                new.push((hash, note.card));
            } else if !self.still_changed(&hash, &note.card).await? {
                self.store.kv_delete(ns::CHANGED, &hash).await?;
            }
        }
        if new.is_empty() {
            return Ok(());
        }
        let cards: BTreeSet<&CardId> = new.iter().map(|(_, card)| card).collect();
        self.notifier
            .notify(Notice {
                kind: "changed_content".into(),
                to: "admin".into(),
                title: format!(
                    "The text of {} does not fit its hash: somebody changed it in the database",
                    counted(cards.len(), "card")
                ),
                detail: json!({ "cards": cards }),
            })
            .await;
        for (hash, card) in new {
            let note = json!(Changed { card, told: true });
            self.store.kv_put(ns::CHANGED, &hash, note).await?;
        }
        Ok(())
    }
}
