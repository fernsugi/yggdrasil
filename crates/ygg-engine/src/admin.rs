//! Administration. There is no admin screen: these methods are the tools
//! that agents (and people through their agents) call. Every change they
//! make becomes a pull request. The only exception is the emergency stop,
//! which acts at once.

use crate::actor::{Actor, Scope};
use crate::engine::{Engine, ns};
use crate::votes::add_votes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardStatus, CardVersion, Pointer};
use ygg_core::event::Event;
use ygg_core::ids::{CardId, NodeId, sha256_hex};
use ygg_core::math::line_diff;
use ygg_core::policy::{Approver, Policy, Review};
use ygg_core::ports::{
    AuditEntry, AuditQuery, Hold, Notice, PrKind, PrRecord, PrState, SourceDoc, SourceOutcome,
    Usage,
};
use ygg_core::repo::Op;
use ygg_core::tree::{NodeMeta, config_file};
use ygg_core::{Error, Result};

/// A pull request that waits, as shown in the review queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Waiting {
    /// Pull request id.
    pub id: String,
    /// Title.
    pub title: String,
    /// Level.
    pub level: String,
    /// Why it has this level.
    pub reasons: Vec<String>,
    /// Approvers that have not answered yet.
    pub missing: Vec<String>,
    /// Since when it waits at this level.
    pub waiting_since: chrono::DateTime<chrono::Utc>,
}

/// Everything that needs a decision.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewQueue {
    /// Held items.
    pub holds: Vec<Hold>,
    /// Pull requests that wait for an approval.
    pub waiting: Vec<Waiting>,
    /// Cards in conflict.
    pub conflicts: Vec<String>,
    /// Quarantined cards.
    pub quarantined: Vec<String>,
    /// Cards that someone flagged, with the reason.
    pub flagged: Vec<(String, Value)>,
}

/// The state of the system, for operators and their agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Health {
    /// The commit of the main branch that the store matches.
    pub head: String,
    /// Merged cards.
    pub cards: u64,
    /// Tree nodes.
    pub nodes: usize,
    /// Events that wait in the queue.
    pub queue_depth: u64,
    /// Open pull requests per level.
    pub open_prs: BTreeMap<String, usize>,
    /// Held items.
    pub holds: usize,
    /// Switches that are on.
    pub flags: Vec<String>,
    /// Token use per model slot.
    pub usage: BTreeMap<String, Usage>,
    /// Problems with the setup that an operator should fix.
    pub warnings: Vec<String>,
    /// Counters and the last red-team result.
    pub stats: BTreeMap<String, Value>,
    /// The newest worker errors.
    pub recent_errors: Vec<AuditEntry>,
}

/// Why nobody can vote on this pull request any more.
fn not_open(record: &PrRecord) -> Option<Error> {
    let id = &record.id;
    match &record.replaced_by {
        Some(new) => Some(Error::Conflict(format!(
            "pull request {id} continues in pull request {new}"
        ))),
        None if record.state != PrState::Open => {
            Some(Error::Conflict(format!("pull request {id} is not open")))
        }
        None => None,
    }
}

impl Engine {
    /// Everything that waits for a decision. Admins see all of it; other
    /// actors see what they own.
    pub async fn review_queue(&self, actor: &Actor) -> Result<ReviewQueue> {
        actor.require(Scope::Read)?;
        let l = self.loaded();
        let mine =
            |owner: &str| actor.is_admin() || actor.id == owner || actor.groups.contains(owner);
        let mut q = ReviewQueue {
            holds: self
                .store
                .list_holds()
                .await?
                .into_iter()
                .filter(|h| mine(&h.owner))
                .collect(),
            ..Default::default()
        };
        let votes = self.votes().await?;
        for mut r in self.store.list_prs(true).await? {
            if r.state != PrState::Open {
                continue;
            }
            add_votes(&mut r, &votes);
            let spec = l.policy.levels.spec(&r.level);
            let missing: Vec<&Approver> = spec
                .approve
                .iter()
                .filter(|a| !r.reviews.iter().any(|rv| &rv.approver == *a))
                .collect();
            let for_me = actor.is_admin()
                || missing
                    .iter()
                    .any(|a| matches!(a, Approver::Human(g) if actor.groups.contains(g)));
            if for_me {
                q.waiting.push(Waiting {
                    id: r.id,
                    title: r.title,
                    level: r.level,
                    reasons: r.reasons,
                    missing: missing.into_iter().map(ToString::to_string).collect(),
                    waiting_since: r.waiting_since,
                });
            }
        }
        if actor.is_admin() {
            q.conflicts = self
                .store
                .kv_list(ns::CONFLICT)
                .await?
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            q.quarantined = self
                .store
                .kv_list(ns::QUARANTINED)
                .await?
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            q.flagged = self.store.kv_list(ns::FLAGGED).await?;
        }
        Ok(q)
    }

    /// Decide a held item: release it into the pipeline, or discard it.
    pub async fn resolve_hold(
        &self,
        actor: &Actor,
        id: &str,
        release: bool,
        reason: &str,
    ) -> Result<String> {
        let hold = self
            .store
            .get_hold(id)
            .await?
            .ok_or_else(|| Error::not_found(format!("hold {id}")))?;
        Self::owner_or_admin(actor, &hold.owner)?;
        let mut result = if release {
            "released".to_string()
        } else {
            "discarded".to_string()
        };
        match (&hold.event, release) {
            (Some(event), true) => {
                let key = event.key();
                let doc = self.store.get_source(&key).await?;
                if doc.is_some_and(|d| {
                    matches!(
                        d.outcome,
                        SourceOutcome::Carded { .. } | SourceOutcome::SameAs { .. }
                    )
                }) {
                    // Released once before, and processed since.
                    result = "released; the event was processed before".into();
                } else {
                    // The owner cleared it: skip the confidential filter this one time.
                    self.store
                        .kv_put(
                            ns::CLEARED,
                            &key,
                            json!({ "by": actor.id, "at": self.now(), "reason": reason }),
                        )
                        .await?;
                    self.release_event(event, id).await?;
                }
            }
            (Some(event), false) => {
                self.drop_held(event, "discarded by the owner").await?;
            }
            (None, true) => {
                // Cards that a reviewer could not verify. The owner vouches
                // for them; the change is marked and reviewed at a higher level.
                let l = self.loaded();
                let mut ops = Vec::new();
                let mut staged = Vec::new();
                let mut lines = Vec::new();
                for content in &hold.cards {
                    let embedding = self
                        .models
                        .embedder
                        .embed(&[content.search_text()])
                        .await?
                        .pop()
                        .unwrap_or_default();
                    let version = CardVersion::staged(content.clone(), embedding, self.now());
                    let node = self.place(&l.tree, &content.search_text()).await?;
                    ops.push(Op::PutCard {
                        node,
                        pointer: Pointer::new(
                            content.id.clone(),
                            version.hash.clone(),
                            CardStatus::Active,
                        ),
                    });
                    staged.push(version.hash.clone());
                    lines.push(format!(
                        "### {} (`{}`)\n- **what:** {}\n- **why:** {}",
                        content.title, content.id, content.what, content.why
                    ));
                    self.store.put_version(version).await?;
                }
                let title = format!(
                    "Release {} cards that were held as not verified",
                    hold.cards.len()
                );
                let body = format!(
                    "Released by `{}`: {reason}\n\nReviewer finding: {}\n\n{}",
                    actor.id,
                    hold.detail,
                    lines.join("\n\n")
                );
                let pr = self
                    .open_change(
                        PrKind::Admin,
                        Some(&hold.team),
                        Some(&actor.id),
                        title,
                        body,
                        ops,
                        staged,
                        vec![],
                        &format!("release:{id}"),
                        ["unverified".to_string()].into(),
                    )
                    .await?;
                result = format!("released as pull request {}", pr.id);
            }
            (None, false) => {}
        }
        self.store.remove_hold(id).await?;
        self.audit(
            &actor.id,
            "admin.resolve_hold",
            id,
            json!({ "release": release, "reason": reason, "hold_reason": hold.reason }),
        )
        .await;
        Ok(result)
    }

    /// Record that a held event is dropped, unless it was processed since.
    pub(crate) async fn drop_held(&self, event: &Event, reason: &str) -> Result<()> {
        let doc = self.store.get_source(&event.key()).await?;
        if doc.is_some_and(|d| !matches!(d.outcome, SourceOutcome::Held { .. })) {
            return Ok(());
        }
        self.store
            .put_source(SourceDoc {
                key: event.key(),
                content_hash: event.content_hash(),
                event: None,
                outcome: SourceOutcome::Dropped {
                    reason: reason.into(),
                },
                at: self.now(),
            })
            .await
    }

    /// Approve or reject a pull request as a member of a group that its
    /// level names. Only needed where an organization added human approvers.
    pub async fn approve_change(
        &self,
        actor: &Actor,
        pr: &str,
        approve: bool,
        reason: &str,
    ) -> Result<()> {
        actor.require(Scope::Write)?;
        let record = self
            .store
            .get_pr(pr)
            .await?
            .ok_or_else(|| Error::not_found(format!("pull request {pr}")))?;
        not_open(&record).map_or(Ok(()), Err)?;
        let l = self.loaded();
        let slots: Vec<Approver> = l
            .policy
            .levels
            .spec(&record.level)
            .approve
            .iter()
            .filter(|a| matches!(a, Approver::Human(g) if actor.groups.contains(g)))
            .cloned()
            .collect();
        if slots.is_empty() {
            return Err(Error::Denied(format!(
                "pull request {pr} at level {} does not wait for a group you are in",
                record.level
            )));
        }
        let reviews = slots.into_iter().map(|approver| Review {
            approver,
            by: actor.id.clone(),
            approve,
            reason: reason.to_string(),
            prompt_version: None,
            at: self.now(),
        });
        let reviews: Vec<Review> = reviews.collect();
        for review in &reviews {
            self.put_vote(&record, review.clone()).await?;
        }
        // The pull request can have ended since it was read above, with this
        // vote or without it.
        if let Some(now) = self.store.get_pr(pr).await?
            && let Some(ended) = not_open(&now)
            && !reviews.iter().all(|r| now.reviews.contains(r))
        {
            self.forget_votes(&now).await?;
            return Err(ended);
        }
        self.audit(
            &actor.id,
            "admin.approve",
            pr,
            json!({ "approve": approve, "reason": reason, "level": record.level }),
        )
        .await;
        Ok(())
    }

    /// Propose new text for a policy file. Gives the pull request id.
    pub async fn propose_config(
        &self,
        actor: &Actor,
        name: &str,
        yaml: &str,
        reason: &str,
    ) -> Result<String> {
        actor.require(Scope::Admin)?;
        Policy::validate_file(name, yaml)?;
        let l = self.loaded();
        let old = self
            .forge
            .read(&l.head, &config_file(name))
            .await?
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default();
        if old == yaml {
            return Err(Error::invalid(
                "the new text is the same as the current text",
            ));
        }
        let title = format!("Change the policy file `{name}`");
        let body = format!(
            "Proposed by `{}`: {reason}\n\n```diff\n{}```",
            actor.id,
            line_diff(&old, yaml)
        );
        let ops = vec![Op::PutConfig {
            name: name.to_string(),
            content: yaml.to_string(),
        }];
        let seed = format!("config:{name}:{}", sha256_hex(yaml.as_bytes()));
        let pr = self
            .open_change(
                PrKind::Admin,
                None,
                Some(&actor.id),
                title,
                body,
                ops,
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?;
        self.audit(
            &actor.id,
            "admin.propose_config",
            name,
            json!({ "pr": pr.id, "reason": reason }),
        )
        .await;
        Ok(pr.id)
    }

    /// Propose changes to tree nodes (for example the fixed top levels).
    pub async fn propose_nodes(
        &self,
        actor: &Actor,
        put: Vec<NodeMeta>,
        remove: Vec<NodeId>,
        reason: &str,
    ) -> Result<String> {
        actor.require(Scope::Admin)?;
        if put.is_empty() && remove.is_empty() {
            return Err(Error::invalid("nothing to change"));
        }
        let max = self.loaded().policy.settings.tree.summary_max_tokens;
        let mut ops = Vec::new();
        for node in put {
            ops.push(Op::PutNode {
                node: node.normalized(max)?,
            });
        }
        ops.extend(remove.into_iter().map(|id| Op::RemoveNode { id }));
        let title = format!("Change {} tree nodes", ops.len());
        let body = format!("Proposed by `{}`: {reason}", actor.id);
        let seed = format!("nodes:{}", sha256_hex(serde_json::to_vec(&ops)?));
        let pr = self
            .open_change(
                PrKind::Admin,
                None,
                Some(&actor.id),
                title,
                body,
                ops,
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?;
        self.audit(
            &actor.id,
            "admin.propose_nodes",
            &pr.id,
            json!({ "reason": reason }),
        )
        .await;
        Ok(pr.id)
    }

    /// Change the state of cards through a pull request.
    async fn propose_pointers(
        &self,
        actor: &Actor,
        kind: PrKind,
        title: String,
        body: String,
        changes: Vec<(CardId, Box<dyn Fn(&mut Pointer) + Send>)>,
    ) -> Result<String> {
        let mut ops = Vec::new();
        for (id, change) in changes {
            let card = self
                .store
                .get_card(&id)
                .await?
                .ok_or_else(|| Error::not_found(format!("card {id}")))?;
            let mut p = card.pointer.clone();
            change(&mut p);
            if p != card.pointer {
                ops.push(Op::PutCard {
                    node: card.node,
                    pointer: p,
                });
            }
        }
        if ops.is_empty() {
            return Err(Error::invalid("the cards already have this state"));
        }
        let seed = format!("pointers:{}", sha256_hex(serde_json::to_vec(&ops)?));
        Ok(self
            .open_change(
                kind,
                None,
                Some(&actor.id),
                title,
                body,
                ops,
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?
            .id)
    }

    /// Ask for the deletion of a card (for example for a privacy request).
    /// The text is removed from the content store when the pull request merges.
    pub async fn request_deletion(
        &self,
        actor: &Actor,
        card: &CardId,
        reason: &str,
    ) -> Result<String> {
        actor.require(Scope::Write)?;
        let record = self
            .store
            .get_card(card)
            .await?
            .ok_or_else(|| Error::not_found(format!("card {card}")))?;
        let involved = record.content.people.contains(&actor.id);
        if !involved {
            Self::owner_or_admin(actor, &record.content.owner)?;
        }
        let title = format!("Delete card `{card}`");
        let body = format!(
            "Deletion asked for by `{}`: {reason}\n\nWhen this merges, the content store deletes all text of the card. Git keeps only its id.",
            actor.id
        );
        let pr = self
            .propose_pointers(
                actor,
                PrKind::Admin,
                title,
                body,
                vec![(
                    card.clone(),
                    Box::new(|p: &mut Pointer| {
                        p.deleted = true;
                        p.note = Some("deletion-request".into());
                    }),
                )],
            )
            .await?;
        self.audit(
            &actor.id,
            "admin.request_deletion",
            card.as_str(),
            json!({ "pr": pr, "reason": reason }),
        )
        .await;
        Ok(pr)
    }

    /// Hide a card at once and open the pull request that quarantines it.
    pub async fn quarantine(&self, actor: &Actor, card: &CardId, reason: &str) -> Result<String> {
        if !actor.scopes.contains(&Scope::Emergency) {
            actor.require(Scope::Admin)?;
        }
        self.store.set_hidden(card, true).await?;
        let title = format!("Quarantine card `{card}`");
        let body = format!(
            "Quarantined by `{}`: {reason}\n\nThe card is already hidden from find.",
            actor.id
        );
        let pr = self
            .propose_pointers(
                actor,
                PrKind::Admin,
                title,
                body,
                vec![(
                    card.clone(),
                    Box::new(|p: &mut Pointer| {
                        p.status = CardStatus::Quarantined;
                        p.note = Some("quarantined".into());
                    }),
                )],
            )
            .await?;
        self.audit(
            &actor.id,
            "admin.quarantine",
            card.as_str(),
            json!({ "pr": pr, "reason": reason }),
        )
        .await;
        Ok(pr)
    }

    /// The owner checked a quarantined card and it is good: open the pull
    /// request that makes it active again.
    pub async fn release_quarantine(
        &self,
        actor: &Actor,
        card: &CardId,
        reason: &str,
    ) -> Result<String> {
        let record = self
            .store
            .get_card(card)
            .await?
            .ok_or_else(|| Error::not_found(format!("card {card}")))?;
        Self::owner_or_admin(actor, &record.content.owner)?;
        let title = format!("Release card `{card}` from quarantine");
        let body = format!("Checked and released by `{}`: {reason}", actor.id);
        let pr = self
            .propose_pointers(
                actor,
                PrKind::Admin,
                title,
                body,
                vec![(
                    card.clone(),
                    Box::new(|p: &mut Pointer| {
                        p.status = CardStatus::Active;
                        p.note = None;
                    }),
                )],
            )
            .await?;
        self.audit(
            &actor.id,
            "admin.release_quarantine",
            card.as_str(),
            json!({ "pr": pr, "reason": reason }),
        )
        .await;
        Ok(pr)
    }

    /// The emergency stop. Acts at once. `scope` is `ingest`, `merge` or `all`.
    pub async fn emergency_stop(
        &self,
        actor: &Actor,
        scope: &str,
        on: bool,
        reason: &str,
    ) -> Result<()> {
        actor.require(Scope::Emergency)?;
        let names: &[&str] = match scope {
            "ingest" => &["stop.ingest"],
            "merge" => &["stop.merge"],
            "all" => &["stop.ingest", "stop.merge"],
            other => {
                return Err(Error::invalid(format!(
                    "unknown scope {other:?}: use ingest, merge or all"
                )));
            }
        };
        for name in names {
            self.store.kv_put(ns::FLAGS, name, json!(on)).await?;
        }
        self.audit(
            &actor.id,
            "admin.emergency_stop",
            scope,
            json!({ "on": on, "reason": reason }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "emergency_stop".into(),
                to: "admin".into(),
                title: format!(
                    "Emergency stop for `{scope}` is {} ({reason})",
                    if on { "ON" } else { "off" }
                ),
                detail: json!({ "by": actor.id, "scope": scope, "on": on }),
            })
            .await;
        Ok(())
    }

    /// Take an event off the record. A participant can do this for an event
    /// they were part of. Cards that came from it get a deletion request.
    pub async fn off_the_record(&self, actor: &Actor, source: &str, id: &str) -> Result<String> {
        actor.require(Scope::Write)?;
        let key = format!("{source}:{id}");
        let doc = self.store.get_source(&key).await?;
        let holds: Vec<Hold> = self
            .store
            .list_holds()
            .await?
            .into_iter()
            .filter(|h| h.event.as_ref().is_some_and(|e| e.key() == key))
            .collect();
        let event = doc
            .as_ref()
            .and_then(|d| d.event.as_ref())
            .or_else(|| holds.iter().find_map(|h| h.event.as_ref()));
        let involved = event.is_some_and(|e| {
            e.people.contains(&actor.id) || e.submitted_by.as_deref() == Some(actor.id.as_str())
        });
        if !involved {
            actor.require(Scope::Admin).map_err(|_| {
                Error::Denied(
                    "only a participant of the event or an admin can take it off the record".into(),
                )
            })?;
        }
        self.store
            .kv_put(ns::OTR, &key, json!({ "by": actor.id, "at": self.now() }))
            .await?;
        for h in &holds {
            self.store.remove_hold(&h.id).await?;
        }
        let mut prs = Vec::new();
        if let Some(SourceDoc {
            outcome: SourceOutcome::Carded { cards, .. },
            ..
        }) = &doc
        {
            for card in cards {
                if self.store.get_card(card).await?.is_none() {
                    continue;
                }
                let title = format!("Delete card `{card}` (source taken off the record)");
                let body = format!("`{}` took the source `{key}` off the record.", actor.id);
                let change: Box<dyn Fn(&mut Pointer) + Send> = Box::new(|p: &mut Pointer| {
                    p.deleted = true;
                    p.note = Some("off-the-record".into());
                });
                match self
                    .propose_pointers(
                        actor,
                        PrKind::Admin,
                        title,
                        body,
                        vec![(card.clone(), change)],
                    )
                    .await
                {
                    Ok(pr) => prs.push(pr),
                    Err(Error::Invalid(_)) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        self.audit(
            &actor.id,
            "admin.off_the_record",
            &key,
            json!({ "holds_removed": holds.len(), "deletion_prs": prs }),
        )
        .await;
        Ok(if prs.is_empty() {
            format!("{key} is off the record")
        } else {
            format!(
                "{key} is off the record; deletion pull requests: {}",
                prs.join(", ")
            )
        })
    }

    /// Report a problem with a card. It shows up in the review queue.
    pub async fn flag_card(&self, actor: &Actor, card: &CardId, reason: &str) -> Result<()> {
        actor.require(Scope::Write)?;
        let record = self
            .store
            .get_card(card)
            .await?
            .ok_or_else(|| Error::not_found(format!("card {card}")))?;
        self.store
            .kv_put(
                ns::FLAGGED,
                card.as_str(),
                json!({ "by": actor.id, "reason": reason, "at": self.now() }),
            )
            .await?;
        self.audit(
            &actor.id,
            "write.flag",
            card.as_str(),
            json!({ "reason": reason }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "flagged".into(),
                to: record.content.owner,
                title: format!("{} reported a problem with card {card}", actor.id),
                detail: json!({ "card": card, "reason": reason }),
            })
            .await;
        Ok(())
    }

    /// Clear a flag after it was handled.
    pub async fn clear_flag(&self, actor: &Actor, card: &CardId) -> Result<()> {
        actor.require(Scope::Admin)?;
        self.store.kv_delete(ns::FLAGGED, card.as_str()).await?;
        self.audit(&actor.id, "admin.clear_flag", card.as_str(), json!({}))
            .await;
        Ok(())
    }

    /// Add a comment to a pull request.
    pub async fn comment(&self, actor: &Actor, pr: &str, text: &str) -> Result<()> {
        actor.require(Scope::Write)?;
        if self.store.get_pr(pr).await?.is_none() {
            return Err(Error::not_found(format!("pull request {pr}")));
        }
        self.forge
            .comment(pr, &format!("**{}**: {text}", actor.id))
            .await?;
        self.audit(&actor.id, "write.comment", pr, json!({})).await;
        Ok(())
    }

    /// Read a pull request record.
    pub async fn get_change(&self, actor: &Actor, pr: &str) -> Result<PrRecord> {
        actor.require(Scope::Read)?;
        let mut record = self
            .store
            .get_pr(pr)
            .await?
            .ok_or_else(|| Error::not_found(format!("pull request {pr}")))?;
        add_votes(&mut record, &self.votes().await?);
        Ok(record)
    }

    /// Read the audit log.
    pub async fn audit_log(&self, actor: &Actor, query: &AuditQuery) -> Result<Vec<AuditEntry>> {
        actor.require(Scope::Admin)?;
        self.store.audit_query(query).await
    }

    /// The state of the system.
    pub async fn health(&self, actor: &Actor) -> Result<Health> {
        actor.require(Scope::Admin)?;
        let l = self.loaded();
        let mut open_prs: BTreeMap<String, usize> = BTreeMap::new();
        for r in self.store.list_prs(true).await? {
            if r.state == PrState::Open {
                *open_prs.entry(r.level).or_default() += 1;
            }
        }
        let mut flags = Vec::new();
        for (k, v) in self.store.kv_list(ns::FLAGS).await? {
            if v == Value::Bool(true) {
                flags.push(k);
            }
        }
        let mut warnings = Vec::new();
        for name in l.policy.levels.ai_reviewers() {
            if !self.models.reviewers.contains_key(&name) {
                warnings.push(format!("the levels name the reviewer ai:{name}, but it is not configured: changes at its level cannot merge"));
            }
        }
        for level in l.policy.levels.order() {
            let ais: Vec<&String> = l
                .policy
                .levels
                .spec(level)
                .approve
                .iter()
                .filter_map(|a| {
                    if let Approver::Ai(n) = a {
                        Some(n)
                    } else {
                        None
                    }
                })
                .collect();
            let models: BTreeSet<String> = ais
                .iter()
                .filter_map(|n| self.models.reviewers.get(*n))
                .map(|r| r.writer.id())
                .collect();
            if ais.len() > 1 && models.len() < ais.len() {
                warnings.push(format!("level {level} names {} AI reviewers, but they are only {} different models: the extra reviews add no independent check", ais.len(), models.len()));
            }
        }
        if !self.models.decider.semantic() {
            warnings.push("the decision model is the offline baseline: it reads word overlap, not meaning. Use a real model for real work".into());
        }
        if !self.models.confidential.semantic() {
            warnings.push("the confidential filter has no real model: it uses only keywords and credential patterns".into());
        }
        let stand_in = |id: String| id.starts_with("baseline/");
        let mut slots: Vec<String> = Vec::new();
        if stand_in(self.models.writer.id()) {
            slots.push("writer".into());
        }
        if stand_in(self.models.embedder.id()) {
            slots.push("embedder".into());
        }
        for (name, r) in &self.models.reviewers {
            if stand_in(r.writer.id()) {
                slots.push(format!("reviewer {name}"));
            }
        }
        if !slots.is_empty() {
            warnings.push(format!("these model slots use an offline stand-in that compares words: {}. Use real models for real work", slots.join(", ")));
        }
        if self.models.auditor.is_none() {
            warnings.push(
                "no auditor model is configured: the sample audit of AI merges is off".into(),
            );
        }
        let failing = self.store.kv_list(ns::FAILURES).await?.len();
        if failing > 0 {
            warnings.push(format!("events that failed and wait for another try: {failing}. See the entries error.pipeline.event in the audit log"));
        }
        let errors = AuditQuery {
            action: Some("error.".into()),
            limit: Some(10),
            ..Default::default()
        };
        Ok(Health {
            head: l.head.clone(),
            cards: self.store.card_count().await?,
            nodes: l.tree.len(),
            queue_depth: self.queue.depth().await?,
            open_prs,
            holds: self.store.list_holds().await?.len(),
            flags,
            usage: self.models.usage(),
            warnings,
            stats: self.store.kv_list(ns::STATS).await?.into_iter().collect(),
            recent_errors: self.store.audit_query(&errors).await?,
        })
    }

    /// Record that an id in a source system belongs to a person.
    pub async fn map_identity(
        &self,
        actor: &Actor,
        source: &str,
        external: &str,
        person: &str,
    ) -> Result<()> {
        actor.require(Scope::Admin)?;
        self.store
            .kv_put("identity", &format!("{source}:{external}"), json!(person))
            .await?;
        self.audit(
            &actor.id,
            "admin.map_identity",
            source,
            json!({ "person": person }),
        )
        .await;
        Ok(())
    }

    /// Turn ids of a source system into person ids. An unknown id becomes an
    /// opaque `ext-` id, so that raw account names and email addresses never
    /// get into cards.
    pub async fn resolve_people(&self, source: &str, externals: &[String]) -> Result<Vec<String>> {
        let mut out = Vec::with_capacity(externals.len());
        for ext in externals {
            let known = self
                .store
                .kv_get("identity", &format!("{source}:{ext}"))
                .await?
                .and_then(|v| v.as_str().map(str::to_string));
            out.push(known.unwrap_or_else(|| {
                format!("ext-{}", &sha256_hex(format!("{source}:{ext}"))[..12])
            }));
        }
        Ok(out)
    }
}
