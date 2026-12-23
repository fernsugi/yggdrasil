//! The read path: search plus tree walk. One call gives the cards and their
//! place in the tree, inside a token budget.

use crate::actor::{Actor, Scope};
use crate::engine::Engine;
use chrono::{NaiveDate, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};
use ygg_core::card::{CardKind, CardRecord, CardStatus};
use ygg_core::event::{Event, Link};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::math::{cosine, rrf};
use ygg_core::ports::{Notice, SearchScope, SourceOutcome};
use ygg_core::text::{estimate_tokens, truncate_chars};
use ygg_core::tree::Tree;
use ygg_core::{Error, Result};

/// Names of the parts of a search that need a model.
const MEANING: &str = "search by meaning";
const WALK: &str = "tree walk";

/// Options of a find call.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FindOptions {
    /// Most cards to return. Default: the `find.results` setting.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Also return superseded cards instead of their successors.
    #[serde(default)]
    pub include_superseded: bool,
    /// Largest answer in tokens. Default: the `limits.answer_max_tokens` setting.
    #[serde(default)]
    pub max_tokens: Option<usize>,
}

/// A card in an answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Found {
    /// Card id.
    pub id: CardId,
    /// Title.
    pub title: String,
    /// What the card records.
    pub kind: CardKind,
    /// State.
    pub status: CardStatus,
    /// What was decided, what changed, or the information.
    pub what: String,
    /// Why.
    pub why: String,
    /// The day of the decision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decided: Option<NaiveDate>,
    /// Where it was decided.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// The owner.
    pub owner: String,
    /// Who took part or confirmed it. Only when one card is read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub people: Vec<String>,
    /// Language of the text.
    pub lang: String,
    /// Titles of the tree nodes from the top level down to the card.
    pub path: Vec<String>,
    /// The node that holds the card.
    pub node: NodeId,
    /// Sources and related items.
    pub links: Vec<Link>,
    /// Cards that this card replaced.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<CardId>,
    /// The card that replaced this card.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<CardId>,
    /// Cards that disagree with this card.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub conflicts_with: Vec<CardId>,
    /// Related cards.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub see_also: Vec<CardId>,
    /// For proposed cards: decide by this day.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_by: Option<NaiveDate>,
    /// Relevance, higher is better. Only comparable inside one answer.
    pub score: f32,
}

impl Found {
    fn from_record(card: CardRecord, tree: &Tree, score: f32) -> Self {
        let CardRecord {
            content: c,
            pointer: p,
            node,
            ..
        } = card;
        Self {
            id: c.id,
            title: c.title,
            kind: c.kind,
            status: p.status,
            what: c.what,
            why: c.why,
            decided: c.decided,
            context: c.context,
            owner: c.owner,
            people: Vec::new(),
            lang: c.lang,
            path: tree.path_titles(&node),
            node,
            links: c.links,
            supersedes: p.supersedes,
            superseded_by: p.superseded_by,
            conflicts_with: p.conflicts_with,
            see_also: p.see_also,
            review_by: p.review_by.filter(|_| p.status == CardStatus::Proposed),
            score,
        }
    }
}

/// The answer of a find or search call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FindResult {
    /// The cards, best first.
    pub results: Vec<Found>,
    /// Choices the decision model made in the tree walk.
    pub hops: usize,
    /// Time taken, in milliseconds.
    pub took_ms: u64,
    /// True when text was cut or cards were left out to fit the token budget.
    pub truncated: bool,
    /// Parts of the search that a model did not answer in time. The cards come
    /// from the other parts, so some can be missing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<String>,
}

/// One child in a browse answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseNode {
    /// Node id.
    pub id: NodeId,
    /// Title.
    pub title: String,
    /// Summary.
    pub summary: String,
    /// True when the node holds cards (not nodes).
    pub leaf: bool,
}

/// One card line in a browse answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseCard {
    /// Card id.
    pub id: CardId,
    /// Title.
    pub title: String,
    /// State.
    pub status: CardStatus,
}

/// The answer of a browse call: one node and what is right below it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Browse {
    /// Titles from the top level down to this node. Empty for the root.
    pub path: Vec<String>,
    /// Child nodes.
    pub nodes: Vec<BrowseNode>,
    /// Cards, when the node is a leaf.
    pub cards: Vec<BrowseCard>,
}

impl Engine {
    /// The check at the start of every read call: the permission, the calls
    /// per minute, and whether the user is already over the daily budget.
    async fn read_start(&self, actor: &Actor) -> Result<()> {
        actor.require(Scope::Read)?;
        let limits = &self.loaded().policy.settings.limits;
        let now = self.now();
        let minute = now.format("%Y%m%d%H%M");
        let n = self
            .store
            .incr(
                &format!("reads:{}:{minute}", actor.id),
                1,
                Duration::from_secs(120),
            )
            .await?;
        if n > limits.reads_per_minute {
            return Err(Error::RateLimited {
                retry_after: Duration::from_secs(u64::from(60 - now.second().min(59))),
            });
        }
        self.read_count(actor, 0).await
    }

    /// Count the cards that a read call returns against the daily budget of
    /// the user. Crossing the budget is a bulk read: refuse and tell the admins.
    async fn read_count(&self, actor: &Actor, cards: u64) -> Result<()> {
        let limits = &self.loaded().policy.settings.limits;
        let now = self.now();
        let day = now.format("%Y%m%d");
        let key = format!("cards:{}:{day}", actor.id);
        let total = self
            .store
            .incr(&key, cards, Duration::from_secs(2 * 86_400))
            .await?;
        if total > limits.cards_per_day {
            // Tell the admins once, at the moment the user crosses the line.
            if cards > 0 && total - cards <= limits.cards_per_day {
                self.audit(
                    &actor.id,
                    "alert.bulk_read",
                    &actor.id,
                    json!({ "cards_today": total, "limit": limits.cards_per_day }),
                )
                .await;
                self.notifier
                    .notify(Notice {
                        kind: "bulk_read".into(),
                        to: "admin".into(),
                        title: format!(
                            "{} read more than {} cards today",
                            actor.id, limits.cards_per_day
                        ),
                        detail: json!({ "actor": actor.id, "cards_today": total }),
                    })
                    .await;
            }
            let left = 86_400 - u64::from(now.num_seconds_from_midnight());
            return Err(Error::RateLimited {
                retry_after: Duration::from_secs(left),
            });
        }
        Ok(())
    }

    /// Turn ranked card ids into answer cards: follow replacements, hide what
    /// must be hidden, rank decided above proposed, fit the token budget.
    async fn answer(
        &self,
        tree: &Tree,
        ranked: Vec<(CardId, f32)>,
        opts: &FindOptions,
    ) -> Result<(Vec<Found>, bool)> {
        let l = self.loaded();
        let limit = opts
            .limit
            .unwrap_or(l.policy.settings.find.results)
            .clamp(1, 50);
        let budget = opts
            .max_tokens
            .unwrap_or(l.policy.settings.limits.answer_max_tokens)
            .max(200);
        let mut out: Vec<Found> = Vec::new();
        let mut seen = BTreeSet::new();
        for (id, score) in ranked {
            if out.len() >= limit * 2 {
                break;
            }
            let Some(mut card) = self.store.get_card(&id).await? else {
                continue;
            };
            if card.pointer.status == CardStatus::Superseded && !opts.include_superseded {
                // Give the newest decision, not the replaced one.
                let mut steps = 0;
                while card.pointer.status == CardStatus::Superseded && steps < 8 {
                    let Some(next) = card.pointer.superseded_by.clone() else {
                        break;
                    };
                    let Some(newer) = self.store.get_card(&next).await? else {
                        break;
                    };
                    card = newer;
                    steps += 1;
                }
                if card.pointer.status == CardStatus::Superseded {
                    continue;
                }
            }
            if card.hidden || card.pointer.status == CardStatus::Quarantined {
                continue;
            }
            if seen.insert(card.content.id.clone()) {
                out.push(Found::from_record(card, tree, score));
            }
        }
        // Among the relevant cards: decided first, then proposed.
        out.sort_by(|a, b| {
            a.status
                .rank()
                .cmp(&b.status.rank())
                .then(b.score.total_cmp(&a.score))
        });
        out.truncate(limit);

        let size =
            |cards: &[Found]| estimate_tokens(&serde_json::to_string(cards).unwrap_or_default());
        let mut truncated = false;
        let mut text_limit = 4000usize;
        while size(&out) > budget && !out.is_empty() {
            truncated = true;
            if text_limit > 240 {
                text_limit /= 2;
                for c in &mut out {
                    c.what = truncate_chars(&c.what, text_limit);
                    c.why = truncate_chars(&c.why, text_limit / 2);
                    c.links.truncate(4);
                }
            } else {
                out.pop();
            }
        }
        Ok((out, truncated))
    }

    /// Wait for a model, but not for long: a reader gets an answer without it
    /// instead of an error.
    async fn in_time<T>(&self, part: &str, call: impl Future<Output = Result<T>>) -> Option<T> {
        let wait = self.loaded().policy.settings.find.model_timeout_ms;
        let error = match tokio::time::timeout(Duration::from_millis(wait), call).await {
            Ok(Ok(value)) => return Some(value),
            Ok(Err(e)) => e.to_string(),
            Err(_) => format!("no answer in {wait} ms"),
        };
        tracing::warn!(part, error, "a search goes on without a model");
        self.bump("find.unavailable", 1).await;
        None
    }

    /// The vector of a query and the cards near it. `None` when the embedding
    /// model does not answer.
    async fn by_meaning(&self, query: &str, k: usize) -> Result<Option<(Vec<f32>, Vec<CardId>)>> {
        let embedder = &self.models.embedder;
        let texts = [query.to_string()];
        let Some(mut vectors) = self.in_time(MEANING, embedder.embed(&texts)).await else {
            return Ok(None);
        };
        let vector = vectors.pop().unwrap_or_default();
        // Nearest neighbours that are not near at all are not answers.
        let floor = embedder.relevance_floor();
        let near = self
            .store
            .search_vector(&vector, k, SearchScope::default())
            .await?
            .into_iter()
            .filter(|h| h.score >= floor)
            .map(|h| h.id)
            .collect();
        Ok(Some((vector, near)))
    }

    /// The cards that hold the words of a query.
    async fn by_words(&self, query: &str, k: usize) -> Result<Vec<CardId>> {
        let hits = self
            .store
            .search_text(query, k, SearchScope::default())
            .await?;
        Ok(hits.into_iter().map(|h| h.id).collect())
    }

    /// Find the cards that answer a question: search by meaning, search by
    /// words and a tree walk, fused into one ranking.
    pub async fn find(&self, actor: &Actor, query: &str, opts: &FindOptions) -> Result<FindResult> {
        let started = Instant::now();
        self.read_start(actor).await?;
        let query = query.trim();
        if query.is_empty() {
            return Err(Error::invalid("the query is empty"));
        }
        let l = self.loaded();
        let f = &l.policy.settings.find;
        let walk = async {
            if l.tree.is_empty() {
                return Some(Vec::new());
            }
            self.in_time(WALK, self.walk(&l.tree, query, f.beam)).await
        };
        let (meaning, words, walk) = futures::join!(
            self.by_meaning(query, f.search_k),
            self.by_words(query, f.search_k),
            walk
        );
        let (meaning, by_words) = (meaning?, words?);
        let mut unavailable = Vec::new();
        if meaning.is_none() {
            unavailable.push(MEANING.to_string());
        }
        if walk.is_none() {
            unavailable.push(WALK.to_string());
        }
        let (embedding, by_meaning) = meaning.unwrap_or_default();

        let floor = self.models.embedder.relevance_floor();
        let mut hops = 0;
        let mut by_walk: Vec<(CardId, f32)> = Vec::new();
        for reached in walk.unwrap_or_default() {
            hops = hops.max(reached.hops);
            if embedding.is_empty() {
                continue; // Nothing says which cards of the leaf are close.
            }
            for card in self.store.cards_in_node(&reached.node).await? {
                if let Some(v) = self.store.get_version(&card.pointer.hash).await? {
                    let score = cosine(&embedding, &v.embedding);
                    if score >= floor {
                        by_walk.push((card.content.id, score));
                    }
                }
            }
        }
        by_walk.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let by_walk: Vec<CardId> = by_walk.into_iter().map(|(id, _)| id).collect();

        let ranked = rrf(&[by_meaning, by_words, by_walk]);
        let (results, truncated) = self.answer(&l.tree, ranked, opts).await?;
        self.read_count(actor, results.len() as u64).await?;
        let took_ms = started.elapsed().as_millis() as u64;
        self.audit(
            &actor.id,
            "read.find",
            "",
            json!({ "query": truncate_chars(query, 200), "cards": results.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(), "ms": took_ms }),
        )
        .await;
        Ok(FindResult {
            results,
            hops,
            took_ms,
            truncated,
            unavailable,
        })
    }

    /// Search the content store only (no tree walk).
    pub async fn search(
        &self,
        actor: &Actor,
        query: &str,
        opts: &FindOptions,
    ) -> Result<FindResult> {
        let started = Instant::now();
        self.read_start(actor).await?;
        let l = self.loaded();
        let k = l.policy.settings.find.search_k;
        let (meaning, words) = futures::join!(self.by_meaning(query, k), self.by_words(query, k));
        let (meaning, by_words) = (meaning?, words?);
        let unavailable = match &meaning {
            Some(_) => vec![],
            None => vec![MEANING.to_string()],
        };
        let (_, by_meaning) = meaning.unwrap_or_default();
        let (results, truncated) = self
            .answer(&l.tree, rrf(&[by_meaning, by_words]), opts)
            .await?;
        self.read_count(actor, results.len() as u64).await?;
        let took_ms = started.elapsed().as_millis() as u64;
        self.audit(
            &actor.id,
            "read.search",
            "",
            json!({ "query": truncate_chars(query, 200), "cards": results.len(), "ms": took_ms }),
        )
        .await;
        Ok(FindResult {
            results,
            hops: 0,
            took_ms,
            truncated,
            unavailable,
        })
    }

    /// Read one card with its place in the tree.
    pub async fn get_card(&self, actor: &Actor, id: &CardId) -> Result<Found> {
        self.read_start(actor).await?;
        let card = self
            .store
            .get_card(id)
            .await?
            .ok_or_else(|| Error::not_found(format!("card {id}")))?;
        if (card.hidden || card.pointer.status == CardStatus::Quarantined) && !actor.is_admin() {
            return Err(Error::not_found(format!("card {id} (quarantined)")));
        }
        self.read_count(actor, 1).await?;
        self.audit(&actor.id, "read.get_card", id.as_str(), json!({}))
            .await;
        let people = card.content.people.clone();
        Ok(Found {
            people,
            ..Found::from_record(card, &self.loaded().tree, 1.0)
        })
    }

    /// Fail unless the card exists and the caller can see it, before the
    /// caller writes about it. This is no read: it gives no text and counts
    /// for no limit.
    pub async fn check_card(&self, actor: &Actor, id: &CardId) -> Result<()> {
        actor.require(Scope::Write)?;
        let card = self.store.get_card(id).await?;
        let seen = card.is_some_and(|c| {
            actor.is_admin() || !(c.hidden || c.pointer.status == CardStatus::Quarantined)
        });
        if seen {
            Ok(())
        } else {
            Err(Error::not_found(format!("card {id}")))
        }
    }

    /// List what is right below a node (or below the root).
    pub async fn browse(&self, actor: &Actor, node: Option<&NodeId>) -> Result<Browse> {
        self.read_start(actor).await?;
        let l = self.loaded();
        if let Some(n) = node
            && l.tree.get(n).is_none()
        {
            return Err(Error::not_found(format!("node {n}")));
        }
        let nodes = l
            .tree
            .child_nodes(node)
            .into_iter()
            .map(|c| BrowseNode {
                id: c.id.clone(),
                title: c.title.clone(),
                summary: c.summary.clone(),
                leaf: l.tree.is_leaf(&c.id),
            })
            .collect();
        let mut cards = Vec::new();
        if let Some(n) = node {
            for c in self.store.cards_in_node(n).await? {
                if !c.hidden && c.pointer.status != CardStatus::Quarantined {
                    cards.push(BrowseCard {
                        id: c.content.id,
                        title: c.content.title,
                        status: c.pointer.status,
                    });
                }
            }
            cards.sort_by(|a, b| {
                a.status
                    .rank()
                    .cmp(&b.status.rank())
                    .then_with(|| a.title.cmp(&b.title))
            });
        }
        self.read_count(actor, cards.len() as u64).await?;
        self.audit(
            &actor.id,
            "read.browse",
            node.map_or("", NodeId::as_str),
            json!({ "cards": cards.len() }),
        )
        .await;
        Ok(Browse {
            path: node.map(|n| l.tree.path_titles(n)).unwrap_or_default(),
            nodes,
            cards,
        })
    }

    /// Read the stored text of a source (a transcript, a thread). Counts as
    /// ten cards against the daily limit, because it is much more text.
    pub async fn get_source(&self, actor: &Actor, key: &str) -> Result<Event> {
        self.read_start(actor).await?;
        let mut doc = self
            .store
            .get_source(key)
            .await?
            .ok_or_else(|| Error::not_found(format!("source {key}")))?;
        if let SourceOutcome::SameAs { key: orig } = &doc.outcome
            && let Some(o) = self.store.get_source(orig).await?
        {
            doc = o;
        }
        let event = doc
            .event
            .ok_or_else(|| Error::not_found(format!("source {key} (no text is kept)")))?;
        self.read_count(actor, 10).await?;
        self.audit(
            &actor.id,
            "read.get_source",
            key,
            json!({ "bytes": event.content.len() }),
        )
        .await;
        Ok(event)
    }
}
