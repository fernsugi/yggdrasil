//! The read path: search plus tree walk. One call gives the cards and their
//! place in the tree, inside a token budget.

use crate::actor::{Actor, Scope};
use crate::engine::Engine;
use crate::vectors;
use crate::walk::LONGEST_QUERY;
use chrono::{NaiveDate, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use ygg_core::card::{CardKind, CardRecord, CardStatus};
use ygg_core::event::{Event, Link};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::ports::{Hit, Notice, SearchScope};
use ygg_core::text::{data_json, estimate_tokens, part, truncate_chars};
use ygg_core::tree::{NodeMeta, Tree};
use ygg_core::{Error, Result};

/// Names of the parts of a search that need a model.
const MEANING: &str = "search by meaning";
const WALK: &str = "tree walk";
/// How many times a search goes from a replaced card to the one that replaced
/// it.
const MAX_REPLACED: usize = 8;
/// Longest link in an answer that is over its budget, in characters.
const LONG_LINK: usize = 300;
/// What a card gets when the tree walk went to its node. The walk can take a
/// wrong turn, so this is less than a clear difference in meaning.
const REACHED: f32 = 0.1;

/// Cards with their scores.
type Scored = Vec<(CardId, f32)>;

/// The vector of a question, and the cards near it. Both are empty when the
/// embedding model does not answer.
type Meaning = (Vec<f32>, Scored);

/// What speaks for a card.
#[derive(Default)]
struct Signs {
    /// How near its meaning is to the question: 0 at the relevance floor, 1 for
    /// the same text.
    meaning: f32,
    /// The share of the question's words that it has, see
    /// [`ygg_core::ports::Store::search_text`].
    words: f32,
    /// The tree walk went to its node.
    reached: bool,
}

impl Signs {
    /// The square of the words: a card with a few common words of the question
    /// stays below one with the right meaning, and a card with all the words
    /// goes above it. That is how somebody finds a ticket number or a name.
    fn score(&self) -> f32 {
        self.meaning + self.words.min(1.0).powi(2) + if self.reached { REACHED } else { 0.0 }
    }
}

/// Join the results of the searches, best card first. All similarities in
/// `near` and `reached` are at least the `floor`.
///
/// The places in the lists do not count. Each list has a first card, also when
/// nothing in it answers the question.
fn join(floor: f32, near: Scored, words: Scored, reached: Scored) -> Scored {
    let meaning = |similarity: f32| (similarity - floor) / (1.0 - floor).max(f32::EPSILON);
    let mut cards: BTreeMap<CardId, Signs> = BTreeMap::new();
    for (id, similarity) in near {
        cards.entry(id).or_default().meaning = meaning(similarity);
    }
    for (id, share) in words {
        cards.entry(id).or_default().words = share;
    }
    for (id, similarity) in reached {
        let card = cards.entry(id).or_default();
        (card.meaning, card.reached) = (meaning(similarity), true);
    }
    let mut out: Scored = cards.into_iter().map(|(id, s)| (id, s.score())).collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out
}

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
    pub score: f64,
}

/// Four digits are enough. A number of 32 bits gets many more on its way into an
/// answer, and nobody would count them.
fn short_score(score: f32) -> f64 {
    (f64::from(score) * 10_000.0).round() / 10_000.0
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
            score: short_score(score),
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

/// Tokens of an answer without its cards: the other fields, and the words of the
/// gateway around it.
const FRAME_TOKENS: usize = 80;

/// Characters of a long text in one answer.
const PART_CHARS: usize = 20_000;
/// The most characters that a caller can ask for.
const MAX_PART_CHARS: usize = 100_000;

/// Something whose long text is cut to one part.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Part<T> {
    /// The item with this part of its text.
    #[serde(flatten)]
    pub item: T,
    /// Characters of the whole text.
    pub chars: usize,
    /// Where the next part starts. `None` after the last one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<usize>,
}

/// Characters of a held text in the review queue. A title and the hints of an
/// event always get this much room.
pub(crate) const PREVIEW_CHARS: usize = 600;

/// Shorten what an event says beside its content. A tool sends the same words
/// as hints and as content: they leave the answer. Other words stay, up to
/// `max` characters. Call it before the content is cut.
pub(crate) fn shorten_around(event: &mut Event, max: usize) {
    let max = max.max(PREVIEW_CHARS);
    if let Some(hints) = &mut event.hints {
        let content = &event.content;
        hints.title.take_if(|w| event.title.as_ref() == Some(&*w));
        hints.what.take_if(|w| content.contains(&*w));
        hints.why.take_if(|w| content.contains(&*w));
        let words = [&mut hints.title, &mut hints.what, &mut hints.why];
        for words in words.into_iter().flatten() {
            *words = truncate_chars(words, max);
        }
    }
    if let Some(title) = &mut event.title {
        *title = truncate_chars(title, max);
    }
}

impl Part<()> {
    /// Cut the content of an event to the part that starts at this character.
    pub(crate) fn cut(event: Option<&mut Event>, offset: usize, max: Option<usize>) -> Self {
        let max = max.unwrap_or(PART_CHARS).clamp(1, MAX_PART_CHARS);
        let (mut chars, mut next_offset) = (0, None);
        if let Some(event) = event {
            shorten_around(event, max);
            chars = event.content.chars().count();
            (event.content, next_offset) = part(&event.content, offset, max);
        }
        Self {
            item: (),
            chars,
            next_offset,
        }
    }

    pub(crate) fn of<T>(self, item: T) -> Part<T> {
        Part {
            item,
            chars: self.chars,
            next_offset: self.next_offset,
        }
    }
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
    /// The owner of this branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// True for a node that the organization fixed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fixed: bool,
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
    /// The node itself, in the form that `propose_nodes` takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeMeta>,
    /// Child nodes.
    pub nodes: Vec<BrowseNode>,
    /// Cards, when the node is a leaf.
    pub cards: Vec<BrowseCard>,
}

/// The newest decision after this card, or the card itself.
fn newest<'a>(cards: &'a BTreeMap<CardId, CardRecord>, id: &CardId) -> Option<&'a CardRecord> {
    let mut card = cards.get(id)?;
    for _ in 0..MAX_REPLACED {
        if card.pointer.status != CardStatus::Superseded {
            break;
        }
        card = cards.get(card.pointer.superseded_by.as_ref()?)?;
    }
    (card.pointer.status != CardStatus::Superseded).then_some(card)
}

impl Engine {
    /// The check at the start of every read call: the permission, the calls
    /// per minute, and whether the user is already over the daily budget.
    async fn read_start(&self, actor: &Actor) -> Result<()> {
        self.read_call(actor).await?;
        self.read_count(actor, 0).await
    }

    /// Count a call that reads against the limit per minute.
    pub(crate) async fn read_call(&self, actor: &Actor) -> Result<()> {
        actor.require(Scope::Read)?;
        let limit = self.loaded().policy.settings.limits.reads_per_minute;
        self.call_of_this_minute("reads", actor, limit).await
    }

    /// Count a call that writes against the limit per minute. A program in a
    /// loop would keep the models busy, and the events of all others would wait.
    pub(crate) async fn write_call(&self, actor: &Actor) -> Result<()> {
        actor.require(Scope::Write)?;
        let limit = self.loaded().policy.settings.limits.writes_per_minute;
        let counted = self.call_of_this_minute("writes", actor, limit).await;
        if matches!(counted, Err(Error::RateLimited { .. })) {
            // Tell the admins one time a day.
            let day = self.now().format("%Y%m%d");
            let told = format!("writes-told:{}:{day}", actor.id);
            let told = self.store.incr(&told, 1, Duration::from_secs(2 * 86_400));
            if told.await.is_ok_and(|n| n == 1) {
                let detail = json!({ "actor": actor.id, "limit": limit });
                self.audit(&actor.id, "alert.many_writes", &actor.id, detail.clone())
                    .await;
                self.notifier
                    .notify(Notice {
                        kind: "many_writes".into(),
                        to: "admin".into(),
                        title: format!(
                            "{} wrote more than {limit} times in a minute. It can be a program in a loop",
                            actor.id
                        ),
                        detail,
                    })
                    .await;
            }
        }
        counted
    }

    async fn call_of_this_minute(&self, what: &str, actor: &Actor, limit: u64) -> Result<()> {
        let now = self.now();
        let key = format!("{what}:{}:{}", actor.id, now.format("%Y%m%d%H%M"));
        if self.store.incr(&key, 1, Duration::from_secs(120)).await? <= limit {
            return Ok(());
        }
        Err(Error::RateLimited {
            retry_after: Duration::from_secs(u64::from(60 - now.second().min(59))),
        })
    }

    /// Count the cards that a read call returns against the daily budget of
    /// the user. Crossing the budget is a bulk read: refuse and tell the admins.
    pub(crate) async fn read_count(&self, actor: &Actor, cards: u64) -> Result<()> {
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

    /// Read these cards, and with `newer` also the cards that replaced them.
    async fn read_cards(
        &self,
        mut ids: Vec<CardId>,
        newer: bool,
    ) -> Result<BTreeMap<CardId, CardRecord>> {
        let mut cards = BTreeMap::new();
        for _ in 0..=MAX_REPLACED {
            if ids.is_empty() {
                break;
            }
            let found = self.store.get_cards(&ids).await?;
            let by = |c: &CardRecord| c.pointer.superseded_by.clone();
            ids = found.iter().filter_map(by).collect();
            cards.extend(found.into_iter().map(|c| (c.pointer.id.clone(), c)));
            ids.retain(|id| newer && !cards.contains_key(id));
        }
        Ok(cards)
    }

    /// Turn ranked card ids into answer cards: follow replacements, hide what
    /// must be hidden, rank decided above proposed, fit the token budget.
    async fn answer(
        &self,
        tree: &Tree,
        ranked: Scored,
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
        for part in ranked.chunks(limit * 2) {
            if out.len() >= limit * 2 {
                break;
            }
            let ids = part.iter().map(|(id, _)| id.clone()).collect();
            let cards = self.read_cards(ids, !opts.include_superseded).await?;
            for (id, score) in part {
                let card = match opts.include_superseded {
                    true => cards.get(id),
                    // Give the newest decision, not the replaced one.
                    false => newest(&cards, id),
                };
                if let Some(card) = card
                    && !card.hidden
                    && card.pointer.status != CardStatus::Quarantined
                    && seen.insert(card.content.id.clone())
                {
                    out.push(Found::from_record(card.clone(), tree, *score));
                }
            }
        }
        out.truncate(limit * 2);
        // Decided cards go first. But the best cards are in the answer also when
        // they are only proposed or in conflict: nothing else may answer it.
        let decided_first = |a: &Found, b: &Found| {
            let rank = a.status.rank().cmp(&b.status.rank());
            rank.then(b.score.total_cmp(&a.score))
        };
        let best = limit.div_ceil(2).min(out.len());
        out[best..].sort_by(decided_first);
        out.truncate(limit);
        out.sort_by(decided_first);

        let size = |cards: &[Found]| FRAME_TOKENS + estimate_tokens(&data_json(&cards));
        let mut truncated = false;
        let mut text_limit = 4000usize;
        while size(&out) > budget && !out.is_empty() {
            truncated = true;
            if text_limit > 240 {
                text_limit /= 2;
                for c in &mut out {
                    c.what = truncate_chars(&c.what, text_limit);
                    c.why = truncate_chars(&c.why, text_limit / 2);
                    // No card may push the others out. Reading it gives the rest.
                    c.links.retain(|l| l.target.chars().count() <= LONG_LINK);
                    c.links.truncate(4);
                    for cards in [&mut c.supersedes, &mut c.conflicts_with, &mut c.see_also] {
                        cards.truncate(4);
                    }
                }
            } else if out.len() > 1 {
                // Of equal ones the last goes: the decided ones are in front.
                let score = |i: &usize| out[*i].score;
                let places = (0..out.len()).rev();
                let worst = places.min_by(|a, b| score(a).total_cmp(&score(b)));
                out.remove(worst.unwrap_or_default());
            } else {
                // A bit too long is better than no answer.
                out[0].links.clear();
                break;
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
    /// model does not answer, or when the store has the vectors of another one.
    async fn by_meaning(&self, query: &str, k: usize) -> Result<Option<Meaning>> {
        let embedder = &self.models.embedder;
        let texts = [query.to_string()];
        let vectors = async {
            vectors::check_model(&*self.store, &**embedder).await?;
            embedder.embed(&texts).await
        };
        let Some(mut vectors) = self.in_time(MEANING, vectors).await else {
            return Ok(None);
        };
        let vector = vectors.pop().unwrap_or_default();
        let scope = SearchScope::default();
        let near = self.store.search_vector(&vector, k, scope).await?;
        Ok(Some((vector, self.relevant(near))))
    }

    /// Nearest neighbours that are not near at all are not answers.
    fn relevant(&self, near: Vec<Hit>) -> Scored {
        let floor = self.models.embedder.relevance_floor();
        let near = near.into_iter().filter(|h| h.score >= floor);
        near.map(|h| (h.id, h.score)).collect()
    }

    /// Search by words, and join the result with the cards that the search by
    /// meaning and the tree walk gave.
    ///
    /// Each search gives only its best cards, but another card has a value
    /// there too. So the cards of one search are looked up in the other one.
    async fn ranked(&self, query: &str, meaning: Meaning, reached: Scored) -> Result<Scored> {
        let (vector, mut near) = meaning;
        let known = near.iter().chain(&reached).map(|(id, _)| id.clone());
        let known: Vec<CardId> = known.collect();
        let k = self.loaded().policy.settings.find.search_k;
        let scope = SearchScope::default();
        let words = self.store.search_text(query, k, &known, scope).await?;
        let words: Scored = words.into_iter().map(|h| (h.id, h.score)).collect();

        let known: BTreeSet<CardId> = known.into_iter().collect();
        let others = words.iter().map(|(id, _)| id.clone());
        let others: Vec<CardId> = others.filter(|id| !known.contains(id)).collect();
        near.extend(self.relevant(self.store.search_cards(&vector, &others).await?));

        let floor = self.models.embedder.relevance_floor();
        Ok(join(floor, near, words, reached))
    }

    /// Find the cards that answer a question: search by meaning, search by
    /// words and a tree walk, joined into one ranking.
    pub async fn find(&self, actor: &Actor, query: &str, opts: &FindOptions) -> Result<FindResult> {
        let started = Instant::now();
        self.read_start(actor).await?;
        let query = &truncate_chars(query.trim(), LONGEST_QUERY);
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
        let (meaning, walk) = futures::join!(self.by_meaning(query, f.search_k), walk);
        let meaning = meaning?;
        let mut unavailable = Vec::new();
        if meaning.is_none() {
            unavailable.push(MEANING.to_string());
        }
        if walk.is_none() {
            unavailable.push(WALK.to_string());
        }
        let meaning = meaning.unwrap_or_default();

        let reached = walk.unwrap_or_default();
        let hops = reached.iter().map(|r| r.hops).max().unwrap_or(0);
        let leaves: Vec<NodeId> = reached.into_iter().map(|r| r.node).collect();
        // Without the vector nothing says which cards of a leaf are close.
        let by_walk = self.store.search_nodes(&meaning.0, &leaves).await?;

        let ranked = self.ranked(query, meaning, self.relevant(by_walk)).await?;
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
        let query = &truncate_chars(query, LONGEST_QUERY);
        let l = self.loaded();
        let k = l.policy.settings.find.search_k;
        let meaning = self.by_meaning(query, k).await?;
        let unavailable = match &meaning {
            Some(_) => vec![],
            None => vec![MEANING.to_string()],
        };
        let ranked = self.ranked(query, meaning.unwrap_or_default(), vec![]);
        let (results, truncated) = self.answer(&l.tree, ranked.await?, opts).await?;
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
        let Some(card) = self.store.get_card(id).await? else {
            return Err(self.no_card(id).await);
        };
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
        let this = node.map(|n| {
            let found = l.tree.get(n).cloned();
            found.ok_or_else(|| Error::not_found(format!("node {n}")))
        });
        let this = this.transpose()?;
        let nodes = l
            .tree
            .child_nodes(node)
            .into_iter()
            .map(|c| BrowseNode {
                id: c.id.clone(),
                title: c.title.clone(),
                summary: c.summary.clone(),
                owner: c.owner.clone(),
                fixed: c.fixed,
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
            node: this,
            nodes,
            cards,
        })
    }

    /// Read the stored text of a source (a transcript, a thread), from the
    /// character `offset` on. Counts as ten cards against the daily limit,
    /// because it is much more text.
    pub async fn get_source(
        &self,
        actor: &Actor,
        key: &str,
        offset: usize,
        max: Option<usize>,
    ) -> Result<Part<Event>> {
        self.read_start(actor).await?;
        // One answer for all: a held event is a secret of its owner, and a
        // draft one of the people in it.
        let event = match self.store.get_source(key).await? {
            Some(doc) if self.reads_source(actor, &doc).await? => doc.event,
            _ => None,
        };
        let mut event =
            event.ok_or_else(|| Error::not_found(format!("source {key}: no text is kept")))?;
        let part = Part::cut(Some(&mut event), offset, max);
        self.read_count(actor, 10).await?;
        self.audit(
            &actor.id,
            "read.get_source",
            key,
            json!({ "bytes": event.content.len() }),
        )
        .await;
        Ok(part.of(event))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(name: &str) -> CardId {
        CardId::parse(&format!("dc-card-{name}")).unwrap()
    }

    /// The order of the cards. Each argument has the scores of one search.
    fn order(near: &[(&str, f32)], words: &[(&str, f32)], reached: &[(&str, f32)]) -> String {
        let list = |cards: &[(&str, f32)]| -> Scored {
            cards.iter().map(|(i, score)| (id(i), *score)).collect()
        };
        let joined = join(0.35, list(near), list(words), list(reached));
        let names = joined
            .iter()
            .map(|(id, _)| &id.as_str()["dc-card-".len()..]);
        names.collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn the_right_meaning_goes_before_a_few_equal_words() {
        // "other" is in both lists, and it is the first one by words.
        let (near, words) = ([("right", 0.7), ("other", 0.5)], [("other", 0.4)]);
        assert_eq!(order(&near, &words, &[]), "right other");
    }

    #[test]
    fn all_the_words_go_before_a_near_meaning() {
        let near = [("a", 0.6), ("b", 0.58)];
        assert_eq!(order(&near, &[("ticket", 0.9)], &[]), "ticket a b");
        // A very short text has no more than all the words.
        let words = [("b", 1.6), ("a", 1.0)];
        assert_eq!(order(&near, &words, &[]), "a b");
    }

    #[test]
    fn a_wrong_turn_of_the_walk_does_not_hide_the_right_card() {
        let near = [("right", 0.7), ("x", 0.55), ("y", 0.54)];
        let reached = [("x", 0.55), ("y", 0.54), ("z", 0.4)];
        assert_eq!(order(&near, &[], &reached), "right x y z");
        // Between two that are about equally near, the walk decides.
        let near = [("a", 0.6), ("b", 0.58)];
        assert_eq!(order(&near, &[], &[("b", 0.58)]), "b a");
        // It also finds a near card that the search by meaning left out.
        assert_eq!(order(&near, &[], &[("c", 0.7)]), "c a b");
    }

    #[test]
    fn one_search_alone_gives_its_own_order() {
        let list = [("c", 0.9), ("a", 0.5), ("b", 0.5)];
        assert_eq!(order(&[], &list, &[]), "c a b");
        assert_eq!(order(&list, &[], &[]), "c a b");
        assert_eq!(order(&[], &[], &[]), "");
        // A floor of 1 keeps only equal texts.
        let joined = join(1.0, vec![(id("a"), 1.0)], vec![], vec![]);
        assert_eq!(joined, [(id("a"), 0.0)]);
    }
}
