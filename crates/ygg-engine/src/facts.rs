//! What sets the level of a change: the facts for the rules, and the look of
//! the decision model. The facts come from what the change does to each card
//! and node, and from who said its sources. They never come from what the
//! proposer says about the change.

use crate::ask;
use crate::asked::{Asked, NoReview};
use crate::describe::{Reader, parts, source_only};
use crate::engine::{Engine, Loaded};
use crate::review::{brought_by, by_hand};
use crate::walk::chunks;
use chrono::Duration as ChronoDuration;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;
use ygg_core::Result;
use ygg_core::card::{CardStatus, Pointer};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::policy::LevelDecision;
use ygg_core::ports::{PrKind, PrRecord, SourceOutcome};
use ygg_core::repo::{Op, PrDiff, only_moved};
use ygg_core::rules::{Facts, Value, known_facts};
use ygg_core::tree::{NodeMeta, Tree};

/// How many characters the decision model reads at once.
const LEVEL_CHARS: usize = 6_000;
/// The cards of an author count for this many days.
const AUTHOR_DAYS: i64 = 7;
/// The store keeps the counter of a day a little longer.
const AUTHOR_TTL: Duration = Duration::from_secs((AUTHOR_DAYS as u64 + 1) * 86_400);

/// Names that a rule can ask for. Empty text stands for nobody that we know.
type Names = BTreeSet<String>;

/// What a rule can name about one card or node of a change.
struct Part {
    /// Its top-level node, before and after.
    branches: Names,
    /// The team of the change, and the owners before and after.
    teams: Names,
    /// Who said the sources, who confirmed, or who asked for the change.
    authors: Names,
}

/// Where a text of a change is.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TextOf {
    Card(CardId),
    /// The key of the event.
    Source(String),
    Node(NodeId),
}

/// The texts of a change that can have an order to an AI system.
#[derive(Default)]
pub(crate) struct Suspects {
    /// The scanner or the decision model marked these.
    marked: BTreeSet<TextOf>,
    /// The decision model could not look. Then each other text can have one too.
    others: bool,
}

impl Suspects {
    /// Is one of these texts marked?
    pub(crate) fn marked(&self, texts: impl IntoIterator<Item = TextOf>) -> bool {
        texts.into_iter().any(|text| self.marked.contains(&text))
    }

    /// Must a reviewer look for an order, when these texts are `marked` or not?
    pub(crate) fn asks(&self, marked: bool) -> bool {
        marked || self.others
    }
}

impl fmt::Display for TextOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Card(id) => write!(f, "card {id}"),
            Self::Source(key) => write!(f, "the source {key}"),
            Self::Node(id) => write!(f, "node {id}"),
        }
    }
}

/// What a change does.
#[derive(Default)]
struct Look {
    /// How many cards have each of these facts.
    counts: BTreeMap<&'static str, usize>,
    top_level_changed: bool,
    parts: Vec<Part>,
    /// New text from outside.
    texts: Vec<(TextOf, String)>,
    /// The sources that must support something new, with who said them.
    sources: BTreeMap<String, String>,
}

impl Look {
    fn count(&mut self, fact: &'static str, yes: bool) {
        *self.counts.entry(fact).or_default() += usize::from(yes);
    }
}

/// The lines of a text that the old one does not have.
fn new_lines(text: &str, old: &str) -> String {
    let old: BTreeSet<&str> = old.lines().collect();
    let new = text.lines().filter(|line| !old.contains(line));
    new.collect::<Vec<_>>().join("\n")
}

fn or_nobody(names: &Names) -> impl Iterator<Item = &str> {
    let nobody = names.is_empty().then_some("");
    names.iter().map(String::as_str).chain(nobody)
}

/// A card that a change touches.
struct Touched<'a> {
    before: Option<&'a Pointer>,
    after: &'a Pointer,
    /// Where it was, and where it is.
    nodes: Vec<&'a NodeId>,
}

fn touched(diff: &PrDiff) -> Vec<Touched<'_>> {
    let card = |before, after, nodes| Touched {
        before,
        after,
        nodes,
    };
    let mut all: BTreeMap<&CardId, Touched> = BTreeMap::new();
    for (node, p) in &diff.cards_added {
        all.insert(&p.id, card(None, p, vec![node]));
    }
    for (id, from, to, p) in &diff.cards_moved {
        all.insert(id, card(Some(p), p, vec![from, to]));
    }
    for c in &diff.cards_changed {
        // A card can move and change at the same time.
        let moved = all.remove(&c.after.id).map(|card| card.nodes);
        let nodes = moved.unwrap_or_else(|| vec![&c.node]);
        all.insert(&c.after.id, card(Some(&c.before), &c.after, nodes));
    }
    all.into_values().collect()
}

impl Engine {
    /// The level that a change needs, and why: the highest one that a rule or
    /// the decision model gives. Also the texts that look like an instruction to
    /// an AI system.
    pub(crate) async fn assess(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
        asked: &mut Asked,
    ) -> std::result::Result<(LevelDecision, Suspects), NoReview> {
        let look = self.look_at(l, record, diff).await?;
        let found = self.instructions(l, &look.texts, asked).await?;
        let (marked, notes): (BTreeSet<_>, Vec<_>) = found.into_iter().unzip();
        let facts = self.facts(record, diff, &look, &marked).await?;
        let mut decision = l.policy.levels.evaluate(&facts)?;
        decision.reasons.extend(notes);
        if let Some(level) = self.raised(l, diff, &decision.level, asked).await? {
            let why = format!("the decision model raised the level to {level}");
            decision.reasons.push(why);
            decision.level = level;
        }
        let others = false;
        Ok((decision, Suspects { marked, others }))
    }

    /// The same texts when the decision model cannot read the change: what the
    /// scanner finds, and all others can have an order too.
    pub(crate) async fn suspects(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<Suspects> {
        let texts = self.look_at(l, record, diff).await?.texts.into_iter();
        let found = texts.filter(|(_, text)| !l.scanner.injection_hits(text).is_empty());
        Ok(Suspects {
            marked: found.map(|(what, _)| what).collect(),
            others: true,
        })
    }

    /// The level above `level` that the decision model gives a change.
    async fn raised(
        &self,
        l: &Loaded,
        diff: &PrDiff,
        level: &str,
        asked: &mut Asked,
    ) -> std::result::Result<Option<String>, NoReview> {
        let higher = ask::higher(&l.policy.levels, level).into_iter();
        let (names, questions): (Vec<_>, Vec<_>) = higher.unzip();
        if questions.is_empty() || !self.models.decider.semantic() {
            return Ok(None);
        }
        let mut open = 0;
        let sections = self.sections(&l.tree, diff, Reader::Level).await?;
        for part in parts(&sections, LEVEL_CHARS) {
            // After a yes, only the levels above it can still change something.
            let left = &questions[open..];
            let answers = self.decide_once(asked, &part, left).await?;
            let yes = answers.iter().rposition(|a| a.yes() >= ask::RISK_MIN);
            open += yes.map_or(0, |i| i + 1);
            if open == questions.len() {
                break;
            }
        }
        Ok(open.checked_sub(1).map(|i| names[i].clone()))
    }

    /// Look at each card and node of a change.
    async fn look_at(&self, l: &Loaded, record: &PrRecord, diff: &PrDiff) -> Result<Look> {
        let mut look = Look::default();
        let mut tree: Tree = l.tree.clone();
        for op in diff.to_ops() {
            if let Op::PutNode { node } = op {
                tree.upsert(node)?;
            }
        }
        let old = self.old_branches().await?;
        let branches = |node: &NodeId| {
            let top = tree.top_of(node).or_else(|| l.tree.top_of(node));
            let all = top.into_iter().flat_map(|top| old.with(top));
            all.map(ToString::to_string).collect::<Names>()
        };
        // Who asked for it. In a batch, each source tells who said it.
        let caller = record.author.clone().unwrap_or_default();
        let batch = record.kind == PrKind::Ingest;
        let part = |nodes: &[&NodeId], owners: Names| Part {
            branches: nodes.iter().flat_map(|n| branches(n)).collect(),
            teams: owners.into_iter().chain(record.team.clone()).collect(),
            authors: (!batch).then(|| caller.clone()).into_iter().collect(),
        };

        for card in touched(diff) {
            let (before, after) = (card.before, card.after);
            let was = |status| before.is_some_and(|b| b.status == status);
            let gets = |status| after.status == status && !was(status);
            look.count("cards_changed", true);
            look.count("status_changes", before.is_some() && !was(after.status));
            look.count("conflicts", gets(CardStatus::Conflict));
            look.count("quarantines", gets(CardStatus::Quarantined));
            let deleted = after.deleted && !before.is_some_and(|b| b.deleted);
            look.count("deletions", deleted);

            let old = match before {
                Some(p) => self.text_of(p).await?,
                None => None,
            };
            let new = match before {
                Some(b) if b.hash == after.hash || after.deleted => None,
                _ => self.text_of(after).await?,
            };
            let owners = old.iter().chain(&new).map(|c| c.owner.clone());
            let mut part = part(&card.nodes, owners.collect());

            let more = old.filter(|old| new.as_ref().is_some_and(|new| source_only(old, new)));
            let other_text = before.is_some() && new.is_some() && more.is_none();
            let replaces = |id| before.is_none_or(|b| !b.supersedes.contains(id));
            let replaces = after.supersedes.iter().any(replaces);
            look.count("duplicates", more.is_some());
            look.count("updates", other_text || replaces);
            if let Some(new) = new {
                // A new text needs all of its sources. A text that was there before
                // needs the new ones. But when they decide a proposal, it says more
                // than before, and all of them together must support that.
                let decides = before.is_some_and(|b| b.draft_status() != after.draft_status());
                let known = more.filter(|_| !decides);
                let text = match &known {
                    Some(old) => {
                        // Links that come from a merged card, because this change
                        // joins the two, are not new either.
                        let mut before = old.all_text();
                        for c in &diff.cards_changed {
                            if c.after.superseded_by.as_ref() == Some(&after.id)
                                && c.before.counts()
                                && let Some(joined) = self.text_of(&c.before).await?
                            {
                                before = format!("{before}\n{}", joined.all_text());
                            }
                        }
                        new_lines(&new.all_text(), &before)
                    }
                    None => new.all_text(),
                };
                look.texts.push((TextOf::Card(after.id.clone()), text));
                let known = known.map(|old| old.links).unwrap_or_default();
                for link in new.links.iter().filter(|link| !known.contains(link)) {
                    let target = &link.target;
                    part.authors.extend(match link.kind.as_str() {
                        "source" => Some(self.look_at_source(&mut look, target, &caller).await?),
                        "confirmed-by" => Some(target.clone()),
                        _ => None,
                    });
                }
            }
            look.parts.push(part);
        }

        let old = diff.nodes_changed.iter().map(|(old, _)| old);
        let new = diff.nodes_changed.iter().map(|(_, new)| new);
        let new: Vec<&NodeMeta> = new.chain(&diff.nodes_added).collect();
        for n in &new {
            let words = n.words().collect::<Vec<_>>().join("\n");
            look.texts.push((TextOf::Node(n.id.clone()), words));
        }
        for n in old.chain(&diff.nodes_removed).chain(new) {
            // The mark `fixed` alone does not tell it: the proposer can leave
            // it out.
            look.top_level_changed |= n.fixed || n.parent.is_none();
            let owners = n.owner.iter().cloned().collect();
            look.parts.push(part(&[&n.id], owners));
        }
        if look.parts.is_empty() {
            // Policy files are in no branch.
            look.parts.push(part(&[], Names::new()));
        }
        Ok(look)
    }

    /// Take in a source that must support something new. Gives who said it.
    async fn look_at_source(&self, look: &mut Look, key: &str, caller: &str) -> Result<String> {
        if let Some(who) = look.sources.get(key) {
            return Ok(who.clone());
        }
        let event = self.store.get_source(key).await?.and_then(|doc| doc.event);
        let mut who = caller.to_string();
        if let Some(e) = event {
            let text = format!("{}\n{}", e.text_around(), e.content);
            look.texts.push((TextOf::Source(key.to_string()), text));
            who = e.submitted_by.unwrap_or_default();
        }
        look.sources.insert(key.to_string(), who.clone());
        Ok(who)
    }

    /// Texts that look like an instruction to an AI system, with a note for each.
    /// A note does not quote the text: it stays when the card is deleted.
    async fn instructions(
        &self,
        l: &Loaded,
        texts: &[(TextOf, String)],
        asked: &mut Asked,
    ) -> std::result::Result<Vec<(TextOf, String)>, NoReview> {
        let question = [ask::injection()];
        let mut found = Vec::new();
        for (what, text) in texts {
            if !l.scanner.injection_hits(text).is_empty() {
                let note = "has text that looks like an instruction to an AI system";
                found.push((what.clone(), format!("{what} {note}")));
                continue;
            }
            if !self.models.decider.semantic() {
                continue;
            }
            for part in chunks(text, LEVEL_CHARS) {
                let answers = self.decide_once(asked, &part, &question).await?;
                if answers.iter().any(|a| a.yes() >= ask::INJECTION_MIN) {
                    let note = format!(
                        "the decision model marked {what} as a possible instruction to an AI system"
                    );
                    found.push((what.clone(), note));
                    break;
                }
            }
        }
        Ok(found)
    }

    /// The facts for the rules: one set for each branch, team, author and kind
    /// that go together in this change.
    async fn facts(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
        look: &Look,
        suspects: &BTreeSet<TextOf>,
    ) -> Result<Vec<Facts>> {
        let mut trust = 1.0f32;
        let keys = record.sources.iter().chain(look.sources.keys());
        let systems: BTreeSet<&str> = keys.filter_map(|k| k.split(':').next()).collect();
        for system in systems {
            trust = trust.min(self.trust(system).await);
        }
        let branches: BTreeSet<&String> = look.parts.iter().flat_map(|p| &p.branches).collect();
        let mut common = known_facts();
        let mut set = |name: &str, value: Value| common.insert(name.to_string(), value);
        for (fact, n) in &look.counts {
            set(fact, (*n).into());
        }
        set("cards_added", diff.cards_added.len().into());
        set("cards_moved", diff.cards_moved.len().into());
        set("nodes_added", diff.nodes_added.len().into());
        set("nodes_changed", diff.nodes_changed.len().into());
        set("nodes_removed", diff.nodes_removed.len().into());
        set("branches", branches.len().into());
        set("config_changed", (!diff.config_changed.is_empty()).into());
        set("top_level_changed", look.top_level_changed.into());
        set("injection_suspected", (!suspects.is_empty()).into());
        set("unverified", record.flags.contains("unverified").into());
        set("source_trust", f64::from(trust).into());

        // A card that is only replaced, or a node, has no author of its own.
        // Everybody who caused something in this change counts for it.
        let everybody: Names = look.parts.iter().flat_map(|p| p.authors.clone()).collect();
        let mut together = BTreeSet::new();
        for part in &look.parts {
            let own = !part.authors.is_empty();
            for branch in or_nobody(&part.branches) {
                for team in or_nobody(&part.teams) {
                    for author in or_nobody(if own { &part.authors } else { &everybody }) {
                        together.insert((branch, team, author));
                    }
                }
            }
        }
        let kinds = by_hand(record).then_some(PrKind::External.as_str());
        let kinds: BTreeSet<&str> = kinds.into_iter().chain([record.kind.as_str()]).collect();
        let (mut strict, mut written) = (BTreeSet::new(), BTreeMap::new());
        let mut out = Vec::new();
        for (branch, team, author) in together {
            if let Ok(top) = NodeId::parse(branch)
                && self.is_strict(&top).await
            {
                strict.insert(branch);
            }
            if !written.contains_key(author) {
                written.insert(author, self.author_cards(author).await?);
            }
            for kind in &kinds {
                let mut f = common.clone();
                let mut set = |name: &str, value: Value| f.insert(name.to_string(), value);
                set("branch", branch.into());
                set("strict", strict.contains(branch).into());
                set("team", team.into());
                set("author", author.into());
                set("author_cards_7d", written[author].into());
                set("kind", (*kind).into());
                out.push(f);
            }
        }
        Ok(out)
    }

    /// The counter for the cards of an author, `back` days ago.
    fn author_day(&self, author: &str, back: i64) -> String {
        let day = self.now() - ChronoDuration::days(back);
        format!("authorcards:{author}:{}", day.format("%Y%m%d"))
    }

    /// How many cards of an author were merged in the last days.
    async fn author_cards(&self, author: &str) -> Result<usize> {
        let mut sum = 0;
        if !author.is_empty() {
            for back in 0..AUTHOR_DAYS {
                let day = self.author_day(author, back);
                sum += self.store.incr(&day, 0, AUTHOR_TTL).await?;
            }
        }
        Ok(sum as usize)
    }

    /// Count the cards of a merged change for their authors.
    pub(crate) async fn count_cards(&self, record: &PrRecord) -> Result<()> {
        let mut written: BTreeMap<String, BTreeSet<CardId>> = BTreeMap::new();
        if record.kind == PrKind::Ingest {
            // An event that was read again names the cards of both times.
            let brought = brought_by(record);
            for key in &record.sources {
                let Some(doc) = self.store.get_source(key).await? else {
                    continue;
                };
                if let Some(author) = doc.event.and_then(|e| e.submitted_by)
                    && let SourceOutcome::Carded { cards, pr } = doc.outcome
                    && pr.as_ref() == Some(&record.id)
                {
                    let cards = cards.into_iter().filter(|c| brought.contains(c));
                    written.entry(author).or_default().extend(cards);
                }
            }
        } else if let Some(author) = &record.author {
            let moved = only_moved(&record.ops);
            let cards = record.ops.iter().filter_map(|op| match op {
                Op::PutCard { pointer, .. } => Some(&pointer.id),
                _ => None,
            });
            let cards = cards.filter(|id| !moved.contains(id));
            written.insert(author.clone(), cards.cloned().collect());
        }
        for (author, cards) in written {
            let day = self.author_day(&author, 0);
            self.store
                .incr(&day, cards.len() as u64, AUTHOR_TTL)
                .await?;
        }
        Ok(())
    }
}
