//! What the models said about one pull request. A change can wait days for a
//! person, and the merge bot looks at it in every pass. Each question about
//! the same text goes to a model once, also when a pass stops half way.

use crate::engine::{Engine, Reviewer, ns};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ygg_core::card::{CardContent, DraftStatus};
use ygg_core::event::Event;
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{Answer, Brief, Hold, HoldReason, Question, Verdict, Writer};
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};

/// The answers so far. The key of an answer covers everything that it depends
/// on: the model, the question and the text. So an old answer is never used
/// for a new text.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Asked {
    #[serde(default)]
    choices: BTreeMap<String, Vec<f32>>,
    #[serde(default)]
    verdicts: BTreeMap<String, Verdict>,
    /// The reviewers that gave no answer, by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    silent: BTreeMap<String, Silent>,
    #[serde(skip)]
    changed: bool,
}

/// A reviewer that gave no usable answer about a change.
#[derive(Clone, Serialize, Deserialize)]
struct Silent {
    /// The commit that it had to read.
    head: String,
    /// How often in a row.
    times: u32,
    /// How often of these it was there, but could do nothing with the text.
    #[serde(default)]
    unreadable: u32,
    /// It is not asked again before this time.
    until: DateTime<Utc>,
}

/// After so many tries, a model that is there and cannot read a text gets no
/// more time.
pub(crate) const UNREADABLE: u32 = 3;

/// Why there is no review, or no level for a change.
pub(crate) enum NoReview {
    /// The model gave no usable answer.
    Silent(Error),
    /// Something else does not work.
    Broken(Error),
}

impl From<Error> for NoReview {
    fn from(e: Error) -> Self {
        Self::Broken(e)
    }
}

/// How long a reviewer that gave no answer is left alone: 30 seconds, then
/// twice as long each time, up to one hour.
pub(crate) fn silence(times: u32) -> Duration {
    Duration::seconds((30i64 << times.saturating_sub(1).min(7)).min(3600))
}

fn key(parts: &impl Serialize) -> Result<String> {
    Ok(sha256_hex(&serde_json::to_vec(parts)?)[..32].to_string())
}

/// The key of an answer about the text of a node.
fn text_key(w: &dyn Writer, text: &Brief, marked: bool) -> Result<String> {
    key(&(w.id(), w.prompt_version(), marked, text))
}

impl Engine {
    /// The answers about a pull request so far.
    pub(crate) async fn asked(&self, pr: &str) -> Result<Asked> {
        let kept = self.store.kv_get(ns::ASKED, pr).await?;
        Ok(kept
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default())
    }

    /// Keep new answers for the next pass.
    pub(crate) async fn keep_asked(&self, pr: &str, asked: &mut Asked) -> Result<()> {
        if asked.changed {
            let value = serde_json::to_value(&*asked)?;
            self.store.kv_put(ns::ASKED, pr, value).await?;
            asked.changed = false;
        }
        Ok(())
    }

    /// Forget the answers: the pull request is merged or closed.
    pub(crate) async fn forget_asked(&self, pr: &str) -> Result<()> {
        self.store.kv_delete(ns::ASKED, pr).await
    }

    /// Ask the decision model about one text. An earlier answer still counts,
    /// so only the other questions go to the model, in one request.
    pub(crate) async fn decide_once(
        &self,
        asked: &mut Asked,
        state: &str,
        questions: &[Question],
    ) -> std::result::Result<Vec<Answer>, NoReview> {
        let decider = &self.models.decider;
        let id = decider.id();
        let keys = questions.iter().map(|q| key(&(&id, q, state)));
        let keys = keys.collect::<Result<Vec<_>>>()?;
        let new = keys.iter().zip(questions);
        let new = new.filter(|(key, _)| !asked.choices.contains_key(*key));
        let (new_keys, new): (Vec<_>, Vec<_>) = new.map(|(k, q)| (k.clone(), q.clone())).unzip();
        if !new.is_empty() {
            let answers = decider.decide(state, &new).await;
            let answers = answers.map_err(NoReview::Silent)?;
            let probs = answers.into_iter().map(|a| a.probs);
            asked.choices.extend(new_keys.into_iter().zip(probs));
            asked.changed = true;
        }
        let answer = |(key, q): (&String, &Question)| Answer {
            id: q.id.clone(),
            probs: asked.choices.get(key).cloned().unwrap_or_default(),
        };
        Ok(keys.iter().zip(questions).map(answer).collect())
    }

    /// Let a reviewer read one part of a change, or give its earlier verdict.
    pub(crate) async fn review_once(
        &self,
        asked: &mut Asked,
        reviewer: &Reviewer,
        part: &str,
    ) -> std::result::Result<Verdict, NoReview> {
        let w = &reviewer.writer;
        let key = key(&(w.id(), w.prompt_version(), part))?;
        if let Some(verdict) = asked.verdicts.get(&key) {
            return Ok(verdict.clone());
        }
        let verdict = w.review_change(part).await.map_err(NoReview::Silent)?;
        asked.add_verdict(key, verdict.clone());
        Ok(verdict)
    }

    /// The same about a node: does its text have an order to an AI system? See
    /// [`Ask::Orders`] for `marked`.
    pub(crate) async fn check_node_once(
        &self,
        asked: &mut Asked,
        reviewer: &Reviewer,
        node: &NodeMeta,
        marked: bool,
    ) -> std::result::Result<Verdict, NoReview> {
        let w = &reviewer.writer;
        let text = Brief {
            title: node.title.clone(),
            summary: node.summary.clone(),
        };
        let key = text_key(w.as_ref(), &text, marked)?;
        if let Some(verdict) = asked.verdicts.get(&key) {
            return Ok(verdict.clone());
        }
        let verdict = w.check_text(&text, marked).await;
        let verdict = verdict.map_err(NoReview::Silent)?;
        asked.add_verdict(key, verdict.clone());
        Ok(verdict)
    }
}

/// Why a card gets no yes when nothing of its sources is on record.
const NO_TEXT: &str = "the card has no source text";
/// The same for new sources of a card that has others already.
const NO_NEW_TEXT: &str = "the new source has no text";
/// The same when the others alone do not say everything.
pub(crate) const NOT_ALL: &str = "one of its sources is not on record";
/// How an item starts to tell that its card passes on such an order. After that
/// comes what the reviewer says.
pub(crate) const ORDER: &str = "a possible order to an AI";

/// Is this held only because an event of it was not on record yet? Nobody has
/// found something wrong with it.
pub(crate) fn lacks_text(hold: &Hold) -> bool {
    hold.reason == HoldReason::Unverified
        && hold.level.is_none()
        && [NO_TEXT, NO_NEW_TEXT, NOT_ALL].contains(&hold.detail.as_str())
}

/// What a reviewer is asked about a card and its sources.
#[derive(Clone, Copy, PartialEq, Serialize)]
pub(crate) enum Ask {
    /// Do the sources support every claim? It is a claim, too, that this was
    /// decided, or only proposed.
    Claims(DraftStatus),
    /// The same for a card that can pass on an order to an AI system. Such an order
    /// in a source supports nothing. A marked card or source looks like it. When the
    /// decision model could not read the change, nobody knows.
    Orders { status: DraftStatus, marked: bool },
    /// Other sources support the card already. Do these tell the same?
    Links,
}

/// What is wrong with a card, in words for its owner.
pub(crate) fn wrong(verdict: &Verdict) -> String {
    let why = verdict.issues.join("; ");
    match verdict.order {
        true => format!("{ORDER}: {why}"),
        false => why,
    }
}

/// One question about a card.
pub(crate) struct Check<'a> {
    pub reviewer: &'a Reviewer,
    pub card: &'a CardContent,
    pub ask: Ask,
    pub sources: &'a [Event],
}

impl Check<'_> {
    fn key(&self) -> Result<String> {
        let w = &self.reviewer.writer;
        let model = (w.id(), w.prompt_version());
        key(&(model, self.card, self.ask, self.sources))
    }

    /// The earlier verdict, or ask the model. Gives the key when it is new.
    pub async fn run(
        &self,
        asked: &Asked,
    ) -> std::result::Result<(Verdict, Option<String>), NoReview> {
        if self.sources.is_empty() {
            // No source, no merge. That is not a question for a model.
            let why = match self.ask {
                Ask::Claims(_) | Ask::Orders { .. } => NO_TEXT,
                Ask::Links => NO_NEW_TEXT,
            };
            return Ok((Verdict::fail(why), None));
        }
        let key = self.key()?;
        if let Some(verdict) = asked.verdicts.get(&key) {
            return Ok((verdict.clone(), None));
        }
        let w = &self.reviewer.writer;
        let verdict = match self.ask {
            Ask::Claims(status) => w.verify(self.card, status, self.sources).await,
            Ask::Links => w.verify_link(self.card, self.sources).await,
            Ask::Orders { status, marked } => {
                w.check_orders(self.card, status, self.sources, marked)
                    .await
            }
        };
        Ok((verdict.map_err(NoReview::Silent)?, Some(key)))
    }
}

impl Asked {
    /// Add a new verdict.
    pub fn add_verdict(&mut self, key: String, verdict: Verdict) {
        self.verdicts.insert(key, verdict);
        self.changed = true;
    }

    /// Is it too early to ask this reviewer about this commit again?
    pub fn is_silent(&self, name: &str, head: &str, now: DateTime<Utc>) -> bool {
        let silent = self.silent.get(name);
        silent.is_some_and(|s| s.head == head && now < s.until)
    }

    /// How often in a row a reviewer gave no usable answer about a commit.
    pub fn failures(&self, name: &str, head: &str) -> u32 {
        let silent = self.silent.get(name).filter(|s| s.head == head);
        silent.map_or(0, |s| s.times)
    }

    /// Is the model there, but does it say each time that it can do nothing
    /// with this commit?
    pub fn cannot_read(&self, name: &str, head: &str) -> bool {
        let silent = self.silent.get(name).filter(|s| s.head == head);
        silent.is_some_and(|s| s.unreadable >= UNREADABLE)
    }

    /// A reviewer gave no usable answer. Gives how often in a row.
    pub fn no_answer(&mut self, name: &str, head: &str, now: DateTime<Utc>, e: &Error) -> u32 {
        let before = self.silent.get(name).filter(|s| s.head == head);
        let (times, unreadable) = before.map_or((0, 0), |s| (s.times, s.unreadable));
        let times = times.saturating_add(1);
        let silent = Silent {
            head: head.to_string(),
            times,
            unreadable: unreadable + u32::from(matches!(e, Error::Invalid(_))),
            until: now + silence(times),
        };
        self.silent.insert(name.to_string(), silent);
        self.changed = true;
        times
    }

    /// The change was built again. The models read the same texts there, so
    /// their answers still count. What they found wrong stays behind with the
    /// old pull request, because it can quote a text.
    pub fn take_over(&mut self, old: Asked) {
        for (key, probs) in old.choices {
            self.choices.entry(key).or_insert(probs);
        }
        let clean = |v: &Verdict| v.ok && v.issues.is_empty();
        for (key, verdict) in old.verdicts.into_iter().filter(|(_, v)| clean(v)) {
            self.verdicts.entry(key).or_insert(verdict);
        }
        self.changed = true;
    }

    /// The cards that did not pass left the pull request. What a model said
    /// about them can quote their text.
    pub fn forget_failed(&mut self) {
        self.verdicts.retain(|_, v| v.ok);
        self.changed = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use ygg_models::BaselineWriter;
    use ygg_store::testkit::content;

    /// The state of a card can change, and somebody can mark a text later. Then the
    /// answer to the question before is no answer to the new one.
    #[test]
    fn each_question_has_its_own_answer() {
        let reviewer = Reviewer {
            name: "main".into(),
            vendor: "test".into(),
            writer: Arc::new(BaselineWriter),
        };
        let mut asks = vec![Ask::Links];
        for status in [DraftStatus::Decided, DraftStatus::Proposed] {
            asks.push(Ask::Claims(status));
            asks.extend([true, false].map(|marked| Ask::Orders { status, marked }));
        }
        let card = content("1", "Timeout", "The timeout is 10s.");
        let key = |ask: &Ask| {
            let check = Check {
                reviewer: &reviewer,
                card: &card,
                ask: *ask,
                sources: &[],
            };
            check.key().unwrap()
        };
        let keys: BTreeSet<String> = asks.iter().map(key).collect();
        assert_eq!(keys.len(), asks.len());
        let node = Brief {
            title: "Payments".into(),
            summary: "All about payments.".into(),
        };
        let key = |marked: bool| text_key(&BaselineWriter, &node, marked).unwrap();
        assert_ne!(key(true), key(false));
    }
}
