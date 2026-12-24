//! What the models said about one pull request. A change can wait days for a
//! person, and the merge bot looks at it in every pass. Each question about
//! the same text goes to a model once, also when a pass stops half way.

use crate::engine::{Engine, Reviewer, ns};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ygg_core::Result;
use ygg_core::card::CardContent;
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{Answer, Question, Verdict};

/// The answers so far. The key of an answer covers everything that it depends
/// on: the model, the question and the text. So an old answer is never used
/// for a new text.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Asked {
    #[serde(default)]
    choices: BTreeMap<String, Vec<f32>>,
    #[serde(default)]
    verdicts: BTreeMap<String, Verdict>,
    #[serde(skip)]
    changed: bool,
}

fn key(parts: &impl Serialize) -> Result<String> {
    Ok(sha256_hex(&serde_json::to_vec(parts)?)[..32].to_string())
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

    /// Ask the decision model, or give its earlier answer.
    pub(crate) async fn decide_once(
        &self,
        asked: &mut Asked,
        state: &str,
        question: &Question,
    ) -> Result<Answer> {
        let decider = &self.models.decider;
        let key = key(&(decider.id(), question, state))?;
        let probs = match asked.choices.get(&key) {
            Some(probs) => probs.clone(),
            None => {
                let answer = decider
                    .decide(state, std::slice::from_ref(question))
                    .await?
                    .into_iter()
                    .next();
                let probs = answer.map(|a| a.probs).unwrap_or_default();
                asked.choices.insert(key, probs.clone());
                asked.changed = true;
                probs
            }
        };
        Ok(Answer {
            id: question.id.clone(),
            probs,
        })
    }

    /// Let a reviewer read one part of a change, or give its earlier verdict.
    pub(crate) async fn review_once(
        &self,
        asked: &mut Asked,
        reviewer: &Reviewer,
        part: &str,
    ) -> Result<Verdict> {
        let w = &reviewer.writer;
        let key = key(&(w.id(), w.prompt_version(), part))?;
        if let Some(verdict) = asked.verdicts.get(&key) {
            return Ok(verdict.clone());
        }
        let verdict = w.review_change(part).await?;
        asked.add_verdict(key, verdict.clone());
        Ok(verdict)
    }
}

/// One check of a card against its sources.
pub(crate) struct Check<'a> {
    reviewer: &'a Reviewer,
    card: &'a CardContent,
    sources: &'a [String],
}

impl<'a> Check<'a> {
    pub fn new(reviewer: &'a Reviewer, card: &'a CardContent, sources: &'a [String]) -> Self {
        Self {
            reviewer,
            card,
            sources,
        }
    }

    fn key(&self) -> Result<String> {
        let w = &self.reviewer.writer;
        key(&(w.id(), w.prompt_version(), self.card, self.sources))
    }

    /// The earlier verdict, or ask the model. Gives the key when it is new.
    pub async fn run(&self, asked: &Asked) -> Result<(Verdict, Option<String>)> {
        let key = self.key()?;
        if let Some(verdict) = asked.verdicts.get(&key) {
            return Ok((verdict.clone(), None));
        }
        let verdict = self.reviewer.writer.verify(self.card, self.sources).await?;
        Ok((verdict, Some(key)))
    }
}

impl Asked {
    /// Add a new verdict.
    pub fn add_verdict(&mut self, key: String, verdict: Verdict) {
        self.verdicts.insert(key, verdict);
        self.changed = true;
    }

    /// The cards that did not pass left the pull request. What a model said
    /// about them can quote their text.
    pub fn forget_failed(&mut self) {
        self.verdicts.retain(|_, v| v.ok);
        self.changed = true;
    }
}
