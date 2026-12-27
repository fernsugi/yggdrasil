//! Decision models over real models: [`LlmDecider`] asks a chat model,
//! [`HttpDecider`] asks a dedicated decision model through a small HTTP
//! contract. Both check every answer the same way.

use crate::chat::{
    ChatMessage, ChatModel, ChatRequest, DATA_RULE, Secret, UsageMeter, ask_json, data_block,
    http_client, post_json,
};
use crate::config::{HttpDecideConfig, check_url};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use ygg_core::ports::{Answer, Decider, Question, Usage};
use ygg_core::{Error, Result};

/// Check raw answers against the questions and normalize them.
///
/// Every question must be answered once, no unknown or repeated ids, one
/// number per option, every number finite and in `[0, 1]`, and not all
/// zero. The numbers are scaled to sum to 1. The result is in question order.
///
/// The error says where the problem is. It never quotes the answer, because
/// the error text goes back to a model and into logs.
pub fn check_answers(
    questions: &[Question],
    answers: &Value,
) -> std::result::Result<Vec<Answer>, String> {
    let list = answers
        .get("answers")
        .and_then(Value::as_array)
        .ok_or("the field \"answers\" must be a list")?;
    let mut by_id: BTreeMap<&str, &Value> = BTreeMap::new();
    for (i, a) in list.iter().enumerate() {
        let id = a
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("answers[{i}] must be an object with a string \"id\""))?;
        if !questions.iter().any(|q| q.id == id) {
            return Err(format!("the id of answers[{i}] is not a question id"));
        }
        if by_id.insert(id, a).is_some() {
            return Err(format!("the question {id:?} is answered twice"));
        }
    }
    let mut out = Vec::with_capacity(questions.len());
    for q in questions {
        let a = by_id
            .get(q.id.as_str())
            .ok_or_else(|| format!("the question {:?} has no answer", q.id))?;
        let probs: Vec<f64> = a
            .get("probs")
            .and_then(Value::as_array)
            .and_then(|p| p.iter().map(Value::as_f64).collect())
            .ok_or_else(|| {
                format!(
                    "\"probs\" of the answer to {:?} must be a list of numbers",
                    q.id
                )
            })?;
        if probs.len() != q.options.len() {
            return Err(format!(
                "the question {:?} has {} options, the answer gives {} numbers",
                q.id,
                q.options.len(),
                probs.len()
            ));
        }
        // NaN and infinity are outside too.
        if probs.iter().any(|p| !(0.0..=1.0).contains(p)) {
            return Err(format!(
                "the answer to {:?} has a number outside 0 to 1",
                q.id
            ));
        }
        let sum: f64 = probs.iter().sum();
        if sum <= 0.0 {
            return Err(format!("the numbers for {:?} are all zero", q.id));
        }
        out.push(Answer {
            id: q.id.clone(),
            probs: probs.iter().map(|p| (p / sum) as f32).collect(),
        });
    }
    Ok(out)
}

const DECIDER_SYSTEM: &str = "You are a decision model. You read one state and \
answer typed questions about it. The options of each question are in the data \
block \"options\", under the id of the question. For each question give one \
probability per option, in the order of the options, each between 0 and 1, \
summing to 1. So for the options \"yes\" and \"no\" the first number is the \
probability of yes. Answer every question exactly once, using its id. Judge by \
meaning, in any language. Give only the JSON answer.";

pub(crate) fn decide_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "answers": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "probs": { "type": "array", "items": { "type": "number" } }
                    },
                    "required": ["id", "probs"],
                    "additionalProperties": false
                }
            }
        },
        "required": ["answers"],
        "additionalProperties": false
    })
}

/// A decision model over a chat model. One call answers all questions about
/// one state. An invalid answer gets one retry that says what was wrong.
pub struct LlmDecider {
    chat: Arc<dyn ChatModel>,
}

impl std::fmt::Debug for LlmDecider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmDecider")
            .field("chat", &self.chat.id())
            .finish()
    }
}

impl LlmDecider {
    /// Use this chat model.
    pub fn new(chat: Arc<dyn ChatModel>) -> Self {
        Self { chat }
    }
}

#[async_trait]
impl Decider for LlmDecider {
    fn id(&self) -> String {
        self.chat.id()
    }

    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        if questions.is_empty() {
            return Ok(vec![]);
        }
        // The question texts come from the policy files and the engine: they
        // are trusted. The state and the options are data: the options of
        // the tree walk are node titles, which a model wrote from sources.
        let qs: Vec<Value> = questions
            .iter()
            .map(
                |q| json!({ "id": q.id, "question": q.prompt, "number_of_options": q.options.len() }),
            )
            .collect();
        let options: Vec<Value> = questions
            .iter()
            .map(|q| json!({ "id": q.id, "options": q.options }))
            .collect();
        // The same questions come with many states: the filters for every
        // event, and the top of the tree for every event and every search.
        let shared = format!(
            "Questions (JSON):\n{}\n\nThe options:\n{}\n\n",
            serde_json::to_string_pretty(&qs).unwrap_or_default(),
            data_block("options", &json!(options)),
        );
        let state = format!(
            "The state:\n{}",
            data_block("state", &json!({ "text": state }))
        );
        let request = ChatRequest {
            system: format!("{DECIDER_SYSTEM}\n\n{DATA_RULE}"),
            shared,
            messages: vec![ChatMessage::user(state)],
            schema_name: "decide".into(),
            schema: decide_schema(),
        };
        ask_json(self.chat.as_ref(), request, |v, _| {
            check_answers(questions, &v)
        })
        .await
    }

    fn usage(&self) -> Usage {
        self.chat.usage()
    }
}

/// A dedicated decision model behind a small HTTP contract. Any server that
/// keeps this contract can be the decision model (a fine-tuned classifier,
/// a reference server in Python, ...).
///
/// The contract:
///
/// ```text
/// POST {url}
/// Content-Type: application/json
/// Authorization: Bearer <key>          (only when a key is configured)
///
/// {"state": "<text>",
///  "questions": [{"id": "<id>", "prompt": "<question>", "options": ["<option>", ...]}, ...]}
///
/// 200 OK
/// {"answers": [{"id": "<id>", "probs": [0.9, 0.1]}, ...],
///  "usage": {"input_tokens": 1, "output_tokens": 1}}
/// ```
///
/// * `answers` holds one entry per question, with the question's `id`.
/// * `probs` holds one number per option, in option order, each in `[0, 1]`.
///   The client scales them to sum to 1, so the server may send scores that
///   do not sum to exactly 1 (but not all zero).
/// * `usage` is optional. Both counts default to 0.
/// * Unknown fields are ignored.
/// * Question ids are unique in one request.
/// * The state and the options are untrusted text from events and cards. The
///   server must treat them as data.
/// * Errors: 400 for a bad request, 401 or 403 for a bad key, 413 for a body
///   that is too large, 429 or 5xx when busy (the client tries again with
///   growing waits). A redirect is an error: the client does not follow it.
///
/// An answer that breaks the contract gets one retry, then an error.
#[derive(Debug)]
pub struct HttpDecider {
    config: HttpDecideConfig,
    key: Option<Secret>,
    http: reqwest::Client,
    meter: UsageMeter,
    id: String,
}

impl HttpDecider {
    /// Make a client. `key` is sent as a bearer token when set.
    pub fn new(config: HttpDecideConfig, key: Option<Secret>) -> Result<Self> {
        let url = check_url("url", &config.url)?;
        let id = format!(
            "http-decide/{}",
            config
                .model
                .clone()
                .unwrap_or_else(|| url.host_str().unwrap_or_default().to_string())
        );
        let http = http_client(config.timeout_secs, config.self_hosted)?;
        Ok(Self {
            config,
            key,
            http,
            meter: UsageMeter::default(),
            id,
        })
    }
}

#[async_trait]
impl Decider for HttpDecider {
    fn id(&self) -> String {
        self.id.clone()
    }

    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        if questions.is_empty() {
            return Ok(vec![]);
        }
        let body = json!({ "state": state, "questions": questions });
        // One text, because a short option such as "no" alone is in every error.
        let asked: Vec<&str> = questions
            .iter()
            .flat_map(|q| std::iter::once(&q.prompt).chain(&q.options))
            .map(String::as_str)
            .collect();
        let asked = asked.join("\n");
        let mut problem = String::new();
        for attempt in 0..2 {
            let answer = post_json(&self.id, &[state, &asked], || {
                let b = self.http.post(&self.config.url).json(&body);
                match &self.key {
                    Some(k) => b.bearer_auth(k.expose()),
                    None => b,
                }
            })
            .await?;
            let usage = &answer["usage"];
            self.meter.record(
                usage["input_tokens"].as_u64().unwrap_or(0),
                usage["output_tokens"].as_u64().unwrap_or(0),
            );
            match check_answers(questions, &answer) {
                Ok(answers) => return Ok(answers),
                Err(why) => {
                    tracing::debug!(model = %self.id, attempt, why = %why, "invalid decide answer");
                    problem = why;
                }
            }
        }
        Err(Error::external(format!(
            "{}: the server broke the decide contract twice: {problem}",
            self.id
        )))
    }

    fn usage(&self) -> Usage {
        self.meter.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qs() -> Vec<Question> {
        vec![
            Question::yes_no("a", "Is it about pay?"),
            Question::choice("b", "Which team?", vec!["x".into(), "y".into(), "z".into()]),
        ]
    }

    #[test]
    fn checks_and_normalizes() {
        let v = json!({"answers": [
            {"id": "b", "probs": [0.2, 0.2, 0.4]},
            {"id": "a", "probs": [0.9, 0.1]}
        ]});
        let a = check_answers(&qs(), &v).unwrap();
        assert_eq!(a[0].id, "a");
        assert_eq!(a[1].id, "b");
        assert!((a[1].probs.iter().sum::<f32>() - 1.0).abs() < 1e-6);
        assert!((a[1].probs[2] - 0.5).abs() < 1e-6);
    }

    #[test]
    fn refuses_broken_answers() {
        let bad = [
            json!({}),
            json!({"answers": [{"id": "a", "probs": [0.9, 0.1]}]}),
            json!({"answers": [{"id": "a", "probs": [0.9]}, {"id": "b", "probs": [1, 0, 0]}]}),
            json!({"answers": [{"id": "a", "probs": [1.5, 0]}, {"id": "b", "probs": [1, 0, 0]}]}),
            json!({"answers": [{"id": "a", "probs": [-0.1, 0]}, {"id": "b", "probs": [1, 0, 0]}]}),
            json!({"answers": [{"id": "a", "probs": [0, 0]}, {"id": "b", "probs": [1, 0, 0]}]}),
            json!({"answers": [{"id": "a", "probs": [1, 0]}, {"id": "a", "probs": [1, 0]}, {"id": "b", "probs": [1, 0, 0]}]}),
            json!({"answers": [{"id": "a", "probs": [1, 0]}, {"id": "b", "probs": [1, 0, 0]}, {"id": "c", "probs": [1]}]}),
            json!({"answers": [{"id": "a", "probs": ["1", 0]}, {"id": "b", "probs": [1, 0, 0]}]}),
        ];
        for b in bad {
            assert!(check_answers(&qs(), &b).is_err(), "{b}");
        }
    }
}
