//! Decision models over real models: [`LlmDecider`] asks a chat model,
//! [`HttpDecider`] asks a dedicated decision model through a small HTTP
//! contract. Both check every answer the same way.

use crate::chat::{
    ChatMessage, ChatModel, ChatRequest, DATA_RULE, Secret, UsageMeter, data_block, head,
    parse_json_answer,
};
use crate::config::{HttpDecideConfig, check_url};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use ygg_core::ports::{Answer, Decider, Question, Usage};
use ygg_core::{Error, Result};

/// One raw answer, before it is checked.
#[derive(Debug, Deserialize)]
struct RawAnswer {
    id: String,
    probs: Vec<f64>,
}

/// Check raw answers against the questions and normalize them.
///
/// Every question must be answered once, no unknown or repeated ids, one
/// number per option, every number finite and in `[0, 1]`, and not all
/// zero. The numbers are scaled to sum to 1. The result is in question order.
pub fn check_answers(
    questions: &[Question],
    answers: &Value,
) -> std::result::Result<Vec<Answer>, String> {
    let list = answers
        .get("answers")
        .ok_or("the field \"answers\" is missing")?;
    let raw: Vec<RawAnswer> = serde_json::from_value(list.clone())
        .map_err(|e| format!("\"answers\" must be a list of {{id, probs}} objects ({e})"))?;
    let mut by_id: BTreeMap<&str, &RawAnswer> = BTreeMap::new();
    for a in &raw {
        if !questions.iter().any(|q| q.id == a.id) {
            return Err(format!(
                "the answer id {:?} is not a question id",
                head(&a.id, 80)
            ));
        }
        if by_id.insert(a.id.as_str(), a).is_some() {
            return Err(format!("the question {:?} is answered twice", a.id));
        }
    }
    let mut out = Vec::with_capacity(questions.len());
    for q in questions {
        let a = by_id
            .get(q.id.as_str())
            .ok_or_else(|| format!("the question {:?} has no answer", q.id))?;
        if a.probs.len() != q.options.len() {
            return Err(format!(
                "the question {:?} has {} options, the answer gives {} numbers",
                q.id,
                q.options.len(),
                a.probs.len()
            ));
        }
        if a.probs
            .iter()
            .any(|p| !p.is_finite() || !(0.0..=1.0).contains(p))
        {
            return Err(format!(
                "the answer to {:?} has a number outside 0 to 1",
                q.id
            ));
        }
        let sum: f64 = a.probs.iter().sum();
        if sum <= 0.0 {
            return Err(format!("the numbers for {:?} are all zero", q.id));
        }
        out.push(Answer {
            id: q.id.clone(),
            probs: a.probs.iter().map(|p| (p / sum) as f32).collect(),
        });
    }
    Ok(out)
}

const DECIDER_SYSTEM: &str = "You are a decision model. You read one state and \
answer typed questions about it. For each question give one probability per \
option, in the order of the options, each between 0 and 1, summing to 1. \
Answer every question exactly once, using its id. Judge by meaning, in any \
language. Give only the JSON answer.";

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
        // The questions come from the policy files: they are trusted. The
        // state comes from events and cards: it is data.
        let qs: Vec<Value> = questions
            .iter()
            .map(|q| json!({ "id": q.id, "question": q.prompt, "options": q.options }))
            .collect();
        let user = format!(
            "Questions (JSON):\n{}\n\nThe state:\n{}",
            serde_json::to_string_pretty(&qs).unwrap_or_default(),
            data_block("state", &json!({ "text": state }))
        );
        let mut request = ChatRequest {
            system: format!("{DECIDER_SYSTEM}\n\n{DATA_RULE}"),
            messages: vec![ChatMessage::user(user)],
            schema_name: "decide".into(),
            schema: decide_schema(),
        };
        let mut problem = String::new();
        for attempt in 0..2 {
            let text = self.chat.chat(&request).await?;
            match parse_json_answer(&text).and_then(|v| check_answers(questions, &v)) {
                Ok(answers) => return Ok(answers),
                Err(why) => {
                    tracing::debug!(model = %self.chat.id(), attempt, why = %why, "invalid decide answer");
                    request.messages.push(ChatMessage::assistant(text));
                    request.messages.push(ChatMessage::user(format!(
                        "Your answer was not valid: {why}. Answer again with only the JSON."
                    )));
                    problem = why;
                }
            }
        }
        Err(Error::external(format!(
            "{}: the model gave an invalid answer twice: {problem}",
            self.chat.id()
        )))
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
/// * The state is untrusted text from events and cards. The server must
///   treat it as data.
/// * Errors: 400 for a bad request, 401 or 403 for a bad key, 429 or 5xx when
///   busy (the client tries again with growing waits).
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
        let http = ygg_http::client(Duration::from_secs(config.timeout_secs.max(1)));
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
        let mut problem = String::new();
        for attempt in 0..2 {
            let answer: Value = ygg_http::send_json(&self.id, || {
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
