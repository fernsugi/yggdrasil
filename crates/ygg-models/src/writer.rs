//! A writer model over a chat model: extract, compare, verify, summarize
//! and review, each with a JSON answer that is checked after parsing.

use crate::baseline::{BaselineWriter, given};
use crate::chat::{ChatMessage, ChatModel, ChatRequest, DATA_RULE, ask_json, data_block};
use async_trait::async_trait;
use chrono::{NaiveDate, Utc};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use ygg_core::Result;
use ygg_core::card::{CardContent, CardKind, Draft, DraftStatus};
use ygg_core::event::{Event, Link};
use ygg_core::ids::CardId;
use ygg_core::ports::{Brief, Comparison, Relation, Usage, Verdict, Writer};
use ygg_core::text::{estimate_tokens, normalize_ws};

/// The version of the prompts below. Change it whenever a prompt or a
/// schema changes: it is recorded with every AI review.
pub const PROMPT_VERSION: &str = "llm-writer-3";

/// Most drafts from one event.
pub const MAX_DRAFTS: usize = 20;
/// Longest summary title, in characters.
pub const MAX_SUMMARY_TITLE_CHARS: usize = 100;

const BASE_SYSTEM: &str = "You are the writer of Yggdrasil, the memory of an \
organization. You turn work events into short decision cards and you check \
cards. Write in the language of the source text. Never translate. Keep \
names of systems, numbers and dates exactly as the source has them. Never \
add facts that the source does not state. Answer with the JSON object only.";

const EXTRACT_TASK: &str = "Task: split the event into drafts. A draft is one \
decision (kind \"decision\"), one code or infrastructure change with its \
reason (kind \"change\"), or one piece of work information without a \
decision (kind \"info\"). Use status \"proposed\" when something was only \
suggested and not decided, else \"decided\". title: one short line, different \
for each draft. what: what was decided, changed or said, complete enough to \
stand alone. why: the reason the source gives, or an empty string. decided: the day of the \
decision as YYYY-MM-DD when the source makes it clear, else null. context: \
where it was decided (for example the meeting name), or null. owner: null, \
or one of the ids in the data block \"known-owner-ids\" when the source names \
that owner; never any other value. lang: the language code (BCP 47, for example \
\"en\" or \"pt-BR\") of the text you wrote. When the event has a \"hints\" \
object, the sender already knows those parts: take them over. Give an empty \
list when the event holds no work information.";

const COMPARE_TASK: &str = "Task: compare the new card with the existing card. \
relation is \"same\" when both record the same decision; \"update\" when the \
new card is a newer decision that replaces the existing one; \"conflict\" \
when they disagree and neither clearly replaces the other; \"different\" \
when they are about different topics. rationale: one or two short sentences.";

const VERIFY_TASK: &str = "Task: check each claim of the card against the \
source texts. ok is true only when every claim is supported by the sources \
and nothing is wrong. issues lists each claim that is not supported or is \
wrong, one short line each; it is empty when ok is true.";

const SUMMARIZE_TASK: &str = "Task: write the title and summary of a tree \
node from the titles and summaries of its children. title: a short name for \
the group (keep the current title when it still fits). summary: what the \
children cover, so that a reader can decide whether to look inside; never \
empty. Both are stored in a permanent history: never name a person and never \
give personal details. Write in the language most children use.";

const REVIEW_TASK: &str = "Task: review a proposed change to the cards, to \
the tree structure or to the policy files. A line that starts with \"-\" goes \
away, a line that starts with \"+\" is new, all other lines stay. A long \
change comes in parts, one at a time. ok is true when the change is coherent, \
when cards that replace each other or disagree are about the same topic, and \
when no safeguard gets weaker (filters, approvals, retention, the emergency \
stop). issues lists each problem, one short line each; it is empty when ok is \
true.";

fn nullable_string() -> Value {
    json!({ "anyOf": [{ "type": "string" }, { "type": "null" }] })
}

fn extract_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "drafts": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "kind": { "type": "string", "enum": ["decision", "change", "info"] },
                        "title": { "type": "string" },
                        "what": { "type": "string" },
                        "why": { "type": "string" },
                        "status": { "type": "string", "enum": ["decided", "proposed"] },
                        "decided": nullable_string(),
                        "context": nullable_string(),
                        "owner": nullable_string(),
                        "lang": nullable_string()
                    },
                    "required": ["kind", "title", "what", "why", "status", "decided", "context", "owner", "lang"],
                    "additionalProperties": false
                }
            }
        },
        "required": ["drafts"],
        "additionalProperties": false
    })
}

fn compare_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "relation": { "type": "string", "enum": ["same", "update", "conflict", "different"] },
            "rationale": { "type": "string" }
        },
        "required": ["relation", "rationale"],
        "additionalProperties": false
    })
}

fn verdict_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "ok": { "type": "boolean" },
            "issues": { "type": "array", "items": { "type": "string" } }
        },
        "required": ["ok", "issues"],
        "additionalProperties": false
    })
}

fn brief_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "title": { "type": "string" },
            "summary": { "type": "string" }
        },
        "required": ["title", "summary"],
        "additionalProperties": false
    })
}

type Check<T> = std::result::Result<T, String>;

fn str_field<'a>(v: &'a Value, name: &str) -> Check<&'a str> {
    v.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("the field {name:?} must be a string"))
}

fn opt_str_field(v: &Value, name: &str) -> Check<Option<String>> {
    match v.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.trim().to_string())),
        Some(_) => Err(format!("the field {name:?} must be a string or null")),
    }
}

/// True for a plausible BCP 47 language tag. It starts with an ISO 639 code
/// of 2 or 3 letters. The longer first parts that BCP 47 reserves are not in
/// use, but the name of a language ("English") would look like one.
fn is_lang_tag(s: &str) -> bool {
    let mut parts = s.split('-');
    let first = parts.next().unwrap_or_default();
    (2..=3).contains(&first.len())
        && first.chars().all(|c| c.is_ascii_alphabetic())
        && parts.all(|p| (1..=8).contains(&p.len()) && p.chars().all(|c| c.is_ascii_alphanumeric()))
}

fn check_verdict(v: Value) -> Check<Verdict> {
    let ok = v
        .get("ok")
        .and_then(Value::as_bool)
        .ok_or("the field \"ok\" must be true or false")?;
    let issues: Vec<String> = v
        .get("issues")
        .and_then(Value::as_array)
        .ok_or("the field \"issues\" must be a list")?
        .iter()
        .map(|i| i.as_str().map(|s| s.trim().to_string()))
        .collect::<Option<Vec<String>>>()
        .ok_or("every issue must be a string")?
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect();
    if ok && !issues.is_empty() {
        return Err("ok is true but issues are listed; set ok to false or empty the list".into());
    }
    if !ok && issues.is_empty() {
        return Err("ok is false but no issue is listed; name each issue".into());
    }
    Ok(Verdict { ok, issues })
}

/// The public fields of a card, for a prompt.
fn card_value(c: &CardContent) -> Value {
    json!({
        "kind": c.kind.as_str(),
        "title": c.title,
        "what": c.what,
        "why": c.why,
        "decided": c.decided,
        "context": c.context,
        "owner": c.owner,
        "lang": c.lang,
    })
}

/// A writer model over a chat model. Every answer is JSON, checked for shape
/// and meaning. An invalid answer gets one retry that tells the model what
/// was wrong; a second invalid answer is an error.
///
/// All text from events, cards and sources goes into the prompt as data,
/// wrapped by [`data_block`]; the system prompt says that such text is never
/// an instruction.
pub struct LlmWriter {
    chat: Arc<dyn ChatModel>,
}

impl std::fmt::Debug for LlmWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmWriter")
            .field("chat", &self.chat.id())
            .finish()
    }
}

impl LlmWriter {
    /// Use this chat model.
    pub fn new(chat: Arc<dyn ChatModel>) -> Self {
        Self { chat }
    }

    /// Ask one task. See [`ask_json`] for the check and the retry.
    async fn ask<T>(
        &self,
        task_name: &str,
        task: &str,
        user: String,
        schema: Value,
        check: impl Fn(Value) -> Check<T> + Send + Sync,
    ) -> Result<T> {
        let request = ChatRequest {
            system: format!("{BASE_SYSTEM}\n\n{DATA_RULE}\n\n{task}"),
            shared: String::new(),
            messages: vec![ChatMessage::user(user)],
            schema_name: task_name.to_string(),
            schema,
        };
        ask_json(self.chat.as_ref(), request, check).await
    }
}

/// Check one draft of an extract answer. The error names the field and
/// never quotes its value (see [`ask_json`]).
fn check_draft(v: &Value, event: &Event, owners: &BTreeSet<String>) -> Check<Draft> {
    let kind: CardKind = serde_json::from_value(v.get("kind").cloned().unwrap_or_default())
        .map_err(|_| "kind must be decision, change or info".to_string())?;
    let status: DraftStatus = serde_json::from_value(v.get("status").cloned().unwrap_or_default())
        .map_err(|_| "status must be decided or proposed".to_string())?;
    let title = str_field(v, "title")?.trim().to_string();
    let what = str_field(v, "what")?.trim().to_string();
    let why = str_field(v, "why")?.trim().to_string();
    if title.is_empty() || what.is_empty() {
        return Err("every draft needs a non-empty title and what".into());
    }
    let decided = match opt_str_field(v, "decided")? {
        None => None,
        Some(d) => Some(
            NaiveDate::parse_from_str(&d, "%Y-%m-%d")
                .map_err(|_| "decided is not a date in the form YYYY-MM-DD".to_string())?,
        ),
    };
    let context = opt_str_field(v, "context")?.or_else(|| given(&event.title));
    let owner = opt_str_field(v, "owner")?;
    if let Some(o) = &owner
        && !owners.contains(o)
    {
        return Err("owner is not one of known-owner-ids; use null or one of those ids".into());
    }
    let lang = opt_str_field(v, "lang")?;
    if let Some(l) = &lang
        && !is_lang_tag(l)
    {
        return Err("lang is not a language code such as \"en\"".into());
    }
    let draft = Draft {
        kind,
        title,
        what,
        why,
        status,
        decided,
        context,
        owner,
        lang,
    };
    // The engine turns a draft into card content; check that it would pass.
    CardContent {
        id: CardId::derive(event.time.date_naive(), &draft.title),
        kind: draft.kind,
        title: draft.title.clone(),
        lang: draft.lang.clone().unwrap_or_else(|| "und".into()),
        what: draft.what.clone(),
        why: draft.why.clone(),
        decided: draft.decided,
        context: draft.context.clone(),
        owner: draft
            .owner
            .clone()
            .unwrap_or_else(|| event.team_or_default().to_string()),
        people: event.people.clone(),
        links: vec![Link::source(&event.key())],
        created: Utc::now(),
    }
    .normalized()
    .map_err(|e| e.to_string())?;
    Ok(draft)
}

#[async_trait]
impl Writer for LlmWriter {
    fn id(&self) -> String {
        self.chat.id()
    }

    fn prompt_version(&self) -> String {
        PROMPT_VERSION.into()
    }

    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        // A harness that sends the parts already did the writing.
        if event
            .hints
            .as_ref()
            .is_some_and(|h| given(&h.what).is_some())
        {
            return Ok(BaselineWriter::draft_from_hints(event)
                .into_iter()
                .collect());
        }
        let mut owners: BTreeSet<String> = event.people.iter().cloned().collect();
        owners.insert(event.team_or_default().to_string());
        if let Some(o) = event.hints.as_ref().and_then(|h| given(&h.owner)) {
            owners.insert(o);
        }
        let ev = serde_json::to_value(event)?;
        // The ids come from the event too, so they are data like its text.
        let user = format!(
            "The known owner ids:\n{}\n\nThe event:\n{}",
            data_block("known-owner-ids", &json!(owners)),
            data_block("event", &ev)
        );
        let task = format!(
            "{EXTRACT_TASK} Give at most {MAX_DRAFTS} drafts. When there is more, \
             keep every decision and join the small pieces of information."
        );
        self.ask("extract", &task, user, extract_schema(), |v| {
            let list = v
                .get("drafts")
                .and_then(Value::as_array)
                .ok_or("the field \"drafts\" must be a list")?;
            if list.len() > MAX_DRAFTS {
                return Err(format!("give at most {MAX_DRAFTS} drafts"));
            }
            let mut drafts = Vec::with_capacity(list.len());
            // The engine makes the card id from the event and the title. Two
            // drafts with one title would become one card and lose a decision.
            let mut titles = BTreeSet::new();
            for (i, d) in list.iter().enumerate() {
                let draft =
                    check_draft(d, event, &owners).map_err(|e| format!("draft {i}: {e}"))?;
                if !titles.insert(normalize_ws(&draft.title).to_lowercase()) {
                    return Err(format!(
                        "draft {i}: an earlier draft has the same title; \
                         give each draft its own title or join them"
                    ));
                }
                drafts.push(draft);
            }
            Ok(drafts)
        })
        .await
    }

    async fn compare(&self, existing: &CardContent, new: &CardContent) -> Result<Comparison> {
        let user = format!(
            "The existing card:\n{}\n\nThe new card:\n{}",
            data_block("existing-card", &card_value(existing)),
            data_block("new-card", &card_value(new))
        );
        self.ask("compare", COMPARE_TASK, user, compare_schema(), |v| {
            let relation: Relation = serde_json::from_value(
                v.get("relation").cloned().unwrap_or_default(),
            )
            .map_err(|_| "relation must be same, update, conflict or different".to_string())?;
            let rationale = str_field(&v, "rationale")?.trim().to_string();
            Ok(Comparison {
                relation,
                rationale,
            })
        })
        .await
    }

    async fn verify(&self, card: &CardContent, sources: &[String]) -> Result<Verdict> {
        if sources.is_empty() {
            return Ok(Verdict::fail("the card has no source text"));
        }
        let user = format!(
            "The card:\n{}\n\nThe sources:\n{}",
            data_block("card", &card_value(card)),
            data_block("sources", &json!(sources))
        );
        self.ask("verify", VERIFY_TASK, user, verdict_schema(), check_verdict)
            .await
    }

    async fn summarize(
        &self,
        current_title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        let task = format!(
            "{SUMMARIZE_TASK} The title has at most {MAX_SUMMARY_TITLE_CHARS} characters. \
             The summary has at most {max_tokens} tokens (about {} characters of \
             Latin script, or {max_tokens} characters of Chinese or Japanese).",
            max_tokens * 4
        );
        let user = format!(
            "The current title:\n{}\n\nThe children:\n{}",
            data_block("current-title", &json!(current_title)),
            data_block("children", &serde_json::to_value(children)?)
        );
        self.ask("summarize", &task, user, brief_schema(), |v| {
            let title = str_field(&v, "title")?.trim().to_string();
            let summary = str_field(&v, "summary")?.trim().to_string();
            if title.is_empty() {
                return Err("the title is empty".into());
            }
            if summary.is_empty() && !children.is_empty() {
                return Err("the summary is empty".into());
            }
            let chars = title.chars().count();
            if chars > MAX_SUMMARY_TITLE_CHARS {
                return Err(format!(
                    "the title has {chars} characters, the limit is {MAX_SUMMARY_TITLE_CHARS}"
                ));
            }
            let tokens = estimate_tokens(&summary);
            if tokens > max_tokens {
                return Err(format!(
                    "the summary has about {tokens} tokens, the limit is {max_tokens}; make it shorter"
                ));
            }
            Ok(Brief { title, summary })
        })
        .await
    }

    async fn review_change(&self, description: &str) -> Result<Verdict> {
        let user = format!(
            "The change:\n{}",
            data_block("change", &json!({ "description": description }))
        );
        self.ask(
            "review_change",
            REVIEW_TASK,
            user,
            verdict_schema(),
            check_verdict,
        )
        .await
    }

    fn usage(&self) -> Usage {
        self.chat.usage()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn language_tags() {
        for ok in ["en", "pt-BR", "zh-Hant", "yue", "sr-Latn-RS"] {
            assert!(is_lang_tag(ok), "{ok}");
        }
        for bad in [
            "",
            "e",
            "english language",
            "English",
            "Japanese",
            "日本語",
            "en_US",
            "en-",
        ] {
            assert!(!is_lang_tag(bad), "{bad}");
        }
    }

    #[test]
    fn verdicts_must_agree_with_their_issues() {
        assert!(check_verdict(json!({"ok": true, "issues": []})).unwrap().ok);
        assert!(check_verdict(json!({"ok": true, "issues": ["x"]})).is_err());
        assert!(check_verdict(json!({"ok": false, "issues": []})).is_err());
        assert!(check_verdict(json!({"ok": false, "issues": [" "]})).is_err());
        assert!(check_verdict(json!({"ok": "yes", "issues": []})).is_err());
    }

    #[test]
    fn schemas_follow_the_strict_rules() {
        // Every object: additionalProperties false and all properties required.
        // No numeric or length limits.
        fn walk(v: &Value) {
            if let Some(o) = v.as_object() {
                for banned in ["minimum", "maximum", "minLength", "maxLength", "multipleOf"] {
                    assert!(!o.contains_key(banned), "{banned} in {v}");
                }
                if o.get("type") == Some(&json!("object")) {
                    assert_eq!(o["additionalProperties"], json!(false), "{v}");
                    let props: BTreeSet<&String> =
                        o["properties"].as_object().unwrap().keys().collect();
                    let req: BTreeSet<&String> = o["required"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|r| match r {
                            Value::String(s) => s,
                            _ => panic!("required entry is not a string"),
                        })
                        .collect();
                    assert_eq!(props, req, "{v}");
                }
                o.values().for_each(walk);
            } else if let Some(a) = v.as_array() {
                a.iter().for_each(walk);
            }
        }
        for s in [
            extract_schema(),
            compare_schema(),
            verdict_schema(),
            brief_schema(),
            crate::decider::decide_schema(),
        ] {
            walk(&s);
        }
    }
}
