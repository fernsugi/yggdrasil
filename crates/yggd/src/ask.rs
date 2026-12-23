//! `yggd ask`: put labelled cases to the configured decision model, through
//! the same call that the engine uses, and write its answers as JSON lines.
//! `python -m eval run --replies` (folder `ml/`) makes the report from them.
//!
//! The cases of a team can hold confidential text. So no error, log line or
//! output line repeats the text of a case: they only give its number.

use crate::config::{Config, Env, in_field};
use clap::ValueEnum;
use futures::StreamExt;
use serde::Serialize;
use serde_json::Value;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use ygg_core::ports::{Answer, Decider, Question};
use ygg_core::{Error, Result};
use ygg_models::config::{build_decider, check_confidential};

/// The model slots that `yggd ask` can measure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Slot {
    /// `models.decider`.
    Decider,
    /// `models.confidential`.
    Confidential,
}

/// One case: what the model gets. The label stays in the file.
pub struct Case {
    /// The text that the questions are about.
    pub state: String,
    /// The questions, asked in one call.
    pub questions: Vec<Question>,
}

/// One output line.
#[derive(Serialize)]
struct Reply {
    /// The number of the case in the file, from 1.
    case: usize,
    #[serde(flatten)]
    result: Outcome,
}

/// What the model gave for a case.
#[derive(Serialize)]
#[serde(untagged)]
enum Outcome {
    Answers {
        answers: Vec<Answer>,
        /// The time of the whole call in milliseconds, with its retries.
        ms: f64,
    },
    Error {
        error: String,
    },
}

/// How many cases were asked, and how many have no answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    /// All cases.
    pub cases: usize,
    /// The cases without an answer.
    pub failed: usize,
}

/// Read a case file (one JSON object in each line, see `ml/README.md`).
/// Empty lines and lines that start with `#` are skipped. An error names the
/// line and never quotes it.
pub fn load_cases(path: &Path) -> Result<Vec<Case>> {
    let shown = path.display();
    let bytes = std::fs::read(path)
        .map_err(|e| Error::invalid(format!("cannot read the cases {shown}: {e}")))?;
    let mut cases = Vec::new();
    for (i, line) in bytes.split(|b| *b == b'\n').enumerate() {
        let case = parse_line(line)
            .map_err(|why| Error::invalid(format!("{shown}: line {}: {why}", i + 1)))?;
        cases.extend(case);
    }
    if cases.is_empty() {
        return Err(Error::invalid(format!("{shown}: no cases")));
    }
    Ok(cases)
}

/// Read one line. The rules are those of `load_cases` in `ml/eval/runner.py`,
/// so that a file that is accepted here can be scored there. The label is
/// checked too: it is better to know before the model runs for an hour.
fn parse_line(line: &[u8]) -> std::result::Result<Option<Case>, String> {
    let line = std::str::from_utf8(line)
        .map_err(|_| "not UTF-8 text")?
        .trim();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }
    let v: Value = serde_json::from_str(line)
        .map_err(|e| format!("not valid JSON (near column {})", e.column()))?;
    if !v["task"].is_string() {
        return Err("\"task\" must be a string".into());
    }
    let state = v["state"].as_str().ok_or("\"state\" must be a string")?;
    let list = v["questions"]
        .as_array()
        .filter(|q| !q.is_empty())
        .ok_or("\"questions\" must be a list with one question or more")?;
    let mut questions: Vec<Question> = Vec::with_capacity(list.len());
    for (i, q) in list.iter().enumerate() {
        let q: Question = serde_json::from_value(q.clone()).map_err(|_| {
            format!("questions[{i}] needs the strings \"id\" and \"prompt\" and the list of strings \"options\"")
        })?;
        if q.options.is_empty() {
            return Err(format!("questions[{i}] has no options"));
        }
        if questions.iter().any(|other| other.id == q.id) {
            return Err(format!("the id of questions[{i}] is used twice"));
        }
        questions.push(q);
    }
    match &v["expected"] {
        Value::Null => {}
        Value::Object(expected) => {
            for (id, label) in expected {
                let Some(i) = questions.iter().position(|q| q.id == *id) else {
                    return Err("\"expected\" names a question that is not there".into());
                };
                if !questions[i].options.iter().any(|o| label == o.as_str()) {
                    return Err(format!(
                        "\"expected\" of questions[{i}] is not one of its options"
                    ));
                }
            }
        }
        _ => return Err("\"expected\" must be an object of question id to option".into()),
    }
    if !(v["lang"].is_null() || v["lang"].is_string()) {
        return Err("\"lang\" must be a string".into());
    }
    Ok(Some(Case {
        state: state.to_string(),
        questions,
    }))
}

/// Build the model of a slot from the config, with the rules of the slot.
/// The other parts of the config are not needed and not checked.
pub fn model(cfg: &Config, slot: Slot, env: Env<'_>) -> Result<Arc<dyn Decider>> {
    let (field, config) = match slot {
        Slot::Decider => ("models.decider", &cfg.models.decider),
        Slot::Confidential => ("models.confidential", &cfg.models.confidential),
    };
    if slot == Slot::Confidential {
        check_confidential(config).map_err(|e| in_field(field, e))?;
    }
    build_decider(config, env).map_err(|e| in_field(field, e))
}

/// Ask the model all cases, at most `parallel` at a time, and write one line
/// for each case in the order of the cases. Each line is written as soon as
/// it is known, so a run that is cut off leaves what it has.
pub async fn ask(
    model: &dyn Decider,
    cases: &[Case],
    parallel: usize,
    out: &mut dyn Write,
) -> Result<Tally> {
    let mut replies = futures::stream::iter(cases.iter().enumerate())
        .map(|(i, case)| async move {
            let start = Instant::now();
            let result = model.decide(&case.state, &case.questions).await;
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let result = match result {
                Ok(answers) => Outcome::Answers {
                    answers,
                    ms: (ms * 1000.0).round() / 1000.0,
                },
                Err(e) => Outcome::Error {
                    error: e.to_string(),
                },
            };
            Reply {
                case: i + 1,
                result,
            }
        })
        .buffered(parallel.max(1));
    let mut tally = Tally::default();
    while let Some(reply) = replies.next().await {
        tally.cases += 1;
        if matches!(reply.result, Outcome::Error { .. }) {
            tally.failed += 1;
        }
        let mut line = serde_json::to_string(&reply)?;
        line.push('\n');
        out.write_all(line.as_bytes())
            .and_then(|()| out.flush())
            .map_err(|e| Error::external(format!("cannot write the answers: {e}")))?;
    }
    Ok(tally)
}

/// Open the output: a file, or standard output. The file must not be the
/// case file: labelled cases are work that nobody wants to lose.
pub fn open_out(out: Option<&Path>, cases: &Path) -> Result<Box<dyn Write>> {
    let Some(path) = out else {
        return Ok(Box::new(std::io::stdout()));
    };
    let real = |p: &Path| std::fs::canonicalize(p).ok();
    if real(path).is_some_and(|p| Some(p) == real(cases)) {
        return Err(Error::invalid(
            "--out is the case file; give another file for the answers",
        ));
    }
    let file = std::fs::File::create(path)
        .map_err(|e| Error::invalid(format!("cannot write {}: {e}", path.display())))?;
    Ok(Box::new(file))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn why(line: &str) -> String {
        match parse_line(line.as_bytes()) {
            Ok(_) => "accepted".into(),
            Err(e) => e,
        }
    }

    #[test]
    fn bad_cases_are_refused_without_their_text() {
        let q = r#"{"id":"q","prompt":"Is it?","options":["yes","no"]}"#;
        for good in [
            "",
            "   \r",
            "# a comment",
            &format!(r#"{{"task":"t","state":"","questions":[{q}]}}"#),
            &format!(r#"{{"task":"t","state":"s","questions":[{q}],"expected":null,"lang":null}}"#),
            &format!(
                r#"{{"task":"t","state":"状態","questions":[{q}],"expected":{{"q":"no"}},"lang":"ja","note":1}}"#
            ),
        ] {
            assert_eq!(why(good), "accepted", "{good}");
        }
        for (bad, part) in [
            ("{\"task\":\"t\",\"state\":\"payroll".to_string(), "not valid JSON"),
            ("[\"payroll\"]".into(), "\"task\""),
            (r#"{"task":"payroll"}"#.into(), "\"state\""),
            (r#"{"task":"t","state":"payroll"}"#.into(), "\"questions\""),
            (r#"{"task":"t","state":"payroll","questions":[]}"#.into(), "\"questions\""),
            (
                format!(r#"{{"task":"t","state":"payroll","questions":[{q},{{"id":"payroll"}}]}}"#),
                "questions[1] needs",
            ),
            (
                r#"{"task":"t","state":"payroll","questions":[{"id":"q","prompt":"p","options":[]}]}"#.into(),
                "questions[0] has no options",
            ),
            (
                format!(r#"{{"task":"t","state":"payroll","questions":[{q},{q}]}}"#),
                "used twice",
            ),
            (
                format!(r#"{{"task":"t","state":"s","questions":[{q}],"expected":{{"payroll":"yes"}}}}"#),
                "not there",
            ),
            (
                format!(r#"{{"task":"t","state":"s","questions":[{q}],"expected":{{"q":"payroll"}}}}"#),
                "not one of its options",
            ),
            (
                format!(r#"{{"task":"t","state":"s","questions":[{q}],"expected":["payroll"]}}"#),
                "\"expected\" must be",
            ),
            (
                format!(r#"{{"task":"t","state":"payroll","questions":[{q}],"lang":3}}"#),
                "\"lang\"",
            ),
        ] {
            let e = why(&bad);
            assert!(e.contains(part), "{bad}: {e}");
            assert!(!e.contains("payroll"), "{e}");
        }
        assert!(parse_line(b"{\"task\": \"\xff\"}").is_err());
    }

    #[test]
    fn the_confidential_slot_keeps_its_rule() {
        let slot = "{ kind: http-decide, url: 'http://decider.internal/decide' }";
        let text = format!("models: {{ decider: {slot}, confidential: {slot} }}");
        let cfg = Config::parse(&text, Path::new("/srv")).unwrap();
        let env = |_: &str| None;
        assert!(model(&cfg, Slot::Decider, &env).is_ok());
        let e = model(&cfg, Slot::Confidential, &env).err().unwrap();
        let e = e.to_string();
        assert!(
            e.contains("models.confidential") && e.contains("self_hosted"),
            "{e}"
        );
    }
}
