//! Tells the admins when a source does not work, and when it works again. A
//! source whose token ended brings no events and makes no noise, and nobody
//! looks at `health` all day.

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use ygg_core::ports::Notice;
use ygg_engine::Engine;

/// A service that is away for some minutes is no news.
const TELL_AFTER: TimeDelta = TimeDelta::hours(1);

/// A source that does not work now. It is a part of the state in the store, so
/// each process and the next start know it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failing {
    /// The first failure after it worked.
    pub since: DateTime<Utc>,
    /// The admins heard of it.
    pub told: bool,
}

/// What the admins should hear after a change of the state.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) enum News {
    #[default]
    Nothing,
    /// It has not worked since then.
    Fails(DateTime<Utc>, String),
    /// The admins heard that it did not work since then.
    Works(DateTime<Utc>),
}

impl News {
    /// It failed once more.
    pub(crate) fn failed(failing: &mut Option<Failing>, now: DateTime<Utc>, error: &str) -> Self {
        let first = Failing {
            since: now,
            told: false,
        };
        let it = failing.get_or_insert(first);
        if it.told || now - it.since < TELL_AFTER {
            return Self::Nothing;
        }
        it.told = true;
        Self::Fails(it.since, error.to_string())
    }

    /// It does not run, and only a person can change that.
    pub(crate) fn refused(failing: &mut Option<Failing>, now: DateTime<Utc>, why: &str) -> Self {
        let since = failing.as_ref().map_or(now, |f| f.since);
        *failing = Some(Failing { since, told: true });
        Self::Fails(since, why.to_string())
    }

    /// It works.
    pub(crate) fn works(failing: &mut Option<Failing>) -> Self {
        match failing.take() {
            Some(Failing { since, told: true }) => Self::Works(since),
            _ => Self::Nothing,
        }
    }

    /// `what` says what the source is, for example `The drop folder`.
    pub(crate) async fn tell(self, engine: &Engine, what: &str, source: &str, kind: &str) {
        let mut detail = json!({ "source": source, "type": kind });
        let (notice, title) = match self {
            Self::Nothing => return,
            Self::Fails(since, error) => {
                detail["since"] = json!(since);
                detail["error"] = json!(error);
                let title = match (engine.now() - since).num_minutes() {
                    ..1 => format!("{what} {source} does not run: {error}"),
                    minutes => format!("{what} {source} has failed for {minutes} minutes: {error}"),
                };
                ("source_failing", title)
            }
            Self::Works(since) => {
                detail["since"] = json!(since);
                ("source_works_again", format!("{what} {source} works again"))
            }
        };
        tell_admins(engine, notice, title, detail).await;
    }
}

pub(crate) async fn tell_admins(
    engine: &Engine,
    kind: &str,
    title: String,
    detail: serde_json::Value,
) {
    let notice = Notice {
        kind: kind.into(),
        to: "admin".into(),
        title,
        detail,
    };
    engine.notifier.notify(notice).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_is_told_once_after_an_hour_and_once_when_it_works() {
        let start = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let at = |minutes| start + TimeDelta::minutes(minutes);
        let mut failing = None;
        let fail = |f: &mut _, minutes| News::failed(f, at(minutes), "away");
        // A short outage is no news.
        assert_eq!(fail(&mut failing, 0), News::Nothing);
        assert_eq!(fail(&mut failing, 59), News::Nothing);
        assert_eq!(News::works(&mut failing), News::Nothing);
        assert_eq!(failing, None);
        // A long one is told once.
        assert_eq!(fail(&mut failing, 60), News::Nothing);
        let told = News::Fails(at(60), "away".into());
        assert_eq!(fail(&mut failing, 120), told);
        assert_eq!(fail(&mut failing, 600), News::Nothing);
        assert_eq!(News::works(&mut failing), News::Works(at(60)));
        assert_eq!(News::works(&mut failing), News::Nothing);
        // A refusal is told at once.
        let told = News::Fails(at(700), "no file".into());
        assert_eq!(News::refused(&mut failing, at(700), "no file"), told);
        assert_eq!(fail(&mut failing, 900), News::Nothing);
        assert_eq!(News::works(&mut failing), News::Works(at(700)));
    }
}
