//! What the models cost: calls and tokens for each day, slot and model. Also
//! money, when the operator gave the prices.
//!
//! Each process counts for itself and writes one row for each day, so two
//! processes never overwrite each other. The rows of old days are joined.

use crate::actor::{Actor, Scope};
use crate::engine::{Engine, Models};
use crate::keep::Lease;
use chrono::{Duration, NaiveDate};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::ports::Usage;
use ygg_core::{Error, Result};

/// Key-value namespace of the rows. A key is `<day>/<process>`.
const NS: &str = "cost";

/// The process name of a joined row.
const JOINED: &str = "all";

/// Days that stay in the store.
pub const KEEP_DAYS: u32 = 400;

/// The price of a model for one million tokens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Price {
    /// Input tokens.
    pub input: f64,
    /// Input tokens that come from the prompt cache. The price of `input` when
    /// it is not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input: Option<f64>,
    /// Output tokens.
    #[serde(default)]
    pub output: f64,
}

impl Price {
    fn of(&self, u: &Usage) -> f64 {
        let cached = u.cached_tokens.min(u.input_tokens);
        let fresh = u.input_tokens - cached;
        let sum = fresh as f64 * self.input
            + cached as f64 * self.cached_input.unwrap_or(self.input)
            + u.output_tokens as f64 * self.output;
        sum / 1e6
    }
}

/// The prices that the operator pays.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Prices {
    /// The currency of all prices, for example `EUR`.
    pub currency: String,
    /// The price of each model for one million tokens, by the name of the model
    /// in the config.
    pub per_million: BTreeMap<String, Price>,
}

impl Prices {
    /// Check the values.
    pub fn check(&self) -> Result<()> {
        let c = &self.currency;
        if c.is_empty() || c.len() > 8 || !c.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(Error::invalid(
                "currency must be a short code of letters, for example EUR",
            ));
        }
        for (model, p) in &self.per_million {
            for price in [Some(p.input), p.cached_input, Some(p.output)] {
                if price.is_some_and(|x| !x.is_finite() || x < 0.0) {
                    return Err(Error::invalid(format!(
                        "per_million.{model}: a price must be 0 or more"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The price of a model. The id of a slot starts with the kind of its API.
    fn find(&self, id: &str) -> Option<&Price> {
        let name = id.split_once('/').map_or(id, |(_, name)| name);
        self.per_million
            .get(name)
            .or_else(|| self.per_million.get(id))
    }
}

/// Token use by slot and model.
type Uses = BTreeMap<(String, String), Usage>;

/// One line of the cost view: a slot with its model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelCost {
    /// The slot: `decider`, `confidential`, `writer`, `embedder`, `auditor` or
    /// `reviewer:<name>`.
    pub slot: String,
    /// The kind of API and the model.
    pub model: String,
    /// Calls and tokens.
    #[serde(flatten)]
    pub usage: Usage,
    /// What they cost. `None` without a price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

/// One line of the cost view: a day.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DayCost {
    /// The day, in UTC.
    pub day: NaiveDate,
    /// Calls and tokens.
    #[serde(flatten)]
    pub usage: Usage,
    /// What they cost. `None` without a price.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

/// The cost view.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Cost {
    /// First day, in UTC.
    pub from: NaiveDate,
    /// Last day.
    pub to: NaiveDate,
    /// The currency of the costs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    /// The sum of everything that has a price.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<f64>,
    /// By slot and model.
    pub models: Vec<ModelCost>,
    /// By day, the newest first. A day without a call is left out.
    pub days: Vec<DayCost>,
    /// What the numbers leave out.
    pub notes: Vec<String>,
}

/// What one process used on one day, or a whole day after its rows are joined.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Row {
    used: Vec<ModelCost>,
    /// The processes whose rows are in this one and still have to be deleted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    joins: Vec<String>,
}

/// What this process has written.
#[derive(Default)]
pub(crate) struct Meter {
    day: Option<NaiveDate>,
    /// The counters at the start of the day.
    start: Uses,
    /// The counters at the last write.
    saved: Uses,
}

fn both(a: Usage, b: Usage, f: impl Fn(u64, u64) -> u64) -> Usage {
    Usage {
        calls: f(a.calls, b.calls),
        input_tokens: f(a.input_tokens, b.input_tokens),
        cached_tokens: f(a.cached_tokens, b.cached_tokens),
        output_tokens: f(a.output_tokens, b.output_tokens),
    }
}

fn add(total: &mut Uses, used: &[ModelCost]) {
    for u in used {
        let sum = total.entry((u.slot.clone(), u.model.clone())).or_default();
        *sum = both(*sum, u.usage, u64::saturating_add);
    }
}

fn lines(uses: &Uses) -> Vec<ModelCost> {
    let line = |((slot, model), usage): (&(String, String), &Usage)| ModelCost {
        slot: slot.clone(),
        model: model.clone(),
        usage: *usage,
        cost: None,
    };
    uses.iter().map(line).collect()
}

/// Money with four digits. More is noise.
fn round(x: f64) -> f64 {
    (x * 1e4).round() / 1e4
}

impl Models {
    /// The counters of the slots that were in use.
    fn used(&self) -> Uses {
        let mut all = vec![
            (
                "decider".to_string(),
                self.decider.id(),
                self.decider.usage(),
            ),
            (
                "confidential".into(),
                self.confidential.id(),
                self.confidential.usage(),
            ),
            ("writer".into(), self.writer.id(), self.writer.usage()),
            ("embedder".into(), self.embedder.id(), self.embedder.usage()),
        ];
        for (name, r) in &self.reviewers {
            all.push((format!("reviewer:{name}"), r.writer.id(), r.writer.usage()));
        }
        if let Some(r) = &self.auditor {
            all.push(("auditor".into(), r.writer.id(), r.writer.usage()));
        }
        all.into_iter()
            .filter(|(_, _, usage)| usage.calls > 0)
            .map(|(slot, model, usage)| ((slot, model), usage))
            .collect()
    }
}

impl Engine {
    /// Write down what this process used today. Call it from time to time, and
    /// before the process ends.
    pub async fn record_usage(&self) -> Result<()> {
        let mut meter = self.meter.lock().await;
        let (today, used) = (self.now().date_naive(), self.models.used());
        let new_day = meter.day != Some(today);
        if new_day {
            // What came after the last write counts for the new day. So nobody
            // writes a row of an old day any more, and it can be joined.
            meter.day = Some(today);
            meter.start = meter.saved.clone();
        }
        if used != meter.saved {
            let since = |(key, u): (&(String, String), &Usage)| {
                let start = meter.start.get(key).copied().unwrap_or_default();
                (key.clone(), both(*u, start, u64::saturating_sub))
            };
            let today_only: Uses = used
                .iter()
                .map(since)
                .filter(|(_, u)| u.calls > 0)
                .collect();
            let row = Row {
                used: lines(&today_only),
                joins: vec![],
            };
            let key = format!("{today}/{}", self.instance);
            self.store.kv_put(NS, &key, json!(row)).await?;
            meter.saved = used;
        }
        if new_day {
            self.join_days(today).await?;
        }
        Ok(())
    }

    /// All rows: by day, then by process.
    async fn rows(&self) -> Result<BTreeMap<NaiveDate, BTreeMap<String, Row>>> {
        let mut out: BTreeMap<NaiveDate, BTreeMap<String, Row>> = BTreeMap::new();
        for (key, value) in self.store.kv_list(NS).await? {
            let day = key.split_once('/').and_then(|(day, process)| {
                let row = serde_json::from_value(value).ok()?;
                Some((day.parse().ok()?, process.to_string(), row))
            });
            if let Some((day, process, row)) = day {
                out.entry(day).or_default().insert(process, row);
            }
        }
        Ok(out)
    }

    /// Make one row of each day that is over, and delete very old days.
    async fn join_days(&self, today: NaiveDate) -> Result<()> {
        let lease = Lease::take(self.unchecked.clone(), NS, &self.instance).await?;
        let Some(lease) = lease else {
            return Ok(());
        };
        match lease.run(self.join_rows(today)).await {
            // Another process goes on with the rest.
            Err(_) if lease.lost() => Ok(()),
            done => done,
        }
    }

    async fn join_rows(&self, today: NaiveDate) -> Result<()> {
        for (day, rows) in self.rows().await? {
            let age = (today - day).num_days();
            let key = |process: &str| format!("{day}/{process}");
            if age > i64::from(KEEP_DAYS) {
                for process in rows.keys() {
                    self.store.kv_delete(NS, &key(process)).await?;
                }
                continue;
            }
            let joined = rows.get(JOINED);
            let done = rows.len() == 1 && joined.is_some_and(|r| r.joins.is_empty());
            // The clock of another process can be a little behind.
            if age < 2 || done {
                continue;
            }
            // A stop in the middle counts nothing twice: the joined row says
            // which other rows are in it.
            let mut whole = Row {
                used: lines(&sum(&rows)),
                joins: rows.keys().filter(|p| *p != JOINED).cloned().collect(),
            };
            self.store.kv_put(NS, &key(JOINED), json!(whole)).await?;
            for process in std::mem::take(&mut whole.joins) {
                self.store.kv_delete(NS, &key(&process)).await?;
            }
            self.store.kv_put(NS, &key(JOINED), json!(whole)).await?;
        }
        Ok(())
    }

    /// What the models cost in the last `days` days, with today.
    pub async fn cost(&self, actor: &Actor, days: u32) -> Result<Cost> {
        actor.require(Scope::Admin)?;
        if days == 0 || days > KEEP_DAYS {
            return Err(Error::invalid(format!("days must be 1 to {KEEP_DAYS}")));
        }
        self.record_usage().await?;
        let to = self.now().date_naive();
        let from = to - Duration::days(i64::from(days) - 1);
        let prices = Some(&self.prices).filter(|p| !p.per_million.is_empty());
        let price = |model: &str| prices?.find(model);
        let (mut by_model, mut by_day) = (Uses::new(), Vec::new());
        for (day, rows) in self.rows().await?.range(from..=to).rev() {
            let used = lines(&sum(rows));
            add(&mut by_model, &used);
            let costs = used
                .iter()
                .filter_map(|u| Some(price(&u.model)?.of(&u.usage)));
            by_day.push(DayCost {
                day: *day,
                usage: used.iter().fold(Usage::default(), |a, u| {
                    both(a, u.usage, u64::saturating_add)
                }),
                cost: prices.map(|_| round(costs.sum())),
            });
        }
        let mut models = lines(&by_model);
        let (mut total, mut unknown) = (0.0, BTreeSet::new());
        for m in &mut models {
            match price(&m.model).map(|p| p.of(&m.usage)) {
                Some(cost) => {
                    total += cost;
                    m.cost = Some(round(cost));
                }
                None => {
                    unknown.insert(m.model.clone());
                }
            }
        }
        let mut notes = Vec::new();
        if prices.is_none() {
            notes.push("The config of the server has no prices (models.prices), so this is calls and tokens only.".into());
        } else if !unknown.is_empty() {
            let names = unknown.into_iter().collect::<Vec<_>>().join(", ");
            notes.push(format!(
                "Without a price in the config, so not in the costs: {names}."
            ));
        }
        Ok(Cost {
            from,
            to,
            currency: prices.map(|p| p.currency.clone()),
            total: prices.map(|_| round(total)),
            models,
            days: by_day,
            notes,
        })
    }
}

/// The sum of the rows of one day.
fn sum(rows: &BTreeMap<String, Row>) -> Uses {
    let mut total = Uses::new();
    let joined = rows.get(JOINED).map_or(&[][..], |r| &r.joins[..]);
    for (process, row) in rows {
        if !joined.contains(process) {
            add(&mut total, &row.used);
        }
    }
    total
}
