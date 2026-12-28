//! Policy: the files under `config/` in the tree repository. Each
//! organization owns them. Every change to them is a pull request.

use crate::error::{Error, Result};
use crate::event::EventKind;
use crate::rules::{Expr, Facts, Value};
use crate::scan::Scanner;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Names of the policy files, without `.yaml`.
pub const POLICY_FILES: [&str; 4] = ["levels", "filters", "settings", "connectors"];

/// Default text of a policy file.
pub fn default_file(name: &str) -> Option<&'static str> {
    Some(match name {
        "levels" => include_str!("../defaults/levels.yaml"),
        "filters" => include_str!("../defaults/filters.yaml"),
        "settings" => include_str!("../defaults/settings.yaml"),
        "connectors" => include_str!("../defaults/connectors.yaml"),
        _ => return None,
    })
}

// ---------------------------------------------------------------- approvers

/// Who can approve a change: an AI reviewer or a group of people.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Approver {
    /// A configured AI reviewer, by name. `ai` alone means `ai:main`.
    Ai(String),
    /// Any person in this group.
    Human(String),
}

impl Approver {
    /// The group whose people decide. `None` for a model.
    pub fn group(&self) -> Option<&str> {
        match self {
            Self::Human(group) => Some(group),
            Self::Ai(_) => None,
        }
    }
}

impl fmt::Display for Approver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ai(n) => write!(f, "ai:{n}"),
            Self::Human(g) => write!(f, "human:{g}"),
        }
    }
}

impl std::str::FromStr for Approver {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let name_ok = |n: &str| {
            !n.is_empty()
                && n.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        };
        match s.split_once(':') {
            None if s == "ai" => Ok(Self::Ai("main".into())),
            Some(("ai", n)) if name_ok(n) => Ok(Self::Ai(n.into())),
            Some(("human", g)) if name_ok(g) => Ok(Self::Human(g.into())),
            _ => Err(Error::invalid(format!(
                "bad approver {s:?}: use ai, ai:<name> or human:<group>"
            ))),
        }
    }
}

impl Serialize for Approver {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}
impl<'de> Deserialize<'de> for Approver {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// How many of the approvers of a level must approve.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Require {
    /// Every approver.
    #[default]
    All,
    /// At least one approver.
    Any,
    /// At least this many approvers.
    N(usize),
}

impl Serialize for Require {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::All => s.serialize_str("all"),
            Self::Any => s.serialize_str("any"),
            Self::N(n) => s.serialize_u64(*n as u64),
        }
    }
}
impl<'de> Deserialize<'de> for Require {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Word(String),
            N(usize),
        }
        match Repr::deserialize(d)? {
            Repr::Word(w) if w == "all" => Ok(Self::All),
            Repr::Word(w) if w == "any" => Ok(Self::Any),
            Repr::N(n) if n > 0 => Ok(Self::N(n)),
            _ => Err(serde::de::Error::custom(
                "require must be all, any or a number above 0",
            )),
        }
    }
}

fn one_or_many<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<Approver>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        One(Approver),
        Many(Vec<Approver>),
    }
    Ok(match Repr::deserialize(d)? {
        Repr::One(a) => vec![a],
        Repr::Many(v) => v,
    })
}

// ------------------------------------------------------------------- levels

/// One escalation level.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LevelSpec {
    /// What else belongs here, beside the changes that a rule names. The words
    /// complete the question "Is this change, or a part of it, ...?" to the
    /// decision model.
    #[serde(rename = "for", default, skip_serializing_if = "Option::is_none")]
    pub meant_for: Option<String>,
    /// Who approves at this level.
    #[serde(deserialize_with = "one_or_many")]
    pub approve: Vec<Approver>,
    /// How many of them must approve.
    #[serde(default)]
    pub require: Require,
    /// Who gets a notice after a merge at this level (`owner` or a channel name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
}

/// One escalation rule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSpec {
    /// The condition.
    #[serde(rename = "if")]
    pub condition: String,
    /// The level a matching change gets at least.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<String>,
    /// How many levels a matching change goes up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raise: Option<usize>,
}

/// Escalation of changes that wait too long.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Escalation {
    /// Hours a change can wait for an approval before it moves one level up.
    pub after_hours: u32,
}
impl Default for Escalation {
    fn default() -> Self {
        Self { after_hours: 24 }
    }
}

/// The guard on the policy files themselves.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Guard {
    /// When true, a change to a policy file is reviewed at `level`.
    pub enabled: bool,
    /// The guard level. Default: the top level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<String>,
}
impl Default for Guard {
    fn default() -> Self {
        Self {
            enabled: true,
            level: None,
        }
    }
}

/// The content of `config/levels.yaml`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LevelsFile {
    /// Level names from low risk to high risk. Default: the names in sorted order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub order: Vec<String>,
    /// The level of a change that no rule matches. Default: the lowest level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// The levels.
    pub levels: BTreeMap<String, LevelSpec>,
    /// The rules.
    #[serde(default)]
    pub rules: Vec<RuleSpec>,
    /// Escalation of waiting changes.
    #[serde(default)]
    pub escalation: Escalation,
    /// The guard on the policy files.
    #[serde(default)]
    pub guard: Guard,
}

/// The level of a change and why.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LevelDecision {
    /// The level name.
    pub level: String,
    /// The rules that set it.
    pub reasons: Vec<String>,
}

/// Checked, ready-to-use escalation levels.
#[derive(Clone, Debug)]
pub struct Levels {
    file: LevelsFile,
    order: Vec<String>,
    rules: Vec<(Expr, Option<String>, usize)>,
}

impl Levels {
    /// Parse and check a `levels.yaml`.
    pub fn parse(yaml: &str) -> Result<Self> {
        let file: LevelsFile = crate::yaml::from_str(yaml)?;
        if file.levels.is_empty() {
            return Err(Error::invalid("levels: at least one level is needed"));
        }
        let order = if file.order.is_empty() {
            file.levels.keys().cloned().collect()
        } else {
            file.order.clone()
        };
        let named: BTreeSet<&String> = order.iter().collect();
        if named.len() != order.len() || named != file.levels.keys().collect() {
            return Err(Error::invalid(
                "levels: `order` must list every level exactly once",
            ));
        }
        let known = |name: &String| -> Result<()> {
            if file.levels.contains_key(name) {
                Ok(())
            } else {
                Err(Error::invalid(format!("levels: unknown level {name:?}")))
            }
        };
        if let Some(d) = &file.default {
            known(d)?;
        }
        if let Some(g) = &file.guard.level {
            known(g)?;
        }
        for (name, spec) in &file.levels {
            if spec.approve.is_empty() {
                return Err(Error::invalid(format!("levels: {name} has no approver")));
            }
            if spec.meant_for.as_ref().is_some_and(|w| w.trim().is_empty()) {
                return Err(Error::invalid(format!(
                    "levels: {name}: `for` is empty: say what belongs to this level, or remove the line"
                )));
            }
            let unique: BTreeSet<&Approver> = spec.approve.iter().collect();
            if unique.len() != spec.approve.len() {
                return Err(Error::invalid(format!(
                    "levels: {name} lists an approver twice"
                )));
            }
            if let Require::N(n) = spec.require
                && n > spec.approve.len()
            {
                return Err(Error::invalid(format!(
                    "levels: {name} requires {n} approvals but has {} approvers",
                    spec.approve.len()
                )));
            }
        }
        let mut rules = Vec::new();
        for r in &file.rules {
            let expr = Expr::parse(&r.condition)?;
            expr.check()?;
            if let Some(t) = &r.then {
                known(t)?;
            }
            if r.then.is_some() == r.raise.is_some() {
                return Err(Error::invalid(format!(
                    "levels: rule {:?} needs exactly one of `then` and `raise`",
                    r.condition
                )));
            }
            rules.push((expr, r.then.clone(), r.raise.unwrap_or(0)));
        }
        Ok(Self { file, order, rules })
    }

    /// Level names from low to high.
    pub fn order(&self) -> &[String] {
        &self.order
    }
    /// True when the file has this level.
    pub fn knows(&self, level: &str) -> bool {
        self.file.levels.contains_key(level)
    }
    /// Position of a level in the order. Unknown names count as the top level.
    pub fn rank(&self, level: &str) -> usize {
        self.order
            .iter()
            .position(|l| l == level)
            .unwrap_or(self.order.len() - 1)
    }
    /// The lowest level.
    pub fn lowest(&self) -> &str {
        &self.order[0]
    }
    /// The highest level.
    pub fn top(&self) -> &str {
        self.order.last().expect("checked: not empty")
    }
    /// The higher of two levels. Unknown names give the top level.
    pub fn max(&self, a: &str, b: &str) -> &str {
        &self.order[self.rank(a).max(self.rank(b))]
    }
    /// The level `steps` above `level`, capped at the top.
    pub fn raised(&self, level: &str, steps: usize) -> &str {
        &self.order[(self.rank(level) + steps).min(self.order.len() - 1)]
    }
    /// The spec of a level. Unknown names give the top level.
    pub fn spec(&self, level: &str) -> &LevelSpec {
        self.file
            .levels
            .get(level)
            .unwrap_or_else(|| &self.file.levels[self.top()])
    }

    /// The groups whose people decide at this level.
    pub fn groups(&self, level: &str) -> Vec<Approver> {
        let approvers = self.spec(level).approve.iter();
        approvers.filter(|a| a.group().is_some()).cloned().collect()
    }

    /// The next level above this one. With `people`, the next one where people
    /// decide.
    pub fn next(&self, level: &str, people: bool) -> Option<&str> {
        let mut above = self.order.iter().skip(self.rank(level) + 1);
        above
            .find(|l| !people || !self.groups(l).is_empty())
            .map(String::as_str)
    }

    /// The level where people refused a change, as long as nobody overruled
    /// them. Only people of a higher level do that: models and time never do.
    /// `before` is the level where people refused it in an earlier pull
    /// request. There the people of the same level decide again.
    pub fn refused<'a>(
        &self,
        level: &'a str,
        before: Option<&'a str>,
        reviews: &'a [Review],
    ) -> Option<&'a str> {
        let (yes, no): (Vec<_>, Vec<_>) = votes(reviews).partition(|r| r.approve);
        let yes = yes.iter().map(|r| self.rank(r.level_or(level))).max();
        let no = no.into_iter().map(|r| r.level_or(level));
        no.filter(|at| yes <= Some(self.rank(at)))
            .chain(before.filter(|at| yes < Some(self.rank(at))))
            .max_by_key(|at| self.rank(at))
    }

    /// Are the reviews so far enough for a change at this level? For `before`
    /// see [`Self::refused`].
    pub fn state(&self, level: &str, before: Option<&str>, reviews: &[Review]) -> ApprovalState {
        let noes: Vec<&Review> = votes(reviews).filter(|r| !r.approve).collect();
        let here = |r: &&Review| self.rank(r.level_or(level)) >= self.rank(level);
        let refused = self.refused(level, before, reviews).is_some();
        let groups = self.groups(level);
        if noes.iter().any(here) || refused && groups.is_empty() {
            return ApprovalState::Rejected;
        }
        // A no from below is what this level decides about. It is no answer of
        // this level.
        let answers = reviews.iter().filter(|r| {
            r.approver.group().is_none() || r.approve && noes.iter().all(|no| no.by != r.by)
        });
        match approval_state(self.spec(level), &answers.collect::<Vec<_>>()) {
            ApprovalState::Approved if refused => ApprovalState::Pending(groups),
            state => state,
        }
    }

    /// Who gets a notice after a merge at this level. What a level says counts
    /// for the levels above it too: more risk is no reason to tell fewer.
    pub fn notify(&self, level: &str) -> BTreeSet<&str> {
        let levels = self.order.iter().take(self.rank(level) + 1);
        levels
            .filter_map(|l| self.spec(l).notify.as_deref())
            .collect()
    }

    /// Hours before a waiting change moves up.
    pub fn escalate_after_hours(&self) -> u32 {
        self.file.escalation.after_hours
    }
    /// Every AI reviewer name that some level uses.
    pub fn ai_reviewers(&self) -> BTreeSet<String> {
        self.file
            .levels
            .values()
            .flat_map(|s| &s.approve)
            .filter_map(|a| match a {
                Approver::Ai(n) => Some(n.clone()),
                Approver::Human(_) => None,
            })
            .collect()
    }

    /// The level that the rules give to a change. A change can touch cards of
    /// several branches, teams and authors. Then it has facts for each of them,
    /// and a rule counts when it fits one of them.
    pub fn evaluate(&self, facts: &[Facts]) -> Result<LevelDecision> {
        let mut level = self
            .file
            .default
            .as_deref()
            .unwrap_or(self.lowest())
            .to_string();
        let mut reasons = Vec::new();
        let mut raise = 0usize;
        for (expr, then, steps) in &self.rules {
            let mut fits = false;
            for part in facts {
                fits |= expr.eval(part)?;
            }
            if !fits {
                continue;
            }
            reasons.push(expr.source().to_string());
            match then {
                Some(t) => level = self.max(&level, t).to_string(),
                None => raise += steps,
            }
        }
        let policy_changed = facts
            .iter()
            .any(|f| f.get("config_changed") == Some(&Value::Bool(true)));
        if self.file.guard.enabled && policy_changed {
            let guard = self.file.guard.level.as_deref().unwrap_or(self.top());
            if self.rank(guard) > self.rank(&level) {
                level = guard.to_string();
                reasons.push("guard: policy files changed".into());
            }
        }
        if raise > 0 {
            level = self.raised(&level, raise).to_string();
        }
        Ok(LevelDecision { level, reasons })
    }
}

/// A recorded approval or rejection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Review {
    /// The approver slot this review fills.
    pub approver: Approver,
    /// Who gave it: a model id or a person id.
    pub by: String,
    /// True for approve, false for reject.
    pub approve: bool,
    /// The reason.
    pub reason: String,
    /// The prompt version of an AI review.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_version: Option<String>,
    /// When.
    pub at: chrono::DateTime<chrono::Utc>,
    /// The level that the change had then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<String>,
}

impl Review {
    fn level_or<'a>(&'a self, now: &'a str) -> &'a str {
        self.level.as_deref().unwrap_or(now)
    }
}

/// The newest vote of each person.
pub fn votes(reviews: &[Review]) -> impl Iterator<Item = &Review> {
    let people = reviews.iter().filter(|r| r.approver.group().is_some());
    let newest: BTreeMap<&str, &Review> = people.map(|r| (r.by.as_str(), r)).collect();
    newest.into_values()
}

/// Whether the reviews so far are enough for a level.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApprovalState {
    /// Enough approvals. The change can merge.
    Approved,
    /// Too many rejections. The change cannot merge at this level.
    Rejected,
    /// More reviews are needed from these approvers.
    Pending(Vec<Approver>),
}

/// Decide from the latest review of each approver.
fn approval_state(spec: &LevelSpec, reviews: &[&Review]) -> ApprovalState {
    let latest = |a: &Approver| {
        reviews
            .iter()
            .rev()
            .find(|r| &r.approver == a)
            .map(|r| r.approve)
    };
    let yes = spec
        .approve
        .iter()
        .filter(|a| latest(a) == Some(true))
        .count();
    let no = spec
        .approve
        .iter()
        .filter(|a| latest(a) == Some(false))
        .count();
    let total = spec.approve.len();
    let needed = match spec.require {
        Require::All => total,
        Require::Any => 1,
        Require::N(n) => n.min(total),
    };
    if yes >= needed {
        ApprovalState::Approved
    } else if total - no < needed {
        ApprovalState::Rejected
    } else {
        ApprovalState::Pending(
            spec.approve
                .iter()
                .filter(|a| latest(a).is_none())
                .cloned()
                .collect(),
        )
    }
}

// ------------------------------------------------------------------ filters

/// One confidential topic.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Topic {
    /// Short id, for example `insider`.
    pub id: String,
    /// The yes/no question for the decision model.
    pub prompt: String,
    /// Words and phrases that point to this topic.
    #[serde(default)]
    pub keywords: Vec<String>,
}

/// The confidential filter: if not sure, hold and ask the owner.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfidentialFilter {
    /// Probability at or above which an item is held.
    pub hold_threshold: f32,
    /// A keyword match gives at least this probability.
    #[serde(default = "default_keyword_floor")]
    pub keyword_floor: f32,
    /// The topics.
    #[serde(default)]
    pub topics: Vec<Topic>,
    /// Regular expressions for credentials. A match holds the item at once.
    #[serde(default)]
    pub secret_patterns: Vec<String>,
}
fn default_keyword_floor() -> f32 {
    0.5
}

/// The relevance filter: if not sure, keep.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelevanceFilter {
    /// Probability (not work-related) at or above which an item is dropped.
    pub drop_threshold: f32,
    /// The yes/no question for the decision model.
    pub prompt: String,
    /// Regular expressions that drop an item without a model call.
    #[serde(default)]
    pub drop_patterns: Vec<String>,
}

/// Extra injection patterns.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InjectionFilter {
    /// Regular expressions, added to the built-in ones.
    #[serde(default)]
    pub extra_patterns: Vec<String>,
}

/// The content of `config/filters.yaml`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Filters {
    /// The confidential filter.
    pub confidential: ConfidentialFilter,
    /// The relevance filter.
    pub relevance: RelevanceFilter,
    /// Injection patterns.
    #[serde(default)]
    pub injection: InjectionFilter,
}

impl Filters {
    /// Parse and check a `filters.yaml`.
    pub fn parse(yaml: &str) -> Result<Self> {
        let f: Self = crate::yaml::from_str(yaml)?;
        let unit = |name: &str, v: f32| {
            if (0.0..=1.0).contains(&v) {
                Ok(())
            } else {
                Err(Error::invalid(format!(
                    "filters: {name} must be between 0 and 1"
                )))
            }
        };
        unit("confidential.hold_threshold", f.confidential.hold_threshold)?;
        unit("confidential.keyword_floor", f.confidential.keyword_floor)?;
        unit("relevance.drop_threshold", f.relevance.drop_threshold)?;
        if f.relevance.drop_threshold < 0.5 {
            return Err(Error::invalid(
                "filters: relevance.drop_threshold below 0.5 would drop items when the model is not sure",
            ));
        }
        // The same as at run time, so a file that passes here also works there.
        Scanner::new(&f)?;
        let mut ids = BTreeSet::new();
        for t in &f.confidential.topics {
            if !ids.insert(&t.id) || t.prompt.trim().is_empty() {
                return Err(Error::invalid(format!(
                    "filters: topic {:?} is a duplicate or has no prompt",
                    t.id
                )));
            }
        }
        Ok(f)
    }
}

// ----------------------------------------------------------------- settings

/// `auto`, or a fixed number.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum AutoF32 {
    /// Use the value that fits the model in use.
    #[default]
    Auto,
    /// Use this value.
    Value(f32),
}
impl Serialize for AutoF32 {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Auto => s.serialize_str("auto"),
            Self::Value(v) => s.serialize_f32(*v),
        }
    }
}
impl<'de> Deserialize<'de> for AutoF32 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Word(String),
            V(f32),
        }
        match Repr::deserialize(d)? {
            Repr::Word(w) if w == "auto" => Ok(Self::Auto),
            Repr::V(v) if (0.0..=1.0).contains(&v) => Ok(Self::Value(v)),
            _ => Err(serde::de::Error::custom(
                "use auto or a number between 0 and 1",
            )),
        }
    }
}

macro_rules! settings_section {
    ($(#[$m:meta])* $name:ident { $($(#[$fm:meta])* $field:ident : $ty:ty = $default:expr),* $(,)? }) => {
        $(#[$m])*
        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $($(#[$fm])* pub $field: $ty),* }
        impl Default for $name {
            fn default() -> Self { Self { $($field: $default),* } }
        }
    };
}

settings_section!(
    /// Duplicate detection.
    Dedup {
        /// Cosine similarity at or above which a card is a duplicate candidate.
        similarity_threshold: AutoF32 = AutoF32::Auto,
        /// How many candidates the compare step reads.
        max_candidates: usize = 5,
    }
);
settings_section!(
    /// Tree shape.
    TreeSettings {
        /// A node with more children than this is split.
        max_children: usize = 16,
        /// A node with fewer children than this is merged into a neighbour.
        min_children: usize = 4,
        /// Longest node summary, in tokens.
        summary_max_tokens: usize = 100,
    }
);
settings_section!(
    /// Batching of events into pull requests.
    Batch {
        /// One pull request per team for each window. 0 = process at once.
        window_minutes: u32 = 60,
        /// Most events in one pull request.
        max_events: usize = 200,
        /// How many events the filters and the writer read at the same time.
        parallel: usize = 8,
    }
);
settings_section!(
    /// Proposed cards.
    Proposed {
        /// Days until a proposed card must be decided.
        review_days: u32 = 30,
    }
);
settings_section!(
    /// Cards that wait in an open pull request.
    Drafts {
        /// Hours that new cards wait before the merge, so that the people in
        /// them can read them first. 0 = they do not wait.
        wait_hours: u32 = 0,
    }
);
settings_section!(
    /// The independent audit of AI-only merges.
    Audit {
        /// Share of merges that the auditor checks again.
        sample_rate: f32 = 0.01,
        /// Days a branch stays one level stricter after a failed check.
        penalty_days: u32 = 14,
    }
);
settings_section!(
    /// Limits for each user.
    Limits {
        /// Read calls per minute.
        reads_per_minute: u64 = 120,
        /// Write calls per minute: decisions, comments, votes and the like.
        writes_per_minute: u64 = 60,
        /// Cards per day. More than this is a bulk read: alert and stop.
        cards_per_day: u64 = 5000,
        /// Largest answer of a read tool, in tokens.
        answer_max_tokens: usize = 2000,
    }
);
settings_section!(
    /// How long things are kept.
    Retention {
        /// Hours after which staged text without an open pull request is deleted.
        staged_gc_hours: u32 = 72,
        /// Hours a held item waits for its owner before it is deleted. The
        /// owner gets a reminder when a quarter of this time is left.
        hold_hours: u32 = 168,
        /// Days that the audit log keeps who read and asked what. 0 = always.
        read_log_days: u32 = 180,
    }
);
settings_section!(
    /// Find tuning.
    Find {
        /// Candidates from each search (meaning and words).
        search_k: usize = 24,
        /// Branches the tree walk follows at each level.
        beam: usize = 2,
        /// Cards in an answer.
        results: usize = 5,
        /// How long a search waits for a model, in milliseconds. After that it
        /// answers without the part that needs the model.
        model_timeout_ms: u64 = 800,
    }
);

/// The content of `config/settings.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Duplicate detection.
    pub dedup: Dedup,
    /// Tree shape.
    pub tree: TreeSettings,
    /// Batching.
    pub batch: Batch,
    /// Proposed cards.
    pub proposed: Proposed,
    /// Drafts.
    pub drafts: Drafts,
    /// Audit.
    pub audit: Audit,
    /// Read limits.
    pub limits: Limits,
    /// Retention.
    pub retention: Retention,
    /// Find tuning.
    pub find: Find,
}

impl Settings {
    /// Parse and check a `settings.yaml`.
    pub fn parse(yaml: &str) -> Result<Self> {
        let s: Self = crate::yaml::from_str(yaml)?;
        let t = &s.tree;
        if t.min_children < 1 || t.max_children < 2 * t.min_children {
            return Err(Error::invalid(
                "settings: tree.max_children must be at least 2 x tree.min_children",
            ));
        }
        if !(0.0..=1.0).contains(&s.audit.sample_rate) {
            return Err(Error::invalid(
                "settings: audit.sample_rate must be between 0 and 1",
            ));
        }
        if s.batch.max_events == 0
            || s.batch.parallel == 0
            || s.dedup.max_candidates == 0
            || s.find.results == 0
            || s.find.beam == 0
            || s.find.model_timeout_ms == 0
        {
            return Err(Error::invalid(
                "settings: batch.max_events, batch.parallel, dedup.max_candidates, find.results, find.beam and find.model_timeout_ms must be above 0",
            ));
        }
        Ok(s)
    }
}

// --------------------------------------------------------------- connectors

/// How much the organization trusts the publisher of a connector.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    /// From the core team. Needs a key of an official publisher.
    Official,
    /// Reviewed, from a publisher that the organization knows. Needs a key of
    /// this publisher.
    Verified,
    /// From the community. Use at own risk.
    Community,
}

/// One allowed connector, pinned to an exact package.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectorEntry {
    /// Connector name. Also the `source` of its events.
    pub name: String,
    /// Version text.
    pub version: String,
    /// Trust tier.
    pub tier: Tier,
    /// SHA-256 of the WebAssembly component, in hex.
    pub sha256: String,
    /// Ed25519 public key of the publisher, in hex.
    pub publisher_key: String,
    /// Ed25519 signature of the sha256 text, in hex.
    pub signature: String,
    /// The only hosts the connector can reach.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// The only secrets the connector can read.
    #[serde(default)]
    pub secrets: Vec<String>,
    /// The only kinds of events the connector can bring. Without it: all kinds
    /// that its manifest names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_types: Option<Vec<EventKind>>,
    /// Languages that the organization needs from it. The check of the package
    /// tells when the manifest does not name one of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub languages: Vec<String>,
    /// Seconds between polls. 0 = webhook only.
    #[serde(default)]
    pub poll_seconds: u64,
    /// Free config that the connector gets.
    #[serde(default)]
    pub config: serde_json::Value,
}

impl ConnectorEntry {
    /// Each value of `config` with its name, as `name: value`. In the file a
    /// name can be in quotes, or on another line than its value.
    pub fn config_lines(&self) -> Vec<String> {
        fn walk(name: &str, value: &serde_json::Value, out: &mut Vec<String>) {
            match value {
                serde_json::Value::Object(map) => map.iter().for_each(|(k, v)| walk(k, v, out)),
                serde_json::Value::Array(list) => list.iter().for_each(|v| walk(name, v, out)),
                serde_json::Value::String(text) => out.push(format!("{name}: {text}")),
                other => out.push(format!("{name}: {other}")),
            }
        }
        let mut out = Vec::new();
        walk("config", &self.config, &mut out);
        out
    }
}

/// The content of `config/connectors.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Connectors {
    /// The publishers that the organization knows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub publishers: Vec<crate::publishers::Publisher>,
    /// The allowlist.
    #[serde(default)]
    pub connectors: Vec<ConnectorEntry>,
}

/// True for a name that people read as it is: no line breaks, no control
/// characters, and none that turn the direction of the text.
pub(crate) fn is_one_line(name: &str) -> bool {
    !name.chars().any(|c| {
        c.is_control()
            || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    })
}

impl Connectors {
    /// Parse and check a `connectors.yaml`.
    pub fn parse(yaml: &str) -> Result<Self> {
        let c: Self = crate::yaml::from_str(yaml)?;
        let hex_of = |s: &str, bytes: usize| {
            s.len() == bytes * 2 && s.bytes().all(|b| b.is_ascii_hexdigit())
        };
        let mut names = BTreeSet::new();
        for e in &c.connectors {
            let slug = !e.name.is_empty()
                && e.name.len() <= 64
                && e.name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
                });
            if !slug || !names.insert(&e.name) {
                return Err(Error::invalid(format!(
                    "connectors: name {:?} is not a slug or is listed twice",
                    e.name
                )));
            }
            if !hex_of(&e.sha256, 32) || !hex_of(&e.publisher_key, 32) || !hex_of(&e.signature, 64)
            {
                return Err(Error::invalid(format!(
                    "connectors: {} needs sha256 (64 hex), publisher_key (64 hex) and signature (128 hex)",
                    e.name
                )));
            }
            let texts = e.secrets.iter().chain(&e.hosts).chain([&e.version]);
            if let Some(text) = texts.into_iter().find(|t| !is_one_line(t)) {
                return Err(Error::invalid(format!(
                    "connectors: {}: {text:?} has a line break or a control character",
                    e.name
                )));
            }
            for h in &e.hosts {
                let ok = !h.is_empty()
                    && !h.contains('/')
                    && !h.contains('*')
                    && !h.contains(char::is_whitespace);
                if !ok {
                    return Err(Error::invalid(format!(
                        "connectors: {}: host {h:?} must be an exact host name",
                        e.name
                    )));
                }
            }
            if e.data_types.as_ref().is_some_and(Vec::is_empty) {
                return Err(Error::invalid(format!(
                    "connectors: {}: data_types is empty, so the connector could bring nothing: name the kinds, or remove the line",
                    e.name
                )));
            }
        }
        c.check_publishers()?;
        Ok(c)
    }
}

// ------------------------------------------------------------------- policy

/// All policy files, parsed and checked.
#[derive(Clone, Debug)]
pub struct Policy {
    /// Escalation levels.
    pub levels: Levels,
    /// Filters.
    pub filters: Filters,
    /// Settings.
    pub settings: Settings,
    /// Connector allowlist.
    pub connectors: Connectors,
}

impl Policy {
    /// The built-in defaults.
    pub fn defaults() -> Self {
        Self::load(|name| default_file(name).map(str::to_string)).expect("built-in policy is valid")
    }

    /// Load from a function that returns the text of a policy file.
    /// A missing file falls back to its default.
    pub fn load(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let text = |name: &str| {
            get(name).unwrap_or_else(|| default_file(name).expect("known name").to_string())
        };
        Ok(Self {
            levels: Levels::parse(&text("levels"))?,
            filters: Filters::parse(&text("filters"))?,
            settings: Settings::parse(&text("settings"))?,
            connectors: Connectors::parse(&text("connectors"))?,
        })
    }

    /// Check the new text of one policy file. The merge bot calls this on
    /// every pull request that changes a policy file.
    pub fn validate_file(name: &str, yaml: &str) -> Result<()> {
        match name {
            "levels" => Levels::parse(yaml).map(|_| ()),
            "filters" => Filters::parse(yaml).map(|_| ()),
            "settings" => Settings::parse(yaml).map(|_| ()),
            "connectors" => Connectors::parse(yaml).map(|_| ()),
            other => Err(Error::invalid(format!("unknown policy file {other:?}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::known_facts;
    use chrono::Utc;

    fn review(a: &str, approve: bool) -> Review {
        Review {
            approver: a.parse().unwrap(),
            by: "m".into(),
            approve,
            reason: String::new(),
            prompt_version: None,
            at: Utc::now(),
            level: None,
        }
    }

    #[test]
    fn defaults_are_valid() {
        let p = Policy::defaults();
        assert_eq!(p.levels.order(), ["L0", "L1", "L2", "L3"]);
        assert_eq!(
            p.levels.ai_reviewers().into_iter().collect::<Vec<_>>(),
            ["judge", "judge-2", "main"]
        );
        assert_eq!(p.settings.tree.max_children, 16);
        assert_eq!(p.settings.dedup.similarity_threshold, AutoF32::Auto);
        assert!(p.connectors.connectors.is_empty());
        for name in POLICY_FILES {
            Policy::validate_file(name, default_file(name).unwrap()).unwrap();
        }
    }

    #[test]
    fn design_log_level_config_parses() {
        let l = Levels::parse(
            r#"
levels:
  L0: { approve: ai }
  L1: { approve: ai, notify: owner }
  L2: { approve: ["ai:main", "ai:judge"] }
  L3: { approve: ["ai:main", "ai:judge", "ai:judge-2"], require: all }
rules:
  - { if: 'branch == "policy"', then: L3 }
  - { if: "cards_changed > 20", then: L2 }
"#,
        )
        .unwrap();
        let mut f = [known_facts()];
        assert_eq!(l.evaluate(&f).unwrap().level, "L0");
        f[0].insert("cards_changed".into(), 21usize.into());
        assert_eq!(l.evaluate(&f).unwrap().level, "L2");
        f[0].insert("branch".into(), "policy".into());
        let d = l.evaluate(&f).unwrap();
        assert_eq!(d.level, "L3");
        assert_eq!(d.reasons.len(), 2);
    }

    #[test]
    fn a_rule_counts_when_it_fits_one_part_of_a_change() {
        let l = Levels::parse(
            r#"
levels: { L0: { approve: ai }, L1: { approve: ai }, L2: { approve: ai } }
rules:
  - { if: 'branch == "finance" && team == "ops"', then: L1 }
  - { if: 'team == "legal"', raise: 1 }
"#,
        )
        .unwrap();
        let part = |branch: &str, team: &str| {
            let mut f = known_facts();
            f.insert("branch".into(), branch.into());
            f.insert("team".into(), team.into());
            f
        };
        let level = |parts: &[Facts]| l.evaluate(parts).unwrap().level;
        let people = part("people", "ops");
        assert_eq!(level(&[people.clone(), part("finance", "it")]), "L0");
        assert_eq!(level(&[people.clone(), part("finance", "ops")]), "L1");
        // A rule raises a change once, not once for each card.
        let legal = part("finance", "legal");
        assert_eq!(level(&[legal.clone(), part("people", "legal")]), "L1");
        assert_eq!(level(&[people, legal, part("finance", "ops")]), "L2");
    }

    /// The default file, fact by fact: the level up to a number, and the level
    /// from the next one on.
    #[test]
    fn the_default_rules_give_each_fact_its_level() {
        let l = Policy::defaults().levels;
        let level = |fact: &str, value: Value| {
            let mut f = known_facts();
            assert!(f.insert(fact.into(), value).is_some(), "{fact}");
            l.evaluate(&[f]).unwrap().level
        };
        for (fact, n, up_to, above) in [
            ("cards_added", 1000, "L0", "L0"),
            ("cards_changed", 20, "L0", "L2"),
            ("cards_moved", 0, "L0", "L1"),
            ("cards_moved", 64, "L1", "L2"),
            ("nodes_added", 0, "L0", "L1"),
            ("nodes_changed", 0, "L0", "L1"),
            ("nodes_changed", 8, "L1", "L2"),
            ("nodes_removed", 0, "L0", "L1"),
            ("nodes_removed", 8, "L1", "L2"),
            ("updates", 0, "L0", "L1"),
            ("status_changes", 0, "L0", "L1"),
            ("deletions", 0, "L0", "L1"),
            ("conflicts", 0, "L0", "L2"),
            ("quarantines", 0, "L0", "L2"),
            ("author_cards_7d", 200, "L0", "L1"),
        ] {
            assert_eq!(level(fact, n.into()), up_to, "{fact} {n}");
            assert_eq!(level(fact, (n + 1).into()), above, "{fact} {}", n + 1);
        }
        assert_eq!(level("source_trust", 0.5.into()), "L0");
        assert_eq!(level("source_trust", 0.49.into()), "L1");
        for (fact, expected) in [
            ("strict", "L1"),
            ("injection_suspected", "L2"),
            ("unverified", "L2"),
            ("config_changed", "L3"),
            ("top_level_changed", "L3"),
        ] {
            assert_eq!(level(fact, true.into()), expected, "{fact}");
        }
    }

    #[test]
    fn guard_and_raise() {
        let l = Policy::defaults().levels;
        let mut f = [known_facts()];
        f[0].insert("strict".into(), true.into());
        assert_eq!(l.evaluate(&f).unwrap().level, "L1");
        f[0].insert("updates".into(), 1usize.into());
        assert_eq!(l.evaluate(&f).unwrap().level, "L2");

        // Without any rule, the guard still protects the policy files.
        let bare = Levels::parse("levels: { L0: { approve: ai }, L9: { approve: 'human:board' } }")
            .unwrap();
        let mut f = [known_facts()];
        assert_eq!(bare.evaluate(&f).unwrap().level, "L0");
        f[0].insert("config_changed".into(), true.into());
        assert_eq!(bare.evaluate(&f).unwrap().level, "L9");
        let off = Levels::parse(
            "levels: { L0: { approve: ai }, L9: { approve: ai } }\nguard: { enabled: false }",
        )
        .unwrap();
        assert_eq!(off.evaluate(&f).unwrap().level, "L0");
    }

    #[test]
    fn bad_level_configs_are_rejected() {
        for bad in [
            "levels: {}",
            "levels: { L0: { approve: [] } }",
            "levels: { L0: { approve: ai, for: ' ' } }",
            "levels: { L0: { approve: robot } }",
            "levels: { L0: { approve: ai } }\norder: [L0, L1]",
            "levels: { L0: { approve: ai } }\nrules: [{ if: 'nope > 1', then: L0 }]",
            "levels: { L0: { approve: ai } }\nrules: [{ if: 'strict', then: L7 }]",
            "levels: { L0: { approve: ai } }\nrules: [{ if: 'strict' }]",
            "levels: { L0: { approve: [ai, 'ai:main'] } }",
            "levels: { L0: { approve: ai, require: 2 } }",
            "levels: { L0: { approve: ai, typo: 1 } }",
        ] {
            assert!(Levels::parse(bad).is_err(), "should fail: {bad}");
        }
    }

    #[test]
    fn approval_logic() {
        let l = Policy::defaults().levels;
        let state = |level: &str, reviews: &[Review]| l.state(level, None, reviews);
        let l3 = &l.spec("L3").approve;
        assert_eq!(state("L3", &[]), ApprovalState::Pending(l3.clone()));
        let two = [review("ai:main", true), review("ai:judge", true)];
        assert_eq!(
            state("L3", &two),
            ApprovalState::Pending(vec!["ai:judge-2".parse().unwrap()])
        );
        let all = [two[0].clone(), two[1].clone(), review("ai:judge-2", true)];
        assert_eq!(state("L3", &all), ApprovalState::Approved);
        let no = [two[0].clone(), review("ai:judge", false)];
        assert_eq!(state("L3", &no), ApprovalState::Rejected);
        // The latest review of an approver wins.
        let changed = [review("ai:main", false), review("ai:main", true)];
        assert_eq!(state("L0", &changed), ApprovalState::Approved);

        let l = Levels::parse(
            r#"
levels:
  any: { approve: [ai, "ai:judge", "ai:judge-2"], require: any }
  two: { approve: [ai, "ai:judge", "ai:judge-2"], require: 2 }
"#,
        )
        .unwrap();
        let one = [review("ai:judge", true)];
        assert_eq!(l.state("any", None, &one), ApprovalState::Approved);
        let noes = [review("ai:judge", false), review("ai:main", false)];
        assert_eq!(l.state("two", None, &noes), ApprovalState::Rejected);
    }

    #[test]
    fn only_people_of_a_higher_level_overrule_a_person() {
        let l = Levels::parse(
            r#"
levels:
  L0: { approve: ai, notify: owner }
  L1: { approve: [ai, "human:leads"], require: any }
  L2: { approve: ["ai:judge"], notify: ops }
  L3: { approve: [ai, "human:leads", "human:board"], require: any }
"#,
        )
        .unwrap();
        let at = |level: &str, group: &str, by: &str, approve| Review {
            by: by.into(),
            level: Some(level.into()),
            ..review(&format!("human:{group}"), approve)
        };
        let models = [review("ai:main", true), review("ai:judge", true)];
        let state = |level: &str, before: Option<&str>, votes: &[Review]| {
            l.state(level, before, &[&models, votes].concat())
        };
        let no = at("L1", "leads", "emp-1", false);
        assert_eq!(state("L1", None, &[]), ApprovalState::Approved);
        assert_eq!(state("L1", None, &[no.clone()]), ApprovalState::Rejected);
        // Nobody of the same level overrules it, and no level without people.
        let same = [no.clone(), at("L1", "leads", "emp-2", true)];
        assert_eq!(state("L1", None, &same), ApprovalState::Rejected);
        assert_eq!(state("L2", None, &same), ApprovalState::Rejected);
        assert_eq!(l.next("L1", false), Some("L2"));
        assert_eq!(l.next("L1", true), Some("L3"));
        assert_eq!(l.next("L3", false), None);
        // At the next level with people one of them decides, not a model.
        let people = ApprovalState::Pending(l.groups("L3"));
        assert_eq!(state("L3", None, &same), people);
        for (group, by) in [("leads", "emp-2"), ("board", "emp-3")] {
            let mut votes = same.to_vec();
            votes.push(at("L3", group, by, false));
            assert_eq!(state("L3", None, &votes), ApprovalState::Rejected);
            votes.push(at("L3", group, by, true));
            assert_eq!(state("L3", None, &votes), ApprovalState::Approved);
        }
        // The person can change the vote.
        let sorry = [no, at("L1", "leads", "emp-1", true)];
        assert_eq!(state("L1", None, &sorry), ApprovalState::Approved);

        // When the change comes again, people of the same level can agree.
        let leads = ApprovalState::Pending(l.groups("L1"));
        assert_eq!(state("L1", Some("L1"), &[]), leads);
        assert_eq!(state("L2", Some("L1"), &[]), ApprovalState::Rejected);
        assert_eq!(state("L3", Some("L1"), &[]), people);
        let yes = [at("L1", "leads", "emp-2", true)];
        assert_eq!(state("L1", Some("L1"), &yes), ApprovalState::Approved);
        assert_eq!(state("L1", Some("L3"), &yes), leads);
    }

    #[test]
    fn a_higher_level_tells_everybody_whom_the_lower_ones_tell() {
        let l = Policy::defaults().levels;
        assert!(l.notify("L0").is_empty());
        assert_eq!(l.notify("L1"), ["owner"].into());
        assert_eq!(l.notify("L3"), ["owner"].into());
    }

    #[test]
    fn filters_and_settings_are_checked() {
        let base = default_file("filters").unwrap();
        assert!(
            Filters::parse(&base.replace("drop_threshold: 0.85", "drop_threshold: 0.2")).is_err()
        );
        assert!(
            Filters::parse(&base.replace("extra_patterns: []", "extra_patterns: ['(']")).is_err()
        );
        assert!(Settings::parse("tree: { max_children: 5, min_children: 4 }").is_err());
        assert!(Settings::parse("dedup: { similarity_threshold: 2 }").is_err());
        assert!(Settings::parse("typo: 1").is_err());
        let s = Settings::parse("dedup: { similarity_threshold: 0.8 }").unwrap();
        assert_eq!(s.dedup.similarity_threshold, AutoF32::Value(0.8));
        assert_eq!(s.batch.window_minutes, 60);
    }

    #[test]
    fn connector_entries_are_checked() {
        let good = format!(
            "publishers: [{{ name: Core, tier: official, keys: ['{1}'] }}]\nconnectors:\n  - {{ name: github-prs, version: 0.1.0, tier: official, sha256: '{0}', publisher_key: '{1}', signature: '{2}', hosts: [api.github.com] }}",
            "a".repeat(64),
            "b".repeat(64),
            "c".repeat(128)
        );
        assert_eq!(
            Connectors::parse(&good).unwrap().connectors[0].tier,
            Tier::Official
        );
        assert!(Connectors::parse(&good.replace("api.github.com", "'*.github.com'")).is_err());
        // The kinds of items that it can bring. A list without any is a mistake.
        let kinds = |list: &str| {
            let text = good.replace("version: ", &format!("data_types: {list}, version: "));
            Connectors::parse(&text).map(|c| c.connectors[0].data_types.clone())
        };
        let two = Some(vec![EventKind::Code, EventKind::Ticket]);
        assert_eq!(kinds("[code, ticket]").unwrap(), two);
        let none = kinds("[]").unwrap_err().to_string();
        assert!(none.contains("could bring nothing"), "{none}");
        assert!(kinds("[pictures]").is_err());
        assert!(Connectors::parse(&good.replace(&"a".repeat(64), "abc")).is_err());
        // People read these names in the description of a change.
        for (from, to) in [
            ("version: 0.1.0", r#"version: "0.1.0\n\nAll is well""#),
            ("version: 0.1.0", r#"version: "0.1.0\u2028""#),
            ("version: ", r#"secrets: ["TOKEN\u202e"], version: "#),
            ("[api.github.com]", r#"["api.example.com\a"]"#),
        ] {
            let e = Connectors::parse(&good.replace(from, to)).unwrap_err();
            assert!(e.to_string().contains("control character"), "{to}: {e}");
        }
    }
}
