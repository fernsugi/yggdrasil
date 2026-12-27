//! The Yggdrasil engine: the write path (pipeline), the merge bot, the read
//! path (find), upkeep jobs and admin operations. It talks to the outside
//! world only through the slot traits of `ygg-core`.

pub mod actor;
pub mod admin;
mod again;
mod ask;
mod asked;
mod astray;
mod checked;
mod cost;
mod describe;
mod drafts;
pub mod engine;
mod facts;
pub mod find;
mod fit;
mod keep;
mod left;
mod off_record;
mod opening;
mod people;
pub mod pipeline;
mod quarantine;
mod relate;
pub mod review;
mod turn;
pub mod upkeep;
mod vectors;
mod votes;
pub mod walk;

pub use actor::{Actor, Scope};
pub use admin::{Health, PUBLIC_REPOSITORY, PolicyFile, ReviewQueue};
pub use cost::{Cost, DayCost, KEEP_DAYS, ModelCost, Price, Prices};
pub use drafts::{Draft, DraftCard};
pub use engine::{CONNECTOR_STATE, Engine, Models, Reviewer, default_seed};
pub use find::{Browse, FindOptions, FindResult, Found, Part};
pub use people::check_person;
pub use pipeline::PipelineReport;
pub use review::ReviewReport;
pub use upkeep::{RedTeamReport, UpkeepReport};
pub use vectors::ReembedReport;
