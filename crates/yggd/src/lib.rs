//! Yggdrasil server and command line.
//!
//! The binary (`src/main.rs`) only parses the command line. Everything else
//! is here, so that tests can start the whole system in one process.
//!
//! * [`cli`]: the command line.
//! * [`config`]: the deployment config and its start-up checks.
//! * [`slots`]: builds the store, queue, forge, models and notifier.
//! * [`workers`]: the scheduler of the background passes.
//! * [`notify`]: the webhook notifier.
//! * [`run`]: the entry points (dev, serve, stdio, job, init, check).
//! * [`ask`]: asks a decision model labelled cases, to measure it.
//! * [`connector`]: makes, signs and checks packages of WASM connectors.

pub mod ask;
pub mod cli;
pub mod config;
pub mod connector;
pub mod notify;
pub mod run;
pub mod slots;
pub mod workers;

pub use config::{Config, Mode};
pub use run::{Job, Running, WhenEmpty};
