//! Yggdrasil connectors.
//!
//! A connector reads a source system and gives events in one shape. This
//! crate runs third-party connectors as WebAssembly components in a sandbox:
//!
//! - [`package`]: the package file (a component with its manifest inside),
//!   the sha256 pin and the publisher signature.
//! - [`sandbox`]: wasmtime with a deny-all WASI context; `http-fetch` to
//!   granted hosts is the only way out.
//! - [`runner`]: loads the allowed connectors, polls them and submits their
//!   events.
//! - [`webhook`]: the HTTP route that hands webhook calls to a connector.
//! - [`ingest`]: the one way in for the events of every connector kind.
//!
//! In-house and legacy systems need no connector:
//!
//! - [`receiver`]: the signed webhook `POST /ingest/{source}`.
//! - [`folder`]: folders where files are dropped (JSON, YAML, e-mail, text).
//! - [`standard`]: reads the standard event format for both.
//!
//! Services that have an MCP server need no connector either:
//!
//! - [`mcp`]: calls one tool of the server every few minutes.
//!
//! [`config`] has the one config type for all of this, and [`start`] runs it.
//!
//! The contract for connector authors is the WIT package in `wit/`.

pub mod config;
pub mod email;
mod failing;
pub mod fetch;
pub mod folder;
pub mod ingest;
pub mod limits;
pub mod mcp;
pub mod package;
pub mod receiver;
pub mod record;
pub mod runner;
pub mod sandbox;
pub mod secrets;
pub mod standard;
pub mod webhook;

pub use config::{Connect, ConnectConfig, Running, start};
pub use failing::Failing;
pub use folder::{DropFolder, Folder, FolderReport};
pub use ingest::{Ingest, People, Submitted};
pub use limits::Limits;
pub use mcp::{McpReader, McpReport, McpSource};
pub use package::{KeyPair, Manifest, Verified};
pub use receiver::{Receiver, WebhookSource};
pub use record::SourceState;
pub use runner::{ConnectorState, PollReport, RunState, Runner, RunnerConfig};
pub use sandbox::{
    Batch, Grant, RawEvent, Redactor, Sandbox, SandboxConfig, WebhookCall, WebhookReply,
};
pub use secrets::{DirSecrets, EnvSecrets, SecretSource};
