//! Yggdrasil core: the domain model, the policy, the tree math and the slot
//! traits. This crate has no I/O. Every other crate builds on it.

pub mod card;
pub mod env;
pub mod error;
pub mod event;
pub mod ids;
pub mod math;
pub mod policy;
pub mod ports;
pub mod publishers;
pub mod repo;
pub mod rules;
pub mod scan;
pub mod text;
pub mod tree;
pub mod yaml;

pub use card::{
    CardContent, CardKind, CardRecord, CardStatus, CardVersion, Draft, DraftStatus, Pointer,
    VersionState,
};
pub use error::{Error, Result};
pub use event::{Event, EventKind, HintAction, Hints, Link};
pub use ids::{CardId, ContentHash, NodeId};
pub use policy::Policy;
pub use tree::{NodeMeta, Tree};
