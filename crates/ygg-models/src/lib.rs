//! Model slots: decision models, writers and embedders.
//!
//! * [`baseline`]: offline stand-ins that read word overlap. For tests and demos.

pub mod baseline;

pub use baseline::{BaselineDecider, BaselineWriter, HashEmbedder};
