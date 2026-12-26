//! Content stores.
//!
//! * [`MemoryStore`]: RAM plus an optional snapshot file. For tests and dev mode.
//! * [`PgStore`]: PostgreSQL with pgvector. For real work.

pub mod memory;
pub mod postgres;
#[doc(hidden)]
pub mod testkit;

use std::collections::BTreeSet;

pub use memory::MemoryStore;
pub use postgres::{PgConfig, PgStore, WordSearch};

/// Does a held item or a record, which has the names `of`, have one of `names`?
fn has_one(of: &BTreeSet<String>, names: &[String]) -> bool {
    names.iter().any(|name| of.contains(name))
}
