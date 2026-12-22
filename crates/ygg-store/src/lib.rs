//! Content stores.
//!
//! * [`MemoryStore`]: RAM plus an optional snapshot file. For tests and dev mode.
//! * [`PgStore`]: PostgreSQL with pgvector. For real work.

pub mod memory;
pub mod postgres;
#[doc(hidden)]
pub mod testkit;

pub use memory::MemoryStore;
pub use postgres::{PgConfig, PgStore, WordSearch};
