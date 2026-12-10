//! Content stores.
//!
//! * [`MemoryStore`]: RAM plus an optional snapshot file. For tests and dev mode.
//! * `PgStore` (feature `postgres`): PostgreSQL with pgvector. For real work.

pub mod memory;
#[doc(hidden)]
pub mod testkit;

pub use memory::MemoryStore;
