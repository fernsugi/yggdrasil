//! Durable queues with at-least-once delivery.
//!
//! * [`EmbeddedQueue`]: a log file in one process. For tests and dev mode.
//! * `NatsQueue` (feature `nats`): NATS JetStream. For real work.

pub mod embedded;
#[doc(hidden)]
pub mod testkit;

pub use embedded::EmbeddedQueue;
