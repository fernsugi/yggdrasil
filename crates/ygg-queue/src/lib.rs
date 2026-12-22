//! Durable queues with at-least-once delivery.
//!
//! * [`EmbeddedQueue`]: a log file in one process. For tests and dev mode.
//! * [`NatsQueue`]: NATS JetStream. For real work.

pub mod embedded;
pub mod nats;
#[doc(hidden)]
pub mod testkit;

pub use embedded::EmbeddedQueue;
pub use nats::{NatsConfig, NatsQueue};
