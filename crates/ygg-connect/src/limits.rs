//! Limits for one call into a connector.

use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Limits for one call (`poll` or `webhook`) into a connector. The defaults
/// are safe for common connectors; the operator can change them in the
/// deployment config.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// WebAssembly fuel (about one unit per instruction). A call that uses
    /// it all stops.
    pub fuel: u64,
    /// Wall-clock time for the whole call, host requests included.
    #[serde(with = "secs")]
    pub timeout: Duration,
    /// Linear memory of the connector, in bytes, all memories together.
    pub memory_bytes: usize,
    /// Events in one batch or webhook reply.
    pub max_events: usize,
    /// Bytes of one event: content, title and all other text together.
    pub max_event_bytes: usize,
    /// Bytes of one HTTP response body that the connector reads.
    pub max_response_bytes: usize,
    /// Bytes of one HTTP request body that the connector sends.
    pub max_request_bytes: usize,
    /// HTTP requests in one call.
    pub max_requests: u32,
    /// Wall-clock time for one HTTP request.
    #[serde(with = "secs")]
    pub request_timeout: Duration,
    /// Log lines in one call. Later lines are dropped.
    pub max_log_lines: u32,
    /// Bytes of one log line. Longer lines are cut.
    pub max_log_bytes: usize,
    /// Bytes kept from the connector's stdout and from its stderr.
    pub max_stdio_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            fuel: 20_000_000_000,
            timeout: Duration::from_secs(120),
            memory_bytes: 256 * 1024 * 1024,
            max_events: 1000,
            max_event_bytes: ygg_core::event::MAX_EVENT_BYTES,
            max_response_bytes: 16 * 1024 * 1024,
            max_request_bytes: 1024 * 1024,
            max_requests: 200,
            request_timeout: Duration::from_secs(30),
            max_log_lines: 200,
            max_log_bytes: 2000,
            max_stdio_bytes: 64 * 1024,
        }
    }
}

/// Durations as seconds in config files.
pub(crate) mod secs {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_f64(d.as_secs_f64())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let v = f64::deserialize(d)?;
        if !v.is_finite() || v <= 0.0 || v > 86_400.0 {
            return Err(serde::de::Error::custom(
                "a duration must be more than 0 and at most 86400 seconds",
            ));
        }
        Ok(Duration::from_secs_f64(v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_partial_config_and_keeps_defaults() {
        let l: Limits = serde_json::from_str(r#"{"fuel": 5, "timeout": 1.5}"#).unwrap();
        assert_eq!(l.fuel, 5);
        assert_eq!(l.timeout, Duration::from_millis(1500));
        assert_eq!(l.max_events, Limits::default().max_events);
        assert!(serde_json::from_str::<Limits>(r#"{"timeout": 0}"#).is_err());
        assert!(serde_json::from_str::<Limits>(r#"{"fuell": 1}"#).is_err());
    }
}
