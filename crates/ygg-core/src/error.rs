//! One error type for all crates.

use std::time::Duration;

/// Result alias used across Yggdrasil.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Error kinds. Adapters map their native errors into these.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The thing does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// The input is wrong. The caller can fix it.
    #[error("invalid: {0}")]
    Invalid(String),
    /// The state changed under us (for example, the main branch moved).
    #[error("conflict: {0}")]
    Conflict(String),
    /// The caller is not allowed to do this.
    #[error("denied: {0}")]
    Denied(String),
    /// The caller made too many requests.
    #[error("rate limited, retry after {retry_after:?}")]
    RateLimited {
        /// How long to wait.
        retry_after: Duration,
    },
    /// A switch (for example the emergency stop) blocks this action.
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// A remote system failed (database, queue, forge, model).
    #[error("external: {0}")]
    External(String),
    /// A bug or a broken invariant.
    #[error("internal: {0}")]
    Internal(String),
}

impl Error {
    /// Shorthand for [`Error::Invalid`].
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }
    /// Shorthand for [`Error::External`].
    pub fn external(msg: impl std::fmt::Display) -> Self {
        Self::External(msg.to_string())
    }
    /// Shorthand for [`Error::Internal`].
    pub fn internal(msg: impl std::fmt::Display) -> Self {
        Self::Internal(msg.to_string())
    }
    /// Shorthand for [`Error::NotFound`].
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }
    /// True when a retry can help (remote failure or state conflict).
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::External(_) | Self::Conflict(_) | Self::RateLimited { .. }
        )
    }
    /// The text without the kind, to show next to [`Error::code`].
    pub fn message(&self) -> String {
        match self {
            Self::NotFound(m)
            | Self::Invalid(m)
            | Self::Conflict(m)
            | Self::Denied(m)
            | Self::Unavailable(m)
            | Self::External(m)
            | Self::Internal(m) => m.clone(),
            Self::RateLimited { retry_after } => format!("retry after {retry_after:?}"),
        }
    }
    /// A short stable code, used in audit entries and tool errors.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::Invalid(_) => "invalid",
            Self::Conflict(_) => "conflict",
            Self::Denied(_) => "denied",
            Self::RateLimited { .. } => "rate_limited",
            Self::Unavailable(_) => "unavailable",
            Self::External(_) => "external",
            Self::Internal(_) => "internal",
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Invalid(format!("json: {e}"))
    }
}

impl From<serde_yaml_ng::Error> for Error {
    fn from(e: serde_yaml_ng::Error) -> Self {
        Self::Invalid(format!("yaml: {e}"))
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::External(format!("io: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_does_not_repeat_the_kind() {
        let e = Error::not_found("card dc-1");
        assert_eq!(e.to_string(), "not found: card dc-1");
        assert_eq!((e.code(), e.message().as_str()), ("not_found", "card dc-1"));
        let e = Error::RateLimited {
            retry_after: Duration::from_secs(3),
        };
        assert_eq!(e.message(), "retry after 3s");
    }
}
