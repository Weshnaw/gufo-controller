//! Crate-wide error type.
//!
//! Minor failures are logged and degraded at the call site; this enum is the
//! propagation vehicle for anything genuinely unrecoverable.

use derive_more::{Display, Error, From};

/// Aggregate error type for the gufo controller.
#[derive(Display, Error, Debug, From)]
pub enum GufoError {
    /// A Kubernetes API interaction failed.
    #[display("kubernetes error: {_0}")]
    Kube(#[error(source)] kube::Error),

    /// An outbound HTTP request (Prometheus, backend serve) failed.
    #[display("http error: {_0}")]
    Http(#[error(source)] reqwest::Error),

    /// Serialization or deserialization failed.
    #[display("serialization error: {_0}")]
    SerdeJson(#[error(source)] serde_json::Error),

    /// Server binding or startup failed.
    #[display("server error: {_0}")]
    Io(#[error(source)] std::io::Error),

    /// A configuration value is missing or invalid.
    #[display("configuration error: {}", _0)]
    Config(#[error(ignore)] String),
}

/// Result alias used across the crate.
pub type GufoResult<T> = Result<T, GufoError>;
