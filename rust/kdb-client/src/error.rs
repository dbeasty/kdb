use kdb_wire::{Hash, WireError};

/// A server's typed refusal (go/kdb/wire/error_code.go): what tells a caller whether, and when,
/// to retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    /// Overloaded: retry after `retry_after_ms`.
    Busy,
    Unavailable,
    DeadlineExceeded,
    /// Larger than the server will ever admit: resubmit smaller.
    ResourceExhausted,
    Conflict,
    SchemaViolation,
    UniqueViolation,
    Unauthorized,
    Unsupported,
    NamespaceMismatch,
    Integrity,
    NotHome,
    ShallowBoundary,
    NotFound,
    Internal,
    /// A document value over the namespace's cap, or a namespace that takes none.
    ValueTooLarge,
    /// The request names a namespace the server does not hold (a read never creates one).
    NamespaceNotFound,
    /// A code this client does not know yet.
    Other(String),
}

impl ErrorCode {
    pub fn parse(s: &str) -> ErrorCode {
        match s {
            "BUSY" => ErrorCode::Busy,
            "UNAVAILABLE" => ErrorCode::Unavailable,
            "DEADLINE_EXCEEDED" => ErrorCode::DeadlineExceeded,
            "RESOURCE_EXHAUSTED" => ErrorCode::ResourceExhausted,
            "CONFLICT" => ErrorCode::Conflict,
            "SCHEMA_VIOLATION" => ErrorCode::SchemaViolation,
            "UNIQUE_VIOLATION" => ErrorCode::UniqueViolation,
            "UNAUTHORIZED" => ErrorCode::Unauthorized,
            "UNSUPPORTED" => ErrorCode::Unsupported,
            "NAMESPACE_MISMATCH" => ErrorCode::NamespaceMismatch,
            "INTEGRITY" => ErrorCode::Integrity,
            "NOT_HOME" => ErrorCode::NotHome,
            "SHALLOW_BOUNDARY" => ErrorCode::ShallowBoundary,
            "NOT_FOUND" => ErrorCode::NotFound,
            "INTERNAL" => ErrorCode::Internal,
            "VALUE_TOO_LARGE" => ErrorCode::ValueTooLarge,
            "NAMESPACE_NOT_FOUND" => ErrorCode::NamespaceNotFound,
            other => ErrorCode::Other(other.to_owned()),
        }
    }

    /// Whether the same request may succeed later without changing it.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            ErrorCode::Busy | ErrorCode::Unavailable | ErrorCode::DeadlineExceeded
        )
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("kdb: connection: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("kdb: handshake rejected: {0}")]
    Rejected(String),
    /// The server refused the request; `code` says whether and when to retry.
    #[error("kdb: {message} ({code:?})")]
    Server {
        code: Option<ErrorCode>,
        message: String,
        retry_after_ms: Option<i64>,
    },
    /// A conditional write's assertion did not hold. `actual_hash` is the stored document's
    /// content hash (None: absent) - read it again before retrying.
    #[error("kdb: precondition failed for {doc_id}")]
    PreconditionFailed {
        doc_id: String,
        actual_hash: Option<Hash>,
        retry_after_ms: Option<i64>,
    },
    /// Another writer committed against the same base first: re-read, recompute, retry.
    #[error("kdb: write conflict")]
    Conflict {
        doc_ids: Vec<String>,
        retry_after_ms: Option<i64>,
    },
    #[error("kdb: unsupported: {0}")]
    Unsupported(String),
    #[error("kdb: request timed out")]
    Timeout,
    #[error("kdb: connection closed")]
    Closed,
    #[error("kdb: protocol: {0}")]
    Protocol(String),
    #[error("kdb: {0}")]
    Invalid(String),
}

impl Error {
    pub(crate) fn server(message: &str, code: Option<&str>, retry_after_ms: Option<i64>) -> Error {
        Error::Server {
            code: code.map(ErrorCode::parse),
            message: message.to_owned(),
            retry_after_ms,
        }
    }

    /// The server's retry hint, when it gave one.
    pub fn retry_after_ms(&self) -> Option<i64> {
        match self {
            Error::Server { retry_after_ms, .. }
            | Error::PreconditionFailed { retry_after_ms, .. }
            | Error::Conflict { retry_after_ms, .. } => *retry_after_ms,
            _ => None,
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;
