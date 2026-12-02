use kdb_wire::{Hash, WireError};

/// A server's typed refusal (go/kdb/wire/error_code.go): what tells a caller whether, and when,
/// to retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    /// Overloaded: retry after `retry_after_ms`.
    Busy,
    /// The server is shutting down or cannot take new work: reconnect, then retry.
    Unavailable,
    /// The caller's deadline passed before the operation ran: retry with a longer one.
    DeadlineExceeded,
    /// Larger than the server will ever admit: resubmit smaller.
    ResourceExhausted,
    /// An optimistic-concurrency conflict.
    Conflict,
    /// The transaction is invalid: never retry it unmodified.
    SchemaViolation,
    /// A unique field's value is already taken by another document.
    UniqueViolation,
    /// RBAC denied the operation.
    Unauthorized,
    /// The server has nothing configured to serve the request.
    Unsupported,
    /// A frame named a namespace this connection does not serve.
    NamespaceMismatch,
    /// Data does not verify against its hash: this node's copy is damaged.
    Integrity,
    /// The namespace is single-home and this node is not its home (the message names it).
    NotHome,
    /// A peer-sync push named a parent behind the receiver's snapshot root.
    ShallowBoundary,
    /// What the request names does not exist.
    NotFound,
    /// Unclassified.
    Internal,
    /// A document value over the namespace's cap, or a namespace that takes none.
    ValueTooLarge,
    /// The request names a namespace the server does not hold (a read never creates one).
    NamespaceNotFound,
    /// A code this client does not know yet.
    Other(String),
}

impl ErrorCode {
    /// The code a server sent (`"BUSY"`, ...); unknown codes are kept as [`ErrorCode::Other`].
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

/// Everything a [`crate::Client`] call can fail with. No variant carries a document value or a
/// token: `Debug` and `Display` are safe to log.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The transport failed (dial, TLS handshake, read or write).
    #[error("kdb: connection: {0}")]
    Io(#[from] std::io::Error),
    /// A frame would not encode or decode.
    #[error(transparent)]
    Wire(#[from] WireError),
    /// The server refused the handshake: a bad token or certificate, or no grant.
    #[error("kdb: handshake rejected: {0}")]
    Rejected(String),
    /// The server refused the request; `code` says whether and when to retry.
    #[error("kdb: {message} ({code:?})")]
    Server {
        /// The typed reason; None from a server that sent none.
        code: Option<ErrorCode>,
        /// The server's message.
        message: String,
        /// How long to wait before retrying, when the server said.
        retry_after_ms: Option<i64>,
    },
    /// A conditional write's assertion did not hold. `actual_hash` is the stored document's
    /// content hash (None: absent) - read it again before retrying.
    #[error("kdb: precondition failed for {doc_id}")]
    PreconditionFailed {
        /// The document whose precondition failed.
        doc_id: String,
        /// Its content hash now; None when it is absent.
        actual_hash: Option<Hash>,
        /// How long to wait before retrying, when the server said.
        retry_after_ms: Option<i64>,
    },
    /// Another writer committed against the same base first: re-read, recompute, retry.
    #[error("kdb: write conflict")]
    Conflict {
        /// The documents in conflict.
        doc_ids: Vec<String>,
        /// How long to wait before retrying, when the server said.
        retry_after_ms: Option<i64>,
    },
    /// The connection cannot do this: the server did not agree a wire feature it needs.
    #[error("kdb: unsupported: {0}")]
    Unsupported(String),
    /// No answer within the request timeout. A write may still have committed.
    #[error("kdb: request timed out")]
    Timeout,
    /// The connection was closed before the request was sent: it never reached the server.
    #[error("kdb: connection closed")]
    Closed,
    /// The server answered with something this client did not expect, or the connection was lost
    /// with the request in flight (`connection lost: ...`).
    #[error("kdb: protocol: {0}")]
    Protocol(String),
    /// The caller's input is not usable (an address, TLS settings).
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

/// A [`crate::Client`] call's result.
pub type Result<T> = std::result::Result<T, Error>;
