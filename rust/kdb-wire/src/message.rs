//! The client's message set, as go/kdb/wire defines it. Field numbers are the protocol: never
//! renumber one (go/kdb/wire/binary_messages.go, document_batch_ops.go).
//!
//! Each struct mirrors the Go message of the same name field for field, and the Go side documents
//! what each field means; the fields here carry docs only where Rust adds something.
#![allow(missing_docs)]

use crate::types::{Hash, SecretBytes, SecretString, Uuid};

/// Message type codes (go/kdb/wire/types.go).
pub mod code {
    pub const HANDSHAKE: u16 = 0x01;
    pub const CONFLICT_REPORT: u16 = 0x07;
    pub const SESSION_BEGIN: u16 = 0x0E;
    pub const SQL_RESULT: u16 = 0x10;
    pub const TX_COMMIT: u16 = 0x11;
    pub const TX_ROLLBACK: u16 = 0x12;
    pub const SESSION_BEGIN_ACK: u16 = 0x13;
    pub const DOCUMENT_GET: u16 = 0x14;
    pub const DOCUMENT_GET_RESULT: u16 = 0x15;
    pub const UPSERT: u16 = 0x16;
    pub const UPSERT_RESULT: u16 = 0x17;
    pub const DOCUMENT_GET_BATCH: u16 = 0x58;
    pub const DOCUMENT_GET_BATCH_RESULT: u16 = 0x59;
}

/// A frame's header: its message type, protocol version and correlation id. The length is the
/// codec's business.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// The message type ([`code`]).
    pub message_type: u16,
    /// The protocol version ([`crate::PROTOCOL_VERSION`]).
    pub protocol_version: i16,
    /// Matches a reply to its request.
    pub correlation_id: i32,
}

impl Header {
    /// A header for `message_type` at this crate's protocol version.
    pub fn new(message_type: u16, correlation_id: i32) -> Header {
        Header {
            message_type,
            protocol_version: crate::PROTOCOL_VERSION,
            correlation_id,
        }
    }
}

/// The client half of the handshake (always the JSON envelope).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Handshake {
    pub node_id: String,
    pub namespaces: Vec<String>,
    pub max_frame_bytes: i64,
    pub token: Option<SecretString>,
    pub wire_features: Vec<String>,
}

/// The server's answer to the handshake: accepted or not, and the wire features agreed.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct HandshakeAck {
    pub accepted: bool,
    pub negotiated_encoding: String,
    pub protocol_version: i64,
    pub rejection_reason: Option<String>,
    pub server_version: String,
    pub wire_features: Vec<String>,
}

/// Opens a session on a namespace (SESSION_BEGIN).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionBegin {
    pub namespace: String,
    pub session_id: Option<String>,
    pub read_consistency: String,
    pub base_version_hex: Option<String>,
}

/// The opened session's id and the namespace's head; an empty id is a refusal.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionBeginAck {
    pub namespace: String,
    pub session_id: String,
    pub head_hex: String,
    pub read_consistency: String,
    pub error: Option<String>,
}

/// One write's document value, carried raw beside its transaction (doc-values, binary only).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct TxOpValue {
    pub op_index: i64,
    pub value: SecretBytes,
}

/// Commits a transaction on a session (TX_COMMIT).
#[derive(Clone, PartialEq, Default)]
pub struct TxCommit {
    pub namespace: String,
    pub session_id: String,
    /// The transaction's JSON (transaction.rs). Over the JSON envelope it carries document values
    /// inline, so `Debug` shows only its length.
    pub transaction_bytes: Vec<u8>,
    pub op_values: Vec<TxOpValue>,
}

impl std::fmt::Debug for TxCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxCommit")
            .field("namespace", &self.namespace)
            .field("session_id", &self.session_id)
            .field(
                "transaction_bytes",
                &format_args!("{} bytes", self.transaction_bytes.len()),
            )
            .field("op_values", &self.op_values)
            .finish()
    }
}

/// Discards the session's pending transaction (TX_ROLLBACK).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct TxRollback {
    pub namespace: String,
    pub session_id: String,
}

/// A SQL_RESULT: what a TX_COMMIT is answered with on success (and on most refusals).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct SqlResult {
    pub namespace: String,
    pub session_id: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub rows_affected: i64,
    pub resolved_commit_hex: String,
    pub read_only: bool,
    pub error: Option<String>,
    pub generated_ids: Vec<String>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
    pub continuation_token: String,
}

/// A commit refused for a conflict or a failed precondition; the report is JSON.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct ConflictReport {
    pub namespace: String,
    /// The conflict report's JSON.
    pub report_bytes: Vec<u8>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
}

/// Reads one document (DOCUMENT_GET).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGet {
    pub namespace: String,
    pub doc_id: String,
    pub min_commit: String,
}

/// One document's JSON and value, or None for no document, or an error.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetResult {
    pub namespace: String,
    pub doc_id: String,
    /// None when the document does not exist at `commit_hex`.
    pub json: Option<String>,
    pub value: Option<SecretBytes>,
    pub commit_hex: String,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
}

/// Writes one document unconditionally, its JSON merged over what is stored (UPSERT).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Upsert {
    pub namespace: String,
    pub doc_id: String,
    pub json: String,
    pub session_id: String,
    pub value: Option<SecretBytes>,
    /// "" keeps the stored value, "set" replaces it with `value`, "clear" removes it.
    pub value_mode: String,
}

/// The commit an upsert landed in, or an error.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct UpsertResult {
    pub namespace: String,
    pub commit_hex: String,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
}

/// Reads up to 256 documents at one commit (DOCUMENT_GET_BATCH, doc-get-batch).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetBatch {
    pub namespace: String,
    pub ids: Vec<Uuid>,
    pub min_commit: String,
    pub hashes_only: bool,
}

/// One id's answer in a batch read.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetBatchEntry {
    pub id: Uuid,
    pub present: bool,
    pub content_hash: Hash,
    pub json: String,
    pub value: Option<SecretBytes>,
}

/// A batch read's entries, in request order, and the commit they were read at.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetBatchResult {
    pub namespace: String,
    pub commit_hex: String,
    pub entries: Vec<DocumentGetBatchEntry>,
    pub error: String,
    pub error_code: String,
    pub retry_after_ms: i64,
}

/// Every message this client sends or understands.
#[derive(Clone, Debug, PartialEq)]
pub enum Body {
    Handshake(Handshake),
    HandshakeAck(HandshakeAck),
    SessionBegin(SessionBegin),
    SessionBeginAck(SessionBeginAck),
    TxCommit(TxCommit),
    TxRollback(TxRollback),
    SqlResult(SqlResult),
    ConflictReport(ConflictReport),
    DocumentGet(DocumentGet),
    DocumentGetResult(DocumentGetResult),
    Upsert(Upsert),
    UpsertResult(UpsertResult),
    DocumentGetBatch(DocumentGetBatch),
    DocumentGetBatchResult(DocumentGetBatchResult),
}

/// A whole message: header and body.
#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    pub header: Header,
    pub body: Body,
}
