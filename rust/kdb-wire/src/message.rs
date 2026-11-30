//! The client's message set, as go/kdb/wire defines it. Field numbers are the protocol: never
//! renumber one (go/kdb/wire/binary_messages.go, document_batch_ops.go).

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
    pub message_type: u16,
    pub protocol_version: i16,
    pub correlation_id: i32,
}

impl Header {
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

#[derive(Clone, Debug, PartialEq, Default)]
pub struct HandshakeAck {
    pub accepted: bool,
    pub negotiated_encoding: String,
    pub protocol_version: i64,
    pub rejection_reason: Option<String>,
    pub server_version: String,
    pub wire_features: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionBegin {
    pub namespace: String,
    pub session_id: Option<String>,
    pub read_consistency: String,
    pub base_version_hex: Option<String>,
}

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

#[derive(Clone, Debug, PartialEq, Default)]
pub struct TxCommit {
    pub namespace: String,
    pub session_id: String,
    /// The transaction's JSON (transaction.rs).
    pub transaction_bytes: Vec<u8>,
    pub op_values: Vec<TxOpValue>,
}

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

#[derive(Clone, Debug, PartialEq, Default)]
pub struct ConflictReport {
    pub namespace: String,
    /// The conflict report's JSON.
    pub report_bytes: Vec<u8>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGet {
    pub namespace: String,
    pub doc_id: String,
    pub min_commit: String,
}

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

#[derive(Clone, Debug, PartialEq, Default)]
pub struct UpsertResult {
    pub namespace: String,
    pub commit_hex: String,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub retry_after_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetBatch {
    pub namespace: String,
    pub ids: Vec<Uuid>,
    pub min_commit: String,
    pub hashes_only: bool,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct DocumentGetBatchEntry {
    pub id: Uuid,
    pub present: bool,
    pub content_hash: Hash,
    pub json: String,
    pub value: Option<SecretBytes>,
}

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
