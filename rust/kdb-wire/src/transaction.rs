//! The transaction a client commits (TX_COMMIT's `transactionBytes`): JSON, key for key as
//! go/kdb/wire/transaction_codec.go writes it, so the bytes this produces are the bytes Go would.
//! Keys that Go omits when empty are omitted here too - an older server sees exactly what it
//! always saw.

use base64::Engine as _;
use serde::ser::{SerializeMap, Serializer};
use serde::Serialize;

use crate::types::{Hash, SecretBytes, Uuid};
use crate::WireError;

/// What a write does to its document's value. Keep is what every write that predates values asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ValueMode {
    /// The document's value stays as it is.
    #[default]
    Keep,
    /// The write's value becomes the document's, whole.
    Set,
    /// The document's value is removed.
    Clear,
}

impl ValueMode {
    /// The transaction JSON's `valueMode`: "" (omitted), "set" or "clear".
    pub fn as_wire(&self) -> &'static str {
        match self {
            ValueMode::Keep => "",
            ValueMode::Set => "set",
            ValueMode::Clear => "clear",
        }
    }
}

/// One operation of a transaction.
#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    /// Writes `patch` at `doc_id`: merged over the stored JSON, or, with `replace`, the whole
    /// JSON. `value` with `value_mode` Set replaces the document's value.
    Write {
        /// The document written.
        doc_id: Uuid,
        /// The JSON object written.
        patch: String,
        /// `patch` replaces the stored JSON instead of merging over it.
        replace: bool,
        /// The value, with `value_mode` Set.
        value: Option<SecretBytes>,
        /// What happens to the document's value.
        value_mode: ValueMode,
    },
    /// Deletes the document at `doc_id`.
    Delete {
        /// The document deleted.
        doc_id: Uuid,
    },
}

/// What a precondition asserts about its operation's document when the transaction lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreconditionKind {
    /// The document does not exist.
    ExpectAbsent,
    /// Some version of the document exists.
    ExpectPresent,
    /// The document's content hash (JSON and value) is this one.
    ExpectContentHash(Hash),
}

/// An assertion the transaction commits only if it holds: all of them, or nothing commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Precondition {
    /// The index, in [`Transaction::operations`], of the operation whose document it is about.
    pub op_index: usize,
    /// What it asserts.
    pub kind: PreconditionKind,
}

/// A transaction a client commits (TX_COMMIT).
#[derive(Clone, Debug, PartialEq)]
pub struct Transaction {
    /// The transaction's id, chosen by the client.
    pub id: Uuid,
    /// The commit this transaction is anchored on; a zero hash anchors it on head.
    pub base_version: Hash,
    /// When the client made it, in microseconds since the Unix epoch.
    pub timestamp_micros: i64,
    /// The client's author id.
    pub author_node_id: Uuid,
    /// What it does, in order.
    pub operations: Vec<Op>,
    /// What must hold for it to commit.
    pub preconditions: Vec<Precondition>,
}

struct OpJson<'a> {
    op: &'a Op,
    /// The write's value goes in the JSON (base64) rather than beside it, raw.
    inline_value: bool,
}

impl Serialize for OpJson<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut m = s.serialize_map(None)?;
        match self.op {
            Op::Write {
                doc_id,
                patch,
                replace,
                value,
                value_mode,
            } => {
                m.serialize_entry("kind", "write")?;
                m.serialize_entry("docId", &doc_id.to_string())?;
                m.serialize_entry("patch", patch)?;
                if *replace {
                    m.serialize_entry("replace", &true)?;
                }
                if self.inline_value {
                    if let Some(v) = value.as_ref().filter(|v| !v.is_empty()) {
                        m.serialize_entry(
                            "value",
                            &base64::engine::general_purpose::STANDARD.encode(v.expose()),
                        )?;
                    }
                }
                if *value_mode != ValueMode::Keep {
                    m.serialize_entry("valueMode", value_mode.as_wire())?;
                }
            }
            Op::Delete { doc_id } => {
                m.serialize_entry("kind", "delete")?;
                m.serialize_entry("docId", &doc_id.to_string())?;
            }
        }
        m.end()
    }
}

struct PreconditionJson<'a>(&'a Precondition);

impl Serialize for PreconditionJson<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut m = s.serialize_map(None)?;
        m.serialize_entry("opIndex", &self.0.op_index)?;
        match &self.0.kind {
            PreconditionKind::ExpectAbsent => m.serialize_entry("kind", "EXPECT_ABSENT")?,
            PreconditionKind::ExpectPresent => m.serialize_entry("kind", "EXPECT_PRESENT")?,
            PreconditionKind::ExpectContentHash(h) => {
                m.serialize_entry("kind", "EXPECT_CONTENT_HASH")?;
                m.serialize_entry("contentHashHex", &h.to_hex())?;
            }
        }
        m.end()
    }
}

struct TransactionJson<'a> {
    tx: &'a Transaction,
    inline_values: bool,
}

impl Serialize for TransactionJson<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let tx = self.tx;
        let mut m = s.serialize_map(None)?;
        m.serialize_entry("id", &tx.id.to_string())?;
        m.serialize_entry("baseVersionHex", &tx.base_version.to_hex())?;
        m.serialize_entry("timestampMicros", &tx.timestamp_micros)?;
        m.serialize_entry("authorNodeId", &tx.author_node_id.to_string())?;
        let ops: Vec<OpJson> = tx
            .operations
            .iter()
            .map(|op| OpJson {
                op,
                inline_value: self.inline_values,
            })
            .collect();
        m.serialize_entry("operations", &ops)?;
        if !tx.preconditions.is_empty() {
            let pres: Vec<PreconditionJson> =
                tx.preconditions.iter().map(PreconditionJson).collect();
            m.serialize_entry("preconditions", &pres)?;
        }
        m.end()
    }
}

/// The transaction's JSON with every write's value inline, as base64 - what a connection on the
/// JSON envelope sends.
pub fn encode(tx: &Transaction) -> Result<Vec<u8>, WireError> {
    serde_json::to_vec(&TransactionJson {
        tx,
        inline_values: true,
    })
    .map_err(|e| WireError::Malformed(e.to_string()))
}

/// The transaction's JSON with the writes' values left out, and the values themselves as raw
/// TX_COMMIT op values - what a connection with binary bodies and `doc-values` sends, so a secret
/// is never base64 on the wire.
pub fn encode_split(
    tx: &Transaction,
) -> Result<(Vec<u8>, Vec<crate::message::TxOpValue>), WireError> {
    let bytes = serde_json::to_vec(&TransactionJson {
        tx,
        inline_values: false,
    })
    .map_err(|e| WireError::Malformed(e.to_string()))?;
    let mut values = Vec::new();
    for (i, op) in tx.operations.iter().enumerate() {
        if let Op::Write {
            value: Some(v),
            value_mode: ValueMode::Set,
            ..
        } = op
        {
            if !v.is_empty() {
                values.push(crate::message::TxOpValue {
                    op_index: i as i64,
                    value: v.clone(),
                });
            }
        }
    }
    Ok((bytes, values))
}
