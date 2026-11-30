//! A document's content hash: SHA-256 of its canonical `DocumentBody` encoding, written out by
//! hand as go/kdb/document/content_hasher.go does:
//!
//! ```text
//! leb128(len(body))
//! body = leb128(1) tag(Fixed)  uuid(16)
//!        leb128(2) tag(String) leb128(len(json)) json
//!        [leb128(3) tag(Union) 0x01 leb128(len(value)) value]   only with a value
//! ```
//!
//! It never crosses the wire: a client computes it from what it read, and `ReplaceIf` compares it
//! with the server's. Getting it wrong would fail every conditional write as a phantom conflict.

use sha2::{Digest, Sha256};

use crate::binary::put_uvarint;
use crate::types::{Hash, Uuid};

const TAG_FIXED: u8 = 0x0F;
const TAG_STRING: u8 = 0x09;
const TAG_UNION: u8 = 0x0E;

/// The canonical `DocumentBody` bytes the hash is taken over.
pub fn document_body_bytes(id: &Uuid, json: &str, value: Option<&[u8]>) -> Vec<u8> {
    let mut body = Vec::with_capacity(json.len() + 32 + value.map_or(0, |v| v.len() + 8));
    body.extend_from_slice(&[1, TAG_FIXED]);
    body.extend_from_slice(&id.0);
    body.extend_from_slice(&[2, TAG_STRING]);
    put_uvarint(&mut body, json.len() as u64);
    body.extend_from_slice(json.as_bytes());
    if let Some(v) = value.filter(|v| !v.is_empty()) {
        body.extend_from_slice(&[3, TAG_UNION, 1]);
        put_uvarint(&mut body, v.len() as u64);
        body.extend_from_slice(v);
    }
    let mut out = Vec::with_capacity(body.len() + 5);
    put_uvarint(&mut out, body.len() as u64);
    out.extend_from_slice(&body);
    out
}

/// The content hash of the document `id` with this JSON and value (None or empty: no value).
pub fn content_hash(id: &Uuid, json: &str, value: Option<&[u8]>) -> Hash {
    let bytes = document_body_bytes(id, json, value);
    Hash(Sha256::digest(&bytes).into())
}
