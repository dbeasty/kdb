//! The KDB wire codec, for clients: frames, the JSON envelope and binary bodies of the messages a
//! client sends and reads, the transaction encoding, and the document content hash.
//!
//! go/kdb/wire is the reference; every encoding here is tested against fixtures the Go encoder
//! writes (`go run ./cmd/kdb-tsfixtures` in go/). No I/O: the transport is kdb-client's.

mod binary;
mod body_binary;
pub mod codec;
mod envelope;
pub mod hash;
pub mod message;
pub mod transaction;
pub mod types;

pub use codec::{decode, Codec, FRAME_HEADER_SIZE, MAX_FRAME_BYTES};
pub use hash::content_hash;
pub use message::{code, Body, Header, Message};
pub use types::{Hash, SecretBytes, SecretString, Uuid};

/// The wire protocol version this crate speaks.
pub const PROTOCOL_VERSION: i16 = 1;

/// Wire features (go/kdb/wire/binary.go, document_batch_ops.go).
pub mod feature {
    pub const BINARY_FRAMES: &str = "binary-frames";
    pub const DOC_GET_BATCH: &str = "doc-get-batch";
    pub const DOC_VALUES: &str = "doc-values";
}

/// At most this many ids in one batch read.
pub const MAX_DOCUMENT_GET_BATCH_IDS: usize = 256;

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum WireError {
    #[error("kdb wire: malformed: {0}")]
    Malformed(String),
    #[error("kdb wire: unsupported: {0}")]
    Unsupported(String),
    #[error("kdb wire: frame of {0} bytes exceeds the 16 MiB cap")]
    FrameTooLarge(usize),
}
