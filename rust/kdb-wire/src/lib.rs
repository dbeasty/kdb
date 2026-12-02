#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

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
    /// Binary message bodies instead of the JSON envelope; every other feature needs it.
    pub const BINARY_FRAMES: &str = "binary-frames";
    /// DOCUMENT_GET_BATCH: many documents at one commit.
    pub const DOC_GET_BATCH: &str = "doc-get-batch";
    /// Document values: raw bytes beside a document's JSON.
    pub const DOC_VALUES: &str = "doc-values";
}

/// At most this many ids in one batch read.
pub const MAX_DOCUMENT_GET_BATCH_IDS: usize = 256;

/// A frame or body that does not encode or decode. The messages name what was wrong, never the
/// bytes of a document value.
#[derive(Debug, thiserror::Error, PartialEq)]
pub enum WireError {
    /// The bytes are not a well-formed frame, body or value.
    #[error("kdb wire: malformed: {0}")]
    Malformed(String),
    /// Well-formed, but not something this crate speaks.
    #[error("kdb wire: unsupported: {0}")]
    Unsupported(String),
    /// A frame over [`MAX_FRAME_BYTES`].
    #[error("kdb wire: frame of {0} bytes exceeds the 16 MiB cap")]
    FrameTooLarge(usize),
}
