//! Frames: a 12-byte little-endian header - total frame length (header included) i32, message type
//! u16, protocol version i16, correlation id i32 - then a one-byte encoding tag (1 JSON envelope,
//! 2 binary body) and the payload (go/kdb/wire/frame.go, codec.go).

use crate::message::{Body, Header, Message};
use crate::{body_binary, envelope, WireError};

/// The bytes of a frame's header, before its encoding tag.
pub const FRAME_HEADER_SIZE: usize = 12;
/// The default and largest frame either side accepts.
pub const MAX_FRAME_BYTES: usize = 16 << 20;

const TAG_JSON: u8 = 1;
const TAG_BINARY: u8 = 2;
const TAG_BINARY_ZSTD: u8 = 3;

/// Encodes messages. `binary` says the handshake agreed `binary-frames`: the core load-path
/// messages then go as binary bodies, the rest as the JSON envelope. Batch reads are binary
/// whatever was agreed.
#[derive(Clone, Copy, Debug, Default)]
pub struct Codec {
    /// The handshake agreed `binary-frames`.
    pub binary: bool,
}

impl Codec {
    /// One whole frame for `msg`: header, encoding tag and body.
    pub fn encode(&self, msg: &Message) -> Result<Vec<u8>, WireError> {
        let t = msg.header.message_type;
        let (tag, payload) =
            if body_binary::always_binary(t) || (self.binary && body_binary::core_binary_form(t)) {
                match body_binary::encode(&msg.body) {
                    Some(p) => (TAG_BINARY, p),
                    None => (TAG_JSON, envelope::encode(&msg.body)?),
                }
            } else {
                (TAG_JSON, envelope::encode(&msg.body)?)
            };
        let total = FRAME_HEADER_SIZE + 1 + payload.len();
        if total > MAX_FRAME_BYTES {
            return Err(WireError::FrameTooLarge(total));
        }
        let mut frame = Vec::with_capacity(total);
        frame.extend_from_slice(&(total as i32).to_le_bytes());
        frame.extend_from_slice(&t.to_le_bytes());
        frame.extend_from_slice(&msg.header.protocol_version.to_le_bytes());
        frame.extend_from_slice(&msg.header.correlation_id.to_le_bytes());
        frame.push(tag);
        frame.extend_from_slice(&payload);
        Ok(frame)
    }
}

/// The total length a frame's first four bytes declare, checked against the cap - what a reader
/// needs before it reads the rest.
pub fn frame_length(prefix: &[u8; 4]) -> Result<usize, WireError> {
    let n = i32::from_le_bytes(*prefix);
    if n < (FRAME_HEADER_SIZE + 1) as i32 {
        return Err(WireError::Malformed(format!(
            "frame length {n} is shorter than a frame"
        )));
    }
    let n = n as usize;
    if n > MAX_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(n));
    }
    Ok(n)
}

/// Decodes one whole frame.
pub fn decode(frame: &[u8]) -> Result<Message, WireError> {
    if frame.len() < FRAME_HEADER_SIZE + 1 {
        return Err(WireError::Malformed("frame too short".into()));
    }
    let total = frame_length(&frame[0..4].try_into().unwrap())?;
    if total != frame.len() {
        return Err(WireError::Malformed(format!(
            "frame declares {total} bytes, has {}",
            frame.len()
        )));
    }
    let header = Header {
        message_type: u16::from_le_bytes([frame[4], frame[5]]),
        protocol_version: i16::from_le_bytes([frame[6], frame[7]]),
        correlation_id: i32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]),
    };
    let payload = &frame[FRAME_HEADER_SIZE + 1..];
    let body: Body = match frame[FRAME_HEADER_SIZE] {
        0 | TAG_JSON => envelope::decode(payload)?,
        TAG_BINARY => body_binary::decode(header.message_type, payload)?,
        TAG_BINARY_ZSTD => {
            return Err(WireError::Unsupported(
                "zstd frames are not offered by this client".into(),
            ))
        }
        t => {
            return Err(WireError::Malformed(format!(
                "unsupported encoding tag {t}"
            )))
        }
    };
    Ok(Message { header, body })
}
