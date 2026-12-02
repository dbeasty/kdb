//! Ids, hashes and secret byte strings.

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::WireError;

/// A document id: any 128-bit value, carried as its 16 big-endian bytes. KDB never looks at the
/// version or variant bits, so an HMAC-derived id works as well as a random UUID.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    /// The all-zero id: a document id like any other.
    pub const NIL: Uuid = Uuid([0; 16]);

    /// Parses the canonical `8-4-4-4-12` hex form (either case).
    pub fn parse(s: &str) -> Result<Uuid, WireError> {
        let b = s.as_bytes();
        if b.len() != 36 || b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
            return Err(WireError::Malformed(format!("invalid uuid {s:?}")));
        }
        let mut out = [0u8; 16];
        let mut j = 0;
        let mut i = 0;
        while i < 36 {
            if b[i] == b'-' {
                i += 1;
                continue;
            }
            let hi =
                hex_val(b[i]).ok_or_else(|| WireError::Malformed(format!("invalid uuid {s:?}")))?;
            let lo = hex_val(b[i + 1])
                .ok_or_else(|| WireError::Malformed(format!("invalid uuid {s:?}")))?;
            out[j] = hi << 4 | lo;
            j += 1;
            i += 2;
        }
        Ok(Uuid(out))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, b) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Uuid({self})")
    }
}

/// A SHA-256 hash: a commit hash or a document's content hash.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    /// The all-zero hash: no commit (a transaction based on it is anchored on head).
    pub const ZERO: Hash = Hash([0; 32]);

    /// Lower-case hex, as KDB writes hashes everywhere.
    pub fn to_hex(&self) -> String {
        let mut s = String::with_capacity(64);
        for b in self.0 {
            s.push_str(&format!("{b:02x}"));
        }
        s
    }

    /// Parses 64 hex digits (either case).
    pub fn from_hex(s: &str) -> Result<Hash, WireError> {
        let b = s.as_bytes();
        if b.len() != 64 {
            return Err(WireError::Malformed(format!(
                "hash {s:?} is not 64 hex digits"
            )));
        }
        let mut out = [0u8; 32];
        for (i, pair) in b.chunks(2).enumerate() {
            let hi = hex_val(pair[0])
                .ok_or_else(|| WireError::Malformed(format!("invalid hash {s:?}")))?;
            let lo = hex_val(pair[1])
                .ok_or_else(|| WireError::Malformed(format!("invalid hash {s:?}")))?;
            out[i] = hi << 4 | lo;
        }
        Ok(Hash(out))
    }
}

impl fmt::Display for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash({})", self.to_hex())
    }
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Bytes that may be a secret - a document value, a token. Zeroed when dropped, and never
/// printed: `Debug` shows only the length.
#[derive(Clone, Default, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    /// Wraps `v`; it is zeroed when this is dropped.
    pub fn new(v: Vec<u8>) -> SecretBytes {
        SecretBytes(v)
    }

    /// The bytes. Whatever the caller copies out of here is no longer zeroed for it.
    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    /// The length in bytes.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no bytes.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<u8>> for SecretBytes {
    fn from(v: Vec<u8>) -> Self {
        SecretBytes(v)
    }
}

impl From<&[u8]> for SecretBytes {
    fn from(v: &[u8]) -> Self {
        SecretBytes(v.to_vec())
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretBytes({} bytes)", self.0.len())
    }
}

/// A string that may be a secret (a token). Zeroed when dropped; `Debug` shows nothing of it.
#[derive(Clone, Default, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps `s`; it is zeroed when this is dropped.
    pub fn new(s: String) -> SecretString {
        SecretString(s)
    }

    /// The string. Whatever the caller copies out of here is no longer zeroed for it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<&str> for SecretString {
    fn from(s: &str) -> Self {
        SecretString(s.to_owned())
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString(..)")
    }
}
