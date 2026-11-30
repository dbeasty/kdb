//! The tag-2 binary body encoding (go/kdb/wire/binary.go): a sequence of fields, each a uvarint key
//! `field << 3 | wire type` and a value - a uvarint, or a uvarint length and that many bytes.
//! Empty strings, zero integers, false and empty bytes are left out, except where a field's
//! presence is the point (an optional string, a list element).

use crate::types::{Hash, Uuid};
use crate::WireError;

pub(crate) const WT_VARINT: u64 = 0;
pub(crate) const WT_FIXED64: u64 = 1;
pub(crate) const WT_BYTES: u64 = 2;
pub(crate) const WT_FIXED32: u64 = 5;

#[derive(Default)]
pub(crate) struct Writer {
    pub(crate) buf: Vec<u8>,
}

pub(crate) fn put_uvarint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

impl Writer {
    fn key(&mut self, field: u32, wt: u64) {
        put_uvarint(&mut self.buf, (field as u64) << 3 | wt);
    }

    /// An integer, unless zero. Negative values go as their 64-bit two's complement, as Go's
    /// `uint64(v)` does.
    pub(crate) fn int(&mut self, field: u32, v: i64) {
        if v != 0 {
            self.key(field, WT_VARINT);
            put_uvarint(&mut self.buf, v as u64);
        }
    }

    pub(crate) fn opt_int(&mut self, field: u32, v: Option<i64>) {
        if let Some(v) = v {
            self.key(field, WT_VARINT);
            put_uvarint(&mut self.buf, v as u64);
        }
    }

    pub(crate) fn bool(&mut self, field: u32, v: bool) {
        if v {
            self.key(field, WT_VARINT);
            self.buf.push(1);
        }
    }

    pub(crate) fn raw_bytes(&mut self, field: u32, p: &[u8]) {
        self.key(field, WT_BYTES);
        put_uvarint(&mut self.buf, p.len() as u64);
        self.buf.extend_from_slice(p);
    }

    /// A string, unless empty.
    pub(crate) fn string(&mut self, field: u32, s: &str) {
        if !s.is_empty() {
            self.raw_bytes(field, s.as_bytes());
        }
    }

    pub(crate) fn opt_string(&mut self, field: u32, s: Option<&str>) {
        if let Some(s) = s {
            self.raw_bytes(field, s.as_bytes());
        }
    }

    /// Bytes, unless empty.
    pub(crate) fn bytes(&mut self, field: u32, p: &[u8]) {
        if !p.is_empty() {
            self.raw_bytes(field, p);
        }
    }

    /// A list element id: always written, the all-zero id included.
    pub(crate) fn list_uuid(&mut self, field: u32, id: &Uuid) {
        self.raw_bytes(field, &id.0);
    }

    /// A hash, unless zero.
    pub(crate) fn hash(&mut self, field: u32, h: &Hash) {
        if *h != Hash::ZERO {
            self.raw_bytes(field, &h.0);
        }
    }

    pub(crate) fn nested(&mut self, field: u32, body: impl FnOnce(&mut Writer)) {
        let mut inner = Writer::default();
        body(&mut inner);
        self.raw_bytes(field, &inner.buf);
    }
}

pub(crate) struct Reader<'a> {
    b: &'a [u8],
    off: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn at_end(&self) -> bool {
        self.off >= self.b.len()
    }

    pub(crate) fn new(b: &'a [u8]) -> Reader<'a> {
        Reader { b, off: 0 }
    }

    fn uvarint(&mut self) -> Result<u64, WireError> {
        let mut v: u64 = 0;
        let mut shift = 0u32;
        loop {
            let Some(&byte) = self.b.get(self.off) else {
                return Err(WireError::Malformed(
                    "malformed varint in binary body".into(),
                ));
            };
            self.off += 1;
            if shift == 63 && byte > 1 {
                return Err(WireError::Malformed("varint overflows 64 bits".into()));
            }
            v |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Ok(v);
            }
            shift += 7;
            if shift > 63 {
                return Err(WireError::Malformed("varint overflows 64 bits".into()));
            }
        }
    }

    /// The next field's number and wire type, or None at the end of the body.
    pub(crate) fn next(&mut self) -> Result<Option<(u32, u64)>, WireError> {
        if self.off >= self.b.len() {
            return Ok(None);
        }
        let key = self.uvarint()?;
        let field = key >> 3;
        if field == 0 || field > 1 << 29 {
            return Err(WireError::Malformed(
                "invalid field number in binary body".into(),
            ));
        }
        Ok(Some((field as u32, key & 7)))
    }

    pub(crate) fn bytes(&mut self, wt: u64) -> Result<&'a [u8], WireError> {
        if wt != WT_BYTES {
            return Err(WireError::Malformed(
                "binary field has the wrong wire type".into(),
            ));
        }
        let n = self.uvarint()?;
        if n > (self.b.len() - self.off) as u64 {
            return Err(WireError::Malformed(
                "binary field runs past the end of the body".into(),
            ));
        }
        let p = &self.b[self.off..self.off + n as usize];
        self.off += n as usize;
        Ok(p)
    }

    pub(crate) fn string(&mut self, wt: u64) -> Result<String, WireError> {
        let p = self.bytes(wt)?;
        String::from_utf8(p.to_vec())
            .map_err(|_| WireError::Malformed("binary string is not UTF-8".into()))
    }

    pub(crate) fn int(&mut self, wt: u64) -> Result<i64, WireError> {
        if wt != WT_VARINT {
            return Err(WireError::Malformed(
                "binary field has the wrong wire type".into(),
            ));
        }
        Ok(self.uvarint()? as i64)
    }

    pub(crate) fn bool(&mut self, wt: u64) -> Result<bool, WireError> {
        Ok(self.int(wt)? != 0)
    }

    pub(crate) fn uuid(&mut self, wt: u64) -> Result<Uuid, WireError> {
        let p = self.bytes(wt)?;
        let a: [u8; 16] = p
            .try_into()
            .map_err(|_| WireError::Malformed("uuid is not 16 bytes".into()))?;
        Ok(Uuid(a))
    }

    pub(crate) fn hash(&mut self, wt: u64) -> Result<Hash, WireError> {
        let p = self.bytes(wt)?;
        let a: [u8; 32] = p
            .try_into()
            .map_err(|_| WireError::Malformed("hash is not 32 bytes".into()))?;
        Ok(Hash(a))
    }

    /// Skips a field this decoder does not know - how a newer peer's additions are tolerated.
    pub(crate) fn skip(&mut self, wt: u64) -> Result<(), WireError> {
        match wt {
            WT_VARINT => {
                self.uvarint()?;
            }
            WT_BYTES => {
                self.bytes(wt)?;
            }
            WT_FIXED64 | WT_FIXED32 => {
                let n = if wt == WT_FIXED64 { 8 } else { 4 };
                if self.b.len() - self.off < n {
                    return Err(WireError::Malformed(
                        "binary field runs past the end of the body".into(),
                    ));
                }
                self.off += n;
            }
            _ => {
                return Err(WireError::Malformed(
                    "unknown wire type in binary body".into(),
                ))
            }
        }
        Ok(())
    }
}
