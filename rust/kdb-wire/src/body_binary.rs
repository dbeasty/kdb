//! Tag-2 binary bodies, field for field as go/kdb/wire/binary_messages.go and
//! document_batch_ops.go write them.

use crate::binary::{Reader, Writer};
use crate::message::*;
use crate::types::SecretBytes;
use crate::WireError;

/// Whether `t` has a binary body under the `binary-frames` feature.
pub(crate) fn core_binary_form(t: u16) -> bool {
    matches!(
        t,
        code::SESSION_BEGIN
            | code::SESSION_BEGIN_ACK
            | code::SQL_RESULT
            | code::TX_COMMIT
            | code::TX_ROLLBACK
            | code::CONFLICT_REPORT
            | code::DOCUMENT_GET
            | code::DOCUMENT_GET_RESULT
            | code::UPSERT
            | code::UPSERT_RESULT
    )
}

/// Whether `t` is always a binary body, whatever was negotiated.
pub(crate) fn always_binary(t: u16) -> bool {
    matches!(
        t,
        code::DOCUMENT_GET_BATCH | code::DOCUMENT_GET_BATCH_RESULT
    )
}

fn opt_value(v: &Option<SecretBytes>) -> &[u8] {
    v.as_ref().map(|v| v.expose()).unwrap_or(&[])
}

/// The binary body of `body`; None when it has no binary form (the handshake).
pub(crate) fn encode(body: &Body) -> Option<Vec<u8>> {
    let mut w = Writer::default();
    match body {
        Body::Handshake(_) | Body::HandshakeAck(_) => return None,
        Body::SessionBegin(m) => {
            w.string(1, &m.namespace);
            w.opt_string(2, m.session_id.as_deref());
            w.string(3, &m.read_consistency);
            w.opt_string(4, m.base_version_hex.as_deref());
        }
        Body::SessionBeginAck(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.session_id);
            w.string(3, &m.head_hex);
            w.string(4, &m.read_consistency);
            w.opt_string(5, m.error.as_deref());
        }
        Body::TxCommit(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.session_id);
            w.bytes(3, &m.transaction_bytes);
            for v in &m.op_values {
                w.nested(4, |n| {
                    n.int(1, v.op_index);
                    n.bytes(2, v.value.expose());
                });
            }
        }
        Body::TxRollback(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.session_id);
        }
        Body::SqlResult(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.session_id);
            for c in &m.columns {
                w.raw_bytes(3, c.as_bytes());
            }
            for row in &m.rows {
                let mut cells = Vec::new();
                for cell in row {
                    crate::binary::put_uvarint(&mut cells, cell.len() as u64);
                    cells.extend_from_slice(cell.as_bytes());
                }
                w.raw_bytes(4, &cells);
            }
            w.int(5, m.rows_affected);
            w.string(6, &m.resolved_commit_hex);
            w.bool(7, m.read_only);
            w.opt_string(8, m.error.as_deref());
            for id in &m.generated_ids {
                w.raw_bytes(9, id.as_bytes());
            }
            w.opt_string(10, m.error_code.as_deref());
            w.opt_int(11, m.retry_after_ms);
            w.string(12, &m.continuation_token);
        }
        Body::ConflictReport(m) => {
            w.string(1, &m.namespace);
            w.bytes(2, &m.report_bytes);
            w.opt_string(3, m.error_code.as_deref());
            w.opt_int(4, m.retry_after_ms);
        }
        Body::DocumentGet(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.doc_id);
            w.string(3, &m.min_commit);
        }
        Body::DocumentGetResult(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.doc_id);
            w.opt_string(3, m.json.as_deref());
            w.string(4, &m.commit_hex);
            w.opt_string(5, m.error.as_deref());
            w.opt_string(6, m.error_code.as_deref());
            w.opt_int(7, m.retry_after_ms);
            w.bytes(8, opt_value(&m.value));
        }
        Body::Upsert(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.doc_id);
            w.string(3, &m.json);
            w.string(4, &m.session_id);
            w.bytes(5, opt_value(&m.value));
            w.string(6, &m.value_mode);
        }
        Body::UpsertResult(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.commit_hex);
            w.opt_string(3, m.error.as_deref());
            w.opt_string(4, m.error_code.as_deref());
            w.opt_int(5, m.retry_after_ms);
        }
        Body::DocumentGetBatch(m) => {
            w.string(1, &m.namespace);
            for id in &m.ids {
                w.list_uuid(2, id);
            }
            w.string(3, &m.min_commit);
            w.bool(4, m.hashes_only);
        }
        Body::DocumentGetBatchResult(m) => {
            w.string(1, &m.namespace);
            w.string(2, &m.commit_hex);
            for e in &m.entries {
                w.nested(3, |n| {
                    n.list_uuid(1, &e.id);
                    n.bool(2, e.present);
                    if e.present {
                        n.hash(3, &e.content_hash);
                    }
                    n.string(4, &e.json);
                    n.bytes(5, opt_value(&e.value));
                });
            }
            w.string(4, &m.error);
            w.string(5, &m.error_code);
            w.int(6, m.retry_after_ms);
        }
    }
    Some(w.buf)
}

fn non_empty(p: &[u8]) -> Option<SecretBytes> {
    if p.is_empty() {
        None
    } else {
        Some(SecretBytes::from(p))
    }
}

/// Decodes a tag-2 body of message type `t`.
pub(crate) fn decode(t: u16, body: &[u8]) -> Result<Body, WireError> {
    let mut r = Reader::new(body);
    let out =
        match t {
            code::SESSION_BEGIN => {
                let mut m = SessionBegin::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.session_id = Some(r.string(wt)?),
                        3 => m.read_consistency = r.string(wt)?,
                        4 => m.base_version_hex = Some(r.string(wt)?),
                        _ => r.skip(wt)?,
                    }
                }
                Body::SessionBegin(m)
            }
            code::SESSION_BEGIN_ACK => {
                let mut m = SessionBeginAck::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.session_id = r.string(wt)?,
                        3 => m.head_hex = r.string(wt)?,
                        4 => m.read_consistency = r.string(wt)?,
                        5 => m.error = Some(r.string(wt)?),
                        _ => r.skip(wt)?,
                    }
                }
                Body::SessionBeginAck(m)
            }
            code::TX_COMMIT => {
                let mut m = TxCommit::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.session_id = r.string(wt)?,
                        3 => m.transaction_bytes = r.bytes(wt)?.to_vec(),
                        4 => {
                            let mut n = Reader::new(r.bytes(wt)?);
                            let mut v = TxOpValue::default();
                            while let Some((f, wt)) = n.next()? {
                                match f {
                                    1 => v.op_index = n.int(wt)?,
                                    2 => v.value = SecretBytes::from(n.bytes(wt)?),
                                    _ => n.skip(wt)?,
                                }
                            }
                            m.op_values.push(v);
                        }
                        _ => r.skip(wt)?,
                    }
                }
                Body::TxCommit(m)
            }
            code::TX_ROLLBACK => {
                let mut m = TxRollback::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.session_id = r.string(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::TxRollback(m)
            }
            code::SQL_RESULT => {
                let mut m = SqlResult::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.session_id = r.string(wt)?,
                        3 => m.columns.push(r.string(wt)?),
                        4 => {
                            let mut cells = Reader::new(r.bytes(wt)?);
                            let mut row = Vec::new();
                            while !cells.at_end() {
                                let p = cells.bytes(crate::binary::WT_BYTES)?;
                                row.push(String::from_utf8(p.to_vec()).map_err(|_| {
                                    WireError::Malformed("cell is not UTF-8".into())
                                })?);
                            }
                            m.rows.push(row);
                        }
                        5 => m.rows_affected = r.int(wt)?,
                        6 => m.resolved_commit_hex = r.string(wt)?,
                        7 => m.read_only = r.bool(wt)?,
                        8 => m.error = Some(r.string(wt)?),
                        9 => m.generated_ids.push(r.string(wt)?),
                        10 => m.error_code = Some(r.string(wt)?),
                        11 => m.retry_after_ms = Some(r.int(wt)?),
                        12 => m.continuation_token = r.string(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::SqlResult(m)
            }
            code::CONFLICT_REPORT => {
                let mut m = ConflictReport::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.report_bytes = r.bytes(wt)?.to_vec(),
                        3 => m.error_code = Some(r.string(wt)?),
                        4 => m.retry_after_ms = Some(r.int(wt)?),
                        _ => r.skip(wt)?,
                    }
                }
                Body::ConflictReport(m)
            }
            code::DOCUMENT_GET => {
                let mut m = DocumentGet::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.doc_id = r.string(wt)?,
                        3 => m.min_commit = r.string(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::DocumentGet(m)
            }
            code::DOCUMENT_GET_RESULT => {
                let mut m = DocumentGetResult::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.doc_id = r.string(wt)?,
                        3 => m.json = Some(r.string(wt)?),
                        4 => m.commit_hex = r.string(wt)?,
                        5 => m.error = Some(r.string(wt)?),
                        6 => m.error_code = Some(r.string(wt)?),
                        7 => m.retry_after_ms = Some(r.int(wt)?),
                        8 => m.value = non_empty(r.bytes(wt)?),
                        _ => r.skip(wt)?,
                    }
                }
                Body::DocumentGetResult(m)
            }
            code::UPSERT => {
                let mut m = Upsert::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.doc_id = r.string(wt)?,
                        3 => m.json = r.string(wt)?,
                        4 => m.session_id = r.string(wt)?,
                        5 => m.value = non_empty(r.bytes(wt)?),
                        6 => m.value_mode = r.string(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::Upsert(m)
            }
            code::UPSERT_RESULT => {
                let mut m = UpsertResult::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.commit_hex = r.string(wt)?,
                        3 => m.error = Some(r.string(wt)?),
                        4 => m.error_code = Some(r.string(wt)?),
                        5 => m.retry_after_ms = Some(r.int(wt)?),
                        _ => r.skip(wt)?,
                    }
                }
                Body::UpsertResult(m)
            }
            code::DOCUMENT_GET_BATCH => {
                let mut m = DocumentGetBatch::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.ids.push(r.uuid(wt)?),
                        3 => m.min_commit = r.string(wt)?,
                        4 => m.hashes_only = r.bool(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::DocumentGetBatch(m)
            }
            code::DOCUMENT_GET_BATCH_RESULT => {
                let mut m = DocumentGetBatchResult::default();
                while let Some((f, wt)) = r.next()? {
                    match f {
                        1 => m.namespace = r.string(wt)?,
                        2 => m.commit_hex = r.string(wt)?,
                        3 => {
                            let mut n = Reader::new(r.bytes(wt)?);
                            let mut e = DocumentGetBatchEntry::default();
                            while let Some((f, wt)) = n.next()? {
                                match f {
                                    1 => e.id = n.uuid(wt)?,
                                    2 => e.present = n.bool(wt)?,
                                    3 => e.content_hash = n.hash(wt)?,
                                    4 => e.json = n.string(wt)?,
                                    5 => e.value = non_empty(n.bytes(wt)?),
                                    _ => n.skip(wt)?,
                                }
                            }
                            m.entries.push(e);
                        }
                        4 => m.error = r.string(wt)?,
                        5 => m.error_code = r.string(wt)?,
                        6 => m.retry_after_ms = r.int(wt)?,
                        _ => r.skip(wt)?,
                    }
                }
                Body::DocumentGetBatchResult(m)
            }
            other => {
                return Err(WireError::Unsupported(format!(
                    "message type {other:#x} has no binary form here"
                )))
            }
        };
    Ok(out)
}
