//! The JSON envelope (tag 1): `{"kind": ..., "<kind>": {...}}`, with each body's keys as Go's DTOs
//! in go/kdb/wire/payload_dto.go and document_ops.go spell them. Byte strings that Go marshals as
//! `jsonByteArray` are arrays of integers; document values are standard base64.

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::message::*;
use crate::types::{SecretBytes, SecretString};
use crate::WireError;

fn b64(p: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(p)
}

fn from_b64(s: &str) -> Result<Vec<u8>, WireError> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|_| WireError::Malformed("value is not base64".into()))
}

fn int_array(p: &[u8]) -> Value {
    Value::Array(p.iter().map(|b| Value::from(*b)).collect())
}

fn from_int_array(v: &Value) -> Result<Vec<u8>, WireError> {
    match v {
        Value::Null => Ok(Vec::new()),
        Value::Array(a) => a
            .iter()
            .map(|x| {
                x.as_u64()
                    .filter(|n| *n <= 255)
                    .map(|n| n as u8)
                    .ok_or_else(|| WireError::Malformed("byte array element".into()))
            })
            .collect(),
        _ => Err(WireError::Malformed("expected a byte array".into())),
    }
}

/// The handshake as the TypeScript client sends it, so a server sees the same thing from either.
fn handshake_json(m: &Handshake) -> Value {
    let mut o = Map::new();
    o.insert("nodeId".into(), json!(m.node_id));
    o.insert("namespaces".into(), json!(m.namespaces));
    o.insert("localHeads".into(), json!({}));
    o.insert("supportsZstd".into(), json!(false));
    o.insert("supportsIndexHints".into(), json!(false));
    o.insert("supportsDirectDeltaIngest".into(), json!(false));
    o.insert("maxFrameBytes".into(), json!(m.max_frame_bytes));
    o.insert("preferredEncodings".into(), json!(["JSON"]));
    o.insert("clientMode".into(), json!("SQL_CLIENT"));
    o.insert("protocolVersion".into(), json!(crate::PROTOCOL_VERSION));
    if let Some(t) = &m.token {
        o.insert("token".into(), json!(t.expose()));
    }
    if !m.wire_features.is_empty() {
        o.insert("wireFeatures".into(), json!(m.wire_features));
    }
    Value::Object(o)
}

fn put_opt<T: Serialize>(o: &mut Map<String, Value>, k: &str, v: &Option<T>) {
    if let Some(v) = v {
        o.insert(k.into(), json!(v));
    }
}

/// The envelope of `body`.
pub(crate) fn encode(body: &Body) -> Result<Vec<u8>, WireError> {
    let (kind, inner) = match body {
        Body::Handshake(m) => ("handshake", handshake_json(m)),
        Body::HandshakeAck(m) => {
            let mut o = Map::new();
            o.insert("accepted".into(), json!(m.accepted));
            o.insert("negotiatedEncoding".into(), json!(m.negotiated_encoding));
            o.insert("protocolVersion".into(), json!(m.protocol_version));
            o.insert("remoteHeads".into(), json!({}));
            put_opt(&mut o, "rejectionReason", &m.rejection_reason);
            if !m.server_version.is_empty() {
                o.insert("serverVersion".into(), json!(m.server_version));
            }
            if !m.wire_features.is_empty() {
                o.insert("wireFeatures".into(), json!(m.wire_features));
            }
            ("handshakeAck", Value::Object(o))
        }
        Body::SessionBegin(m) => (
            "sessionBegin",
            json!({"namespace": m.namespace, "sessionId": m.session_id, "readConsistency": m.read_consistency, "baseVersionHex": m.base_version_hex}),
        ),
        Body::SessionBeginAck(m) => {
            let mut o = Map::new();
            o.insert("namespace".into(), json!(m.namespace));
            o.insert("sessionId".into(), json!(m.session_id));
            o.insert("headHex".into(), json!(m.head_hex));
            o.insert("readConsistency".into(), json!(m.read_consistency));
            put_opt(&mut o, "error", &m.error);
            ("sessionBeginAck", Value::Object(o))
        }
        Body::TxCommit(m) => {
            if !m.op_values.is_empty() {
                return Err(WireError::Unsupported(
                    "TX_COMMIT op values have no JSON form; put the values in the transaction"
                        .into(),
                ));
            }
            (
                "txCommit",
                json!({"namespace": m.namespace, "sessionId": m.session_id, "transactionBytes": int_array(&m.transaction_bytes)}),
            )
        }
        Body::TxRollback(m) => (
            "txRollback",
            json!({"namespace": m.namespace, "sessionId": m.session_id}),
        ),
        Body::DocumentGet(m) => {
            let mut o = Map::new();
            o.insert("namespace".into(), json!(m.namespace));
            o.insert("docId".into(), json!(m.doc_id));
            if !m.min_commit.is_empty() {
                o.insert("minCommit".into(), json!(m.min_commit));
            }
            ("documentGet", Value::Object(o))
        }
        Body::Upsert(m) => {
            let mut o = Map::new();
            o.insert("namespace".into(), json!(m.namespace));
            o.insert("docId".into(), json!(m.doc_id));
            o.insert("json".into(), json!(m.json));
            if !m.session_id.is_empty() {
                o.insert("sessionId".into(), json!(m.session_id));
            }
            if let Some(v) = m.value.as_ref().filter(|v| !v.is_empty()) {
                o.insert("value".into(), json!(b64(v.expose())));
            }
            if !m.value_mode.is_empty() {
                o.insert("valueMode".into(), json!(m.value_mode));
            }
            ("upsert", Value::Object(o))
        }
        Body::SqlResult(_)
        | Body::ConflictReport(_)
        | Body::DocumentGetResult(_)
        | Body::UpsertResult(_) => {
            return Err(WireError::Unsupported(
                "server replies are decoded, not encoded, by this client".into(),
            ))
        }
        Body::DocumentGetBatch(_) | Body::DocumentGetBatchResult(_) => {
            return Err(WireError::Unsupported(
                "batch reads are always binary bodies".into(),
            ))
        }
    };
    let mut env = Map::new();
    env.insert("kind".into(), json!(kind));
    env.insert(kind.into(), inner);
    serde_json::to_vec(&Value::Object(env)).map_err(|e| WireError::Malformed(e.to_string()))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct HandshakeAckDto {
    accepted: bool,
    negotiated_encoding: String,
    protocol_version: i64,
    rejection_reason: Option<String>,
    server_version: String,
    wire_features: Option<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct HandshakeDto {
    node_id: String,
    namespaces: Option<Vec<String>>,
    max_frame_bytes: i64,
    token: Option<String>,
    wire_features: Option<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct SessionBeginDto {
    namespace: String,
    session_id: Option<String>,
    read_consistency: String,
    base_version_hex: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct SessionBeginAckDto {
    namespace: String,
    session_id: String,
    head_hex: String,
    read_consistency: String,
    error: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct SqlResultDto {
    namespace: String,
    session_id: String,
    columns: Option<Vec<String>>,
    rows: Option<Vec<Vec<String>>>,
    rows_affected: i64,
    resolved_commit_hex: String,
    read_only: bool,
    error: Option<String>,
    generated_ids: Option<Vec<String>>,
    error_code: Option<String>,
    retry_after_ms: Option<i64>,
    continuation: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct ConflictReportDto {
    namespace: String,
    report_bytes: Value,
    error_code: Option<String>,
    retry_after_ms: Option<i64>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct TxCommitDto {
    namespace: String,
    session_id: String,
    transaction_bytes: Value,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct DocumentGetDto {
    namespace: String,
    doc_id: String,
    min_commit: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct DocumentGetResultDto {
    namespace: String,
    doc_id: String,
    json: Option<String>,
    value: Option<String>,
    commit_hex: String,
    error: Option<String>,
    error_code: Option<String>,
    retry_after_ms: Option<i64>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct UpsertDto {
    namespace: String,
    doc_id: String,
    json: String,
    session_id: String,
    value: Option<String>,
    value_mode: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct UpsertResultDto {
    namespace: String,
    commit_hex: String,
    error: Option<String>,
    error_code: Option<String>,
    retry_after_ms: Option<i64>,
}

fn field<T: for<'de> Deserialize<'de>>(env: &Value, kind: &str) -> Result<T, WireError> {
    let v = env
        .get(kind)
        .ok_or_else(|| WireError::Malformed(format!("missing {kind} body")))?;
    serde_json::from_value(v.clone()).map_err(|e| {
        // serde quotes the offending value in a type error, and that value may be a secret: keep
        // only the errors that name a field and nothing else.
        let e = e.to_string();
        if e.starts_with("missing field") || e.starts_with("unknown field") {
            WireError::Malformed(format!("{kind}: {e}"))
        } else {
            WireError::Malformed(format!("{kind}: a field has the wrong type"))
        }
    })
}

fn value_of(s: Option<String>) -> Result<Option<SecretBytes>, WireError> {
    match s {
        Some(s) if !s.is_empty() => Ok(Some(SecretBytes::new(from_b64(&s)?))),
        _ => Ok(None),
    }
}

/// Decodes a JSON envelope.
pub(crate) fn decode(body: &[u8]) -> Result<Body, WireError> {
    let env: Value = serde_json::from_slice(body)
        .map_err(|_| WireError::Malformed("invalid payload json".into()))?;
    let kind = env
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(match kind.as_str() {
        "handshake" => {
            let d: HandshakeDto = field(&env, &kind)?;
            Body::Handshake(Handshake {
                node_id: d.node_id,
                namespaces: d.namespaces.unwrap_or_default(),
                max_frame_bytes: d.max_frame_bytes,
                token: d.token.map(SecretString::new),
                wire_features: d.wire_features.unwrap_or_default(),
            })
        }
        "handshakeAck" => {
            let d: HandshakeAckDto = field(&env, &kind)?;
            Body::HandshakeAck(HandshakeAck {
                accepted: d.accepted,
                negotiated_encoding: d.negotiated_encoding,
                protocol_version: d.protocol_version,
                rejection_reason: d.rejection_reason,
                server_version: d.server_version,
                wire_features: d.wire_features.unwrap_or_default(),
            })
        }
        "sessionBegin" => {
            let d: SessionBeginDto = field(&env, &kind)?;
            Body::SessionBegin(SessionBegin {
                namespace: d.namespace,
                session_id: d.session_id,
                read_consistency: d.read_consistency,
                base_version_hex: d.base_version_hex,
            })
        }
        "sessionBeginAck" => {
            let d: SessionBeginAckDto = field(&env, &kind)?;
            Body::SessionBeginAck(SessionBeginAck {
                namespace: d.namespace,
                session_id: d.session_id,
                head_hex: d.head_hex,
                read_consistency: d.read_consistency,
                error: d.error,
            })
        }
        "sqlResult" => {
            let d: SqlResultDto = field(&env, &kind)?;
            Body::SqlResult(SqlResult {
                namespace: d.namespace,
                session_id: d.session_id,
                columns: d.columns.unwrap_or_default(),
                rows: d.rows.unwrap_or_default(),
                rows_affected: d.rows_affected,
                resolved_commit_hex: d.resolved_commit_hex,
                read_only: d.read_only,
                error: d.error,
                generated_ids: d.generated_ids.unwrap_or_default(),
                error_code: d.error_code,
                retry_after_ms: d.retry_after_ms,
                continuation_token: d.continuation,
            })
        }
        "conflictReport" => {
            let d: ConflictReportDto = field(&env, &kind)?;
            Body::ConflictReport(ConflictReport {
                namespace: d.namespace,
                report_bytes: from_int_array(&d.report_bytes)?,
                error_code: d.error_code,
                retry_after_ms: d.retry_after_ms,
            })
        }
        "txCommit" => {
            let d: TxCommitDto = field(&env, &kind)?;
            Body::TxCommit(TxCommit {
                namespace: d.namespace,
                session_id: d.session_id,
                transaction_bytes: from_int_array(&d.transaction_bytes)?,
                op_values: Vec::new(),
            })
        }
        "txRollback" => {
            let d: SessionBeginAckDto = field(&env, &kind)?;
            Body::TxRollback(TxRollback {
                namespace: d.namespace,
                session_id: d.session_id,
            })
        }
        "documentGet" => {
            let d: DocumentGetDto = field(&env, &kind)?;
            Body::DocumentGet(DocumentGet {
                namespace: d.namespace,
                doc_id: d.doc_id,
                min_commit: d.min_commit,
            })
        }
        "documentGetResult" => {
            let d: DocumentGetResultDto = field(&env, &kind)?;
            Body::DocumentGetResult(DocumentGetResult {
                namespace: d.namespace,
                doc_id: d.doc_id,
                json: d.json,
                value: value_of(d.value)?,
                commit_hex: d.commit_hex,
                error: d.error,
                error_code: d.error_code,
                retry_after_ms: d.retry_after_ms,
            })
        }
        "upsert" => {
            let d: UpsertDto = field(&env, &kind)?;
            Body::Upsert(Upsert {
                namespace: d.namespace,
                doc_id: d.doc_id,
                json: d.json,
                session_id: d.session_id,
                value: value_of(d.value)?,
                value_mode: d.value_mode,
            })
        }
        "upsertResult" => {
            let d: UpsertResultDto = field(&env, &kind)?;
            Body::UpsertResult(UpsertResult {
                namespace: d.namespace,
                commit_hex: d.commit_hex,
                error: d.error,
                error_code: d.error_code,
                retry_after_ms: d.retry_after_ms,
            })
        }
        other => {
            return Err(WireError::Unsupported(format!(
                "envelope kind {other:?} is not one this client reads"
            )))
        }
    })
}
