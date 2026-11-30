//! An async Rust client for KDB (passwordjar item 8; docs/kdb-rust-client-plan.md).
//!
//! One [`Client`] is one connection and one session per namespace it touches. It is `Send + Sync`:
//! requests from many tasks share the connection, each with its own correlation id.
//!
//! ```no_run
//! # async fn demo() -> kdb_client::Result<()> {
//! use kdb_client::{Client, ConnectOptions, DocWrite};
//! let c = Client::connect("tcp://127.0.0.1:9090", ConnectOptions::with_token("…")).await?;
//! let id = kdb_client::Uuid::parse("6f9619ff-8b86-d011-b42d-00cf4fc964ff")?;
//! c.put_if_absent("vault/items", DocWrite::new(id, r#"{"b":"…"}"#).set_value(b"secret".to_vec())).await?;
//! let doc = c.get("vault/items", &id).await?.expect("just written");
//! c.replace_if("vault/items", DocWrite::new(id, r#"{"b":"…"}"#).set_value(b"new".to_vec()), doc.content_hash).await?;
//! # Ok(()) }
//! ```

mod conn;
mod error;
#[cfg(feature = "grpc")]
mod grpc;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kdb_wire::message::*;
use kdb_wire::transaction::{self, Op, Precondition, PreconditionKind, Transaction, ValueMode};
use kdb_wire::{feature, Codec, MAX_DOCUMENT_GET_BATCH_IDS, MAX_FRAME_BYTES};
use tokio::net::TcpStream;
use tokio_rustls::rustls;

pub use error::{Error, ErrorCode, Result};
#[cfg(feature = "grpc")]
pub use grpc::{Frame as GrpcFrame, GrpcTls};
pub use kdb_wire::{Hash, SecretBytes, SecretString, Uuid};

use conn::Conn;

/// How to connect. The default is a plaintext `tcp://` connection without credentials.
#[derive(Clone, Default)]
pub struct ConnectOptions {
    /// The bearer token the handshake presents (`kdb-service token create`).
    pub token: Option<SecretString>,
    /// Required for `tcps://`: the rustls configuration, with a client certificate for mTLS.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// Overrides the TLS server name, which defaults to the address's host.
    pub tls_server_name: Option<String>,
    /// The deadline of every request; 30 s when unset.
    pub request_timeout: Option<Duration>,
    /// Sent in the handshake so the server authorizes the connection against the first.
    pub namespaces: Vec<String>,
    /// Stay on the JSON envelope: offer no wire features. Document values and batch reads need
    /// features, so they are refused on such a connection.
    pub json_only: bool,
}

impl ConnectOptions {
    pub fn with_token(token: &str) -> ConnectOptions {
        ConnectOptions {
            token: Some(token.into()),
            ..Default::default()
        }
    }
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("token", &self.token.as_ref().map(|_| ".."))
            .field("tls", &self.tls.is_some())
            .field("request_timeout", &self.request_timeout)
            .field("namespaces", &self.namespaces)
            .field("json_only", &self.json_only)
            .finish()
    }
}

/// What to do with a document's value in a write.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum ValueChange {
    /// Leave the stored value as it is (through a replace too).
    #[default]
    Keep,
    /// Make this the document's value, whole.
    Set(SecretBytes),
    /// Remove the document's value.
    Clear,
}

/// One document write.
#[derive(Clone, Debug, PartialEq)]
pub struct DocWrite {
    pub doc_id: Uuid,
    /// The JSON object: merged over the stored JSON, or with `replace` the whole JSON.
    pub json: String,
    pub replace: bool,
    pub value: ValueChange,
}

impl DocWrite {
    pub fn new(doc_id: Uuid, json: impl Into<String>) -> DocWrite {
        DocWrite {
            doc_id,
            json: json.into(),
            replace: false,
            value: ValueChange::Keep,
        }
    }

    pub fn replace(mut self) -> DocWrite {
        self.replace = true;
        self
    }

    pub fn set_value(mut self, v: impl Into<SecretBytes>) -> DocWrite {
        self.value = ValueChange::Set(v.into());
        self
    }

    pub fn clear_value(mut self) -> DocWrite {
        self.value = ValueChange::Clear;
        self
    }

    fn op(&self) -> Op {
        let (value, value_mode) = match &self.value {
            ValueChange::Keep => (None, ValueMode::Keep),
            ValueChange::Set(v) if v.is_empty() => (None, ValueMode::Clear),
            ValueChange::Set(v) => (Some(v.clone()), ValueMode::Set),
            ValueChange::Clear => (None, ValueMode::Clear),
        };
        Op::Write {
            doc_id: self.doc_id,
            patch: self.json.clone(),
            replace: self.replace,
            value,
            value_mode,
        }
    }
}

/// A document as read: its JSON, its value, and the content hash of both - the token
/// [`Client::replace_if`] compares against, so a write cannot replace a value it did not read.
#[derive(Clone, Debug, PartialEq)]
pub struct Document {
    pub id: Uuid,
    pub json: String,
    pub value: Option<SecretBytes>,
    pub content_hash: Hash,
    /// The commit it was read at.
    pub commit: String,
}

/// One id's answer from [`Client::get_batch`].
#[derive(Clone, Debug, PartialEq)]
pub struct BatchEntry {
    pub id: Uuid,
    /// None when the document does not exist at the batch's commit. Under `hashes_only` the
    /// document's JSON is empty and its value None, but its content hash is there.
    pub document: Option<Document>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BatchOptions<'a> {
    /// Serve the batch only once the server's main contains this commit (read-your-writes).
    pub min_commit: Option<&'a str>,
    /// Content hashes only, no bodies: for repair scans.
    pub hashes_only: bool,
}

struct NsState {
    session_id: String,
    head: Hash,
}

/// A connection to a KDB server.
pub struct Client {
    conn: Conn,
    codec: Codec,
    features: Vec<String>,
    timeout: Duration,
    author: Uuid,
    namespaces: Mutex<HashMap<String, NsState>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("features", &self.features)
            .finish_non_exhaustive()
    }
}

const OFFERED: &[&str] = &[
    feature::BINARY_FRAMES,
    feature::DOC_GET_BATCH,
    feature::DOC_VALUES,
];

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

fn random_uuid() -> Uuid {
    Uuid(*uuid::Uuid::new_v4().as_bytes())
}

/// `tcp://host:port[?…]`, `tcps://host:port[?…]` or a bare `host:port`: (tls, host, host:port).
fn parse_addr(addr: &str) -> Result<(bool, String, String)> {
    let (tls, rest) = if let Some(r) = addr
        .strip_prefix("tcps://")
        .or_else(|| addr.strip_prefix("kdb+tcps://"))
    {
        (true, r)
    } else if let Some(r) = addr
        .strip_prefix("tcp://")
        .or_else(|| addr.strip_prefix("kdb+tcp://"))
    {
        (false, r)
    } else if addr.contains("://") {
        return Err(Error::Unsupported(format!(
            "address scheme of {addr:?}: this client dials tcp:// and tcps://"
        )));
    } else {
        (false, addr)
    };
    let hostport = rest.split(['?', '/']).next().unwrap_or_default().to_owned();
    let host = match hostport.rsplit_once(':') {
        Some((h, _)) => h.trim_start_matches('[').trim_end_matches(']').to_owned(),
        None => return Err(Error::Invalid(format!("address {addr:?} has no port"))),
    };
    Ok((tls, host, hostport))
}

impl Client {
    /// Dials `addr` and performs the handshake.
    pub async fn connect(addr: &str, opts: ConnectOptions) -> Result<Client> {
        let (tls, host, hostport) = parse_addr(addr)?;
        let tcp = TcpStream::connect(&hostport).await?;
        tcp.set_nodelay(true)?;
        let conn = if tls {
            let config = opts
                .tls
                .clone()
                .ok_or_else(|| Error::Invalid("tcps:// needs ConnectOptions::tls".into()))?;
            let name = opts.tls_server_name.clone().unwrap_or(host);
            let server_name = rustls::pki_types::ServerName::try_from(name)
                .map_err(|e| Error::Invalid(format!("TLS server name: {e}")))?;
            let stream = tokio_rustls::TlsConnector::from(config)
                .connect(server_name, tcp)
                .await?;
            Conn::new(stream)
        } else {
            Conn::new(tcp)
        };
        Client::handshake(conn, opts).await
    }

    /// Performs the handshake over an established stream - for a transport this crate does not
    /// dial itself.
    pub async fn over<S>(stream: S, opts: ConnectOptions) -> Result<Client>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
    {
        Client::handshake(Conn::new(stream), opts).await
    }

    async fn handshake(conn: Conn, opts: ConnectOptions) -> Result<Client> {
        let timeout = opts.request_timeout.unwrap_or(Duration::from_secs(30));
        let request = Handshake {
            node_id: "kdb-client-rs".into(),
            namespaces: opts.namespaces.clone(),
            max_frame_bytes: MAX_FRAME_BYTES as i64,
            token: opts.token.clone(),
            wire_features: if opts.json_only {
                vec![]
            } else {
                OFFERED.iter().map(|s| s.to_string()).collect()
            },
        };
        let msg = Message {
            header: Header::new(code::HANDSHAKE, conn.next_correlation()),
            body: Body::Handshake(request),
        };
        let reply = conn.request(Codec::default(), msg, timeout).await?;
        let Body::HandshakeAck(ack) = reply.body else {
            return Err(Error::Protocol(format!(
                "expected a handshake ack, got {:?}",
                reply.header.message_type
            )));
        };
        if !ack.accepted {
            return Err(Error::Rejected(
                ack.rejection_reason
                    .unwrap_or_else(|| "no reason given".into()),
            ));
        }
        if ack.negotiated_encoding != "JSON" {
            return Err(Error::Protocol(format!(
                "server negotiated {}",
                ack.negotiated_encoding
            )));
        }
        // Binary bodies only once the server says it reads them; every other feature needs them.
        let features: Vec<String> = if !opts.json_only
            && ack
                .wire_features
                .iter()
                .any(|f| f == feature::BINARY_FRAMES)
        {
            OFFERED
                .iter()
                .filter(|f| ack.wire_features.iter().any(|a| a == *f))
                .map(|s| s.to_string())
                .collect()
        } else {
            vec![]
        };
        Ok(Client {
            conn,
            codec: Codec {
                binary: features.iter().any(|f| f == feature::BINARY_FRAMES),
            },
            features,
            timeout,
            author: random_uuid(),
            namespaces: Mutex::new(HashMap::new()),
        })
    }

    /// The wire features the handshake agreed.
    pub fn wire_features(&self) -> &[String] {
        &self.features
    }

    fn has(&self, f: &str) -> bool {
        self.features.iter().any(|x| x == f)
    }

    fn require(&self, f: &str) -> Result<()> {
        if self.has(f) {
            Ok(())
        } else {
            Err(Error::Unsupported(format!(
                "the server did not agree the {f} wire feature"
            )))
        }
    }

    async fn request(&self, t: u16, body: Body) -> Result<Body> {
        let msg = Message {
            header: Header::new(t, self.conn.next_correlation()),
            body,
        };
        Ok(self.conn.request(self.codec, msg, self.timeout).await?.body)
    }

    /// The namespace's session id and last-seen head, opening the session on first use.
    async fn session(&self, ns: &str) -> Result<(String, Hash)> {
        if let Some(st) = self.namespaces.lock().unwrap().get(ns) {
            return Ok((st.session_id.clone(), st.head));
        }
        let reply = self
            .request(
                code::SESSION_BEGIN,
                Body::SessionBegin(SessionBegin {
                    namespace: ns.into(),
                    read_consistency: "READ_COMMITTED".into(),
                    ..Default::default()
                }),
            )
            .await?;
        let Body::SessionBeginAck(ack) = reply else {
            return Err(Error::Protocol("expected SESSION_BEGIN_ACK".into()));
        };
        if ack.session_id.is_empty() {
            return Err(Error::server(
                ack.error.as_deref().unwrap_or("session refused"),
                Some("UNAUTHORIZED"),
                None,
            ));
        }
        let head = if ack.head_hex.is_empty() {
            Hash::ZERO
        } else {
            Hash::from_hex(&ack.head_hex)?
        };
        self.namespaces.lock().unwrap().insert(
            ns.into(),
            NsState {
                session_id: ack.session_id.clone(),
                head,
            },
        );
        Ok((ack.session_id, head))
    }

    fn set_head(&self, ns: &str, head: Hash) {
        if let Some(st) = self.namespaces.lock().unwrap().get_mut(ns) {
            st.head = head;
        }
    }

    /// Reads one document: its JSON, value and content hash. None if there is no such document.
    pub async fn get(&self, ns: &str, id: &Uuid) -> Result<Option<Document>> {
        self.get_at(ns, id, "").await
    }

    /// [`Client::get`], served only once the server's main contains `min_commit`.
    pub async fn get_at(&self, ns: &str, id: &Uuid, min_commit: &str) -> Result<Option<Document>> {
        let reply = self
            .request(
                code::DOCUMENT_GET,
                Body::DocumentGet(DocumentGet {
                    namespace: ns.into(),
                    doc_id: id.to_string(),
                    min_commit: min_commit.into(),
                }),
            )
            .await?;
        let Body::DocumentGetResult(r) = reply else {
            return Err(Error::Protocol("expected DOCUMENT_GET_RESULT".into()));
        };
        if let Some(e) = r.error {
            return Err(Error::server(&e, r.error_code.as_deref(), r.retry_after_ms));
        }
        let Some(json) = r.json else { return Ok(None) };
        let content_hash = kdb_wire::content_hash(id, &json, r.value.as_ref().map(|v| v.expose()));
        Ok(Some(Document {
            id: *id,
            json,
            value: r.value,
            content_hash,
            commit: r.commit_hex,
        }))
    }

    /// Reads up to 256 documents at one commit, in `ids` order (repeats included).
    pub async fn get_batch(
        &self,
        ns: &str,
        ids: &[Uuid],
        opts: BatchOptions<'_>,
    ) -> Result<(Vec<BatchEntry>, String)> {
        self.require(feature::DOC_GET_BATCH)?;
        if ids.len() > MAX_DOCUMENT_GET_BATCH_IDS {
            return Err(Error::server(
                &format!(
                    "batch of {} ids exceeds {MAX_DOCUMENT_GET_BATCH_IDS}",
                    ids.len()
                ),
                Some("RESOURCE_EXHAUSTED"),
                None,
            ));
        }
        let reply = self
            .request(
                code::DOCUMENT_GET_BATCH,
                Body::DocumentGetBatch(DocumentGetBatch {
                    namespace: ns.into(),
                    ids: ids.to_vec(),
                    min_commit: opts.min_commit.unwrap_or_default().into(),
                    hashes_only: opts.hashes_only,
                }),
            )
            .await?;
        let Body::DocumentGetBatchResult(r) = reply else {
            return Err(Error::Protocol("expected DOCUMENT_GET_BATCH_RESULT".into()));
        };
        if !r.error.is_empty() {
            let code = (!r.error_code.is_empty()).then_some(r.error_code.as_str());
            return Err(Error::server(
                &r.error,
                code,
                (r.retry_after_ms > 0).then_some(r.retry_after_ms),
            ));
        }
        if r.entries.len() != ids.len() {
            return Err(Error::Protocol(format!(
                "batch of {} ids answered with {} entries",
                ids.len(),
                r.entries.len()
            )));
        }
        let mut out = Vec::with_capacity(ids.len());
        for (e, want) in r.entries.into_iter().zip(ids) {
            if e.id != *want {
                return Err(Error::Protocol(format!(
                    "batch entry {} answers {}",
                    e.id, want
                )));
            }
            let document = e.present.then(|| Document {
                id: e.id,
                json: e.json,
                value: e.value,
                content_hash: e.content_hash,
                commit: r.commit_hex.clone(),
            });
            out.push(BatchEntry { id: e.id, document });
        }
        Ok((out, r.commit_hex))
    }

    /// Writes unconditionally: the JSON merged over what is stored (never conflicts), and the
    /// value set, cleared or kept as `w` says. `w.replace` is not honoured here.
    pub async fn upsert(&self, ns: &str, w: DocWrite) -> Result<String> {
        let (value, value_mode) = match w.value {
            ValueChange::Keep => (None, ""),
            ValueChange::Set(v) if !v.is_empty() => (Some(v), "set"),
            ValueChange::Set(_) | ValueChange::Clear => (None, "clear"),
        };
        if !value_mode.is_empty() {
            self.require(feature::DOC_VALUES)?;
        }
        let (session_id, _) = self.session(ns).await?;
        let reply = self
            .request(
                code::UPSERT,
                Body::Upsert(Upsert {
                    namespace: ns.into(),
                    doc_id: w.doc_id.to_string(),
                    json: w.json,
                    session_id,
                    value,
                    value_mode: value_mode.into(),
                }),
            )
            .await?;
        let Body::UpsertResult(r) = reply else {
            return Err(Error::Protocol("expected UPSERT_RESULT".into()));
        };
        if let Some(e) = r.error {
            return Err(Error::server(&e, r.error_code.as_deref(), r.retry_after_ms));
        }
        Ok(r.commit_hex)
    }

    /// Creates the document - JSON and value in one commit - only if nothing is there.
    pub async fn put_if_absent(&self, ns: &str, w: DocWrite) -> Result<String> {
        self.commit(
            ns,
            vec![w],
            vec![Precondition {
                op_index: 0,
                kind: PreconditionKind::ExpectAbsent,
            }],
        )
        .await
    }

    /// Makes `w` the whole document (JSON replaced; value set, cleared or kept) only if the stored
    /// document's content hash - value included - is still `expected`.
    pub async fn replace_if(&self, ns: &str, w: DocWrite, expected: Hash) -> Result<String> {
        self.commit(
            ns,
            vec![w.replace()],
            vec![Precondition {
                op_index: 0,
                kind: PreconditionKind::ExpectContentHash(expected),
            }],
        )
        .await
    }

    /// Makes `w` the whole document only if some version of it exists.
    pub async fn replace_if_present(&self, ns: &str, w: DocWrite) -> Result<String> {
        self.commit(
            ns,
            vec![w.replace()],
            vec![Precondition {
                op_index: 0,
                kind: PreconditionKind::ExpectPresent,
            }],
        )
        .await
    }

    /// Read-modify-write under compare-and-set: `update` sees the current document (None if
    /// absent) and returns the write to make, or None to leave it. Retries up to `max_attempts`
    /// when another writer wins, re-reading each time, waiting the server's retry hint between.
    pub async fn compare_and_swap<F>(
        &self,
        ns: &str,
        id: &Uuid,
        max_attempts: usize,
        mut update: F,
    ) -> Result<Option<String>>
    where
        F: FnMut(Option<&Document>) -> Option<DocWrite>,
    {
        let mut last = None;
        for attempt in 0..max_attempts.max(1) {
            let current = self.get(ns, id).await?;
            let Some(write) = update(current.as_ref()) else {
                return Ok(None);
            };
            let result = match &current {
                None => self.put_if_absent(ns, write).await,
                Some(doc) => self.replace_if(ns, write, doc.content_hash).await,
            };
            match result {
                Ok(c) => return Ok(Some(c)),
                Err(e @ (Error::PreconditionFailed { .. } | Error::Conflict { .. })) => {
                    let wait = e.retry_after_ms().unwrap_or(0).max(5 << attempt.min(6)) as u64;
                    last = Some(e);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or(Error::Invalid("compare_and_swap ran no attempt".into())))
    }

    /// Deletes a document (a delete of nothing commits too).
    pub async fn delete(&self, ns: &str, id: &Uuid) -> Result<String> {
        self.commit_ops(ns, vec![Op::Delete { doc_id: *id }], vec![])
            .await
    }

    /// Commits `writes` together - all or nothing - with `preconditions` naming them by index.
    pub async fn commit(
        &self,
        ns: &str,
        writes: Vec<DocWrite>,
        preconditions: Vec<Precondition>,
    ) -> Result<String> {
        self.commit_ops(ns, writes.iter().map(DocWrite::op).collect(), preconditions)
            .await
    }

    async fn commit_ops(
        &self,
        ns: &str,
        ops: Vec<Op>,
        preconditions: Vec<Precondition>,
    ) -> Result<String> {
        let touches_values = ops
            .iter()
            .any(|op| matches!(op, Op::Write { value_mode, .. } if *value_mode != ValueMode::Keep));
        if touches_values {
            self.require(feature::DOC_VALUES)?;
        }
        let (session_id, head) = self.session(ns).await?;
        let tx = Transaction {
            id: random_uuid(),
            base_version: head,
            timestamp_micros: now_micros(),
            author_node_id: self.author,
            operations: ops,
            preconditions,
        };
        // Over binary bodies a value travels raw beside the transaction, never as base64.
        let (transaction_bytes, op_values) = if self.codec.binary {
            transaction::encode_split(&tx)?
        } else {
            (transaction::encode(&tx)?, Vec::new())
        };
        let reply = self
            .request(
                code::TX_COMMIT,
                Body::TxCommit(TxCommit {
                    namespace: ns.into(),
                    session_id,
                    transaction_bytes,
                    op_values,
                }),
            )
            .await?;
        match reply {
            Body::SqlResult(r) => {
                if let Some(e) = r.error {
                    return Err(Error::server(&e, r.error_code.as_deref(), r.retry_after_ms));
                }
                if !r.resolved_commit_hex.is_empty() {
                    self.set_head(ns, Hash::from_hex(&r.resolved_commit_hex)?);
                }
                Ok(r.resolved_commit_hex)
            }
            Body::ConflictReport(r) => Err(conflict_error(&r)),
            _ => Err(Error::Protocol(
                "expected SQL_RESULT or CONFLICT_REPORT".into(),
            )),
        }
    }
}

/// A CONFLICT_REPORT as an error: a failed precondition is its own error (the reason the write
/// was refused, whatever else the report lists); anything else is a conflict.
fn conflict_error(r: &ConflictReport) -> Error {
    let report: serde_json::Value = serde_json::from_slice(&r.report_bytes).unwrap_or_default();
    let conflicts = report["conflicts"].as_array().cloned().unwrap_or_default();
    for c in &conflicts {
        if c["operationType"] == "PRECONDITION_FAILED" {
            let actual = c["actualContentHash"]
                .as_str()
                .filter(|s| !s.is_empty())
                .and_then(|s| Hash::from_hex(s).ok());
            return Error::PreconditionFailed {
                doc_id: c["documentId"].as_str().unwrap_or_default().into(),
                actual_hash: actual,
                retry_after_ms: r.retry_after_ms,
            };
        }
    }
    Error::Conflict {
        doc_ids: conflicts
            .iter()
            .filter_map(|c| c["documentId"].as_str().map(str::to_owned))
            .collect(),
        retry_after_ms: r.retry_after_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        assert_eq!(
            parse_addr("tcp://127.0.0.1:9090?bind=true").unwrap(),
            (false, "127.0.0.1".into(), "127.0.0.1:9090".into())
        );
        assert_eq!(
            parse_addr("tcps://nas.local:9090").unwrap(),
            (true, "nas.local".into(), "nas.local:9090".into())
        );
        assert_eq!(
            parse_addr("[::1]:9090").unwrap(),
            (false, "::1".into(), "[::1]:9090".into())
        );
        assert!(parse_addr("ws://x:1").is_err());
        assert!(parse_addr("tcp://x").is_err());
    }

    #[test]
    fn conflict_reports() {
        let r = ConflictReport {
            report_bytes: br#"{"conflicts":[{"documentId":"d","operationType":"PRECONDITION_FAILED","actualContentHash":""}]}"#.to_vec(),
            retry_after_ms: Some(3),
            ..Default::default()
        };
        assert!(matches!(
            conflict_error(&r),
            Error::PreconditionFailed {
                actual_hash: None,
                retry_after_ms: Some(3),
                ..
            }
        ));
        let r = ConflictReport {
            report_bytes: br#"{"conflicts":[{"documentId":"d","operationType":"WRITE_WRITE"}]}"#
                .to_vec(),
            ..Default::default()
        };
        assert!(matches!(conflict_error(&r), Error::Conflict { .. }));
    }

    #[test]
    fn options_never_print_the_token() {
        let o = ConnectOptions::with_token("tok-secret");
        assert!(!format!("{o:?}").contains("tok-secret"));
    }
}
