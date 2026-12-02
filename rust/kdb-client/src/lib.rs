#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

mod conn;
mod error;
#[cfg(feature = "grpc")]
mod grpc;
mod pool;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kdb_wire::message::*;
use kdb_wire::transaction::{self, Op, Precondition, PreconditionKind, Transaction, ValueMode};
use kdb_wire::{feature, Codec, MAX_DOCUMENT_GET_BATCH_IDS, MAX_FRAME_BYTES};
use tokio::net::TcpStream;

pub use error::{Error, ErrorCode, Result};
#[cfg(feature = "grpc")]
pub use grpc::{Frame as GrpcFrame, GrpcTls};
pub use kdb_wire::{Hash, SecretBytes, SecretString, Uuid};
/// The rustls this crate is built with: build [`ConnectOptions::tls`] with it.
pub use tokio_rustls::rustls;

use conn::Conn;
use pool::{Dialer, Link, Session, Slot};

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
    /// How many server sessions one namespace may use for writes at once; at least 1, and
    /// [`DEFAULT_SESSIONS_PER_NAMESPACE`] (8) when unset. The server orders the frames of one
    /// session, so with a single session writes to a namespace run one at a time.
    pub sessions_per_namespace: Option<usize>,
    /// Do not redial after the transport is lost: every request after it fails, and the caller
    /// connects again itself.
    pub no_reconnect: bool,
    /// Check the connection this often in the background (see [`Client::health_check`]), so a
    /// dead or silent one is replaced before a request finds it. Off when unset; only a client
    /// that can redial runs it.
    pub health_check_interval: Option<Duration>,
}

impl ConnectOptions {
    /// Options that present `token` (an access token, `kdbt_…`) in the handshake.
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
            .field("sessions_per_namespace", &self.sessions_per_namespace)
            .field("no_reconnect", &self.no_reconnect)
            .field("health_check_interval", &self.health_check_interval)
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
    /// The document written.
    pub doc_id: Uuid,
    /// The JSON object: merged over the stored JSON, or with `replace` the whole JSON.
    pub json: String,
    /// The JSON replaces the stored JSON instead of merging over it.
    pub replace: bool,
    /// What happens to the document's value.
    pub value: ValueChange,
}

impl DocWrite {
    /// A write of `json` at `doc_id`, merged over the stored JSON, leaving the value as it is.
    pub fn new(doc_id: Uuid, json: impl Into<String>) -> DocWrite {
        DocWrite {
            doc_id,
            json: json.into(),
            replace: false,
            value: ValueChange::Keep,
        }
    }

    /// Makes the JSON replace the stored JSON whole.
    pub fn replace(mut self) -> DocWrite {
        self.replace = true;
        self
    }

    /// Makes `v` the document's value. An empty value clears it.
    pub fn set_value(mut self, v: impl Into<SecretBytes>) -> DocWrite {
        self.value = ValueChange::Set(v.into());
        self
    }

    /// Removes the document's value.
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
    /// The document's id.
    pub id: Uuid,
    /// Its JSON object.
    pub json: String,
    /// Its value, raw, when it has one. `Debug` shows only its length.
    pub value: Option<SecretBytes>,
    /// The SHA-256 of id, JSON and value together ([`kdb_wire::content_hash`]).
    pub content_hash: Hash,
    /// The commit it was read at.
    pub commit: String,
}

/// One id's answer from [`Client::get_batch`].
#[derive(Clone, Debug, PartialEq)]
pub struct BatchEntry {
    /// The id asked for.
    pub id: Uuid,
    /// None when the document does not exist at the batch's commit. Under `hashes_only` the
    /// document's JSON is empty and its value None, but its content hash is there.
    pub document: Option<Document>,
}

/// How [`Client::get_batch`] reads.
#[derive(Clone, Copy, Debug, Default)]
pub struct BatchOptions<'a> {
    /// Serve the batch only once the server's main contains this commit (read-your-writes).
    pub min_commit: Option<&'a str>,
    /// Content hashes only, no bodies: for repair scans.
    pub hashes_only: bool,
}

/// A connection to a KDB server, with a pool of write sessions per namespace.
///
/// `Client` is `Send + Sync`: share it (in an `Arc`) between tasks, and their requests travel
/// together on its one connection, each with its own correlation id. Writes to a namespace run on
/// up to [`ConnectOptions::sessions_per_namespace`] server sessions at once, so they can share a
/// group commit instead of queueing behind each other's fsync.
///
/// A client that dialled the server itself ([`Client::connect`], `Client::connect_grpc`) redials
/// when the transport is lost: the next request gets a new connection, with new sessions. A request
/// that never reached the server runs again on it, and so does a read that was in flight; a write
/// that was in flight is not repeated (it may have committed) and fails with the transport error.
pub struct Client {
    slot: Arc<Slot>,
    timeout: Duration,
    author: Uuid,
    /// The namespace a health check reads in: the first of [`ConnectOptions::namespaces`].
    probe_ns: String,
    keepalive: Option<tokio::task::JoinHandle<()>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("features", &self.slot.current().features)
            .field("redials", &self.slot.can_redial())
            .finish_non_exhaustive()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let Some(k) = &self.keepalive {
            k.abort();
        }
    }
}

const OFFERED: &[&str] = &[
    feature::BINARY_FRAMES,
    feature::DOC_GET_BATCH,
    feature::DOC_VALUES,
];

/// Server sessions per namespace for writes, when [`ConnectOptions::sessions_per_namespace`] is
/// unset - the TypeScript client's default too.
pub const DEFAULT_SESSIONS_PER_NAMESPACE: usize = 8;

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

/// Dials `tcp://` or `tcps://` and performs the handshake.
pub(crate) async fn dial_tcp(addr: &str, opts: &ConnectOptions) -> Result<Link> {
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
    handshake(conn, opts).await
}

fn request_timeout(opts: &ConnectOptions) -> Duration {
    opts.request_timeout.unwrap_or(Duration::from_secs(30))
}

/// The handshake on a new connection: the token, the namespaces, the wire features to offer.
pub(crate) async fn handshake(conn: Conn, opts: &ConnectOptions) -> Result<Link> {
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
    let reply = conn
        .request(Codec::default(), msg, request_timeout(opts))
        .await?;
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
    let codec = Codec {
        binary: features.iter().any(|f| f == feature::BINARY_FRAMES),
    };
    let sessions = opts
        .sessions_per_namespace
        .unwrap_or(DEFAULT_SESSIONS_PER_NAMESPACE);
    Ok(Link::new(conn, codec, features, sessions))
}

fn unsupported(f: &str) -> Error {
    Error::Unsupported(format!("the server did not agree the {f} wire feature"))
}

/// Makes a write's request for the session it runs on.
type Build<'a> = &'a (dyn Fn(&Link, &Session) -> Result<(u16, Body)> + Send + Sync);
/// Reads the answer to a write into its result.
type Interpret<'a, T> = &'a (dyn Fn(&Link, Body) -> Result<T> + Send + Sync);

impl Client {
    /// Dials `addr` - `tcp://host:port`, `tcps://host:port` (with [`ConnectOptions::tls`]) or a
    /// bare `host:port` - and performs the handshake.
    pub async fn connect(addr: &str, opts: ConnectOptions) -> Result<Client> {
        let link = dial_tcp(addr, &opts).await?;
        let dialer = (!opts.no_reconnect).then(|| Dialer::Tcp {
            addr: addr.to_owned(),
            opts: opts.clone(),
        });
        Ok(Client::from_link(link, dialer, &opts))
    }

    /// Performs the handshake over an established stream - for a transport this crate does not
    /// dial itself. Such a client cannot redial: once the stream ends, every request fails with
    /// [`Error::Closed`].
    pub async fn over<S>(stream: S, opts: ConnectOptions) -> Result<Client>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
    {
        let link = handshake(Conn::new(stream), &opts).await?;
        Ok(Client::from_link(link, None, &opts))
    }

    pub(crate) fn from_link(link: Link, dialer: Option<Dialer>, opts: &ConnectOptions) -> Client {
        let slot = Arc::new(Slot::new(link, dialer));
        let timeout = request_timeout(opts);
        let probe_ns = opts.namespaces.first().cloned().unwrap_or_default();
        let background_ns = probe_ns.clone();
        let keepalive = match opts.health_check_interval {
            Some(every) if slot.can_redial() && !every.is_zero() => {
                let weak = Arc::downgrade(&slot);
                Some(tokio::spawn(async move {
                    let mut tick = tokio::time::interval(every);
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    tick.tick().await;
                    loop {
                        tick.tick().await;
                        let Some(slot) = weak.upgrade() else { return };
                        // A failed check is retried on the next tick; requests redial on their own.
                        let _ = check(&slot, &background_ns, timeout).await;
                    }
                }))
            }
            _ => None,
        };
        Client {
            slot,
            timeout,
            author: random_uuid(),
            probe_ns,
            keepalive,
        }
    }

    /// The wire features the handshake agreed (on the current connection).
    pub fn wire_features(&self) -> Vec<String> {
        self.slot.current().features.clone()
    }

    /// How many times this client has replaced a lost connection with a new one.
    pub fn reconnects(&self) -> u64 {
        self.slot.redials()
    }

    /// Checks the connection with one round trip, and replaces it if it is gone or does not
    /// answer within the request timeout. `Ok` means the server answered - on the old
    /// connection or a new one. [`ConnectOptions::health_check_interval`] runs this in the
    /// background.
    pub async fn health_check(&self) -> Result<()> {
        check(&self.slot, &self.probe_ns, self.timeout).await
    }

    /// Whether a failed attempt on `link` may run again on a new one: this client can redial, the
    /// link is gone, and the request never reached the server - or reading twice is harmless.
    fn again(&self, link: &Link, e: &Error, idempotent: bool) -> bool {
        self.slot.can_redial()
            && link.conn.is_closed()
            && (idempotent || matches!(e, Error::Closed))
    }

    /// One read, run again on a new connection if the transport is lost under it.
    async fn read(&self, t: u16, body: Body, need: Option<&str>) -> Result<Body> {
        let mut retried = false;
        loop {
            let link = self.slot.link().await?;
            if let Some(f) = need.filter(|f| !link.has(f)) {
                return Err(unsupported(f));
            }
            match link.request(t, body.clone(), self.timeout).await {
                Err(e) if !retried && self.again(&link, &e, true) => retried = true,
                r => return r,
            }
        }
    }

    /// One write on a session leased from the namespace's pool. `build` makes the request for the
    /// session; `interpret` reads the answer. A write that never reached the server - the link
    /// was gone, or the server did not know the session - runs once more on a fresh one.
    async fn write<T>(
        &self,
        ns: &str,
        needs_values: bool,
        build: Build<'_>,
        interpret: Interpret<'_, T>,
    ) -> Result<T> {
        let mut retried = false;
        loop {
            let link = self.slot.link().await?;
            if needs_values && !link.has(feature::DOC_VALUES) {
                return Err(unsupported(feature::DOC_VALUES));
            }
            let session = match link.acquire(ns, self.timeout).await {
                Ok(s) => s,
                // Opening a session again is harmless.
                Err(e) if !retried && self.again(&link, &e, true) => {
                    retried = true;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let (t, body) = build(&link, &session)?;
            let result = match link.request(t, body, self.timeout).await {
                Ok(reply) => interpret(&link, reply),
                Err(e) => Err(e),
            };
            match result {
                Ok(v) => {
                    session.healthy();
                    return Ok(v);
                }
                Err(e) => {
                    if pool::session_survives(&e) {
                        session.healthy();
                    } else {
                        drop(session);
                    }
                    let unsent = pool::is_unknown_session(&e) || self.again(&link, &e, false);
                    if !retried && unsent {
                        retried = true;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Reads one document: its JSON, value and content hash. None if there is no such document.
    pub async fn get(&self, ns: &str, id: &Uuid) -> Result<Option<Document>> {
        self.get_at(ns, id, "").await
    }

    /// [`Client::get`], served only once the server's main contains `min_commit`.
    pub async fn get_at(&self, ns: &str, id: &Uuid, min_commit: &str) -> Result<Option<Document>> {
        let reply = self
            .read(
                code::DOCUMENT_GET,
                Body::DocumentGet(DocumentGet {
                    namespace: ns.into(),
                    doc_id: id.to_string(),
                    min_commit: min_commit.into(),
                }),
                None,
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

    /// Reads up to 256 documents at one commit, in `ids` order (repeats included). Returns the
    /// entries and the commit they were read at.
    pub async fn get_batch(
        &self,
        ns: &str,
        ids: &[Uuid],
        opts: BatchOptions<'_>,
    ) -> Result<(Vec<BatchEntry>, String)> {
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
            .read(
                code::DOCUMENT_GET_BATCH,
                Body::DocumentGetBatch(DocumentGetBatch {
                    namespace: ns.into(),
                    ids: ids.to_vec(),
                    min_commit: opts.min_commit.unwrap_or_default().into(),
                    hashes_only: opts.hashes_only,
                }),
                Some(feature::DOC_GET_BATCH),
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
    /// value set, cleared or kept as `w` says. `w.replace` is not honoured here. Returns the
    /// commit.
    pub async fn upsert(&self, ns: &str, w: DocWrite) -> Result<String> {
        let (value, value_mode) = match &w.value {
            ValueChange::Keep => (None, ""),
            ValueChange::Set(v) if !v.is_empty() => (Some(v.clone()), "set"),
            ValueChange::Set(_) | ValueChange::Clear => (None, "clear"),
        };
        let build = |_: &Link, s: &Session| {
            Ok((
                code::UPSERT,
                Body::Upsert(Upsert {
                    namespace: ns.into(),
                    doc_id: w.doc_id.to_string(),
                    json: w.json.clone(),
                    session_id: s.id.clone(),
                    value: value.clone(),
                    value_mode: value_mode.into(),
                }),
            ))
        };
        let interpret = |_: &Link, reply: Body| {
            let Body::UpsertResult(r) = reply else {
                return Err(Error::Protocol("expected UPSERT_RESULT".into()));
            };
            if let Some(e) = r.error {
                return Err(Error::server(&e, r.error_code.as_deref(), r.retry_after_ms));
            }
            Ok(r.commit_hex)
        };
        self.write(ns, !value_mode.is_empty(), &build, &interpret)
            .await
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
        let id = random_uuid();
        let build = |link: &Link, s: &Session| {
            let tx = Transaction {
                id,
                base_version: s.head,
                timestamp_micros: now_micros(),
                author_node_id: self.author,
                operations: ops.clone(),
                preconditions: preconditions.clone(),
            };
            // Over binary bodies a value travels raw beside the transaction, never as base64.
            let (transaction_bytes, op_values) = if link.codec.binary {
                transaction::encode_split(&tx)?
            } else {
                (transaction::encode(&tx)?, Vec::new())
            };
            Ok((
                code::TX_COMMIT,
                Body::TxCommit(TxCommit {
                    namespace: ns.into(),
                    session_id: s.id.clone(),
                    transaction_bytes,
                    op_values,
                }),
            ))
        };
        let interpret = |link: &Link, reply: Body| match reply {
            Body::SqlResult(r) => {
                if let Some(e) = r.error {
                    return Err(Error::server(&e, r.error_code.as_deref(), r.retry_after_ms));
                }
                if !r.resolved_commit_hex.is_empty() {
                    link.set_head(ns, Hash::from_hex(&r.resolved_commit_hex)?);
                }
                Ok(r.resolved_commit_hex)
            }
            Body::ConflictReport(r) => Err(conflict_error(&r)),
            _ => Err(Error::Protocol(
                "expected SQL_RESULT or CONFLICT_REPORT".into(),
            )),
        };
        self.write(ns, touches_values, &build, &interpret).await
    }

    /// (idle, in use) write sessions of `ns` on the current connection, for tests.
    #[cfg(test)]
    fn sessions(&self, ns: &str) -> (usize, usize) {
        self.slot.current().sessions(ns)
    }
}

/// One health check: a round trip on the link - a read of the nil document, whose every answer,
/// a refusal included, shows the server is there - and a new link if it does not come back.
async fn check(slot: &Slot, probe_ns: &str, timeout: Duration) -> Result<()> {
    let probe = || {
        Body::DocumentGet(DocumentGet {
            namespace: probe_ns.into(),
            doc_id: Uuid::NIL.to_string(),
            min_commit: String::new(),
        })
    };
    let link = slot.link().await?;
    match link.request(code::DOCUMENT_GET, probe(), timeout).await {
        Ok(_) => Ok(()),
        Err(e) if !slot.can_redial() => Err(e),
        Err(_) => {
            let link = slot.replace(&link).await?;
            link.request(code::DOCUMENT_GET, probe(), timeout)
                .await
                .map(|_| ())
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
    use std::sync::atomic::Ordering;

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

    /// What a caller might log - a write, a document read, a batch entry, an error, the options
    /// and the gRPC TLS settings - never prints a value, a token or a private key.
    #[tokio::test]
    async fn nothing_a_caller_logs_prints_a_secret() {
        const VALUE: &[u8] = b"value-s3cret-bytes-0042";
        let secrets = [
            String::from_utf8_lossy(VALUE).into_owned(),
            format!("{:?}", &VALUE[2..12])
                .trim_matches(['[', ']'])
                .to_owned(),
            "tok-s3cret".to_owned(),
            "PRIVATE-KEY-MATERIAL".to_owned(),
        ];
        let id = random_uuid();
        let doc = Document {
            id,
            json: "{}".into(),
            value: Some(VALUE.to_vec().into()),
            content_hash: Hash::ZERO,
            commit: String::new(),
        };
        let mut printed = vec![
            format!("{:?}", DocWrite::new(id, "{}").set_value(VALUE.to_vec())),
            format!("{doc:?}"),
            format!(
                "{:#?}",
                BatchEntry {
                    id,
                    document: Some(doc.clone())
                }
            ),
            format!(
                "{:?}",
                ConnectOptions {
                    tls_server_name: Some("x".into()),
                    ..ConnectOptions::with_token("tok-s3cret")
                }
            ),
        ];
        let (c, _) = pooled(2).await;
        printed.push(format!("{c:?}"));
        #[cfg(feature = "grpc")]
        printed.push(format!(
            "{:?}",
            GrpcTls {
                ca_pem: b"ca".to_vec(),
                client_cert_pem: Some(b"cert".to_vec()),
                client_key_pem: Some(b"PRIVATE-KEY-MATERIAL".to_vec()),
                domain: None,
            }
        ));
        for e in [
            Error::PreconditionFailed {
                doc_id: id.to_string(),
                actual_hash: Some(Hash::ZERO),
                retry_after_ms: None,
            },
            Error::server("refused", Some("VALUE_TOO_LARGE"), None),
        ] {
            printed.push(format!("{e} {e:?}"));
        }
        for p in &printed {
            for s in &secrets {
                assert!(!p.contains(s.as_str()), "{p} prints {s:?}");
            }
        }
    }

    /// A server in memory that speaks just enough of the protocol to watch the pool: it opens
    /// sessions, answers upserts after a pause, and records whether two writes ever shared a
    /// session at once.
    mod fake {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use kdb_wire::message::*;
        use kdb_wire::{codec, feature, Codec, Message};
        use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

        #[derive(Default)]
        pub struct Server {
            pub opened: AtomicUsize,
            busy: Mutex<HashSet<String>>,
            pub shared_a_session: AtomicBool,
            in_flight: AtomicUsize,
            pub peak: AtomicUsize,
            /// The next upsert is told its session is unknown.
            pub forget_next: AtomicBool,
            /// The next upsert is refused BUSY.
            pub busy_next: AtomicBool,
        }

        impl Server {
            async fn answer(&self, msg: Message) -> Option<Message> {
                let corr = msg.header.correlation_id;
                let body = match msg.body {
                    Body::Handshake(_) => {
                        return Some(Message {
                            header: Header::new(0x02, corr),
                            body: Body::HandshakeAck(HandshakeAck {
                                accepted: true,
                                negotiated_encoding: "JSON".into(),
                                protocol_version: 1,
                                wire_features: vec![
                                    feature::BINARY_FRAMES.into(),
                                    feature::DOC_VALUES.into(),
                                ],
                                ..Default::default()
                            }),
                        })
                    }
                    Body::SessionBegin(b) => {
                        let n = self.opened.fetch_add(1, Ordering::SeqCst);
                        Body::SessionBeginAck(SessionBeginAck {
                            namespace: b.namespace,
                            session_id: format!("s{n}"),
                            read_consistency: "READ_COMMITTED".into(),
                            ..Default::default()
                        })
                    }
                    Body::Upsert(u) => {
                        if !self.busy.lock().unwrap().insert(u.session_id.clone()) {
                            self.shared_a_session.store(true, Ordering::SeqCst);
                        }
                        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        self.peak.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        self.in_flight.fetch_sub(1, Ordering::SeqCst);
                        self.busy.lock().unwrap().remove(&u.session_id);
                        let mut r = UpsertResult {
                            namespace: u.namespace,
                            commit_hex: "00".repeat(32),
                            ..Default::default()
                        };
                        if self.forget_next.swap(false, Ordering::SeqCst) {
                            r.error = Some(format!("unknown session: {}", u.session_id));
                        } else if self.busy_next.swap(false, Ordering::SeqCst) {
                            r.error = Some("overloaded".into());
                            r.error_code = Some("BUSY".into());
                            r.retry_after_ms = Some(1);
                        }
                        Body::UpsertResult(r)
                    }
                    _ => return None,
                };
                let t = match &body {
                    Body::SessionBeginAck(_) => code::SESSION_BEGIN_ACK,
                    _ => code::UPSERT_RESULT,
                };
                Some(Message {
                    header: Header::new(t, corr),
                    body,
                })
            }
        }

        /// Starts `server` on an in-memory stream and returns the client's end.
        pub fn serve(server: Arc<Server>) -> DuplexStream {
            let (client, end) = tokio::io::duplex(1 << 16);
            let (mut r, mut w) = tokio::io::split(end);
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
            tokio::spawn(async move {
                while let Some(frame) = rx.recv().await {
                    if w.write_all(&frame).await.is_err() {
                        return;
                    }
                }
            });
            tokio::spawn(async move {
                loop {
                    let mut prefix = [0u8; 4];
                    if r.read_exact(&mut prefix).await.is_err() {
                        return;
                    }
                    let n = codec::frame_length(&prefix).unwrap();
                    let mut frame = vec![0u8; n];
                    frame[..4].copy_from_slice(&prefix);
                    r.read_exact(&mut frame[4..]).await.unwrap();
                    let msg = codec::decode(&frame).unwrap();
                    let (server, tx) = (server.clone(), tx.clone());
                    tokio::spawn(async move {
                        if let Some(reply) = server.answer(msg).await {
                            let _ = tx.send(Codec { binary: true }.encode(&reply).unwrap());
                        }
                    });
                }
            });
            client
        }
    }

    async fn pooled(sessions: usize) -> (Arc<Client>, Arc<fake::Server>) {
        let server = Arc::new(fake::Server::default());
        let opts = ConnectOptions {
            sessions_per_namespace: Some(sessions),
            ..Default::default()
        };
        let c = Client::over(fake::serve(server.clone()), opts)
            .await
            .unwrap();
        (Arc::new(c), server)
    }

    async fn write_many(c: &Arc<Client>, n: usize) {
        let tasks: Vec<_> = (0..n)
            .map(|i| {
                let c = c.clone();
                tokio::spawn(async move {
                    c.upsert(
                        "ns",
                        DocWrite::new(random_uuid(), format!(r#"{{"i":{i}}}"#)),
                    )
                    .await
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap().unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_pool_is_bounded_and_one_write_holds_a_session() {
        let (c, server) = pooled(3).await;
        write_many(&c, 24).await;
        assert_eq!(server.opened.load(Ordering::SeqCst), 3);
        assert_eq!(
            server.peak.load(Ordering::SeqCst),
            3,
            "writes ran in parallel"
        );
        assert!(!server.shared_a_session.load(Ordering::SeqCst));
        assert_eq!(c.sessions("ns"), (3, 0), "every session went back idle");
        // A second burst reuses them.
        write_many(&c, 6).await;
        assert_eq!(server.opened.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_session_runs_writes_one_at_a_time() {
        let (c, server) = pooled(1).await;
        write_many(&c, 5).await;
        assert_eq!(server.opened.load(Ordering::SeqCst), 1);
        assert_eq!(server.peak.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_session_the_server_forgot_is_replaced_and_the_write_runs_again() {
        let (c, server) = pooled(4).await;
        write_many(&c, 1).await;
        server.forget_next.store(true, Ordering::SeqCst);
        c.upsert("ns", DocWrite::new(random_uuid(), "{}"))
            .await
            .expect("ran again on a fresh session");
        assert_eq!(server.opened.load(Ordering::SeqCst), 2);
        assert_eq!(c.sessions("ns"), (1, 0), "the forgotten session is gone");
    }

    #[tokio::test]
    async fn a_typed_refusal_keeps_the_session() {
        let (c, server) = pooled(4).await;
        server.busy_next.store(true, Ordering::SeqCst);
        let e = c
            .upsert("ns", DocWrite::new(random_uuid(), "{}"))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &e,
                Error::Server {
                    code: Some(ErrorCode::Busy),
                    ..
                }
            ),
            "{e:?}"
        );
        assert_eq!(e.retry_after_ms(), Some(1));
        write_many(&c, 1).await;
        assert_eq!(server.opened.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_cancelled_write_does_not_return_its_session() {
        let (c, server) = pooled(2).await;
        let w = c.upsert("ns", DocWrite::new(random_uuid(), "{}"));
        assert!(tokio::time::timeout(Duration::from_millis(5), w)
            .await
            .is_err());
        assert_eq!(c.sessions("ns"), (0, 0));
        write_many(&c, 1).await;
        assert_eq!(server.opened.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn session_health() {
        use pool::session_survives;
        assert!(session_survives(&Error::Conflict {
            doc_ids: vec![],
            retry_after_ms: None
        }));
        assert!(session_survives(&Error::server("x", Some("BUSY"), None)));
        assert!(!session_survives(&Error::server(
            "unknown session: s1",
            None,
            None
        )));
        assert!(!session_survives(&Error::Timeout));
        assert!(!session_survives(&Error::Closed));
    }
}
