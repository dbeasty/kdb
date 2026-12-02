//! Connections and the write sessions on them.
//!
//! A [`Link`] is one handshaken connection. The server orders the frames of one session, so a
//! client with one session per namespace runs one write at a time there, each waiting for the
//! fsync of the one before it, and no two share a group commit. Each link therefore keeps a small
//! pool of write sessions per namespace (`ConnectOptions::sessions_per_namespace`, default 8), the
//! way the TypeScript client does since PR #337 and the way Cassandra's and MongoDB's drivers keep
//! several requests in flight per process. Every write this client makes is self-contained - an
//! upsert, or a commit carrying its own transaction - so any session of the namespace may carry it.
//!
//! Sessions belong to the connection that opened them, so the pools live on the link and die with
//! it. A [`Slot`] holds the current link and, when the client dialled it itself, redials after
//! the transport is lost: the next request finds the link closed and gets a fresh one, with fresh
//! sessions.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kdb_wire::message::*;
use kdb_wire::Codec;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::conn::Conn;
use crate::{ConnectOptions, Error, Hash, Result};

/// One handshaken connection, with the features it agreed and its sessions.
pub(crate) struct Link {
    pub(crate) conn: Conn,
    pub(crate) codec: Codec,
    pub(crate) features: Vec<String>,
    max_sessions: usize,
    pools: Mutex<HashMap<String, Arc<NsPool>>>,
}

/// The write sessions one namespace has on one link.
struct NsPool {
    /// One permit per session the namespace may hold: bounds idle plus in-use sessions.
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<String>>,
    /// The commit the client last saw land in the namespace: the next transaction's base.
    head: Mutex<Option<Hash>>,
}

impl Link {
    pub(crate) fn new(
        conn: Conn,
        codec: Codec,
        features: Vec<String>,
        max_sessions: usize,
    ) -> Link {
        Link {
            conn,
            codec,
            features,
            max_sessions: max_sessions.max(1),
            pools: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn has(&self, f: &str) -> bool {
        self.features.iter().any(|x| x == f)
    }

    pub(crate) async fn request(&self, t: u16, body: Body, timeout: Duration) -> Result<Body> {
        let msg = Message {
            header: Header::new(t, self.conn.next_correlation()),
            body,
        };
        Ok(self.conn.request(self.codec, msg, timeout).await?.body)
    }

    fn pool(&self, ns: &str) -> Arc<NsPool> {
        self.pools
            .lock()
            .unwrap()
            .entry(ns.to_owned())
            .or_insert_with(|| {
                Arc::new(NsPool {
                    permits: Arc::new(Semaphore::new(self.max_sessions)),
                    idle: Mutex::new(Vec::new()),
                    head: Mutex::new(None),
                })
            })
            .clone()
    }

    /// A write session on `ns` for this caller alone: an idle one, a new one while the namespace
    /// has fewer than `max_sessions`, or else the first one another caller gives back.
    pub(crate) async fn acquire(&self, ns: &str, timeout: Duration) -> Result<Session> {
        let pool = self.pool(ns);
        let permit = tokio::time::timeout(timeout, pool.permits.clone().acquire_owned())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Closed)?;
        let reused = pool.idle.lock().unwrap().pop();
        let id = match reused {
            Some(id) => id,
            None => self.begin(ns, &pool, timeout).await?,
        };
        let head = pool.head.lock().unwrap().unwrap_or(Hash::ZERO);
        Ok(Session {
            pool,
            id,
            head,
            healthy: false,
            _permit: permit,
        })
    }

    async fn begin(&self, ns: &str, pool: &NsPool, timeout: Duration) -> Result<String> {
        let reply = self
            .request(
                code::SESSION_BEGIN,
                Body::SessionBegin(SessionBegin {
                    namespace: ns.into(),
                    read_consistency: "READ_COMMITTED".into(),
                    ..Default::default()
                }),
                timeout,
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
        let mut head = pool.head.lock().unwrap();
        if head.is_none() {
            *head = Some(if ack.head_hex.is_empty() {
                Hash::ZERO
            } else {
                Hash::from_hex(&ack.head_hex)?
            });
        }
        Ok(ack.session_id)
    }

    /// Records a commit the client saw land in `ns`.
    pub(crate) fn set_head(&self, ns: &str, head: Hash) {
        if let Some(p) = self.pools.lock().unwrap().get(ns) {
            *p.head.lock().unwrap() = Some(head);
        }
    }

    /// Fails whoever waits for a session here: the link is being replaced.
    fn close_pools(&self) {
        for p in self.pools.lock().unwrap().values() {
            p.permits.close();
        }
    }

    /// (idle, in use) sessions of `ns`, for tests.
    #[cfg(test)]
    pub(crate) fn sessions(&self, ns: &str) -> (usize, usize) {
        let p = self.pool(ns);
        let idle = p.idle.lock().unwrap().len();
        (idle, self.max_sessions - p.permits.available_permits())
    }
}

/// A write session leased from a namespace's pool. Dropped without [`Session::healthy`], it is
/// not reused - the server may still be working on what it carried, or it may be gone - and its
/// place goes to a fresh session.
pub(crate) struct Session {
    pool: Arc<NsPool>,
    pub(crate) id: String,
    pub(crate) head: Hash,
    healthy: bool,
    _permit: OwnedSemaphorePermit,
}

impl Session {
    /// The session may carry the next write: its last one was answered, and whatever the answer
    /// said, it left nothing pending on the session.
    pub(crate) fn healthy(mut self) {
        self.healthy = true;
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.healthy {
            self.pool
                .idle
                .lock()
                .unwrap()
                .push(std::mem::take(&mut self.id));
        }
    }
}

/// Whether a failed write leaves its session fit for the next one. A typed refusal - a failed
/// precondition, a conflict, a value too large, BUSY - was answered whole, and every write this
/// client makes carries its own transaction, so nothing is left pending. A timeout may still be
/// running on the server; a transport failure took the session with it; and a session the server
/// does not know is no use.
pub(crate) fn session_survives(e: &Error) -> bool {
    match e {
        Error::PreconditionFailed { .. } | Error::Conflict { .. } => true,
        Error::Server { .. } => !is_unknown_session(e),
        Error::Unsupported(_) | Error::Invalid(_) => true,
        _ => false,
    }
}

/// The server's refusal of a session id it does not hold (go/kdb/server/wire_listen.go).
pub(crate) fn is_unknown_session(e: &Error) -> bool {
    matches!(e, Error::Server { message, .. } if message.starts_with("unknown session"))
}

/// How to dial the server again after the transport is lost.
#[derive(Clone)]
pub(crate) enum Dialer {
    Tcp {
        addr: String,
        opts: ConnectOptions,
    },
    #[cfg(feature = "grpc")]
    Grpc {
        addr: String,
        tls: Option<crate::GrpcTls>,
        opts: ConnectOptions,
    },
}

impl Dialer {
    pub(crate) async fn dial(&self) -> Result<Link> {
        match self {
            Dialer::Tcp { addr, opts } => crate::dial_tcp(addr, opts).await,
            #[cfg(feature = "grpc")]
            Dialer::Grpc { addr, tls, opts } => crate::grpc::dial(addr, tls.clone(), opts).await,
        }
    }
}

/// The client's current link, and how to replace it.
pub(crate) struct Slot {
    current: Mutex<Arc<Link>>,
    dialer: Option<Dialer>,
    /// Held while redialling, so callers that find the link lost together dial once.
    redial: tokio::sync::Mutex<()>,
    redials: AtomicU64,
}

impl Slot {
    pub(crate) fn new(link: Link, dialer: Option<Dialer>) -> Slot {
        Slot {
            current: Mutex::new(Arc::new(link)),
            dialer,
            redial: tokio::sync::Mutex::new(()),
            redials: AtomicU64::new(0),
        }
    }

    pub(crate) fn redials(&self) -> u64 {
        self.redials.load(Ordering::Relaxed)
    }

    pub(crate) fn can_redial(&self) -> bool {
        self.dialer.is_some()
    }

    pub(crate) fn current(&self) -> Arc<Link> {
        self.current.lock().unwrap().clone()
    }

    /// The link to send on: the current one, or - when it is closed and this client can dial - a
    /// new one.
    pub(crate) async fn link(&self) -> Result<Arc<Link>> {
        let cur = self.current();
        if cur.conn.is_closed() && self.dialer.is_some() {
            return self.replace(&cur).await;
        }
        Ok(cur)
    }

    /// Gives up `dead` and dials a new link, unless another caller already replaced it.
    pub(crate) async fn replace(&self, dead: &Arc<Link>) -> Result<Arc<Link>> {
        let Some(dialer) = &self.dialer else {
            return Ok(self.current());
        };
        let _one_dialer = self.redial.lock().await;
        let cur = self.current();
        if !Arc::ptr_eq(&cur, dead) {
            return Ok(cur);
        }
        dead.conn.shutdown("replaced after a failed health check");
        dead.close_pools();
        let fresh = Arc::new(dialer.dial().await?);
        *self.current.lock().unwrap() = fresh.clone();
        self.redials.fetch_add(1, Ordering::Relaxed);
        Ok(fresh)
    }
}
