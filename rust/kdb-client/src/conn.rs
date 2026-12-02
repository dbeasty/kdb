//! One connection: a writer half behind a lock, and a reader task that reads frames and hands each
//! reply to the request waiting on its correlation id. Replies can arrive in any order, so many
//! requests may be in flight on one connection.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use kdb_wire::{codec, Codec, Message};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{oneshot, Mutex};

use crate::error::{Error, Result};

type Pending = StdMutex<HashMap<i32, oneshot::Sender<Result<Message>>>>;

pub(crate) struct Conn {
    writer: Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    pending: Arc<Pending>,
    closed: Arc<AtomicBool>,
    next: AtomicI32,
    reader: tokio::task::JoinHandle<()>,
}

impl Conn {
    pub(crate) fn new<S>(stream: S) -> Conn
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (r, w) = tokio::io::split(stream);
        let pending: Arc<Pending> = Arc::default();
        let closed = Arc::new(AtomicBool::new(false));
        let reader = tokio::spawn(read_loop(r, pending.clone(), closed.clone()));
        Conn {
            writer: Mutex::new(Box::new(w)),
            pending,
            closed,
            next: AtomicI32::new(1),
            reader,
        }
    }

    /// Whether the connection is gone: its reader saw the stream end or fail, or it was shut down.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Gives the connection up: whoever waits for a reply on it is failed now, and a request sent
    /// after this fails with [`Error::Closed`] without reaching the server.
    pub(crate) fn shutdown(&self, reason: &str) {
        self.reader.abort();
        fail_pending(&self.pending, &self.closed, reason);
    }

    pub(crate) fn next_correlation(&self) -> i32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Sends `msg` and waits for the reply with the same correlation id.
    pub(crate) async fn request(
        &self,
        codec: Codec,
        msg: Message,
        timeout: Duration,
    ) -> Result<Message> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let corr = msg.header.correlation_id;
        let frame = codec.encode(&msg)?;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(corr, tx);
        // The reader may have failed between the check above and the insert, after draining.
        if self.closed.load(Ordering::Acquire) {
            self.pending.lock().unwrap().remove(&corr);
            return Err(Error::Closed);
        }
        let sent = async {
            let mut w = self.writer.lock().await;
            w.write_all(&frame).await?;
            w.flush().await
        }
        .await;
        if let Err(e) = sent {
            self.pending.lock().unwrap().remove(&corr);
            return Err(Error::Io(e));
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(Error::Closed),
            Err(_) => {
                self.pending.lock().unwrap().remove(&corr);
                Err(Error::Timeout)
            }
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

async fn read_loop<R: AsyncRead + Unpin>(mut r: R, pending: Arc<Pending>, closed: Arc<AtomicBool>) {
    let failure = loop {
        let mut prefix = [0u8; 4];
        if let Err(e) = r.read_exact(&mut prefix).await {
            break Error::Io(e);
        }
        let total = match codec::frame_length(&prefix) {
            Ok(n) => n,
            Err(e) => break Error::Wire(e),
        };
        let mut frame = vec![0u8; total];
        frame[..4].copy_from_slice(&prefix);
        if let Err(e) = r.read_exact(&mut frame[4..]).await {
            break Error::Io(e);
        }
        let msg = codec::decode(&frame);
        // A frame that will not decode still names its correlation id: fail that request alone.
        let corr = i32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]);
        let waiter = pending.lock().unwrap().remove(&corr);
        if let Some(tx) = waiter {
            let _ = tx.send(msg.map_err(Error::Wire));
        }
    };
    fail_pending(&pending, &closed, &failure.to_string());
}

fn fail_pending(pending: &Pending, closed: &AtomicBool, reason: &str) {
    closed.store(true, Ordering::Release);
    let waiters: Vec<_> = pending.lock().unwrap().drain().map(|(_, tx)| tx).collect();
    for tx in waiters {
        let _ = tx.send(Err(Error::Protocol(format!("connection lost: {reason}"))));
    }
}
