//! The Rust client against a real kdb-service: RBAC on, a bootstrapped user and access token, and
//! document values turned on - the setup passwordjar's KdbBackend runs against.
//!
//! The server is `go/bin/kdb-service` (build it with `cd go && go build -o bin/kdb-service
//! ./cmd/kdb-service`), or the binary `KDB_SERVICE_BIN` names. Without one the test fails: it is
//! the only thing that proves this client and the Go server agree.

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use std::sync::Arc;

use kdb_client::{BatchOptions, Client, ConnectOptions, DocWrite, Error, ErrorCode, Uuid};

const NS: &str = "vault/items";

struct Server {
    child: Child,
    addr: String,
    token: String,
    bin: PathBuf,
    args: Vec<String>,
    port: u16,
    _dir: TempDir,
}

impl Server {
    /// Kills the server and starts it again on the same data and port: every connection to it,
    /// and every session on them, is gone.
    async fn restart(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.child = Command::new(&self.bin)
            .args(&self.args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("restart kdb-service");
        wait_listening(self.port).await;
    }
}

async fn wait_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "kdb-service did not start listening on {port}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn service_bin() -> PathBuf {
    if let Ok(p) = std::env::var("KDB_SERVICE_BIN") {
        return PathBuf::from(p);
    }
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../go/bin/kdb-service");
    assert!(
        p.exists(),
        "no kdb-service at {}: build it (cd go && go build -o bin/kdb-service ./cmd/kdb-service) or set KDB_SERVICE_BIN",
        p.display()
    );
    p
}

fn run(bin: &PathBuf, args: &[&str]) -> String {
    let out = Command::new(bin)
        .args(args)
        .output()
        .expect("run kdb-service");
    assert!(
        out.status.success(),
        "kdb-service {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Bootstraps a durable RBAC registry - a role over vault/*, a user holding it, an access token -
/// and starts kdb-service on it with document values capped at `value_kb`.
async fn start_server(value_kb: u32) -> Server {
    let bin = service_bin();
    let dir = std::env::temp_dir().join(format!("kdb-rust-interop-{}", new_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    run(
        &bin,
        &[
            "user",
            "role",
            "--data-dir",
            d,
            "--role",
            "vault",
            "--grants",
            "read:vault/*,write:vault/*",
        ],
    );
    run(
        &bin,
        &[
            "user",
            "create",
            "--data-dir",
            d,
            "--user",
            "vw",
            "--password",
            "vw-pw",
            "--roles",
            "vault",
        ],
    );
    let created = run(
        &bin,
        &[
            "token",
            "create",
            "--data-dir",
            d,
            "--user",
            "vw",
            "--label",
            "rust-interop",
        ],
    );
    let token = created.lines().last().unwrap().trim().to_owned();
    assert!(
        token.starts_with("kdbt_"),
        "unexpected token output: {created}"
    );

    let port = free_port();
    let sql = format!("tcp://127.0.0.1:{port}?bind=true");
    let kb = value_kb.to_string();
    let args: Vec<String> = [
        "--data-dir",
        d,
        "--rbac",
        "--namespace",
        NS,
        "--sql-addr",
        &sql,
        "--peer-addr",
        "",
        "--stream-addr",
        "",
        "--admin-addr",
        "",
        "--control-addr",
        "",
        "--document-value-max-kb",
        &kb,
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let child = Command::new(&bin)
        .args(&args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start kdb-service");
    let server = Server {
        child,
        addr: format!("tcp://127.0.0.1:{port}"),
        token,
        bin,
        args,
        port,
        _dir: TempDir(dir),
    };
    wait_listening(port).await;
    server
}

fn new_id() -> Uuid {
    Uuid(*uuid::Uuid::new_v4().as_bytes())
}

async fn connect(s: &Server) -> Client {
    Client::connect(&s.addr, ConnectOptions::with_token(&s.token))
        .await
        .expect("connect")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn against_kdb_service() {
    let s = start_server(64).await;

    // Token auth: a wrong token is refused at the handshake or its first request; the right one
    // connects and agrees every feature this client offers.
    let bad = Client::connect(&s.addr, ConnectOptions::with_token("kdbt_0000_nope")).await;
    match bad {
        Err(Error::Rejected(_)) => {}
        Ok(c) => {
            let err = c
                .get(NS, &new_id())
                .await
                .expect_err("a bad token read a document");
            assert!(matches!(err, Error::Server { .. }), "{err:?}");
        }
        Err(e) => panic!("bad token: {e:?}"),
    }
    let c = connect(&s).await;
    for f in ["binary-frames", "doc-get-batch", "doc-values"] {
        assert!(
            c.wire_features().iter().any(|x| x == f),
            "{f} not agreed: {:?}",
            c.wire_features()
        );
    }

    // DocumentGet / Upsert, JSON only: the merge keeps keys, and there is no value.
    let plain = new_id();
    c.upsert(NS, DocWrite::new(plain, r#"{"a":1}"#))
        .await
        .unwrap();
    c.upsert(NS, DocWrite::new(plain, r#"{"b":2}"#))
        .await
        .unwrap();
    let d = c.get(NS, &plain).await.unwrap().expect("upserted");
    assert_eq!(d.json, r#"{"a":1,"b":2}"#);
    assert!(d.value.is_none());
    assert!(c.get(NS, &new_id()).await.unwrap().is_none());

    // A document value, written with its JSON in one commit and read back raw - the TX_COMMIT
    // carries it as a raw op value over the binary body.
    let secret: Vec<u8> = (0u8..=255).chain([0, 0, 0]).collect();
    let item = new_id();
    c.put_if_absent(
        NS,
        DocWrite::new(item, r#"{"name":"bank"}"#).set_value(secret.clone()),
    )
    .await
    .unwrap();
    let d = c.get(NS, &item).await.unwrap().unwrap();
    assert_eq!(d.json, r#"{"name":"bank"}"#);
    assert_eq!(d.value.as_ref().unwrap().expose(), &secret[..]);
    // The hash the client computes is the one the server compares: a replace under it lands.
    c.replace_if(
        NS,
        DocWrite::new(item, r#"{"name":"bank2"}"#).set_value(b"v2".to_vec()),
        d.content_hash,
    )
    .await
    .unwrap();

    // PRECONDITION_FAILED, with the stored document's actual hash.
    let now = c.get(NS, &item).await.unwrap().unwrap();
    match c.put_if_absent(NS, DocWrite::new(item, "{}")).await {
        Err(Error::PreconditionFailed { actual_hash, .. }) => {
            assert_eq!(actual_hash, Some(now.content_hash))
        }
        r => panic!("put_if_absent over an existing document: {r:?}"),
    }
    match c
        .replace_if(
            NS,
            DocWrite::new(item, r#"{"name":"bank2"}"#).set_value(b"v2".to_vec()),
            d.content_hash,
        )
        .await
    {
        Err(Error::PreconditionFailed { actual_hash, .. }) => {
            assert_eq!(actual_hash, Some(now.content_hash))
        }
        r => panic!("replace_if under a stale hash, same bytes: {r:?}"),
    }
    // A value-only change moves the hash: the old hash cannot replace the new secret.
    c.upsert(NS, DocWrite::new(item, "{}").set_value(b"v3".to_vec()))
        .await
        .unwrap();
    assert!(matches!(
        c.replace_if(
            NS,
            DocWrite::new(item, r#"{"name":"bank2"}"#),
            now.content_hash
        )
        .await,
        Err(Error::PreconditionFailed { .. })
    ));
    let d = c.get(NS, &item).await.unwrap().unwrap();
    assert_eq!(d.value.as_ref().unwrap().expose(), b"v3");
    assert_eq!(d.json, r#"{"name":"bank2"}"#);
    // A replace without a value request keeps the value; clear removes it.
    c.replace_if(
        NS,
        DocWrite::new(item, r#"{"name":"bank3"}"#),
        d.content_hash,
    )
    .await
    .unwrap();
    let d = c.get(NS, &item).await.unwrap().unwrap();
    assert_eq!(
        (d.json.as_str(), d.value.as_ref().unwrap().expose()),
        (r#"{"name":"bank3"}"#, &b"v3"[..])
    );
    c.upsert(NS, DocWrite::new(item, "{}").clear_value())
        .await
        .unwrap();
    assert!(c.get(NS, &item).await.unwrap().unwrap().value.is_none());

    // CompareAndSwap from two connections at once: every increment lands exactly once.
    let counter = new_id();
    let c2 = connect(&s).await;
    let bump = |c: Client| async move {
        for _ in 0..10 {
            c.compare_and_swap(NS, &counter, 50, |cur| {
                let n = cur
                    .map(|d| {
                        d.json
                            .trim_start_matches(r#"{"n":"#)
                            .trim_end_matches('}')
                            .parse::<u64>()
                            .unwrap()
                    })
                    .unwrap_or(0);
                Some(
                    DocWrite::new(counter, format!(r#"{{"n":{}}}"#, n + 1))
                        .set_value(format!("v{}", n + 1).into_bytes()),
                )
            })
            .await
            .unwrap();
        }
        c
    };
    let (a, b) = tokio::join!(tokio::spawn(bump(c)), tokio::spawn(bump(c2)));
    let c = a.unwrap();
    drop(b.unwrap());
    let d = c.get(NS, &counter).await.unwrap().unwrap();
    assert_eq!(d.json, r#"{"n":20}"#);
    assert_eq!(d.value.as_ref().unwrap().expose(), b"v20");

    // DocumentGetBatch: present and absent in request order, one commit; hashes-only agrees.
    let missing = new_id();
    let zero = Uuid::NIL;
    c.upsert(NS, DocWrite::new(zero, r#"{"z":0}"#).set_value(vec![0u8]))
        .await
        .unwrap();
    let ids = [counter, missing, plain, zero, counter];
    let (full, at) = c
        .get_batch(NS, &ids, BatchOptions::default())
        .await
        .unwrap();
    let (hashes, at2) = c
        .get_batch(
            NS,
            &ids,
            BatchOptions {
                hashes_only: true,
                min_commit: Some(&at),
            },
        )
        .await
        .unwrap();
    assert_eq!(at, at2);
    for (i, (f, h)) in full.iter().zip(&hashes).enumerate() {
        assert_eq!(f.id, ids[i]);
        assert_eq!(f.document.is_some(), i != 1, "entry {i}");
        if let (Some(fd), Some(hd)) = (&f.document, &h.document) {
            assert_eq!(fd.content_hash, hd.content_hash, "entry {i}");
            assert!(
                hd.json.is_empty() && hd.value.is_none(),
                "hashes-only entry {i} has a body"
            );
            // The server's hash is the one the client would compute from what it read.
            assert_eq!(fd.content_hash, kdb_wire_hash(fd), "entry {i}");
        }
    }
    assert_eq!(
        full[3]
            .document
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap()
            .expose(),
        &[0u8]
    );

    // A value over the namespace's cap is refused, typed, whole.
    let too_big = vec![7u8; 64 * 1024 + 1];
    match c
        .upsert(NS, DocWrite::new(new_id(), "{}").set_value(too_big.clone()))
        .await
    {
        Err(Error::Server {
            code: Some(ErrorCode::ValueTooLarge),
            ..
        }) => {}
        r => panic!("oversized value by upsert: {r:?}"),
    }
    match c
        .put_if_absent(NS, DocWrite::new(new_id(), "{}").set_value(too_big))
        .await
    {
        Err(Error::Server {
            code: Some(ErrorCode::ValueTooLarge),
            ..
        }) => {}
        r => panic!("oversized value by transaction: {r:?}"),
    }

    // A namespace that does not exist (but is within the grants) is a typed NAMESPACE_NOT_FOUND,
    // for a single read and a batch - never INTERNAL, which would make a client match text.
    match c.get("vault/never-written", &new_id()).await {
        Err(Error::Server {
            code: Some(ErrorCode::NamespaceNotFound),
            ..
        }) => {}
        r => panic!("get from an unknown namespace: {r:?}"),
    }
    match c
        .get_batch("vault/never-written", &[new_id()], BatchOptions::default())
        .await
    {
        Err(Error::Server {
            code: Some(ErrorCode::NamespaceNotFound),
            ..
        }) => {}
        r => panic!("batch from an unknown namespace: {r:?}"),
    }

    // A namespace outside the token's grants is refused.
    let err = c
        .upsert("other/ns", DocWrite::new(new_id(), "{}"))
        .await
        .expect_err("wrote outside the grants");
    assert!(matches!(err, Error::Server { .. }), "{err:?}");

    // A JSON-only connection reads and writes plain documents, and refuses what needs features.
    let j = Client::connect(
        &s.addr,
        ConnectOptions {
            json_only: true,
            ..ConnectOptions::with_token(&s.token)
        },
    )
    .await
    .unwrap();
    assert!(j.wire_features().is_empty());
    assert_eq!(
        j.get(NS, &plain).await.unwrap().unwrap().json,
        r#"{"a":1,"b":2}"#
    );
    j.upsert(NS, DocWrite::new(plain, r#"{"c":3}"#))
        .await
        .unwrap();
    assert!(matches!(
        j.get_batch(NS, &[plain], BatchOptions::default()).await,
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        j.upsert(NS, DocWrite::new(plain, "{}").set_value(b"x".to_vec()))
            .await,
        Err(Error::Unsupported(_))
    ));
}

/// The session pool against the real server: many writes at once on a few sessions, then a
/// server restart under the client - the next request redials and opens new sessions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_and_reconnect_over_tcp() {
    let mut s = start_server(64).await;
    let c = Arc::new(
        Client::connect(
            &s.addr,
            ConnectOptions {
                sessions_per_namespace: Some(4),
                namespaces: vec![NS.into()],
                ..ConnectOptions::with_token(&s.token)
            },
        )
        .await
        .unwrap(),
    );
    let ids = write_concurrently(&c, 32).await;
    c.health_check().await.unwrap();
    // A client that named no namespace checks with a read the server refuses: still an answer.
    connect(&s).await.health_check().await.unwrap();

    assert_eq!(c.reconnects(), 0);
    s.restart().await;
    // The first request after the restart finds the connection gone and redials.
    let (batch, _) = c
        .get_batch(NS, &ids, BatchOptions::default())
        .await
        .expect("read after the restart");
    assert!(
        batch.iter().all(|e| e.document.is_some()),
        "a write was lost"
    );
    write_concurrently(&c, 16).await;
    let id = new_id();
    c.compare_and_swap(NS, &id, 3, |cur| {
        assert!(cur.is_none());
        Some(DocWrite::new(id, r#"{"v":1}"#).set_value(b"cas".to_vec()))
    })
    .await
    .unwrap();

    // A health check across a restart replaces the connection before any request needs it.
    s.restart().await;
    c.health_check().await.expect("health check redials");
    assert_eq!(c.reconnects(), 2);
    assert_eq!(
        c.get(NS, &id)
            .await
            .unwrap()
            .unwrap()
            .value
            .unwrap()
            .expose(),
        b"cas"
    );

    // The background check does it unasked.
    let k = Client::connect(
        &s.addr,
        ConnectOptions {
            health_check_interval: Some(Duration::from_millis(50)),
            namespaces: vec![NS.into()],
            ..ConnectOptions::with_token(&s.token)
        },
    )
    .await
    .unwrap();
    s.restart().await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while k.reconnects() == 0 {
        assert!(
            Instant::now() < deadline,
            "the background check never redialled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(k.get(NS, &id).await.unwrap().is_some());
    assert_eq!(k.reconnects(), 1);

    // Without redial the client stays down, and says so.
    let once = Client::connect(
        &s.addr,
        ConnectOptions {
            no_reconnect: true,
            ..ConnectOptions::with_token(&s.token)
        },
    )
    .await
    .unwrap();
    once.get(NS, &id).await.unwrap();
    s.restart().await;
    let mut failed = false;
    for _ in 0..50 {
        match once.get(NS, &id).await {
            Ok(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(Error::Closed | Error::Protocol(_) | Error::Io(_)) => {
                failed = true;
                break;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(failed, "a client without redial read across a restart");
}

/// `n` upserts at once, each with a value; returns their ids once all landed.
async fn write_concurrently(c: &Arc<Client>, n: usize) -> Vec<Uuid> {
    let ids: Vec<Uuid> = (0..n).map(|_| new_id()).collect();
    let tasks: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let (c, id) = (c.clone(), *id);
            tokio::spawn(async move {
                c.upsert(
                    NS,
                    DocWrite::new(id, format!(r#"{{"i":{i}}}"#)).set_value(vec![i as u8; 64]),
                )
                .await
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().expect("pooled write");
    }
    ids
}

fn kdb_wire_hash(d: &kdb_client::Document) -> kdb_client::Hash {
    kdb_wire::content_hash(&d.id, &d.json, d.value.as_ref().map(|v| v.expose()))
}
