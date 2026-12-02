# kdb-client

An async Rust client for [KDB](https://github.com/dbeasty/kdb). It speaks the KDB wire protocol
over `tcp://`, `tcps://` (TLS, with a client certificate for mutual TLS) and, with the `grpc`
feature, `grpc://` and `grpcs://`. It reads and writes documents (a JSON object plus an optional
raw value), reads up to 256 documents at one commit, and makes conditional writes against a
document's content hash.

```toml
[dependencies]
kdb-client = "0.9"                                  # tcp:// and tcps://
# kdb-client = { version = "0.9", features = ["grpc"] }  # plus grpc:// and grpcs://
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The codec lives in [`kdb-wire`](https://crates.io/crates/kdb-wire), which has no I/O and builds
for WebAssembly.

## Connect with mutual TLS

`tcps://` takes a rustls `ClientConfig`. Build it with the `rustls` this crate re-exports, so the
versions match. The server verifies the client certificate (`kdb-service --tls-client-auth`) and,
with RBAC on, the access token.

```rust,no_run
use std::sync::Arc;
use kdb_client::rustls::{self, pki_types::pem::PemObject};
use kdb_client::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use kdb_client::{Client, ConnectOptions};

# async fn demo(ca: &[u8], cert: &[u8], key: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
let mut roots = rustls::RootCertStore::empty();
for c in CertificateDer::pem_slice_iter(ca) {
    roots.add(c?)?;
}
let chain = CertificateDer::pem_slice_iter(cert).collect::<Result<Vec<_>, _>>()?;
let key = PrivateKeyDer::from_pem_slice(key)?;
let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
    rustls::crypto::ring::default_provider(),
))
.with_safe_default_protocol_versions()?
.with_root_certificates(roots)
.with_client_auth_cert(chain, key)?;

let client = Client::connect(
    "tcps://kdb.internal:9090",
    ConnectOptions {
        tls: Some(Arc::new(tls)),
        namespaces: vec!["vault/items".into()],
        ..ConnectOptions::with_token("kdbt_…")
    },
)
.await?;
# Ok(()) }
```

Over gRPC (feature `grpc`), the same in PEM:

```rust,ignore
use kdb_client::{Client, ConnectOptions, GrpcTls};

let client = Client::connect_grpc(
    "grpcs://kdb.internal:9443",
    Some(GrpcTls {
        ca_pem: ca.to_vec(),
        client_cert_pem: Some(cert.to_vec()),
        client_key_pem: Some(key.to_vec()),
        domain: None, // defaults to the address's host
    }),
    ConnectOptions::with_token("kdbt_…"),
)
.await?;
```

## Get and put, with values

A document is a JSON object and, optionally, a value: raw bytes the server stores beside the JSON
and never parses (a namespace caps their size: `--document-value-max-kb`). A value is a
[`SecretBytes`](https://docs.rs/kdb-wire/latest/kdb_wire/struct.SecretBytes.html): zeroed on drop,
and its `Debug` prints only its length.

```rust,no_run
use kdb_client::{Client, DocWrite, Uuid};

# async fn demo(client: &Client) -> kdb_client::Result<()> {
const NS: &str = "vault/items";
let id = Uuid::parse("6f9619ff-8b86-d011-b42d-00cf4fc964ff")?;

// JSON and value in one commit, only if nothing is there yet.
client
    .put_if_absent(NS, DocWrite::new(id, r#"{"site":"example.org"}"#).set_value(b"s3cret".to_vec()))
    .await?;

let doc = client.get(NS, &id).await?.expect("just written");
assert_eq!(doc.value.as_ref().unwrap().expose(), b"s3cret");

// An unconditional write: the JSON is merged over what is stored, the value kept.
client.upsert(NS, DocWrite::new(id, r#"{"note":"rotated"}"#)).await?;
// ...or cleared.
client.upsert(NS, DocWrite::new(id, "{}").clear_value()).await?;
client.delete(NS, &id).await?;
# Ok(()) }
```

## Batch get

Up to 256 ids, answered in request order (repeats included) at one commit. `min_commit` gives
read-your-writes: the server answers only once it holds that commit. `hashes_only` returns content
hashes without bodies, for repair scans.

```rust,no_run
use kdb_client::{BatchOptions, Client, Uuid};

# async fn demo(client: &Client, ids: &[Uuid], last_commit: &str) -> kdb_client::Result<()> {
let (entries, commit) = client
    .get_batch(
        "vault/items",
        ids,
        BatchOptions { min_commit: Some(last_commit), ..Default::default() },
    )
    .await?;
for e in &entries {
    match &e.document {
        Some(d) => println!("{} at {commit}: {} bytes of value", e.id, d.value.as_ref().map_or(0, |v| v.len())),
        None => println!("{} does not exist", e.id),
    }
}
# Ok(()) }
```

## Compare-and-set

Every document read carries its `content_hash`: a SHA-256 over its id, JSON *and value*.
`replace_if` writes only if the stored document still has that hash, so a write cannot overwrite a
value it never read. `compare_and_swap` wraps the read-modify-write loop, retrying when another
writer wins.

```rust,no_run
use kdb_client::{Client, DocWrite, Error, Uuid};

# async fn demo(client: &Client, id: Uuid) -> kdb_client::Result<()> {
const NS: &str = "vault/items";
let doc = client.get(NS, &id).await?.expect("exists");
match client
    .replace_if(NS, DocWrite::new(id, r#"{"v":2}"#).set_value(b"next".to_vec()), doc.content_hash)
    .await
{
    Ok(commit) => println!("landed in {commit}"),
    Err(Error::PreconditionFailed { actual_hash, .. }) => println!("changed under us: now {actual_hash:?}"),
    Err(e) => return Err(e),
}

// Or let the client loop: `update` sees the current document (None if absent).
client
    .compare_and_swap(NS, &id, 5, |current| {
        let n = current.map_or(0, |d| d.json.len());
        Some(DocWrite::new(id, format!(r#"{{"n":{n}}}"#)).set_value(b"v".to_vec()))
    })
    .await?;
# Ok(()) }
```

## Sessions, pooling and reconnecting

The server orders the frames of one session, so a client with a single session per namespace runs
its writes there one at a time, each waiting for the fsync of the one before. A `Client` therefore
keeps a small pool of write sessions per namespace (`sessions_per_namespace`, default 8): concurrent
writes run on separate sessions and can share a group commit. Reads need no session. One
`Client` is `Send + Sync`: share it in an `Arc`.

- **Bounded**: a namespace never holds more than `sessions_per_namespace` sessions; a write beyond
  that waits for one to come back, up to the request timeout.
- **Health**: a session goes back to the pool only after a clean answer or a typed refusal
  (precondition failed, conflict, `BUSY`, ...). After a timeout or transport error, or when the
  server no longer knows the session, the session is dropped and the next write opens a new one.
  `Client::health_check` makes one round trip and replaces a dead connection;
  `health_check_interval` runs it in the background.
- **Reconnect**: a client that dialled the server itself redials after the transport is lost, with
  the same address, TLS settings and token, and opens new sessions. A request that never reached
  the server runs on the new connection, and so does a read that was in flight. A write that was in
  flight is not repeated, since it may have committed: it fails with the transport error, and the
  caller decides (a `put_if_absent` or `replace_if` is safe to retry). `Client::reconnects` counts
  redials. Set `no_reconnect` to handle it yourself.

```rust,no_run
use std::time::Duration;
use kdb_client::{Client, ConnectOptions};

# async fn demo() -> kdb_client::Result<()> {
let client = Client::connect(
    "tcp://127.0.0.1:9090",
    ConnectOptions {
        sessions_per_namespace: Some(16),
        health_check_interval: Some(Duration::from_secs(15)),
        request_timeout: Some(Duration::from_secs(5)),
        namespaces: vec!["vault/items".into()],
        ..ConnectOptions::with_token("kdbt_…")
    },
)
.await?;
# Ok(()) }
```

## Errors

`Error::Server` carries the server's typed `ErrorCode`; `ErrorCode::retryable` says whether the
same request may succeed later, and `Error::retry_after_ms` how long to wait.
`PreconditionFailed` and `Conflict` mean "re-read, then retry".

## Secrets

Document values and tokens are `SecretBytes` / `SecretString`: zeroed on drop, and never printed
by `Debug`. No type in this crate prints a value, a token or a private key through `Debug` or
`Display` (errors included), and the crate writes no logs, so its errors and options are safe to
log. Tests check this (`nothing_a_caller_logs_prints_a_secret`, and `kdb-wire`'s `tests/secrets.rs`).

## Testing against a server

The integration tests run against a real `kdb-service` with `--rbac` and document values on, over
tcp, tcps and grpcs, including a server restart under a pooled client:

```sh
(cd go && go build -o bin/kdb-service ./cmd/kdb-service)
(cd go/grpc && go build -o ../bin/kdb-service-grpc ./cmd/kdb-service-grpc)
cd rust && cargo test --workspace --all-features
```

## License

AGPL-3.0-only, or a commercial license from Limidus Corp; see
[LICENSING.md](https://github.com/dbeasty/kdb/blob/main/LICENSING.md).
