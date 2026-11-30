# Requests to the KDB project from passwordjar

> Copied from passwordjar `docs/kdb-requests.md` on 2026-11-29 so the request list lives next to
> its design note, [kdb-document-value-and-batch-get-design.md](kdb-document-value-and-batch-get-design.md).
> Line references are to KDB `e79bb674`.

Date: 2026-11-29. Checked against `/Users/davidj/devel/kdb` at `e79bb674` (VERSION 0.9.2), by
reading code only. Context is in `docs/kdb-plan.md` here.

passwordjar wants a KDB instance (on the NAS) to be the store for a password manager. Each record
holds **encrypted JSON metadata** and a **small encrypted value** (the password or other secret).
The server never sees plaintext. A record id is a 128-bit value derived by the client with
`HMAC(index_key, ...)`.

## 1. Main request: a record holds JSON metadata plus one small inline blob

**Today (found):** a record is a JSON object. Attachments are separate, named, any size,
content-addressed by a Merkle root over 1 MiB chunks. Blobs up to `SmallMaxBytes` (256 KiB) go in
the ordinary blob store (`go/kdb/storage/attachstore/store.go`, `docs/kdb-attachments-plan.md`).
That works, but it's built for files: an upload and commit in separate steps, a pointer and
reference index, GC holds, and a second round trip to read.

**Wanted:** each document can carry an optional **value**, a bounded byte string next to its JSON:

- **Size cap:** configurable per namespace, for example 64 KiB by default and never above 256 KiB.
  A larger value is refused with a typed error, not truncated.
- **Atomic:** JSON and value are written in one commit. A put sets both or neither.
- **One read returns both:** `DocumentGet` (and the batch get, see item 2) returns the JSON, the
  value bytes and the commit hash in one response.
- **Raw bytes on the wire:** carried in the binary body encoding (tag 2), not base64 in JSON.
- **Included in the content hash:** `CompareAndSwap` and `ReplaceIf` preconditions cover the
  value too, so a write can't replace a secret it didn't read.
- **Whole-value replace:** a write that names a value replaces it entirely. It never merges.
- **Not content-addressed and not deduplicated:** stored with its document, so the store doesn't
  reveal two records holding the same bytes, and the value adds no reference index or GC.
- **Follows `history = none`:** old values are dropped with old versions.
- **Kotlin parity:** the Kotlin and Go byte formats stay compatible, with golden tests.

Open question for KDB: build this as a new document field, or as a single "inline" attachment
kind that skips the pointer and GC path? Either works for us if the bullets above hold.

## 2. Batch get by id

**Found:** only single `DocumentGet`/`DocumentGetResult` (`go/kdb/wire/document_ops.go`).

**Wanted:** `DocumentGetBatch`: a namespace plus up to N ids (for example 256), returning for each
id its JSON, value and content hash, or "absent". One message, one commit snapshot, and it accepts
`MinCommit` like the single get.

## 3. Exists, or hashes only, in a batch

Same message with a `hashesOnly` flag: return content hashes or "absent" without bodies. We use it
for repair scans.

## 4. Client certificate to principal

**Found missing:** `go/kdb` never reads `PeerCertificates`, so auth is token only.

**Wanted:** on `tcps://` and gRPC listeners with `--tls-client-auth`, map the verified client
certificate's SHA-256 fingerprint (or its SAN) to an RBAC principal, and refuse any fingerprint on
a deny-list. Tokens can stay as a second factor.

## 5. Loopback guard for peer listeners

`--peer-addr` and `--peer-http` should refuse a non-loopback address when `--rbac` is off, as
`--control-open` already does. Without RBAC the engine is `auth.AllowAll`
(`go/kdb/server/server_runtime.go:337`).

## 6. Correction on record: peer-sync auth works

An earlier passwordjar note said the Go peer-sync host never calls its auth engine. That was
wrong. Both v1 (`go/kdb/peersync/host.go:131` `authorizePeerSync`) and v2 (`v2_host.go`) check
auth, and the bypass that existed before `b12dc42d` is closed (`peersync_listen.go:35`). Only
item 5 remains.

## 7. Settle by measuring (Phase 0 spike)

- Any 128-bit value works as a document id, including version and variant bits. Likely, since ids
  are 16 raw bytes (`go/kdb/document/content_hasher.go:22`), but the parse path is unchecked.
- With `history = none` and 10k records of about 4 KiB each: RSS, disk use, p50/p99 for get and
  put, restart time and compaction time.
- `.kdb.lock` (flock) on the NAS volume.

## 8. Rust client for KDB (built in the KDB repo)

A first-class Rust client next to the Go, Kotlin and TypeScript ones, for example
`rust/kdb-client` published as the `kdb-client` crate. It's a port of `packages/kdb-client`
(TypeScript, about 5.8k lines), which is the reference.

**Scope:**

- **Frame codec:** a 12-byte little-endian header (frame length i32, type u16, protocol version
  i16, correlation id i32), a 1-byte encoding tag, then a JSON envelope (tag 1) or a binary body
  (tag 2). Start with JSON. Binary is required for the inline value (item 1). Enforce the 16 MiB
  frame cap.
- **Handshake:** version negotiation, token auth, feature negotiation (binary, zstd).
- **Operations:** `DocumentGet`, `Upsert`, transactions with the `PutIfAbsent`, `ReplaceIf`,
  `ReplaceIfPresent` and `CompareAndSwap` preconditions, and the new batch get, hashes-only and
  inline value messages (items 1 to 3).
- **Errors:** a typed `ErrorCode` with `RetryAfterMs`, plus `PRECONDITION_FAILED` with
  `actualContentHash`.
- **Transport:** gRPC `KdbWire.Connect` through `tonic` with rustls and client certificates
  (mTLS). Raw `tcps://` with rustls second. No plaintext WebSocket.
- **Async:** a `tokio` API, with one stream per connection to keep frame ordering, and sessions
  scoped to it.
- **Security hygiene:** no secret values in logs or `Debug` output. Byte buffers that may hold
  secrets are `zeroize`d.
- **Tests:**
  - Golden tests against fixtures from the Go codec, with a Rust fixture generator like
    `go/cmd/kdb-tsfixtures`.
  - An interop test against `kdb-service` with `--rbac` on, run in CI.
  - Kept in step with Go, Kotlin and TS through the same golden-test discipline.
- **Targets:** native (macOS, Linux, Windows). Keep the codec crate `no-std`-friendly or at least
  WASM-buildable, so passwordjar can reuse it in the browser later.

**On the passwordjar side:** a `KdbBackend` for its storage trait, built on this crate and tested
against a local `kdb-service` with `--rbac` on.
