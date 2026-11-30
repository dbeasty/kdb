# Rust `kdb-client`: scope (passwordjar item 8)

Date: 2026-11-29. Requests: [passwordjar-requests.md](passwordjar-requests.md) item 8. Wire
additions it uses: [kdb-document-value-and-batch-get-design.md](kdb-document-value-and-batch-get-design.md).

**First consumer.** A patched Vaultwarden (Rust), which reaches `kdb-service` on the same host
over loopback with `--rbac` and a token. TLS and mTLS come later, when KDB moves to its own
server.

**Reference implementations.**
- The TypeScript client, `packages/kdb-client` (about 5.3k lines), for the client shape.
- `go/kdb/wire` and `go/kdb/client`, for wire behaviour.

## Layout

A Cargo workspace at `rust/`, outside the Gradle and Go builds:

| Crate        | What                                                                                       | Dependencies                                         |
| ------------ | ------------------------------------------------------------------------------------------ | ---------------------------------------------------- |
| `kdb-wire`   | Frame codec, JSON envelope, binary bodies, transaction JSON, the content hash, `ErrorCode`. No I/O. | `serde`, `serde_json`, `sha2`, `base64`, `zeroize`. Must build for `wasm32-unknown-unknown`. |
| `kdb-client` | Async client: transports, handshake, sessions, operations, typed errors.                  | `tokio`, `tokio-rustls`, `kdb-wire`; `tonic` behind the `grpc` feature. |

## Units

Each unit is one commit with tests, on the same branch.

1. **R1: codec (`kdb-wire`).**
   - **Frame.** A 12-byte little-endian header, an encoding tag, the 16 MiB cap.
   - **JSON envelope.** The messages the client uses: handshake, session begin, TX_COMMIT,
     `SqlResult`, `ConflictReport`, `DocumentGet`, `Upsert` and their results.
   - **Binary bodies (tag 2)** for those messages, plus `DOCUMENT_GET_BATCH`, and the value
     fields of `doc-values`.
   - **Transaction JSON** with preconditions, `value` and `valueMode`.
   - **Content hash** computed by hand, as `ContentHasher` does, value included.
   - **Goldens.** Tests read the Go-written fixtures in `packages/kdb-client/test/golden`, plus a
     new `rust/kdb-wire/tests/golden/values.json` written by `go run ./cmd/kdb-tsfixtures`
     (`-rust-out`): batch frames, value frames, value hashes and a value transaction.
2. **R2: client core (`kdb-client`).**
   - **Transport:** `tcp://` and `tcps://` (rustls), one tokio task per connection that demuxes
     replies by correlation id.
   - **Handshake:** token auth, and feature negotiation for `binary-frames`, `doc-get-batch` and
     `doc-values`.
   - **Sessions:** lazily opened, one per namespace.
   - **Operations:** `get`, `get_document`, `get_batch` (with `hashes_only`), `upsert`,
     `upsert_document`, `put_if_absent`, `replace_if`, `replace_if_present`, `compare_and_swap`
     and `commit`.
   - **Errors:** typed `ErrorCode` with `retry_after_ms`, and `PreconditionFailed`.
3. **R3: hygiene.**
   - Values and tokens are held in `zeroize`-on-drop buffers.
   - No `Debug` output prints a value or token; tests assert this.
4. **R4: interop.** An integration test spawns `go/bin/kdb-service` with `--rbac`, a bootstrap
   user and token, and `--document-value-max-kb`, then runs the operations end to end. It joins
   the CI workflow as its own job.
5. **R5: gRPC.** A `tonic` transport for `KdbWire.Connect` with rustls client certificates, behind
   the `grpc` feature. It is the second transport, so it waits until R2 is used in anger.
6. **R6: WASM check.** CI builds `kdb-wire` for `wasm32-unknown-unknown`.

passwordjar's Phase 1 doesn't need the client, so R1, R2 and R4 come first and R5 last.

## Not in scope

- SQL, search, attachments, leases, history, peer sync, the replica, and the stream listener.
  passwordjar uses document operations only. Each can be added later against the same codec.
