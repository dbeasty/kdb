# Document values, batch get, cert principals: design note

Date: 2026-11-29. Status: **draft, waiting on review** (no code written yet).

Source: passwordjar's request list ([passwordjar-requests.md](passwordjar-requests.md), items 1 to 8). passwordjar
stores, per record, client-encrypted JSON metadata plus one small encrypted secret, under a 128-bit
HMAC-derived id, in a namespace with `history = none`. This note answers the open question in item 1
and sets the order of work. Line references are to `d1767a52`.

## 1. The open question: a document field, not an inline attachment

**Decision: add an optional `value` field to the document itself.** Do not build an "inline"
attachment kind.

The deciding facts are in the code:

| Requirement (item 1)              | Document field                                                                                                                                  | Inline attachment kind                                                                                                                                                       |
| --------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Covered by content hash / CAS     | Yes. The content hash is SHA-256 of `DocumentBody` (`document/content_hasher.go`). A new field 3 is in it.                                      | No. `AttachmentPutOp` says the document's "content hash stays as it was" (`document/kdb_op.go`). Making CAS cover it means changing what every precondition compares.        |
| Not content-addressed / deduped   | Yes. Bodies are keyed by content hash, and that hash includes the doc id, so two records with equal bytes never share storage or a key.         | No. Attachments are addressed by a Merkle root over the bytes alone, so equal secrets in two records would share one key. That is the leak item 1 asks us to avoid.          |
| No reference index or GC          | Yes. The value lives inside the body, so it has the same lifetime.                                                                              | Needs its own skip path past the pointer index, the set pool and GC holds.                                                                                                   |
| Follows `history = none`          | For free. Old bodies go when the delta log is truncated (`storage/engine/document_bodies.go`).                                                  | Needs the attachment GC to agree with truncation.                                                                                                                            |
| Atomic with the JSON, one read    | Yes. It is one body, one op, one get.                                                                                                           | Two ops in one commit, and two lookups on read.                                                                                                                              |
| Old hashes unchanged              | Yes. The field is `Nullable` with default null, which the codec omits (`codec/wirecodec.go:154`), as `attachmentTreeHash` already does.         | Yes.                                                                                                                                                                         |

The cost of the field is that every path that carries a document body as a bare JSON string has to
carry the value too. Section 3 lists those paths.

## 2. Semantics

- **Shape.** `Document{ID, JSON, Value []byte}`. A nil `Value` means no value. **A zero-length value
  is stored as no value**, so "absent" and "empty" never hash differently.
- **Content hash.** `DocumentBody` gets field `3 value: Nullable<bytes>`, default null. A document
  without a value hashes byte-for-byte as it does today. `ContentHasher` writes the field by hand,
  as it already does for fields 1 and 2.
- **Write.** A write says one of three things about the value: **keep** (the default, which is what
  every existing client sends), **set** (replace it whole), or **clear**. An Upsert's JSON merge is
  unchanged. The value never merges.
- **Stored op.** A logged write is already the whole resolved document (`operationsAsStored`, #281),
  so `OpWrite` gets field `3 value: Nullable<bytes>` holding the resolved value. Replay, history and
  peer sync carry it without a new op kind.
- **Merge rebase.** `RebasedOnto` treats the value as one more root-level key: the branch that
  changed it wins, and if neither changed it, `onto` keeps its own.
- **Size cap.** Namespace policy `document.valueMaxBytes`: default 64 KiB, and config validation
  refuses anything above 256 KiB. A write over the cap fails before the write gate with a new
  `ErrorCode` `VALUE_TOO_LARGE` (with `RetryAfterMs` unset). It is never truncated. Setting the cap
  to 0 turns values off for the namespace.
- **Invisible to SQL and indexes.** `SELECT` sees the JSON only. Indexes, full text and vectors
  never see the value. That keeps the change out of the query layer, and it's what a ciphertext
  wants anyway.

## 3. Where bytes go

**On the wire (tag-2 binary body):**

- `UpsertMessage` gets `Value []byte` and `ValueMode` (keep, set or clear). The binary body carries
  the value as a raw bytes field, and the JSON envelope carries it as base64.
- `DocumentGetResultMessage` gets `Value []byte`.
- **Transactions.** `TxCommitMessage.TransactionBytes` is JSON today (`wire/transaction_codec.go`),
  and that's the path passwordjar's CAS and `ReplaceIf` writes take. To keep the value raw, values
  ride **beside** the transaction JSON. `TxCommitMessage` gets `OpValues []OpValue{OpIndex, Bytes}`
  (binary: a repeated bytes field), and the op's DTO gets `"value": "set" | "clear"`. This avoids a
  second, binary transaction codec. `TxCommitMultiPart` gets the same field.
- A message with a value goes out on the JSON envelope only if the binary feature wasn't
  negotiated, so old clients see nothing new.

**On disk:**

- **Body bytes.** These are raw JSON today: in the blob store under `history = none`, in packed
  checkpoints, in snapshot pages and in `doc_fetch`. A body with a value is written as
  `0x00 || uvarint(len(json)) || json || value`. A JSON object can never start with `0x00`, so the
  readers tell the two forms apart without a version field, and every existing body stays
  byte-identical. Readers decode body bytes through one helper, `document.DecodeBody`, in Go and
  Kotlin alike. Today they do `JSON: string(raw)`.
- **Delta frames.** The new `OpWrite` field 3 is covered by the existing commit codec.
  `ScanCommitWrites` and `commit_direct.go` need the field so that cold reads hash with the value.

**Paths that need a change** (from the content-hash call sites): engine bodies, cold loader,
large-frame bodies, refile, snapshot bulk, foreign tree, tree rebuild, peersync doc fetch, graft,
repair and snapshot state, scrub, writeback, the in-memory store, the transaction engine and its
preconditions, `put_json`, and the Kotlin counterparts in `kdb-document` and the checkpoint and
snapshot readers. Go/Kotlin golden fixtures cover `DocumentBody`, `OpWrite`, the body framing and
the new wire fields.

## 4. Downgrade hazard (needs a decision)

The codec skips unknown fields (`codec/wirecodec.go:440`). So a pre-value binary that opens a
namespace holding values reads those documents **without them**, and its next write of such a
document logs the whole body without the value. **That destroys the secret, and nothing reports
it.** Attachments had the same gap (v0.6.2 silently drops commits after an attachment).

Proposal: on the first commit that carries a value, the namespace writes a marker into its manifest,
and that marker raises the namespace's minimum reader version. That only protects against binaries
from this release onward, because the current binaries don't check such a marker. Releases from
before it would still need a release note saying "do not downgrade past vX". The alternative is to
accept the hazard and document it, as attachments did.

## 5. Batch get (items 2 and 3): built

Code: `go/kdb/wire/document_batch_ops.go`, `go/kdb/server/document_batch.go`,
`go/kdb/client/batch_get.go`, Kotlin `kdb-wire/.../DocumentBatchWireBody.kt`.

- **Messages.**
  - `DOCUMENT_GET_BATCH` 0x58 has four fields: `namespace`, `ids`, `minCommit` and `hashesOnly`.
    Each id is one repeated field of 16 raw bytes. The all-zero id is always written, because
    it's a list element and not an unset value.
  - `DOCUMENT_GET_BATCH_RESULT` 0x59 has `namespace`, `commitHex`, the entries, and
    `error`/`errorCode`/`retryAfterMs`. Entries are a repeated nested field
    `{1 id, 2 present, 3 contentHash, 4 json}`. Entry field 5 is reserved for the document value
    (item 1).
- **Binary only.** Both messages are always binary bodies (tag 2), like the attachment messages,
  and there is no JSON form. A client sends them only after the handshake agrees feature
  `doc-get-batch`, which both servers ack and serve (Kotlin's since the values port; see
  "Item 1 as built (part 3)").
- **One snapshot.** The whole batch reads from one `HeadCommit`, with that tree pinned, after
  `MinCommit` is satisfied. Entries come back in request order, and repeated ids are allowed.
- **Bounds, refused rather than truncated.** A batch is refused whole with `RESOURCE_EXHAUSTED`
  if it has more than 256 ids, or if its bodies come to more than 12 MiB. The client then asks
  again with fewer ids.
- **`hashesOnly`.** It reads the tree's hashes without loading bodies (`storage.DocumentHasher`),
  except under an expiry policy, where it has to read bodies so that expired documents come back
  absent, as they do in a full read.
- **Auth.** Every id gets the same `DocumentReadAction` check before anything is read. The first
  denial refuses the whole batch with `UNAUTHORIZED`, so the answer never reveals which of the
  other ids exist. The batch takes one admission grant.
- **Read-through projections.** Ids the projection doesn't hold are answered from the source,
  as `ReadDocument` does.
- **Go client.** `Client.GetBatch(ctx, ns, ids, BatchOptions{MinCommit, HashesOnly})`. The
  returned `ContentHash` hex is the `ReplaceIf` token.
- **Parity.** Go and Kotlin decode and re-encode the same seven golden frames
  (`document_batch_ops_test.go`, `DocumentBatchWireTest.kt`). TypeScript isn't done; the Rust
  client (item 8) is the consumer.

## 6. Loopback guard (item 5)

`--peer-addr` and `--peer-http` refuse a non-loopback host when `--rbac` is off, unless
`--peer-open` is set. The same check, message and flag shape as `--control-addr` and
`--control-open` (`service/service.go:667`).

## 7. Client certificate to principal (item 4)

- `auth.ConnectionContext` gets `PeerCert *CertIdentity{SHA256 [32]byte, SANs []string}`. It is
  filled in from `tls.ConnectionState.VerifiedChains[0][0]` (verified, never from the presented
  list) by the `tcps://` listener and by the gRPC listener (`grpc/listen.go`, through
  `credentials.TLSInfo` in the peer of the stream context).
- RBAC store config: `certs: [{sha256 | san, principal}]` and `certDeny: [sha256...]`. Lookup runs
  in the handshake before token auth. A denied fingerprint is refused even when a valid token comes
  with it.
- Mode, set per listener: `--cert-auth=off|principal|require-match`. With `principal`, the cert
  alone names the principal. With `require-match`, both are required: the token must name the same
  principal the cert maps to. That is the "token as a second factor" option.
- Without `--rbac` the cert mapping is refused at startup, because `AllowAll` would ignore it.

## 8. Order of work

| # | Item                              | Wire change                                           | Depends on                | Size   |
| - | --------------------------------- | ----------------------------------------------------- | ------------------------- | ------ |
| 1 | 5: peer loopback guard            | none                                                  | nothing                   | small  |
| 2 | 2+3: `DocumentGetBatch`           | new message pair (Go + Kotlin DTO, golden)            | nothing                   | medium |
| 3 | 1: document value                 | `DocumentBody`/`OpWrite` field 3, body framing, Upsert/Get/TxCommit fields | §4 decision | large  |
| 4 | 4: cert to principal + deny-list  | none on frames; RBAC config                           | nothing                   | medium |
| 5 | 7: measurement spike              | none (doc only)                                       | item 1 for the value runs | small  |
| 6 | 8: Rust `kdb-client`              | consumes all of the above                             | items 1–3 landed          | large  |

Item 1 is split into commits: (a) the document model, hash and Go/Kotlin goldens, (b) storage body
framing and every reader, (c) wire messages and the server, (d) the size cap policy and error code.

## Questions for review

1. A document field, not an inline attachment (section 1). Agreed?
2. Downgrade: a manifest marker plus a release note, or document it only (section 4)?
3. Batch truncation at 12 MiB, continued with `MinCommit` (section 5). Acceptable, or should an
   oversized batch be refused outright?
4. Cert mode names and the `require-match` second-factor rule (section 7).

## Decisions (user, 2026-11-29)

1. **A document field.** Agreed.
2. **No downgrade once values are on.** When a namespace enables values, it writes the marker,
   and a binary older than the marker's version refuses to open it.
3. **Make the limits smaller so a batch fits.** The batch cap is set so that a full response
   (ids × (max value + max JSON)) fits in one frame. If a response still won't fit, the request is
   refused with `RESOURCE_EXHAUSTED`. There is no truncation and no continuation.
4. **Cert principals: as item 4 asked.** *(Corrected 2026-11-30. An earlier version of this
   note reduced the item on the grounds that a patched Vaultwarden would be KDB's only client.
   That is out of date.)* KDB is passwordjar's storage, and each passwordjar device talks to KDB
   directly through the Rust `kdb-client`. So item 4 is per-device:
   - each device's client certificate (SHA-256 fingerprint or SAN) maps to an RBAC principal;
   - revoking a device means adding its certificate to the deny-list;
   - the `off`, `principal` and `require-match` modes from section 7.

   Out of scope: KDB as a certificate authority (devices get their certificates from passwordjar's
   own CA), device-bound tokens (DPoP), and checking revocation lists or OCSP.

## Deployment (user, 2026-11-29; superseded 2026-11-30)

*Superseded:* passwordjar devices now talk to KDB directly through the Rust client, so KDB faces
the network with `--rbac`, TLS and per-device certificates (item 4), not loopback behind
Vaultwarden. The plan as first written, kept for the record:

To start with, kdb-service runs on the same host as Vaultwarden:

- **Listener and auth.** kdb-service listens on loopback only. The item 5 guard enforces that,
  and `--rbac` is on with a token for the `vaultwarden` principal.
- **Cert auth isn't needed yet.** A same-host setup is fully protected without it, so item 4 moves
  after the Rust client and matters once KDB moves to its own server.
- **Rust client transport.** Start with raw `tcp://` on loopback. Add `tcps://` or gRPC with
  mTLS for the split-host step.
- **No Unix sockets.** KDB has no Unix-socket listener today. That would be a possible later
  hardening step (file permissions instead of a port), but it isn't planned.

Revised order: item 5 (done), items 2+3, item 1, item 7 spike, item 8 Rust client, then item 4
(reduced).

## Item 1 as built (part 1: model, storage, marker)

- **Model.** `document.Document` gets `Value []byte`, and `DocumentBody` and `OpWrite` get field
  3 (`Nullable<bytes>`, omitted when empty), so existing hashes and commits are unchanged. The
  goldens are pinned in `go/kdb/document/document_value_test.go`, and Kotlin reproduces them in
  `DocumentValueGoldenTest.kt`. That covers the body, the content hash, a commit and its hash, and
  the stored-body framing.
- **Requests.** `WriteOp.ValueMode` (keep, set or clear) is request-only, like `Replace`. Staging
  resolves it, and the stored op carries the resulting `Value`.
  - A merge keeps the value.
  - A replace keeps it too, so a replace reads the stored document when the namespace may hold
    values. `storage.ValueTracker` says whether it may.
  - A merge rebase spells the value out as set or clear.
  - Kotlin has the same three modes (`KdbValueMode`); see part 3.
- **Stored bodies.** A body is `0x00 || uvarint(len json) || json || value`, and a body without a
  value is unchanged (`document.EncodeBody`/`DecodeBody`, Kotlin `KdbDocumentBody`). Every place
  that stores a body uses it:
  - the resident body arena,
  - the `history = none` blob copies,
  - large-frame filing and re-filing,
  - snapshot install,
  - Kotlin's checkpoint open and snapshot tables.
- **Commit encodings carry the value.**
  - The direct commit codec and `ScanCommitWrites` hand over the value alongside the patch.
  - The JSON `opDto` carries `value` (base64) and `valueMode`.
  - The binary `DeltaCommit` op carries fields 14 and 15.
- **Turning values on.** Values are turned on per namespace with
  `FileRuntimeOptions.DocumentValueMaxBytes`, capped at 256 KiB (default 64 KiB when on).
  Turning them on records `features: ["document-values"]` in the namespace marker (`meta.json`)
  before any write.
  - Go and Kotlin builds from this one on refuse to open a namespace whose marker names a
    feature they don't know.
  - Builds from before this one can't check the marker: **don't downgrade a namespace that has
    values below this release.** The release notes must say so.
- **Peer sync carries values** (part 3 below). Commits carry them through the stored op, and
  every path that hands a document over as a body carries its value beside it, to a peer that
  agreed the `values` capability.

## Item 1 as built (part 2: wire, server, client)

- **Wire feature.** `doc-values` (`wire.WireFeatureDocValues`). The Go server acks it, and a write
  of a value to a namespace without values is refused. The Kotlin server does the same (part 3).
  - `UpsertMessage` binary fields 5 `value` and 6 `valueMode` (`""`, `"set"`, `"clear"`); in JSON,
    `value` (base64) and `valueMode`.
  - `DocumentGetResultMessage` binary field 8 `value`; JSON `value`.
  - `DocumentGetBatchEntry` field 5 `value`, with a Go/Kotlin golden frame.
  - `TxCommitMessage` binary field 4, repeated nested `{1 opIndex, 2 value}`. This is the raw
    side channel. The write it names must have `valueMode: "set"` and an empty `value` in the
    transaction JSON. The JSON codec refuses side-channel values, because there a value goes
    inline as base64 in the transaction's op.
- **Error code.** `VALUE_TOO_LARGE` (`wire.ErrorCodeValueTooLarge`): a value over the namespace
  cap, or a namespace with values off. It's checked in `admitWrite`, before any admission or
  gate, and is never truncated.
- **Server.**
  - `KdbServerRuntime.UpsertValue` sets or clears a value. That skips the premerge, so the merge
    happens at the gate.
  - `GetDocumentFull` and `ReadDocumentFull` return the value.
  - Batch entries carry the value, and their hash covers it.
- **Go client.**
  - `DocWrite.Value` and `DocWrite.ClearValue` are new fields.
  - New calls: `GetDocument` (JSON, value, and a hash covering both), `UpsertDocument`,
    `PutDocumentIfAbsent` and `ReplaceDocumentIf`.
  - `GetBatch` entries now carry `Value`.
  - Over binary bodies, `commitTransaction` sends values through the side channel.
  - Every value operation needs `doc-values` to have been agreed.
- **Service.** `--document-value-max-kb` (`KDB_DOCUMENT_VALUE_MAX_KB`,
  `storage.documentValueMaxKB`): 0 means off, 256 is the maximum. It marks every namespace the
  process opens.
- **Not done.**
  - ~~Raw op values inside `TxCommitMulti`.~~ Done: `TxCommitMultiMessage` binary field 3,
    repeated nested `{1 part index, 2 opIndex, 3 value}`, is TX_COMMIT field 4 with the part named
    (`TxCommitMultiPart.OpValues` in Go). The same rules hold: the write must be `valueMode: "set"`
    with an empty `value`, the JSON codec refuses side-channel values, and a value naming a part
    that does not exist is a decode error. It has its own wire feature, `multi-op-values`
    (`wire.WireFeatureMultiOpValues`), because Go servers acked `doc-values` before field 3 existed
    and would skip it, committing the write with its value empty. Without it the Go client
    `CommitAcross` keeps values inline as base64. The server applies the values per part before
    `CommitAcross` admits it, so each namespace's cap (`VALUE_TOO_LARGE`) refuses the whole group.
    Go only: Kotlin, TS and Rust have no `TxCommitMulti`. Go golden frame in
    `wire/multi_commit_values_test.go`; e2e in `test_cross_namespace_transactions.py`.
  - Kotlin merges: a Kotlin merge rebase carries values as Go's does, but Kotlin merges are not
    deterministic, so there is no claim that a Kotlin merge stores what a Go merge would.
  - The Kotlin JDBC client sends no values (it has no API for them).
- **TS client (`packages/kdb-client`).** Matches the Go client: it offers `doc-values` and
  `doc-get-batch`, and adds `DocWrite.value`/`clearValue` (`Uint8Array`), `getDocument`,
  `upsertDocument`, `putDocumentIfAbsent`, `replaceDocumentIf` and `getBatch` (0x58/0x59, which it
  lacked). Over binary bodies a transaction's set values go through the TX_COMMIT field 4 side
  channel. `getWithHash` now hashes the value too, so `replaceIf` (which keeps it) still matches.
  `VALUE_TOO_LARGE` is `KdbValueTooLargeError`. Goldens: `kdb-tsfixtures` writes
  `doc-values.json` (hashes, value and batch frames, transactions) apart from `hashes.json`, which
  the Rust, Kotlin and replica tests share and which don't hash values. `interop-values.test.ts`
  runs it against `kdb-service --document-value-max-kb 64`.

## Item 1 as built (part 3: peer sync)

- **Capability.** `values` (`wire.SyncCapValues`), in `HostCapabilities` and so in
  `ClientCapabilities`; a projection session offers it too. Kotlin's peer sync (`SyncV2.CAP_VALUES`,
  host and client) and the Kotlin replica offer it as well.
- **Frames.** Every document a peer-sync frame carries gets an optional `value` field (base64,
  like the envelope's other byte fields, and absent without a value, so frames without values are
  unchanged): `SNAPSHOT_PAGE`, `GRAFT_PUSH`, `OBJECT_FETCH_RESULT` and `PROJECT_PAGE` documents
  (`wire.SnapshotDoc.Value`) and `DOC_FETCH_RESULT` documents (`wire.FetchedDoc.Value`). Peer
  sync is a JSON envelope throughout, so the stored-body framing would have gone over as base64
  too; a separate field keeps `body` the JSON every reader already expects.
- **The gate.** Pages are always built with values, and the host decides at the point it answers
  (`peersync/values.go`): a peer that didn't agree `values` is refused the whole frame with
  `storage.ErrDocumentValueNotSyncable`, answered `UNSUPPORTED`, and never sent a body without
  its value. A graft push checks the host's capabilities the same way. A namespace with no values
  never meets the check, so an older peer syncs it as before.
- **Sending side.**
  - `StreamTreeBodies` hands over each version's value, and the sorted snapshot copy and the
    staging spool keep it (`uvarint` value length after the body's; the files never outlive the
    process).
  - `findBody` (repair), `docFetch`, the projection pager and `withAttachmentOnlyChanges` carry
    `doc.Value`.
- **Receiving side.** Every document is checked against its content hash with its value.
  - Snapshot install puts the value through `ApplySnapshotBatch`, which stores the framed body and
    marks the namespace's `ValueTracker`.
  - Fast-forward ingest (`applyAndVerify`), the merge's storage writes and the from-commit tree
    fold of a snapshot state now keep the op's value; before, a pulled commit carrying a value
    built a different tree from the one it declared, so commit replication of values didn't work
    either.
  - `RepairSession.Fetch` and `server.BodyFetcher` return `document.Document`. Scrub rewrites
    with the value spelled out (set, or clear), and a squash installs it and persists the framed
    body (`document.EncodeBody`) through `PersistSquash`.
  - `ForeignTreeStore.StoreForeignTree` takes documents, so a graft keeps values.
  - A projection write spells the value out as set or clear, so a value cleared at the source
    doesn't survive. A projection namespace without values refuses one (`VALUE_TOO_LARGE`).
  - Read-through (`ReadThrough.GetFull`, batch gets) answers with the value.
  - Write-back from a projection carries the value as the local write asked: each
    `WriteBackDoc` in `PROJECT_WRITE` has `valueMode` ("set" with `value`, "clear", or omitted
    for keep), and the source applies it as `WriteOp.ValueMode`. The stored op holds only the
    resulting value, so the local commit's message marks (`!v`) each document whose value the
    write set or cleared; a JSON-only edit, a delete and an attachment-only write keep the
    source's value. `baseHash` covers the value, so a value changed at the source since the
    projection's copy is a conflict, and the conflict answer (`WriteBackCurrent.value`) puts the
    projection back with the source's value. A set or clear never goes to a session without
    `values` (the client holds it back, the host refuses it, both `UNSUPPORTED`), and a source
    namespace with values off answers `VALUE_TOO_LARGE`; either way the write stays pending, not
    applied without its value. Tests: `go/kdb/server/writeback_values_test.go`,
    `go/kdb/peersync/writeback_values_test.go`.
- **Values off on the receiver.** A namespace whose values are off on this node (no
  `--document-value-max-kb`, no marker) refuses a commit, snapshot, graft or squash bringing a
  value (`peersync.ErrValuesOff`, through `IngestEnv.ValuesOff`). Otherwise it would hold values
  that nothing records, and after a restart a replace that keeps the value wouldn't read it.
  Every replica of a passwordjar namespace needs values on.
- **Merges.** A document's state in a merge is its body and its value (`docVal.value`,
  `sameDoc`). A change to the value alone diverges two sides like any other change, and a
  one-sided change carries its value. Resolution still decides bodies: the value follows the side
  whose body won. When both sides' bodies are the same (or the settled body is a field merge) and
  the values differ, the later write wins (origin commit timestamp, then hash), the same on every
  node.
- **Keep both.** A fork copy keeps the losing side's whole state: `ForkDoc.Value` is written with
  the body, and `ForkID` covers the value (`kdb:fork/2:` with the value's hex; a fork without a
  value keeps its `kdb:fork/1:` id), so a later conflict that loses the same body with another
  value doesn't land on an id the merge won't write again. A fork settlement spells out the kept
  side's value too (`Settlement.Value`, `ValueSet`), because two sides whose bodies match can't be
  told apart by body. This covers every path that forks:
  - a stored procedure in the merge (`ProcedureConflict.Value0`, `Value1`);
  - an operator resolving a queued divergence (`Choose` gets each side's write with its value);
  - an authority overruling a provisional decision. The entry records the displaced side's value
    (`ConflictDetail.IncomingValue`). Resolving spells each value out as set or clear: the kept
    side's value is the document's current one. Before, the resolve's delete-then-write left
    every choice without a value, `take` included.
  - Tests: `go/kdb/server/document_value_fork_test.go`, two nodes over peer sync, for each path.
- **Kotlin peer sync (kdb-peer-sync).** Of the document frames it speaks only `SNAPSHOT_PAGE`;
  commits carry values in their writes already (`KdbOp.Write.value`, in the commit codec).
  - `SnapshotDoc.value` is the optional base64 `value`, encoded and decoded as Go writes it. The
    host sends each document's value to a peer that agreed `values`; to any other it refuses the
    page (`DocumentValueNotSyncableException`, `UNSUPPORTED`). A value counts toward the page
    budget.
  - A snapshot bootstrap builds each `KdbDocument` with its value, so the install's tree check
    covers it; `installSnapshot` stores the framed body (`KdbDocumentBody`), as the file runtime's
    `FileSnapshotPersistence` already did.
  - Values off on the receiver: `PeerSyncNamespace.documentValuesOn` (from
    `PeerClientConfig`/`PeerHostConfig`, wired to `EmbeddedKdbRuntime.documentValuesOn` in
    kdb-service and the CLI) refuses a snapshot document, a pulled page or a pushed `REF_UPDATE`
    whose commits write a value (`DocumentValuesOffException`, Go's `ErrValuesOff`), before
    anything is stored. A namespace takes values when its marker records them, so a value that is
    taken always lands where the marker already is.
  - The CLI takes `--document-value-max-kb` (0 to 256), as kdb-service does.
- **Kotlin replica (kdb-replica).** It offers `values` and holds them.
  - `ReplicaDocument.value`; `Replica.document(ns, id)` reads JSON and value, and
    `Replica.put(ns, id, json, value)` sets (or, with null, clears) one.
  - Snapshot, `OBJECT_FETCH_RESULT` and `PROJECT_PAGE` documents decode `value`. Every document is
    checked against its content hash with its value: an object-fetch body one by one, a snapshot
    or squash by the tree it builds (`contentHash(id, json, value)`).
  - Stored records are `contentHash ‖ KdbDocumentBody` (store-backed and projection namespaces),
    so a record without a value is what it was. A fast-forward stages each write's value.
  - A local commit's writes spell their value out (`resolveLocalValues`): a keep takes the value
    held now, so a JSON `put` never drops a replicated value.
  - The file-backed namespace (`FileReplicaNamespace`) records `document-values` in its marker
    (`markDocumentValues`) before the first value is written, and keeps staged convergence
    documents with their values.
  - A projection holds its documents' values. Write-back still carries JSON: a local write keeps
    the value, its base hash covers it, and a write that sets or clears a value on a projection is
    refused rather than sent without it.
- **Go↔Kotlin goldens.** `go/kdb/peersync/kotlin_golden_test.go` adds a hello offering `values`, a
  `SNAPSHOT_FETCH` and a `SNAPSHOT_PAGE` whose documents carry (or lack) values over a commit whose
  write carries one; `SyncV2AttachmentsTest` decodes and re-encodes them byte for byte.
- **Kotlin tests.** `PeerSyncDocumentValuesTest` (kdb-embed: Kotlin↔Kotlin bootstrap and pull of
  set, clear, value-only and keeping writes, a shallow re-serve, and the values-off refusals),
  `SnapshotPagingTest`, and `LiveValuesTest` (kdb-replica against go/cmd/kdb-replicahost, which
  now runs with values on and takes `value`/`clearValue` on `put`): snapshot, replay, squash,
  local writes, a file replica's reopen and marker, and a projection with write-back.
  `go/kdb/integration/values_peersync_interop_test.go` runs real processes both ways: the Kotlin
  CLI bootstraps from a shallow Go node and pulls its commits (Go then opens Kotlin's directory and
  reads the values), kdb-service serves a snapshot and commits to a fresh Go node and takes a Go
  push, and each side refuses a peer without values and a namespace with values off.
- **Tests.** `go/kdb/server/document_value_peersync_test.go` covers:
  - snapshot bootstrap under `history = full` and `none`, then a pull that clears and sets
    values, a keeping replace and a restart;
  - `DOC_FETCH` and `OBJECT_FETCH`;
  - a scrub repair from a peer;
  - projection and read-through;
  - a divergent merge (a value-only change and a value conflict);
  - refusal to an older peer, and refusal into a namespace with values off.
- **Not done.**
  - A field-merge settles a conflict where one side changed only the body and the other only the
    value by taking the body side's state, so the other side's new value is lost. Field-merge
    should treat the value as one more field.
  - A `take` from a procedure or an operator settles a conflict whose two bodies match by the
    later write's value, not by the side it took. Setting `Settlement.ValueSet` there would fix it.

## Item 1 as built (part 4: the Kotlin server)

The Kotlin server (kdb-server, kdb-service) accepts and serves values as the Go server does.

- **Wire.** `WIRE_FEATURE_DOC_VALUES` is in `SUPPORTED_WIRE_FEATURES`, so the server acks
  `doc-values` with binary frames, as Go does, whether or not the namespace has values on (a
  value write to a namespace without them is refused). Kotlin encodes and decodes Upsert fields 5
  and 6, `DocumentGetResult` field 8, `TxCommit` field 4 (the raw side channel, which a JSON codec
  refuses), and the JSON forms. Go and Kotlin pin the same frames
  (`go/kdb/wire/document_value_frames_test.go`, `kdb-wire/.../DocumentValueWireTest.kt`).
- **Model.** `KdbOp.Write.valueMode` (`KdbValueMode`: keep, set, clear) is request-only, like
  `replace`. A keep write that carries a value is a stored op replayed, and staging treats it as a
  set; a Go client never sends one.
  - A merge keeps the value from the baseline it merges over.
  - A replace keeps the value stored in the tree the write lands on, not the client's older base.
  - A merge rebase spells the value out as set or clear.
  - Upsert is anchored on the head read inside the write gate, so a keep after a queued value
    change keeps the newer value.
- **Preconditions.** Kotlin had none: its transaction codec ignored `preconditions`, so a Go
  client's compare-and-set against a Kotlin server committed unconditionally. `KdbTransaction` now
  carries them (`KdbPrecondition`, the Go names), the codec reads and writes them (an unknown kind
  is refused), and the engine checks them against the target tree inside the gate under every
  conflict policy, exempting guarded ops from the base-version check. A failure is a
  `PRECONDITION_FAILED` conflict with `actualContentHash`. The server's conflict report now lists
  its conflicts, as Go's does, so a Go client sees `PreconditionError`. Go/Kotlin golden:
  `transactionPreconditionGolden`.
- **Cap.** `checkDocumentValues` runs before the write gate on every commit and Upsert:
  `VALUE_TOO_LARGE` for a value over `EmbeddedKdbRuntime.documentValueMaxBytes`, or any value when
  `documentValuesOn` is off.
- **Batch get.** The server now serves `DOCUMENT_GET_BATCH`. It had acked `doc-get-batch` without
  a handler, so a Go client's batch never got an answer. Entries carry the value, and the hash
  covers it. Over 256 ids or 12 MiB is `RESOURCE_EXHAUSTED`. A `minCommit` the node doesn't hold
  is `UNAVAILABLE`, since one node never receives it by waiting.
- **Config.** `openFileRuntime(documentValueMaxBytes = …)` writes the marker, as Go's
  `DocumentValueMaxBytes` does. kdb-service takes `--document-value-max-kb` (env
  `KDB_DOCUMENT_VALUE_MAX_KB`), 0 to 256. A `--memory` service has no marker; values are just on.
- **Cross-implementation test.** `go/kdb/client/jvm_document_values_interop_test.go` (tag
  `interop`) runs the Go client against a real kdb-service. It covers values through Upsert, get,
  batch and TX_COMMIT, put-if-absent and compare-and-swap over the value hash, keep, set and clear,
  and the cap. CI's `go-interop` job starts the service with `--document-value-max-kb 1`.

## Item 4 as built: client certificate to principal (reduced scope)

- **Where it applies.** On `tcps://` and `grpcs://` with `--tls-client-auth`, the handshake looks
  at the client certificate the TLS handshake verified against `--tls-ca`. That's the leaf of the
  first verified chain, never just the one the client presented
  (`auth.PeerCertificateSource`).
  - The TCP side reads it from `tls.Conn`.
  - The gRPC side reads it from the stream's peer.
- **Configuration.** `--cert-map FILE` holds
  `{"principals":[{"sha256":"<hex>","user":"u"} | {"san":"<name>","user":"u"}],"deny":["<hex>"]}`.
  Fingerprints are the SHA-256 of the certificate's DER, with or without colons. The file is
  reloaded while the service runs; see "Reloading and revocation" below.
- **Modes** (`--cert-auth`):
  - `off` (the default): credentials decide, as before. The deny-list still applies.
  - `principal`: the certificate names the user, and no token is needed. A token that's also sent
    must name the same user.
  - `require-match`: a mapped certificate *and* credentials naming the same user. The token is a
    second factor.
- **The deny-list** is checked first. A denied certificate is refused even with a valid token, and
  even when it's mapped.
- **Startup checks.** A mapping mode without `--rbac` is refused at startup, and so is any
  certificate setting without `--tls-client-auth`.
- **Tests.**
  - `go/kdb/auth/cert_test.go` covers every mode.
  - `go/kdb/client/cert_auth_test.go` runs over a real `tcps://` listener.
  - `rust/kdb-client/tests/grpc.rs` runs `require-match` and a denied certificate over `grpcs://`.
- **Per device.** Each passwordjar device has its own certificate, signed by passwordjar's CA
  (`--tls-ca`). `--cert-map` maps each one, by fingerprint or SAN, to that device's RBAC user.
  Revoking a lost device means adding its fingerprint to `deny`.
- **Reloading and revocation.** `kdb-service` reloads `--cert-map` on `SIGHUP` and when the
  file's modification time or size changes (polled every 2 s, `auth.WatchCertMap`), so a deny
  takes effect within seconds, without a restart.
  - The new map replaces the old one atomically (`atomic.Pointer`). Every namespace runtime shares
    the one `auth.CertPolicy`, so they all switch together.
  - A file that can't be read or parsed, or that would leave `principal`/`require-match` with no
    principals, is logged and ignored. The old map stays in force: a bad edit never fails open
    and never empties the map.
  - The log line gives counts (principals, denied, added and removed), never the fingerprints.
  - **Connections already open are checked again.** A connection remembers which certificate
    it authenticated with and which map version checked it. When the map is replaced, the
    connection is checked against the new one, both when the reload happens (even if the
    connection is idle) and before each request it reads afterwards. It is cut off if its
    certificate is now denied or, under `principal`/`require-match`, no longer maps to the same
    user. A request that finds this out is answered `UNAUTHORIZED`, and then the connection is
    closed: on `tcps://` the socket is closed; on `grpcs://` the stream ends with
    `PermissionDenied`. Requests already running when the reload landed are allowed to finish.
    Nothing read after the reload runs on the revoked certificate.
  - Tests: `go/kdb/auth/cert_test.go` (reload, bad files, watcher),
    `go/kdb/client/cert_auth_test.go` (`tcps://`: a new principal starts working, a bad file
    changes nothing, a deny closes an idle connection, refuses a busy one's next request and
    refuses new ones), and `go/grpc/cert_revoke_test.go` (`grpcs://`: the stream ends).
- **Out of scope:**
  - KDB as a certificate authority: devices get their certificates from passwordjar;
  - device-bound tokens (DPoP);
  - checking revocation lists or OCSP. The deny-list is the revocation mechanism.
