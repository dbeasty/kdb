# kdb-wire

The [KDB](https://github.com/dbeasty/kdb) wire codec for clients: frames, the JSON envelope and
binary message bodies, the transaction encoding, and the document content hash. It does no I/O,
and builds for `wasm32-unknown-unknown`. The async client on top of
it is [`kdb-client`](https://crates.io/crates/kdb-client).

The Go implementation (`go/kdb/wire`) is the reference: every encoding here is tested byte for byte
against fixtures the Go encoder writes (`go run ./cmd/kdb-tsfixtures`).

```toml
[dependencies]
kdb-wire = "0.9"
```

## Frames

A frame is a 12-byte little-endian header (total length, message type, protocol version,
correlation id), an encoding tag, and the body. `Codec { binary: true }` is for a connection whose
handshake agreed `binary-frames`.

```rust
use kdb_wire::message::{code, Body, DocumentGet, Header, Message};
use kdb_wire::{codec, Codec};

let msg = Message {
    header: Header::new(code::DOCUMENT_GET, 7),
    body: Body::DocumentGet(DocumentGet {
        namespace: "vault/items".into(),
        doc_id: "6f9619ff-8b86-d011-b42d-00cf4fc964ff".into(),
        min_commit: String::new(),
    }),
};
let frame = Codec { binary: true }.encode(&msg)?;
// A reader needs the length before the rest of the frame.
let total = codec::frame_length(frame[..4].try_into().unwrap())?;
assert_eq!(total, frame.len());
assert_eq!(codec::decode(&frame)?, msg);
# Ok::<(), kdb_wire::WireError>(())
```

## Transactions and values

A transaction carries its operations and preconditions. Over binary bodies a document value
travels raw beside the transaction (`encode_split`); over the JSON envelope it goes inline as base64
(`encode`).

```rust
use kdb_wire::transaction::{self, Op, Precondition, PreconditionKind, Transaction, ValueMode};
use kdb_wire::{Hash, Uuid};

let id = Uuid::parse("6f9619ff-8b86-d011-b42d-00cf4fc964ff")?;
let tx = Transaction {
    id: Uuid([1; 16]),
    base_version: Hash::ZERO,
    timestamp_micros: 1_700_000_000_000_000,
    author_node_id: Uuid([2; 16]),
    operations: vec![Op::Write {
        doc_id: id,
        patch: r#"{"site":"example.org"}"#.into(),
        replace: true,
        value: Some(b"s3cret".to_vec().into()),
        value_mode: ValueMode::Set,
    }],
    preconditions: vec![Precondition { op_index: 0, kind: PreconditionKind::ExpectAbsent }],
};
let (json, values) = transaction::encode_split(&tx)?;
assert_eq!(values[0].value.expose(), b"s3cret");
assert!(!String::from_utf8_lossy(&json).contains("s3cret"));
# Ok::<(), kdb_wire::WireError>(())
```

## Content hashes

A document's content hash is the SHA-256 of its canonical body: id, JSON and value. A client
computes it from what it read, and a conditional write (`ExpectContentHash`) compares it with the
server's, so a write cannot replace a value it did not read.

```rust
use kdb_wire::{content_hash, Uuid};

let id = Uuid::NIL;
let with_value = content_hash(&id, "{}", Some(b"v"));
assert_ne!(with_value, content_hash(&id, "{}", None));
// An empty value is no value.
assert_eq!(content_hash(&id, "{}", Some(b"")), content_hash(&id, "{}", None));
```

## Secrets

`SecretBytes` (document values) and `SecretString` (tokens) are zeroed on drop, and `Debug` never
prints them. No message's `Debug` prints a value or a token, including a `TxCommit` whose
transaction carries a value inline. Decode errors name the message and field, never a field's
contents. `tests/secrets.rs` checks both.

## License

AGPL-3.0-only, or a commercial license from Limidus Corp; see
[LICENSING.md](https://github.com/dbeasty/kdb/blob/main/LICENSING.md).
