//! The Go encoder's fixtures: packages/kdb-client/test/golden (shared with the TypeScript client)
//! and tests/golden/values.json, both written by `go run ./cmd/kdb-tsfixtures`. Every frame the
//! client can encode must come out byte for byte as Go wrote it, and every frame it reads must
//! decode to what Go put in it.

use kdb_wire::message::*;
use kdb_wire::transaction::{self, Op, Precondition, PreconditionKind, Transaction, ValueMode};
use kdb_wire::{content_hash, decode, hash, Codec, Hash, SecretBytes, Uuid};
use serde_json::Value;

fn load(path: &str) -> Value {
    let full = format!("{}/{}", env!("CARGO_MANIFEST_DIR"), path);
    serde_json::from_str(&std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("{full}: {e}")))
        .unwrap()
}

fn ts(name: &str) -> Value {
    load(&format!(
        "../../packages/kdb-client/test/golden/{name}.json"
    ))
}

fn unhex(s: &str) -> Vec<u8> {
    hex::decode(s).unwrap()
}

/// Kinds this client sends, whose JSON envelope must match Go's byte for byte.
const SENT_JSON: &[&str] = &["sessionBegin", "documentGet", "upsert"];

#[test]
fn json_frames() {
    let mut decoded = 0;
    for f in ts("frames").as_array().unwrap() {
        let name = f["name"].as_str().unwrap();
        let frame = unhex(f["frameHex"].as_str().unwrap());
        let msg = match decode(&frame) {
            Ok(m) => m,
            // sqlExec and leases: not in this client's message set.
            Err(kdb_wire::WireError::Unsupported(_)) => continue,
            Err(e) => panic!("{name}: {e}"),
        };
        decoded += 1;
        assert_eq!(
            msg.header.correlation_id as i64,
            f["correlationId"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(
            msg.header.message_type as i64,
            f["typeCode"].as_i64().unwrap(),
            "{name}"
        );
        if SENT_JSON.contains(&f["kind"].as_str().unwrap()) {
            let again = Codec { binary: false }.encode(&msg).unwrap();
            assert_eq!(
                hex::encode(&again),
                f["frameHex"].as_str().unwrap(),
                "{name}: re-encoded"
            );
        }
    }
    assert!(decoded >= 9, "only {decoded} JSON fixtures decoded");
}

#[test]
fn json_handshake_and_ack() {
    let frames = ts("frames");
    let by = |n: &str| {
        frames
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == n)
            .unwrap()
            .clone()
    };
    match decode(&unhex(by("handshake")["frameHex"].as_str().unwrap()))
        .unwrap()
        .body
    {
        Body::Handshake(h) => assert_eq!(h.token.unwrap().expose(), "alice:secret"),
        b => panic!("{b:?}"),
    }
    match decode(&unhex(
        by("handshakeAckRejected")["frameHex"].as_str().unwrap(),
    ))
    .unwrap()
    .body
    {
        Body::HandshakeAck(a) => {
            assert!(!a.accepted);
            assert_eq!(a.rejection_reason.as_deref(), Some("bad token"));
        }
        b => panic!("{b:?}"),
    }
    // What this client sends: the TypeScript client's handshake, under the same keys.
    let mine = Codec::default()
        .encode(&Message {
            header: Header::new(code::HANDSHAKE, 1),
            body: Body::Handshake(Handshake {
                node_id: "kdb-client-rs".into(),
                namespaces: vec![],
                max_frame_bytes: 16 << 20,
                token: Some("t".into()),
                wire_features: vec!["binary-frames".into()],
            }),
        })
        .unwrap();
    let env: Value = serde_json::from_slice(&mine[13..]).unwrap();
    let theirs: Value =
        serde_json::from_str(by("handshake")["envelopeJson"].as_str().unwrap()).unwrap();
    let keys = |v: &Value| {
        v["handshake"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    for k in keys(&theirs) {
        assert!(env["handshake"].get(&k).is_some(), "handshake lacks {k}");
    }
}

#[test]
fn binary_frames_match_their_json_and_reencode() {
    let mut n = 0;
    for f in ts("binary-frames").as_array().unwrap() {
        let name = f["name"].as_str().unwrap();
        let frame = unhex(f["frameHex"].as_str().unwrap());
        let bin = match decode(&frame) {
            Ok(m) => m,
            Err(kdb_wire::WireError::Unsupported(_)) => continue,
            Err(e) => panic!("{name}: {e}"),
        };
        n += 1;
        // The same message through its JSON envelope.
        let mut json_frame = frame[..12].to_vec();
        json_frame.push(1);
        json_frame.extend_from_slice(f["envelopeJson"].as_str().unwrap().as_bytes());
        let len = (json_frame.len() as i32).to_le_bytes();
        json_frame[..4].copy_from_slice(&len);
        let json = decode(&json_frame).unwrap_or_else(|e| panic!("{name} json: {e}"));
        assert_eq!(
            bin.body, json.body,
            "{name}: binary and JSON decode differently"
        );
        // And back to Go's bytes.
        let again = Codec { binary: true }.encode(&bin).unwrap();
        assert_eq!(
            hex::encode(&again),
            f["frameHex"].as_str().unwrap(),
            "{name}: re-encoded"
        );
    }
    assert!(n >= 20, "only {n} binary fixtures decoded");
}

#[test]
fn content_hashes() {
    for h in ts("hashes").as_array().unwrap() {
        let id = Uuid::parse(h["docId"].as_str().unwrap()).unwrap();
        let json = h["json"].as_str().unwrap();
        assert_eq!(
            hex::encode(hash::document_body_bytes(&id, json, None)),
            h["encodedHex"].as_str().unwrap(),
            "{}",
            h["name"]
        );
        assert_eq!(
            content_hash(&id, json, None).to_hex(),
            h["contentHash"].as_str().unwrap(),
            "{}",
            h["name"]
        );
    }
    for h in load("tests/golden/values.json")["hashes"]
        .as_array()
        .unwrap()
    {
        let id = Uuid::parse(h["docId"].as_str().unwrap()).unwrap();
        let json = h["json"].as_str().unwrap();
        let value = unhex(h["valueHex"].as_str().unwrap());
        let v = Some(value.as_slice());
        assert_eq!(
            hex::encode(hash::document_body_bytes(&id, json, v)),
            h["encodedHex"].as_str().unwrap(),
            "{}",
            h["name"]
        );
        assert_eq!(
            content_hash(&id, json, v).to_hex(),
            h["contentHash"].as_str().unwrap(),
            "{}",
            h["name"]
        );
    }
}

fn fixture_tx(writes: Vec<Op>, pres: Vec<Precondition>) -> Transaction {
    Transaction {
        id: Uuid::parse("11111111-2222-3333-4444-555555555555").unwrap(),
        base_version: Hash::ZERO,
        timestamp_micros: 1_700_000_000_000_000,
        author_node_id: Uuid::parse("99999999-8888-7777-6666-555555555555").unwrap(),
        operations: writes,
        preconditions: pres,
    }
}

fn write(doc: &str, patch: &str) -> Op {
    Op::Write {
        doc_id: Uuid::parse(doc).unwrap(),
        patch: patch.into(),
        replace: false,
        value: None,
        value_mode: ValueMode::Keep,
    }
}

const DOC: &str = "6f9619ff-8b86-d011-b42d-00cf4fc964ff";

#[test]
fn transactions() {
    let h11 = Hash::from_hex(&format!("11{}", "00".repeat(31))).unwrap();
    let want = |name: &str, fixtures: &Value| -> String {
        fixtures
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .unwrap()["json"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let tsx = ts("transactions");
    let cases = [
        (
            "writeNoPreconditions",
            fixture_tx(vec![write(DOC, r#"{"n":1}"#)], vec![]),
        ),
        (
            "writeExpectAbsent",
            fixture_tx(
                vec![write(DOC, r#"{"n":1}"#)],
                vec![Precondition {
                    op_index: 0,
                    kind: PreconditionKind::ExpectAbsent,
                }],
            ),
        ),
        (
            "writeExpectContentHash",
            fixture_tx(
                vec![write(DOC, r#"{"n":2}"#)],
                vec![Precondition {
                    op_index: 0,
                    kind: PreconditionKind::ExpectContentHash(h11),
                }],
            ),
        ),
        (
            "multiWrite",
            fixture_tx(
                vec![
                    write(DOC, r#"{"n":1}"#),
                    write("00000000-0000-0000-0000-000000000001", r#"{"n":2}"#),
                ],
                vec![],
            ),
        ),
    ];
    for (name, tx) in cases {
        assert_eq!(
            String::from_utf8(transaction::encode(&tx).unwrap()).unwrap(),
            want(name, &tsx),
            "{name}"
        );
    }

    let vals = load("tests/golden/values.json")["transactions"].clone();
    let secret = SecretBytes::from(&[0u8, 1, 2, 0xff][..]);
    let set = |patch: &str, replace: bool| Op::Write {
        doc_id: Uuid::parse(DOC).unwrap(),
        patch: patch.into(),
        replace,
        value: Some(secret.clone()),
        value_mode: ValueMode::Set,
    };
    let replace_if = fixture_tx(
        vec![set(r#"{"n":2}"#, true)],
        vec![Precondition {
            op_index: 0,
            kind: PreconditionKind::ExpectContentHash(h11),
        }],
    );
    assert_eq!(
        String::from_utf8(transaction::encode(&replace_if).unwrap()).unwrap(),
        want("replaceIfWithValue", &vals)
    );
    // Split: the JSON keeps the mode and loses the value, which goes raw beside it.
    let absent = fixture_tx(
        vec![set(r#"{"n":1}"#, false)],
        vec![Precondition {
            op_index: 0,
            kind: PreconditionKind::ExpectAbsent,
        }],
    );
    let (bytes, values) = transaction::encode_split(&absent).unwrap();
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        want("valueInSideChannel", &vals)
    );
    assert_eq!(
        values,
        vec![TxOpValue {
            op_index: 0,
            value: secret.clone()
        }]
    );
    let clear = fixture_tx(
        vec![
            Op::Write {
                doc_id: Uuid::parse(DOC).unwrap(),
                patch: "{}".into(),
                replace: false,
                value: None,
                value_mode: ValueMode::Clear,
            },
            Op::Delete {
                doc_id: Uuid::parse("00000000-0000-0000-0000-000000000001").unwrap(),
            },
        ],
        vec![],
    );
    assert_eq!(
        String::from_utf8(transaction::encode(&clear).unwrap()).unwrap(),
        want("clearValue", &vals)
    );
}

fn value_hex(v: &Option<SecretBytes>) -> String {
    v.as_ref()
        .map(|v| hex::encode(v.expose()))
        .unwrap_or_default()
}

#[test]
fn batch_and_value_frames() {
    for f in load("tests/golden/values.json")["frames"]
        .as_array()
        .unwrap()
    {
        let name = f["name"].as_str().unwrap();
        let frame = unhex(f["frameHex"].as_str().unwrap());
        let msg = decode(&frame).unwrap_or_else(|e| panic!("{name}: {e}"));
        let want = &f["fields"];
        match &msg.body {
            Body::DocumentGetBatch(m) => {
                assert_eq!(m.namespace, want["namespace"]);
                let ids: Vec<String> = m.ids.iter().map(|i| i.to_string()).collect();
                assert_eq!(serde_json::json!(ids), want["ids"], "{name}");
                assert_eq!(m.min_commit, want["minCommit"]);
                assert_eq!(m.hashes_only, want["hashesOnly"]);
            }
            Body::DocumentGetBatchResult(m) => {
                assert_eq!(m.commit_hex, want["commitHex"], "{name}");
                assert_eq!(m.error, want["error"]);
                assert_eq!(m.error_code, want["errorCode"]);
                assert_eq!(m.retry_after_ms, want["retryAfterMs"].as_i64().unwrap());
                let entries = want["entries"].as_array().unwrap();
                assert_eq!(m.entries.len(), entries.len(), "{name}");
                for (e, w) in m.entries.iter().zip(entries) {
                    assert_eq!(e.id.to_string(), w["id"]);
                    assert_eq!(e.present, w["present"]);
                    let h = if e.present {
                        e.content_hash.to_hex()
                    } else {
                        String::new()
                    };
                    assert_eq!(h, w["contentHash"]);
                    assert_eq!(e.json, w["json"]);
                    assert_eq!(value_hex(&e.value), w["valueHex"]);
                }
            }
            Body::DocumentGetResult(m) => {
                assert_eq!(serde_json::json!(m.json), want["json"], "{name}");
                assert_eq!(value_hex(&m.value), want["valueHex"], "{name}");
                assert_eq!(m.commit_hex, want["commitHex"]);
                if let Some(code) = want.get("errorCode") {
                    assert_eq!(serde_json::json!(m.error_code), *code, "{name}");
                }
            }
            Body::Upsert(m) => {
                assert_eq!(m.json, want["json"]);
                assert_eq!(m.session_id, want["sessionId"]);
                assert_eq!(value_hex(&m.value), want["valueHex"], "{name}");
                assert_eq!(m.value_mode, want["valueMode"]);
            }
            Body::UpsertResult(m) => {
                assert_eq!(
                    m.error_code.as_deref().unwrap(),
                    want["errorCode"],
                    "{name}"
                );
                assert_eq!(
                    m.retry_after_ms.unwrap(),
                    want["retryAfterMs"].as_i64().unwrap()
                );
            }
            Body::TxCommit(m) => {
                assert_eq!(
                    String::from_utf8(m.transaction_bytes.clone()).unwrap(),
                    want["transactionBytes"]
                );
                let vs: Vec<(i64, String)> = m
                    .op_values
                    .iter()
                    .map(|v| (v.op_index, hex::encode(v.value.expose())))
                    .collect();
                let wv: Vec<(i64, String)> = want["opValues"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| {
                        (
                            v["opIndex"].as_i64().unwrap(),
                            v["valueHex"].as_str().unwrap().to_owned(),
                        )
                    })
                    .collect();
                assert_eq!(vs, wv, "{name}");
            }
            b => panic!("{name}: unexpected {b:?}"),
        }
        let again = Codec { binary: true }.encode(&msg).unwrap();
        assert_eq!(
            hex::encode(&again),
            f["frameHex"].as_str().unwrap(),
            "{name}: re-encoded"
        );
    }
}

#[test]
fn op_values_have_no_json_form() {
    let msg = Message {
        header: Header::new(code::TX_COMMIT, 1),
        body: Body::TxCommit(TxCommit {
            op_values: vec![TxOpValue {
                op_index: 0,
                value: vec![1].into(),
            }],
            ..Default::default()
        }),
    };
    assert!(Codec { binary: false }.encode(&msg).is_err());
}

#[test]
fn frame_cap_and_damage() {
    assert!(kdb_wire::codec::frame_length(&((16i32 << 20) + 1).to_le_bytes()).is_err());
    assert!(kdb_wire::codec::frame_length(&5i32.to_le_bytes()).is_err());
    // A truncated binary body is an error, never a panic.
    let f = ts("binary-frames");
    let frame = unhex(f[15]["frameHex"].as_str().unwrap());
    for cut in 13..frame.len() {
        let mut t = frame[..cut].to_vec();
        let len = (t.len() as i32).to_le_bytes();
        t[..4].copy_from_slice(&len);
        let _ = decode(&t);
    }
}

#[test]
fn secrets_never_print() {
    let v = SecretBytes::from(&b"hunter2"[..]);
    let s = format!("{v:?}");
    assert!(!s.contains("hunter2") && !s.contains("68756e"), "{s}");
    let t: kdb_wire::SecretString = "tok-123".into();
    assert!(!format!("{t:?}").contains("tok-123"));
    let m = Upsert {
        value: Some(v),
        ..Default::default()
    };
    assert!(!format!("{m:?}").contains("hunter2"));
}
