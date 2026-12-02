//! No secret reaches `Debug` or an error: a document value or a token, in any form a formatter
//! could print it - as text, as Rust prints a byte vector, as hex, or as the base64 the JSON
//! envelope carries it in.

use base64::Engine as _;
use kdb_wire::message::*;
use kdb_wire::transaction::{self, Op, Transaction, ValueMode};
use kdb_wire::{codec, Codec, Hash, SecretBytes, SecretString, Uuid};

const SECRET: &[u8] = b"hunter2-correct-horse-battery-staple";
const TOKEN: &str = "kdbt_0123_s3cret-token-material";

/// Every way `bytes` could show up in formatted output: as text, hex or base64, and each of
/// those as Rust lists a byte buffer that holds it (`[104, 117, ...]`).
fn forms(bytes: &[u8]) -> Vec<String> {
    let texts = [
        String::from_utf8_lossy(bytes).into_owned(),
        hex::encode(bytes),
        base64::engine::general_purpose::STANDARD.encode(bytes),
    ];
    let mut out = texts.to_vec();
    for t in &texts {
        // A run from the middle, so a longer buffer around it still matches.
        out.push(
            format!("{:?}", &t.as_bytes()[4..16])
                .trim_matches(['[', ']'])
                .to_owned(),
        );
    }
    out
}

#[track_caller]
fn assert_clean(what: &str, printed: &str) {
    for f in forms(SECRET).iter().chain(forms(TOKEN.as_bytes()).iter()) {
        assert!(
            !printed.contains(f.as_str()),
            "{what} prints a secret as {f:?}: {printed}"
        );
    }
}

fn secret() -> SecretBytes {
    SECRET.to_vec().into()
}

fn tx() -> Transaction {
    Transaction {
        id: Uuid::NIL,
        base_version: Hash::ZERO,
        timestamp_micros: 1,
        author_node_id: Uuid::NIL,
        operations: vec![Op::Write {
            doc_id: Uuid::NIL,
            patch: "{}".into(),
            replace: true,
            value: Some(secret()),
            value_mode: ValueMode::Set,
        }],
        preconditions: vec![],
    }
}

fn bodies() -> Vec<Body> {
    let (split_bytes, op_values) = transaction::encode_split(&tx()).unwrap();
    vec![
        Body::Handshake(Handshake {
            token: Some(SecretString::from(TOKEN)),
            ..Default::default()
        }),
        // Over the JSON envelope the value travels inside the transaction, as base64.
        Body::TxCommit(TxCommit {
            transaction_bytes: transaction::encode(&tx()).unwrap(),
            ..Default::default()
        }),
        Body::TxCommit(TxCommit {
            transaction_bytes: split_bytes,
            op_values,
            ..Default::default()
        }),
        Body::Upsert(Upsert {
            value: Some(secret()),
            value_mode: "set".into(),
            ..Default::default()
        }),
        Body::DocumentGetResult(DocumentGetResult {
            json: Some("{}".into()),
            value: Some(secret()),
            ..Default::default()
        }),
        Body::DocumentGetBatchResult(DocumentGetBatchResult {
            entries: vec![DocumentGetBatchEntry {
                present: true,
                value: Some(secret()),
                ..Default::default()
            }],
            ..Default::default()
        }),
    ]
}

#[test]
fn the_secret_forms_are_really_in_the_bytes() {
    // The check above would pass vacuously if the encodings did not carry the secret at all.
    let json_tx = transaction::encode(&tx()).unwrap();
    let b64 = base64::engine::general_purpose::STANDARD.encode(SECRET);
    assert!(String::from_utf8_lossy(&json_tx).contains(&b64));
    assert!(format!("{:?}", SECRET.to_vec()).contains(&forms(SECRET)[3]));
    assert!(format!("{:?}", json_tx).contains(&forms(SECRET)[5]));
}

#[test]
fn debug_prints_no_secret() {
    for (i, body) in bodies().into_iter().enumerate() {
        assert_clean(&format!("body {i}"), &format!("{body:?}"));
        assert_clean(&format!("body {i} (pretty)"), &format!("{body:#?}"));
        let msg = Message {
            header: Header::new(code::TX_COMMIT, 1),
            body,
        };
        assert_clean(&format!("message {i}"), &format!("{msg:?}"));
    }
    assert_clean("transaction", &format!("{:?}", tx()));
    assert_clean("secret bytes", &format!("{:?}", secret()));
    assert_clean("token", &format!("{:?}", SecretString::from(TOKEN)));
}

#[test]
fn decode_errors_print_no_secret() {
    // A reply whose value field has the wrong type: the error names the message, not the value.
    let b64 = base64::engine::general_purpose::STANDARD.encode(SECRET);
    let bad = [
        format!(
            r#"{{"kind":"documentGetResult","documentGetResult":{{"namespace":"n","docId":"d","json":"{{}}","value":["{b64}"],"commitHex":""}}}}"#
        ),
        format!(
            r#"{{"kind":"documentGetResult","documentGetResult":{{"namespace":"n","docId":"d","json":"{{}}","value":"{b64}!","commitHex":""}}}}"#
        ),
        format!(r#"{{"kind":"upsertResult","upsertResult":{{"namespace":["{b64}"]}}}}"#),
        // serde quotes a string where it wanted a number.
        format!(
            r#"{{"kind":"documentGetResult","documentGetResult":{{"namespace":"n","docId":"d","json":"{{}}","retryAfterMs":"{b64}","commitHex":""}}}}"#
        ),
        format!(
            r#"{{"kind":"documentGetResult","documentGetResult":{{"namespace":"n","docId":"d","json":"{{}}","retryAfterMs":"{}","commitHex":""}}}}"#,
            String::from_utf8_lossy(SECRET)
        ),
    ];
    for payload in bad {
        let mut frame = Vec::new();
        let total = (kdb_wire::FRAME_HEADER_SIZE + 1 + payload.len()) as i32;
        frame.extend_from_slice(&total.to_le_bytes());
        frame.extend_from_slice(&code::DOCUMENT_GET_RESULT.to_le_bytes());
        frame.extend_from_slice(&1i16.to_le_bytes());
        frame.extend_from_slice(&7i32.to_le_bytes());
        frame.push(1);
        frame.extend_from_slice(payload.as_bytes());
        let err = codec::decode(&frame).expect_err("decoded a malformed body");
        assert_clean("decode error", &format!("{err} / {err:?}"));
    }
    // And a well-formed one still decodes: the frames above fail on their value, not their shape.
    let ok = Message {
        header: Header::new(code::UPSERT, 1),
        body: Body::Upsert(Upsert {
            value: Some(secret()),
            value_mode: "set".into(),
            ..Default::default()
        }),
    };
    let frame = Codec::default().encode(&ok).unwrap();
    assert_eq!(codec::decode(&frame).unwrap(), ok);
}
