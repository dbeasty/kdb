package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Document values (docs/kdb-document-value-and-batch-get-design.md, item 1) and batch get
// (section 5), in their own file: hashes.json is shared with the Rust, Kotlin and replica tests,
// which do not hash values.

type docValueHashFixture struct {
	Name        string `json:"name"`
	DocID       string `json:"docId"`
	JSON        string `json:"json"`
	ValueHex    string `json:"valueHex"`
	EncodedHex  string `json:"encodedHex"`
	ContentHash string `json:"contentHash"`
}

// docValueFrameFixture is a binary (tag 2) frame. EnvelopeJSON is the same message as a JSON
// envelope when it has one (value fields base64); Payload is the client DTO it decodes to, with
// value fields as base64 and transactionBytes as a number array, for the messages without one.
type docValueFrameFixture struct {
	Name          string `json:"name"`
	Kind          string `json:"kind"`
	TypeCode      int    `json:"typeCode"`
	CorrelationID int    `json:"correlationId"`
	FrameHex      string `json:"frameHex"`
	EnvelopeJSON  string `json:"envelopeJson,omitempty"`
	Payload       any    `json:"payload,omitempty"`
}

type docValuesFixtures struct {
	Hashes       []docValueHashFixture  `json:"hashes"`
	Frames       []docValueFrameFixture `json:"frames"`
	Transactions []transactionFixture   `json:"transactions"`
}

func buildDocValues() docValuesFixtures {
	return docValuesFixtures{Hashes: buildValueHashes(), Frames: buildValueFrames(), Transactions: buildValueTransactions()}
}

// sampleValue is every byte value once, so a codec that treats the value as text fails.
func sampleValue(n int) []byte {
	v := make([]byte, n)
	for i := range v {
		v[i] = byte(i * 7)
	}
	return v
}

func buildValueHashes() []docValueHashFixture {
	cases := []struct {
		name  string
		docID string
		json  string
		value []byte
	}{
		{"noValue", "6f9619ff-8b86-d011-b42d-00cf4fc964ff", `{"name":"ada"}`, nil},
		{"oneByte", "6f9619ff-8b86-d011-b42d-00cf4fc964ff", `{"name":"ada"}`, []byte{0}},
		{"allBytes", "6f9619ff-8b86-d011-b42d-00cf4fc964ff", `{"name":"Köln"}`, sampleValue(256)},
		{"multiByteLength", "ffffffff-ffff-ffff-ffff-ffffffffffff", `{}`, sampleValue(20000)},
	}
	reg := document.WireRegistry()
	out := make([]docValueHashFixture, 0, len(cases))
	for _, tc := range cases {
		doc := document.Document{ID: mustUUID(tc.docID), JSON: tc.json, Value: tc.value}
		encoded, err := codec.EncodeBytes(doc.ToDocumentBodyValue(), document.DocumentBodyType, reg)
		if err != nil {
			fail(fmt.Errorf("%s: %w", tc.name, err))
		}
		var h document.ContentHasher
		sum := h.HashDocument(doc)
		if slow, err := document.ComputeContentHash(doc); err != nil || slow != sum {
			fail(fmt.Errorf("%s: content hashers disagree", tc.name))
		}
		out = append(out, docValueHashFixture{
			Name: tc.name, DocID: tc.docID, JSON: tc.json, ValueHex: hex.EncodeToString(tc.value),
			EncodedHex: hex.EncodeToString(encoded), ContentHash: sum.Hex(),
		})
	}
	return out
}

func buildValueFrames() []docValueFrameFixture {
	jsonCodec := wire.NewCodec(wire.EncodingJSON)
	binCodec := jsonCodec.WithWireFeatures([]string{wire.WireFeatureBinary, wire.WireFeatureBinary2, wire.WireFeatureDocGetBatch, wire.WireFeatureDocValues})
	head := "00" + hex.EncodeToString(make([]byte, 31))
	docID := "6f9619ff-8b86-d011-b42d-00cf4fc964ff"
	zeroID := "00000000-0000-0000-0000-000000000000"
	doc := `{"name":"ada"}`
	value := sampleValue(300)
	b64 := base64.StdEncoding.EncodeToString
	exhausted := wire.ErrorCodeResourceExhausted
	tooLarge := wire.ErrorCodeValueTooLarge

	var h document.ContentHasher
	docHash := h.HashDocument(document.Document{ID: mustUUID(docID), JSON: doc, Value: value})

	txBytes, err := wire.EncodeTransaction(document.Transaction{
		ID: mustUUID("11111111-2222-3333-4444-555555555555"), BaseVersion: mustHash(head),
		Timestamp: codec.TimestampFromEpochMicros(1700000000000000), AuthorNodeID: mustUUID("99999999-8888-7777-6666-555555555555"),
		Operations: []document.Op{
			document.WriteOp{DocID: mustUUID(docID), Patch: doc, ValueMode: document.ValueSet},
			document.WriteOp{DocID: mustUUID(zeroID), Patch: `{}`, ValueMode: document.ValueClear},
		},
	})
	if err != nil {
		fail(err)
	}
	txWire := make([]int, len(txBytes))
	for i, b := range txBytes {
		txWire[i] = int(b)
	}

	cases := []struct {
		name    string
		msg     wire.Message
		payload any // set for messages with no JSON envelope form
	}{
		{"upsertSetValue", wire.UpsertMessage{H: hdr(wire.MsgUpsert, 40), Namespace: "app/vault", DocID: docID, JSON: doc, SessionID: "sess-1", Value: value, ValueMode: "set"}, nil},
		{"upsertClearValue", wire.UpsertMessage{H: hdr(wire.MsgUpsert, 41), Namespace: "app/vault", DocID: docID, JSON: doc, SessionID: "sess-1", ValueMode: "clear"}, nil},
		{"upsertResultValueTooLarge", wire.UpsertResultMessage{H: hdr(wire.MsgUpsertResult, 41), Namespace: "app/vault", Error: strptr("value too large"), ErrorCode: &tooLarge}, nil},
		{"documentGetResultValue", wire.DocumentGetResultMessage{H: hdr(wire.MsgDocumentGetResult, 42), Namespace: "app/vault", DocID: docID, JSON: &doc, CommitHex: head, Value: value}, nil},
		{"txCommitOpValues", wire.TxCommitMessage{H: hdr(wire.MsgTxCommit, 43), Namespace: "app/vault", SessionID: "sess-1", TransactionBytes: txBytes,
			OpValues: []wire.TxOpValue{{OpIndex: 0, Value: value}, {OpIndex: 3, Value: []byte{1}}}},
			map[string]any{"namespace": "app/vault", "sessionId": "sess-1", "transactionBytes": txWire,
				"opValues": []any{map[string]any{"opIndex": 0, "value": b64(value)}, map[string]any{"opIndex": 3, "value": b64([]byte{1})}}}},
		{"documentGetBatch", wire.DocumentGetBatchMessage{H: hdr(wire.MsgDocumentGetBatch, 44), Namespace: "app/vault", IDs: []codec.UUID{mustUUID(docID), mustUUID(zeroID), mustUUID(docID)}, MinCommit: head},
			map[string]any{"namespace": "app/vault", "ids": []string{docID, zeroID, docID}, "minCommit": head, "hashesOnly": false}},
		{"documentGetBatchHashesOnly", wire.DocumentGetBatchMessage{H: hdr(wire.MsgDocumentGetBatch, 45), Namespace: "app/vault", IDs: []codec.UUID{mustUUID(docID)}, HashesOnly: true},
			map[string]any{"namespace": "app/vault", "ids": []string{docID}, "minCommit": "", "hashesOnly": true}},
		{"documentGetBatchResult", wire.DocumentGetBatchResultMessage{H: hdr(wire.MsgDocumentGetBatchResult, 44), Namespace: "app/vault", CommitHex: head,
			Entries: []wire.DocumentGetBatchEntry{
				{ID: mustUUID(docID), Present: true, ContentHash: docHash, JSON: doc, Value: value},
				{ID: mustUUID(zeroID)},
				{ID: mustUUID(docID), Present: true, ContentHash: docHash},
			}},
			map[string]any{"namespace": "app/vault", "commitHex": head, "error": "", "errorCode": "", "retryAfterMs": 0, "entries": []any{
				map[string]any{"id": docID, "present": true, "contentHash": docHash.Hex(), "json": doc, "value": b64(value)},
				map[string]any{"id": zeroID, "present": false, "contentHash": "", "json": "", "value": ""},
				map[string]any{"id": docID, "present": true, "contentHash": docHash.Hex(), "json": "", "value": ""},
			}}},
		{"documentGetBatchResultError", wire.DocumentGetBatchResultMessage{H: hdr(wire.MsgDocumentGetBatchResult, 46), Namespace: "app/vault",
			Error: "batch too large", ErrorCode: exhausted, RetryAfterMs: 50},
			map[string]any{"namespace": "app/vault", "commitHex": "", "entries": []any{}, "error": "batch too large", "errorCode": string(exhausted), "retryAfterMs": 50}},
	}
	out := make([]docValueFrameFixture, 0, len(cases))
	for _, tc := range cases {
		frame, err := binCodec.Encode(tc.msg)
		if err != nil {
			fail(fmt.Errorf("%s: %w", tc.name, err))
		}
		if frame[wire.FrameHeaderSize] != 2 {
			fail(fmt.Errorf("%s: not a binary frame", tc.name))
		}
		f := docValueFrameFixture{
			Name: tc.name, TypeCode: int(tc.msg.Header().MessageType), CorrelationID: tc.msg.Header().CorrelationID,
			FrameHex: hex.EncodeToString(frame), Payload: tc.payload,
		}
		if tc.payload == nil {
			jsonFrame, err := jsonCodec.Encode(tc.msg)
			if err != nil {
				fail(fmt.Errorf("%s: %w", tc.name, err))
			}
			f.EnvelopeJSON = string(jsonFrame[wire.FrameHeaderSize+1:])
			var probe struct {
				Kind string `json:"kind"`
			}
			if err := json.Unmarshal([]byte(f.EnvelopeJSON), &probe); err != nil {
				fail(fmt.Errorf("%s: %w", tc.name, err))
			}
			f.Kind = probe.Kind
		} else {
			f.Kind = map[wire.MessageType]string{
				wire.MsgTxCommit: "txCommit", wire.MsgDocumentGetBatch: "documentGetBatch", wire.MsgDocumentGetBatchResult: "documentGetBatchResult",
			}[tc.msg.Header().MessageType]
		}
		out = append(out, f)
	}
	return out
}

// buildValueTransactions pins a write's value in the transaction JSON: base64 inline with
// valueMode "set", "clear" with no value, and "set" with the value left for the side channel.
func buildValueTransactions() []transactionFixture {
	docID := mustUUID("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
	txID := mustUUID("11111111-2222-3333-4444-555555555555")
	author := mustUUID("99999999-8888-7777-6666-555555555555")
	base := mustHash("00" + hex.EncodeToString(make([]byte, 31)))
	cases := []struct {
		name string
		op   document.WriteOp
	}{
		{"writeSetValueInline", document.WriteOp{DocID: docID, Patch: `{"n":1}`, ValueMode: document.ValueSet, Value: sampleValue(40)}},
		{"writeClearValue", document.WriteOp{DocID: docID, Patch: `{"n":1}`, ValueMode: document.ValueClear}},
		{"replaceSetValueSideChannel", document.WriteOp{DocID: docID, Patch: `{"n":1}`, Replace: true, ValueMode: document.ValueSet}},
	}
	out := make([]transactionFixture, 0, len(cases))
	for _, tc := range cases {
		encoded, err := wire.EncodeTransaction(document.Transaction{
			ID: txID, BaseVersion: base, Timestamp: codec.TimestampFromEpochMicros(1700000000000000),
			AuthorNodeID: author, Operations: []document.Op{tc.op},
		})
		if err != nil {
			fail(fmt.Errorf("%s: %w", tc.name, err))
		}
		wireForm := make([]int, len(encoded))
		for i, b := range encoded {
			wireForm[i] = int(b)
		}
		out = append(out, transactionFixture{Name: tc.name, JSON: string(encoded), WireForm: wireForm})
	}
	return out
}
