package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

// The Rust client's fixtures (rust/kdb-wire/tests/golden/values.json): what the TypeScript
// fixtures do not cover and the Rust client sends - batch reads, document values in every message
// that carries one, value-bearing content hashes and transactions. Every one is the Go encoder's
// output, so a Rust codec that disagrees disagrees with a live server.

type rustFixtures struct {
	// Frames are binary frames with the fields a decoder must find in them, as JSON.
	Frames       []rustFrame          `json:"frames"`
	Hashes       []rustHash           `json:"hashes"`
	Transactions []transactionFixture `json:"transactions"`
}

type rustFrame struct {
	Name     string          `json:"name"`
	TypeCode int             `json:"typeCode"`
	FrameHex string          `json:"frameHex"`
	Fields   json.RawMessage `json:"fields"`
}

type rustHash struct {
	Name        string `json:"name"`
	DocID       string `json:"docId"`
	JSON        string `json:"json"`
	ValueHex    string `json:"valueHex"`
	EncodedHex  string `json:"encodedHex"`
	ContentHash string `json:"contentHash"`
}

func writeRustFixtures(dir string) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fail(err)
	}
	writeJSON(filepath.Join(dir, "values.json"), rustFixtures{
		Frames: buildRustFrames(), Hashes: buildRustHashes(), Transactions: buildRustTransactions(),
	})
}

func buildRustFrames() []rustFrame {
	c := wire.NewCodec(wire.EncodingJSON).WithWireFeatures(wire.SupportedWireFeatures)
	a := mustUUID("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
	z := mustUUID("00000000-0000-0000-0000-000000000000")
	head := "00" + hex.EncodeToString(make([]byte, 31))
	h7 := mustHash(hex.EncodeToString(repeatBytes(7, 32)))
	secret := []byte{0, 1, 2, 0xff}
	json1 := `{"b":"x"}`
	retry := 50
	tooLarge := wire.ErrorCodeValueTooLarge
	notFoundNS := wire.ErrorCodeNamespaceNotFound
	cases := []struct {
		name   string
		msg    wire.Message
		fields any
	}{
		{"documentGetBatch", wire.DocumentGetBatchMessage{H: hdr(wire.MsgDocumentGetBatch, 21), Namespace: "vault/items", IDs: []codec.UUID{a, z}, MinCommit: head},
			map[string]any{"namespace": "vault/items", "ids": []string{a.String(), z.String()}, "minCommit": head, "hashesOnly": false}},
		{"documentGetBatchHashesOnly", wire.DocumentGetBatchMessage{H: hdr(wire.MsgDocumentGetBatch, 22), Namespace: "vault/items", IDs: []codec.UUID{a}, HashesOnly: true},
			map[string]any{"namespace": "vault/items", "ids": []string{a.String()}, "minCommit": "", "hashesOnly": true}},
		{"documentGetBatchResult", wire.DocumentGetBatchResultMessage{H: hdr(wire.MsgDocumentGetBatchResult, 21), Namespace: "vault/items", CommitHex: head,
			Entries: []wire.DocumentGetBatchEntry{{ID: a, Present: true, ContentHash: h7, JSON: json1, Value: secret}, {ID: z}}},
			map[string]any{"namespace": "vault/items", "commitHex": head, "entries": []map[string]any{
				{"id": a.String(), "present": true, "contentHash": h7.Hex(), "json": json1, "valueHex": hex.EncodeToString(secret)},
				{"id": z.String(), "present": false, "contentHash": "", "json": "", "valueHex": ""}}, "error": "", "errorCode": "", "retryAfterMs": 0}},
		{"documentGetBatchResultError", wire.DocumentGetBatchResultMessage{H: hdr(wire.MsgDocumentGetBatchResult, 23), Namespace: "vault/items", Error: "busy", ErrorCode: wire.ErrorCodeBusy, RetryAfterMs: 50},
			map[string]any{"namespace": "vault/items", "commitHex": "", "entries": []any{}, "error": "busy", "errorCode": "BUSY", "retryAfterMs": 50}},
		{"documentGetBatchResultNamespaceNotFound", wire.DocumentGetBatchResultMessage{H: hdr(wire.MsgDocumentGetBatchResult, 28), Namespace: "vault/never",
			Error: "kdb server: unknown namespace: vault/never", ErrorCode: wire.ErrorCodeNamespaceNotFound},
			map[string]any{"namespace": "vault/never", "commitHex": "", "entries": []any{}, "error": "kdb server: unknown namespace: vault/never", "errorCode": "NAMESPACE_NOT_FOUND", "retryAfterMs": 0}},
		{"documentGetResultNamespaceNotFound", wire.DocumentGetResultMessage{H: hdr(wire.MsgDocumentGetResult, 29), Namespace: "vault/never", DocID: a.String(),
			Error: strptr("kdb server: unknown namespace: vault/never"), ErrorCode: &notFoundNS},
			map[string]any{"namespace": "vault/never", "docId": a.String(), "json": nil, "valueHex": "", "commitHex": "", "errorCode": "NAMESPACE_NOT_FOUND"}},
		{"documentGetResultValue", wire.DocumentGetResultMessage{H: hdr(wire.MsgDocumentGetResult, 24), Namespace: "vault/items", DocID: a.String(), JSON: &json1, Value: secret, CommitHex: head},
			map[string]any{"namespace": "vault/items", "docId": a.String(), "json": json1, "valueHex": hex.EncodeToString(secret), "commitHex": head}},
		{"upsertSetValue", wire.UpsertMessage{H: hdr(wire.MsgUpsert, 25), Namespace: "vault/items", DocID: a.String(), JSON: json1, SessionID: "s", Value: secret, ValueMode: "set"},
			map[string]any{"namespace": "vault/items", "docId": a.String(), "json": json1, "sessionId": "s", "valueHex": hex.EncodeToString(secret), "valueMode": "set"}},
		{"upsertClearValue", wire.UpsertMessage{H: hdr(wire.MsgUpsert, 26), Namespace: "vault/items", DocID: a.String(), JSON: `{}`, ValueMode: "clear"},
			map[string]any{"namespace": "vault/items", "docId": a.String(), "json": `{}`, "sessionId": "", "valueHex": "", "valueMode": "clear"}},
		{"upsertResultValueTooLarge", wire.UpsertResultMessage{H: hdr(wire.MsgUpsertResult, 25), Namespace: "vault/items", Error: strptr("value too large"), ErrorCode: &tooLarge, RetryAfterMs: &retry},
			map[string]any{"namespace": "vault/items", "commitHex": "", "error": "value too large", "errorCode": "VALUE_TOO_LARGE", "retryAfterMs": 50}},
		{"txCommitOpValues", wire.TxCommitMessage{H: hdr(wire.MsgTxCommit, 27), Namespace: "vault/items", SessionID: "s", TransactionBytes: []byte(`{"id":"x"}`),
			OpValues: []wire.TxOpValue{{OpIndex: 0, Value: secret}, {OpIndex: 2, Value: []byte{9}}}},
			map[string]any{"namespace": "vault/items", "sessionId": "s", "transactionBytes": `{"id":"x"}`, "opValues": []map[string]any{
				{"opIndex": 0, "valueHex": hex.EncodeToString(secret)}, {"opIndex": 2, "valueHex": "09"}}}},
	}
	out := make([]rustFrame, 0, len(cases))
	for _, tc := range cases {
		frame, err := c.Encode(tc.msg)
		if err != nil {
			fail(fmt.Errorf("%s: %w", tc.name, err))
		}
		if frame[wire.FrameHeaderSize] != 2 {
			fail(fmt.Errorf("%s: not a binary frame", tc.name))
		}
		fields, err := json.Marshal(tc.fields)
		if err != nil {
			fail(err)
		}
		out = append(out, rustFrame{Name: tc.name, TypeCode: int(tc.msg.Header().MessageType), FrameHex: hex.EncodeToString(frame), Fields: fields})
	}
	return out
}

func buildRustHashes() []rustHash {
	cases := []struct {
		name, docID, json string
		value             []byte
	}{
		{"noValue", "6f9619ff-8b86-d011-b42d-00cf4fc964ff", `{"b":"x"}`, nil},
		{"smallValue", "6f9619ff-8b86-d011-b42d-00cf4fc964ff", `{"b":"x"}`, []byte{0, 1, 2, 0xff}},
		{"zeroIDValue", "00000000-0000-0000-0000-000000000000", `{}`, []byte{0}},
		{"multiByteValueLength", "ffffffff-ffff-ffff-ffff-ffffffffffff", `{"k":1}`, repeatBytes(0xab, 300)},
	}
	reg := document.WireRegistry()
	out := make([]rustHash, 0, len(cases))
	for _, tc := range cases {
		doc := document.Document{ID: mustUUID(tc.docID), JSON: tc.json, Value: tc.value}
		encoded, err := codec.EncodeBytes(doc.ToDocumentBodyValue(), document.DocumentBodyType, reg)
		if err != nil {
			fail(err)
		}
		h, err := doc.ContentHash()
		if err != nil {
			fail(err)
		}
		out = append(out, rustHash{Name: tc.name, DocID: tc.docID, JSON: tc.json, ValueHex: hex.EncodeToString(tc.value),
			EncodedHex: hex.EncodeToString(encoded), ContentHash: h.Hex()})
	}
	return out
}

func buildRustTransactions() []transactionFixture {
	docID := mustUUID("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
	txID := mustUUID("11111111-2222-3333-4444-555555555555")
	author := mustUUID("99999999-8888-7777-6666-555555555555")
	base := mustHash("00" + hex.EncodeToString(make([]byte, 31)))
	hash := mustHash("11" + hex.EncodeToString(make([]byte, 31)))
	ts := codec.TimestampFromEpochMicros(1700000000000000)
	cases := []struct {
		name string
		tx   document.Transaction
	}{
		{"replaceIfWithValue", document.Transaction{ID: txID, BaseVersion: base, Timestamp: ts, AuthorNodeID: author,
			Operations:    []document.Op{document.WriteOp{DocID: docID, Patch: `{"n":2}`, Replace: true, Value: []byte{0, 1, 2, 0xff}, ValueMode: document.ValueSet}},
			Preconditions: []document.Precondition{{OpIndex: 0, Kind: document.ExpectContentHash, ContentHash: hash}}}},
		{"valueInSideChannel", document.Transaction{ID: txID, BaseVersion: base, Timestamp: ts, AuthorNodeID: author,
			Operations:    []document.Op{document.WriteOp{DocID: docID, Patch: `{"n":1}`, ValueMode: document.ValueSet}},
			Preconditions: []document.Precondition{{OpIndex: 0, Kind: document.ExpectAbsent}}}},
		{"clearValue", document.Transaction{ID: txID, BaseVersion: base, Timestamp: ts, AuthorNodeID: author,
			Operations: []document.Op{document.WriteOp{DocID: docID, Patch: `{}`, ValueMode: document.ValueClear}, document.DeleteOp{DocID: mustUUID("00000000-0000-0000-0000-000000000001")}}}},
	}
	out := make([]transactionFixture, 0, len(cases))
	for _, tc := range cases {
		encoded, err := wire.EncodeTransaction(tc.tx)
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

func repeatBytes(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}
