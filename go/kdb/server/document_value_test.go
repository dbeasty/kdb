package server

import (
	"bytes"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/wire"
)

const valueNS = "app/data"

func openValueRuntime(t *testing.T, root string, mode storage.HistoryMode) *KdbServerRuntime {
	t.Helper()
	opts := embed.FileRuntimeOptions{DocumentValueMaxBytes: embed.MaxDocumentValueBytes}
	opts.Storage.HistoryMode = mode
	if mode == storage.HistoryModeNone {
		opts.Storage.Retain = storage.RetentionWindow{Duration: storage.RetainNothing}
	}
	raw, err := embed.OpenFileRuntimeWithOptions(root, "app", valueNS, schema.None(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return NewKdbServerRuntime(raw)
}

func commitValueOps(t *testing.T, rt *KdbServerRuntime, ops ...document.Op) document.Commit {
	t.Helper()
	head, err := rt.Runtime.DAG.Head()
	if err != nil {
		t.Fatal(err)
	}
	id, _ := codec.RandomUUID()
	c, err := rt.Commit(valueNS, document.Transaction{ID: id, BaseVersion: head, Operations: ops,
		Timestamp: codec.TimestampNow(), AuthorNodeID: id}, "", auth.Principal{ID: "tester"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func readValueDoc(t *testing.T, rt *KdbServerRuntime, id codec.UUID) *document.Document {
	t.Helper()
	_, commit, _, err := rt.Runtime.DAG.HeadCommit()
	if err != nil {
		t.Fatal(err)
	}
	d, err := rt.Runtime.Storage.GetDocument(valueNS, id, commit.DocumentTreeHash)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func wantValue(t *testing.T, what string, d *document.Document, json string, value []byte) {
	t.Helper()
	if d == nil {
		t.Fatalf("%s: document missing", what)
	}
	if d.JSON != json || !bytes.Equal(d.Value, value) {
		t.Fatalf("%s: got %s / %d-byte value, want %s / %d-byte value", what, d.JSON, len(d.Value), json, len(value))
	}
}

// TestDocumentValueWriteSemantics: set replaces the value whole, keep (what every write that
// predates values asks) carries it over - through a merge and through a replace - and clear drops
// it. The JSON is merged exactly as before.
func TestDocumentValueWriteSemantics(t *testing.T) {
	rt := openValueRuntime(t, t.TempDir(), storage.HistoryModeFull)
	defer rt.Runtime.Close()
	id := codec.UUID{MSB: 42}
	secret := []byte{0, 1, 2, 0xff}

	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{"a":1}`, Value: secret, ValueMode: document.ValueSet})
	wantValue(t, "set", readValueDoc(t, rt, id), `{"a":1}`, secret)

	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{"b":2}`})
	wantValue(t, "merge keeps", readValueDoc(t, rt, id), `{"a":1,"b":2}`, secret)

	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{"c":3}`, Replace: true})
	wantValue(t, "replace keeps", readValueDoc(t, rt, id), `{"c":3}`, secret)

	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{}`, Value: []byte("new"), ValueMode: document.ValueSet})
	wantValue(t, "set again", readValueDoc(t, rt, id), `{"c":3}`, []byte("new"))

	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{}`, ValueMode: document.ValueClear})
	wantValue(t, "clear", readValueDoc(t, rt, id), `{"c":3}`, nil)

	// The stored op is the whole document, value included, and carries no request-side mode.
	c := commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{}`, Value: secret, ValueMode: document.ValueSet})
	w := c.Operations[0].(document.WriteOp)
	if !bytes.Equal(w.Value, secret) || w.Patch != `{"c":3}` {
		t.Fatalf("stored op: %+v", w)
	}
}

// TestDocumentValuePreconditionCoversValue: a ReplaceIf-style content-hash precondition taken
// before someone else changed only the value is refused - a write cannot replace a secret it did
// not read.
func TestDocumentValuePreconditionCoversValue(t *testing.T) {
	rt := openValueRuntime(t, t.TempDir(), storage.HistoryModeFull)
	defer rt.Runtime.Close()
	id := codec.UUID{MSB: 7}
	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{"a":1}`, Value: []byte("v1"), ValueMode: document.ValueSet})
	read, _ := readValueDoc(t, rt, id).ContentHash()
	commitValueOps(t, rt, document.WriteOp{DocID: id, Patch: `{}`, Value: []byte("v2"), ValueMode: document.ValueSet})

	head, _ := rt.Runtime.DAG.Head()
	txID, _ := codec.RandomUUID()
	_, err := rt.Commit(valueNS, document.Transaction{ID: txID, BaseVersion: head,
		Operations:    []document.Op{document.WriteOp{DocID: id, Patch: `{"a":1}`, Replace: true, Value: []byte("mine"), ValueMode: document.ValueSet}},
		Preconditions: []document.Precondition{{OpIndex: 0, Kind: document.ExpectContentHash, ContentHash: read}},
		Timestamp:     codec.TimestampNow(), AuthorNodeID: txID}, "", auth.Principal{ID: "tester"})
	if err == nil {
		t.Fatal("a precondition on the old hash replaced a value it never read")
	}
	wantValue(t, "after refused CAS", readValueDoc(t, rt, id), `{"a":1}`, []byte("v2"))
}

// TestDocumentValueSurvivesReopenAndTruncation: values come back after a restart - replayed from
// the log, and from a checkpoint - and under history=none after the log is truncated, when only
// the blob store holds them.
func TestDocumentValueSurvivesReopenAndTruncation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mode       storage.HistoryMode
		checkpoint bool
	}{
		{"full-replay", storage.HistoryModeFull, false},
		{"full-checkpoint", storage.HistoryModeFull, true},
		{"none-truncated", storage.HistoryModeNone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			rt := openValueRuntime(t, root, tc.mode)
			a, b := codec.UUID{MSB: 1}, codec.UUID{MSB: 2}
			big := bytes.Repeat([]byte{0xab}, 200<<10)
			commitValueOps(t, rt,
				document.WriteOp{DocID: a, Patch: `{"n":1}`, Value: []byte("old"), ValueMode: document.ValueSet},
				document.WriteOp{DocID: b, Patch: `{"n":2}`})
			commitValueOps(t, rt, document.WriteOp{DocID: a, Patch: `{"n":1}`, Value: big, ValueMode: document.ValueSet})
			if tc.checkpoint {
				if _, err := rt.Runtime.Maintain(); err != nil {
					t.Fatal(err)
				}
			}
			rt.Runtime.Close()

			rt = openValueRuntime(t, root, tc.mode)
			defer rt.Runtime.Close()
			wantValue(t, "a after reopen", readValueDoc(t, rt, a), `{"n":1}`, big)
			wantValue(t, "b after reopen", readValueDoc(t, rt, b), `{"n":2}`, nil)
			// A replace after reopen still keeps the value: the namespace knows it holds values.
			commitValueOps(t, rt, document.WriteOp{DocID: a, Patch: `{"n":3}`, Replace: true})
			wantValue(t, "replace after reopen", readValueDoc(t, rt, a), `{"n":3}`, big)
		})
	}
}

func TestApplyOpValues(t *testing.T) {
	id := codec.UUID{MSB: 1}
	tx := document.Transaction{Operations: []document.Op{
		document.WriteOp{DocID: id, Patch: `{}`, ValueMode: document.ValueSet},
		document.DeleteOp{DocID: id},
		document.WriteOp{DocID: id, Patch: `{}`, ValueMode: document.ValueSet, Value: []byte("inline")},
	}}
	if err := applyOpValues(&tx, []wire.TxOpValue{{OpIndex: 0, Value: []byte{0, 1}}}); err != nil {
		t.Fatal(err)
	}
	if w := tx.Operations[0].(document.WriteOp); !bytes.Equal(w.Value, []byte{0, 1}) {
		t.Fatalf("value not applied: %x", w.Value)
	}
	for _, bad := range []wire.TxOpValue{{OpIndex: 1}, {OpIndex: 2, Value: []byte{1}}, {OpIndex: 9}, {OpIndex: -1}} {
		cp := tx
		cp.Operations = append([]document.Op(nil), tx.Operations...)
		if err := applyOpValues(&cp, []wire.TxOpValue{bad}); err == nil {
			t.Fatalf("op value %+v applied", bad)
		}
	}
}
