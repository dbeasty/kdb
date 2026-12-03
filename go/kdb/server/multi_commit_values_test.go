package server

import (
	"bytes"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/wire"
)

// multiValueHandler serves vault/a and vault/b through one NamespaceSet over a file host whose
// namespaces take values up to maxBytes, behind an authenticated connection handler.
func multiValueHandler(t *testing.T, maxBytes int) (*sqlWireConnHandler, *NamespaceSet) {
	t.Helper()
	host, err := embed.OpenFileHost(t.TempDir(), embed.FileRuntimeOptions{DocumentValueMaxBytes: maxBytes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { host.Close() })
	set := NewNamespaceSet(host.Transactions())
	var primary *KdbServerRuntime
	for _, ns := range []string{"vault/a", "vault/b"} {
		rt, err := host.Namespace(embed.CatalogFromNamespace(ns), ns, schema.None())
		if err != nil {
			t.Fatal(err)
		}
		srv := NewKdbServerRuntime(rt)
		srv.Namespaces = set
		if err := set.Add(srv); err != nil {
			t.Fatal(err)
		}
		if primary == nil {
			primary = srv
		}
	}
	h := newSqlWireConnHandler(wire.NewCodec(wire.EncodingJSON), primary)
	h.principal = auth.Principal{}
	h.authenticated = true
	return h, set
}

// rawPart is one namespace's transaction with its set values moved into the side channel, the
// way the Go client sends them over binary bodies.
func rawPart(t *testing.T, ns string, tx document.Transaction) wire.TxCommitMultiPart {
	t.Helper()
	var values []wire.TxOpValue
	ops := append([]document.Op(nil), tx.Operations...)
	for i, op := range ops {
		if w, ok := op.(document.WriteOp); ok && w.ValueMode == document.ValueSet && len(w.Value) > 0 {
			values = append(values, wire.TxOpValue{OpIndex: i, Value: w.Value})
			w.Value = nil
			ops[i] = w
		}
	}
	tx.Operations = ops
	if tx.ID == (codec.UUID{}) {
		tx.ID = mustUUID(t)
	}
	if tx.Timestamp == (codec.Timestamp{}) {
		tx.Timestamp = codec.TimestampNow()
	}
	encoded, err := wire.EncodeTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	return wire.TxCommitMultiPart{Namespace: ns, TransactionBytes: encoded, OpValues: values}
}

// commitMulti sends parts through a binary codec and back before handling them, so the frame's
// field 3 is what the server applies.
func commitMulti(t *testing.T, h *sqlWireConnHandler, parts ...wire.TxCommitMultiPart) wire.TxCommitMultiResultMessage {
	t.Helper()
	c := wire.NewCodec(wire.EncodingJSON).WithWireFeatures([]string{wire.WireFeatureBinary, wire.WireFeatureBinary2, wire.WireFeatureDocValues, wire.WireFeatureMultiOpValues})
	frame, err := c.Encode(wire.TxCommitMultiMessage{
		H:     wire.Header{MessageType: wire.MsgTxCommitMulti, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: 9},
		Parts: parts,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := c.Decode(frame)
	if err != nil {
		t.Fatal(err)
	}
	return h.handleTxCommitMulti(msg.(wire.TxCommitMultiMessage)).(wire.TxCommitMultiResultMessage)
}

func setValue(id codec.UUID, js string, v []byte) document.WriteOp {
	return document.WriteOp{DocID: id, Patch: js, Value: v, ValueMode: document.ValueSet}
}

func fullDoc(t *testing.T, set *NamespaceSet, ns string, id codec.UUID) (document.Document, bool) {
	t.Helper()
	rt, err := set.Resolve(ns, false)
	if err != nil {
		t.Fatal(err)
	}
	d, _, ok, err := rt.GetDocumentFull(ns, id)
	if err != nil {
		t.Fatal(err)
	}
	return d, ok
}

func TestCrossNamespaceCommitCarriesRawValues(t *testing.T) {
	h, set := multiValueHandler(t, 64)
	a, b, b2 := mustUUID(t), mustUUID(t), mustUUID(t)
	secretA, secretB := []byte{0, 1, 0xff, 0}, bytes.Repeat([]byte{7}, 64)

	// Values set in both namespaces in one group; the second write in b keeps none.
	res := commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{"n":1}`, secretA)}}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{
			document.WriteOp{DocID: b2, Patch: `{"plain":true}`}, setValue(b, `{"n":2}`, secretB)}}),
	)
	if res.Error != nil {
		t.Fatalf("commit: %s", *res.Error)
	}
	if d, _ := fullDoc(t, set, "vault/a", a); !bytes.Equal(d.Value, secretA) || d.JSON != `{"n":1}` {
		t.Fatalf("vault/a: %s / %x", d.JSON, d.Value)
	}
	if d, _ := fullDoc(t, set, "vault/b", b); !bytes.Equal(d.Value, secretB) {
		t.Fatalf("vault/b: %x", d.Value)
	}
	if d, _ := fullDoc(t, set, "vault/b", b2); d.Value != nil {
		t.Fatalf("vault/b plain write got a value: %x", d.Value)
	}

	// Clear in one namespace, replace in the other, together.
	res = commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{document.WriteOp{DocID: a, Patch: `{}`, ValueMode: document.ValueClear}}}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{setValue(b, `{}`, []byte("new"))}}),
	)
	if res.Error != nil {
		t.Fatalf("clear/replace: %s", *res.Error)
	}
	if d, _ := fullDoc(t, set, "vault/a", a); d.Value != nil || d.JSON != `{"n":1}` {
		t.Fatalf("vault/a after clear: %s / %x", d.JSON, d.Value)
	}
	if d, _ := fullDoc(t, set, "vault/b", b); string(d.Value) != "new" {
		t.Fatalf("vault/b after replace: %q", d.Value)
	}
}

// One part over its namespace's cap refuses the whole group with VALUE_TOO_LARGE, naming that
// namespace; the other part, fine on its own, is not written either.
func TestCrossNamespaceValueCapAbortsTheGroup(t *testing.T) {
	h, set := multiValueHandler(t, 64)
	a, b := mustUUID(t), mustUUID(t)
	res := commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte("ok"))}}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{setValue(b, `{}`, make([]byte, 65))}}),
	)
	if res.Error == nil || res.ErrorCode == nil || *res.ErrorCode != wire.ErrorCodeValueTooLarge || res.FailedNamespace != "vault/b" {
		t.Fatalf("want VALUE_TOO_LARGE from vault/b, got %+v", res)
	}
	if _, ok := fullDoc(t, set, "vault/a", a); ok {
		t.Fatal("vault/a's half of a refused group was written")
	}

	// A namespace with values off refuses any value the same way.
	off, _ := multiValueHandler(t, 0)
	res = commitMulti(t, off, rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte{1})}}))
	if res.ErrorCode == nil || *res.ErrorCode != wire.ErrorCodeValueTooLarge {
		t.Fatalf("value into a namespace without values: %+v", res)
	}
}

// Compare-and-swap across namespaces: the content hash a precondition names covers the value,
// so a value-only change since the read fails the swap and aborts the group.
func TestCrossNamespacePreconditionsCoverValues(t *testing.T) {
	h, set := multiValueHandler(t, 64)
	a, b := mustUUID(t), mustUUID(t)
	absent := func(op int) []document.Precondition {
		return []document.Precondition{{OpIndex: op, Kind: document.ExpectAbsent}}
	}
	res := commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{"k":1}`, []byte("v1"))}, Preconditions: absent(0)}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{setValue(b, `{"k":1}`, []byte("w1"))}, Preconditions: absent(0)}),
	)
	if res.Error != nil {
		t.Fatalf("put-if-absent: %s", *res.Error)
	}
	var hasher document.ContentHasher
	readHash := func(ns string, id codec.UUID) codec.Hash {
		d, _ := fullDoc(t, set, ns, id)
		return hasher.HashDocument(d)
	}
	hashA, hashB := readHash("vault/a", a), readHash("vault/b", b)
	if hashA == hasher.HashDocument(document.Document{ID: a, JSON: `{"k":1}`}) {
		t.Fatal("content hash does not cover the value")
	}
	ifHash := func(hh codec.Hash) []document.Precondition {
		return []document.Precondition{{OpIndex: 0, Kind: document.ExpectContentHash, ContentHash: hh}}
	}

	// A value-only change to a, with the JSON left as it was.
	res = commitMulti(t, h, rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte("v2"))}}))
	if res.Error != nil {
		t.Fatalf("value-only change: %s", *res.Error)
	}

	// The swap anchored on the old hashes fails in vault/a, and vault/b is untouched.
	res = commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte("v3"))}, Preconditions: ifHash(hashA)}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{setValue(b, `{}`, []byte("w3"))}, Preconditions: ifHash(hashB)}),
	)
	if res.Error == nil || res.FailedNamespace != "vault/a" {
		t.Fatalf("stale swap: want a refusal from vault/a, got %+v", res)
	}
	if !bytes.Contains(res.ConflictReport, []byte(`"PRECONDITION_FAILED"`)) {
		t.Fatalf("stale swap refused for another reason: %s", res.ConflictReport)
	}
	if d, _ := fullDoc(t, set, "vault/b", b); string(d.Value) != "w1" {
		t.Fatalf("vault/b written by a refused swap: %q", d.Value)
	}

	// Anchored on fresh hashes it lands in both.
	res = commitMulti(t, h,
		rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte("v3"))}, Preconditions: ifHash(readHash("vault/a", a))}),
		rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{setValue(b, `{}`, []byte("w3"))}, Preconditions: ifHash(hashB)}),
	)
	if res.Error != nil {
		t.Fatalf("fresh swap: %s", *res.Error)
	}
	if d, _ := fullDoc(t, set, "vault/a", a); string(d.Value) != "v3" {
		t.Fatalf("vault/a after swap: %q", d.Value)
	}
	if d, _ := fullDoc(t, set, "vault/b", b); string(d.Value) != "w3" {
		t.Fatalf("vault/b after swap: %q", d.Value)
	}
}

// An op value naming anything but a write setting an empty value is refused before anything is
// written, as TX_COMMIT's is.
func TestCrossNamespaceRefusesMisplacedOpValues(t *testing.T) {
	h, set := multiValueHandler(t, 64)
	a, b := mustUUID(t), mustUUID(t)
	good := rawPart(t, "vault/a", document.Transaction{Operations: []document.Op{setValue(a, `{}`, []byte("x"))}})
	bad := rawPart(t, "vault/b", document.Transaction{Operations: []document.Op{document.WriteOp{DocID: b, Patch: `{}`}}})
	bad.OpValues = []wire.TxOpValue{{OpIndex: 0, Value: []byte("y")}}
	res := commitMulti(t, h, good, bad)
	if res.Error == nil || res.FailedNamespace != "vault/b" {
		t.Fatalf("want vault/b refused, got %+v", res)
	}
	if _, ok := fullDoc(t, set, "vault/a", a); ok {
		t.Fatal("vault/a written by a refused group")
	}
}
