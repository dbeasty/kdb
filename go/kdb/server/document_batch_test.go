package server

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/policy"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/wire"
)

func batchIDs(t *testing.T, n int) []codec.UUID {
	t.Helper()
	ids := make([]codec.UUID, n)
	for i := range ids {
		id, err := codec.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	return ids
}

// TestReadDocumentBatchRefusesPastByteBudget: a batch whose bodies exceed the budget is refused
// whole with RESOURCE_EXHAUSTED, never cut short; a hashes-only batch moves no bodies, so the same
// ids are fine.
func TestReadDocumentBatchRefusesPastByteBudget(t *testing.T) {
	rt := newTestRuntime(t)
	ids := batchIDs(t, 3)
	body := `{"pad":"` + strings.Repeat("x", 1000) + `"}`
	for _, id := range ids {
		if _, err := rt.Upsert("app/data", id, body, auth.Principal{ID: "tester"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := rt.ReadDocumentBatch("app/data", ids, false, 3*len(body)); err != nil {
		t.Fatalf("exactly at the budget: %v", err)
	}
	_, _, err := rt.ReadDocumentBatch("app/data", ids, false, 3*len(body)-1)
	var exhausted *ResourceExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("one byte over the budget: want ResourceExhaustedError, got %v", err)
	}
	if code, _ := classifyError(err); code != "RESOURCE_EXHAUSTED" {
		t.Fatalf("classified as %s", code)
	}
	docs, _, err := rt.ReadDocumentBatch("app/data", ids, true, 1)
	if err != nil {
		t.Fatalf("hashes-only under a tiny budget: %v", err)
	}
	for i, d := range docs {
		if !d.Present || d.JSON != "" {
			t.Fatalf("entry %d: %+v", i, d)
		}
	}
}

// TestReadDocumentBatchHashesOnlyHonoursExpiry: under an expiry policy an expired document is
// absent in a hashes-only batch exactly as in a full one, even though the hash path could answer
// without reading the body.
func TestReadDocumentBatchHashesOnlyHonoursExpiry(t *testing.T) {
	rt := newTestRuntime(t)
	ids := batchIDs(t, 2)
	if _, err := rt.Upsert("app/data", ids[0], `{"expiresAt":"2000-01-01T00:00:00Z"}`, auth.Principal{ID: "tester"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Upsert("app/data", ids[1], `{"expiresAt":"2999-01-01T00:00:00Z"}`, auth.Principal{ID: "tester"}); err != nil {
		t.Fatal(err)
	}
	rt.SetDocumentExpiry(&policy.DocumentExpiryPolicy{FieldPath: "expiresAt"})
	for _, hashesOnly := range []bool{false, true} {
		docs, _, err := rt.ReadDocumentBatch("app/data", ids, hashesOnly, 0)
		if err != nil {
			t.Fatal(err)
		}
		if docs[0].Present || !docs[1].Present {
			t.Fatalf("hashesOnly=%v: expired present=%v, live present=%v", hashesOnly, docs[0].Present, docs[1].Present)
		}
	}
}

// TestReadDocumentBatchHashesOnlyOnDisk runs the hashes-only path an on-disk store takes - the
// tree's own hashes, no body read (storage.DocumentHasher) - and holds it to the full read's answer.
func TestReadDocumentBatchHashesOnlyOnDisk(t *testing.T) {
	raw, err := embed.OpenFileRuntime(t.TempDir(), "app", "app/data", schema.None())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	rt := NewKdbServerRuntime(raw)
	if _, ok := rt.Runtime.Storage.(storage.DocumentHasher); !ok {
		t.Fatal("the file store no longer implements DocumentHasher: this test covers nothing")
	}
	ids := batchIDs(t, 6)
	for i, id := range ids {
		if i%2 == 0 {
			if _, err := rt.Upsert("app/data", id, `{"i":"`+id.String()+`"}`, auth.Principal{ID: "tester"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	full, fullAt, err := rt.ReadDocumentBatch("app/data", ids, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	hashes, hashAt, err := rt.ReadDocumentBatch("app/data", ids, true, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fullAt != hashAt {
		t.Fatalf("commits %s and %s", fullAt, hashAt)
	}
	for i := range ids {
		if full[i].Present != (i%2 == 0) || hashes[i].Present != full[i].Present || hashes[i].ContentHash != full[i].ContentHash || hashes[i].JSON != "" {
			t.Fatalf("entry %d: full %+v hashes %+v", i, full[i], hashes[i])
		}
	}
}

// TestDocumentGetBatchDenialRefusesWholeBatch: one id the principal may not read refuses the whole
// batch, so the answer never says which of the others exist.
func TestDocumentGetBatchDenialRefusesWholeBatch(t *testing.T) {
	rt := newTestRuntime(t)
	ids := batchIDs(t, 3)
	for _, id := range ids {
		if _, err := rt.Upsert("app/data", id, `{"k":1}`, auth.Principal{ID: "tester"}); err != nil {
			t.Fatal(err)
		}
	}
	rt.AuthEngine = hideDocs{hidden: map[string]bool{ids[1].String(): true}}
	ln, err := ListenSqlWire("tcp://127.0.0.1:0?bind=true", rt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	c := dialRawWireClient(t, "tcp://"+ln.Addr().String())
	c.handshake(t, wire.ClientSQL, "app/data")
	ask := func(ids []codec.UUID) wire.DocumentGetBatchResultMessage {
		t.Helper()
		reply := c.request(t, wire.DocumentGetBatchMessage{
			H:         wire.Header{MessageType: wire.MsgDocumentGetBatch, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
			Namespace: "app/data", IDs: ids,
		})
		res, ok := reply.(wire.DocumentGetBatchResultMessage)
		if !ok {
			t.Fatalf("expected DocumentGetBatchResultMessage, got %T", reply)
		}
		return res
	}
	if res := ask([]codec.UUID{ids[0], ids[2]}); res.Error != "" || len(res.Entries) != 2 || !res.Entries[0].Present {
		t.Fatalf("readable batch: %+v", res)
	}
	res := ask(ids)
	if res.Error == "" || res.ErrorCode != wire.ErrorCodeUnauthorized || len(res.Entries) != 0 {
		t.Fatalf("batch with a hidden id: %+v", res)
	}
}

func TestDocumentGetBatchInternalErrorReplyKeepsType(t *testing.T) {
	reply, ok := internalErrorReply(wire.DocumentGetBatchMessage{
		H: wire.Header{MessageType: wire.MsgDocumentGetBatch, CorrelationID: 7}, Namespace: "ns",
	}).(wire.DocumentGetBatchResultMessage)
	if !ok || reply.H.CorrelationID != 7 || reply.ErrorCode != wire.ErrorCodeInternal {
		t.Fatalf("internal error reply: %+v (%v)", reply, ok)
	}
}

// TestUnknownNamespaceClassifiesAsNamespaceNotFound: a request naming a namespace this server
// does not hold is NAMESPACE_NOT_FOUND on the wire, not INTERNAL.
func TestUnknownNamespaceClassifiesAsNamespaceNotFound(t *testing.T) {
	err := fmt.Errorf("%w: %s", ErrUnknownNamespace, "vault/never-written")
	if code, retry := classifyError(err); code != wire.ErrorCodeNamespaceNotFound || retry != nil {
		t.Fatalf("classified as %s %v", code, retry)
	}
	reply := documentGetBatchError(wire.DocumentGetBatchMessage{Namespace: "vault/never-written"}, err)
	if r := reply.(wire.DocumentGetBatchResultMessage); r.ErrorCode != wire.ErrorCodeNamespaceNotFound {
		t.Fatalf("batch reply code %s", r.ErrorCode)
	}
}
