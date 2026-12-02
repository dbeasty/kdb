package server

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/transport/tcp"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Write-back from a projection carries document values: a value set or cleared on the projection
// reaches the source, a JSON-only edit keeps the source's, and a source that cannot take the value
// refuses the write instead of applying its JSON alone.

const wbValueFilter = "region = 'EU'"

// openValueProjection opens a write-back projection of valueNS whose namespace takes values.
func openValueProjection(t *testing.T) *KdbServerRuntime {
	t.Helper()
	rt, err := embed.OpenFileRuntimeWithOptions(t.TempDir(), "app", peersync.ProjectionNamespace(valueNS, wbValueFilter), schema.None(),
		embed.FileRuntimeOptions{DocumentValueMaxBytes: embed.MaxDocumentValueBytes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rt.Close() })
	replica := NewKdbServerRuntime(rt)
	replica.ProjectionOf, replica.ProjectionWriteBack, replica.ProjectionFilter = valueNS, true, wbValueFilter
	q, err := peersync.NewConflictQueue("")
	if err != nil {
		t.Fatal(err)
	}
	replica.Conflicts = q
	return replica
}

func syncValueProjection(replica *KdbServerRuntime, addr string) (peersync.ProjectionResult, error) {
	return peersync.SyncProjection(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.ProjectionConfig{
		NodeID: "replica", PeerURI: addr, Namespace: valueNS, Filter: wbValueFilter, PageBytes: 60,
		Target: replica.ProjectionTarget(), WriteBack: true,
	})
}

func projectionDoc(t *testing.T, replica *KdbServerRuntime, id codec.UUID) *document.Document {
	t.Helper()
	d, _, found, err := replica.GetDocumentFull(replica.Runtime.DefaultNamespace, id)
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return nil
	}
	return &d
}

func localValueWrite(t *testing.T, replica *KdbServerRuntime, id codec.UUID, json string, value []byte, mode document.ValueMode) {
	t.Helper()
	if _, err := replica.UpsertValue(replica.Runtime.DefaultNamespace, id, json, value, mode, auth.Principal{}); err != nil {
		t.Fatal(err)
	}
}

func pendingCount(t *testing.T, replica *KdbServerRuntime) int {
	t.Helper()
	p, err := replica.ProjectionTarget().(peersync.WriteBackTarget).PendingWrites()
	if err != nil {
		t.Fatal(err)
	}
	return len(p)
}

// TestWriteBackCarriesDocumentValues: set, clear and keep each reach the source as asked, in one
// local transaction and in separate ones, and the projection reads what the source holds after.
func TestWriteBackCarriesDocumentValues(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	addr := serveValues(t, source)
	set, cleared, kept, fresh := mustRandomUUID(t), mustRandomUUID(t), mustRandomUUID(t), mustRandomUUID(t)
	commitValueOps(t, source,
		document.WriteOp{DocID: set, Patch: `{"region":"EU","n":1}`, Value: []byte("old"), ValueMode: document.ValueSet},
		document.WriteOp{DocID: cleared, Patch: `{"region":"EU","n":2}`, Value: []byte("to clear"), ValueMode: document.ValueSet},
		document.WriteOp{DocID: kept, Patch: `{"region":"EU","n":3}`, Value: []byte("kept"), ValueMode: document.ValueSet},
	)
	replica := openValueProjection(t)
	if _, err := syncValueProjection(replica, addr); err != nil {
		t.Fatal(err)
	}

	secret := []byte{0, '"', 0xff, 'n', 'e', 'w'}
	localValueWrite(t, replica, set, `{"region":"EU","n":10}`, secret, document.ValueSet)
	localValueWrite(t, replica, cleared, `{"region":"EU","n":20}`, nil, document.ValueClear)
	localValueWrite(t, replica, kept, `{"n":30}`, nil, document.ValueKeep) // JSON only
	localValueWrite(t, replica, fresh, `{"region":"EU","n":4}`, []byte("born with one"), document.ValueSet)
	// Several documents in one local transaction, each with its own mode.
	head, err := replica.Runtime.DAG.Head()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Commit(replica.Runtime.DefaultNamespace, document.Transaction{
		ID: mustRandomUUID(t), BaseVersion: head, Timestamp: codec.TimestampNow(),
		Operations: []document.Op{
			document.WriteOp{DocID: set, Patch: `{"region":"EU","n":11}`, Replace: true}, // keep: the value just set
			document.WriteOp{DocID: fresh, Patch: `{"region":"EU","n":5}`, Replace: true, ValueMode: document.ValueClear},
		},
	}, "", auth.Principal{}); err != nil {
		t.Fatal(err)
	}

	res, err := syncValueProjection(replica, addr)
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 5 || res.Rejected != 0 {
		t.Fatalf("written %d rejected %d, want 5 and 0", res.Written, res.Rejected)
	}
	want := map[codec.UUID]document.Document{
		set:     {JSON: `{"region":"EU","n":11}`, Value: secret},
		cleared: {JSON: `{"region":"EU","n":20}`},
		kept:    {JSON: `{"region":"EU","n":30}`, Value: []byte("kept")},
		fresh:   {JSON: `{"region":"EU","n":5}`},
	}
	for id, d := range want {
		wantValue(t, "source "+id.String(), readValueDoc(t, source, id), d.JSON, d.Value)
		wantValue(t, "projection "+id.String(), projectionDoc(t, replica, id), d.JSON, d.Value)
	}
	if n := pendingCount(t, replica); n != 0 {
		t.Fatalf("%d writes still pending", n)
	}
}

// TestWriteBackValueConflictPutsTheSourceValueBack: a value changed at the source since the
// projection's copy makes the local write a conflict - the base hash covers the value, so a
// JSON-only edit conflicts too - and the projection is put back with the source's value.
func TestWriteBackValueConflictPutsTheSourceValueBack(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	addr := serveValues(t, source)
	a, b := mustRandomUUID(t), mustRandomUUID(t)
	commitValueOps(t, source,
		document.WriteOp{DocID: a, Patch: `{"region":"EU","n":1}`, Value: []byte("a0"), ValueMode: document.ValueSet},
		document.WriteOp{DocID: b, Patch: `{"region":"EU","n":2}`, Value: []byte("b0"), ValueMode: document.ValueSet},
	)
	replica := openValueProjection(t)
	if _, err := syncValueProjection(replica, addr); err != nil {
		t.Fatal(err)
	}
	// The source changes only the values.
	commitValueOps(t, source,
		document.WriteOp{DocID: a, Patch: `{"region":"EU","n":1}`, Replace: true, Value: []byte("a-src"), ValueMode: document.ValueSet},
		document.WriteOp{DocID: b, Patch: `{"region":"EU","n":2}`, Replace: true, Value: []byte("b-src"), ValueMode: document.ValueSet},
	)
	localValueWrite(t, replica, a, `{"region":"EU","n":1}`, []byte("a-local"), document.ValueSet)
	localValueWrite(t, replica, b, `{"n":20}`, nil, document.ValueKeep)

	res, err := syncValueProjection(replica, addr)
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 0 || res.Rejected != 2 {
		t.Fatalf("written %d rejected %d, want 0 and 2", res.Written, res.Rejected)
	}
	for id, v := range map[codec.UUID]string{a: "a-src", b: "b-src"} {
		if d := readValueDoc(t, source, id); string(d.Value) != v {
			t.Fatalf("source %s: value %q, want %q", id, d.Value, v)
		}
		if d := projectionDoc(t, replica, id); d == nil || string(d.Value) != v {
			t.Fatalf("projection %s was not put back with the source's value: %+v", id, d)
		}
	}
}

// TestWriteBackRefusesValuesASourceCannotTake: a write that sets or clears a value is never sent
// to a source session without values - it would keep its old value under the new JSON - and a
// source namespace without values answers VALUE_TOO_LARGE. Either way the write stays pending,
// nothing changes at the source, and it goes through once the source takes values.
func TestWriteBackRefusesValuesASourceCannotTake(t *testing.T) {
	t.Run("session without values", func(t *testing.T) {
		source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
		defer source.Runtime.Close()
		addr := serveValues(t, source)
		id := mustRandomUUID(t)
		commitValueOps(t, source, document.WriteOp{DocID: id, Patch: `{"region":"EU"}`})
		replica := openValueProjection(t)
		if _, err := syncValueProjection(replica, addr); err != nil {
			t.Fatal(err)
		}
		for _, mode := range []document.ValueMode{document.ValueSet, document.ValueClear} {
			var v []byte
			if mode == document.ValueSet {
				v = []byte("secret")
			}
			before := *readValueDoc(t, source, id)
			localValueWrite(t, replica, id, `{"region":"EU","m":1}`, v, mode)

			was := peersync.ProjectionCapabilities
			peersync.ProjectionCapabilities = slices.DeleteFunc(slices.Clone(was), func(c string) bool { return c == wire.SyncCapValues })
			_, err := syncValueProjection(replica, addr)
			peersync.ProjectionCapabilities = was
			if !errors.Is(err, storage.ErrDocumentValueNotSyncable) {
				t.Fatalf("mode %d: want ErrDocumentValueNotSyncable, got %v", mode, err)
			}
			if n := pendingCount(t, replica); n != 1 {
				t.Fatalf("mode %d: %d pending, want the refused write kept", mode, n)
			}
			wantValue(t, "source", readValueDoc(t, source, id), before.JSON, before.Value)

			if _, err := syncValueProjection(replica, addr); err != nil {
				t.Fatalf("mode %d: with values agreed: %v", mode, err)
			}
			wantValue(t, "source after", readValueDoc(t, source, id), `{"region":"EU","m":1}`, v)
		}

		// A JSON-only edit needs nothing of the session.
		localValueWrite(t, replica, id, `{"region":"EU","m":2}`, nil, document.ValueKeep)
		was := peersync.ProjectionCapabilities
		peersync.ProjectionCapabilities = slices.DeleteFunc(slices.Clone(was), func(c string) bool { return c == wire.SyncCapValues })
		res, err := syncValueProjection(replica, addr)
		peersync.ProjectionCapabilities = was
		if err != nil || res.Written != 1 {
			t.Fatalf("a JSON-only edit without values agreed: %+v %v", res, err)
		}
	})

	t.Run("source namespace without values", func(t *testing.T) {
		raw, err := embed.OpenFileRuntime(t.TempDir(), "app", valueNS, schema.None())
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		source := NewKdbServerRuntime(raw)
		addr := serveValues(t, source)
		id := mustRandomUUID(t)
		if _, err := source.Upsert(valueNS, id, `{"region":"EU"}`, auth.Principal{}); err != nil {
			t.Fatal(err)
		}
		replica := openValueProjection(t)
		if _, err := syncValueProjection(replica, addr); err != nil {
			t.Fatal(err)
		}
		localValueWrite(t, replica, id, `{"region":"EU","m":1}`, []byte("secret"), document.ValueSet)
		_, err = syncValueProjection(replica, addr)
		var remote *peersync.RemoteError
		if !errors.As(err, &remote) || remote.Code != wire.ErrorCodeValueTooLarge {
			t.Fatalf("want VALUE_TOO_LARGE, got %v", err)
		}
		if n := pendingCount(t, replica); n != 1 {
			t.Fatalf("%d pending, want the refused write kept", n)
		}
		if d := readValueDoc(t, source, id); d.JSON != `{"region":"EU"}` || len(d.Value) != 0 {
			t.Fatalf("the source took part of a refused write: %s / %q", d.JSON, d.Value)
		}
		if d := projectionDoc(t, replica, id); d == nil || !bytes.Equal(d.Value, []byte("secret")) {
			t.Fatalf("the projection lost its local value: %+v", d)
		}
	})
}
