package peersync

import (
	"errors"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/wire"
)

// TestProjectWriteRefusesValuesFromAPeerWithoutThem: a source host refuses a PROJECT_WRITE that
// sets or clears a value from a session that did not agree SyncCapValues - before applying any of
// it - and will not answer such a session with the source's value; a write that keeps the value
// goes through as before.
func TestProjectWriteRefusesValuesFromAPeerWithoutThem(t *testing.T) {
	var applied int
	var current []wire.WriteBackCurrent
	h := NewV2Host(wire.NewCodec(wire.EncodingJSON), V2HostConfig{
		NodeID: "host",
		WriteBack: func(auth.Principal, wire.ProjectWriteMessage) (wire.ProjectWriteResultMessage, error) {
			applied++
			return wire.ProjectWriteResultMessage{Outcome: wire.WriteBackConflict, Current: current}, nil
		},
	}, auth.AllowAll, auth.EmptyContext)
	write := func(d wire.WriteBackDoc) (wire.Message, error) {
		return h.projectWrite(wire.ProjectWriteMessage{H: header(wire.MsgProjectWrite, 1), Namespace: "app/data", TxID: "t", Docs: []wire.WriteBackDoc{d}})
	}

	for _, d := range []wire.WriteBackDoc{
		{DocID: "a", Body: `{}`, ValueMode: "set", Value: []byte("v")},
		{DocID: "a", Body: `{}`, ValueMode: "clear"},
	} {
		if _, err := write(d); !errors.Is(err, storage.ErrDocumentValueNotSyncable) {
			t.Fatalf("%s from a peer without values: %v", d.ValueMode, err)
		}
	}
	if applied != 0 {
		t.Fatalf("a refused write was applied %d times", applied)
	}
	if _, err := write(wire.WriteBackDoc{DocID: "a", Body: `{}`}); err != nil || applied != 1 {
		t.Fatalf("a JSON-only write: %v (applied %d)", err, applied)
	}
	current = []wire.WriteBackCurrent{{DocID: "a", Body: `{}`, Value: []byte("source")}}
	if _, err := write(wire.WriteBackDoc{DocID: "a", Body: `{}`}); !errors.Is(err, storage.ErrDocumentValueNotSyncable) {
		t.Fatalf("answered a peer without values with the source's value: %v", err)
	}

	h.peerValues = true
	if _, err := write(wire.WriteBackDoc{DocID: "a", Body: `{}`, ValueMode: "set", Value: []byte("v")}); err != nil {
		t.Fatalf("a peer with values: %v", err)
	}
}
