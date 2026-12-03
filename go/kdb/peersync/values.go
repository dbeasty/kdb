package peersync

import (
	"errors"
	"fmt"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Document values (document.Document.Value) over peer sync.
//
// A value travels beside its document's JSON body: SnapshotDoc.Value and FetchedDoc.Value, the
// optional "value" field of every document a frame carries (SNAPSHOT_PAGE, GRAFT_PUSH,
// OBJECT_FETCH_RESULT, DOC_FETCH_RESULT, PROJECT_PAGE). Pages are built with values always; what
// decides whether one leaves this node is whether the peer agreed wire.SyncCapValues at hello.
// A peer that did not (an older build, the Kotlin peer sync) would read the body, drop a field it
// does not know and store the document without its value, so it is refused the page instead
// (storage.ErrDocumentValueNotSyncable, answered UNSUPPORTED). A namespace without values never
// meets the check, so such a peer syncs it exactly as before.

// valueRefused is the refusal for a document with a value going to a peer that does not take
// values.
func valueRefused(docID string) error {
	return fmt.Errorf("peer sync: document %s: %w", docID, storage.ErrDocumentValueNotSyncable)
}

// checkDocValues refuses docs when one has a value and the peer does not take values.
func checkDocValues(peerValues bool, docs []wire.SnapshotDoc) error {
	if peerValues {
		return nil
	}
	for _, d := range docs {
		if len(d.Value) > 0 {
			return valueRefused(d.DocID)
		}
	}
	return nil
}

// checkFetchedValues is checkDocValues for DOC_FETCH_RESULT documents.
func checkFetchedValues(peerValues bool, docs []wire.FetchedDoc) error {
	if peerValues {
		return nil
	}
	for _, d := range docs {
		if len(d.Value) > 0 {
			return valueRefused(d.DocID)
		}
	}
	return nil
}

// checkWriteBackValues refuses a projection write that sets or clears a value when the other side
// does not take values: it would apply the JSON and leave the value as it was. A write that keeps
// the value needs nothing from it.
func checkWriteBackValues(peerValues bool, docs []wire.WriteBackDoc) error {
	if peerValues {
		return nil
	}
	for _, d := range docs {
		if d.ValueMode != "" || len(d.Value) > 0 {
			return valueRefused(d.DocID)
		}
	}
	return nil
}

// checkWriteBackCurrent is checkDocValues for the source state a write-back result puts back.
func checkWriteBackCurrent(peerValues bool, current []wire.WriteBackCurrent) error {
	if peerValues {
		return nil
	}
	for _, c := range current {
		if len(c.Value) > 0 {
			return valueRefused(c.DocID)
		}
	}
	return nil
}

// projectedWrite is the write that makes a received document exactly what the page says, value
// included: the value is spelled out as set, or as clear when the document has none, so a value
// the source cleared does not survive on the receiving side.
func projectedWrite(id codec.UUID, d wire.SnapshotDoc) document.WriteOp {
	w := document.WriteOp{DocID: id, Patch: d.Body, ValueMode: document.ValueClear}
	if len(d.Value) > 0 {
		w.Value, w.ValueMode = d.Value, document.ValueSet
	}
	return w
}

// ErrValuesOff refuses a document value arriving in a namespace that takes none on this node
// (IngestEnv.ValuesOff): turn values on for it (--document-value-max-kb) to replicate it.
var ErrValuesOff = errors.New("peer sync: this namespace takes no document values on this node")

func (env IngestEnv) valuesOff() bool { return env.ValuesOff != nil && env.ValuesOff() }

// checkValueIn refuses a document with a value for a namespace that takes none.
func (env IngestEnv) checkValueIn(docID string, value []byte) error {
	if len(value) > 0 && env.valuesOff() {
		return fmt.Errorf("peer sync: %s: document %s: %w", env.NamespaceID, docID, ErrValuesOff)
	}
	return nil
}

// checkCommitValues refuses a commit carrying a value for a namespace that takes none.
func (env IngestEnv) checkCommitValues(c document.Commit) error {
	if !env.valuesOff() {
		return nil
	}
	for _, op := range c.Operations {
		if w, ok := op.(document.WriteOp); ok && len(w.Value) > 0 {
			return fmt.Errorf("peer sync: %s: commit %s writes a value to document %s: %w", env.NamespaceID, c.Hash.Hex(), w.DocID, ErrValuesOff)
		}
	}
	return nil
}

// peerTakesValues reports whether the session's peer agreed wire.SyncCapValues.
func (h *V2Host) peerTakesValues() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.peerValues
}
