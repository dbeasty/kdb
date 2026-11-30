package server

import (
	"fmt"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

// ValueTooLargeError refuses a write whose document value is longer than its namespace allows -
// MaxBytes 0 meaning the namespace takes none (embed.FileRuntimeOptions.DocumentValueMaxBytes).
// Never truncated: the same write is refused again. Classified VALUE_TOO_LARGE.
type ValueTooLargeError struct {
	DocID    string
	Bytes    int
	MaxBytes int
}

func (e *ValueTooLargeError) Error() string {
	if e.MaxBytes == 0 {
		return fmt.Sprintf("kdb server: document %s: this namespace does not take document values", e.DocID)
	}
	return fmt.Sprintf("kdb server: document %s: value of %d bytes exceeds this namespace's %d", e.DocID, e.Bytes, e.MaxBytes)
}

// checkDocumentValues refuses tx when a write sets a value the namespace does not allow, before
// the write takes any admission or the gate. Clearing or keeping is always allowed.
func (s *KdbServerRuntime) checkDocumentValues(tx document.Transaction) error {
	limit := -1
	for _, op := range tx.Operations {
		w, ok := op.(document.WriteOp)
		if !ok || w.ValueMode != document.ValueSet || len(w.Value) == 0 {
			continue
		}
		if limit < 0 {
			limit = 0
			if s.Runtime.DocumentValuesOn() {
				limit = s.Runtime.DocumentValueMaxBytes()
			}
		}
		if len(w.Value) > limit {
			return &ValueTooLargeError{DocID: w.DocID.String(), Bytes: len(w.Value), MaxBytes: limit}
		}
	}
	return nil
}

// applyOpValues puts a TX_COMMIT's raw op values (wire.TxCommitMessage.OpValues) into the writes
// they name: each must be a write asking to set a value that its JSON left empty.
func applyOpValues(tx *document.Transaction, values []wire.TxOpValue) error {
	for _, v := range values {
		if v.OpIndex < 0 || v.OpIndex >= len(tx.Operations) {
			return fmt.Errorf("op value for operation %d of %d", v.OpIndex, len(tx.Operations))
		}
		w, ok := tx.Operations[v.OpIndex].(document.WriteOp)
		if !ok || w.ValueMode != document.ValueSet || len(w.Value) != 0 {
			return fmt.Errorf("op value for operation %d, which is not a write setting an empty value", v.OpIndex)
		}
		w.Value = document.NormalizeValue(v.Value)
		tx.Operations[v.OpIndex] = w
	}
	return nil
}

// UpsertValue is Upsert with the document's value set (ValueSet, value) or cleared (ValueClear);
// ValueKeep is Upsert itself, and every existing Upsert keeps the stored value. The JSON is merged
// as Upsert merges it. A write that changes the value skips Upsert's premerge: the merge is done at
// the gate, where the value it replaces is the one stored then.
func (s *KdbServerRuntime) UpsertValue(namespaceID string, docID codec.UUID, jsonBody string, value []byte, mode document.ValueMode, principal auth.Principal) (document.Commit, error) {
	if mode == document.ValueKeep {
		return s.Upsert(namespaceID, docID, jsonBody, principal)
	}
	if mode == document.ValueClear {
		value = nil
	}
	return s.writeAtHead([]document.Op{document.WriteOp{DocID: docID, Patch: jsonBody, Value: document.NormalizeValue(value), ValueMode: mode}}, principal)
}
