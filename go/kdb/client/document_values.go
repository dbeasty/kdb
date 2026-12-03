package client

import (
	"context"
	"fmt"
	"slices"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Document is one document as GetDocument reads it: its JSON, its value (nil for none), and the
// content hash of both - the token ReplaceDocumentIf compares against, so a write cannot replace
// a value it did not read.
type Document struct {
	ID          string
	JSON        []byte
	Value       []byte
	ContentHash string
}

// ValueTooLargeError: the server refused a write's document value - longer than its namespace
// allows, or the namespace takes none. Never truncated; the same write fails again.
type ValueTooLargeError struct{ Message string }

func (e *ValueTooLargeError) Error() string { return "kdb: " + e.Message }

func (c *Client) requireDocValues() error {
	if !slices.Contains(c.features, wire.WireFeatureDocValues) {
		return &UnsupportedError{Message: "the server did not agree the doc-values wire feature"}
	}
	return nil
}

// GetDocument reads docID's JSON and value in one round trip, with the content hash of both and
// the commit read at. Returns ErrNotFound if there is no such document.
func (c *Client) GetDocument(ctx context.Context, ns, docID string) (Document, string, error) {
	if err := c.requireDocValues(); err != nil {
		return Document{}, "", err
	}
	id, err := codec.UUIDFromString(docID)
	if err != nil {
		return Document{}, "", fmt.Errorf("kdb: invalid docID: %w", err)
	}
	reply, err := c.request(ctx, wire.DocumentGetMessage{H: hdr(c, wire.MsgDocumentGet), Namespace: ns, DocID: docID})
	if err != nil {
		return Document{}, "", err
	}
	r, ok := reply.(wire.DocumentGetResultMessage)
	if !ok {
		return Document{}, "", fmt.Errorf("kdb: expected DocumentGetResult, got %T", reply)
	}
	if r.Error != nil {
		return Document{}, "", classifiedError(*r.Error, r.ErrorCode, r.RetryAfterMs)
	}
	if r.JSON == nil {
		return Document{}, r.CommitHex, ErrNotFound
	}
	var h document.ContentHasher
	sum := h.HashDocument(document.Document{ID: id, JSON: *r.JSON, Value: r.Value})
	return Document{ID: docID, JSON: []byte(*r.JSON), Value: r.Value, ContentHash: sum.Hex()}, r.CommitHex, nil
}

// UpsertDocument is Upsert with w's value request: the JSON is merged as Upsert merges it (w.Replace
// is not honoured here; use ReplaceDocumentIf or Commit to replace), and the value is set, cleared
// or kept as w says. Never conflicts.
func (c *Client) UpsertDocument(ctx context.Context, ns string, w DocWrite) (string, error) {
	value, mode, err := w.valueOp()
	if err != nil {
		return "", err
	}
	if mode != document.ValueKeep {
		if err := c.requireDocValues(); err != nil {
			return "", err
		}
	}
	st, err := c.ensureNamespace(ctx, ns)
	if err != nil {
		return "", err
	}
	reply, err := c.request(ctx, wire.UpsertMessage{
		H: hdr(c, wire.MsgUpsert), Namespace: ns, DocID: w.DocID, JSON: string(w.JSON), SessionID: st.sessionID,
		Value: value, ValueMode: wire.ValueModeName(mode),
	})
	if err != nil {
		return "", err
	}
	r, ok := reply.(wire.UpsertResultMessage)
	if !ok {
		return "", fmt.Errorf("kdb: expected UpsertResult, got %T", reply)
	}
	if r.Error != nil {
		return "", classifiedError(*r.Error, r.ErrorCode, r.RetryAfterMs)
	}
	return r.CommitHex, nil
}

// PutDocumentIfAbsent is PutIfAbsent with w's value: it creates the document, JSON and value in one
// commit, only if nothing is there.
func (c *Client) PutDocumentIfAbsent(ctx context.Context, ns string, w DocWrite) (string, error) {
	return c.conditionalWrite(ctx, ns, w, func(id codec.UUID) *document.Precondition {
		return &document.Precondition{OpIndex: 0, Kind: document.ExpectAbsent}
	})
}

// ReplaceDocumentIf is ReplaceIf with w's value: it makes w the whole document - JSON replaced, value
// set, cleared or kept as w says - only if the stored document's content hash, value included, is
// still expectedContentHash (from GetDocument or GetBatch). Refused with ErrPreconditionFailed
// otherwise.
func (c *Client) ReplaceDocumentIf(ctx context.Context, ns string, w DocWrite, expectedContentHash string) (string, error) {
	h, err := codec.HashFromHex(expectedContentHash)
	if err != nil {
		return "", fmt.Errorf("kdb: invalid content hash: %w", err)
	}
	w.Replace = true
	return c.conditionalWrite(ctx, ns, w, func(codec.UUID) *document.Precondition {
		return &document.Precondition{OpIndex: 0, Kind: document.ExpectContentHash, ContentHash: h}
	})
}

func (c *Client) conditionalWrite(ctx context.Context, ns string, w DocWrite, pre func(codec.UUID) *document.Precondition) (string, error) {
	id, err := codec.UUIDFromString(w.DocID)
	if err != nil {
		return "", fmt.Errorf("kdb: invalid docID: %w", err)
	}
	value, mode, err := w.valueOp()
	if err != nil {
		return "", err
	}
	st, err := c.ensureNamespace(ctx, ns)
	if err != nil {
		return "", err
	}
	txID, err := codec.RandomUUID()
	if err != nil {
		return "", err
	}
	st.mu.Lock()
	base := st.head
	st.mu.Unlock()
	tx := document.Transaction{
		ID:           txID,
		BaseVersion:  base,
		Operations:   []document.Op{document.WriteOp{DocID: id, Patch: string(w.JSON), Replace: w.Replace, Value: value, ValueMode: mode}},
		Timestamp:    codec.TimestampNow(),
		AuthorNodeID: c.authorNodeID,
	}
	if p := pre(id); p != nil {
		tx.Preconditions = []document.Precondition{*p}
	}
	return c.commitTransaction(ctx, ns, st, tx)
}

// splitOpValues moves tx's write values out of the transaction JSON and into raw TX_COMMIT op
// values, when the connection sends binary bodies; otherwise they stay in the JSON as base64. Any
// write that sets or clears a value needs the doc-values feature.
func (c *Client) splitOpValues(tx document.Transaction) (document.Transaction, []wire.TxOpValue, error) {
	return c.splitOpValuesIf(tx, c.binaryBodies())
}

// splitOpValuesIf is splitOpValues with whether to move values out decided by the caller: a
// cross-namespace commit also needs the server to read TX_COMMIT_MULTI's side channel.
func (c *Client) splitOpValuesIf(tx document.Transaction, raw bool) (document.Transaction, []wire.TxOpValue, error) {
	var out []wire.TxOpValue
	var ops []document.Op
	for i, op := range tx.Operations {
		w, ok := op.(document.WriteOp)
		if !ok || w.ValueMode == document.ValueKeep {
			continue
		}
		if err := c.requireDocValues(); err != nil {
			return tx, nil, err
		}
		if w.ValueMode != document.ValueSet || len(w.Value) == 0 || !raw {
			continue
		}
		if ops == nil {
			ops = slices.Clone(tx.Operations)
		}
		out = append(out, wire.TxOpValue{OpIndex: i, Value: w.Value})
		w.Value = nil
		ops[i] = w
	}
	if ops != nil {
		tx.Operations = ops
	}
	return tx, out, nil
}

func (c *Client) binaryBodies() bool { return slices.Contains(c.features, wire.WireFeatureBinary) }
