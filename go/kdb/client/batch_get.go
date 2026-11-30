package client

import (
	"context"
	"fmt"
	"slices"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/wire"
)

// BatchDocument is one id's answer from GetBatch. Present is false for a document that does not
// exist at the batch's commit. ContentHash is the hex hash ReplaceIf compares against; JSON is nil
// when absent or when the batch was hashes-only.
type BatchDocument struct {
	ID          string
	Present     bool
	ContentHash string
	JSON        []byte
	// Value is the document's value (see GetDocument), nil for none or when hashes-only.
	Value []byte
}

// BatchOptions tunes GetBatch. MinCommit is the single get's session token (serve only once main
// contains it); HashesOnly returns content hashes without bodies.
type BatchOptions struct {
	MinCommit  string
	HashesOnly bool
}

// GetBatch reads up to wire.MaxDocumentGetBatchIDs documents by id in one round trip, all at one
// commit, which it returns. The result is in docIDs order, one entry per id (repeats included).
// A batch whose bodies would not fit one frame is refused with ResourceExhaustedError; ask again
// with fewer ids. Needs a server that agreed wire.WireFeatureDocGetBatch.
func (c *Client) GetBatch(ctx context.Context, ns string, docIDs []string, opts BatchOptions) ([]BatchDocument, string, error) {
	if !slices.Contains(c.features, wire.WireFeatureDocGetBatch) {
		return nil, "", &UnsupportedError{Message: "the server did not agree the doc-get-batch wire feature"}
	}
	if len(docIDs) > wire.MaxDocumentGetBatchIDs {
		return nil, "", &ResourceExhaustedError{Message: fmt.Sprintf("batch of %d ids exceeds %d", len(docIDs), wire.MaxDocumentGetBatchIDs)}
	}
	ids := make([]codec.UUID, len(docIDs))
	for i, s := range docIDs {
		id, err := codec.UUIDFromString(s)
		if err != nil {
			return nil, "", fmt.Errorf("kdb: invalid docID %q: %w", s, err)
		}
		ids[i] = id
	}
	reply, err := c.request(ctx, wire.DocumentGetBatchMessage{
		H: hdr(c, wire.MsgDocumentGetBatch), Namespace: ns, IDs: ids, MinCommit: opts.MinCommit, HashesOnly: opts.HashesOnly,
	})
	if err != nil {
		return nil, "", err
	}
	res, ok := reply.(wire.DocumentGetBatchResultMessage)
	if !ok {
		return nil, "", fmt.Errorf("kdb: expected DOCUMENT_GET_BATCH_RESULT, got %T", reply)
	}
	if res.Error != "" {
		code := res.ErrorCode
		retry := res.RetryAfterMs
		var codep *wire.ErrorCode
		if code != "" {
			codep = &code
		}
		return nil, "", classifiedError(res.Error, codep, &retry)
	}
	if len(res.Entries) != len(ids) {
		return nil, "", fmt.Errorf("kdb: batch of %d ids answered with %d entries", len(ids), len(res.Entries))
	}
	out := make([]BatchDocument, len(res.Entries))
	for i, e := range res.Entries {
		if e.ID != ids[i] {
			return nil, "", fmt.Errorf("kdb: batch entry %d is %s, asked for %s", i, e.ID, ids[i])
		}
		d := BatchDocument{ID: docIDs[i], Present: e.Present}
		if e.Present {
			d.ContentHash = e.ContentHash.Hex()
			if !opts.HashesOnly {
				d.JSON = []byte(e.JSON)
				d.Value = e.Value
			}
		}
		out[i] = d
	}
	return out, res.CommitHex, nil
}
