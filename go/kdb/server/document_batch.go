package server

import (
	"context"
	"fmt"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/wire"
)

// BatchDocument is one id's answer from ReadDocumentBatch. JSON is empty when the read was
// hashes-only or the document is absent.
type BatchDocument struct {
	Present     bool
	ContentHash codec.Hash
	JSON        string
	Value       []byte
}

// ReadDocumentBatch reads ids against one commit - one HeadCommit, so every entry describes the
// same instant, which N single gets cannot promise - and returns them in order with that commit.
//
// hashesOnly skips the bodies where the adapter can say which version a tree holds without reading
// it (storage.DocumentHasher). It still reads them when an expiry policy is set, because whether a
// document has expired is a property of its body, and a hashes-only answer must agree with a full
// one about which documents are present.
//
// maxBytes bounds the bodies read: past it the batch fails with ResourceExhaustedError rather than
// returning a result that cannot be framed.
//
// Like ReadDocument, a filtered projection with read-through answers ids it does not hold from its
// source, as of the source commit it is at.
func (s *KdbServerRuntime) ReadDocumentBatch(namespaceID string, ids []codec.UUID, hashesOnly bool, maxBytes int) ([]BatchDocument, string, error) {
	head, commit, ok, err := s.Runtime.DAG.HeadCommit()
	if err != nil {
		return nil, "", err
	}
	if !ok {
		return nil, "", fmt.Errorf("kdb server: head commit %s missing", head.Hex())
	}
	release := s.pinBaseTree(head)
	defer release()
	tree := commit.DocumentTreeHash

	hasher, _ := s.Runtime.Storage.(storage.DocumentHasher)
	bodiesNeeded := !hashesOnly || s.expirySetting() != nil || hasher == nil
	out := make([]BatchDocument, len(ids))
	total := 0
	for i, id := range ids {
		if !bodiesNeeded {
			h, found, resolved := hasher.DocumentHash(namespaceID, id, tree)
			if resolved {
				if found {
					out[i] = BatchDocument{Present: true, ContentHash: h}
				} else if body, present, err := s.readThroughBody(id); err != nil {
					return nil, "", err
				} else if present {
					out[i] = batchEntry(document.Document{ID: id, JSON: body}, true)
				}
				continue
			}
		}
		doc, err := s.Runtime.Storage.GetDocument(namespaceID, id, tree)
		if err != nil {
			return nil, "", err
		}
		var found document.Document
		present := false
		if doc != nil {
			found, present = *doc, !s.isExpiredAtHead(doc.JSON)
		} else {
			var body string
			if body, present, err = s.readThroughBody(id); err != nil {
				return nil, "", err
			}
			found = document.Document{ID: id, JSON: body}
		}
		if !present {
			continue
		}
		if !hashesOnly {
			total += len(found.JSON) + len(found.Value)
			if maxBytes > 0 && total > maxBytes {
				return nil, "", &ResourceExhaustedError{
					Reason: fmt.Sprintf("the first %d of %d documents already exceed %d bytes; ask for fewer ids", i+1, len(ids), maxBytes),
				}
			}
		}
		out[i] = batchEntry(found, hashesOnly)
	}
	return out, head.Hex(), nil
}

func batchEntry(d document.Document, hashOnly bool) BatchDocument {
	var h document.ContentHasher
	e := BatchDocument{Present: true, ContentHash: h.HashDocument(d)}
	if !hashOnly {
		e.JSON, e.Value = d.JSON, d.Value
	}
	return e
}

// readThroughBody is ReadDocument's read-through fallback for one id the projection does not hold.
func (s *KdbServerRuntime) readThroughBody(id codec.UUID) (string, bool, error) {
	if s.ReadThrough == nil {
		return "", false, nil
	}
	at, err := s.ProjectionTarget().LastSource()
	if err != nil || at == "" {
		return "", false, err
	}
	return s.ReadThrough.Get(id, at)
}

// handleDocumentGetBatch serves DOCUMENT_GET_BATCH: handleDocumentGet for up to
// wire.MaxDocumentGetBatchIDs ids at once, answered whole or refused whole.
//
// Every id is authorized before anything is read, and the first denial refuses the batch: an
// answer that marked some ids forbidden would tell the caller which of them exist.
func (h *sqlWireConnHandler) handleDocumentGetBatch(msg wire.DocumentGetBatchMessage) wire.Message {
	principal, authenticated := h.principalSnapshot()
	if !authenticated {
		return documentGetBatchError(msg, &AuthorizationError{Cause: fmt.Errorf("not authenticated")})
	}
	if len(msg.IDs) > wire.MaxDocumentGetBatchIDs {
		return documentGetBatchError(msg, &ResourceExhaustedError{
			Reason: fmt.Sprintf("batch of %d ids exceeds %d", len(msg.IDs), wire.MaxDocumentGetBatchIDs),
		})
	}
	rt, err := h.runtimeFor(msg.Namespace)
	if err != nil {
		return documentGetBatchError(msg, err)
	}
	authorizer := rt.AuthEngine.Authorizer()
	for _, id := range msg.IDs {
		action := auth.DocumentReadAction{Namespace: msg.Namespace, DocID: id.String()}
		if err := authorizer.Authorize(context.Background(), principal, action); err != nil {
			return documentGetBatchError(msg, &AuthorizationError{Cause: err})
		}
	}
	// One grant for the batch, sized as that many point reads (hashes-only reads move no bodies,
	// so they take the estimate of one).
	var estimate int64
	if adm := rt.admission; adm != nil && len(msg.IDs) > 0 {
		estimate = adm.Costs().EstimatePointRead(msg.Namespace)
		if !msg.HashesOnly {
			estimate *= int64(len(msg.IDs))
		}
		actx, cancel := context.WithTimeout(context.Background(), readAcquireTimeout)
		g, err := adm.AcquireBytes(actx, ClassPointRead, estimate)
		cancel()
		if err != nil {
			return documentGetBatchError(msg, err)
		}
		defer g.Release()
	}
	if err := rt.AwaitCommit(msg.MinCommit, rt.sessionWait()); err != nil {
		return documentGetBatchError(msg, err)
	}
	docs, commitHex, err := rt.ReadDocumentBatch(msg.Namespace, msg.IDs, msg.HashesOnly, wire.MaxDocumentGetBatchBytes)
	if err != nil {
		return documentGetBatchError(msg, err)
	}
	entries := make([]wire.DocumentGetBatchEntry, len(docs))
	read := 0
	for i, d := range docs {
		entries[i] = wire.DocumentGetBatchEntry{ID: msg.IDs[i], Present: d.Present, ContentHash: d.ContentHash, JSON: d.JSON, Value: d.Value}
		read += len(d.JSON) + len(d.Value)
	}
	if adm := rt.admission; adm != nil && read > 0 {
		adm.Costs().ObservePointReadActual(msg.Namespace, estimate, int64(read)*2)
	}
	return wire.DocumentGetBatchResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgDocumentGetBatchResult),
		Namespace: msg.Namespace,
		CommitHex: commitHex,
		Entries:   entries,
	}
}

func documentGetBatchError(msg wire.DocumentGetBatchMessage, err error) wire.Message {
	code, retryAfterMs := classifyError(err)
	out := wire.DocumentGetBatchResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgDocumentGetBatchResult),
		Namespace: msg.Namespace,
		Error:     err.Error(),
		ErrorCode: code,
	}
	if retryAfterMs != nil {
		out.RetryAfterMs = *retryAfterMs
	}
	return out
}
