package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	kdberr "github.com/limidus/kdb/go/kdb/error"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/sql"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Write-back projections: a filtered projection that also takes writes, commits them locally at
// once - so they are readable here, offline or not - and sends them to the source on the next
// sync, where each one lands only if the documents it touched are still what the projection had.
//
// The projection's own DAG is the outbox. A local write is a commit whose message records the
// content hash of every document it replaced; a decision on it is a later commit naming it. So a
// write is pending exactly while no decision names it, and whatever a crash interrupts is found
// again by reading the DAG: no second log to keep consistent with the first.

const (
	localWritePrefix = "kdb:writeback-local/1 "
	resolvedPrefix   = "kdb:writeback/1 "
	// valueMark ends a local write's base for a document whose value the write set or cleared.
	// A message from before values has none: every write in it keeps the source's value.
	valueMark = "!v"
)

// ErrProjectionWriteOp refuses an operation a write-back projection cannot send to its source.
var ErrProjectionWriteOp = errors.New("a write-back projection takes only document writes and deletes")

// writeBackState is a write-back projection's list of undecided local writes. It is a cache of
// what the DAG says, rebuilt from it whenever it may be wrong.
type writeBackState struct {
	// mu serializes the projection's writers - client writes, pulled pages, decisions - so the
	// set of pending documents a page must not overwrite cannot change under it.
	mu      sync.Mutex
	loaded  bool
	pending []peersync.PendingWrite
}

func (s *KdbServerRuntime) writeBackOn() bool { return s.ProjectionOf != "" && s.ProjectionWriteBack }

// admitProjectionWrite is admitWrite's rule for a projection.
func (s *KdbServerRuntime) admitProjectionWrite(tx document.Transaction) error {
	if !s.ProjectionWriteBack {
		return &ProjectionReadOnlyError{Namespace: s.Runtime.DefaultNamespace, Source: s.ProjectionOf}
	}
	for _, op := range tx.Operations {
		switch op.(type) {
		case document.WriteOp, document.DeleteOp, document.AttachmentPutOp, document.AttachmentDeleteOp:
		default:
			return fmt.Errorf("%w; %T is not one", ErrProjectionWriteOp, op)
		}
	}
	return nil
}

// localWriteMessage is the message of a client commit on a write-back projection: the content
// hash each document had before it ("-" for absent), read under the write gate from the tree the
// commit lands on - and, for a document whose attachments it changes, "@" and the hash of the
// attachment set it had ("-" for none). Those are what the source must still hold for the write
// to apply. A document whose value a write sets or clears ends in valueMark: the stored op holds
// only the resulting value, so this is where the request's ValueMode is kept - without it, the
// write keeps the source's value.
func (s *KdbServerRuntime) localWriteMessage(tx document.Transaction) string {
	_, head, ok, err := s.dag.HeadCommit()
	var table document.AttachmentTable
	if err == nil && ok {
		table, _ = s.dag.AttachmentTableAt(head.Hash)
	}
	attaches := map[codec.UUID]bool{}
	values := map[codec.UUID]bool{}
	for _, op := range tx.Operations {
		switch o := op.(type) {
		case document.AttachmentPutOp:
			attaches[o.DocID] = true
		case document.AttachmentDeleteOp:
			attaches[o.DocID] = true
		case document.WriteOp:
			if o.ValueMode != document.ValueKeep {
				values[o.DocID] = true
			}
		}
	}
	var b strings.Builder
	b.WriteString(localWritePrefix)
	seen := map[codec.UUID]bool{}
	for _, op := range tx.Operations {
		id := opDocID(op)
		if seen[id] {
			continue
		}
		seen[id] = true
		base := "-"
		if err == nil && ok {
			if d, _ := s.Runtime.Storage.GetDocument(s.Runtime.DefaultNamespace, id, head.DocumentTreeHash); d != nil {
				if h, err := d.ContentHash(); err == nil {
					base = h.Hex()
				}
			}
		}
		if attaches[id] {
			// The trie holds the set's hash: no set is read.
			set := "-"
			if h, ok := table.SetHash(id); ok {
				set = h.Hex()
			}
			base += "@" + set
		}
		if values[id] {
			base += valueMark
		}
		fmt.Fprintf(&b, "%s=%s ", id, base)
	}
	return strings.TrimSpace(b.String())
}

func opDocID(op document.Op) codec.UUID {
	id, _ := document.OpDocID(op)
	return id
}

// parseLocalWrite reads a local write's bases, in the order the message lists them, and which
// documents' values it set or cleared.
func parseLocalWrite(msg string) (ids []codec.UUID, bases map[codec.UUID]string, values map[codec.UUID]bool, ok bool) {
	if !strings.HasPrefix(msg, localWritePrefix) {
		return nil, nil, nil, false
	}
	bases, values = map[codec.UUID]string{}, map[codec.UUID]bool{}
	for _, f := range strings.Fields(strings.TrimPrefix(msg, localWritePrefix)) {
		k, v, _ := strings.Cut(f, "=")
		id, err := codec.ParseUUID(k)
		if err != nil {
			continue
		}
		v, values[id] = strings.CutSuffix(v, valueMark)
		if v == "-" {
			v = ""
		}
		ids = append(ids, id)
		bases[id] = v
	}
	return ids, bases, values, true
}

// pendingWrite turns a local write commit into what is sent: each document's final state, from
// the commit's ops (which hold full bodies) and, for one whose attachments it changed, its
// attachment set after the commit - and its bases.
func (s *KdbServerRuntime) pendingWrite(c document.Commit) (peersync.PendingWrite, bool, error) {
	ids, bases, values, ok := parseLocalWrite(c.Message)
	if !ok {
		return peersync.PendingWrite{}, false, nil
	}
	final := map[codec.UUID]*string{}
	finalValue := map[codec.UUID][]byte{}
	touched := map[codec.UUID]bool{}
	for _, op := range c.Operations {
		switch o := op.(type) {
		case document.WriteOp:
			body := o.Patch
			final[o.DocID] = &body
			finalValue[o.DocID] = o.Value // a stored op holds the value the document ended with
			touched[o.DocID] = true
		case document.DeleteOp:
			final[o.DocID] = nil
			touched[o.DocID] = true
		}
	}
	var table document.AttachmentTable
	var tableErr error
	w := peersync.PendingWrite{Commit: c.Hash, TxID: peersync.WriteBackTxID(c.Hash)}
	for _, id := range ids {
		base, attachBase, attaches := strings.Cut(bases[id], "@")
		d := wire.WriteBackDoc{DocID: id.String(), BaseHash: base}
		switch {
		case !touched[id]:
			d.KeepBody = true
		case final[id] != nil:
			d.Body = *final[id]
			if values[id] {
				d.ValueMode = wire.ValueModeName(document.ValueClear)
				if v := finalValue[id]; len(v) > 0 {
					d.ValueMode, d.Value = wire.ValueModeName(document.ValueSet), v
				}
			}
		default:
			d.Deleted = true
		}
		if attaches && !d.Deleted {
			if table.Documents() == 0 && tableErr == nil {
				table, tableErr = s.dag.AttachmentTableAt(c.Hash)
			}
			if tableErr != nil {
				return peersync.PendingWrite{}, false, tableErr
			}
			set, err := table.List(id)
			if err != nil {
				return peersync.PendingWrite{}, false, err
			}
			d.AttachmentsChanged = true
			d.Attachments = toTreeAttachments(set)
			if attachBase != "-" {
				d.AttachmentsBase = attachBase
			}
		}
		w.Docs = append(w.Docs, d)
	}
	return w, true, nil
}

// resolvedCommit reads which local write a decision commit decided on.
func resolvedCommit(msg string) (codec.Hash, bool) {
	if !strings.HasPrefix(msg, resolvedPrefix) {
		return codec.Hash{}, false
	}
	for _, f := range strings.Fields(strings.TrimPrefix(msg, resolvedPrefix)) {
		if k, v, _ := strings.Cut(f, "="); k == "commit" {
			h, err := codec.HashFromHex(v)
			return h, err == nil
		}
	}
	return codec.Hash{}, false
}

// loadPendingLocked rebuilds the pending list from the DAG. Decisions are made in order, so the
// newest decision's write and everything before it are decided; the local writes above it are
// not - including any made while that decision was in flight, which sit below the decision
// commit itself. A projection's history is a single line (it takes no peer pushes), so the first
// parent is the whole of it.
func (s *KdbServerRuntime) loadPendingLocked() error {
	st := &s.writeBack
	head, err := s.dag.Head()
	if err != nil {
		return err
	}
	var pending []peersync.PendingWrite
	var stop *codec.Hash
	for h := head; ; {
		if stop != nil && h == *stop {
			break
		}
		c, ok := s.dag.GetCommit(h)
		if !ok {
			break
		}
		w, ok, err := s.pendingWrite(c)
		if err != nil {
			return err
		}
		if ok {
			pending = append(pending, w)
		} else if r, ok := resolvedCommit(c.Message); ok && stop == nil {
			stop = &r
		}
		if len(c.ParentHashes) == 0 {
			break
		}
		h = c.ParentHashes[0]
	}
	for i, j := 0, len(pending)-1; i < j; i, j = i+1, j-1 {
		pending[i], pending[j] = pending[j], pending[i]
	}
	st.pending, st.loaded = pending, true
	return nil
}

// PendingWrites lists the projection's undecided local writes, oldest first.
func (p projectionTarget) PendingWrites() ([]peersync.PendingWrite, error) {
	st := &p.rt.writeBack
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.loaded {
		if err := p.rt.loadPendingLocked(); err != nil {
			return nil, err
		}
	}
	return append([]peersync.PendingWrite(nil), st.pending...), nil
}

// pendingDocsLocked is every document an undecided local write touches: a pulled page must not
// overwrite them, or the local value would be lost before the source has decided on it.
func (s *KdbServerRuntime) pendingDocsLocked() (map[codec.UUID]bool, error) {
	if !s.writeBack.loaded {
		if err := s.loadPendingLocked(); err != nil {
			return nil, err
		}
	}
	out := map[codec.UUID]bool{}
	for _, w := range s.writeBack.pending {
		for _, d := range w.Docs {
			if id, err := codec.ParseUUID(d.DocID); err == nil {
				out[id] = true
			}
		}
	}
	return out, nil
}

// ResolveWrite records the source's decision on w. Applied, the local value already is the
// source's. Otherwise the attempt goes to the conflict queue and each document goes back to the
// source's current state (or leaves the projection, if that state is gone, unreadable or outside
// the filter) - in the decision commit itself, so the decision and its effect land together.
func (p projectionTarget) ResolveWrite(w peersync.PendingWrite, res wire.ProjectWriteResultMessage) error {
	s := p.rt
	st := &s.writeBack
	st.mu.Lock()
	defer st.mu.Unlock()
	var ops []document.Op
	if res.Outcome != wire.WriteBackApplied {
		if err := s.recordRejectedWrite(w, res); err != nil {
			return err
		}
		var filter sql.Expr
		if s.ProjectionFilter != "" {
			var err error
			if filter, err = sql.ParseFilter(s.ProjectionFilter); err != nil {
				return err
			}
		}
		for _, c := range res.Current {
			id, err := codec.ParseUUID(c.DocID)
			if err != nil {
				return err
			}
			ops = append(ops, document.DeleteOp{DocID: id})
			if c.Absent {
				continue
			}
			if filter != nil && !sql.EvalPredicate(filter, document.Document{ID: id, JSON: c.Body}, schema.None(), nil) {
				continue
			}
			put := document.WriteOp{DocID: id, Patch: c.Body}
			if len(c.Value) > 0 {
				put.Value, put.ValueMode = c.Value, document.ValueSet
			}
			ops = append(ops, put)
			// The delete above took the local attachments; the source's go back (their bytes
			// were fetched before this was called - see peersync.pushWrites).
			if want, err := parseCurrentAttachments(c.Attachments); err == nil {
				ops = append(ops, document.AttachmentSetOps(id, nil, want)...)
			}
		}
	}
	msg := fmt.Sprintf("%scommit=%s outcome=%s", resolvedPrefix, w.Commit.Hex(), res.Outcome)
	if res.CommitHex != "" {
		msg += " source=" + res.CommitHex
	}
	if _, err := s.systemCommit(ops, msg); err != nil {
		st.loaded = false
		return err
	}
	for i, x := range st.pending {
		if x.Commit == w.Commit {
			st.pending = append(st.pending[:i:i], st.pending[i+1:]...)
			break
		}
	}
	return nil
}

func (s *KdbServerRuntime) recordRejectedWrite(w peersync.PendingWrite, res wire.ProjectWriteResultMessage) error {
	if s.Conflicts == nil {
		return nil
	}
	current := map[string]wire.WriteBackCurrent{}
	for _, c := range res.Current {
		current[c.DocID] = c
	}
	kind := kdberr.PreconditionFailed
	if res.Outcome == wire.WriteBackRefused {
		kind = kdberr.SchemaIncompatible
	}
	var items []kdberr.ConflictItem
	for _, d := range w.Docs {
		item := kdberr.ConflictItem{DocumentID: d.DocID, OperationType: kind}
		if !d.Deleted {
			body := d.Body
			item.LocalDoc = &body
		}
		if c, ok := current[d.DocID]; ok && !c.Absent {
			body := c.Body
			item.IncomingDoc = &body
		}
		items = append(items, item)
	}
	now := time.Now().UTC()
	_, err := s.Conflicts.Record(peersync.ConflictEntry{
		ID:        peersync.ConflictID(peersync.ConflictWriteBack, s.Runtime.DefaultNamespace, w.Commit.Hex()),
		Kind:      peersync.ConflictWriteBack,
		Namespace: s.Runtime.DefaultNamespace,
		LocalHex:  w.Commit.Hex(),
		Items:     items,
		Detail: fmt.Sprintf("local write %s to projection of %s was %s by the source: %s; the documents were put back to the source's state",
			w.Commit.Hex(), s.ProjectionOf, res.Outcome, res.Reason),
		FirstSeen: now, LastSeen: now,
	})
	return err
}

// ApplyWriteBack commits a projection's write on this, its source, as principal: each document
// is replaced with its final state, provided it still has the base the projection saw. The
// transaction id is derived from the projection's commit, so a resend of a write this node
// already applied answers applied again instead of applying it twice or calling it a conflict.
func (s *KdbServerRuntime) ApplyWriteBack(principal auth.Principal, m wire.ProjectWriteMessage) (wire.ProjectWriteResultMessage, error) {
	txID, err := codec.ParseUUID(m.TxID)
	if err != nil {
		return refusedWrite("bad transaction id: " + err.Error()), nil
	}
	if c, ok := s.dag.GetCommitByTransactionID(txID); ok {
		return wire.ProjectWriteResultMessage{Outcome: wire.WriteBackApplied, CommitHex: c.Hash.Hex()}, nil
	}
	head, err := s.dag.Head()
	if err != nil {
		return wire.ProjectWriteResultMessage{}, err
	}
	tx := document.Transaction{ID: txID, BaseVersion: head, Timestamp: codec.TimestampNow()}
	table, err := s.dag.AttachmentTableAt(head)
	if err != nil {
		return wire.ProjectWriteResultMessage{}, err
	}
	ids := make([]codec.UUID, 0, len(m.Docs))
	attachConflict := false
	for _, d := range m.Docs {
		id, err := codec.ParseUUID(d.DocID)
		if err != nil {
			return refusedWrite("bad document id: " + err.Error()), nil
		}
		ids = append(ids, id)
		pre := document.Precondition{Kind: document.ExpectAbsent}
		if d.BaseHash != "" {
			h, err := codec.HashFromHex(d.BaseHash)
			if err != nil {
				return refusedWrite("bad base hash: " + err.Error()), nil
			}
			pre = document.Precondition{Kind: document.ExpectContentHash, ContentHash: h}
		}
		// Every op carries the precondition: a guarded op is judged by it alone, not by what
		// changed since BaseVersion, so the write lands on whatever head it reaches the gate at.
		//
		// A body is replaced in place (WriteOp.Replace), never deleted and written again: a
		// delete takes the document's attachments with it.
		guard := func(op document.Op) {
			pre.OpIndex = len(tx.Operations)
			tx.Preconditions = append(tx.Preconditions, pre)
			tx.Operations = append(tx.Operations, op)
		}
		switch {
		case d.Deleted:
			guard(document.DeleteOp{DocID: id})
		case d.KeepBody:
			if d.BaseHash == "" {
				return refusedWrite("a write that keeps the body needs the body it keeps (baseHash)"), nil
			}
		default:
			// The value as the projection asked: set or clear, or kept - and BaseHash, which
			// covers the value, guards all three.
			mode, err := wire.ParseValueMode(d.ValueMode)
			if err != nil {
				return refusedWrite("document " + d.DocID + ": " + err.Error()), nil
			}
			value := document.NormalizeValue(d.Value)
			if mode == document.ValueSet && value == nil {
				mode = document.ValueClear
			}
			if mode != document.ValueSet {
				value = nil
			}
			guard(document.WriteOp{DocID: id, Patch: d.Body, Replace: true, Value: value, ValueMode: mode})
		}
		if !d.AttachmentsChanged || d.Deleted {
			continue
		}
		want, err := fromTreeAttachments(d.Attachments)
		if err != nil {
			return refusedWrite("document " + d.DocID + ": " + err.Error()), nil
		}
		have, err := table.List(id)
		if err != nil {
			return wire.ProjectWriteResultMessage{}, err
		}
		if setHashHex(have) != d.AttachmentsBase {
			// Changed at the source since the projection's copy. Judged here, against the head
			// read above; a change landing after it is a conflict the commit itself detects.
			attachConflict = true
			continue
		}
		for i, op := range document.AttachmentSetOps(id, have, want) {
			if i == 0 && d.KeepBody {
				guard(op) // the document must still be the one the projection saw
				continue
			}
			tx.Operations = append(tx.Operations, op)
		}
	}
	if attachConflict {
		return s.notApplied(principal, ids, wire.WriteBackConflict, "attachments changed at the source since the projection's copy"), nil
	}
	if len(tx.Operations) == 0 {
		return wire.ProjectWriteResultMessage{Outcome: wire.WriteBackApplied, CommitHex: head.Hex()}, nil
	}
	if err := s.AuthEngine.Authorizer().Authorize(context.Background(), principal, auth.TxCommitAction{Namespace: s.Runtime.DefaultNamespace}); err != nil {
		return s.notApplied(principal, ids, wire.WriteBackRefused, (&AuthorizationError{Cause: err}).Error()), nil
	}
	commit, err := s.Commit(s.Runtime.DefaultNamespace, tx, "", principal)
	if err == nil {
		return wire.ProjectWriteResultMessage{Outcome: wire.WriteBackApplied, CommitHex: commit.Hash.Hex()}, nil
	}
	var conflict *ConflictError
	if errors.As(err, &conflict) {
		return s.notApplied(principal, ids, wire.WriteBackConflict, "changed at the source since the projection's copy"), nil
	}
	if permanentWriteError(err) {
		return s.notApplied(principal, ids, wire.WriteBackRefused, err.Error()), nil
	}
	return wire.ProjectWriteResultMessage{}, err
}

// permanentWriteError is a refusal that a resend of the same write cannot get past.
func permanentWriteError(err error) bool {
	var (
		authz  *AuthorizationError
		sch    *SchemaError
		ro     *ProjectionReadOnlyError
		exhaus *ResourceExhaustedError
	)
	return errors.As(err, &authz) || errors.As(err, &sch) || errors.As(err, &ro) || errors.As(err, &exhaus) ||
		errors.Is(err, ErrProjectionWriteOp)
}

// notApplied answers a write the source did not apply with its current state of each document,
// as far as principal may read it.
func (s *KdbServerRuntime) notApplied(principal auth.Principal, ids []codec.UUID, outcome, reason string) wire.ProjectWriteResultMessage {
	res := wire.ProjectWriteResultMessage{Outcome: outcome, Reason: reason}
	for _, id := range ids {
		cur := wire.WriteBackCurrent{DocID: id.String(), Absent: true}
		if s.AuthEngine.Authorizer().Authorize(context.Background(), principal,
			auth.DocumentReadAction{Namespace: s.Runtime.DefaultNamespace, DocID: id.String()}) == nil {
			if doc, at, found, err := s.GetDocumentFull(s.Runtime.DefaultNamespace, id); err == nil && found {
				cur = wire.WriteBackCurrent{DocID: id.String(), Body: doc.JSON, Value: doc.Value}
				// With the attachments at the same commit, so the projection is put back whole.
				if h, err := codec.HashFromHex(at); err == nil {
					if table, err := s.dag.AttachmentTableAt(h); err == nil {
						if set, err := table.List(id); err == nil {
							cur.Attachments = toTreeAttachments(set)
							res.CommitHex = at
						}
					}
				}
			}
		}
		res.Current = append(res.Current, cur)
	}
	return res
}

func refusedWrite(reason string) wire.ProjectWriteResultMessage {
	return wire.ProjectWriteResultMessage{Outcome: wire.WriteBackRefused, Reason: reason}
}
