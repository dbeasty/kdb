package peersync

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"sort"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	kdberr "github.com/limidus/kdb/go/kdb/error"
	kdbjson "github.com/limidus/kdb/go/kdb/json"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/transaction"
)

// Divergence resolution by value and origin.
//
// For every document either side wrote since they parted, it asks two questions: what is the
// document's value at each head, and did each side *change* it - where a side changed a
// document when the write that produced its current value is not shared history. Earlier
// versions answered the second question by replaying each side's operations from one common
// ancestor, which was wrong in two ways a mesh hits routinely:
//
//   - a merge commit restates the other side's writes, so a node's own earlier write, echoed
//     back inside a peer's merge, counted as that peer changing the document - a permanent
//     spurious conflict under STRICT, and under LAST_WRITE a newer local write lost to the echo;
//   - with several lowest common ancestors (a criss-cross), history under the one not chosen
//     landed in both sides' change sets, and the two nodes chose differently, so they built
//     different merge commits.
//
// Following each value to the write that originated it - through merges, into whichever parent
// already held it - is exact and symmetric: it does not depend on which ancestor is picked, or
// on which side is local.
//
// The merge commit this produces writes every document on which its parents differ, with the
// merged value. Applied on top of either parent it yields the same tree, which is what lets
// replay adopt it from whichever parent the log reached first.

// docVal is a document's state at a commit: its body, or nil when absent, and the commit whose
// write produced it (zero when the document has never been written on that history).
type docVal struct {
	body *string
	// value is the document's value (document.Document.Value) beside its body; nil without one.
	// Two states are the same only when both agree (sameDoc).
	value  []byte
	writer codec.Hash
}

// opValue is the value a stored write leaves (nil for a delete or a write without one).
func opValue(op document.Op) []byte {
	if w, ok := op.(document.WriteOp); ok && len(w.Value) > 0 {
		return w.Value
	}
	return nil
}

// sameDoc reports whether two states are one: the same body and the same value. A change to the
// value alone is a change like any other - it diverges two sides, and it is what an origin is
// traced back to.
func sameDoc(a, b docVal) bool {
	return sameBody(a.body, b.body) && bytes.Equal(a.value, b.value)
}

func opBody(op document.Op) *string {
	if w, ok := op.(document.WriteOp); ok {
		b := w.Patch
		return &b
	}
	return nil
}

func sameBody(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func bodyOp(id codec.UUID, body *string) document.Op {
	if body == nil {
		return document.DeleteOp{DocID: id}
	}
	return document.WriteOp{DocID: id, Patch: *body}
}

// docOp is bodyOp with the document's value: the stored write that leaves exactly that state.
func docOp(id codec.UUID, body *string, value []byte) document.Op {
	op := bodyOp(id, body)
	if w, ok := op.(document.WriteOp); ok && len(value) > 0 {
		w.Value = value
		return w
	}
	return op
}

// conflictValue is the value a conflicting document is merged to, given the body it settled on.
// Resolution decides bodies; the value goes with the body that won: the side whose body it is, when
// only one side's is. When both sides agree on the value, it is that. Otherwise - the bodies are
// the same and only the values differ, or the settled body is neither side's (a field merge) -
// the later write wins: the side whose origin commit is newer, ties broken by hash. Every node
// sees the same two sides, so every node picks the same value.
func conflictValue(d *dag.InMemoryCommitDag, dd divergedDoc, settled *string) []byte {
	if settled == nil {
		return nil
	}
	isLocal, isRemote := sameBody(settled, dd.local), sameBody(settled, dd.remote)
	switch {
	case isLocal && !isRemote:
		return dd.localValue
	case isRemote && !isLocal:
		return dd.remoteValue
	case bytes.Equal(dd.localValue, dd.remoteValue):
		return dd.localValue
	}
	if laterOrigin(d, dd.localOrig, dd.remoteOrig) {
		return dd.localValue
	}
	return dd.remoteValue
}

// laterOrigin reports whether write a is later than write b: by commit timestamp, then by hash.
func laterOrigin(d *dag.InMemoryCommitDag, a, b codec.Hash) bool {
	ca, okA := d.GetCommit(a)
	cb, okB := d.GetCommit(b)
	if okA && okB && ca.Timestamp.EpochMicros() != cb.Timestamp.EpochMicros() {
		return ca.Timestamp.EpochMicros() > cb.Timestamp.EpochMicros()
	}
	return bytes.Compare(a.Bytes[:], b.Bytes[:]) > 0
}

// Settlement is how one conflicting document is settled: the body the merge writes for it - nil
// deletes it - and, when the settlement keeps both sides rather than choosing between them, the
// extra document the other side is written to.
//
// Value, when ValueSet, is the document value the settled document carries (nil for none). Left
// unset, the merge picks it (conflictValue): the value follows the side whose body won. A
// settlement that names a side - a fork does - spells it out, because two sides whose bodies are
// the same and whose values differ cannot be told apart by body.
type Settlement struct {
	Body     *string
	Value    []byte
	ValueSet bool
	Fork     *ForkDoc
}

// ForkDoc keeps a conflict's losing side rather than discarding it: the same content under an id
// of its own, with a conflictOf back-reference to the document it was split from.
//
// It exists because some conflicts have no right answer to pick. Two people wrote two versions of
// a paragraph; a rule that keeps one throws the other away, and nothing in the store records that
// it ever existed. A fork keeps both, and the back-reference is what lets an application find
// them and put the question to a person.
//
// Value is the losing side's document value, nil for none: the fork keeps the whole state it
// displaced, not just the body. For passwordjar the value is the secret, and a fork holding only
// the body would lose it without a trace.
type ForkDoc struct {
	ID    codec.UUID
	Body  string
	Value []byte
}

// ConflictOfField is the back-reference a forked document carries.
const ConflictOfField = "conflictOf"

// ForkID derives the id a fork holding body and value, split from docID, gets. It is a function of
// what the fork holds, so two nodes settling the same conflict the same way write the same
// document - and so a conflict that recurs with the same losing content forks to the same id
// rather than to a new one every merge.
//
// The value is part of what the fork holds. Without it, a later conflict losing the same body
// with another value would land on the id of the earlier fork, which a merge writes only once
// (forkWritten), and that value would be dropped. A fork without a value keeps the id it always
// had.
func ForkID(docID codec.UUID, body string, value []byte) codec.UUID {
	if len(value) == 0 {
		return codec.DerivedUUID("kdb:fork/1:" + docID.String() + ":" + body)
	}
	return codec.DerivedUUID("kdb:fork/2:" + docID.String() + ":" + hex.EncodeToString(value) + ":" + body)
}

// ForkOf builds the fork that keeps losing (with its document value, nil for none), written by
// origin. It refuses a side that is not there to keep - a delete has no content - and one that is
// not a JSON object, which could not carry the back-reference. Refusing leaves the document
// undecided rather than guessing.
func ForkOf(docID codec.UUID, losing *string, value []byte, origin codec.Hash) (*ForkDoc, bool) {
	if losing == nil {
		return nil, false
	}
	v, err := kdbjson.ParseValue(*losing)
	if err != nil {
		return nil, false
	}
	o, ok := v.(kdbjson.ObjectValue)
	if !ok {
		return nil, false
	}
	ref := kdbjson.ObjectValue{Keys: []string{"id"}, Fields: map[string]kdbjson.Value{"id": kdbjson.StringValue{V: docID.String()}}}
	if origin != (codec.Hash{}) {
		ref.Keys = append(ref.Keys, "commit")
		ref.Fields["commit"] = kdbjson.StringValue{V: origin.Hex()}
	}
	out := kdbjson.ObjectValue{Keys: append([]string{}, o.Keys...), Fields: map[string]kdbjson.Value{}}
	for k, val := range o.Fields {
		out.Fields[k] = val
	}
	if _, replaced := out.Fields[ConflictOfField]; !replaced {
		out.Keys = append(out.Keys, ConflictOfField)
	}
	out.Fields[ConflictOfField] = ref
	if len(value) == 0 {
		value = nil
	}
	return &ForkDoc{ID: ForkID(docID, *losing, value), Body: kdbjson.ToJSONString(out), Value: value}, true
}

// valueIndex answers "what is document id at commit x" under replay semantics: every commit's
// operations are the change from its first parent, so a document's value at x is the nearest
// write along x's first-parent chain. At a commit whose parents this node does not hold (a
// shallow root), the value comes from that commit's tree in storage.
type valueIndex struct {
	d     *dag.InMemoryCommitDag
	store storage.Adapter
	ns    string
}

// valuesAt resolves ids at x in one walk down the first-parent chain.
func (vi valueIndex) valuesAt(x codec.Hash, ids []codec.UUID) (map[codec.UUID]docVal, error) {
	out := make(map[codec.UUID]docVal, len(ids))
	pending := make(map[codec.UUID]bool, len(ids))
	for _, id := range ids {
		pending[id] = true
	}
	for c := x; len(pending) > 0; {
		commit, ok := vi.d.GetCommit(c)
		if !ok {
			break
		}
		ops, err := vi.d.CommitOperations(c)
		if err != nil {
			return nil, err
		}
		// A commit's operations are applied in order, so a document's value
		// after the commit is what its *last* operation left - not its first.
		// One transaction may well touch a document twice: a whole-document
		// replace is a delete followed by a write of the new body, which is
		// how PutJSON and every client replacing a document writes one. Taking
		// the first operation read that as a deletion and so as a document
		// that is not there, which made a merge drop the other side's value
		// silently and build a tree no other node could rebuild.
		settled := map[codec.UUID]bool{}
		for _, op := range ops {
			id := opDocID(op)
			if pending[id] {
				out[id] = docVal{body: opBody(op), value: opValue(op), writer: c}
				settled[id] = true
			}
		}
		for id := range settled {
			delete(pending, id)
		}
		if len(pending) == 0 {
			break
		}
		if len(commit.ParentHashes) == 0 {
			break // genesis: never written
		}
		if vi.d.IsShallow(c) || !vi.d.HasCommit(commit.ParentHashes[0]) {
			// The chain ends here without the documents' writes; this commit's tree says.
			for id := range pending {
				doc, err := vi.store.GetDocument(vi.ns, id, commit.DocumentTreeHash)
				if err != nil {
					return nil, err
				}
				if doc != nil {
					b := doc.JSON
					out[id] = docVal{body: &b, value: doc.Value, writer: c}
				}
			}
			return out, nil
		}
		c = commit.ParentHashes[0]
	}
	return out, nil
}

func (vi valueIndex) valueAt(x codec.Hash, id codec.UUID) (docVal, error) {
	m, err := vi.valuesAt(x, []codec.UUID{id})
	return m[id], err
}

// origin follows id's value at x back to the write that created it: a merge that took the value
// from one of its parents passes the question to that parent; any other writer is the origin.
// Zero means the document was never written on x's history.
func (vi valueIndex) origin(x codec.Hash, id codec.UUID) (codec.Hash, error) {
	for {
		v, err := vi.valueAt(x, id)
		if err != nil || v.writer == (codec.Hash{}) {
			return codec.Hash{}, err
		}
		w, ok := vi.d.GetCommit(v.writer)
		if !ok || len(w.ParentHashes) < 2 {
			return v.writer, nil
		}
		next := codec.Hash{}
		for _, p := range w.ParentHashes {
			if !vi.d.HasCommit(p) {
				continue
			}
			pv, err := vi.valueAt(p, id)
			if err != nil {
				return codec.Hash{}, err
			}
			if sameDoc(pv, v) {
				next = p
				break
			}
		}
		if next == (codec.Hash{}) {
			return v.writer, nil // the merge resolved it to a value neither parent had
		}
		x = next
	}
}

// changed reports whether the side at head changed a document whose origin there is o: o is a
// write the other side does not have. belowOther is other's AncestorTest - shared across the
// documents of one merge, so their checks cost one walk of other's history, not one each.
func changed(belowOther func(codec.Hash) bool, o, other codec.Hash) bool {
	if o == (codec.Hash{}) {
		return false
	}
	return o != other && !belowOther(o)
}

// forkWritten reports whether id exists on either head's history - written or written and since
// deleted. Either way the merge leaves it alone.
func forkWritten(vi valueIndex, localHead, incomingHead codec.Hash, id codec.UUID) (bool, error) {
	for _, head := range []codec.Hash{localHead, incomingHead} {
		v, err := vi.valueAt(head, id)
		if err != nil {
			return false, err
		}
		if v.writer != (codec.Hash{}) {
			return true, nil
		}
	}
	return false, nil
}

// divergedDoc is one document the two sides hold differently.
type divergedDoc struct {
	id                    codec.UUID
	local, remote         *string
	localValue            []byte
	remoteValue           []byte
	localOrig, remoteOrig codec.Hash
	localChanged          bool
	remoteChanged         bool
	// base is the value at the canonical common ancestor, filled only for conflicting documents.
	base *string
	// baseHeld, under ChainVersionMergeBases, is why the virtual base could not be built.
	baseHeld string
}

func resolveDivergedLocked(
	d *dag.InMemoryCommitDag,
	store storage.Adapter,
	namespaceID string,
	localHead, incomingHead codec.Hash,
	opts ResolutionOptions,
) (CommitPushOutcome, AdvanceStep, error) {
	ancestor := d.CommonAncestor(localHead, incomingHead)
	unrelated := ancestor == nil
	if unrelated && !opts.Chain.AllowsUnrelated() {
		return CommitPushOutcome{}, AdvanceStep{}, kdberr.NewVersionNotFoundError(
			"no common ancestor between local "+localHead.Hex()+" and incoming "+incomingHead.Hex()+
				" - the histories are unrelated (set allowUnrelated in the namespace's resolution chain to merge them)",
			namespaceID, incomingHead.Hex(),
		)
	}
	// Two heads holding the same documents need no merge of their own - only the canonical join
	// of the history they stand for, which every node builds alike (see joinSameContent).
	if out, step, ok, err := joinSameContent(d, store, namespaceID, localHead, incomingHead); ok || err != nil {
		return out, step, err
	}
	localCommits, err := commitsBetween(d, localHead, incomingHead)
	if err != nil {
		return CommitPushOutcome{}, AdvanceStep{}, err
	}
	remoteCommits, err := commitsBetween(d, incomingHead, localHead)
	if err != nil {
		return CommitPushOutcome{}, AdvanceStep{}, err
	}
	candidates := map[codec.UUID]struct{}{}
	if unrelated {
		// Merging unrelated histories (Phase 11): the base is the empty tree. The two sides'
		// commits reach down to genesis or to a shallow root, so every document either head holds
		// was written by one of those commits - or is in a shallow root's tree, which no commit
		// here carries an operation for.
		for _, cs := range [][]document.Commit{localCommits, remoteCommits} {
			if err := shallowRootDocs(d, store, namespaceID, cs, candidates); err != nil {
				return CommitPushOutcome{}, AdvanceStep{}, err
			}
		}
	}
	for _, cs := range [][]document.Commit{localCommits, remoteCommits} {
		for _, c := range cs {
			for _, op := range c.Operations {
				if id := opDocID(op); id != (codec.UUID{}) {
					candidates[id] = struct{}{}
				}
			}
		}
	}
	ids := make([]codec.UUID, 0, len(candidates))
	for id := range candidates {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })

	vi := valueIndex{d: d, store: store, ns: namespaceID}
	vL, err := vi.valuesAt(localHead, ids)
	if err != nil {
		return CommitPushOutcome{}, AdvanceStep{}, err
	}
	vR, err := vi.valuesAt(incomingHead, ids)
	if err != nil {
		return CommitPushOutcome{}, AdvanceStep{}, err
	}

	merged := map[codec.UUID]*string{}
	// mergedValue is the value each differing document is merged to, beside its body in merged.
	mergedValue := map[codec.UUID][]byte{}
	var forks []ForkDoc
	var provisional []codec.UUID
	var differing, conflicting []divergedDoc
	belowIncoming, belowLocal := d.AncestorTest(incomingHead), d.AncestorTest(localHead)
	for _, id := range ids {
		l, r := vL[id], vR[id]
		if sameDoc(l, r) {
			continue
		}
		oL, err := vi.origin(localHead, id)
		if err != nil {
			return CommitPushOutcome{}, AdvanceStep{}, err
		}
		oR, err := vi.origin(incomingHead, id)
		if err != nil {
			return CommitPushOutcome{}, AdvanceStep{}, err
		}
		dd := divergedDoc{
			id: id, local: l.body, remote: r.body, localValue: l.value, remoteValue: r.value, localOrig: oL, remoteOrig: oR,
			localChanged: changed(belowIncoming, oL, incomingHead), remoteChanged: changed(belowLocal, oR, localHead),
		}
		differing = append(differing, dd)
		switch {
		case dd.localChanged && !dd.remoteChanged:
			merged[id], mergedValue[id] = dd.local, dd.localValue
		case dd.remoteChanged && !dd.localChanged:
			merged[id], mergedValue[id] = dd.remote, dd.remoteValue
		default:
			// Both changed it - or neither did and they still differ, which only a criss-cross
			// of earlier conflicting resolutions produces. Either way it is a real conflict.
			conflicting = append(conflicting, dd)
		}
	}

	if len(conflicting) > 0 {
		if opts.Chain != nil || opts.Resolver != nil {
			// The base comes from the ancestor found in canonical parent order: CommonAncestor
			// walks from its second argument, so with several nearest ancestors (a criss-cross)
			// the local/incoming order would let two nodes pick different bases.
			p0, p1 := mergeCommitParents(localHead, incomingHead)
			cids := make([]codec.UUID, len(conflicting))
			for i, dd := range conflicting {
				cids[i] = dd.id
			}
			if opts.Chain.mergeBases() {
				// Version 2: every nearest common ancestor, merged into one virtual base when there
				// are several (#130, F1).
				vb := &virtualBase{d: d, vi: vi, opts: opts, held: map[codec.UUID]string{}}
				bv, err := vb.values(d.MergeBases([]codec.Hash{p0}, []codec.Hash{p1}), cids, 0)
				if err != nil {
					return CommitPushOutcome{}, AdvanceStep{}, err
				}
				for i := range conflicting {
					conflicting[i].base = bv[conflicting[i].id].body
					conflicting[i].baseHeld = vb.held[conflicting[i].id]
				}
			} else if anc := d.CommonAncestor(p0, p1); anc != nil {
				bv, err := vi.valuesAt(*anc, cids)
				if err != nil {
					return CommitPushOutcome{}, AdvanceStep{}, err
				}
				for i := range conflicting {
					conflicting[i].base = bv[conflicting[i].id].body
				}
			}
		}
		r := resolveConflicting(d, vi, localHead, incomingHead, conflicting, opts)
		if r.report != nil {
			return CommitPushOutcome{Kind: OutcomeConflict, Report: r.report, Details: r.details}, AdvanceStep{}, nil
		}
		for _, dd := range conflicting {
			if st, ok := r.out[dd.id]; ok {
				if st.ValueSet {
					mergedValue[dd.id] = st.Value
				} else {
					mergedValue[dd.id] = conflictValue(d, dd, st.Body)
				}
			}
		}
		for id, st := range r.out {
			merged[id] = st.Body
			if st.Fork != nil {
				forks = append(forks, *st.Fork)
			}
		}
		provisional = r.provisional
	}

	storageWrites := map[codec.UUID]document.Op{}
	commitOps := map[codec.UUID]document.Op{}
	for _, dd := range differing {
		m, mv := merged[dd.id], mergedValue[dd.id]
		if m == nil {
			mv = nil
		}
		commitOps[dd.id] = docOp(dd.id, m, mv)
		if !sameDoc(docVal{body: m, value: mv}, docVal{body: dd.local, value: dd.localValue}) {
			storageWrites[dd.id] = docOp(dd.id, m, mv)
		}
	}
	for _, f := range forks {
		// Only ever written once. Two heads that already hold the fork are being merged again -
		// a criss-cross, or a later divergence over the same document - and writing it a second
		// time would put the original losing content back over whatever has happened to the fork
		// since: an edit, or a deletion. Both nodes hold both heads, so both skip alike.
		written, err := forkWritten(vi, localHead, incomingHead, f.ID)
		if err != nil {
			return CommitPushOutcome{}, AdvanceStep{}, err
		}
		if written {
			continue
		}
		op := docOp(f.ID, &f.Body, f.Value)
		storageWrites[f.ID], commitOps[f.ID] = op, op
	}
	// An unrelated merge has no base commit; the zero hash says so, the same on every node.
	var base codec.Hash
	if ancestor != nil {
		base = *ancestor
	}
	mergeCommit, err := mergeNonConflicting(d, store, namespaceID, localHead, incomingHead, base, storageWrites, commitOps, mergeMessageFor(provisional))
	if err != nil {
		return CommitPushOutcome{}, AdvanceStep{}, err
	}
	applied := make([]document.Op, 0, len(storageWrites))
	for _, id := range sortedDocIDs(storageWrites) {
		applied = append(applied, storageWrites[id])
	}
	step := AdvanceStep{Commits: append(adoptable(d, remoteCommits), mergeCommit), Applied: applied}
	return CommitPushOutcome{Kind: OutcomeMerged, MergeCommit: &mergeCommit}, step, nil
}

// shallowRootDocs adds to into every document in the trees of the shallow roots among commits.
func shallowRootDocs(d *dag.InMemoryCommitDag, store storage.Adapter, ns string, commits []document.Commit, into map[codec.UUID]struct{}) error {
	for _, c := range commits {
		if !d.IsShallow(c.Hash) {
			continue
		}
		walker, ok := store.(storage.TreeWalker)
		if !ok {
			return fmt.Errorf("peer sync: merging unrelated histories needs storage that walks trees")
		}
		if err := walker.WalkTree(ns, c.DocumentTreeHash, func(id codec.UUID, _ codec.Hash) bool {
			into[id] = struct{}{}
			return true
		}); err != nil {
			return fmt.Errorf("peer sync: merging unrelated histories: shallow root %s: %w", c.Hash.Hex(), err)
		}
	}
	return nil
}

// resolution is what resolveConflicting made of a merge's conflicting documents: either the
// merged values (out, with provisional naming those an authority may still overrule), or a
// report of the documents left undecided with a detail for each.
type resolution struct {
	out         map[codec.UUID]Settlement
	provisional []codec.UUID
	report      *kdberr.ConflictReport
	details     []ConflictDetail
}

// ConflictDetail is what a resolver needs about one undecided document beyond its two values:
// the value they both started from and which writes produced each side.
type ConflictDetail struct {
	DocumentID string  `json:"documentId"`
	Base       *string `json:"base,omitempty"`
	// Reason is set when a rule could not run at all rather than leaving the conflict undecided -
	// a stored procedure that threw, timed out, or is not on this node. It is something to fix,
	// not something to decide, so it is said rather than left for an operator to infer.
	Reason         string                     `json:"reason,omitempty"`
	LocalOrigin    transaction.ConflictOrigin `json:"localOrigin"`
	IncomingOrigin transaction.ConflictOrigin `json:"incomingOrigin"`
	// IncomingValue, on a provisional decision, is the document value of the side the merge
	// displaced (nil for none): taking that side, or forking it, gives it its value back. The kept
	// side's value is the one the document holds.
	IncomingValue []byte `json:"incomingValue,omitempty"`
}

// resolveConflicting decides each genuinely conflicting document per the resolution options,
// or reports the ones left undecided. Each document goes to the first of these that decides it:
// an explicit choice (Choose), the namespace's chain, then the policy. Every rule is symmetric in
// the two sides, so both nodes reach the same answer.
func resolveConflicting(d *dag.InMemoryCommitDag, vi valueIndex, localHead, incomingHead codec.Hash, docs []divergedDoc, opts ResolutionOptions) resolution {
	out := map[codec.UUID]Settlement{}
	var provisional []codec.UUID
	pending := docs
	if opts.Choose != nil {
		var rest []divergedDoc
		for _, dd := range pending {
			if st, ok := opts.Choose(dd.id, docOp(dd.id, dd.local, dd.localValue), docOp(dd.id, dd.remote, dd.remoteValue)); ok {
				out[dd.id] = st
			} else {
				rest = append(rest, dd)
			}
		}
		pending = rest
	}
	p0, _ := mergeCommitParents(localHead, incomingHead)
	localFirst := p0 == localHead
	var queued []divergedDoc
	reasons := map[codec.UUID]string{}
	if opts.Chain != nil && len(pending) > 0 {
		var rest []divergedDoc
		for _, dd := range pending {
			s := canonicalSides(dd, localFirst)
			if opts.Chain.mergeBases() {
				s.heads = [2]codec.Hash{localHead, incomingHead}
				if !localFirst {
					s.heads[0], s.heads[1] = s.heads[1], s.heads[0]
				}
				memo := map[fieldKey]codec.Hash{}
				id, heads := dd.id, s.heads
				s.fieldOrigin = func(side int, field string) (codec.Hash, error) {
					return vi.fieldOrigin(heads[side], id, field, memo)
				}
				s.baseHeld = dd.baseHeld
			}
			o := opts.Chain.resolve(d, dd.id, s, opts)
			switch {
			case o.decided:
				out[dd.id] = Settlement{Body: o.winner, Value: o.value, ValueSet: o.valueSet, Fork: o.fork}
				if o.provisional {
					provisional = append(provisional, dd.id)
				}
			case o.held:
				reasons[dd.id] = o.reason
				queued = append(queued, dd)
			case o.queued:
				queued = append(queued, dd)
			default:
				rest = append(rest, dd)
			}
		}
		pending = rest
	}
	if len(pending) > 0 {
		switch opts.Policy {
		case transaction.ConflictPolicyLastWrite:
			// The later origin wins - the write that actually happened later, not whichever side
			// is being applied. Commits are stamped after their parents, so a write made after
			// seeing another counts as later whatever the clocks say. Ties break on the origin's
			// hash.
			for _, dd := range pending {
				if originLater(d, dd.localOrig, dd.remoteOrig) {
					out[dd.id] = Settlement{Body: dd.local}
				} else {
					out[dd.id] = Settlement{Body: dd.remote}
				}
			}
			pending = nil
		case transaction.ConflictPolicyCustom:
			if opts.Resolver != nil {
				decided := map[codec.UUID]*string{}
				ok := true
				for _, dd := range pending {
					// Canonical order: Existing is the merge's first parent's side.
					s := canonicalSides(dd, localFirst)
					existingOp, incomingOp := bodyOp(dd.id, s.body[0]), bodyOp(dd.id, s.body[1])
					conflict := transaction.DocumentConflict{
						DocID:          dd.id,
						OperationType:  classifyConflictOp(existingOp, incomingOp),
						ExistingDoc:    documentFromOp(dd.id, existingOp),
						IncomingDoc:    documentFromOp(dd.id, incomingOp),
						ExistingOrigin: conflictOrigin(d, s.origin[0]),
						IncomingOrigin: conflictOrigin(d, s.origin[1]),
					}
					if dd.base != nil {
						conflict.BaseDoc = &document.Document{ID: dd.id, JSON: *dd.base}
					}
					res, err := opts.Resolver.Resolve(conflict)
					if err != nil || res == nil {
						ok = false
						break
					}
					b := res.JSON
					decided[dd.id] = &b
				}
				if ok {
					for id, b := range decided {
						out[id] = Settlement{Body: b}
					}
					pending = nil
				}
			}
		}
	}
	reported := append(queued, pending...)
	if len(reported) == 0 {
		sort.Slice(provisional, func(i, j int) bool { return provisional[i].String() < provisional[j].String() })
		return resolution{out: out, provisional: provisional}
	}
	sort.Slice(reported, func(i, j int) bool { return reported[i].id.String() < reported[j].id.String() })
	items := make([]kdberr.ConflictItem, 0, len(reported))
	details := make([]ConflictDetail, 0, len(reported))
	for _, dd := range reported {
		items = append(items, kdberr.ConflictItem{
			DocumentID:    dd.id.String(),
			OperationType: classifyConflictOp(bodyOp(dd.id, dd.local), bodyOp(dd.id, dd.remote)),
			LocalDoc:      dd.local,
			IncomingDoc:   dd.remote,
		})
		details = append(details, ConflictDetail{
			DocumentID: dd.id.String(), Base: dd.base, Reason: reasons[dd.id],
			LocalOrigin: conflictOrigin(d, dd.localOrig), IncomingOrigin: conflictOrigin(d, dd.remoteOrig),
		})
	}
	return resolution{
		report: &kdberr.ConflictReport{
			TransactionID: incomingHead.Hex(), BaseHash: localHead.Hex(), TargetHash: incomingHead.Hex(), Conflicts: items,
		},
		details: details,
	}
}

// canonicalSides orders a conflicting document's sides by the merge's parents: side 0 is the
// first parent's.
func canonicalSides(dd divergedDoc, localFirst bool) conflictSides {
	s := conflictSides{body: [2]*string{dd.local, dd.remote}, value: [2][]byte{dd.localValue, dd.remoteValue}, origin: [2]codec.Hash{dd.localOrig, dd.remoteOrig}, base: dd.base}
	if !localFirst {
		s.body[0], s.body[1] = s.body[1], s.body[0]
		s.value[0], s.value[1] = s.value[1], s.value[0]
		s.origin[0], s.origin[1] = s.origin[1], s.origin[0]
	}
	return s
}

// conflictOrigin describes the write o for a resolver.
func conflictOrigin(d *dag.InMemoryCommitDag, o codec.Hash) transaction.ConflictOrigin {
	c, ok := d.GetCommit(o)
	if !ok {
		return transaction.ConflictOrigin{}
	}
	return transaction.ConflictOrigin{NodeID: c.AuthorNodeID, Commit: o, TimestampMicros: c.Timestamp.EpochMicros()}
}

// originLater reports whether origin a is later than b: by commit timestamp, then by hash. A
// document never written (zero origin) is earliest.
func originLater(d *dag.InMemoryCommitDag, a, b codec.Hash) bool {
	ts := func(h codec.Hash) int64 {
		if c, ok := d.GetCommit(h); ok {
			return c.Timestamp.EpochMicros()
		}
		return -1
	}
	ta, tb := ts(a), ts(b)
	if ta != tb {
		return ta > tb
	}
	return a.Hex() > b.Hex()
}
