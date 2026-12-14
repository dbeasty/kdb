package dag

import (
	"container/list"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	kdberr "github.com/limidus/kdb/go/kdb/error"
)

const mainBranch = "main"

// cacheLinePadBytes pads the published head snapshot pointer out to its own cache line.
// 128 rather than 64: Apple silicon's L2 line and Intel's adjacent-line prefetcher both make
// 64 too small to reliably isolate a line, and the cost is 120 bytes per namespace.
const cacheLinePadBytes = 128 - 8

// headSnapshot is an immutable view of the default branch's tip: the head hash and the
// commit it names. publishHeadLocked builds one and stores it whole; nothing mutates a
// snapshot after it is published, so a reader may hold one for as long as it likes and
// still see a coherent (if momentarily stale) instant. Go's GC is the reclamation
// mechanism here - the part an RCU implementation in a non-managed language has to build
// by hand as epochs or hazard pointers.
type headSnapshot struct {
	// hasBranch is false only when the default branch is missing, which the readers below
	// surface as a consistency error rather than a zero hash.
	hasBranch bool
	hash      codec.Hash
	// hasCommit is false when the head names a commit that is not resident - an archived
	// stub, or a head pointed at a stub by SetHead.
	hasCommit bool
	commit    document.Commit
}

// Each resident commit carries, beside the commit itself, a generation number (see nodeStore for
// how it is held).
//
// generation is the length of the longest path from this commit back to a
// root, one more than the highest of its parents' - git's commit-graph
// generation number, and used the same way: an ancestry walk looking for a
// commit of generation g may stop descending any branch that has already
// dropped below g, because nothing below it can be that commit. Zero means
// "not computed", which is what every node carries while
// GraphSettings.AncestryPruning is off, and is why the pruned walks check
// the setting rather than checking for a zero generation - a real root
// commit's generation is 1, so zero is unambiguous, but only if nothing
// treats it as a number.
// InMemoryCommitDag is an in-memory commit DAG for one namespace.
type InMemoryCommitDag struct {
	NamespaceID string

	// head is the read path's fast lane. Every point read resolves the current head and
	// then that head's commit; taking mu for both meant four atomic read-modify-writes on
	// sync.RWMutex's single shared readerCount word per read, which does not scale with
	// core count - a CPU profile of 1024 concurrent readers on 16 cores put 40% of all
	// samples in sync/atomic.(*Int32).Add and measured aggregate read throughput *below* a
	// single-threaded loop doing the same work (docs/benchmarks/workload-matrix.md,
	// Finding 2). Reading through this pointer instead is one atomic load and no writes to
	// shared memory at all, so the line stays Shared in every core's cache rather than
	// being invalidated on each read.
	//
	// INVARIANT: every mutation of d.branches or d.commits must call publishHeadLocked
	// before releasing mu. The two locked cores (putCommitLocked, appendCommitLocked) and
	// each direct mutator below do; a new mutator must too, or readers will serve a stale
	// head indefinitely.
	head atomic.Pointer[headSnapshot]
	// Keep head off mu's cache line. Readers load head continuously while writers dirty mu
	// and the maps that follow it; sharing a line would reintroduce exactly the
	// invalidation traffic this is here to remove.
	_ [cacheLinePadBytes]byte

	mu sync.RWMutex
	// lastPayload is the canonical payload of the commit appendCommitLocked built last, kept for
	// the caller that logs it (TakeCommitPayload) so the commit is encoded once, not twice.
	// Guarded by payloadMu, not mu, so taking it never waits on readers.
	payloadMu   sync.Mutex
	lastPayload retainedPayload
	// nodes holds every resident commit together with the small amount of
	// graph metadata that is not part of the commit itself. It is a map of
	// structs rather than a map of commits plus a parallel map of
	// metadata: a second map keyed by codec.Hash costs roughly 50 bytes
	// per commit in buckets and key copies, against 8 for widening the
	// value that is already here, and the two could drift.
	nodes nodeStore
	// treeIndex answers "which commit produced this tree". Nil until the
	// first CommitForTree call builds it, and maintained from then on - see
	// CommitForTree for why it is not maintained from the start.
	treeIndex map[codec.Hash]codec.Hash
	stubs     map[codec.Hash]document.CommitStub
	// shallow holds commits admitted without their parents - the root of a history installed
	// from a peer's snapshot. Traversal treats their parents as absent, exactly like a stub's.
	shallow map[codec.Hash]struct{}
	// trees is this DAG's own tree store, used only when no external one
	// has been installed - see SetTreeStore. In the assembled engine there
	// is always an external one and this map stays empty.
	trees map[codec.Hash]document.DocumentTree
	// treeStore, when set, is where trees actually live. The storage engine
	// already keeps every tree it commits; without this the DAG kept a
	// second map holding the *same* values under the *same* keys, so
	// neither could be bounded to any effect - evicting from one freed
	// nothing while the other still referenced the same trie nodes.
	treeStore DocumentTreeStore
	branches  map[string]document.Branch
	tags      map[string]document.Tag
	// txIndex maps a transaction id to the commit it produced, so idempotent-retry detection
	// (GetCommitByTransactionID, used by transaction.Engine's findExistingCommit) is O(1)
	// instead of walking history. See GetCommitByTransactionID's own doc comment for why this
	// exists.
	txIndex map[codec.UUID]codec.Hash
	// pins counts the live readers holding each commit, keyed by hash - the DAG's retention
	// roots for readers, next to branches/tags for writers. Squash and StubCommit refuse to
	// reclaim a pinned commit. See Pin in retention.go for what pins and why.
	pins map[codec.Hash]int
	// ancestryVersion is bumped by every mutation that can change what IsAncestor /
	// AncestorSet answer for an already-known commit: a commit appearing (putCommitLocked) or
	// disappearing (Squash, StubCommit). Readers that memoize ancestry-derived state - see
	// index.eventLog's bucket cache - key their memo on it so they don't have to recompute
	// against a DAG that has not moved.
	ancestryVersion uint64
	// ancestryEpoch is bumped by every mutation that can change the ancestor closure of a commit
	// that was already resident - anything except a strict append, which adds a commit whose
	// parents are all resident and so leaves every existing closure untouched. A reader that has
	// advanced a derived structure commit by commit (index.eventLog's head state) can keep
	// advancing it for as long as this is unchanged; ancestryVersion cannot say that, because
	// it moves on every commit.
	ancestryEpoch uint64

	// Commit operation retention. A commit's operations carry the full
	// text of every document it wrote, so holding them for all of history
	// makes resident memory the sum of every version ever written. These
	// bound that; see ops_retention.go, which owns all of them, and
	// SetOperationsLoader for why the bound is only safe with a loader.
	// opsLoader is read on the (cold) load path only, hence atomic rather
	// than mu; every other field here is guarded by mu.
	opsLoader atomic.Pointer[CommitOperationsLoader]

	// attachments caches attachment tables by root (attachments.go). Guarded by mu.
	attachments attachmentCache
	// sawAttachments is set once any commit with an attachment root is stored. Guarded by mu.
	sawAttachments bool
	// payloadLoader reads a commit's logged payload back undecoded (SetPayloadLoader).
	payloadLoader atomic.Pointer[CommitPayloadLoader]
	opsBudget     int64
	opsResident   int64
	opsLRU        *list.List
	opsElem       map[codec.Hash]*list.Element
	opsEvicted    map[codec.Hash]struct{}

	// graph is which of the on-disk commit graph features this namespace
	// is running with. Zero value is the behaviour that predates all of
	// them; see GraphSettings.
	graph GraphSettings
	// genStale records that some commit was admitted before one of its
	// parents, so the generation numbers no longer satisfy
	// generation(parent) < generation(child) and must be rebuilt before
	// anything prunes with them. See storeCommitLocked.
	genStale bool
	// genStaleSegments says the next recompute must include the graph segments too: history
	// arrived below commits already written to one (a deepen, an unshallow, a parent stored after
	// a flushed child), so their generations were derived without it. Rare, and O(history) when
	// it happens; see recomputeGenerationsLocked.
	genStaleSegments bool
	// mergeBaseSteps counts the commits the merge-base walks have stepped through (see
	// MergeBaseSteps). Only those walks touch it, and they hold mu exclusively.
	mergeBaseSteps uint64
	// graphDir is where the commit graph's segments live (see graph_attach.go); the mappings
	// themselves are nodes' segment tier. Segment writes run without holding mu: graphFlushMu
	// serializes flushes (resident tier -> segment) and graphMergeMu merges (segments -> segment),
	// so a long merge never holds a flush up.
	graphDir      string
	graphReadOnly bool
	graphNextSeq  uint64
	graphFlushMu  sync.Mutex
	graphMergeMu  sync.Mutex
	// graphFiles guards graphPinned and graphDeferred, and every rename or removal of a segment
	// file. Taken after mu, never before. graphPinned is the segments the checkpoint on disk (or
	// one being written) references, and graphDeferred the superseded ones waiting for a
	// checkpoint that no longer does. See graph_checkpoint.go.
	graphFiles    sync.Mutex
	graphPinned   map[uint64]bool
	graphDeferred []deferredSegment
	// Size-triggered writes (graph_attach.go), guarded by mu. graphAuto is on once the embedding
	// runtime has opened the graph (StartGraphAutoFlush); the flusher and compactor are on-demand
	// goroutines, at most one of each, that exit when there is nothing to do.
	graphAuto       bool
	graphFlushing   bool
	graphMerging    bool
	graphFlushFloor int       // the resident commits the last flush left behind
	graphLimit      int       // SetResidentCommitLimit; 0 when nothing has set one
	graphRetryAt    time.Time // after a failed background write, not before this
	graphStop       atomic.Bool
	graphWork       sync.WaitGroup
	// graphWritten counts segment records ever written - flushes, merges and rewrites - so the
	// write amplification of the policy can be read off (GraphFileStats).
	graphWritten atomic.Int64

	// provisional holds commits appended as one part of a cross-namespace group that has not
	// been durably decided yet; provisionalGen counts every such append. See provisional.go.
	provisional    map[codec.Hash]struct{}
	provisionalGen uint64

	// unlogged holds commits received from a peer that are not in the delta log - see
	// unlogged.go. Lazily created.
	unlogged map[codec.Hash]struct{}

	// awaitingLog holds commits published here and not yet queued on the delta log, when there is
	// one (settleLog, guarded by mu) - see awaiting_log.go. awaitingMu is taken after mu, never
	// before, and alone by the writer that queues a commit.
	settleLog   func() error
	awaitingMu  sync.Mutex
	awaitingLog map[codec.Hash]struct{}
}

// publishHeadLocked recomputes the head snapshot from the maps and publishes it. Must be
// called with mu held exclusively, on every path that changes d.branches or d.commits.
//
// It recomputes from scratch rather than patching the previous snapshot: that keeps the
// invariant checkable by inspection at each call site, and mutations are rare next to reads
// (hundreds to tens of thousands per second against millions), so neither the extra map
// lookup nor the one small allocation is worth optimizing away.
func (d *InMemoryCommitDag) publishHeadLocked() {
	snap := &headSnapshot{}
	if b, ok := d.branches[mainBranch]; ok {
		snap.hasBranch = true
		snap.hash = b.HeadHash
		if c, ok := d.commitLocked(b.HeadHash); ok {
			snap.hasCommit = true
			snap.commit = c
		}
	}
	d.head.Store(snap)
}

// HeadCommit returns the default branch's head hash together with the commit it names, both
// taken from a single atomic snapshot load. Unlike Head followed by GetCommit, the two are
// guaranteed to describe the same instant, and the pair costs one atomic load instead of
// four atomic read-modify-writes on a contended word - this is the lane every point read
// takes (see KdbServerRuntime.GetDocument).
//
// The bool reports whether the head's commit is resident; false means the head names an
// archived stub. The error reports a missing default branch.
func (d *InMemoryCommitDag) HeadCommit() (codec.Hash, document.Commit, bool, error) {
	if s := d.head.Load(); s != nil {
		if !s.hasBranch {
			return codec.Hash{}, document.Commit{}, false,
				NewConsistencyError("missing default branch", d.NamespaceID, nil)
		}
		return s.hash, s.commit, s.hasCommit, nil
	}
	// No snapshot published: a zero-value InMemoryCommitDag that never went through
	// NewInMemoryCommitDag. Answer from the maps rather than reporting nonsense.
	d.mu.RLock()
	defer d.mu.RUnlock()
	b, ok := d.branches[mainBranch]
	if !ok {
		return codec.Hash{}, document.Commit{}, false,
			NewConsistencyError("missing default branch", d.NamespaceID, nil)
	}
	c, hasCommit := d.commitLocked(b.HeadHash)
	return b.HeadHash, c, hasCommit, nil
}

// AncestryVersion returns a counter that changes whenever the commit graph changes shape.
// Callers may cache anything derived from ancestry for as long as this value is unchanged.
func (d *InMemoryCommitDag) AncestryVersion() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.ancestryVersion
}

// AncestryEpoch returns a counter that changes whenever a commit that was already resident may
// have gained or lost ancestors - see the field's comment. A strict append does not move it.
func (d *InMemoryCommitDag) AncestryEpoch() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.ancestryEpoch
}

// NewInMemoryCommitDag creates a DAG with genesis commit and main branch.
func NewInMemoryCommitDag(namespaceID string) (*InMemoryCommitDag, error) {
	d := &InMemoryCommitDag{
		NamespaceID: namespaceID,
		nodes:       newNodeStore(),
		stubs:       make(map[codec.Hash]document.CommitStub),
		shallow:     make(map[codec.Hash]struct{}),
		trees:       make(map[codec.Hash]document.DocumentTree),
		branches:    make(map[string]document.Branch),
		tags:        make(map[string]document.Tag),
		txIndex:     make(map[codec.UUID]codec.Hash),
		pins:        make(map[codec.Hash]int),
	}
	empty := document.EmptyDocumentTree()
	d.trees[empty.TreeHash] = empty

	genesisTx, _ := codec.UUIDFromString("00000000-0000-4000-8000-000000000001")
	genesisAuthor, _ := codec.UUIDFromString("00000000-0000-4000-8000-000000000002")
	genesisTs := codec.Timestamp{}
	genesis, err := document.BuildCommit(
		nil, namespaceID, genesisTx, genesisTs, genesisAuthor,
		nil, empty.TreeHash, nil, "genesis",
	)
	if err != nil {
		return nil, err
	}
	d.storeCommitLocked(genesis)
	d.txIndex[genesis.TransactionID] = genesis.Hash
	now := codec.TimestampNow()
	d.branches[mainBranch] = document.Branch{
		Name: mainBranch, NamespaceID: namespaceID,
		HeadHash: genesis.Hash, CreatedAt: now, UpdatedAt: now,
	}
	// d is not shared yet, but publish through the same helper so there is exactly one
	// place that builds a snapshot.
	d.publishHeadLocked()
	return d, nil
}

// LookupHashPrefix returns hashes whose hex starts with prefix (lowercase).
//
// Scans the graph. It used to read a sorted []string of every commit's hex
// maintained alongside the commits themselves, which cost about 96 bytes
// per commit to hold and, because each insert placed its entry with a
// copy, made building a graph of n commits O(n²). The sort bought nothing
// even so: this scanned that slice linearly rather than searching it. A
// prefix lookup is a human typing a short hash at a CLI, so it can afford
// to walk what is already here.
func (d *InMemoryCommitDag) LookupHashPrefix(hexPrefixLower string) []codec.Hash {
	d.mu.RLock()
	defer d.mu.RUnlock()
	p := strings.ToLower(hexPrefixLower)
	var out []codec.Hash
	d.nodes.forEach(func(h codec.Hash) {
		if strings.HasPrefix(h.Hex(), p) {
			out = append(out, h)
		}
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Hex() < out[j].Hex() })
	return out
}

func (d *InMemoryCommitDag) GetCommit(hash codec.Hash) (document.Commit, bool) {
	// Fast path: "the commit at the current head" is the lookup every point read performs,
	// and the published snapshot already holds it - no lock, no map, no rehash. Any other
	// hash (history walks, ancestry, sync) falls through to the map, which is the rare case
	// on the read path. Callers wanting head and commit together should prefer HeadCommit,
	// which also guarantees the two agree.
	if s := d.head.Load(); s != nil && s.hasCommit && s.hash == hash {
		return s.commit, true
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.commitLocked(hash)
}

func (d *InMemoryCommitDag) GetCommitOrThrow(hash codec.Hash) (document.Commit, error) {
	d.mu.RLock()
	stub, isStub := d.stubs[hash]
	c, ok := d.commitLocked(hash)
	evicted := d.opsEvictedFor(hash)
	d.mu.RUnlock()
	if isStub {
		return document.Commit{}, kdberr.NewIceStorageError(
			"commit archived", d.NamespaceID, hash.Hex(), stub.ArchiveLocation,
		)
	}
	if !ok {
		return document.Commit{}, kdberr.NewVersionNotFoundError(
			"commit not found", d.NamespaceID, hash.Hex(),
		)
	}
	if !evicted {
		return c, nil
	}
	// Operations were evicted under the retention budget. This method has
	// an error return, so unlike GetCommit it can load them back and say so
	// if that fails - which is why every caller that reads Operations off a
	// commit should come through here (or WalkWithOperations).
	return d.hydrate(c)
}

func (d *InMemoryCommitDag) GetStub(hash codec.Hash) (document.CommitStub, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s, ok := d.stubs[hash]
	return s, ok
}

func (d *InMemoryCommitDag) HasCommit(hash codec.Hash) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.isResidentLocked(hash)
}

func (d *InMemoryCommitDag) HasStub(hash codec.Hash) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.stubs[hash]
	return ok
}

// PutCommit stores a commit (idempotent if hash already present).
func (d *InMemoryCommitDag) PutCommit(commit document.Commit, requireParents bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	// verifyHash: a commit arriving through the public PutCommit came from
	// somewhere else (delta replay, a peer sync push), so its claimed hash is
	// not to be trusted.
	return d.putCommitLocked(commit, requireParents, true)
}

func (d *InMemoryCommitDag) putCommitLocked(commit document.Commit, requireParents, verifyHash bool) error {
	if d.isResidentLocked(commit.Hash) {
		return nil
	}
	// Re-deriving the hash means encoding the whole commit payload and running
	// SHA-256 over it again. Worth it for a commit from an untrusted source;
	// pure waste for one document.BuildCommit produced from these exact fields
	// microseconds earlier, which is the per-write hot path (appendCommitLocked).
	if verifyHash {
		recomputed, err := document.ComputeCommitHash(commit)
		if err != nil {
			return err
		}
		if recomputed != commit.Hash {
			return NewConsistencyError("commit hash mismatch", d.NamespaceID, &commit.Hash)
		}
	}
	if requireParents && len(commit.ParentHashes) > 0 {
		for _, p := range commit.ParentHashes {
			if !d.isResidentLocked(p) {
				if _, ok2 := d.stubs[p]; !ok2 {
					return NewConsistencyError("missing parent "+p.Hex(), d.NamespaceID, &commit.Hash)
				}
			}
		}
	}
	d.storeCommitLocked(commit)
	if d.treeIndex != nil {
		// Only once something has asked. First writer wins: several commits
		// can name the same tree and any of them reconstructs it.
		if _, seen := d.treeIndex[commit.DocumentTreeHash]; !seen {
			d.treeIndex[commit.DocumentTreeHash] = commit.Hash
		}
	}
	d.trackOpsLocked(commit)
	d.ancestryVersion++
	if !requireParents {
		d.ancestryEpoch++
	}
	// Only the first commit for a given transaction id is indexed - a caller retrying the same
	// transaction always expects to find that original result, not a later, unrelated commit
	// that happens to reuse the id (which should never legitimately happen, since ids are random
	// UUIDs minted fresh per transaction attempt, but "first wins" is the safer tie-break if it
	// ever did).
	if _, exists := d.txIndexLookupLocked(commit.TransactionID); !exists {
		d.txIndex[commit.TransactionID] = commit.Hash
	}
	// A commit arriving here can be the one the head already names (delta replay onto a
	// head pointed at a not-yet-resident hash), so the snapshot has to be rebuilt. Any other
	// commit leaves it as it was - the branches did not move, and the head's operations are
	// pinned against the eviction trackOpsLocked ran - so it is not rebuilt for each of the
	// commits a catch-up stores ahead of moving the head.
	if s := d.head.Load(); s == nil || s.hash == commit.Hash {
		d.publishHeadLocked()
	}
	return nil
}

// GetCommitByTransactionID returns the commit produced by transaction id, if any - an O(1)
// lookup used by transaction.Engine's idempotent-retry detection (a caller resubmitting the same
// transaction after e.g. a network timeout should see the original result, not create a
// duplicate). Before this existed, that check walked up to 8192 commits of history on every
// single Commit/Replay call regardless of whether a retry was actually happening, which measured
// as the dominant cost (~88% of all allocation in a profiled run) behind kdb-service getting
// OOM-killed under sustained write load once a namespace's commit history grew past a few
// thousand entries - see docs/benchmarks/lightsail-sim/README.md.
func (d *InMemoryCommitDag) GetCommitByTransactionID(txID codec.UUID) (document.Commit, bool) {
	d.mu.RLock()
	hash, ok := d.txIndexLookupLocked(txID)
	d.mu.RUnlock()
	if !ok {
		return document.Commit{}, false
	}
	return d.GetCommit(hash)
}

// txIndexLookupLocked resolves a transaction id through the resident index, then the graph
// file's - which holds the entries an attach moved out of txIndex. A file entry counts only while
// the commit it names is still in the DAG. Must hold mu.
func (d *InMemoryCommitDag) txIndexLookupLocked(txID codec.UUID) (codec.Hash, bool) {
	if h, ok := d.txIndex[txID]; ok {
		return h, true
	}
	if h, ok := d.segmentTxLocked(txID); ok && d.nodes.has(h) {
		return h, true
	}
	return codec.Hash{}, false
}

// StubCommit archives a commit in place.
func (d *InMemoryCommitDag) StubCommit(hash codec.Hash, archiveLocation string) (document.CommitStub, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isResidentLocked(hash) {
		return document.CommitStub{}, NewConsistencyError("cannot stub unknown commit", d.NamespaceID, &hash)
	}
	// Archiving is a reclamation like squashing: a stub satisfies requireCommitPresentLocked but
	// not GetCommitOrThrow, so a reader pinned here would start failing. Same refusal.
	if err := d.assertUnpinnedLocked(hash, "archive requested"); err != nil {
		return document.CommitStub{}, err
	}
	d.nodes.delete(hash)
	delete(d.unlogged, hash)
	d.ancestryVersion++
	d.ancestryEpoch++
	stub := document.CommitStub{
		OriginalHash: hash, ArchiveLocation: archiveLocation, StubbedAt: codec.TimestampNow(),
	}
	d.stubs[hash] = stub
	// Archiving the commit the head names flips the snapshot's hasCommit to false.
	d.publishHeadLocked()
	return stub, nil
}

// PutShallowCommit admits c without its parents: the root of a history this node received as a
// snapshot rather than commit by commit. The hash is verified - c is exactly what its peer
// signed - but its parents are never required, and every traversal stops at it as it would at a
// stub. Admitting a commit that is already resident changes nothing.
func (d *InMemoryCommitDag) PutShallowCommit(c document.Commit) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.isResidentLocked(c.Hash) {
		return nil
	}
	if err := d.putCommitLocked(c, false, true); err != nil {
		return err
	}
	d.shallow[c.Hash] = struct{}{}
	d.ancestryVersion++
	d.ancestryEpoch++
	return nil
}

// DropShallowCommit takes back a shallow root admitted by PutShallowCommit, leaving the DAG as
// it was before - the inverse of that call, and the only way a commit admitted without its
// parents leaves memory again.
//
// It exists for one caller: peersync.InstallSnapshot, which admits the snapshot's root and can
// then still fail, either moving main or making the result durable. Without this the orphan
// stayed resident with nothing pointing at it, and since CanInstallSnapshot refuses a namespace
// holding more than the genesis commit, the node could never be bootstrapped again for the life
// of the process - a failed bootstrap stranded it permanently.
//
// Deliberately narrow: this is not a general commit delete. Anything that is not a shallow root
// this DAG can safely take back is refused rather than half-removed -
//
//   - a resident commit that is not a shallow root: only PutShallowCommit's own admissions
//     come back out this way
//   - a pinned commit, or one a branch head or a tag names: the same three retention roots
//     Squash and StubCommit consult, refused the same way
//   - a commit some resident commit lists as a parent: removing it would leave that child
//     with a parent that is neither resident nor stubbed, which is a truncated history rather
//     than an undone one
//
// A hash that is not resident is a no-op, so an undo path may call it without first checking
// whether the admission got that far - PutShallowCommit is idempotent in the same way.
//
// The document tree the commit named is left where it is. Trees are content-addressed and
// shared - several commits name the same one - and in the assembled engine they live in the
// storage engine's own bounded store (see SetTreeStore), which has no delete and evicts on its
// own terms. Nothing reaches the tree through this DAG once the commit is gone.
func (d *InMemoryCommitDag) DropShallowCommit(hash codec.Hash) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	c, resident := d.commitLocked(hash)
	if !resident {
		return nil
	}
	if _, ok := d.shallow[hash]; !ok {
		return NewConsistencyError("cannot drop a commit that is not a shallow root", d.NamespaceID, &hash)
	}
	if err := d.assertUnpinnedLocked(hash, "shallow root being taken back"); err != nil {
		return err
	}
	for _, b := range d.branches {
		if b.HeadHash == hash {
			return NewCompactionSafetyError(
				"shallow root is a branch head", d.NamespaceID, hash, "branch="+b.Name)
		}
	}
	for name, t := range d.tags {
		if t.CommitHash == hash {
			return NewCompactionSafetyError(
				"shallow root is tagged", d.NamespaceID, hash, "tag="+name)
		}
	}
	var childErr error
	d.nodes.forEach(func(h codec.Hash) {
		if childErr != nil || h == hash {
			return
		}
		d.nodes.forEachParent(h, func(p codec.Hash) bool {
			if p == hash {
				childErr = NewCompactionSafetyError(
					"shallow root has a resident child", d.NamespaceID, hash, "child="+h.Hex())
				return false
			}
			return true
		})
	})
	if childErr != nil {
		return childErr
	}
	d.untrackOpsLocked(c)
	d.nodes.delete(hash)
	delete(d.unlogged, hash)
	delete(d.shallow, hash)
	delete(d.provisional, hash)
	// Both indexes are "first writer wins", so an entry is this commit's only if it names it.
	if d.treeIndex != nil && d.treeIndex[c.DocumentTreeHash] == hash {
		delete(d.treeIndex, c.DocumentTreeHash)
	}
	if d.txIndex[c.TransactionID] == hash {
		delete(d.txIndex, c.TransactionID)
	}
	// Generations are not rebuilt, for the reason ensureGenerationsLocked gives about Squash and
	// StubCommit: removal can only leave a generation larger than it needs to be, which prunes
	// less rather than wrongly. This commit has no resident child anyway - that was checked above.
	d.ancestryVersion++
	d.ancestryEpoch++
	// The head cannot name this commit (a branch head is refused above), but republish for the
	// same reason every other mutator does: the invariant is checkable at the call site, not by
	// reasoning about which checks happen to make it unreachable.
	d.publishHeadLocked()
	return nil
}

// MarkShallow records that a resident commit is a shallow root - how a reopened namespace that
// was bootstrapped from a snapshot gets its roots back, since the checkpoint that restores the
// commit does not say which commits were admitted without parents on purpose.
func (d *InMemoryCommitDag) MarkShallow(hash codec.Hash) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isResidentLocked(hash) {
		return
	}
	d.shallow[hash] = struct{}{}
	d.ancestryVersion++
	d.ancestryEpoch++
}

// Unshallow stops treating hash as a shallow root once its history is here: every parent resident
// (or stubbed). Its generation, and every descendant's, was derived without that history, so they
// are recomputed before the next pruned walk.
func (d *InMemoryCommitDag) Unshallow(hash codec.Hash) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.shallow[hash]; !ok {
		return nil
	}
	c, ok := d.commitLocked(hash)
	if !ok {
		return fmt.Errorf("dag: unshallow %s: not resident", hash.Hex())
	}
	if !d.parentsResidentLocked(c) {
		return fmt.Errorf("dag: unshallow %s: its parents are not all here", hash.Hex())
	}
	delete(d.shallow, hash)
	d.genStale = true
	d.genStaleSegments = true // the root or its descendants may be in a segment
	d.ancestryVersion++
	d.ancestryEpoch++
	return nil
}

// InvalidateGenerations makes the next pruned walk recompute every generation first - for callers
// that admitted a commit's ancestors after the commit itself.
func (d *InMemoryCommitDag) InvalidateGenerations() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.genStale = true
	d.genStaleSegments = true
	d.ancestryVersion++
	d.ancestryEpoch++
}

// CommitCount is how many commits this DAG holds, stubs included.
func (d *InMemoryCommitDag) CommitCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.nodes.len() + len(d.stubs)
}

// IsShallow reports whether hash is a shallow root.
func (d *InMemoryCommitDag) IsShallow(hash codec.Hash) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.shallow[hash]
	return ok
}

// ShallowRoots lists every shallow root.
func (d *InMemoryCommitDag) ShallowRoots() []codec.Hash {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]codec.Hash, 0, len(d.shallow))
	for h := range d.shallow {
		out = append(out, h)
	}
	return out
}

// Horizon lists the oldest commits this DAG can send whole: shallow roots, and resident commits
// with a parent that is neither resident nor stubbed - what retention leaves at its floor. A peer
// whose history ends below the horizon cannot catch up commit by commit and needs a snapshot.
func (d *InMemoryCommitDag) Horizon() []codec.Hash {
	d.mu.RLock()
	defer d.mu.RUnlock()
	seen := map[codec.Hash]struct{}{}
	for h := range d.shallow {
		seen[h] = struct{}{}
	}
	stubbed := func(h codec.Hash) bool {
		_, ok := d.stubs[h]
		return ok
	}
	// Only commits that can have a missing parent are visited: walking every commit here cost
	// 2.4 s of a million-document open once the graph lived in segments. See
	// nodeStore.forEachHorizonCandidate.
	d.nodes.forEachHorizonCandidate(stubbed, func(h codec.Hash) {
		d.nodes.forEachParent(h, func(p codec.Hash) bool {
			if d.nodes.has(p) || stubbed(p) {
				return true
			}
			seen[h] = struct{}{}
			return false
		})
	})
	out := make([]codec.Hash, 0, len(seen))
	for h := range seen {
		out = append(out, h)
	}
	return out
}

// PutStub records an archived commit this DAG never held: a peer can name it (its children are
// being sent) but not send it. The stub satisfies those children's parent check exactly as a
// locally archived commit does, and walks stop at it. A no-op when the commit is resident or
// already stubbed - a real commit is never downgraded to a stub by a peer's say-so.
func (d *InMemoryCommitDag) PutStub(stub document.CommitStub) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.isResidentLocked(stub.OriginalHash) {
		return
	}
	if _, ok := d.stubs[stub.OriginalHash]; ok {
		return
	}
	d.stubs[stub.OriginalHash] = stub
	d.ancestryVersion++
	d.ancestryEpoch++
}

func (d *InMemoryCommitDag) GetDocumentTree(treeHash codec.Hash) (document.DocumentTree, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.trees[treeHash]
	return t, ok
}

func (d *InMemoryCommitDag) GetDocumentTreeOrThrow(treeHash codec.Hash) (document.DocumentTree, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.trees[treeHash]
	if !ok {
		return document.DocumentTree{}, kdberr.NewVersionNotFoundError(
			"document tree not found", d.NamespaceID, treeHash.Hex(),
		)
	}
	return t, nil
}

func (d *InMemoryCommitDag) PutDocumentTree(tree document.DocumentTree) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.putTreeLocked(tree)
}

func (d *InMemoryCommitDag) Head() (codec.Hash, error) {
	hash, _, _, err := d.HeadCommit()
	return hash, err
}

func (d *InMemoryCommitDag) SetHead(branchName string, hash codec.Hash) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.branches[branchName]
	if !ok {
		return NewBranchNotFoundError("branch not found", d.NamespaceID, branchName)
	}
	if err := d.requireCommitPresentLocked(hash); err != nil {
		return err
	}
	now := codec.TimestampNow()
	b.HeadHash = hash
	b.UpdatedAt = now
	d.branches[branchName] = b
	d.publishHeadLocked()
	return nil
}

func (d *InMemoryCommitDag) GetBranch(name string) (document.Branch, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	b, ok := d.branches[name]
	return b, ok
}

func (d *InMemoryCommitDag) GetBranchOrThrow(name string) (document.Branch, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	b, ok := d.branches[name]
	if !ok {
		return document.Branch{}, NewBranchNotFoundError("branch not found", d.NamespaceID, name)
	}
	return b, nil
}

func (d *InMemoryCommitDag) ListBranches() []document.Branch {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]document.Branch, 0, len(d.branches))
	for _, b := range d.branches {
		out = append(out, b)
	}
	return out
}

func (d *InMemoryCommitDag) CreateBranch(name string, fromHash codec.Hash) (document.Branch, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.branches[name]; ok {
		return document.Branch{}, NewConsistencyError("branch exists", d.NamespaceID, nil)
	}
	if err := d.requireCommitPresentLocked(fromHash); err != nil {
		return document.Branch{}, err
	}
	now := codec.TimestampNow()
	b := document.Branch{
		Name: name, NamespaceID: d.NamespaceID,
		HeadHash: fromHash, CreatedAt: now, UpdatedAt: now,
	}
	d.branches[name] = b
	// Cannot currently touch mainBranch (it always exists, so this returns "branch exists"
	// first), but publish anyway so the invariant holds by construction rather than by
	// depending on that argument staying true.
	d.publishHeadLocked()
	return b, nil
}

func (d *InMemoryCommitDag) DeleteBranch(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if name == mainBranch {
		return NewBranchNotFoundError("cannot delete default branch", d.NamespaceID, name)
	}
	if _, ok := d.branches[name]; !ok {
		return NewBranchNotFoundError("branch not found", d.NamespaceID, name)
	}
	delete(d.branches, name)
	// Refuses mainBranch above, so this cannot invalidate the snapshot today; published for
	// the same reason as CreateBranch.
	d.publishHeadLocked()
	return nil
}

func (d *InMemoryCommitDag) Walk(from codec.Hash, until *codec.Hash, limit int) []TraversalEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()
	type frontierItem struct {
		hash codec.Hash
		ts   codec.Timestamp
	}
	var frontier []frontierItem
	enqueue := func(h codec.Hash) {
		ts := codec.Timestamp{}
		if c, ok := d.commitLocked(h); ok {
			ts = c.Timestamp
		} else if s, ok := d.stubs[h]; ok {
			ts = s.StubbedAt
		}
		frontier = append(frontier, frontierItem{hash: h, ts: ts})
	}
	enqueue(from)
	visited := make(map[codec.Hash]struct{})
	var out []TraversalEntry
	for len(frontier) > 0 && len(out) < limit {
		best := 0
		for i := 1; i < len(frontier); i++ {
			if frontier[i].ts.EpochMicros() > frontier[best].ts.EpochMicros() {
				best = i
			}
		}
		item := frontier[best]
		frontier = append(frontier[:best], frontier[best+1:]...)
		h := item.hash
		if until != nil && h == *until {
			// Prune this branch only - do NOT abort the whole traversal. On a DAG with merge
			// commits, `until` can surface from the frontier while a sibling branch is still
			// pending; a plain break here silently dropped that entire branch (peer-sync's
			// CommitsToPush/CommitFetch then omitted commits, and a pushed merge commit
			// arrived at the peer before its other parent - "missing parent" rejections
			// observed live in the 3-node e2e scenario).
			visited[h] = struct{}{}
			continue
		}
		if _, ok := visited[h]; ok {
			continue
		}
		visited[h] = struct{}{}
		if stub, ok := d.stubs[h]; ok {
			out = append(out, StubbedEntry{Stub: stub})
			continue
		}
		c, ok := d.commitLocked(h)
		if !ok {
			continue
		}
		out = append(out, FullEntry{Commit: c})
		if _, root := d.shallow[h]; root {
			continue
		}
		for _, p := range c.ParentHashes {
			enqueue(p)
		}
	}
	return out
}

func (d *InMemoryCommitDag) Diff(fromHash, toHash codec.Hash) (CommitDiff, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if fromHash == toHash {
		return CommitDiff{FromHash: fromHash, ToHash: toHash}, nil
	}
	fc, ok := d.commitLocked(fromHash)
	if !ok {
		return CommitDiff{}, kdberr.NewVersionNotFoundError("from commit missing", d.NamespaceID, fromHash.Hex())
	}
	tc, ok := d.commitLocked(toHash)
	if !ok {
		return CommitDiff{}, kdberr.NewVersionNotFoundError("to commit missing", d.NamespaceID, toHash.Hex())
	}
	fromTree, ok := d.getTreeLocked(fc.DocumentTreeHash)
	if !ok {
		return CommitDiff{}, kdberr.NewVersionNotFoundError("from tree missing", d.NamespaceID, fc.DocumentTreeHash.Hex())
	}
	toTree, ok := d.getTreeLocked(tc.DocumentTreeHash)
	if !ok {
		return CommitDiff{}, kdberr.NewVersionNotFoundError("to tree missing", d.NamespaceID, tc.DocumentTreeHash.Hex())
	}
	return DiffTrees(fromHash, toHash, fromTree, toTree), nil
}

// DiffTrees compares two document trees that the caller has already
// resolved.
//
// Split out of Diff because Diff can only see trees that happen to be
// cached: it runs under the DAG's own lock, and resolving a historical
// tree means folding the log or reading tree objects, which re-enters the
// DAG. A caller outside that lock - see embed.DiffCommits - resolves both
// trees through the storage engine and calls this instead, which is the
// only way to diff two arbitrary points in history.
func DiffTrees(fromHash, toHash codec.Hash, fromTree, toTree document.DocumentTree) CommitDiff {
	// MaterializedEntries, not the .Entries field directly: With/Without-derived trees don't
	// eagerly populate it (see DocumentTree's own doc comment) - a diff is the kind of full-scan
	// operation that genuinely needs the flat map, unlike the per-write hot path that used to
	// force this same materialization on every single commit.
	toEntries := toTree.MaterializedEntries()
	fromEntries := fromTree.MaterializedEntries()
	var entries []DiffEntry
	for id, h := range toEntries {
		if oh, ok := fromEntries[id]; !ok {
			entries = append(entries, DiffAdded{DocID: id, ContentHash: h})
		} else if oh != h {
			entries = append(entries, DiffModified{DocID: id, FromContentHash: oh, ToContentHash: h})
		}
	}
	for id, h := range fromEntries {
		if _, ok := toEntries[id]; !ok {
			entries = append(entries, DiffRemoved{DocID: id, ContentHash: h})
		}
	}
	return CommitDiff{FromHash: fromHash, ToHash: toHash, Entries: entries}
}

// AppendCommit appends a commit onto parentHash and advances the default branch to it, but only
// if the branch is still at parentHash - the compare-and-swap this used to lack.
//
// Every caller reaches here the same way: read Head, plan a transaction against it (conflict
// detection, schema validation, staging writes), then append with that head as the parent. None
// of that planning holds the DAG lock, so between the read and this call another writer can
// advance the branch. Advancing unconditionally then meant the loser's commit was stored but
// unreachable from the branch - an acknowledged write that had silently vanished. Refusing with
// a *HeadConflictError instead turns that into something the caller can see and retry against
// the new head. The server serializes writers through its writeGate so this should not fire
// there; it is the guarantee for everyone else (embedded callers, peer sync, direct API use)
// who has no such gate.
//
// Use AppendCommitDetached for the deliberate exception: re-pointing the branch at a commit
// built somewhere other than its current tip.
func (d *InMemoryCommitDag) AppendCommit(
	tx document.Transaction,
	parentHash codec.Hash,
	newDocumentTree document.DocumentTree,
	schemaHash *codec.Hash,
	message string,
) (document.Commit, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.appendCommitLocked(tx, []codec.Hash{parentHash}, newDocumentTree, schemaHash, message, mainBranch, &parentHash)
}

// AppendCommitDetached is AppendCommit without the head compare-and-swap: it appends onto
// parentHash and re-points the default branch there regardless of where the branch currently is.
// This is for the operations that are deliberately non-linear - replaying a transaction onto an
// explicitly named target commit, rewinding a branch onto a rebuilt history - where "the parent
// is not the current head" is the request, not a race. Anything that means "extend the tip"
// wants AppendCommit.
func (d *InMemoryCommitDag) AppendCommitDetached(
	tx document.Transaction,
	parentHash codec.Hash,
	newDocumentTree document.DocumentTree,
	schemaHash *codec.Hash,
	message string,
) (document.Commit, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.appendCommitLocked(tx, []codec.Hash{parentHash}, newDocumentTree, schemaHash, message, mainBranch, nil)
}

// HeadIs reports whether the default branch is currently at hash. A cheap pre-flight for a
// caller about to do expensive planning work against a head it just read: it does not remove
// the need for AppendCommit's compare-and-swap (the branch can still move immediately after
// this returns), it just lets an already-lost writer stop before staging anything.
func (d *InMemoryCommitDag) HeadIs(hash codec.Hash) bool {
	h, err := d.Head()
	return err == nil && h == hash
}

func (d *InMemoryCommitDag) appendCommitLocked(
	tx document.Transaction,
	parents []codec.Hash,
	newDocumentTree document.DocumentTree,
	schemaHash *codec.Hash,
	message string,
	branchToAdvance string,
	expectedHead *codec.Hash,
) (document.Commit, error) {
	for _, p := range parents {
		if err := d.requireCommitPresentLocked(p); err != nil {
			return document.Commit{}, err
		}
	}
	// The compare-and-swap, checked before anything is written: a caller that planned against a
	// head the branch has since moved off gets a conflict, not a silently orphaned commit. nil
	// means the caller is deliberately re-pointing the branch (see AppendCommitDetached).
	if expectedHead != nil {
		current, ok := d.branches[branchToAdvance]
		if !ok {
			return document.Commit{}, NewBranchNotFoundError("branch not found", d.NamespaceID, branchToAdvance)
		}
		if current.HeadHash != *expectedHead {
			return document.Commit{}, NewHeadConflictError(
				d.NamespaceID, branchToAdvance, *expectedHead, current.HeadHash,
			)
		}
	}
	// A merge carries the attachment operations that merge its parents' tables (attachment_merge.go).
	mergeOps, err := d.mergeAttachmentOpsLocked(tx, parents, newDocumentTree)
	if err != nil {
		return document.Commit{}, err
	}
	if len(mergeOps) > 0 {
		tx.Operations = append(append([]document.Op(nil), tx.Operations...), mergeOps...)
	}
	attachRoot, err := d.attachmentRootLocked(tx, parents)
	if err != nil {
		return document.Commit{}, err
	}
	d.putTreeLocked(newDocumentTree)
	commit, payload, err := document.BuildCommitWithPayload(
		parents, d.NamespaceID, tx.ID, d.causalTimestampLocked(tx.Timestamp, parents), tx.AuthorNodeID,
		tx.Operations, newDocumentTree.TreeHash, schemaHash, message, attachRoot,
	)
	if err != nil {
		return document.Commit{}, err
	}
	// BuildCommit derived commit.Hash from these fields just now, so there is
	// nothing an immediate recompute could catch - see putCommitLocked.
	if err := d.putCommitLocked(commit, true, false); err != nil {
		return document.Commit{}, err
	}
	d.markAwaitingLogLocked(commit.Hash)
	d.retainPayload(commit.Hash, payload)
	b, ok := d.branches[branchToAdvance]
	if !ok {
		return document.Commit{}, NewConsistencyError("branch missing", d.NamespaceID, &commit.Hash)
	}
	now := codec.TimestampNow()
	b.HeadHash = commit.Hash
	b.UpdatedAt = now
	d.branches[branchToAdvance] = b
	// The head just moved: republish so readers see the new commit. Covers every caller of
	// this core - AppendCommit, AppendCommitDetached and AppendMergeCommitOnto.
	d.publishHeadLocked()
	return commit, nil
}

// retainedPayload is a commit's canonical payload bytes, by commit hash.
type retainedPayload struct {
	hash  codec.Hash
	bytes []byte
}

// maxRetainedPayload bounds what retainPayload keeps: a commit nobody logs (a memory-only
// namespace) holds its payload until the next append, and that should never be a bulk import.
const maxRetainedPayload = 1 << 20

func (d *InMemoryCommitDag) retainPayload(h codec.Hash, payload []byte) {
	if len(payload) > maxRetainedPayload {
		payload = nil
	}
	d.payloadMu.Lock()
	d.lastPayload = retainedPayload{hash: h, bytes: payload}
	d.payloadMu.Unlock()
}

// TakeCommitPayload hands over the canonical payload bytes of the commit this DAG appended last,
// if that commit's hash is h, and forgets them. The bytes are exactly what Commit.ToPayloadBytes
// returns for it: they are what its hash was computed over. ok is false when h is not the last
// appended commit (or its payload was not kept); the caller then encodes the commit itself.
func (d *InMemoryCommitDag) TakeCommitPayload(h codec.Hash) (payload []byte, ok bool) {
	d.payloadMu.Lock()
	defer d.payloadMu.Unlock()
	if d.lastPayload.bytes == nil || d.lastPayload.hash != h {
		return nil, false
	}
	payload = d.lastPayload.bytes
	d.lastPayload = retainedPayload{}
	return payload, true
}

// causalTimestampLocked returns ts, raised if needed to one microsecond past the latest of
// parents' timestamps. Every commit is then strictly later than everything it descends from,
// whatever the clock of the node that made it said - the one property of a hybrid logical clock
// that last-write-wins actually needs: a write made after reading another write always counts as
// later, even on a node whose clock runs behind. The parents carry the "max seen" a separate HLC
// would have to track, so there is nothing else to keep.
func (d *InMemoryCommitDag) causalTimestampLocked(ts codec.Timestamp, parents []codec.Hash) codec.Timestamp {
	micros := ts.EpochMicros()
	for _, p := range parents {
		if pts, ok := d.nodes.timestamp(p); ok {
			if pm := pts.EpochMicros(); pm >= micros {
				micros = pm + 1
			}
		}
	}
	if micros == ts.EpochMicros() {
		return ts
	}
	return codec.TimestampFromEpochMicros(micros)
}

func (d *InMemoryCommitDag) Squash(
	squashHashes []codec.Hash,
	boundary codec.Hash,
	syntheticTree document.DocumentTree,
	syntheticSchemaHash *codec.Hash,
	message string,
) (document.Commit, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	squashSet := make(map[codec.Hash]struct{}, len(squashHashes))
	for _, h := range squashHashes {
		squashSet[h] = struct{}{}
	}
	if !d.isResidentLocked(boundary) {
		return document.Commit{}, kdberr.NewVersionNotFoundError("boundary missing", d.NamespaceID, boundary.Hex())
	}
	for _, h := range squashHashes {
		if !d.isResidentLocked(h) {
			return document.Commit{}, NewConsistencyError("squash target missing", d.NamespaceID, &h)
		}
		// The synthetic commit has no parents and no operations, so an attachment table could
		// not be derived for it; a window carrying attachments is refused rather than squashed
		// into a commit whose attachments nothing can reproduce.
		if c, _ := d.commitLocked(h); c.AttachmentTreeHash != nil {
			return document.Commit{}, NewCompactionSafetyError(
				"squash window holds commits with attachments", d.NamespaceID, h, "attachments")
		}
	}
	for _, b := range d.branches {
		if _, in := squashSet[b.HeadHash]; in {
			return document.Commit{}, NewCompactionSafetyError(
				"branch head inside squash window", d.NamespaceID, b.HeadHash, "branch="+b.Name,
			)
		}
	}
	// Readers are a retention root too. A branch head is the only pin the window check used to
	// know about, which left every open SNAPSHOT read and every queued commit's base version
	// free to be squashed out from under it - they are not branch heads, and until Pin existed
	// there was nowhere to look them up. See Pin in retention.go.
	for _, h := range squashHashes {
		if err := d.assertUnpinnedLocked(h, "inside squash window"); err != nil {
			return document.Commit{}, err
		}
	}
	syntheticTx, _ := codec.UUIDFromString("00000000-0000-4000-8000-000000000003")
	syntheticAuthor, _ := codec.UUIDFromString("00000000-0000-4000-8000-000000000004")
	d.putTreeLocked(syntheticTree)
	synthetic, err := document.BuildCommit(
		nil, d.NamespaceID, syntheticTx, codec.TimestampNow(), syntheticAuthor,
		nil, syntheticTree.TreeHash, syntheticSchemaHash, message,
	)
	if err != nil {
		return document.Commit{}, err
	}
	for name, tag := range d.tags {
		if _, in := squashSet[tag.CommitHash]; in {
			tag.CommitHash = synthetic.Hash
			d.tags[name] = tag
		}
	}
	for _, h := range squashHashes {
		d.nodes.delete(h)
		delete(d.unlogged, h)
		delete(d.stubs, h)
	}
	d.storeCommitLocked(synthetic)
	d.ancestryVersion++
	d.ancestryEpoch++
	// Squash refuses to run with a branch head inside the window, so the head's commit
	// survives; republish regardless, since the check above is the only thing guaranteeing
	// that and it is checked against branches this call does not otherwise touch.
	d.publishHeadLocked()
	return synthetic, nil
}

func (d *InMemoryCommitDag) requireCommitPresentLocked(hash codec.Hash) error {
	if !d.isResidentLocked(hash) {
		if _, ok2 := d.stubs[hash]; !ok2 {
			return NewConsistencyError("missing commit "+hash.Hex(), d.NamespaceID, &hash)
		}
	}
	return nil
}

// CommitForTree returns a commit that produced the given document tree.
//
// The tree rebuild path needs somewhere to start: given a tree hash it has
// to find the commit that made it before it can walk that commit's
// ancestry. Several commits may name the same tree - a commit that changed
// nothing, a revert back to an earlier state - and any of them
// reconstructs it, so any match will do.
//
// The index behind it is built on first use and maintained from then on,
// never before. Maintained from the start it cost 81 bytes per commit for
// the life of every namespace, to serve a lookup that only the replay
// strategy's rebuild path ever makes - so a namespace on the objects
// strategy, which is the default, paid for it and never asked it anything.
//
// Built rather than scanned per call because the caller is a history walk:
// scanning would be O(commits) per miss and O(commits squared) across the
// walk, which is the exact shape the rebuild path was rewritten to avoid.
func (d *InMemoryCommitDag) CommitForTree(treeHash codec.Hash) (codec.Hash, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.treeIndex == nil {
		d.treeIndex = make(map[codec.Hash]codec.Hash, d.nodes.len())
		d.nodes.forEach(func(h codec.Hash) {
			tree, _ := d.nodes.treeHash(h)
			if _, seen := d.treeIndex[tree]; !seen {
				d.treeIndex[tree] = h
			}
		})
	}
	h, ok := d.treeIndex[treeHash]
	return h, ok
}

// DocumentTreeStore is where document trees are kept. The storage engine
// implements it; see SetTreeStore for why the DAG defers to it rather than
// keeping its own copies.
type DocumentTreeStore interface {
	GetTree(hash codec.Hash) (document.DocumentTree, bool)
	PutTree(tree document.DocumentTree)
}

// SetTreeStore hands tree storage to an external owner, so there is
// exactly one place holding trees and one budget bounding them.
//
// Before this, the DAG and the storage engine each kept a map from tree
// hash to tree, holding the identical values. That is not two caches, it
// is one cache maintained twice: memory came back only when both dropped
// the same entry, so bounding either alone reclaimed nothing and two
// budgets each meant nothing. Whichever of the two is going to evict has
// to be the only one holding.
//
// Nil restores the DAG's own map, which is what a DAG used without a
// storage engine - the dag package's own tests, a pure in-memory runtime -
// still needs.
func (d *InMemoryCommitDag) SetTreeStore(s DocumentTreeStore) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s != nil {
		// Hand over anything already held, so installing a store mid-life
		// does not strand the trees put before it arrived.
		for _, t := range d.trees {
			s.PutTree(t)
		}
		d.trees = map[codec.Hash]document.DocumentTree{}
	}
	d.treeStore = s
}

// putTreeLocked stores a tree wherever trees live. Must hold mu.
func (d *InMemoryCommitDag) putTreeLocked(tree document.DocumentTree) {
	if d.treeStore != nil {
		d.treeStore.PutTree(tree)
		return
	}
	d.trees[tree.TreeHash] = tree
}

// getTreeLocked resolves a tree from wherever trees live. Must hold mu.
func (d *InMemoryCommitDag) getTreeLocked(hash codec.Hash) (document.DocumentTree, bool) {
	if d.treeStore != nil {
		return d.treeStore.GetTree(hash)
	}
	t, ok := d.trees[hash]
	return t, ok
}
