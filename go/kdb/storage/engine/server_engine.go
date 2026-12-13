package engine

import (
	"bytes"
	"errors"
	"github.com/limidus/kdb/go/kdb/storage/deltaindex"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/metrics"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/delta"
	"github.com/limidus/kdb/go/kdb/storage/memtable"
	"github.com/limidus/kdb/go/kdb/storage/sstable"
	"github.com/limidus/kdb/go/kdb/storage/wal"
)

// ServerEngine is the server-side LSM storage engine with optional WAL.
type ServerEngine struct {
	// extraReachable, when set, is SetExtraReachable's rule.
	extraReachable atomic.Pointer[func() func(codec.Hash) bool]
	namespaceID    string
	config         storage.StorageEngineConfig
	// bodiesExternal is set once some document bodies exist only in the blob store - see
	// MaterializeLiveBodies - so cold reads consult it in every history mode.
	bodiesExternal atomic.Bool
	// valuesInUse: some document of this namespace has carried a value (storage.ValueTracker).
	valuesInUse atomic.Bool
	// largeCommitBodies and largeFrameRefiled count versions filed by value (large_frame_bodies.go).
	largeCommitBodies, largeFrameRefiled atomic.Int64
	// retainLive overrides config.Retain once something has set the
	// retention window on the running engine; nil means "whatever this
	// engine was opened with". Guarded because it is written from the
	// control plane while passes and reads take it.
	retainMu   sync.RWMutex
	retainLive *storage.RetentionWindow
	// reclaimLive is the same idea for how eagerly this namespace reclaims.
	// Shares retainMu: the two are read together by every maintenance pass
	// and neither is hot enough to want its own lock.
	reclaimLive *storage.ReclaimMode
	// modeLive and strategyLive are the history mode and strategy after a
	// live switch (SetHistoryMode), nil until one happens. Under the same
	// lock as the two above so a switch that changes both is observed as
	// one change rather than halfway.
	modeLive     *storage.HistoryMode
	strategyLive *storage.HistoryStrategy
	wal          wal.WriteAheadLog
	groupCommit  *wal.GroupCommitter

	// docsByHash holds every document version ever committed, keyed by
	// content hash (see doc_hash_shard.go) rather than guarded by one
	// namespace-wide mutex. PutDocument/DeleteDocument stage into pending
	// instead of writing here directly: writes are not visible via
	// GetDocument until CommitTree flushes them, matching the
	// pre-existing InMemoryStorageAdapter contract (see the "reintroduce
	// staging" note below) and letting a failed transaction's write phase
	// be rolled back via DiscardPending without ever having mutated
	// committed state. It is intentionally separate from the blob write
	// path (WriteBlob): WAL.Append and memTable.Put are each
	// independently thread-safe, so blob writes never take a lock at all
	// - see Phase 1/2 of docs/benchmarks/phase0-baseline.md.
	cap storage.CapabilitySet
	// blobStore is where flushed memtables land. Held so maintenance can
	// compact it - see CompactBlobStore. The memtable manager owns the
	// write path into it; this reference is read-only apart from that.
	blobStore  *sstable.LsmBlobStore
	memTable   *memtable.Manager
	docsByHash *shardedDocByHashStore
	// coldLoader re-reads a document version that docsByHash has evicted,
	// from wherever it is durable. Nil means nothing can serve an evicted
	// version, and docsByHash is left unbounded - see SetColdLoader.
	// Read on the miss path only, so an atomic load rather than a lock.
	coldLoader atomic.Pointer[coldDocLoader]
	// deltaLoader is the delta-log loader behind coldLoader, when there is one - kept so its
	// index can be given a sidecar directory (ConfigureColdIndex) and closed with the engine.
	deltaLoader *deltaColdLoader
	// pruners are other delta indexes over the same log, pruned with deltaLoader's after a
	// truncation - see AlsoPruneAfterTruncation.
	prunersMu sync.Mutex
	pruners   []func() error

	// Bounded live bodies (StorageEngineConfig.BoundedLiveBodies). durabilityTracking is switched
	// on by the runtime once something will tell this engine when a commit reaches the log
	// (NoteCommitDurable); until then - restore and replay - every version is already in the log
	// and needs no pin. durablePins holds, per committed tree, the queue of pin batches each
	// commit of that tree took, released one batch per durability notice.
	durabilityTracking atomic.Bool
	durMu              sync.Mutex
	durablePins        map[codec.Hash][][]codec.Hash
	// coldLoads counts versions re-read from durable storage because the
	// version store had evicted them - from the object store or, failing
	// that, the delta log; both are the same event from a caller's point of
	// view. A number that climbs steadily under ordinary reads means the
	// budget is too small for the live working set, which is the one way
	// this design degrades quietly rather than loudly - so it is worth
	// being able to see.
	coldLoads atomic.Int64

	// Historical document trees are not restored by a checkpoint; they are
	// rebuilt from the delta log on the first read that needs one. See
	// SetTreeRebuilder.
	treeRebuildMu   sync.Mutex
	treeRebuild     treeRebuilder
	treeRebuildOnce *sync.Once
	treeRebuildErr  error

	// treeChain remembers what stands behind each tree in delta tree
	// objects, so putTreeObject knows when to write a full one instead.
	// Lost on restart, which only means the first tree written in a new
	// process starts a fresh chain - never a correctness issue, since
	// resolution stops at the first full object it finds.
	treeChainMu sync.Mutex
	treeChain   map[codec.Hash]treeChainState
	// memtableFlushOverride, when > 0, replaces the config-derived flush
	// threshold. Set by SetMemoryBudgetBytes when a BudgetArbiter re-cuts
	// this namespace's share. Atomic rather than a write to config, which
	// is a value field read without synchronisation from several paths.
	memtableFlushOverride atomic.Int64
	// memoryBudget is the namespace's last share of the memory budget (SetMemoryBudgetBytes), for
	// the consumers outside the engine that size themselves from it (MemoryBudgetBytes).
	memoryBudget atomic.Int64
	// treeRebuilds counts historical document trees resolved the expensive
	// way - from tree objects or by folding the delta log - because the
	// bounded store did not hold them. Unlike coldLoads this is not fed to
	// the memory arbiter: a rebuild says a tree was missing, not that the
	// namespace wants more cache, and the trees that matter most are pinned
	// rather than cached. It exists so a test can assert the commit path is
	// not rebuilding, which is a property no timing measurement states
	// reliably. See PinTree.
	treeRebuilds atomic.Int64
	// treeChainSteps counts tree objects fetched while rebuilding historical trees. This is
	// what says whether a rebuild is bounded: grounding on the last full object makes one
	// resolution cost the whole namespace, while stopping at a resident ancestor costs the
	// commits between here and there. A duration cannot state that property; this can.
	treeChainSteps atomic.Int64
	// lastColdLoads is what coldLoads read at the previous DemandBytes
	// call, so demand can tell "at its ceiling and coping" from "at its
	// ceiling and missing" - the only difference that should move a budget.
	lastColdLoads atomic.Int64
	// replaying is set while this engine is being rebuilt from the delta
	// log rather than taking new writes - see SetReplaying.
	replaying atomic.Bool
	// frameReader follows a document location record back into the delta
	// log. Read on the cold path only, hence atomic rather than a lock.
	frameReader atomic.Pointer[commitFrameReader]
	// frameReads reads single versions out of the delta log through the frame cache. See
	// installFrameReads.
	frameReads atomic.Pointer[frameReads]
	// pendingLocations holds the content hashes a commit tree produced,
	// keyed by that tree's hash, waiting for the log to report where the
	// commit naming it landed. See RecordCommitLocation. Several commits in
	// flight can produce the same tree (a write that changes nothing leaves
	// its parent's tree), so each tree hash holds a queue, oldest first, the
	// order the log reports them in - as durablePins does.
	pendingMu        sync.Mutex
	pendingLocations map[codec.Hash][][]TreeChange
	pendingOrder     []codec.Hash
	pending          *shardedPendingStore
	// flushing is set while maybeFlushMemtable's background flush runs; Close waits on flushes.
	flushing atomic.Bool
	flushes  sync.WaitGroup
	// prepared holds versions a writer hashed before it reached whatever serializes CommitTree
	// (PrepareVersion), keyed by document: up to maxPreparedPerDocument each, since a hot
	// document has several writers between their prepare and their commit at once.
	preparedMu       sync.Mutex
	prepared         map[codec.UUID][]preparedVersion
	enlistmentStates map[codec.UUID]storage.EnlistmentEvictionState

	// treeMu guards tree, a running DocumentTree updated incrementally
	// (O(delta) via its persistent trie - see
	// document/document_tree_trie.go) as CommitTree flushes staged
	// writes, instead of being rebuilt from a full docs snapshot each
	// time. Reintroducing staging (this commit) put PutDocument/
	// DeleteDocument's visibility back behind CommitTree - an earlier
	// pass had them update docs+tree immediately, which was faster but
	// silently dropped the "not visible until commit" guarantee
	// transactions depend on for write-phase rollback. The O(delta) tree
	// update from that pass is preserved; only the "when" changed.
	treeMu sync.Mutex
	tree   document.DocumentTree
	// snapshotBodies is the tree ApplySnapshotBatch last built from the empty tree with every
	// body written to the blob store as it went (valid while snapshotBodiesSet); under treeMu.
	snapshotBodies    codec.Hash
	snapshotBodiesSet bool
	// treeFile, when set, pages the live tree's cold records to segment files
	// (document.TreeFile); every tree this engine installs is bound to it.
	treeFile *document.TreeFile
	// rebasing/rebaseAgain make rebaseHeldTrees one pass at a time, with one more after it when
	// a segment landed during it.
	rebasing, rebaseAgain atomic.Bool

	// treesMu orders the pair of writes below - the tree store and the
	// published snapshot - so a reader can never see a latestTree that the
	// store has not been told about. The store has its own lock for its own
	// contents; this one exists purely for that pairing.
	//
	// Historical note, still worth keeping: treesByHash holds the trees
	// produced, keyed by TreeHash - mirrors InMemoryStorageAdapter.trees.
	// Without this, GetDocument/ScanDocuments had no way to resolve a
	// specific atCommit and silently always answered from current state
	// (tree, not treesMu/treesByHash), which made ConflictPolicyStrict's
	// base-vs-head comparison always compare identical content and never
	// detect a real concurrent conflict. Kept as its own RWMutex rather
	// than reusing treeMu: treeMu only ever needs to be held by the single
	// in-flight CommitTree writer, while treesByHash is read on every
	// GetDocument/ScanDocuments call and must not serialize reads behind
	// that writer lock.
	treesMu     sync.RWMutex
	treesByHash *boundedTreeStore
	// latestTree republishes the most recent entry of treesByHash behind an atomic pointer.
	// Reads overwhelmingly ask for the current head's tree, and taking treesMu for that was
	// two atomic read-modify-writes on one shared cache line per read - the same contention
	// the DAG's head snapshot removes one layer up (see InMemoryCommitDag.head), and after
	// that fix landed this was the single largest remaining cost in a 1024-reader profile.
	// A DocumentTree is a persistent trie, immutable once published, so handing the same
	// value to any number of concurrent readers is safe.
	//
	// INVARIANT: published together with every write to treesByHash, under treesMu.
	latestTree atomic.Pointer[treeSnapshot]
	_          [128 - 8]byte // keep it off treesMu's cache line

	asyncStop chan struct{}
	asyncDone chan struct{}
}

// treeSnapshot is an immutable pairing of a tree hash with its tree, published whole.
type treeSnapshot struct {
	hash codec.Hash
	tree document.DocumentTree
}

// treeAt resolves atCommit to its DocumentTree, answering the common case - the most
// recently committed tree - without touching treesMu at all.
// treeAt resolves the document tree named by atCommit. A miss triggers the
// historical-tree rebuild (see SetTreeRebuilder) once, because after a
// checkpoint restore the only trees resident are the live one and whatever
// the delta tail produced - every older tree is derivable from the log but
// not yet built.
func (e *ServerEngine) treeAt(atCommit codec.Hash) (document.DocumentTree, bool, error) {
	if s := e.latestTree.Load(); s != nil && s.hash == atCommit {
		return s.tree, true, nil
	}
	if tree, ok := e.treesByHash.Get(atCommit); ok {
		return tree, true, nil
	}
	// Addressed lookup first: the tree object store answers directly from
	// this tree's hash. Only if it cannot - a store written under the
	// replay strategy, or one whose objects have not survived - is the
	// tree folded back out of the log.
	if tree, ok := e.treeFromObjects(atCommit); ok {
		e.treeRebuilds.Add(1)
		e.treesByHash.Put(tree)
		return tree, true, nil
	}
	tree, found, err := e.rebuildTree(atCommit)
	if err != nil || !found {
		return document.DocumentTree{}, false, err
	}
	e.treeRebuilds.Add(1)
	e.treesByHash.Put(tree)
	return tree, true, nil
}

// PinTree keeps the tree named by treeHash resolvable without a rebuild until UnpinTree,
// implementing storage.TreePinner.
//
// The caller is a writer that resolved a base version and then queued behind the write gate.
// By the time it reaches the front, head has advanced - under concurrent writers, by as many
// commits as there are writers ahead of it - so its base version names a tree that is no
// longer the live one, misses latestTree, and has usually been evicted from the bounded store
// by the other writers' trees. It is then rebuilt from scratch, per operation, on the commit
// path: measured at 40% of commit CPU in BenchmarkWorkloadWriteInsert/heavy-multi-user, which
// is enough to back the capacity-1 write gate up past DefaultWriteTimeout and fail the write
// outright.
//
// Pinning is the fix rather than a larger budget because the set that has to survive is not
// "recent trees", it is exactly the base versions of the writers currently in flight - which
// the queue already bounds, and which no LRU can identify. See
// docs/benchmarks/2026-09-07-perf-rerun-7947cce.md for the profile.
func (e *ServerEngine) PinTree(treeHash codec.Hash) {
	if e == nil || e.treesByHash == nil {
		return
	}
	e.treesByHash.Pin(treeHash)
	// Re-seat the tree if it was evicted between the caller resolving it and this pin landing.
	//
	// Pinning a hash protects an entry; it cannot conjure one back. On a large namespace the
	// history cache holds barely one tree, so a writer that reads head and then pins it can be
	// beaten to the eviction by the writers behind it - measured at 1,242 such pins in a
	// 110,000-document run. Each one that later resolved its base paid a full chain replay,
	// which is O(namespace): 78 of them accounted for 75% of the whole benchmark's CPU. Rare
	// and enormous, rather than frequent and small, which is why it hid behind a per-commit
	// average.
	//
	// latestTree is the atomic snapshot outside the store and is never evicted, so when the
	// base is head - which it always is for the callers that resolve their own base - the value
	// is still right here and simply needs putting back. The pin is taken first, so the Put
	// cannot be undone by the eviction that made it necessary.
	if _, ok := e.treesByHash.Peek(treeHash); ok {
		return
	}
	if s := e.latestTree.Load(); s != nil && s.hash == treeHash {
		// The live tree is held by latestTree whatever this store does, so it is charged what
		// it will cost once it is history: a path, not a copy. See treeDeltaBytes.
		e.treesByHash.PutCharged(s.tree, treeDeltaBytes(s.tree.Size(), 1))
	}
}

// UnpinTree releases one pin taken by PinTree.
func (e *ServerEngine) UnpinTree(treeHash codec.Hash) {
	if e == nil || e.treesByHash == nil {
		return
	}
	e.treesByHash.Unpin(treeHash)
}

// publishTreeLocked records tree under its hash and republishes it as the latest. Must be
// called with treesMu held exclusively.
//
// changes is how many documents tree differs from the previous live tree by, or 0 when there is
// no previous one (an open). The store is charged that delta, not the whole tree: the live tree
// is held by latestTree regardless and is accounted as the live trie (see MemoryBreakdown), and
// what it will hold uniquely once it is history is the paths the next commit rewrites.
func (e *ServerEngine) publishTreeLocked(tree document.DocumentTree, changes int) {
	e.treesByHash.PutCharged(tree, treeDeltaBytes(tree.Size(), changes))
	e.latestTree.Store(&treeSnapshot{hash: tree.TreeHash, tree: tree})
}

// NewServerEngine constructs a server engine; wal may be nil for in-memory targets.
func NewServerEngine(namespaceID string, config storage.StorageEngineConfig, w wal.WriteAheadLog) *ServerEngine {
	cache := sstable.NewBlockCache(storage.ResolvedBlockCacheBytes(config))
	blobStore := sstable.NewLsmBlobStore(config.IOShim, namespaceID, cache)
	blobStore.SetIndexCacheBudget(storage.ResolvedSSTableIndexCacheBytes(config))
	if config.IOShim != nil {
		// Pick up tables written by previous runs. Without this the store
		// starts empty every process and everything ever flushed - tree
		// objects included - is invisible after a restart.
		_ = blobStore.DiscoverTables()
	}
	cap := storage.CapabilitySet{
		PersistsDeltaLog:          true,
		PersistsAcrossReload:      w != nil,
		SupportsGpuBulkRead:       false,
		SupportsDirectDeltaIngest: false,
		IndexRetentionDefault:     storage.IndexRetentionEvictable,
	}
	emptyTree := document.EmptyDocumentTree()
	e := &ServerEngine{
		namespaceID:      namespaceID,
		config:           config,
		wal:              w,
		groupCommit:      wal.NewGroupCommitter(),
		cap:              cap,
		blobStore:        blobStore,
		memTable:         memtable.NewManager(namespaceID, config.IOShim, blobStore),
		docsByHash:       newShardedDocByHashStore(0),
		pending:          newShardedPendingStore(),
		enlistmentStates: make(map[codec.UUID]storage.EnlistmentEvictionState),
		tree:             emptyTree,
		treesByHash:      newBoundedTreeStore(storage.ResolvedHistoryTreeBytes(config)),
	}
	e.latestTree.Store(&treeSnapshot{hash: emptyTree.TreeHash, tree: emptyTree})
	if w != nil && config.Durability == storage.DurabilityAsync {
		e.startAsyncSync()
	}
	return e
}

func (e *ServerEngine) startAsyncSync() {
	interval := time.Duration(e.config.AsyncSyncIntervalMillis) * time.Millisecond
	if interval <= 0 {
		interval = 5 * time.Millisecond
	}
	e.asyncStop = make(chan struct{})
	e.asyncDone = make(chan struct{})
	go func() {
		defer close(e.asyncDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = e.wal.Sync()
			case <-e.asyncStop:
				_ = e.wal.Sync() // final flush on shutdown
				return
			}
		}
	}()
}

// Close stops the background async-sync ticker, if one is running. Safe
// to call on engines without one (no-op).
func (e *ServerEngine) Close() error {
	// Flush before stopping anything: whatever is still only in the
	// memtable is not on disk yet, and for tree objects that is the
	// difference between a historical read resolving by address next time
	// and having to replay the log to rebuild what it needed.
	var firstErr error
	// A background flush first (maybeFlushMemtable): it must not start writing a table after the
	// blob store below is closed.
	e.flushes.Wait()
	// Only where there is somewhere to flush to: an engine built without an
	// IO shim (in-memory targets, and much of the test suite) has a
	// memtable whose writer would dereference a nil store.
	if e.memTable != nil && e.config.IOShim != nil {
		if _, err := e.memTable.Flush(0); err != nil {
			firstErr = err
		}
	}
	if e.asyncStop != nil {
		close(e.asyncStop)
		<-e.asyncDone
	}
	if e.blobStore != nil {
		// After the flush, which may have written a table and its sidecar: unmaps the SSTable
		// index sidecars, so a closed namespace stops holding mapped files.
		_ = e.blobStore.Close()
	}
	return firstErr
}

func (e *ServerEngine) NamespaceID() string { return e.namespaceID }

func (e *ServerEngine) Capabilities() storage.CapabilitySet { return e.cap }

// WriteBlob is on the hot path for the 1M writes/sec target, so it
// deliberately takes no namespace-wide lock. WAL.Append and memTable.Put
// are each independently thread-safe (their own internal mutexes), and
// durability is provided by GroupCommitter, which coalesces concurrent
// fsync requests into as few physical syncs as possible instead of
// serializing writers behind one lock held across the fsync call. See
// docs/benchmarks/phase0-baseline.md for the before/after measurements
// that motivated this.
func (e *ServerEngine) WriteBlob(bytes []byte) (codec.Hash, error) {
	sum := document.SHA256Digest(bytes)
	hash, err := codec.HashFromBytes(sum)
	if err != nil {
		return codec.Hash{}, err
	}
	return hash, e.WriteKeyedBlob(hash, bytes)
}

// WriteKeyedBlob is WriteBlob under a key the caller computed - an attachment's chunked content
// hash (document.AttachmentContentHash) rather than the plain SHA-256 WriteBlob uses. Same WAL
// record, same durability; the store's key space already holds keys that are not a plain hash of
// their bytes (tree objects, document locations).
func (e *ServerEngine) WriteKeyedBlob(hash codec.Hash, bytes []byte) error {
	if e.wal != nil {
		result, err := e.wal.Append(wal.Record{
			Timestamp: codec.TimestampNow(),
			Kind:      wal.RecordKindPutBlob,
			Payload:   wal.EncodePutBlob(wal.PutBlob{ContentHash: hash, Bytes: bytes}),
		})
		if err != nil {
			return err
		}
		switch e.config.Durability {
		case storage.DurabilitySync:
			fsyncStart := time.Now()
			if err := e.groupCommit.SyncTo(result.Sequence, e.wal.Sync); err != nil {
				return err
			}
			metrics.Default.Record(metrics.StageFsyncWait, time.Since(fsyncStart))
		case storage.DurabilityAsync:
			// Acknowledged once appended; a background ticker (started in
			// NewServerEngine) syncs periodically instead of per-write. A
			// crash can lose up to one sync interval of writes.
		case storage.DurabilityMemoryOnly:
			// Never synced by this engine; caller owns any checkpointing.
		}
	}
	e.memTable.Put(hash, bytes)
	return nil
}

// SpillsBlobs reports whether this engine's blob store writes out to SSTables - what
// WriteUnloggedBlob needs to keep memory bounded. An engine without platform I/O keeps every blob
// in its memtable.
func (e *ServerEngine) SpillsBlobs() bool {
	return e.memTable != nil && e.config.IOShim != nil
}

// WriteUnloggedBlob puts bytes under key in the blob store without a WAL record: for data its
// writer can rebuild (an attachment set, document.AttachmentSetStore), which a crash before the
// memtable flushes loses harmlessly. It flushes the memtable when that is due, like a commit.
func (e *ServerEngine) WriteUnloggedBlob(key codec.Hash, bytes []byte) error {
	if e.memTable == nil {
		return errors.New("engine: no blob store")
	}
	e.memTable.Put(key, bytes)
	e.maybeFlushMemtable()
	return nil
}

func (e *ServerEngine) ReadBlob(contentHash codec.Hash) ([]byte, error) {
	b := e.memTable.Get(contentHash)
	if b == nil {
		return nil, nil
	}
	return append([]byte(nil), b...), nil
}

// RecoverBlobsFromWal replays PutBlob records into the memtable.
func (e *ServerEngine) RecoverBlobsFromWal() error {
	if e.wal == nil {
		return nil
	}
	_, err := e.wal.Recover(func(record wal.Record) error {
		if record.Kind != wal.RecordKindPutBlob {
			return nil
		}
		payload := record.Payload
		if len(payload) < 32 {
			return nil
		}
		h, err := codec.HashFromBytes(payload[:32])
		if err != nil {
			return err
		}
		bytes := append([]byte(nil), payload[32:]...)
		e.memTable.Put(h, bytes)
		return nil
	})
	return err
}

// PutDocument stages doc; it is not visible via GetDocument until
// CommitTree flushes staged writes.
func (e *ServerEngine) PutDocument(namespaceID string, doc document.Document) error {
	if len(doc.Value) > 0 && !e.valuesInUse.Load() {
		e.valuesInUse.Store(true)
	}
	e.pending.Put(doc)
	return nil
}

// ValuesInUse is storage.ValueTracker: whether a document of this namespace has carried a value
// since it was opened, or its marker says one has.
func (e *ServerEngine) ValuesInUse(string) bool { return e.valuesInUse.Load() }

// MarkValuesInUse is storage.ValueTracker.
func (e *ServerEngine) MarkValuesInUse(string) { e.valuesInUse.Store(true) }

func (e *ServerEngine) GetDocument(namespaceID string, docID codec.UUID, atCommit codec.Hash) (*document.Document, error) {
	tree, ok, err := e.treeAt(atCommit)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	h, ok := tree.HashFor(docID)
	if !ok {
		return nil, nil
	}
	d, ok := e.docsByHash.Get(h)
	if !ok {
		// The object store first: under the objects strategy this is a
		// direct fetch by content hash, where loadCold's fallback has to
		// index the delta log to find the same bytes.
		if obj, found := e.documentFromObject(docID, h); found {
			e.coldLoads.Add(1)
			e.docsByHash.Put(h, obj)
			return &obj, nil
		}
		loaded, found, err := e.loadCold(docID, h)
		if err != nil || !found {
			return nil, err
		}
		d = loaded
	}
	cp := d
	return &cp, nil
}

// preparedVersion is a version's content hash and leaf spine, worked out ahead of CommitTree.
type preparedVersion struct {
	json  string
	value []byte
	hash  codec.Hash
	spine *document.LeafSpine
}

// maxPreparedVersions bounds prepared: an entry whose commit never comes (the write failed, or
// took the gate's own path) is otherwise only replaced by the document's next prepare.
const maxPreparedVersions = 4096

// maxPreparedPerDocument is how many versions of one document prepared can hold. One was not
// enough: two writers to a hot document prepare one after the other before either commits, and
// with one slot the second replaced the first, so the first's commit hashed its version again
// under the gate - and, taking the slot, left the second to do the same.
const maxPreparedPerDocument = 4

// PrepareVersion is storage.VersionPreparer: hash doc - its content hash and its leaf folded to
// every depth of the trie - now, so the CommitTree that stores it only looks the hashes up. Both
// are functions of the version alone; CommitTree uses them only for exactly this body.
func (e *ServerEngine) PrepareVersion(namespaceID string, doc document.Document) {
	h, err := doc.ContentHash()
	if err != nil {
		return
	}
	pv := preparedVersion{json: doc.JSON, value: doc.Value, hash: h, spine: document.NewLeafSpine(doc.ID, h)}
	e.preparedMu.Lock()
	if e.prepared == nil || len(e.prepared) >= maxPreparedVersions {
		e.prepared = make(map[codec.UUID][]preparedVersion)
	}
	pvs := e.prepared[doc.ID]
	if len(pvs) == maxPreparedPerDocument {
		// The oldest is the likeliest never to commit: a writer whose premerge went stale.
		pvs = append(pvs[:0], pvs[1:]...)
	}
	e.prepared[doc.ID] = append(pvs, pv)
	e.preparedMu.Unlock()
}

// versionHashes is doc's content hash and, when PrepareVersion worked them out for this exact
// body, its leaf spine; otherwise the hash is computed here and the trie folds the leaf itself.
func (e *ServerEngine) versionHashes(doc document.Document) (codec.Hash, *document.LeafSpine, error) {
	e.preparedMu.Lock()
	pvs := e.prepared[doc.ID]
	for i := range pvs {
		// The value is part of the version: the same JSON with another value is another hash.
		if pvs[i].json != doc.JSON || !bytes.Equal(pvs[i].value, doc.Value) {
			continue
		}
		pv := pvs[i]
		if len(pvs) == 1 {
			delete(e.prepared, doc.ID)
		} else {
			e.prepared[doc.ID] = append(pvs[:i], pvs[i+1:]...)
		}
		e.preparedMu.Unlock()
		return pv.hash, pv.spine, nil
	}
	e.preparedMu.Unlock()
	h, err := doc.ContentHash()
	return h, nil, err
}

// DocumentHash is storage.DocumentHasher: the version of docID that tree treeHash holds, read off
// the trie without touching docsByHash, so it is never a cold load.
func (e *ServerEngine) DocumentHash(namespaceID string, docID codec.UUID, treeHash codec.Hash) (codec.Hash, bool, bool) {
	tree, ok, err := e.treeAt(treeHash)
	if err != nil || !ok {
		return codec.Hash{}, false, false
	}
	h, found := tree.HashFor(docID)
	return h, found, true
}

// loadCold re-reads a version docsByHash no longer holds, and re-admits it
// so a run of reads over the same history pays for it once. A nil loader
// or a version the loader cannot find reports "not found" rather than an
// error, matching what a miss meant when this store never evicted.
func (e *ServerEngine) loadCold(docID codec.UUID, contentHash codec.Hash) (document.Document, bool, error) {
	doc, found, err := e.readCold(docID, contentHash)
	if err != nil || !found {
		return document.Document{}, false, err
	}
	e.docsByHash.Put(contentHash, doc)
	return doc, true, nil
}

// readCold is loadCold without the re-admission: it finds the version in the blob store or
// through the cold loader and hands it back, leaving docsByHash as it was. For a reader that will
// not read the version again soon (ReadDocumentsThrough).
func (e *ServerEngine) readCold(docID codec.UUID, contentHash codec.Hash) (document.Document, bool, error) {
	// The blob store first, and only under the mode that writes into it:
	// there the delta log may have been truncated, so it is both the
	// faster answer and, for anything older than the retained window, the
	// only one. Under HistoryModeFull nothing is written there and this
	// would be a wasted lookup on every cold read.
	if e.HistoryMode() == storage.HistoryModeNone || e.bodiesExternal.Load() {
		if doc, found, err := e.loadDocumentBody(docID, contentHash); err != nil {
			return document.Document{}, false, err
		} else if found {
			e.coldLoads.Add(1)
			return doc, true, nil
		}
	}
	loader := e.coldLoader.Load()
	if loader == nil {
		return document.Document{}, false, nil
	}
	doc, found, err := (*loader)(docID, contentHash)
	if err != nil || !found {
		return document.Document{}, false, err
	}
	e.coldLoads.Add(1)
	return doc, true, nil
}

// ColdDocumentLoads reports how many document versions have been re-read
// from durable storage after being evicted from the in-memory version
// store. Zero on a namespace whose history has never been read.
func (e *ServerEngine) ColdDocumentLoads() int64 { return e.coldLoads.Load() }

// HistoryTreeRebuilds is how many times a document tree had to be resolved from tree objects
// or by folding the delta log, rather than being found resident. For tests and reporting.
func (e *ServerEngine) HistoryTreeRebuilds() int64 { return e.treeRebuilds.Load() }

// HistoryTreeChainSteps is how many tree objects those rebuilds have fetched in total. For
// tests and reporting - see treeChainSteps.
func (e *ServerEngine) HistoryTreeChainSteps() int64 { return e.treeChainSteps.Load() }

// coldDocLoader finds one document version by the content hash a
// DocumentTree recorded for it. See SetColdLoader.
type coldDocLoader func(docID codec.UUID, contentHash codec.Hash) (document.Document, bool, error)

// SetColdLoader installs the fallback that serves document versions
// docsByHash has evicted, and with it the byte budget that lets eviction
// happen at all. Both together, never one without the other: bounding the
// store without a loader would silently lose history, and a loader without
// a budget would never be consulted.
//
// budgetBytes <= 0 leaves the store unbounded even with a loader present.
// boundedLiveBodies reports whether live versions may be evicted (StorageEngineConfig.
// BoundedLiveBodies): only with a cold path to read them back through.
func (e *ServerEngine) boundedLiveBodies() bool {
	return e.config.BoundedLiveBodies && e.coldLoader.Load() != nil
}

// EnableDurabilityTracking tells the engine it will hear, through NoteCommitDurable, when each
// commit's frame reaches the delta log. From then on a bounded engine pins each new version only
// until that notice. The runtime calls it once it has installed the log's persist listener.
func (e *ServerEngine) EnableDurabilityTracking() { e.durabilityTracking.Store(true) }

// NoteCommitDurable releases the pins the oldest unlogged commit of treeHash took: its versions
// are in the delta log now, and a location record or the cold loader can read them back, so the
// version store may evict them like any other. A no-op unless bounded live bodies is on.
func (e *ServerEngine) NoteCommitDurable(treeHash codec.Hash) {
	e.durMu.Lock()
	batches := e.durablePins[treeHash]
	if len(batches) == 0 {
		e.durMu.Unlock()
		return
	}
	batch := batches[0]
	if len(batches) == 1 {
		delete(e.durablePins, treeHash)
	} else {
		e.durablePins[treeHash] = batches[1:]
	}
	e.durMu.Unlock()
	for _, h := range batch {
		e.docsByHash.Unpin(h)
	}
}

// PendingDurablePins reports how many versions are pinned waiting for their commit to be logged.
// For tests and the memory breakdown.
func (e *ServerEngine) PendingDurablePins() int {
	e.durMu.Lock()
	defer e.durMu.Unlock()
	n := 0
	for _, batches := range e.durablePins {
		for _, b := range batches {
			n += len(b)
		}
	}
	return n
}

// ConfigureColdIndex gives the delta cold loader's index a directory for its per-segment
// sidecars (see package deltaindex), so that only the newest segment's version locations stay
// on the heap. readOnly uses sidecars already there and never writes one. A no-op for an engine
// with no delta log behind it.
func (e *ServerEngine) ConfigureColdIndex(dir string, readOnly bool) {
	if e.deltaLoader != nil {
		e.deltaLoader.index.SetDir(dir, readOnly)
	}
}

// PruneColdIndex drops what the cold loader's index holds for delta segments that are no longer
// in the log, and their sidecars. Called after truncation deletes segments.
func (e *ServerEngine) PruneColdIndex() error {
	if e.deltaLoader == nil {
		return nil
	}
	err := e.deltaLoader.index.Prune()
	e.prunersMu.Lock()
	pruners := append([]func() error(nil), e.pruners...)
	e.prunersMu.Unlock()
	for _, p := range pruners {
		if perr := p(); perr != nil && err == nil {
			err = perr
		}
	}
	return err
}

// AlsoPruneAfterTruncation registers another delta index over this namespace's log (embed's
// commit-ops index) to be pruned with the cold loader's. Each index has to prune itself: on
// Windows a sidecar cannot be deleted while the index that reads it holds it open.
func (e *ServerEngine) AlsoPruneAfterTruncation(prune func() error) {
	e.prunersMu.Lock()
	defer e.prunersMu.Unlock()
	e.pruners = append(e.pruners, prune)
}

// ColdIndexStats reports the shape of the delta cold loader's index: zero until a version has
// been looked for in the log. For tests and the memory breakdown.
func (e *ServerEngine) ColdIndexStats() deltaindex.Stats {
	if e.deltaLoader == nil {
		return deltaindex.Stats{}
	}
	return e.deltaLoader.index.Stats()
}

func (e *ServerEngine) SetColdLoader(loader coldDocLoader, budgetBytes int64) {
	if loader == nil {
		e.coldLoader.Store(nil)
		e.docsByHash.SetBudget(0)
		return
	}
	e.coldLoader.Store(&loader)
	e.docsByHash.SetBudget(budgetBytes)
}

func (e *ServerEngine) GetDocumentOrThrow(namespaceID string, docID codec.UUID, atCommit codec.Hash) (document.Document, error) {
	d, err := e.GetDocument(namespaceID, docID, atCommit)
	if err != nil {
		return document.Document{}, err
	}
	if d == nil {
		return document.Document{}, storage.NewDocumentNotFoundError(
			"not found", namespaceID, docID, atCommit)
	}
	return *d, nil
}

func (e *ServerEngine) GetDocuments(namespaceID string, docIDs []codec.UUID, atCommit codec.Hash) ([]*document.Document, error) {
	out := make([]*document.Document, len(docIDs))
	for i, id := range docIDs {
		d, err := e.GetDocument(namespaceID, id, atCommit)
		if err != nil {
			return nil, err
		}
		out[i] = d
	}
	return out, nil
}

func (e *ServerEngine) ScanDocuments(namespaceID string, atCommit codec.Hash, batchSize int, onBatch func([]document.Document) error) error {
	return e.scanDocuments(atCommit, batchSize, func(t document.DocumentTree, visit func(codec.UUID, codec.Hash) bool) {
		t.Walk(visit)
	}, onBatch)
}

// ScanDocumentsAfter implements storage.OrderedScanner: ScanDocuments in id order, from the first
// id after after. Seeking costs the depth of the trie, not the entries before it
// (DocumentTree.WalkAfter), so a paged SELECT pays for its page rather than its position.
func (e *ServerEngine) ScanDocumentsAfter(namespaceID string, atCommit codec.Hash, after *codec.UUID, batchSize int, onBatch func([]document.Document) error) error {
	return e.scanDocuments(atCommit, batchSize, func(t document.DocumentTree, visit func(codec.UUID, codec.Hash) bool) {
		if after == nil {
			t.WalkOrdered(visit)
			return
		}
		t.WalkAfter(*after, visit)
	}, onBatch)
}

func (e *ServerEngine) scanDocuments(atCommit codec.Hash, batchSize int, walk func(document.DocumentTree, func(codec.UUID, codec.Hash) bool), onBatch func([]document.Document) error) error {
	if batchSize <= 0 {
		batchSize = 256
	}
	tree, ok, err := e.treeAt(atCommit)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	// Walk, not MaterializedEntries: materializing built the entire namespace's flat
	// map[UUID]Hash before the first batch was emitted - an O(namespace) allocation that no
	// LIMIT, row budget, or admission grant could see or bound, because it happened inside the
	// adapter before the executor's first callback. Streaming the trie keeps a bounded scan's
	// memory proportional to what it keeps (the batch buffer) rather than to what exists.
	buf := make([]document.Document, 0, batchSize)
	var scanErr error
	emit := func(d document.Document) bool {
		buf = append(buf, d)
		if len(buf) >= batchSize {
			if err := onBatch(append([]document.Document(nil), buf...)); err != nil {
				scanErr = err
				return false
			}
			buf = buf[:0]
		}
		return true
	}
	// resolve finds one entry's document: the cache, then what the window prefetched, then the
	// per-document paths. false stops the scan (an error is in scanErr); a nil result is a
	// version nothing can find, which a scan has always skipped.
	resolve := func(entry scanEntry, prefetched map[codec.Hash]document.Document) (*document.Document, bool) {
		if d, ok := e.docsByHash.Get(entry.h); ok {
			return &d, true
		}
		// Evicted history rather than a genuinely absent document: skipping here would silently
		// drop rows from a scan at an older atCommit.
		if obj, found := prefetched[entry.h]; found {
			e.coldLoads.Add(1)
			e.docsByHash.Put(entry.h, obj)
			return &obj, true
		}
		if obj, found := e.documentFromObject(entry.id, entry.h); found {
			e.coldLoads.Add(1)
			e.docsByHash.Put(entry.h, obj)
			return &obj, true
		}
		loaded, found, err := e.loadCold(entry.id, entry.h)
		if err != nil {
			scanErr = err
			return nil, false
		}
		if !found {
			return nil, true
		}
		return &loaded, true
	}
	// Sized to the tree, not the window cap: a full window is 1.5 MiB, and allocating it up front
	// made every scan of a 100-document namespace pay that. A tree no larger than the cap still
	// fits in one window, so the one-decode-per-frame property is unchanged.
	window := make([]scanEntry, 0, min(scanWindowDocs, tree.Size()))
	flush := func() bool {
		prefetched := e.prefetchWindow(window)
		for _, entry := range window {
			d, ok := resolve(entry, prefetched)
			if !ok {
				return false
			}
			if d != nil && !emit(*d) {
				return false
			}
		}
		window = window[:0]
		return true
	}
	stopped := false
	walk(tree, func(id codec.UUID, h codec.Hash) bool {
		window = append(window, scanEntry{id, h})
		if len(window) >= scanWindowDocs && !flush() {
			stopped = true
			return false
		}
		return true
	})
	if !stopped && scanErr == nil {
		flush()
	}
	if scanErr != nil {
		return scanErr
	}
	if len(buf) > 0 {
		return onBatch(buf)
	}
	return nil
}

// DeleteDocument stages a deletion; it is not applied via GetDocument
// until CommitTree flushes staged writes.
func (e *ServerEngine) DeleteDocument(namespaceID string, docID codec.UUID) error {
	e.pending.Delete(docID)
	return nil
}

// DiscardPending drops any PutDocument/DeleteDocument calls made since
// the last CommitTree, restoring the last-committed visible state.
// Used to roll back a transaction whose write phase failed partway
// through.
func (e *ServerEngine) DiscardPending(namespaceID string) error {
	e.pending.DiscardAll()
	return nil
}

// CommitTree flushes staged puts/deletes into docs (committed, sharded)
// and applies them to the running tree incrementally (O(delta) per
// changed doc via its persistent trie - document/document_tree_trie.go),
// then returns it. parentTreeHash is ignored, matching the pre-existing
// behavior this preserves: ServerEngine has always reflected current
// live (now: current committed) state rather than tracking per-branch
// history.
func (e *ServerEngine) CommitTree(namespaceID string, parentTreeHash codec.Hash) (document.DocumentTree, error) {
	tree, err := e.commitTreeLocked(namespaceID, parentTreeHash)
	if err != nil {
		return tree, err
	}
	// After the tree locks are released: a flush writes an SSTable, and
	// holding treeMu across that would put every concurrent commit behind
	// a disk write.
	e.maybeFlushMemtable()
	return tree, nil
}

// maybeFlushMemtable writes the in-memory blob generation out once it
// reaches its budget.
//
// The memtable has no bound of its own - it grows on every Put and shrinks
// only when flushed - and under the objects history strategy every
// document version written passes through it. Without this a writing
// session held every version it had written until close: 350MB for one
// document rewritten 463 times, against 41MB with objects turned off,
// which is the same unbounded retention this tier's budgets exist to
// prevent, arriving by a different door.
//
// Best-effort: a failed flush leaves the generation reachable through
// pendingFlush, so nothing written is lost, and the next commit tries
// again.
//
// The table is written on a goroutine of its own, as Cassandra writes a full memtable on its flush
// writer while writes go on into a fresh one (ColumnFamilyStore.switchMemtable): the caller is a
// commit, and on the server a commit holds the write gate, so writing the table and syncing it in
// line put every writer behind a disk write - the largest stalls in a write-heavy run. A writer
// waits only when a second generation fills before the first has been written (twice the
// threshold), as Cassandra blocks writes once memtables pending flush pass their cleanup threshold.
func (e *ServerEngine) maybeFlushMemtable() {
	if e.memTable == nil || e.config.IOShim == nil {
		return
	}
	size, limit := e.memTable.SizeBytes(), e.memtableFlushBytes()
	if size < limit {
		return
	}
	if e.flushing.CompareAndSwap(false, true) {
		e.flushes.Add(1)
		go func() {
			defer e.flushes.Done()
			defer e.flushing.Store(false)
			_, _ = e.memTable.Flush(0)
		}()
		return
	}
	if size >= 2*limit {
		_, _ = e.memTable.Flush(0)
	}
}

func (e *ServerEngine) commitTreeLocked(namespaceID string, parentTreeHash codec.Hash) (document.DocumentTree, error) {
	puts, deletes := e.pending.TakeAllAndClear()

	e.treeMu.Lock()
	defer e.treeMu.Unlock()
	// Pins follow the live tree exactly: whatever the tree points at now is
	// un-evictable, and a version the tree stops pointing at becomes a
	// candidate. That is the invariant shardedDocByHashStore's bound rests
	// on - see its type doc for why anything looser is unsafe.
	// Under bounded live bodies a pin means only "not durable yet": taken for each version this
	// commit adds and released when the commit is logged (NoteCommitDurable), never when a later
	// commit supersedes the version. Before durability tracking starts no pin is taken at all.
	bounded := e.boundedLiveBodies()
	track := bounded && e.durabilityTracking.Load()
	var durable []codec.Hash
	if len(puts) > 0 || len(deletes) > 0 {
		e.snapshotBodiesSet = false // see ApplySnapshotBatch
	}
	for _, id := range deletes {
		if prev, ok := e.tree.HashFor(id); ok {
			if bounded {
				e.docsByHash.Demote(prev)
			} else {
				e.docsByHash.Unpin(prev)
			}
		}
		var err error
		e.tree, err = e.tree.Without(id)
		if err != nil {
			return document.DocumentTree{}, err
		}
	}
	baseTree := e.tree
	changed := make([]TreeChange, 0, len(puts))
	entries := make([]document.TreeEntry, 0, len(puts))
	spines := make([]*document.LeafSpine, 0, len(puts))
	for _, doc := range puts {
		h, spine, err := e.versionHashes(doc)
		if err != nil {
			return document.DocumentTree{}, err
		}
		changed = append(changed, TreeChange{DocID: doc.ID, ContentHash: h})
		entries = append(entries, document.TreeEntry{DocID: doc.ID, ContentHash: h})
		spines = append(spines, spine)
	}
	// The tree is updated first, and for all of the commit's documents at once: they share the
	// root and most of the level below it, which one update per document hashed again each time
	// (46% of the write gate's CPU under coalesced writes). The walk that inserts a version also
	// reports the one it replaces (W7). Nothing reads e.tree before it is published below, so
	// the order is invisible to readers.
	next, prevs, err := e.tree.WithAllPrev(entries, spines)
	if err != nil {
		return document.DocumentTree{}, err
	}
	e.tree = next
	for i, doc := range puts {
		h, prev, hadPrev := entries[i].ContentHash, prevs[i].ContentHash, prevs[i].Existed
		// Under a mode that deletes delta segments, the log is not a home
		// this version can rely on - but that home is filled in lazily, at
		// PrepareForTruncation time, not here. See document_bodies.go.
		//
		// Pin before Put, never after: Put evicts to stay within budget as
		// part of the insert, so a version pinned afterwards can already be
		// gone - and for a document larger than one shard's share of the
		// budget it always was, which made every read of live data take the
		// cold path.
		//
		// Rewriting a document with byte-identical content leaves the tree
		// pointing at the same hash, so the pin it already holds is the
		// right one and taking a second would never be released.
		if (!hadPrev || prev != h) && (!bounded || track) {
			e.docsByHash.Pin(h)
			if track {
				durable = append(durable, h)
			}
		}
		e.docsByHash.Put(h, doc)
		if hadPrev && prev != h {
			if bounded {
				// Superseded: first out of the cache, so live versions stay (R1).
				e.docsByHash.Demote(prev)
			} else {
				e.docsByHash.Unpin(prev)
			}
		}
	}
	if len(durable) > 0 {
		e.durMu.Lock()
		if e.durablePins == nil {
			e.durablePins = map[codec.Hash][][]codec.Hash{}
		}
		e.durablePins[e.tree.TreeHash] = append(e.durablePins[e.tree.TreeHash], durable)
		e.durMu.Unlock()
	}
	// Record what this commit's tree looks like, addressed by its own
	// hash, so a later read at this commit resolves by lookup instead of
	// by replaying the log. See tree_objects.go.
	if len(changed) > 0 || len(deletes) > 0 {
		e.putTreeObject(baseTree, e.tree, changed, deletes)
	}
	// Hold the content hashes until the log says where the commit that
	// names this tree landed; only then is there a location to record.
	e.stashPendingLocations(e.tree.TreeHash, changed)
	e.treesMu.Lock()
	e.publishTreeLocked(e.tree, len(changed)+len(deletes))
	e.treesMu.Unlock()
	return e.tree, nil
}

func (e *ServerEngine) Flush(namespaceID string) error {
	_, err := e.memTable.Flush(0)
	if err != nil {
		return err
	}
	if e.wal != nil {
		return e.wal.Sync()
	}
	return nil
}

func (e *ServerEngine) IngestDeltaSegment(segment storage.DeltaSegmentRef) error {
	return nil
}

func (e *ServerEngine) EvictDocuments(enlistmentID codec.UUID) error {
	e.enlistmentStates[enlistmentID] = storage.EnlistmentEvictionDocEvicted
	return nil
}

func (e *ServerEngine) EvictIndex(enlistmentID codec.UUID) error {
	e.enlistmentStates[enlistmentID] = storage.EnlistmentEvictionEvicted
	return nil
}

func (e *ServerEngine) RebuildDocuments(enlistmentID codec.UUID, from storage.DeltaSegmentReader) error {
	return nil
}

func (e *ServerEngine) RebuildIndex(enlistmentID codec.UUID, from storage.Adapter) error {
	return nil
}

func (e *ServerEngine) EvictionState(enlistmentID codec.UUID) storage.EnlistmentEvictionState {
	if s, ok := e.enlistmentStates[enlistmentID]; ok {
		return s
	}
	return storage.EnlistmentEvictionFull
}

// DefaultFactory opens engines per target.
type DefaultFactory struct {
	EngineTarget Target
}

func (f DefaultFactory) Target() Target { return f.EngineTarget }

func (f DefaultFactory) Open(namespaceID string, config storage.StorageEngineConfig) (Handle, error) {
	var w wal.WriteAheadLog
	if f.EngineTarget == TargetServer {
		var err error
		w, err = (&wal.DefaultFactory{}).OpenOrCreate(namespaceID, config, config.IOShim)
		if err != nil {
			return nil, err
		}
	}
	var eng *ServerEngine
	switch f.EngineTarget {
	case TargetServer, TargetBrowser:
		eng = NewServerEngine(namespaceID, config, w)
	case TargetInMemory, TargetGPU, TargetReadOnly:
		eng = NewServerEngine(namespaceID, config, nil)
	default:
		eng = NewServerEngine(namespaceID, config, nil)
	}
	switch f.EngineTarget {
	case TargetServer:
		// The owner of the namespace's files clears sidecars a crash left without a table.
		eng.blobStore.RemoveOrphanSidecars()
	case TargetReadOnly:
		// Uses the writer's sidecars but never writes one into a directory it does not own.
		eng.blobStore.SetSidecarBuild(false)
	}
	deltaFactory := delta.Factory{Config: config}
	var writer storage.DeltaSegmentWriter
	if f.EngineTarget == TargetServer {
		wr, err := deltaFactory.OpenWriter(namespaceID)
		if err != nil {
			return nil, err
		}
		writer = wr
	}
	reader := deltaFactory.OpenReader(namespaceID)
	if f.EngineTarget == TargetServer || f.EngineTarget == TargetReadOnly {
		// Only these two have a delta log behind them to re-read an evicted
		// version from. Every other target keeps the version store
		// unbounded, because for them memory is the only tier there is.
		loader := newDeltaColdLoader(reader)
		eng.deltaLoader = loader
		eng.SetColdLoader(loader.load, storage.ResolvedDocumentCacheBytes(config))
		// The fast path for an evicted version: a location record says
		// which frame holds it, and this reads that frame. The scanning
		// loader above stays as the fallback for versions with no location
		// recorded - written before this existed, or by a process that died
		// between appending the commit and filing the position.
		eng.SetCommitFrameReader(func(seq, offset int64) (document.Commit, error) {
			return reader.ReadCommitAt(storage.DeltaSegmentRef{
				NamespaceID: namespaceID, SequenceNumber: seq,
			}, offset)
		})
		eng.installFrameReads(namespaceID, reader, config)
	}
	return &defaultHandle{
		namespaceID: namespaceID,
		adapter:     eng,
		deltaWriter: writer,
		deltaReader: reader,
	}, nil
}

// BrowserEngine is an alias for server engine without WAL in typical browser wiring.
type BrowserEngine = ServerEngine

// InMemoryEngine is server engine without WAL.
type InMemoryEngine = ServerEngine

type defaultHandle struct {
	namespaceID string
	adapter     storage.EvictableAdapter
	deltaWriter storage.DeltaSegmentWriter
	deltaReader storage.DeltaSegmentReader
}

func (h *defaultHandle) NamespaceID() string                     { return h.namespaceID }
func (h *defaultHandle) Adapter() storage.EvictableAdapter       { return h.adapter }
func (h *defaultHandle) DeltaWriter() storage.DeltaSegmentWriter { return h.deltaWriter }
func (h *defaultHandle) DeltaReader() storage.DeltaSegmentReader { return h.deltaReader }
func (h *defaultHandle) Close() error {
	if eng, ok := h.adapter.(*ServerEngine); ok && eng.deltaLoader != nil {
		// After the engine's own close: nothing reads history once it is down.
		defer eng.deltaLoader.index.Close()
	}
	if closer, ok := h.adapter.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

// WalkTree implements storage.TreeWalker.
func (e *ServerEngine) WalkTree(namespaceID string, treeHash codec.Hash, visit func(codec.UUID, codec.Hash) bool) error {
	tree, ok, err := e.treeAt(treeHash)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("no tree " + treeHash.Hex() + " in namespace " + namespaceID)
	}
	tree.Walk(visit)
	return nil
}
