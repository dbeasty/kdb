package embed

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/delta"
	"github.com/limidus/kdb/go/kdb/storage/engine"
	storio "github.com/limidus/kdb/go/kdb/storage/io"
	s3io "github.com/limidus/kdb/go/kdb/storage/io/s3"
)

// Host owns everything a data root has exactly one of, and lends it to every namespace opened
// under it: the directory lock, and the platform I/O shim (and with it the object store and,
// when configured, the S3 replica tier and its client).
//
// This exists because the open path used to take all of that per *namespace*, which made "one
// process, several namespaces" impossible rather than merely expensive. OpenFileRuntimeWithOptions
// takes dataRoot's writer lock exclusively, and flock(2) is scoped to the open file description,
// so a second namespace under one root was refused even from inside the same process - see
// TestTwoNamespacesShareOneHost, which is the regression test for exactly that. A consumer that
// wanted nine namespaces therefore needed nine data roots, nine locks, nine I/O shims, nine S3
// clients, and nine memory budgets that could not see each other. See
// docs/kdb-spec-layer17-multi-namespace-runtime.md §1.
//
// A Host owns the runtimes it opens. Namespace is idempotent - asking twice for the same
// namespace returns the same runtime, because two independent engines over one namespace's files
// is precisely what the writer lock exists to prevent. Deliberately *not* reference-counted at
// this phase: nothing yet has two independent holders of one namespace, and a refcount whose
// decrement hangs off a shared pointer's Close cannot be balanced correctly (the second Close on
// the same pointer is a no-op by design, so the count would leak). When a second holder appears,
// give Namespace its own handle type and count on that, the way ServerRuntimeRegistry counts on
// *KdbServerRuntime.
type Host struct {
	dataRoot string
	opts     FileRuntimeOptions
	lock     *dirLock
	io       storage.PlatformIOShim

	arbiter *storage.BudgetArbiter
	// sharedPool says arbiter is the process-wide default pool (see sharedPool), which this host
	// was lent rather than owns: it registers its namespaces there under budgetKeyPrefix, which
	// keeps them apart from every other store's, and releases rather than closes it.
	sharedPool      bool
	budgetKeyPrefix string
	// adapter presents every open namespace under this host as one storage.Adapter, kept in step
	// with nss as namespaces open and close.
	adapter *engine.MultiplexAdapter
	// txn commits transactions that span this host's namespaces. See TxnCoordinator.
	txn *TxnCoordinator

	mu     sync.Mutex
	nss    map[string]*namespaceEntry
	closed bool
	// busy holds the namespaces with an open or a close in flight, each with a channel closed
	// when it finishes. Opening and closing one namespace run outside mu (they replay, flush and
	// seal), so without this an open could start over a namespace's files while its previous
	// engine was still sealing them, and Close could release the directory lock under either.
	busy map[string]chan struct{}
}

// waitIdleLocked returns once no open or close of namespaceID is in flight. Called and returns
// with h.mu held.
func (h *Host) waitIdleLocked(namespaceID string) {
	for {
		ch, ok := h.busy[namespaceID]
		if !ok {
			return
		}
		h.mu.Unlock()
		<-ch
		h.mu.Lock()
	}
}

// markBusyLocked records an open or close of namespaceID in flight, returning the func that ends
// it. Called with h.mu held; the returned func takes h.mu itself.
func (h *Host) markBusyLocked(namespaceID string) func() {
	if h.busy == nil {
		h.busy = make(map[string]chan struct{})
	}
	ch := make(chan struct{})
	h.busy[namespaceID] = ch
	return func() {
		h.mu.Lock()
		delete(h.busy, namespaceID)
		h.mu.Unlock()
		close(ch)
	}
}

// namespaceEntry is everything the host holds on behalf of one open namespace.
type namespaceEntry struct {
	rt *EmbeddedKdbRuntime
	// close flushes and seals this namespace's storage. Held here rather than on the runtime
	// because on the multi-namespace path the directory lock outlives any one namespace.
	close func() error
	// storage is what this namespace was opened with, kept so a reopen can start from the
	// options actually in force rather than from a set assembled elsewhere - which would
	// silently revert every setting the reopening caller did not happen to name. See
	// Host.StorageOptionsOf.
	storage StorageOptions
	// catalog and schema are the other two things reopening needs and nothing else records.
	catalog string
	schema  schema.KdbSchema
}

// hostSeq numbers hosts within the process, so two hosts over one data root (several read-only
// attaches may coexist) still register distinct keys in the shared pool.
var hostSeq atomic.Uint64

// namespaceBudget is one namespace's side of the host's memory pool: the storage engine holds
// document versions, historical trees and the memtable, and the commit DAG holds operations, so
// a share has to be split across both and demand summed from both.
type namespaceBudget struct {
	eng *engine.ServerEngine
	dag *dag.InMemoryCommitDag
	// pinnedOps records that the caller set StorageOptions.CommitOpsBytes explicitly, so the
	// share must not be re-derived over it. The engine makes the same check for its own three
	// sub-budgets from its config; the DAG has no config to consult, so the fact is carried
	// here instead. See ServerEngine.SetMemoryBudgetBytes.
	pinnedOps bool
	// pinnedGraph is the same for GraphSettings.RebuildCommits.
	pinnedGraph bool
}

// The commit graph's resident tier is counted in commits, and by default writes itself out at
// dag.DefaultGraphRebuildCommits: about 20 MB, whatever the namespace's share, which is nothing to
// a store of a few namespaces and more than all of the memory behind a thousand small ones. A
// namespace whose share is smaller than MinDefaultMemoryBudgetBytes, the least a store of one is
// given, holds proportionally fewer.
const (
	shareBytesPerResidentCommit = MinDefaultMemoryBudgetBytes / dag.DefaultGraphRebuildCommits
	// minResidentCommits (about 400 KB) keeps a small namespace from writing a segment, which
	// costs a few syncs, for every handful of commits.
	minResidentCommits = 1024
)

// residentCommitLimit is how many commits a namespace with a share of b bytes keeps resident.
func residentCommitLimit(b int64) int {
	return int(min(max(b/shareBytesPerResidentCommit, minResidentCommits), dag.DefaultGraphRebuildCommits))
}

func (n namespaceBudget) SetBudgetBytes(b int64) {
	n.eng.SetMemoryBudgetBytes(b)
	if !n.pinnedGraph {
		n.dag.SetResidentCommitLimit(residentCommitLimit(b))
	}
	if n.pinnedOps {
		return
	}
	// The same fraction ResolvedCommitOpsBytes applies at open, so an arbitrated namespace and a
	// standalone one are proportioned identically and only the total differs.
	n.dag.SetOperationsBudget(int64(float64(b) * storage.DefaultCommitOpsFraction))
}

func (n namespaceBudget) DemandBytes() int64 {
	return n.eng.MemoryDemandBytes() + n.dag.OperationsResidentBytes()
}

// OpenFileHost takes dataRoot's directory lock and builds the shared platform I/O shim, and
// opens no namespace at all - call Namespace for that. A writable host takes the exclusive
// writer lock; opts.ReadOnly takes only the shared attach lock, so several read-only hosts may
// attach alongside a single writer (see dir_lock_unix.go).
//
// The host-scoped half of opts is used here (S3, ReplicationPolicy, ReadOnly, and
// Storage.SyncMode, which configures the shared shim); the rest is the per-namespace default
// that Namespace applies, and that NamespaceWithOptions overrides.
//
// Because the shim is shared, SyncMode, the S3 replica tier and the replication policy are
// properties of the host rather than of each namespace. Nothing observable changes today: the
// only way to have set two of any of them under one root before was to open two runtimes over
// it, which the lock refused.
//
// It does bound one future consolidation, so it is worth naming. FileAuthRegistry already opens
// several namespaces under one root with the caller holding the lock (see openAuthNamespace) -
// the same shape as a Host, arrived at independently - but deliberately builds a *local-only*
// shim, because the auth registry's writes should not go to S3 while the data namespaces beside
// it do. Folding it onto a Host therefore needs the shim, not just the budget, to become
// per-namespace. Until something actually needs that, one shim per host is the simpler and
// cheaper arrangement, and it is what makes one S3 client serve nine namespaces instead of
// nine.
func OpenFileHost(dataRoot string, opts FileRuntimeOptions) (*Host, error) {
	acquire := acquireDirLock
	if opts.ReadOnly {
		acquire = acquireDirLockShared
	}
	if opts.alreadyLocked {
		// The caller holds the directory exclusively and is excluding
		// everyone else on this host's behalf; releasing is theirs too.
		acquire = func(string) (*dirLock, error) { return &dirLock{}, nil }
	}
	lock, err := acquire(dataRoot)
	if err != nil {
		return nil, err
	}

	s3Cfg := opts.S3
	if s3Cfg == nil {
		s3Cfg = s3io.ConfigFromEnv()
	}
	// The archive is a separate destination from the replica, and separately configured: they
	// are different jobs (see buildSegmentByteStore), and a deployment that wants a bounded
	// local footprint with the commits still recoverable needs the archive specifically.
	archiveCfg := opts.S3Archive
	if archiveCfg == nil {
		archiveCfg = s3io.ArchiveConfigFromEnv()
	}
	policy := opts.ReplicationPolicy

	io, err := (&storio.FileBackedPlatformIOFactory{
		NewStore: func(config storio.PlatformIOConfig) (storio.SegmentByteStore, error) {
			return buildSegmentByteStore(config, s3Cfg, archiveCfg, opts.ArchiveBlobs, policy)
		},
	}).Open(storio.PlatformIOConfig{
		RootDirectory: &dataRoot,
		FsyncOnFlush:  !opts.ReadOnly,
		SyncMode:      opts.Storage.SyncMode,
		// Derived, never configured alongside the rotation cap: a segment must be
		// preallocated at exactly the size it rotates at, so both come from
		// delta.EffectiveMaxSegmentBytes and cannot disagree.
		PreallocateBytes: preallocateBytesFor(opts.Storage),
	})
	if err != nil {
		lock.Release()
		return nil, err
	}

	// Before any namespace can open and replay: a writer has to have marked the previous
	// writer's undecided epoch dead before replay asks it about that epoch's groups.
	txn, err := openTxnCoordinator(dataRoot, opts.ReadOnly, opts.Storage.SyncMode)
	if err != nil {
		lock.Release()
		return nil, fmt.Errorf("kdb: opening the cross-namespace transaction log: %w", err)
	}

	h := &Host{
		txn:      txn,
		dataRoot: dataRoot,
		opts:     opts,
		lock:     lock,
		io:       io,
		adapter:  engine.NewMultiplexAdapter(),
		nss:      make(map[string]*namespaceEntry),
	}
	// An explicit total is this host's own pool, exactly as before. No total means the process's
	// default pool, which every other default-sized store divides too (DefaultMemoryBudgetBytes).
	// Acquired last, so no error path above has to give it back.
	if pool := opts.Storage.MemoryBudgetBytes; pool > 0 {
		h.arbiter = storage.NewBudgetArbiter(pool, storage.DefaultBudgetRebalanceInterval)
	} else {
		h.arbiter = sharedPool.acquire()
		h.sharedPool = true
		h.budgetKeyPrefix = fmt.Sprintf("%s\x00%d\x00", dataRoot, hostSeq.Add(1))
	}
	return h, nil
}

// MemoryKey is the name namespaceID is registered under in MemoryArbiter. The namespace id
// itself for a host with its own pool; prefixed with this host's identity in the process-wide
// pool, where other stores' namespaces may share the id.
func (h *Host) MemoryKey(namespaceID string) string { return h.budgetKeyPrefix + namespaceID }

// MemoryShares is the budget most recently applied to each of this host's namespaces, keyed by
// namespace id - this host's slice of MemoryArbiter().Shares(). For metrics and tests.
func (h *Host) MemoryShares() map[string]int64 {
	out := make(map[string]int64)
	for key, share := range h.arbiter.Shares() {
		if ns, ok := strings.CutPrefix(key, h.budgetKeyPrefix); ok {
			out[ns] = share
		}
	}
	return out
}

// Adapter presents every namespace open under this host as a single storage.Adapter, dispatching
// on the namespaceID each of its methods already carries.
//
// For a caller that spans namespaces - a query over several spaces, or a transaction touching
// more than one. A caller working within one namespace should use that runtime's own Storage,
// which is the same engine without the indirection. The returned adapter tracks the host: a
// namespace opened later becomes routable through it, and one closed stops being.
func (h *Host) Adapter() storage.Adapter { return h.adapter }

// Transactions is the coordinator that commits transactions spanning this host's namespaces.
// Every runtime the host opens shares it (EmbeddedKdbRuntime.TxnCoordinator).
func (h *Host) Transactions() *TxnCoordinator { return h.txn }

// MemoryArbiter is the pool this host divides across its namespaces. Exposed so a caller can
// change the floor, pin one namespace's share with Reserve, or read the current allocation for
// metrics. Participants are named by MemoryKey. For a host opened without
// StorageOptions.MemoryBudgetBytes this is the process-wide default pool, shared with every other
// default-sized store: its total and floor are the process's, not this host's.
func (h *Host) MemoryArbiter() *storage.BudgetArbiter { return h.arbiter }

// DataRoot is the directory this host holds the lock on.
func (h *Host) DataRoot() string { return h.dataRoot }

// ReadOnly reports whether this host attached without the writer lock, which every namespace
// under it inherits.
func (h *Host) ReadOnly() bool { return h.opts.ReadOnly }

// Namespace opens namespaceID under this host with the host's default storage options, or
// returns the already-open runtime for it.
func (h *Host) Namespace(catalog, namespaceID string, sch schema.KdbSchema) (*EmbeddedKdbRuntime, error) {
	sopts := h.opts.Storage
	// StorageOptions.MemoryBudgetBytes means two different things at the two levels, and passing
	// the host's through unchanged conflates them: on the host it is the *pool* every namespace
	// draws from, while on a namespace it is that namespace's fixed, non-arbitrated share. Left
	// in, every namespace opened here would be pinned at the size of the whole pool - so a host
	// given an explicit 256 MiB total handed 256 MiB to each of nine namespaces, which is the
	// exact arithmetic this component exists to remove. Zeroed here so the default is what the
	// caller meant: draw from the pool.
	sopts.MemoryBudgetBytes = 0
	return h.NamespaceWithOptions(catalog, namespaceID, sch, sopts)
}

// NamespaceWithOptions is Namespace with per-namespace storage tuning - a hot namespace and a
// nearly-empty one under the same root rarely want the same budgets or the same durability.
//
// The options are only consulted when this namespace is actually opened: on a repeat call for an
// already-open namespace the existing runtime is returned as-is, because re-tuning a live engine
// is not something this can do behind its callers' backs.
func (h *Host) NamespaceWithOptions(catalog, namespaceID string, sch schema.KdbSchema, sopts StorageOptions) (*EmbeddedKdbRuntime, error) {
	h.mu.Lock()
	h.waitIdleLocked(namespaceID)
	if h.closed {
		h.mu.Unlock()
		return nil, fmt.Errorf("kdb: host for %s is closed", h.dataRoot)
	}
	if e, ok := h.nss[namespaceID]; ok {
		h.mu.Unlock()
		return e.rt, nil
	}
	defer h.markBusyLocked(namespaceID)()
	opts := h.opts
	opts.Storage = sopts
	// The host settled these two; a per-namespace override of either would mean a namespace
	// disagreeing with the lock actually held over it.
	opts.ReadOnly = h.opts.ReadOnly
	opts.Storage.SyncMode = h.opts.Storage.SyncMode
	// Open at roughly the share this namespace is about to be given, not at the whole pool.
	// Replay happens inside openNamespace, so a namespace that replays against the pool and is
	// only cut down to its share afterwards has already held the difference - which is precisely
	// the transient spike the pool exists to prevent. The arbiter refines this a moment later.
	fixed := sopts.MemoryBudgetBytes > 0
	if !fixed {
		sharing := len(h.nss)
		if h.sharedPool {
			// The process pool is also divided among other stores' namespaces.
			sharing = h.arbiter.Participants()
		}
		opts.Storage.MemoryBudgetBytes = h.arbiter.TotalBytes() / int64(sharing+1)
	}
	h.mu.Unlock()

	entry, budget, err := h.openNamespace(catalog, namespaceID, sch, opts)
	if err != nil {
		return nil, err
	}
	// Recorded so a later reopen can start from what this namespace is
	// actually running on. See Host.StorageOptionsOf.
	entry.storage, entry.catalog, entry.schema = opts.Storage, catalog, sch

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		_ = entry.close()
		return nil, fmt.Errorf("kdb: host for %s is closed", h.dataRoot)
	}
	// Lost a race to another goroutine opening the same namespace: keep theirs, close ours.
	// Two engines over one namespace's files is what the writer lock exists to prevent, and the
	// lock cannot see this one because both are inside the process that holds it.
	if e, ok := h.nss[namespaceID]; ok {
		h.mu.Unlock()
		_ = entry.close()
		return e.rt, nil
	}
	h.nss[namespaceID] = entry
	h.mu.Unlock()

	if entry.rt.Storage != nil {
		h.adapter.Register(namespaceID, entry.rt.Storage)
	}

	// Outside the host lock: registering rebalances, which evicts inside the engines' own locks,
	// and none of that should block another namespace from being opened or closed.
	if budget != nil {
		if fixed {
			// An explicit per-namespace budget opts out of the pool: carved off the top and left
			// alone, so a caller who has decided what one namespace needs keeps that decision.
			h.arbiter.Reserve(h.MemoryKey(namespaceID), sopts.MemoryBudgetBytes)
		}
		h.arbiter.Register(h.MemoryKey(namespaceID), budget)
	}
	return entry.rt, nil
}

// Namespaces lists the namespaces currently open under this host, sorted.
func (h *Host) Namespaces() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.nss))
	for id := range h.nss {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// CloseNamespace shuts one namespace down - flushing and sealing its delta segment and closing
// its engine handle - and leaves the host, its lock, and every other namespace alone. A later
// Namespace call for the same id opens it fresh. Unknown or already-closed ids are a no-op, so
// this is safe to call more than once.
func (h *Host) CloseNamespace(namespaceID string) error {
	h.mu.Lock()
	h.waitIdleLocked(namespaceID)
	entry, ok := h.nss[namespaceID]
	delete(h.nss, namespaceID)
	if ok {
		defer h.markBusyLocked(namespaceID)()
	}
	h.mu.Unlock()
	// Unrouted before anything is torn down: a call naming this namespace must fail with
	// ErrUnknownNamespace rather than reach an engine that is being closed underneath it.
	h.adapter.Unregister(namespaceID)
	if !ok || entry == nil || entry.close == nil {
		return nil
	}
	entry.rt.runCloseHooks()
	// Before the storage close, so the namespaces that are staying get the room back at the
	// moment it stops being used rather than at the next tick.
	h.arbiter.Unregister(h.MemoryKey(namespaceID))
	err := entry.close()
	// The host's byte store is shared by every namespace and keeps a handle per segment written:
	// without this, each namespace ever opened would hold its file descriptors and memory until
	// the whole host closed.
	if r, ok := h.io.(storio.HandleReleaser); ok {
		if rerr := r.ReleaseHandles(storio.SegmentNameBuilder.NamespacePrefix(namespaceID)); rerr != nil && err == nil {
			err = rerr
		}
	}
	return err
}

// Close shuts every namespace down and then releases the directory lock, in that order - a
// namespace still flushing must not do so after another process has been told the directory is
// free. Returns the first error any namespace's shutdown reported, having still attempted all of
// them; per EmbeddedKdbRuntime.storageClose none of it is load-bearing for correctness.
//
// Safe to call more than once.
func (h *Host) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	// Let every in-flight open and close finish first: an open that completes now finds the host
	// closed and closes what it opened, and neither may still be touching files once the
	// directory lock below is released.
	for len(h.busy) > 0 {
		var ch chan struct{}
		for _, c := range h.busy {
			ch = c
			break
		}
		h.mu.Unlock()
		<-ch
		h.mu.Lock()
	}
	ids := make([]string, 0, len(h.nss))
	for id := range h.nss {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	entries := h.nss
	h.nss = make(map[string]*namespaceEntry)
	for _, id := range ids {
		h.adapter.Unregister(id)
	}
	lock := h.lock
	h.lock = nil
	h.mu.Unlock()

	// Stop rebalancing before anything is torn down, so no tick lands on a namespace that is
	// mid-close. Namespaces keep whatever ceiling they last had; see BudgetArbiter.Close. The
	// process pool keeps serving other stores, so this host's namespaces leave it instead - which
	// also hands their room back to those stores now rather than at the next tick - and the host
	// gives up its hold, the last one closing the pool.
	if h.sharedPool {
		for _, id := range ids {
			h.arbiter.Unregister(h.MemoryKey(id))
		}
		sharedPool.release(h.arbiter)
	} else {
		h.arbiter.Close()
	}

	var firstErr error
	for _, id := range ids {
		if e := entries[id]; e != nil {
			e.rt.runCloseHooks()
		}
		if e := entries[id]; e != nil && e.close != nil {
			if err := e.close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	// After every namespace, whose close drains its commit log: only then is every part of every
	// finished group on disk, which is what sealing the epoch declares.
	if h.txn != nil {
		if err := h.txn.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if lock != nil {
		lock.Release()
	}
	return firstErr
}

// preallocateBytesFor turns the PreallocateSegments switch into the byte count
// the IO layer needs, or 0 when it is off.
//
// The size is derived rather than configured because only one value is ever
// correct: the size segments rotate at. Preallocate less and every segment
// grows again once it passes the preallocated region, quietly giving back the
// metadata-commit saving that is the entire point; preallocate more and the
// excess is wasted on every segment. Both numbers therefore come from
// delta.EffectiveMaxSegmentBytes, so they cannot drift apart.
func preallocateBytesFor(s StorageOptions) int64 {
	if !s.PreallocateSegments {
		return 0
	}
	return delta.EffectiveMaxSegmentBytes(s.DeltaMaxSegmentBytes)
}
