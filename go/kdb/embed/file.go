package embed

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/engine"
)

// OpenFileRuntime opens an embedded runtime backed by a data directory.
// When KDB_S3_BUCKET is set, sealed segments and snapshots are replicated to S3 (see FileRuntimeOptionsFromEnv).
func OpenFileRuntime(dataRoot, catalog, namespaceID string, sch schema.KdbSchema) (*EmbeddedKdbRuntime, error) {
	return OpenFileRuntimeWithOptions(dataRoot, catalog, namespaceID, sch, FileRuntimeOptionsFromEnv())
}

// OpenReadOnlyFileRuntime opens a data directory for reading only, under a shared directory
// lock. Several of these may be open at once, in this process or others, but never while a
// writer holds the directory exclusively - and a writer cannot start while any of them is open.
//
// The view is a snapshot as of the open; call EmbeddedKdbRuntime.Refresh to advance it. Unix
// only: the shared lock needs flock(2).
func OpenReadOnlyFileRuntime(dataRoot, catalog, namespaceID string, sch schema.KdbSchema) (*EmbeddedKdbRuntime, error) {
	opts := FileRuntimeOptionsFromEnv()
	opts.ReadOnly = true
	return OpenFileRuntimeWithOptions(dataRoot, catalog, namespaceID, sch, opts)
}

// OpenFileRuntimeWithOptions opens a file runtime with explicit storage options.
//
// This is the single-namespace shape, and it stays exactly what it has always been: one
// namespace, owning the data root for as long as it is open, closing the whole thing on Close.
// It is now expressed as what it always was underneath - a Host with one namespace under it -
// so that a caller who wants several namespaces in one process can open the Host directly and
// share the lock, the I/O shim and (Phase C) the memory budget between them, instead of needing
// a data root per namespace. See OpenFileHost and
// docs/kdb-spec-layer17-multi-namespace-runtime.md.
func OpenFileRuntimeWithOptions(dataRoot, catalog, namespaceID string, sch schema.KdbSchema, opts FileRuntimeOptions) (*EmbeddedKdbRuntime, error) {
	host, err := OpenFileHost(dataRoot, opts)
	if err != nil {
		return nil, err
	}
	rt, err := host.NamespaceWithOptions(catalog, namespaceID, sch, opts.Storage)
	if err != nil {
		_ = host.Close()
		return nil, err
	}
	// This runtime owns the host it was opened under, so closing it closes the host and
	// releases the directory lock - the contract every existing caller was written against.
	// A runtime obtained from a Host the caller opened itself leaves release nil: the lock is
	// the host's to drop, not one namespace's.
	rt.release = func() { _ = host.Close() }
	return rt, nil
}

// openNamespace opens one namespace under an already-locked host, using the host's shared I/O
// shim. It returns the host's entry for the namespace - the runtime plus the func that shuts its
// storage down - and this namespace's side of the host's memory pool. Wiring all three up is the
// host's job, because on the multi-namespace path both the lock and the pool outlive any one
// namespace.
//
// The participant is nil for a namespace with no ServerEngine behind it, which is the honest
// answer: there is nothing there whose budget could be re-cut.
func (h *Host) openNamespace(
	catalog, namespaceID string, sch schema.KdbSchema, opts FileRuntimeOptions,
) (*namespaceEntry, storage.BudgetParticipant, error) {
	dataRoot, io := h.dataRoot, h.io

	// A read-only open creates nothing: the directory belongs to the writer, and a reader that
	// materialized missing namespace directories or a meta.json would be writing to the very
	// thing it promised not to touch. A namespace that is not there yet simply has nothing to
	// read, which the delta replay below reports on its own.
	// Before ensureNamespaceDirs, which creates the marker file that
	// decides whether this namespace counts as pre-existing.
	namespaceIsNew := !namespaceDirExists(dataRoot, namespaceID)
	if !opts.ReadOnly {
		if err := ensureNamespaceDirs(dataRoot, namespaceID); err != nil {
			return nil, nil, err
		}
	}
	historyStrategy, historyMode, err := resolveNamespaceHistory(
		dataRoot, namespaceID,
		opts.Storage.HistoryStrategy, opts.Storage.HistoryMode,
		namespaceIsNew, opts.ReadOnly, opts.forceHistoryStrategy)
	if err != nil {
		return nil, nil, err
	}

	compression := storage.CompressionZSTD
	if opts.Storage.Compression != nil {
		compression = *opts.Storage.Compression
	}
	// NamespaceWithOptions always arrives with a budget: the caller's fixed one, or the opening
	// share of the host's pool. The floor only covers a caller reaching here without either.
	memoryBudget := MinDefaultMemoryBudgetBytes
	if opts.Storage.MemoryBudgetBytes > 0 {
		memoryBudget = opts.Storage.MemoryBudgetBytes
	}
	cfg := storage.StorageEngineConfig{
		GlobalMemoryBudgetBytes: memoryBudget,
		CompressionCodec:        compression,
		DefaultIndexRetention:   storage.IndexRetentionEvictable,
		IOShim:                  io,
		Durability:              opts.Storage.Durability,
		AsyncSyncIntervalMillis: opts.Storage.AsyncSyncIntervalMillis,
		HistoryStrategy:         historyStrategy,
		HistoryMode:             historyMode,
		// Deliberately *not* resolved here. Resolve turns the
		// RetainNothing sentinel into a plain zero, and a plain zero means
		// "unset, take the default" - so resolving on the way in silently
		// converted "keep nothing" into "keep a day", and only at the
		// second reader. The config carries what the caller wrote and
		// every reader resolves at the point of use.
		Retain:                opts.Storage.Retain,
		DocumentCacheBytes:    opts.Storage.DocumentCacheBytes,
		BoundedLiveBodies:     opts.Storage.BoundedLiveBodies,
		LargeCommitBodyBytes:  opts.Storage.LargeCommitBodyBytes,
		DocumentCopies:        opts.Storage.DocumentCopies,
		CoalescedWrites:       opts.Storage.CoalescedWrites,
		CommitOpsBytes:        opts.Storage.CommitOpsBytes,
		DeltaMaxSegmentBytes:  opts.Storage.DeltaMaxSegmentBytes,
		TreeChainLimit:        opts.Storage.TreeChainLimit,
		HistoryTreeCacheBytes: opts.Storage.HistoryTreeCacheBytes,
		DisableCheckpoints:    opts.Storage.DisableCheckpoints,
	}
	target := engine.TargetServer
	if opts.ReadOnly {
		// TargetReadOnly skips both the WAL and the delta writer, so nothing in this process
		// opens a file the writer also has open for appending.
		target = engine.TargetReadOnly
	}
	handle, err := engine.DefaultFactory{EngineTarget: target}.Open(namespaceID, cfg)
	if err != nil {
		return nil, nil, err
	}
	// Every return between here and the success path below used to call lock.Release() alone,
	// leaking handle's open file descriptors and unsealed WAL on any post-open failure (schema
	// sync, delta replay, ...). handleClosed tracks whether the success path already took over
	// responsibility for handle - the deferred cleanup only fires on an early return.
	handleClosed := false
	defer func() {
		if !handleClosed {
			_ = handle.Close()
		}
	}()
	// The commit-operations loader's mappings go with the namespace, on every path out.
	var closeOpsLoader func()
	defer func() {
		if !handleClosed && closeOpsLoader != nil {
			closeOpsLoader()
		}
	}()

	d, err := dag.NewInMemoryCommitDag(namespaceID)
	if err != nil {
		return nil, nil, err
	}
	// Before restore, not after: the generation numbers the pruned ancestry
	// walks read are derived as commits are admitted, and a checkpoint
	// admits its commits in map order - so the DAG has to already know
	// whether it is deriving them by the time restoreNamespace starts
	// putting commits in.
	d.SetGraphSettings(opts.Storage.Graph)
	if opts.Storage.Graph.FileEnabled {
		// Before restore: a checkpoint may name graph segments instead of carrying their
		// commits, and restore maps them (dag.AttachCheckpointGraph).
		d.ConfigureGraphFile(graphDirPath(dataRoot, namespaceID), opts.ReadOnly)
	}

	store := handle.Adapter()
	if store == nil {
		return nil, nil, fmt.Errorf("file runtime missing storage adapter")
	}

	eng, _ := store.(*engine.ServerEngine)
	var treeFile *document.TreeFile
	if eng != nil && opts.Storage.TreeFile {
		// Before restore: the checkpoint's live tree is mapped from, or built to, its segments.
		tf, err := document.NewTreeFile(document.TreeFileOptions{
			Dir:           treeDirPath(dataRoot, namespaceID),
			ResidentBytes: opts.Storage.TreeResidentBytes,
			MaxSegments:   opts.Storage.TreeMaxSegments,
			ReadOnly:      opts.ReadOnly,
		})
		if errors.Is(err, document.ErrTreeFileUnsupported) {
			// tree.file is on by default; a platform without file mapping (Windows) keeps the
			// live tree in memory, and saying so on every open would only be noise.
		} else if err != nil {
			log.Printf("kdb: namespace %s: tree.file is on but unusable here (%v) - the live tree stays in memory", namespaceID, err)
		} else {
			treeFile = tf
			eng.SetTreeFile(tf)
		}
	}
	if eng != nil {
		// One owner for trees. The engine already keeps every tree it
		// commits; leaving the DAG's own map in place would mean two
		// structures holding the same values under the same keys, and a
		// budget on either would reclaim nothing while the other held on.
		d.SetTreeStore(eng)
	}
	var opsLoader *commitOpsLoader
	if r := handle.DeltaReader(); r != nil {
		// Installed before replay, so replay's own commits are subject to
		// the budget as they arrive rather than all landing resident first
		// - which is the case that made opening a long-lived namespace cost
		// the sum of its whole history (docs/benchmarks/open-cost.md).
		opsLoader = newCommitOpsLoader(r)
		closeOpsLoader = opsLoader.index.Close
		opsLoader.index.SetDir(deltaIndexDirPath(dataRoot, namespaceID), opts.ReadOnly)
		d.SetOperationsLoader(opsLoader.load, storage.ResolvedCommitOpsBytes(cfg))
		d.SetPayloadLoader(opsLoader.payload)
	}
	if eng != nil {
		// Per-segment sidecars for the version locations of sealed segments, so the cold
		// loader's index lives in mapped files rather than growing the heap with history.
		eng.ConfigureColdIndex(deltaIndexDirPath(dataRoot, namespaceID), opts.ReadOnly)
		if opsLoader != nil {
			eng.AlsoPruneAfterTruncation(opsLoader.index.Prune)
		}
	}
	meta, _ := readNamespaceMeta(dataRoot, namespaceID)
	if err := checkNamespaceFeatures(namespaceID, meta); err != nil {
		return nil, nil, err
	}
	if opts.DocumentValueMaxBytes < 0 || opts.DocumentValueMaxBytes > MaxDocumentValueBytes {
		return nil, nil, fmt.Errorf("kdb: document value cap %d bytes is outside 0..%d", opts.DocumentValueMaxBytes, MaxDocumentValueBytes)
	}
	if opts.DocumentValueMaxBytes > 0 && !meta.hasFeature(featureDocumentValues) && !opts.ReadOnly {
		// Turned on: recorded before any write can carry a value, so a build that knows the
		// marker never opens these documents without understanding them.
		if meta.NamespaceID == "" {
			meta.NamespaceID = namespaceID
		}
		meta.Features = append(meta.Features, featureDocumentValues)
		if err := writeNamespaceMeta(dataRoot, namespaceID, meta); err != nil {
			return nil, nil, err
		}
	}
	if vt, ok := store.(storage.ValueTracker); ok && meta.hasFeature(featureDocumentValues) {
		// Before replay: a replace staged from here on reads the value it keeps.
		vt.MarkValuesInUse(namespaceID)
	}
	if (len(meta.ShallowRoots) > 0 || meta.BodiesExternal) && eng != nil {
		// Some bodies exist only in the blob store; cold reads must look there.
		eng.SetBodiesExternal(true)
	}
	// Before any table is seeded or derived: the set pool spills to the blob store rather than
	// keeping every set the namespace's history ever had.
	if err := useAttachmentSetStore(d, eng, opts.ReadOnly, opts.Storage.AttachmentSetBudgetBytes); err != nil {
		return nil, nil, err
	}
	// Attachment tables peer sync seeded for commits whose history is not here (a graft's or a
	// boundary's root): replay derives the tables of the commits above them from these.
	if err := seedPersistedAttachmentTables(io, d, namespaceID); err != nil {
		return nil, nil, err
	}
	var recovery RecoveryReport
	replayedInFull, err := restoreNamespace(d, store, handle.DeltaReader(), io, namespaceID, opts.Storage.DisableCheckpoints, h.txn, meta.ShallowRoots, meta.GraftRoots, &recovery)
	if err != nil {
		return nil, nil, err
	}
	recovery.ReplayedInFull = replayedInFull
	for _, hex := range append(append([]string(nil), meta.ShallowRoots...), meta.GraftRoots...) {
		if h, err := codec.HashFromHex(hex); err == nil {
			d.MarkShallow(h)
		}
	}
	if meta.BodiesExternal {
		// History fetched below a snapshot arrives after the commits it is the history of, so
		// their generations were derived without it; recompute before anything prunes a walk.
		d.InvalidateGenerations()
	}
	if eng != nil && len(meta.ShallowRoots) == 0 && len(d.Horizon()) > 0 {
		// Commits whose parents are gone: a snapshot bootstrap whose marker a crash cut off, or
		// history truncated away. Either way some bodies may exist only in the blob store.
		eng.SetBodiesExternal(true)
	}
	if opts.Storage.Graph.FileEnabled {
		// A checkpoint that named its segments has attached them already. Otherwise - an older
		// checkpoint, or a full replay - the DAG holds every commit and the segments on disk can
		// only take commits out of the heap, never put one in (see dag.nodeStore.attach).
		if !d.GraphFileActive() {
			if err := d.OpenGraphFile(); err != nil {
				log.Printf("kdb: namespace %s: graph file unusable (%v) - removed; commits stay in memory until it is rebuilt", namespaceID, err)
			}
		}
		defer func() {
			if !handleClosed {
				d.CloseGraphFile()
			}
		}()
		// A no-op for a read-only runtime: it shares the directory with a writer (the DAG was
		// told so above) and never writes into it.
		if _, err := d.MaybeRebuildGraphFile(); err != nil {
			log.Printf("kdb: namespace %s: could not write the graph file (%v) - commits stay in memory", namespaceID, err)
		}
	}
	dagOut := dag.CommitDAG(d)
	var persisting *PersistingCommitDAG
	if w := handle.DeltaWriter(); w != nil && !opts.ReadOnly {
		persisting = NewPersistingCommitDAGWithAsyncInterval(
			d, w, cfg.Durability,
			time.Duration(cfg.AsyncSyncIntervalMillis)*time.Millisecond,
		)
		dagOut = persisting
		if eng, ok := store.(*engine.ServerEngine); ok {
			// Told where each commit landed, so the versions it wrote can
			// be found again by position instead of by scanning.
			persisting.SetPersistListener(func(treeHash codec.Hash, segmentSeq, frameOffset int64) {
				eng.RecordCommitLocation(treeHash, segmentSeq, frameOffset)
				eng.NoteCommitDurable(treeHash)
			})
			// Commits from here on are pinned only until the listener above hears they are logged.
			eng.EnableDurabilityTracking()
		}
		if replayedInFull {
			checkpointAfterFullReplay(d, store, handle.DeltaReader(), w, io, namespaceID, opts.Storage.DisableCheckpoints)
		}
	}

	rt := &EmbeddedKdbRuntime{
		Catalog:          catalog,
		DAG:              dagOut,
		Storage:          store,
		Schema:           sch,
		DefaultNamespace: namespaceID,
		DataRoot:         dataRoot,
		ReadOnly:         opts.ReadOnly,
		deltaReader:      handle.DeltaReader(),
		shim:             io,
		txn:              h.txn,
		recovery:         recovery,
	}
	rt.documentValueMaxBytes = opts.DocumentValueMaxBytes
	if meta.hasFeature(featureDocumentValues) {
		rt.documentValuesOn = true
	}
	rt.attach.config.UploadGrace = opts.Storage.AttachmentUploadGrace
	rt.attach.config.DeltaStepBytes = opts.Storage.AttachmentDeltaStepBytes
	rt.attach.config.DisableDeltas = opts.Storage.DisableAttachmentDeltas
	rt.registerAttachmentBlobs()
	// From the start, not from the first attachment store opened: a history=none blob store
	// merge before then would drop attachment blobs and spilled attachment sets.
	rt.installAttachmentReachability(namespaceID)
	if persisting != nil {
		persisting.SetAttachmentsCommitted(rt.attachmentsCommitted)
	}
	if !opts.ReadOnly {
		rt.snapshot = &snapshotSupport{
			dag: d, store: store, shim: io, dataRoot: dataRoot, namespaceID: namespaceID,
			checkpointsDisabled: opts.Storage.DisableCheckpoints,
		}
	}
	if !sch.IsNone() && !opts.ReadOnly {
		// syncEmbedSchema commits a schema migration when the stored schema differs - a write,
		// and therefore not something a read-only runtime may do. It reads whatever schema the
		// writer has already persisted instead.
		if err := syncEmbedSchema(rt, namespaceID, sch); err != nil {
			return nil, nil, err
		}
	}
	if opts.ReadOnly {
		// Refresh re-reads the writer's delta log onto this runtime's DAG. Held as a closure
		// because the reader needs the same handle and namespace the open resolved, and nothing
		// else in EmbeddedKdbRuntime carries them.
		rt.refresh = func() error {
			return replayDeltaNamespaceFrom(d, store, handle.DeltaReader(), -1, h.txn, nil, nil)
		}
	}
	handleClosed = true
	if opts.Storage.Graph.FileEnabled && !opts.ReadOnly {
		// From here the resident commit graph is bounded by size, not by the maintenance timer: a
		// commit that fills it starts a flush, and flushes start the merges they make due. Not
		// earlier - before the graph is open, a flush could write commits a segment already holds.
		d.StartGraphAutoFlush()
	}
	// storageClose is what makes Close() an orderly shutdown rather than a no-op that only
	// releases the directory lock (kdb-spec-layer13 Component 47 §2.4/§4.5) - previously nothing
	// retained handle past this function returning, so even a clean process exit never flushed
	// the delta writer, sealed its segment, or reached ServerEngine.Close()'s final WAL sync.
	// Set at the end of the open, once nothing can fail it; see startBackgroundCompaction.
	var bgCompaction *backgroundCompaction
	var refile *versionRefile
	storageClose := func() error {
		var firstErr error
		// First: a merge still running would otherwise hold the store's tables through the
		// shutdown below. Cancelling it costs nothing - it has written nothing until it finishes.
		bgCompaction.stop()
		refile.stop()
		// So is a graph merge: the checkpoint below names whatever segments are attached, and a
		// merge finishing after it would only leave its output waiting for a checkpoint that never
		// comes (dag.StopGraphWork).
		d.StopGraphWork()
		// Drain the commit log first: under DurabilityAsync there can be
		// records queued but not yet written, and sealing the segment out from
		// under them would drop acknowledged commits on a clean shutdown.
		if persisting != nil {
			if err := persisting.Close(); err != nil {
				firstErr = err
			}
		}
		if w := handle.DeltaWriter(); w != nil {
			if err := w.Flush(); err != nil && firstErr == nil {
				firstErr = err
			}
			if !w.IsSealed() {
				if _, err := w.Seal(); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			// After the seal, so no segment can gain another commit and the
			// checkpoint can claim the newest one - see checkpointOnClose.
			checkpointOnClose(d, store, handle.DeltaReader(), io, namespaceID,
				liveRetention(store, opts.Storage.Retain), opts.Storage.DisableCheckpoints,
				closeCompactionLimit(opts.Storage.CloseCompactionBytes))
		}
		if err := handle.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		// Last: the checkpoint above reads every commit, some of which live only in the file.
		d.CloseGraphFile()
		// After the checkpoint wrote the segment the next open will map: nothing deletes files now.
		treeFile.Close()
		if closeOpsLoader != nil {
			closeOpsLoader()
		}
		return firstErr
	}
	// Closing the runtime closes this namespace through the host, which is what owns the
	// shutdown sequence now that a lock can outlive any one namespace under it.
	rt.storageClose = func() error { return h.CloseNamespace(namespaceID) }

	if r := handle.DeltaReader(); r != nil && !opts.ReadOnly {
		// through is the newest *sealed* segment: the writer's own is
		// still taking appends, so a checkpoint cannot claim it and
		// truncation must not touch it.
		rt.maintain = func() (TruncationResult, error) {
			through := highestSegmentSequence(r)
			if seq, ok := handle.DeltaWriter().(storage.DeltaSegmentSequencer); ok {
				if open := seq.SequenceNumber(); open-1 < through {
					through = open - 1
				}
			}
			now := time.Now()
			res, err := checkpointAndTruncate(
				d, store, r, io, namespaceID, through,
				rt.withPeerFloor(liveRetention(store, opts.Storage.Retain), now), now, opts.Storage.DisableCheckpoints,
				liveReclaim(store), compactWhole)
			// The maintenance pass is where the graph file catches up with the commits appended
			// since it was written; a no-op until the resident tier passes the rebuild threshold.
			if _, gerr := d.MaybeRebuildGraphFile(); gerr != nil {
				log.Printf("kdb: namespace %s: could not rebuild the graph file (%v) - commits stay in memory", namespaceID, gerr)
			}
			return res, err
		}
		// A checkpoint now, through the same position maintenance uses and truncating nothing:
		// what makes a squash catch-up durable (PersistSquash).
		rt.checkpointNow = func() error {
			through := highestSegmentSequence(r)
			if seq, ok := handle.DeltaWriter().(storage.DeltaSegmentSequencer); ok {
				if open := seq.SequenceNumber(); open-1 < through {
					through = open - 1
				}
			}
			return saveCheckpointThrough(d, store, r, io, namespaceID, through, currentFloor(r), opts.Storage.DisableCheckpoints)
		}
	}

	// This namespace's side of the host's memory pool. Registered by the caller, after the
	// entry is in the host's map, so a rebalance can never reach a namespace the host does not
	// yet consider open.
	var budget storage.BudgetParticipant
	if eng != nil {
		budget = namespaceBudget{eng: eng, dag: d, pinnedOps: opts.Storage.CommitOpsBytes > 0,
			pinnedGraph: opts.Storage.Graph.RebuildCommits > 0}
	}
	if eng != nil && !opts.ReadOnly && !opts.Storage.DisableBackgroundCompaction {
		bgCompaction = startBackgroundCompaction(eng, namespaceID)
	}
	if eng != nil && !opts.ReadOnly {
		refile = startVersionRefile(eng, dataRoot, namespaceID)
	}
	return &namespaceEntry{rt: rt, close: storageClose}, budget, nil
}

// liveRetention is the retention window in force right now, which is not
// necessarily the one this runtime was opened with: the control plane can
// change it on a running engine (ServerEngine.SetRetentionWindow), and a
// maintenance pass has to honour the current value rather than the one its
// closure captured at open.
//
// Unresolved, deliberately - see the note on StorageEngineConfig.Retain
// above, and RawRetentionWindow. Falls back to the configured value for a
// store that is not the server engine, which has no live setter to consult.
func liveRetention(store storage.Adapter, configured storage.RetentionWindow) storage.RetentionWindow {
	if eng, ok := store.(*engine.ServerEngine); ok {
		return eng.RawRetentionWindow()
	}
	return configured
}

// liveReclaim is how eagerly this store reclaims right now, which the
// control plane can change on a running engine
// (ServerEngine.SetReclaimMode). A store that is not the server engine
// reclaims on the default schedule, having no setter to consult.
func liveReclaim(store storage.Adapter) storage.ReclaimMode {
	if eng, ok := store.(*engine.ServerEngine); ok {
		return eng.ReclaimMode()
	}
	return storage.DefaultReclaimMode
}

// LockDataDir takes dataRoot's attach lock exclusively and returns its release func. For
// maintenance tooling (kdb-inspect verify/repair/restore/backup) that must not run concurrently
// with any live runtime: holding this proves no service, embedded runtime, or read-only replica
// has the directory open, and blocks one from starting mid-operation. Stronger than what a
// writable runtime holds, which is a *shared* attach plus the exclusive writer lock - a writer
// excludes other writers, this excludes everybody.
func LockDataDir(dataRoot string) (release func(), err error) {
	lock, err := acquireDirLockExclusive(dataRoot)
	if err != nil {
		return nil, err
	}
	return lock.Release, nil
}

func ensureNamespaceDirs(dataRoot, namespaceID string) error {
	nsDir := filepath.Join(dataRoot, "ns", namespaceID)
	for _, sub := range []string{"", "delta", "meta"} {
		p := nsDir
		if sub != "" {
			p = filepath.Join(nsDir, sub)
		}
		if err := os.MkdirAll(p, 0o755); err != nil {
			return err
		}
	}
	meta := filepath.Join(nsDir, "meta.json")
	if _, err := os.Stat(meta); os.IsNotExist(err) {
		if err := os.WriteFile(meta, []byte(`{"namespaceId":"`+namespaceID+`"}`), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func namespaceDirExists(dataRoot, namespaceID string) bool {
	_, err := os.Stat(filepath.Join(dataRoot, "ns", filepath.FromSlash(namespaceID)))
	return err == nil
}

// CatalogFromNamespace returns the catalog segment of a namespace id (before '/').
func CatalogFromNamespace(namespaceID string) string {
	if i := indexByte(namespaceID, '/'); i >= 0 {
		return namespaceID[:i]
	}
	return namespaceID
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
