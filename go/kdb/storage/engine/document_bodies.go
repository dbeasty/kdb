package engine

import (
	"context"
	"fmt"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/sstable"
)

// Document bodies as content-addressed objects, for namespaces whose delta
// log is going to be truncated out from under them.
//
// Under HistoryModeFull the delta log is the only durable home a document
// version has, and that is fine, because nothing ever deletes a segment: a
// version evicted from docsByHash is found again through the log (see
// deltaColdLoader), and the objects strategy stores a *pointer* into the
// log rather than the bytes, precisely to avoid writing every version
// twice.
//
// HistoryModeNone breaks that arrangement, because it deletes segments. A
// pointer into a frame that no longer exists is worse than no pointer at
// all, and the live dataset would be unreadable the moment its versions
// were evicted from memory. So under that mode the bytes go somewhere the
// truncation cannot reach: the blob store the engine already has - memtable
// now, SSTable after a flush, discovered again at open
// (LsmBlobStore.DiscoverTables).
//
// Written through the memtable directly rather than WriteBlob, for the
// same reason tree objects are: WriteBlob appends to the WAL and, under
// DurabilitySync, fsyncs. Doing that per document per commit would put a
// second sync on the write path, and it buys nothing - the commit's own
// delta frame is already durable and already holds these bytes. What the
// blob copy has to survive is *truncation*, not a crash, and the ordering
// that guarantees it is a memtable flush before any segment is deleted.
//
// Nothing writes a body on the commit path at all - see PrepareForTruncation
// below, which is the only writer. A version that was just committed is
// already durable in this commit's own delta frame, which is sufficient
// until this namespace next tries to delete a segment; materializing a
// blob copy before that is work a commit that lands inside the retention
// window (the common case, since NONE behaves like FULL inside it) never
// needed done at all. Deferring it to PrepareForTruncation, which runs at
// checkpoint/truncation cadence rather than per write, also collapses a
// document rewritten many times within one window to the one blob write
// its *current* version actually needs, instead of one write per
// rewrite - the same shape as a periodic checkpoint elsewhere (WiredTiger,
// for instance) deferring a dirty page's write-back rather than flushing
// it on every mutation. It is only cheap to defer because of a fact this
// file does not establish: docsByHash pins everything the live tree names
// (doc_hash_shard.go), so the walk below finds every version resident in
// memory and never has to fall back to a log read for the common case of
// a namespace that has not lost anything to eviction.

// loadDocumentBody reads a version back out of the blob store.
//
// The content hash is verified rather than trusted: this store is shared
// with tree objects and document locations, all keyed by hash in the same
// space, and a lookup that collided with one of those would otherwise
// hand back a tree object decoded as a document. Verifying makes a wrong
// answer impossible and a miss the only failure mode.
func (e *ServerEngine) loadDocumentBody(docID codec.UUID, contentHash codec.Hash) (document.Document, bool, error) {
	if e.memTable == nil {
		return document.Document{}, false, nil
	}
	raw := e.memTable.Get(contentHash)
	if raw == nil {
		return document.Document{}, false, nil
	}
	doc, err := document.DecodeBody(docID, raw)
	if err != nil {
		return document.Document{}, false, nil
	}
	got, err := doc.ContentHash()
	if err != nil || got != contentHash {
		return document.Document{}, false, nil
	}
	return doc, true, nil
}

// PrepareForTruncation makes every document version this namespace still
// needs durable outside the delta log, and reports whether it succeeded.
//
// This is the precondition for deleting a delta segment under
// HistoryModeNone, and the reason truncation is safe at all.
//
// Nothing writes a body before this runs, so every call starts from
// scratch: the live tree is walked and every version it names is
// *checked* against the memtable, and any that is missing (which, on an
// ordinary pass, is all of them - a prior flush empties the memtable, and
// this file writes nothing between flushes) is fetched and written in.
// "Fetched" is cheap in the common case: docsByHash pins everything the
// live tree names, so the fetch is a map lookup, not a log read - the log
// read (loadCold) is the fallback for a version this process never held,
// e.g. one written by an earlier session, or before this namespace was
// converted to history=none.
//
// The cost is proportional to the live dataset, not to history, and it is
// paid at checkpoint cadence rather than per write - the same walk a
// backup would do, run as often as truncation runs rather than as often
// as a document changes. That is what makes the invariant "everything the
// live tree names is in the blob store" true by construction rather than
// by assumption, and it is also why deferring every body write to this
// one pass is safe rather than merely convenient: a version only needs
// this durability once it is about to lose its place in the log, and
// nothing before that point can tell whether a given write will still be
// the live version when that happens.
func (e *ServerEngine) PrepareForTruncation() error {
	if e.HistoryMode() != storage.HistoryModeNone {
		return nil
	}
	if e.memTable == nil || e.config.IOShim == nil {
		return nil
	}
	return e.MaterializeLiveBodies()
}

// MaterializeLiveBodies is PrepareForTruncation for any history mode: every version the live tree
// names is written to the blob store and flushed. A namespace bootstrapped from a peer's
// snapshot needs it under history=full too - its documents arrived with no delta log behind
// them, so the blob store is the only place they can be durable.
//
// After it, cold reads consult the blob store in every mode (see loadCold), since bodies that
// exist nowhere else are now there.
func (e *ServerEngine) MaterializeLiveBodies() error {
	if e.memTable == nil || e.config.IOShim == nil {
		return fmt.Errorf("kdb: namespace %s has no durable blob store to materialize bodies into", e.namespaceID)
	}
	defer e.bodiesExternal.Store(true)
	tree := e.LiveTree()
	if e.snapshotBodiesCover(tree) {
		// Installed from a snapshot that wrote each body as it arrived: nothing is missing, and
		// walking millions of entries to confirm it is the cost this skips.
		return e.flushBodies()
	}
	var missing []treeEntryRef
	tree.Walk(func(id codec.UUID, h codec.Hash) bool {
		if e.memTable.Get(h) != nil {
			return true
		}
		missing = append(missing, treeEntryRef{docID: id, contentHash: h})
		return true
	})
	for _, m := range missing {
		doc, ok := e.docsByHash.Get(m.contentHash)
		if !ok {
			// Not resident either. The delta log still has it - this runs
			// before anything is deleted - so the ordinary cold path finds
			// it, and loadCold re-admits it on the way past.
			loaded, found, err := e.loadCold(m.docID, m.contentHash)
			if err != nil {
				return err
			}
			if !found {
				// A version the live tree names that nothing can produce.
				// Refuse the whole truncation: deleting segments now would
				// turn a version that is merely unreachable into one that
				// is genuinely gone.
				return fmt.Errorf(
					"kdb: namespace %s: cannot make document %s version %s durable outside the delta log; "+
						"refusing to truncate",
					e.namespaceID, m.docID.String(), m.contentHash.Hex())
			}
			doc = loaded
		}
		e.memTable.Put(m.contentHash, document.EncodeBody(doc))
	}
	return e.flushBodies()
}

// flushBodies makes what has been written to the blob store durable.
func (e *ServerEngine) flushBodies() error {
	if _, err := e.memTable.Flush(0); err != nil {
		return err
	}
	if e.wal != nil {
		return e.wal.Sync()
	}
	return nil
}

// MaterializeBodies writes bodies (content hash to body) to the blob store and flushes it: the
// versions a squash catch-up brought, which no log segment holds. MaterializeLiveBodies is the
// whole live set; this is only what changed. Cold reads consult the blob store from here on.
func (e *ServerEngine) MaterializeBodies(bodies map[codec.Hash]string) error {
	if e.memTable == nil || e.config.IOShim == nil {
		return fmt.Errorf("kdb: namespace %s has no durable blob store to materialize bodies into", e.namespaceID)
	}
	defer e.bodiesExternal.Store(true)
	for h, body := range bodies {
		if e.memTable.Get(h) == nil {
			e.memTable.Put(h, []byte(body))
		}
	}
	if _, err := e.memTable.Flush(0); err != nil {
		return err
	}
	if e.wal != nil {
		return e.wal.Sync()
	}
	return nil
}

// SetBodiesExternal records that some of this namespace's document bodies live only in the blob
// store - set at open for a namespace bootstrapped from a snapshot - so cold reads look there
// whatever the history mode.
func (e *ServerEngine) SetBodiesExternal(on bool) { e.bodiesExternal.Store(on) }

// treeEntryRef pairs a document with the version the live tree names for
// it, which is the unit PrepareForTruncation has to make durable.
type treeEntryRef struct {
	docID       codec.UUID
	contentHash codec.Hash
}

// LiveBodiesDurable reports whether every version the live tree names is
// already in the blob store. For tests and for the inspect tooling: it is
// the invariant truncation depends on, so being able to check it directly
// is worth the small surface.
func (e *ServerEngine) LiveBodiesDurable() bool {
	if e.memTable == nil {
		return false
	}
	ok := true
	e.LiveTree().Walk(func(_ codec.UUID, h codec.Hash) bool {
		if e.memTable.Get(h) == nil {
			ok = false
			return false
		}
		return true
	})
	return ok
}

// CompactBlobStore merges the SSTables a run of memtable flushes has left
// behind, and reports what it reclaimed.
//
// Every flush writes another table holding whatever was hot at the time,
// and nothing merged them, so a namespace that rewrote the same documents
// kept a full copy per flush and its on-disk size grew with the number of
// flushes rather than with the data. That is the last structure whose size
// was a function of write history rather than of content - and it is why
// history=none could bound its delta log and still not bound its
// footprint.
//
// Deliberately not on the write path. Compaction rewrites everything it
// merges, so doing it inside maybeFlushMemtable would put an O(live data)
// write behind an ordinary commit. It belongs with the other maintenance -
// checkpointing, truncation - which is where EmbeddedKdbRuntime.Maintain
// calls it from, and where it cannot show up in a read or write benchmark.
//
// Applies under both history modes: SSTable accumulation is not a
// retention question, and a full-history namespace pays exactly the same
// duplication.
func (e *ServerEngine) CompactBlobStore() (sstable.CompactionResult, error) {
	return e.CompactBlobStoreContext(context.Background())
}

// CompactBlobStoreUpTo is CompactBlobStore for a caller that must stay bounded: it runs the merge
// that is due only when, once the memtable is flushed, that merge would read at most maxBytes of
// tables, and otherwise merges nothing and reports those bytes in Postponed.
//
// The store decides which tables the merge takes (sstable/tiering.go): usually a window of its
// newest, smallest runs, and the whole store only when what is newer has grown as large as the
// oldest run. So closing a large namespace still merges the few small tables its last session
// flushed - the cheap merge - and leaves a merge of the whole store to the next maintenance pass
// instead of making close time grow with the namespace.
func (e *ServerEngine) CompactBlobStoreUpTo(maxBytes int64) (sstable.CompactionResult, error) {
	if e.blobStore == nil || e.config.IOShim == nil {
		return sstable.CompactionResult{}, nil
	}
	if e.memTable != nil {
		if _, err := e.memTable.Flush(0); err != nil {
			return sstable.CompactionResult{}, err
		}
	}
	// Asked first, so a merge that would be postponed does not first pay for the reachability
	// walk below; the store asks again under its own lock, with the same bound.
	bytes, due := e.blobStore.PendingMerge(sstable.DefaultCompactionTrigger)
	if !due {
		return sstable.CompactionResult{}, nil
	}
	if bytes < 0 || bytes > maxBytes {
		return sstable.CompactionResult{Postponed: bytes}, nil
	}
	return e.blobStore.CompactContextUpTo(context.Background(), sstable.DefaultCompactionTrigger, e.reachableBlobKeys(), maxBytes)
}

// CompactBlobStoreContext is CompactBlobStore that abandons the merge, leaving every table as it
// was, when ctx is done. For a merge in the background of an open namespace, which closing it
// cancels rather than waits out.
func (e *ServerEngine) CompactBlobStoreContext(ctx context.Context) (sstable.CompactionResult, error) {
	if e.blobStore == nil || e.config.IOShim == nil {
		return sstable.CompactionResult{}, nil
	}
	// Anything still in memory first, and the order that follows is the
	// safety argument for the reachability predicate below.
	//
	// Flush swaps the active memtable out and installs a fresh one, so
	// every version committed *after* this point lands in a table that is
	// not an input to this compaction and cannot be dropped by it,
	// whatever the live tree says. Taking the live-tree snapshot after the
	// flush therefore cannot lose a concurrent write: the only versions
	// the snapshot can omit are ones that were superseded before it, which
	// is exactly what should be dropped.
	if e.memTable != nil {
		if _, err := e.memTable.Flush(0); err != nil {
			return sstable.CompactionResult{}, err
		}
	}
	return e.blobStore.CompactContext(ctx, sstable.DefaultCompactionTrigger, e.reachableBlobKeys())
}

// CompactBlobStoreAllContext is CompactBlobStoreContext as a major compaction: every table is
// merged into one whether or not a merge is due (sstable.LsmBlobStore.CompactAllContext).
func (e *ServerEngine) CompactBlobStoreAllContext(ctx context.Context) (sstable.CompactionResult, error) {
	if e.blobStore == nil || e.config.IOShim == nil {
		return sstable.CompactionResult{}, nil
	}
	// Flushed first, for the same reason CompactBlobStoreContext flushes first.
	if e.memTable != nil {
		if _, err := e.memTable.Flush(0); err != nil {
			return sstable.CompactionResult{}, err
		}
	}
	return e.blobStore.CompactAllContext(ctx, e.reachableBlobKeys())
}

// reachableBlobKeys reports which blob keys are still worth keeping, or
// nil when everything is.
//
// Under HistoryModeNone the blob store holds exactly one thing - document
// bodies (putTreeObject and putDocumentLocation both write only under the
// objects strategy, and none forces replay) - so what is reachable is
// precisely what the live tree names. A version the live tree no longer
// names is either still in a retained delta segment, where the ordinary
// cold path finds it, or past the retention window, where it is supposed
// to be gone. Either way the blob copy has no reader, and the blob copy is
// the only place a superseded version would otherwise live forever.
//
// Under HistoryModeFull the answer is nil, and deliberately so: there the
// store also holds tree objects and document locations, keyed in the same
// space, and every one of them exists to serve a read at some historical
// commit that this mode promises to keep serving. Nothing there is
// unreachable.
func (e *ServerEngine) reachableBlobKeys() func(codec.Hash) bool {
	if e.HistoryMode() != storage.HistoryModeNone {
		return nil
	}
	live := make(map[codec.Hash]struct{})
	e.LiveTree().Walk(func(_ codec.UUID, h codec.Hash) bool {
		live[h] = struct{}{}
		return true
	})
	// Attachment blobs packed into this store are kept by their own rule (embed's attachment
	// tables), which the live tree knows nothing about.
	var extra func(codec.Hash) bool
	if fn := e.extraReachable.Load(); fn != nil {
		extra = (*fn)()
	}
	return func(h codec.Hash) bool {
		if _, ok := live[h]; ok {
			return true
		}
		return extra != nil && extra(h)
	}
}

// SetExtraReachable adds a rule for blobs reachableBlobKeys must keep besides the live tree's -
// attachments. fn is called once per compaction and returns the predicate for it.
func (e *ServerEngine) SetExtraReachable(fn func() func(codec.Hash) bool) {
	e.extraReachable.Store(&fn)
}

// BlobMergeDue reports whether the SSTables hold a merge worth running under trigger - enough
// runs of similar size, or more runs than a lookup should search (sstable/tiering.go). What a
// background merge or a maintenance pass checks before starting one: a store may hold several
// runs of different sizes with nothing due.
func (e *ServerEngine) BlobMergeDue(trigger int) bool {
	if e.blobStore == nil {
		return false
	}
	_, due := e.blobStore.PendingMerge(trigger)
	return due
}

// BlobRunCount is how many runs this namespace's SSTables form - what a merge's trigger
// (sstable.DefaultCompactionTrigger) counts, since one merge writes several tables.
func (e *ServerEngine) BlobRunCount() int {
	if e.blobStore == nil {
		return 0
	}
	return e.blobStore.RunCount()
}

// BlobTableCount is how many SSTables this namespace currently has
// registered. For tests and for reporting; not on any hot path.
func (e *ServerEngine) BlobTableCount() int {
	if e.blobStore == nil {
		return 0
	}
	return len(e.blobStore.Tables())
}
