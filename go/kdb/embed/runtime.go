package embed

import (
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/engine"
)

// EmbeddedKdbRuntime composes DAG + storage for embedded use.
type EmbeddedKdbRuntime struct {
	// attach is this runtime's attachment stores and settings (attachments.go).
	attach attachmentState

	// documentValueMaxBytes caps a write's document value (FileRuntimeOptions.DocumentValueMaxBytes);
	// documentValuesOn is whether the namespace has the document-values feature.
	documentValueMaxBytes int
	documentValuesOn      bool

	Catalog          string
	DAG              dag.CommitDAG
	Storage          storage.Adapter
	Schema           schema.KdbSchema
	DefaultNamespace string
	WriteBaseVersion *codec.Hash
	// DataRoot is set for file-backed runtimes (empty for pure memory).
	DataRoot string
	// ReadOnly marks a runtime opened under a shared directory lock alongside a writer in
	// another process. Every write path checks it; see AssertWritable.
	ReadOnly bool
	// deltaReader is this runtime's view of the durable commit log. Held so
	// maintenance paths (see MigrateHistoryStrategy) can walk the log
	// without reopening the storage handle behind the runtime's back.
	deltaReader storage.DeltaSegmentReader
	// shim is the platform I/O this namespace's segments live on. Held for
	// the same reason as deltaReader, and additionally because it is what
	// knows whether an archive tier exists - see RestoreFromArchive.
	shim storage.PlatformIOShim
	// refresh re-reads the writer's committed history onto this runtime's DAG. Non-nil only for
	// read-only runtimes, which are the only ones whose view can fall behind reality.
	refresh func() error
	release func()
	// storageClose flushes and seals the active delta segment and closes
	// the underlying storage engine handle (WAL final sync included) -
	// nil for a pure in-memory runtime. Deliberately best-effort and
	// never load-bearing for correctness (see kdb-spec-layer13 Component
	// 47 §4.4/§4.5): every commit is already durable at ack time, so a
	// failure here (or skipping it entirely via kill -9) never risks data
	// loss on the next open - it only means the next open pays for an
	// extra topological-replay pass instead of a fast sequential one, and
	// leaves one extra small segment on disk.
	storageClose func() error
	// closeHooks run once, before this namespace's storage closes - however it closes: Close,
	// Host.CloseNamespace (idle close) or Host.Close. See AddCloseHook.
	closeHooksMu  sync.Mutex
	closeHooks    []func()
	closeHooksRan bool
	// maintain writes a checkpoint and, under storage.HistoryModeNone,
	// reclaims the delta segments that are past both it and the retention
	// window. Nil for a runtime with nothing to reclaim - a read-only or
	// pure in-memory one. See Maintain.
	maintain func() (TruncationResult, error)
	// checkpointNow writes a checkpoint through the log as it stands, truncating nothing; nil for a
	// runtime with no log. See PersistSquash.
	checkpointNow func() error
	// peerFloor, when set, is the oldest moment an active replication peer is known to be caught
	// up to - see SetPeerRetentionFloor.
	peerFloor atomic.Pointer[func() (time.Time, bool)]
	// snapshot makes a snapshot bootstrap of this namespace durable; nil for a runtime with no
	// data root, where there is nothing to make durable.
	snapshot *snapshotSupport
	// txn decides cross-namespace transactions for the host this runtime belongs to. nil for a
	// runtime with no host (a pure in-memory one) - see TxnCoordinator.
	txn *TxnCoordinator
	// recovery is what open found in the delta log - see Recovery.
	recovery RecoveryReport
}

// TxnCoordinator is the cross-namespace transaction coordinator of the host this runtime was
// opened under, or nil for a runtime that has none. Every namespace a cross-namespace transaction
// touches must share one: the decision log that commits a group lives with the host.
func (rt *EmbeddedKdbRuntime) TxnCoordinator() *TxnCoordinator {
	if rt == nil {
		return nil
	}
	return rt.txn
}

// Maintain writes a checkpoint and reclaims what the retention window
// allows, and reports what it reclaimed.
//
// Safe and cheap to call at any time, on either history mode: under
// storage.HistoryModeFull it writes a checkpoint and deletes nothing,
// which is exactly what a checkpoint has always been. Under
// storage.HistoryModeNone it is how a long-running process keeps its
// footprint bounded rather than waiting for a clean shutdown that may
// never come - a server should call it on a timer.
//
// Errors are real here, unlike the best-effort checkpoint on close: a
// caller that asked for maintenance explicitly wants to know it did not
// happen.
func (rt *EmbeddedKdbRuntime) Maintain() (TruncationResult, error) {
	if err := rt.AssertWritable(); err != nil {
		return TruncationResult{}, err
	}
	var res TruncationResult
	if rt.maintain != nil {
		var err error
		if res, err = rt.maintain(); err != nil {
			return res, err
		}
	}
	// Attachment blobs: deltas for replaced versions, and the ones nothing keeps.
	if _, err := rt.CompactAttachments(rt.DefaultNamespace); err != nil {
		return res, err
	}
	return res, nil
}

// CompactHistory reclaims now, whatever this namespace's reclaim mode says,
// and reports what it freed.
//
// This is the explicit ask that storage.ReclaimManual exists to wait for,
// and it is the destructive operation in the whole history-mode story - the
// one-way door. Switching a namespace between history modes moves a marker
// and destroys nothing; *this* deletes segments, and under history=none
// what it deletes is gone. A caller offering it to a human should say so
// here rather than on the mode switch, which is the harmless half.
//
// A no-op under history=full, which reclaims no segments by definition; it
// still writes a checkpoint and compacts the blob store, which is what a
// full-history namespace's maintenance has always done.
func (rt *EmbeddedKdbRuntime) CompactHistory() (TruncationResult, error) {
	if err := rt.AssertWritable(); err != nil {
		return TruncationResult{}, err
	}
	if rt.maintain == nil {
		return TruncationResult{}, nil
	}
	// Force a reclaiming pass by lifting the mode for the duration of it.
	// Restored afterwards, including on the error path: a compaction that
	// failed halfway must not leave the namespace quietly reclaiming from
	// then on, which would be the opposite of what manual was chosen for.
	eng, ok := rt.Storage.(*engine.ServerEngine)
	if !ok {
		return rt.maintain()
	}
	previous := eng.ReclaimMode()
	eng.SetReclaimMode(storage.ReclaimImmediate)
	defer eng.SetReclaimMode(previous)
	return rt.maintain()
}

// ReclaimMode reports how eagerly this namespace reclaims.
func (rt *EmbeddedKdbRuntime) ReclaimMode() storage.ReclaimMode {
	eng, ok := rt.Storage.(*engine.ServerEngine)
	if !ok {
		return storage.DefaultReclaimMode
	}
	return eng.ReclaimMode()
}

// SetReclaimMode changes how eagerly this namespace reclaims, on a running
// runtime. In force from the next maintenance pass.
//
// Moving to storage.ReclaimManual stops future reclamation; it does not and
// cannot undo reclamation that has already happened.
func (rt *EmbeddedKdbRuntime) SetReclaimMode(r storage.ReclaimMode) error {
	if err := rt.AssertWritable(); err != nil {
		return err
	}
	eng, ok := rt.Storage.(*engine.ServerEngine)
	if !ok {
		return errors.New("kdb: this runtime has no engine that reclaims")
	}
	eng.SetReclaimMode(r)
	return nil
}

// ErrReadOnly is returned by every write path on a runtime opened with ReadOnly.
var ErrReadOnly = errors.New("kdb: runtime is open read-only")

// AssertWritable returns ErrReadOnly if this runtime may not be written to. Write paths call it
// at their entry point rather than relying on the storage engine to fail: a read-only runtime
// has no WAL and no delta writer, so a write that got past this would fail somewhere deep with
// an error that describes a missing component instead of the actual reason.
func (r *EmbeddedKdbRuntime) AssertWritable() error {
	if r != nil && r.ReadOnly {
		return ErrReadOnly
	}
	return nil
}

// Refresh re-reads the writer's committed history, advancing a read-only runtime's view to
// whatever has been made durable since it last looked. A no-op on a writable runtime, whose own
// commits keep it current by construction.
//
// A reader's view is always a snapshot of some past moment - there is no way to be continuously
// current with another process - so callers that need a freshness bound should Refresh on their
// own cadence and treat "how stale may this be" as an explicit part of their contract rather
// than an accident of timing.
func (r *EmbeddedKdbRuntime) Refresh() error {
	if r == nil || r.refresh == nil {
		return nil
	}
	return r.refresh()
}

// Close performs an orderly shutdown: flush and seal the active delta
// segment and close the storage engine handle (storageClose - a no-op
// for a pure in-memory runtime), then free file-runtime resources (the
// directory lock), in that order. See kdb-spec-layer13 Component 47 §4.5:
// this whole sequence is an optimization, never a correctness dependency
// - every acked commit is already durable, so skipping this entirely
// (kill -9, or a panic before Close runs) is always safe to replay from,
// just slower to open next time.
//
// Named Close rather than Release: gomobile's iOS binding generates an Objective-C class per
// exported type, and Release collides with Objective-C ARC's reserved -release selector, which
// breaks the iOS bind entirely (see docs/kdb-spec-layer12-execution-plan.md's Phase 0 spike).
func (r *EmbeddedKdbRuntime) Close() {
	if r == nil {
		return
	}
	r.runCloseHooks()
	if r.storageClose != nil {
		if err := r.storageClose(); err != nil {
			log.Printf("kdb: close: flushing/sealing storage for namespace %s: %v (safe to ignore - "+
				"nothing here is required for correctness, see EmbeddedKdbRuntime.storageClose)",
				r.DefaultNamespace, err)
		}
		r.storageClose = nil
	}
	if r.release != nil {
		r.release()
		r.release = nil
	}
}

// AddCloseHook registers f to run once, before this runtime's storage is closed and its data
// directory lock released, on every path that closes it. It is for state kept beside the
// namespace's storage - the index snapshots - that must be written out while the directory is
// still this process's, and never after. A hook added after the runtime closed runs at once.
func (r *EmbeddedKdbRuntime) AddCloseHook(f func()) {
	r.closeHooksMu.Lock()
	if r.closeHooksRan {
		r.closeHooksMu.Unlock()
		f()
		return
	}
	r.closeHooks = append(r.closeHooks, f)
	r.closeHooksMu.Unlock()
}

// runCloseHooks runs the registered close hooks, once, in registration order.
func (r *EmbeddedKdbRuntime) runCloseHooks() {
	if r == nil {
		return
	}
	r.closeHooksMu.Lock()
	if r.closeHooksRan {
		r.closeHooksMu.Unlock()
		return
	}
	r.closeHooksRan = true
	hooks := r.closeHooks
	r.closeHooks = nil
	r.closeHooksMu.Unlock()
	for _, f := range hooks {
		f()
	}
}

// SetPeerRetentionFloor makes history truncation keep every commit newer than floor() reports:
// the oldest point an active replication peer is known to have caught up to. Without it a
// history=none namespace deletes, on its own schedule, commits a peer that is merely behind has
// not received yet - and that peer can then only catch up by snapshot. floor reporting false
// means no active peer constrains retention.
func (r *EmbeddedKdbRuntime) SetPeerRetentionFloor(floor func() (time.Time, bool)) {
	r.peerFloor.Store(&floor)
}

// withPeerFloor widens window so it keeps everything since the peer floor, if one is set. The
// window is a floor on retention, so widening it is always safe; it never narrows.
func (r *EmbeddedKdbRuntime) withPeerFloor(window storage.RetentionWindow, now time.Time) storage.RetentionWindow {
	p := r.peerFloor.Load()
	if p == nil {
		return window
	}
	since, ok := (*p)()
	if !ok {
		return window
	}
	keep := now.Sub(since)
	if keep <= 0 {
		return window
	}
	w := window.Resolve()
	if w.Duration < keep {
		w.Duration = keep
	}
	return w
}

// MaxDocumentValueBytes is the largest document value any namespace may allow: values are for
// small secrets and keys, carried inline with their document, never for files (use attachments).
const MaxDocumentValueBytes = 256 << 10

// DefaultDocumentValueMaxBytes is the cap a deployment that turns values on without naming one
// gets.
const DefaultDocumentValueMaxBytes = 64 << 10

// DocumentValueMaxBytes is the cap on a write's document value, 0 when this runtime takes none.
func (rt *EmbeddedKdbRuntime) DocumentValueMaxBytes() int { return rt.documentValueMaxBytes }

// DocumentValuesOn reports whether the namespace's documents may carry values: its marker records
// the feature.
func (rt *EmbeddedKdbRuntime) DocumentValuesOn() bool { return rt.documentValuesOn }
