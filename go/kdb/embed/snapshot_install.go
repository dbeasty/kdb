package embed

import (
	"errors"
	"fmt"
	"github.com/limidus/kdb/go/kdb/codec"

	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/engine"
)

// snapshotSupport is what a file-backed namespace needs to make a peer-sync snapshot bootstrap
// survive restart. See CanInstallSnapshot and PersistSnapshot.
type snapshotSupport struct {
	dag                 *dag.InMemoryCommitDag
	store               storage.Adapter
	shim                storage.PlatformIOShim
	dataRoot            string
	namespaceID         string
	checkpointsDisabled bool
}

// ErrSnapshotNeedsFreshNamespace refuses a snapshot bootstrap of a namespace that already has
// history: the snapshot's root has no parents here, so the log cannot describe anything before
// it, and the only safe starting point is a log with nothing in it.
var ErrSnapshotNeedsFreshNamespace = errors.New("kdb: a snapshot can only bootstrap a namespace that has never had a commit")

// CanInstallSnapshot reports whether a peer's snapshot can be installed into this namespace
// durably - checked before anything is written, so a refusal leaves the namespace untouched.
// A memory runtime always can: there is nothing to make durable.
func (r *EmbeddedKdbRuntime) CanInstallSnapshot() error {
	s := r.snapshot
	if s == nil {
		if r.DataRoot != "" {
			return errors.New("kdb: a read-only namespace cannot be bootstrapped")
		}
		return nil
	}
	if s.checkpointsDisabled {
		return errors.New("kdb: a snapshot bootstrap is recorded only by the checkpoint, and checkpoints are disabled for this namespace")
	}
	if _, ok := s.store.(*engine.ServerEngine); !ok {
		return fmt.Errorf("kdb: namespace %s's storage cannot hold a snapshot durably", s.namespaceID)
	}
	if s.dag.CommitCount() > 1 {
		return ErrSnapshotNeedsFreshNamespace
	}
	return nil
}

// PersistSnapshot makes an installed snapshot durable. The documents and root commit are already
// in storage and the DAG (peersync.InstallSnapshot put them there), with main not yet moved to
// root - this is called before that, so the snapshot is served only once it has returned. It
// writes the documents' bodies to the blob store, a checkpoint claiming them as the state before
// the log's first segment, and the namespace marker that makes open refuse to proceed without
// that checkpoint.
//
// In that order: a crash before the checkpoint leaves a namespace that opens empty and can be
// bootstrapped again; after it, one that opens bootstrapped.
func (r *EmbeddedKdbRuntime) PersistSnapshot(root document.Commit) error {
	s := r.snapshot
	if s == nil {
		return nil
	}
	eng, ok := s.store.(*engine.ServerEngine)
	if !ok {
		return fmt.Errorf("kdb: namespace %s's storage cannot hold a snapshot durably", s.namespaceID)
	}
	if err := eng.MaterializeLiveBodies(); err != nil {
		return err
	}
	var heads [][]byte
	for _, h := range s.dag.ShallowRoots() {
		if c, err := s.dag.GetCommitOrThrow(h); err == nil {
			if payload, err := c.ToPayloadBytes(); err == nil {
				heads = append(heads, payload)
			}
		}
	}
	// Main is recorded at the root although it is not there yet: the caller moves it only after
	// this returns, so that nothing reads the snapshot before it is durable. A crash between the
	// two opens the namespace bootstrapped, which is what the checkpoint says it is.
	state := s.dag.CheckpointSnapshot()
	for i := range state.Branches {
		if state.Branches[i].Name == "main" {
			state.Branches[i].HeadHash = root.Hash
		}
	}
	if err := writeCheckpoint(s.shim, namespaceCheckpoint{
		NamespaceID:     s.namespaceID,
		ThroughSequence: -1, // the snapshot is the state before the first segment
		FloorSequence:   0,
		State:           state,
		LiveTree:        eng.LiveTree(),
		HeadCommits:     heads,
	}); err != nil {
		return err
	}
	return updateNamespaceMeta(s.dataRoot, s.namespaceID, func(meta *namespaceMeta, _ bool) (bool, error) {
		meta.NamespaceID = s.namespaceID
		for _, existing := range meta.ShallowRoots {
			if existing == root.Hash.Hex() {
				return false, nil
			}
		}
		meta.ShallowRoots = append(meta.ShallowRoots, root.Hash.Hex())
		meta.BodiesExternal = true
		return true, nil
	})
}

// RecordShallowRoots rewrites the namespace marker's shallow roots to roots: the history horizons
// that remain after history below a snapshot or a graft was fetched back (peersync.Deepen). Empty
// means the namespace's history is whole again - a full replay from genesis rebuilds it - so open
// stops requiring the snapshot's checkpoint. The marker keeps recording that bodies may be
// external.
//
// A root the marker already lists keeps its kind. A new one - a horizon deeper in some root's
// history - is a snapshot root whenever the namespace has any, which at worst makes open require a
// checkpoint it has anyway; in a namespace with only grafts it is a graft.
func (r *EmbeddedKdbRuntime) RecordShallowRoots(roots []codec.Hash) error {
	s := r.snapshot
	if s == nil {
		return nil // a memory runtime has no marker to keep
	}
	return updateNamespaceMeta(s.dataRoot, s.namespaceID, func(meta *namespaceMeta, _ bool) (bool, error) {
		meta.NamespaceID = s.namespaceID
		grafts := map[string]bool{}
		for _, h := range meta.GraftRoots {
			grafts[h] = true
		}
		newAreGrafts := len(meta.ShallowRoots) == 0 && len(meta.GraftRoots) > 0
		meta.ShallowRoots, meta.GraftRoots = nil, nil
		for _, h := range roots {
			if hex := h.Hex(); grafts[hex] || (newAreGrafts && !grafts[hex]) {
				meta.GraftRoots = append(meta.GraftRoots, hex)
			} else {
				meta.ShallowRoots = append(meta.ShallowRoots, hex)
			}
		}
		meta.BodiesExternal = true
		return true, nil
	})
}

// RecordGraft adds root to the namespace marker's grafted roots (peersync.Graft), before the root
// is logged: a replay that meets it must admit it without its parents.
func (r *EmbeddedKdbRuntime) RecordGraft(root codec.Hash) error {
	s := r.snapshot
	if s == nil {
		return nil
	}
	return updateNamespaceMeta(s.dataRoot, s.namespaceID, func(meta *namespaceMeta, _ bool) (bool, error) {
		meta.NamespaceID = s.namespaceID
		meta.BodiesExternal = true
		for _, existing := range meta.GraftRoots {
			if existing == root.Hex() {
				return true, nil
			}
		}
		meta.GraftRoots = append(meta.GraftRoots, root.Hex())
		if eng, ok := s.store.(*engine.ServerEngine); ok {
			eng.SetBodiesExternal(true)
		}
		return true, nil
	})
}

// PersistSquash makes a squash catch-up durable (peersync.InstallSquash): root is now main's head
// and a shallow root, and changed are the bodies the squash brought, which no log segment holds.
// It writes those bodies to the blob store, then a checkpoint through the current log position
// with main at root, then the namespace marker naming root as a snapshot-kind shallow root - so
// open requires a checkpoint rather than replaying the log alone, which would rebuild the head the
// squash left and lose everything written on top of root.
//
// In that order, as PersistSnapshot's: a crash before the checkpoint leaves the namespace at its
// previous head, which the next sync squashes again.
func (r *EmbeddedKdbRuntime) PersistSquash(root document.Commit, changed map[codec.Hash]string) error {
	s := r.snapshot
	if s == nil {
		return nil
	}
	if s.checkpointsDisabled {
		return errors.New("kdb: a squash catch-up is recorded only by a checkpoint, and checkpoints are disabled for this namespace")
	}
	eng, ok := s.store.(*engine.ServerEngine)
	if !ok || r.checkpointNow == nil {
		return fmt.Errorf("kdb: namespace %s's storage cannot hold a squash catch-up durably", s.namespaceID)
	}
	if err := eng.MaterializeBodies(changed); err != nil {
		return err
	}
	if err := r.checkpointNow(); err != nil {
		return err
	}
	return updateNamespaceMeta(s.dataRoot, s.namespaceID, func(meta *namespaceMeta, _ bool) (bool, error) {
		meta.NamespaceID = s.namespaceID
		meta.BodiesExternal = true
		for _, existing := range meta.ShallowRoots {
			if existing == root.Hash.Hex() {
				return true, nil
			}
		}
		meta.ShallowRoots = append(meta.ShallowRoots, root.Hash.Hex())
		return true, nil
	})
}
