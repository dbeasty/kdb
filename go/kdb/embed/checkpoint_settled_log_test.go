package embed

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
)

// A checkpoint outlives the process, so it may describe only what the delta log durably holds.
// These tests put one in each gap between a commit being visible and being logged, kill the
// process there, and check that the last acknowledged version is what comes back.

const settledDocID = "00020000-0000-0000-0000-000000000000"

type settledStore struct {
	t   *testing.T
	dir string
	rt  *EmbeddedKdbRuntime
}

// openSettledStore holds v1, checkpointed by a clean close, and v2, acknowledged since.
func openSettledStore(t *testing.T) *settledStore {
	t.Helper()
	s := &settledStore{t: t, dir: t.TempDir()}
	s.rt = s.open(s.dir)
	s.mustPut(1)
	s.rt.Close()
	s.rt = s.open(s.dir)
	s.mustPut(2)
	return s
}

func (s *settledStore) open(dir string) *EmbeddedKdbRuntime {
	s.t.Helper()
	rt, err := OpenFileRuntimeWithOptions(dir, "app", "app/docs", schema.None(), FileRuntimeOptions{})
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(rt.Close)
	return rt
}

func (s *settledStore) put(n int) error {
	_, err := PutJSONDocument(s.rt, "app/docs", fmt.Sprintf(`{"id":%q,"v":%d}`, settledDocID, n))
	return err
}

func (s *settledStore) mustPut(n int) {
	s.t.Helper()
	if err := s.put(n); err != nil {
		s.t.Fatal(err)
	}
}

// replaceLogWriter puts w between the commit log and the segment. Call it with the log idle.
func (s *settledStore) replaceLogWriter(wrap func(storage.DeltaSegmentWriter) storage.DeltaSegmentWriter) {
	log := s.rt.DAG.(*PersistingCommitDAG).log
	log.writer = wrap(log.writer)
}

// afterKill opens what a kill at this moment would leave: the files as they are, no shutdown.
func (s *settledStore) afterKill() *EmbeddedKdbRuntime {
	s.t.Helper()
	dir := filepath.Join(s.t.TempDir(), "killed")
	if err := os.CopyFS(dir, os.DirFS(s.dir)); err != nil {
		s.t.Fatal(err)
	}
	return s.open(dir)
}

func (s *settledStore) wantBody(rt *EmbeddedKdbRuntime, n int) {
	s.t.Helper()
	id, err := codec.ParseUUID(settledDocID)
	if err != nil {
		s.t.Fatal(err)
	}
	head, err := rt.DAG.Head()
	if err != nil {
		s.t.Fatal(err)
	}
	c, err := rt.DAG.GetCommitOrThrow(head)
	if err != nil {
		s.t.Fatal(err)
	}
	d, err := rt.Storage.GetDocument("app/docs", id, c.DocumentTreeHash)
	if err != nil {
		s.t.Fatal(err)
	}
	if d == nil {
		s.t.Fatalf("the document is gone; version %d was acknowledged", n)
	}
	if want := fmt.Sprintf(`{"id":%q,"v":%d}`, settledDocID, n); d.JSON != want {
		s.t.Fatalf("got %s, want %s", d.JSON, want)
	}
}

type stalledWriter struct {
	storage.DeltaSegmentWriter
	entered, release chan struct{}
}

func (w *stalledWriter) Append(r storage.DeltaRecord) (int64, error) {
	w.entered <- struct{}{}
	<-w.release
	return w.DeltaSegmentWriter.Append(r)
}

// The head is visible and its frame is still in the log writer's hands.
func TestCheckpointWaitsForTheHeadToReachTheLog(t *testing.T) {
	s := openSettledStore(t)
	w := &stalledWriter{entered: make(chan struct{}, 1), release: make(chan struct{})}
	s.replaceLogWriter(func(next storage.DeltaSegmentWriter) storage.DeltaSegmentWriter {
		w.DeltaSegmentWriter = next
		return w
	})
	release := sync.OnceFunc(func() { close(w.release) })
	t.Cleanup(release) // before the store's own cleanup, whose Close waits for the log
	put := make(chan error, 1)
	go func() { put <- s.put(3) }()
	<-w.entered

	maintained := make(chan error, 1)
	go func() { _, err := s.rt.Maintain(); maintained <- err }()
	select {
	case err := <-maintained:
		t.Errorf("the checkpoint (%v) did not wait for the commit it describes", err)
		maintained <- err
	case <-time.After(300 * time.Millisecond):
	}
	s.wantBody(s.afterKill(), 2)

	release()
	if err := <-put; err != nil {
		t.Fatal(err)
	}
	if err := <-maintained; err != nil {
		t.Fatalf("maintenance once the log caught up: %v", err)
	}
	s.wantBody(s.afterKill(), 3)
}

// The next commit's documents are in the live tree and the commit is not in the graph yet.
func TestCheckpointUsesItsOwnHeadsTree(t *testing.T) {
	s := openSettledStore(t)
	id, err := codec.ParseUUID(settledDocID)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := document.FromJSONWithID(id, fmt.Sprintf(`{"id":%q,"v":3}`, settledDocID))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.rt.Storage.PutDocument("app/docs", doc); err != nil {
		t.Fatal(err)
	}
	if _, err := s.rt.Storage.CommitTree("app/docs", codec.Hash{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.rt.Maintain(); err != nil && !errors.Is(err, ErrCheckpointDeferred) {
		t.Fatal(err)
	}
	after := s.afterKill()
	s.wantBody(after, 2)
	// Every write builds on the live tree, so a wrong one shows in the next commit.
	if _, err := PutJSONDocument(after, "app/docs", `{"id":"00030000-0000-0000-0000-000000000000"}`); err != nil {
		t.Fatal(err)
	}
	s.wantBody(after, 2)
}

type failingWriter struct{ storage.DeltaSegmentWriter }

var errDiskFull = errors.New("no space left on device")

func (failingWriter) Append(storage.DeltaRecord) (int64, error) { return 0, errDiskFull }

// A write the log refused was reported as failed. Neither maintenance nor an orderly close may
// make a checkpoint of it.
func TestNoCheckpointOfAWriteTheLogRefused(t *testing.T) {
	s := openSettledStore(t)
	s.replaceLogWriter(func(next storage.DeltaSegmentWriter) storage.DeltaSegmentWriter { return failingWriter{next} })
	if err := s.put(3); !errors.Is(err, errDiskFull) {
		t.Fatalf("put on a full disk: %v", err)
	}
	if _, err := s.rt.Maintain(); !errors.Is(err, errDiskFull) {
		t.Errorf("maintenance after the log failed: %v", err)
	}
	s.wantBody(s.afterKill(), 2)
	s.rt.Close()
	s.wantBody(s.open(s.dir), 2)
}

// A commit appended to the graph whose writer never queued it.
func TestNoCheckpointOfAHeadThatWasNeverQueued(t *testing.T) {
	defer func(d time.Duration) { maxQueueWait = d }(maxQueueWait)
	maxQueueWait = 20 * time.Millisecond
	s := openSettledStore(t)
	p := s.rt.DAG.(*PersistingCommitDAG)
	s.rt.DAG = p.Delegate() // appends without queueing
	s.mustPut(3)
	s.rt.DAG = p
	if _, err := s.rt.Maintain(); err == nil {
		t.Error("a checkpoint was written of a head the log will never hold")
	}
	s.wantBody(s.afterKill(), 2)
}

// Under async durability a record is acknowledged before it is synced, and a checkpoint is
// synced: without syncing the log first, a power cut could keep the second and lose the first.
func TestLogSyncFlushesUnderAsyncDurability(t *testing.T) {
	w := &fakeSegmentWriter{}
	c := newCommitLogWriter(w, storage.DurabilityAsync, time.Hour)
	for i := range 3 {
		if err := c.Enqueue(rec(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Sync(); err != nil {
		t.Fatal(err)
	}
	if got, flushes := w.snapshot(); len(got) != 3 || flushes == 0 {
		t.Fatalf("after Sync: %d records appended, %d flushes", len(got), flushes)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Sync(); err != nil {
		t.Fatalf("Sync on a drained log: %v", err)
	}
}
