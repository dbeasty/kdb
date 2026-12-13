package backup_test

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/backup"
	"github.com/limidus/kdb/go/kdb/codec"
)

// A namespace's head is not in its log the instant it becomes the head: the commit is made the
// head first and its record is then appended by the log writer's own goroutine. A backup cut at a
// head it had just read (the online database backup) looked for that commit straight away, did not
// find it about one time in three under load, and failed with "is not in its log".
//
// These reproduce that window on purpose, by holding the head's frame back from the file: the
// backup must wait for it, and must record nothing if it never comes.

// bkHoldBackHead writes n commits, then removes the last one's frame from the segment file. It
// returns the last commit, the file, and the bytes removed.
func bkHoldBackHead(t *testing.T, root string, n int) (head codec.Hash, path string, held []byte) {
	t.Helper()
	commits := bkRun(t, root, bkOptions{}, 0, n)
	segs := bkSegments(t, root)
	if len(segs) != 1 {
		t.Fatalf("want one segment, got %d", len(segs))
	}
	path = segs[0]
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	offs := frameOffsets(raw)
	if len(offs) != n {
		t.Fatalf("want %d frames, got %d", n, len(offs))
	}
	last := offs[n-1]
	held = append([]byte(nil), raw[last:frameEnd(raw, last)]...)
	if err := os.WriteFile(path, raw[:last], 0o644); err != nil {
		t.Fatal(err)
	}
	return commits[n-1], path, held
}

func TestBackupCutAtHeadWaitsForTheHeadToBeLogged(t *testing.T) {
	root := t.TempDir()
	head, path, held := bkHoldBackHead(t, root, 4)

	// The log writer catches up a moment later.
	wrote := make(chan error, 1)
	go func() {
		time.Sleep(150 * time.Millisecond)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			wrote <- err
			return
		}
		_, err = f.Write(held)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		wrote <- err
	}()

	store := &backup.DirStore{Root: t.TempDir()}
	m, err := backup.CreateWithOptions(bkShim(t, root), bkNS, store, "", backup.CreateOptions{
		Cut: &backup.Cut{Head: head, ByHead: true},
	})
	if werr := <-wrote; werr != nil {
		t.Fatal(werr)
	}
	if err != nil {
		t.Fatalf("backup cut at a head whose frame arrived 150 ms later: %v", err)
	}
	if m.CommitCount != 4 {
		t.Fatalf("backup holds %d commits, want all 4 up to the head", m.CommitCount)
	}
}

func TestBackupCutAtHeadThatNeverArrivesRecordsNothing(t *testing.T) {
	root := t.TempDir()
	head, _, _ := bkHoldBackHead(t, root, 4)

	store := &backup.DirStore{Root: t.TempDir()}
	start := time.Now()
	_, err := backup.CreateWithOptions(bkShim(t, root), bkNS, store, "", backup.CreateOptions{
		Cut:      &backup.Cut{Head: head, ByHead: true},
		HeadWait: 200 * time.Millisecond,
	})
	if !errors.Is(err, backup.ErrHeadNotLogged) {
		t.Fatalf("want ErrHeadNotLogged, got %v", err)
	}
	if waited := time.Since(start); waited < 200*time.Millisecond {
		t.Fatalf("gave up after %v, before the 200 ms it was given", waited)
	}
	// Three commits are in the log, but they are not the instant asked for: no backup of them.
	if ids, _ := backup.ListBackups(store, bkNS); len(ids) != 0 {
		t.Fatalf("a refused backup was recorded: %v", ids)
	}
}

// The cut is at the head, not at the end of the log: what was written after the head is left out.
func TestBackupCutAtHeadLeavesOutLaterCommits(t *testing.T) {
	root := t.TempDir()
	commits := bkRun(t, root, bkOptions{}, 0, 6)

	store := &backup.DirStore{Root: t.TempDir()}
	m, err := backup.CreateWithOptions(bkShim(t, root), bkNS, store, "", backup.CreateOptions{
		Cut: &backup.Cut{Head: commits[3], ByHead: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.CommitCount != 4 {
		t.Fatalf("backup holds %d commits, want the 4 up to its head", m.CommitCount)
	}
}

// A backup of many namespaces reaches some of them long after their heads were read, and the log
// may have rotated since. A head several segments back is found at once, not waited for.
func TestBackupCutAtHeadInAnOlderSegmentDoesNotWait(t *testing.T) {
	root := t.TempDir()
	old := bkRun(t, root, bkOptions{}, 0, 3)
	bkRun(t, root, bkOptions{}, 1, 3) // every open starts a fresh segment
	bkRun(t, root, bkOptions{}, 2, 3)

	store := &backup.DirStore{Root: t.TempDir()}
	start := time.Now()
	m, err := backup.CreateWithOptions(bkShim(t, root), bkNS, store, "", backup.CreateOptions{
		Cut:      &backup.Cut{Head: old[2], ByHead: true},
		HeadWait: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("took %v: it waited for a head that was already in the log", took)
	}
	if m.CommitCount != 3 {
		t.Fatalf("backup holds %d commits, want the 3 up to its head", m.CommitCount)
	}
}
