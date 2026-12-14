package dag

import "testing"

// A peer's commit joins what a checkpoint describes when it is marked logged, which is before it
// is queued, so it is awaited from then on; one put back to unlogged is left out again.
func TestAPeersCommitIsAwaitedFromMarkLogged(t *testing.T) {
	d, err := NewInMemoryCommitDag("app/docs")
	if err != nil {
		t.Fatal(err)
	}
	d.TrackLogQueue(func() error { return nil })
	head, err := d.Head()
	if err != nil {
		t.Fatal(err)
	}
	d.MarkUnlogged(head)
	if d.IsAwaitingLog(head) {
		t.Fatal("an unlogged commit is awaited")
	}
	d.MarkLogged(head)
	if !d.IsAwaitingLog(head) {
		t.Fatal("a commit about to be queued is not awaited")
	}
	d.MarkUnlogged(head)
	if d.IsAwaitingLog(head) {
		t.Fatal("a commit put back to unlogged is still awaited")
	}
	d.MarkLogged(head)
	d.NoteQueuedForLog(head)
	if got := d.AwaitingLog(); len(got) != 0 {
		t.Fatalf("awaited after being queued: %v", got)
	}
}
