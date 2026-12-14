package dag

import "github.com/limidus/kdb/go/kdb/codec"

// Commits published in the graph and not yet queued on the namespace's delta log.
//
// A commit becomes main's head under mu, and only then does its writer hand it to the commit log,
// which frames, appends and syncs it from a goroutine of its own. In between the head is real and
// the log has never heard of it. Nothing that reads the graph minds - except a checkpoint, which
// outlives the process: one that describes such a commit, followed by a kill before the frame is
// written, reopens on a head whose documents exist nowhere, hiding the acknowledged versions they
// replaced.
//
// So a checkpoint waits for the log to catch up with what it describes (embed's
// saveCheckpointThrough). Queued commits it can wait for by syncing the log, which is written in
// queue order; these marks are the part the log cannot know about.

// TrackLogQueue has this DAG mark what it appends until NoteQueuedForLog, and hold settle, which
// returns once every commit in the graph when it was called is durable in the log. For the wrapper
// that owns the log; a DAG without one marks nothing.
func (d *InMemoryCommitDag) TrackLogQueue(settle func() error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.settleLog = settle
}

// SettleLog returns once the delta log durably holds every commit that was in the graph when it
// was called, or says why it cannot. A no-op for a DAG nothing logs.
func (d *InMemoryCommitDag) SettleLog() error {
	d.mu.RLock()
	settle := d.settleLog
	d.mu.RUnlock()
	if settle == nil {
		return nil
	}
	return settle()
}

// markAwaitingLogLocked marks h as published and not queued. Must hold mu, and be called before
// the commit is visible to anyone who takes it next.
func (d *InMemoryCommitDag) markAwaitingLogLocked(h codec.Hash) {
	if d.settleLog == nil {
		return
	}
	d.awaitingMu.Lock()
	if d.awaitingLog == nil {
		d.awaitingLog = make(map[codec.Hash]struct{})
	}
	d.awaitingLog[h] = struct{}{}
	d.awaitingMu.Unlock()
}

// NoteQueuedForLog records that h has its place in the log's queue.
func (d *InMemoryCommitDag) NoteQueuedForLog(h codec.Hash) {
	d.awaitingMu.Lock()
	delete(d.awaitingLog, h)
	d.awaitingMu.Unlock()
}

// AwaitingLog lists the commits published and not yet queued.
func (d *InMemoryCommitDag) AwaitingLog() []codec.Hash {
	d.awaitingMu.Lock()
	defer d.awaitingMu.Unlock()
	if len(d.awaitingLog) == 0 {
		return nil
	}
	out := make([]codec.Hash, 0, len(d.awaitingLog))
	for h := range d.awaitingLog {
		out = append(out, h)
	}
	return out
}

// IsAwaitingLog reports whether h is published and not yet queued.
func (d *InMemoryCommitDag) IsAwaitingLog(h codec.Hash) bool {
	d.awaitingMu.Lock()
	defer d.awaitingMu.Unlock()
	_, ok := d.awaitingLog[h]
	return ok
}
