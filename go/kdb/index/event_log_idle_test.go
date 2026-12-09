package index

import (
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
)

// TestEventLogReleaseIdleKeepsAnswersExact: releasing a log's idle memory at random moments,
// to random small windows, never changes an answer. Every read still matches the reference
// replay or reports its history unavailable, and a read at the head is always answered.
func TestEventLogReleaseIdleKeepsAnswersExact(t *testing.T) {
	seeds := int64(12)
	if testing.Short() {
		seeds = 3
	}
	for _, window := range []int{-1, 40, 200} {
		for seed := int64(1); seed <= seeds; seed++ {
			for _, side := range []bool{false, true} {
				w := newPropWorld(t, seed*7919+int64(window), window)
				for round := 0; round < 15; round++ {
					w.run(100, side)
					keep := w.rng.Intn(24)
					w.log.releaseIdle(keep)
					if st := w.log.stats(); !st.Broken && st.Events > keep {
						t.Fatalf("seed %d window %d: %d events kept after releaseIdle(%d)", seed, window, st.Events, keep)
					}
					for i := 0; i < 10; i++ {
						w.read()
					}
				}
				if seed == 1 {
					t.Logf("window %d side %v: %d of %d historical reads served, %d unavailable",
						window, side, w.historicalServed, w.historical, w.unavailable)
				}
			}
		}
	}
}

// TestEventLogReleaseIdleGivesBackTheLoadsMemory: a load's full window and the capacity it grew
// go; the head state and the newest events stay, and later writes and reads carry on.
func TestEventLogReleaseIdleGivesBackTheLoadsMemory(t *testing.T) {
	w := newPropWorld(t, 42, DefaultHistoryEvents)
	for i := 0; i < 8_000; i++ {
		w.writes(w.appendMain())
	}
	w.log.needsRebuild() // bring the head state up to date, as releaseIdle does first
	head, hist := w.log.residentBytes()
	if hist < 1<<20 {
		t.Fatalf("history %d bytes after 8k commits of writes; the test needs a full window", hist)
	}
	freed := w.log.releaseIdle(IdleHistoryEvents)
	head2, hist2 := w.log.residentBytes()
	t.Logf("head %d -> %d bytes, history %d -> %d bytes, released %d", head, head2, hist, hist2, freed)
	if hist2 > int64(IdleHistoryEvents)*historyEventBytes*2 {
		t.Fatalf("history %d bytes after releaseIdle(%d)", hist2, IdleHistoryEvents)
	}
	if head2 > head {
		t.Fatalf("head state grew from %d to %d bytes", head, head2)
	}
	if freed <= 0 {
		t.Fatalf("released %d bytes", freed)
	}
	for i := 0; i < 200; i++ {
		if i%3 == 0 {
			w.writes(w.appendMain())
		}
		w.read()
	}
	// The last few commits are still answered from the window.
	var at codec.Hash = w.main[len(w.main)-2]
	if _, err := w.log.lookup(w.randKey(), &at); err != nil {
		t.Fatalf("read one commit behind the head after releaseIdle: %v", err)
	}
}
