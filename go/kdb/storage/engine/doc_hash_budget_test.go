package engine

import (
	"math/rand"
	"sync"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
)

// A budget too small for 64 shards is still the budget. Each shard used to be given 64 KiB whatever
// the store's share was, so the least any namespace could hold was 4 MiB: a pool divided over 800
// namespaces was overshot six times before the first version was evicted.
func TestSmallDocumentBudgetIsHonoured(t *testing.T) {
	for _, budget := range []int64{64 << 10, 180 << 10, 1 << 20, 8 << 20} {
		s := newShardedDocByHashStore(0)
		s.SetBudget(budget)
		for n := 0; n < 30_000; n++ {
			s.Put(hashN(n), bodyFor(n, 700))
		}
		if live := s.LiveBytes(); live > budget {
			t.Errorf("budget %d: %d live bytes", budget, live)
		}
		// What it occupies on top: dead bodies awaiting compaction, the unfilled chunk of each
		// shard, slots and index.
		if got := s.ResidentBytes(); got > 2*budget+128<<10 {
			t.Errorf("budget %d: occupies %d bytes", budget, got)
		}
		if live := s.LiveBytes(); live < budget/2 {
			t.Errorf("budget %d: only %d live bytes, evicting far more than it has to", budget, live)
		}
		// The versions kept are the latest.
		if _, ok := s.Get(hashN(29_999)); !ok {
			t.Errorf("budget %d: the version just written is gone", budget)
		}
	}
}

func TestDocShardsFollowTheBudget(t *testing.T) {
	const k = minDocHashShardBudgetBytes
	for _, tc := range []struct {
		budget int64
		inUse  int
		want   int
	}{
		{0, 1, 64}, {1, 64, 1}, {k, 64, 1}, {2*k - 1, 64, 1}, {2 * k, 64, 2}, {180 << 10, 64, 2},
		{64 * k, 64, 64}, {1 << 40, 64, 64},
		// Growing waits for half as much again; shrinking does not.
		{4 * k, 2, 2}, {6 * k, 2, 4}, {4 * k, 4, 4}, {4*k - 1, 4, 2}, {96 * k, 1, 64},
	} {
		if got := docShardsFor(tc.budget, tc.inUse); got != tc.want {
			t.Errorf("docShardsFor(%d, %d) = %d, want %d", tc.budget, tc.inUse, got, tc.want)
		}
	}
}

// Changing how many shards are in use loses no pinned version, returns no wrong body, and keeps
// every count right, whatever mix of pins, demotions and large bodies it meets.
func TestDocStoreReshardKeepsEveryPinnedVersion(t *testing.T) {
	s := newShardedDocByHashStore(0)
	r := rand.New(rand.NewSource(7))
	size := func(k int) int {
		if k%50 == 0 {
			return bodyArenaLargeBody + 100 + k
		}
		return 40 + k%900
	}
	pins := map[int]int{}    // key -> pins held
	stored := map[int]bool{} // stored since it was last unpinned
	budgets := []int64{0, 1, 100 << 10, 200 << 10, 1 << 20, 5 << 20, 64 << 20}
	for step := 0; step < 40_000; step++ {
		k := r.Intn(1500)
		h := hashN(k)
		switch op := r.Intn(100); {
		case op < 40:
			s.Put(h, bodyFor(k, size(k)))
			if pins[k] > 0 {
				stored[k] = true
			}
		case op < 55:
			if len(pins) < 200 || pins[k] > 0 {
				s.Pin(h)
				pins[k]++
				if s.Contains(h) {
					stored[k] = true
				}
			}
		case op < 75:
			if pins[k] > 0 {
				s.Unpin(h)
				if pins[k]--; pins[k] == 0 {
					delete(pins, k)
					delete(stored, k)
				}
			}
		case op < 80:
			s.Demote(h)
		case op < 99:
			if d, ok := s.Get(h); ok && !sameDoc(d, bodyFor(k, size(k))) {
				t.Fatalf("step %d: Get(%d) returned the wrong body", step, k)
			}
		default:
			s.SetBudget(budgets[r.Intn(len(budgets))])
			for k := range stored {
				if d, ok := s.Get(hashN(k)); !ok || !sameDoc(d, bodyFor(k, size(k))) {
					t.Fatalf("step %d: pinned version %d lost or changed in a reshard", step, k)
				}
			}
			for _, sh := range s.shards {
				checkShard(t, sh)
			}
		}
	}
	for k, n := range pins {
		for ; n > 0; n-- {
			s.Unpin(hashN(k))
		}
	}
	if st := s.Stats(); st.PinnedVersions != 0 || st.Placeholders != 0 {
		t.Fatalf("%d pinned versions and %d placeholders left after every pin was released", st.PinnedVersions, st.Placeholders)
	}
}

// Eviction order survives a reshard: what was read last is kept longest.
func TestDocStoreReshardKeepsRecency(t *testing.T) {
	s := newShardedDocByHashStore(0)
	const n = 2000
	for k := 0; k < n; k++ {
		s.Put(hashN(k), bodyFor(k, 700))
	}
	s.SetBudget(400 << 10)
	kept, old := 0, 0
	for k := 0; k < n; k++ {
		if s.Contains(hashN(k)) {
			if kept++; k < n/2 {
				old++
			}
		}
	}
	if kept < 300 || old > 0 {
		t.Fatalf("%d versions kept, %d of them from the older half", kept, old)
	}
}

// Readers and writers with the budget, and so the number of shards, changing underneath them.
// Run under -race.
func TestDocStoreReshardUnderLoad(t *testing.T) {
	s := newShardedDocByHashStore(0)
	const keys, pinned = 3000, 100
	for k := 0; k < pinned; k++ {
		s.Pin(hashN(k))
		s.Put(hashN(k), bodyFor(k, 200))
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := r.Intn(keys)
				if r.Intn(3) == 0 {
					s.Put(hashN(k), bodyFor(k, 200))
				}
				if d, ok := s.Get(hashN(k)); ok && !sameDoc(d, bodyFor(k, 200)) {
					t.Errorf("Get(%d) returned the wrong body", k)
					return
				} else if !ok && k < pinned {
					t.Errorf("pinned version %d was not found", k)
					return
				}
			}
		}(w)
	}
	for i := 0; i < 300; i++ {
		s.SetBudget([]int64{100 << 10, 8 << 20, 300 << 10, 0}[i%4])
	}
	close(stop)
	wg.Wait()
	for _, sh := range s.shards {
		checkShard(t, sh)
	}
}

// What a lookup costs now that the number of shards can change.
func BenchmarkDocStoreGetParallel(b *testing.B) {
	for _, bc := range []struct {
		name   string
		budget int64
	}{{"64shards", 64 << 20}, {"2shards", 180 << 10}} {
		b.Run(bc.name, func(b *testing.B) {
			s := newShardedDocByHashStore(0)
			s.SetBudget(bc.budget)
			hs := make([]codec.Hash, 200)
			for k := range hs {
				hs[k] = hashN(k)
				s.Put(hs[k], bodyFor(k, 400))
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for i := 0; pb.Next(); i++ {
					s.Get(hs[i%len(hs)])
				}
			})
		})
	}
}
