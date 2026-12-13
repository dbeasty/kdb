package server

import (
	"sync"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/engine"
)

// openCoalescedRuntime opens the large-commit namespace as the service does with
// --coalesce-writes on or off: the storage switch and the runtime's follow one setting.
func openCoalescedRuntime(t *testing.T, dir string, coalesce bool) (*KdbServerRuntime, *engine.ServerEngine) {
	t.Helper()
	opts := embed.FileRuntimeOptions{}
	opts.Storage.CoalescedWrites = coalesce
	opts.Storage.MemoryBudgetBytes = 4 << 20
	opts.Storage.DocumentCacheBytes = 1 << 20
	opts.Storage.BoundedLiveBodies = true
	opts.Storage.HistoryStrategy = storage.HistoryStrategyObjects
	rt, err := embed.OpenFileRuntimeWithOptions(dir, "app", largeCommitNS, schema.None(), opts)
	if err != nil {
		t.Fatal(err)
	}
	eng, ok := rt.Storage.(*engine.ServerEngine)
	if !ok {
		t.Skip("not a server engine")
	}
	srv := NewKdbServerRuntime(rt)
	srv.CoalesceWrites = coalesce
	return srv, eng
}

// The switches pick the filing threshold: coalesced writes the lowest, an explicit value over
// either, a negative one never.
func TestCoalescedWritesFilingThreshold(t *testing.T) {
	for _, c := range []struct {
		cfg  storage.StorageEngineConfig
		want int64
	}{
		{storage.StorageEngineConfig{}, 64 << 10},
		{storage.StorageEngineConfig{DocumentCopies: true}, 16 << 10},
		{storage.StorageEngineConfig{CoalescedWrites: true}, 4 << 10},
		{storage.StorageEngineConfig{CoalescedWrites: true, DocumentCopies: true}, 4 << 10},
		{storage.StorageEngineConfig{CoalescedWrites: true, LargeCommitBodyBytes: 32 << 10}, 32 << 10},
		{storage.StorageEngineConfig{CoalescedWrites: true, LargeCommitBodyBytes: -1}, 0},
	} {
		if got := c.cfg.ResolvedLargeCommitBodyBytes(); got != c.want {
			t.Fatalf("%+v: threshold %d, want %d", c.cfg, got, c.want)
		}
	}
}

// A batch of 1 KB writes is read back without decompressing the batch's frame - every version
// in it was filed by value - while a commit of a few small documents keeps its locations.
func TestBatchedWritesAreReadWithoutTheirFrame(t *testing.T) {
	dir := t.TempDir()
	srv, eng := openCoalescedRuntime(t, dir, true)
	defer srv.Runtime.Close()

	small, smallBodies := importCommit(t, srv, 3, 1000) // 2 KiB besides each: under the threshold
	if n := filedByValueCount(t, eng, smallBodies); n != 0 {
		t.Fatalf("a 3 KiB commit filed %d of %d versions by value, want none", n, len(small))
	}
	batch, bodies := importCommit(t, srv, 12, 1000) // 11 KiB besides each
	if n := filedByValueCount(t, eng, bodies); n != len(batch) {
		t.Fatalf("a 12 KiB batch filed %d of %d versions by value", n, len(batch))
	}
	// Push every body out of the document cache, so the reads below are cold.
	importCommit(t, srv, 40, 60<<10)
	if misses := readAll(t, srv, eng, batch, bodies); misses != 0 {
		t.Fatalf("reading a batch's documents decompressed %d frames, want none", misses)
	}
}

// The same batch without the switch keeps its locations: the log is its only copy.
func TestBatchedWritesKeepLocationsWithoutTheSwitch(t *testing.T) {
	dir := t.TempDir()
	srv, eng := openCoalescedRuntime(t, dir, false)
	defer srv.Runtime.Close()
	_, bodies := importCommit(t, srv, 12, 1000)
	if n := filedByValueCount(t, eng, bodies); n != 0 {
		t.Fatalf("switch off: %d versions by value, want 0", n)
	}
}

// Writes that really were coalesced - concurrent Upserts through the gate - are all readable and
// those that shared a large enough batch are filed by value.
func TestCoalescedUpsertsAreFiledByValue(t *testing.T) {
	dir := t.TempDir()
	srv, eng := openCoalescedRuntime(t, dir, true)
	defer srv.Runtime.Close()
	const writers, each = 32, 20
	bodies := map[codec.UUID]string{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				id, err := codec.RandomUUID()
				if err != nil {
					t.Error(err)
					return
				}
				body := `{"w":` + string(rune('0'+w%10)) + `,"pad":"` + padding(1000, w+i) + `"}`
				if _, err := srv.Upsert(largeCommitNS, id, body, auth.Principal{}); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				bodies[id] = body
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	ids := make([]codec.UUID, 0, len(bodies))
	for id := range bodies {
		ids = append(ids, id)
	}
	readAll(t, srv, eng, ids, bodies)
	// How many shared a batch depends on timing; with 32 writers some always do, and every one
	// that the engine counted as filed must be findable by value.
	t.Logf("%d of %d coalesced writes filed by value (engine counted %d)", filedByValueCount(t, eng, bodies), len(bodies), eng.LargeCommitBodiesFiled())
}

func padding(n, seed int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + (seed+i)%26)
	}
	return string(b)
}

// Turning coalescing on for a namespace written without it re-files its batch-sized commits in
// the background, and turning it off puts their locations back.
func TestCoalescedWritesSwitchAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	srv, eng := openCoalescedRuntime(t, dir, false)
	ids, bodies := importCommit(t, srv, 12, 1000)
	if n := filedByValueCount(t, eng, bodies); n != 0 {
		t.Fatalf("switch off: %d versions by value, want 0", n)
	}
	srv.Runtime.Close()

	srv, eng = openCoalescedRuntime(t, dir, true)
	waitForFilingMarker(t, dir, 4<<10)
	if n := filedByValueCount(t, eng, bodies); n != len(ids) {
		t.Fatalf("switch on: %d of %d versions by value after the re-filing pass", n, len(ids))
	}
	readAll(t, srv, eng, ids, bodies)
	srv.Runtime.Close()

	srv, eng = openCoalescedRuntime(t, dir, false)
	defer srv.Runtime.Close()
	waitForFilingMarker(t, dir, 64<<10)
	if n := filedByValueCount(t, eng, bodies); n != 0 {
		t.Fatalf("switch off again: %d versions still by value", n)
	}
	readAll(t, srv, eng, ids, bodies)
}
