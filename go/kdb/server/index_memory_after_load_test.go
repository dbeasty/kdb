package server

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/index"
	"github.com/limidus/kdb/go/kdb/sql"
)

// loadShapeFields are the indexed fields of loadShapeDoc: a few low-cardinality ones (user,
// collection, status), and several with a distinct value per document (ids, timestamps), the
// shape of qtask's namespace.
var loadShapeFields = []string{
	"userId", "_c", "status", "projectId", "priority", "staging",
	"ref", "createdAt", "updatedAt", "_expireAt", "title", "order", "dueAt", "externalId",
}

func loadShapeDoc(i int) string {
	staging := ""
	if i%3 == 0 {
		staging = fmt.Sprintf(`,"staging":"s%d"`, i%5)
	}
	return fmt.Sprintf(`{"userId":"u%d","_c":"c%d","status":"st%d","projectId":"p%d","priority":%d,`+
		`"ref":"r-%08d","createdAt":%d,"updatedAt":%d,"_expireAt":%d,"title":"task %d","order":%d,`+
		`"dueAt":%d,"externalId":"x-%08d","body":"%0128d"%s}`,
		i%7, i%4, i%5, i%300, i%4, i, 1_700_000_000_000+i, 1_700_000_500_000+i*3, 1_800_000_000_000+i*7,
		i, i*11, 1_750_000_000_000+i*13, i, i, staging)
}

func createLoadShapeIndexes(t testing.TB, p *RegistryIndexProvider) {
	t.Helper()
	for i, f := range loadShapeFields {
		using := "HASH"
		if i%2 == 1 {
			using = "BTREE"
		}
		if err := p.CreateIndex(sql.StmtCreateIndex{
			Name: "by_" + f, Table: "docs", Fields: []sql.IndexField{{Path: f}}, Using: using,
		}, sql.QueryContext{NamespaceID: "app/data"}); err != nil {
			t.Fatalf("CREATE INDEX %s: %v", f, err)
		}
	}
}

// bulkLoadShape writes n documents in transactions of batch, as a backfill does.
func bulkLoadShape(t testing.TB, srv *KdbServerRuntime, n, batch int) {
	t.Helper()
	for start := 0; start < n; start += batch {
		var ops []document.Op
		for i := start; i < start+batch && i < n; i++ {
			ops = append(ops, document.WriteOp{DocID: flushTestDocID(i), Patch: loadShapeDoc(i), Replace: true})
		}
		flushCommit(t, srv, ops...)
	}
}

// idleHeapBytes is the live heap once collected, what an idle process holds.
func idleHeapBytes() int64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return int64(ms.HeapAlloc)
}

func loadShapeSize(t *testing.T, def int) int {
	if s := os.Getenv("KDB_LOAD_MEM_DOCS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	return def
}

// writeHeapProfile writes the heap profile to $KDB_LOAD_MEM_PROFILE_DIR/<name>.pb.gz, if set.
func writeHeapProfile(t *testing.T, name string) {
	dir := os.Getenv("KDB_LOAD_MEM_PROFILE_DIR")
	if dir == "" {
		return
	}
	f, err := os.Create(filepath.Join(dir, name+".pb.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := pprof.WriteHeapProfile(f); err != nil {
		t.Fatal(err)
	}
}

// loadPhases runs a bulk load into a new directory, with or without the indexes, and returns
// the idle heap it leaves (once the namespace is quiet and flushed) and the idle heap of a fresh
// open of the same directory.
func loadPhases(t *testing.T, n int, indexed bool) (afterLoad, fresh int64, loadMem, freshMem index.IndexMemory) {
	t.Helper()
	dir := t.TempDir()
	tag := map[bool]string{true: "indexed", false: "control"}[indexed]

	base := idleHeapBytes()
	srv, p := openDiskIndexedRuntime(t, dir)
	if indexed {
		createLoadShapeIndexes(t, p)
	}
	bulkLoadShape(t, srv, n, 250)
	flushCommit(t, srv) // the flusher writes once the namespace is quiet; this kicks it
	waitForManifestsAtHead(t, srv, p)
	waitForIdleRelease(t, p)
	afterLoad = idleHeapBytes() - base
	writeHeapProfile(t, tag+"-after-load")
	loadMem = p.Registry().ResidentBytes()
	srv.Release()
	srv, p = nil, nil

	base = idleHeapBytes()
	srv2, p2 := openDiskIndexedRuntime(t, dir)
	defer srv2.Release()
	if indexed {
		if got := len(p2.Registry().Descriptors()); got != len(loadShapeFields) {
			t.Fatalf("%d indexes after reopen, want %d", got, len(loadShapeFields))
		}
	}
	fresh = idleHeapBytes() - base
	writeHeapProfile(t, tag+"-fresh")
	freshMem = p2.Registry().ResidentBytes()
	return afterLoad, fresh, loadMem, freshMem
}

// waitForIdleRelease waits for the flusher's housekeeping after its quiet-time flush.
func waitForIdleRelease(t *testing.T, p *RegistryIndexProvider) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for p.Registry().ResidentBytes().History > int64(len(p.Registry().Descriptors()))*(index.IdleHistoryEvents*100+64<<10) {
		if time.Now().After(deadline) {
			t.Fatalf("index history still %.1f MB after the namespace went quiet",
				float64(p.Registry().ResidentBytes().History)/1e6)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestIndexMemoryAfterBulkLoadMatchesAFreshOpen is #380: after a bulk load, once the namespace
// goes quiet and the indexes are flushed, the indexes must hold about what they hold after a
// fresh open of the same data. v0.9.8 kept each index's full as-of window (about 3.5 MB per
// index) and the slack its structures grew to during the load, for the life of the process.
//
// What the indexes hold is measured as heap, against a control that runs the same load and open
// with no indexes, so storage's own structures (the memtable, the document hash index), which
// kdb_namespace_memory_bytes already reports, are subtracted out.
func TestIndexMemoryAfterBulkLoadMatchesAFreshOpen(t *testing.T) {
	if testing.Short() {
		t.Skip("loads tens of thousands of documents")
	}
	withFlushTiming(t, 50*time.Millisecond, 0)
	n := loadShapeSize(t, 40_000)

	ctrlLoad, ctrlFresh, _, _ := loadPhases(t, n, false)
	load, fresh, loadMem, freshMem := loadPhases(t, n, true)
	idxLoad, idxFresh := load-ctrlLoad, fresh-ctrlFresh
	mb := func(v int64) float64 { return float64(v) / 1e6 }
	t.Logf("%d docs, %d indexes: indexes hold %.1f MB idle after the load (estimate: head %.1f, history %.1f), "+
		"%.1f MB after a fresh open (estimate: head %.1f, history %.1f)",
		n, len(loadShapeFields), mb(idxLoad), mb(loadMem.Head), mb(loadMem.History),
		mb(idxFresh), mb(freshMem.Head), mb(freshMem.History))
	debug.FreeOSMemory()

	// A fresh open holds no as-of history and builds every structure at its final size. After the
	// load the indexes may keep a little more (a short window of recent events), not a multiple.
	if limit := idxFresh + idxFresh/5 + 4<<20; idxLoad > limit {
		t.Fatalf("indexes hold %.1f MB idle after the load, %.1f MB after a fresh open of the same data (limit %.1f MB)",
			mb(idxLoad), mb(idxFresh), mb(limit))
	}
	// The estimate behind kdb_namespace_memory_bytes{structure="secondary_indexes"} must be in the
	// measured figure's neighbourhood, or the metric and the admission floor disagree again.
	if est := loadMem.Head + loadMem.History; est < idxLoad/2 || est > idxLoad*2 {
		t.Errorf("index memory estimate %.1f MB, measured %.1f MB", mb(est), mb(idxLoad))
	}
}

// TestAdminReportsSecondaryIndexMemory: the indexes' memory is in kdb_namespace_memory_bytes,
// and the history row falls back once the namespace goes quiet.
func TestAdminReportsSecondaryIndexMemory(t *testing.T) {
	withFlushTiming(t, time.Hour, 0) // the test runs the quiet-time flush itself
	srv, p := openDiskIndexedRuntime(t, t.TempDir())
	t.Cleanup(srv.Release)
	createLoadShapeIndexes(t, p)
	admin, err := NewAdminServer("127.0.0.1:0", srv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	gauge := func(body, structure string) int64 {
		prefix := fmt.Sprintf(`kdb_namespace_memory_bytes{namespace="app/data",structure=%q} `, structure)
		i := strings.Index(body, prefix)
		if i < 0 {
			t.Fatalf("missing %s:\n%s", structure, body)
		}
		var v int64
		fmt.Sscan(body[i+len(prefix):], &v)
		return v
	}

	bulkLoadShape(t, srv, 3000, 100)
	_, body := adminGet(t, admin, "/metrics")
	if v := gauge(body, "secondary_indexes"); v < 3000*int64(len(loadShapeFields))*16 {
		t.Fatalf("secondary_indexes = %d after filing 3000 documents in %d indexes", v, len(loadShapeFields))
	}
	busy := gauge(body, "secondary_index_history")
	if busy < 3000*2*historyEventBytesForTest {
		t.Fatalf("secondary_index_history = %d after 6000 index events", busy)
	}

	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	p.releaseIdle(0)
	_, body = adminGet(t, admin, "/metrics")
	if idle := gauge(body, "secondary_index_history"); idle >= busy/2 {
		t.Fatalf("secondary_index_history %d once quiet, %d while loading", idle, busy)
	}
}

// historyEventBytesForTest is what one retained index event is counted at.
const historyEventBytesForTest = 88
