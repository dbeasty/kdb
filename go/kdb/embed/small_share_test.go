package embed

import (
	"fmt"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/storage/engine"
)

func TestResidentCommitLimitFollowsTheShare(t *testing.T) {
	for _, tc := range []struct {
		share int64
		want  int
	}{{1, minResidentCommits}, {640 << 10, minResidentCommits}, {16 << 20, 12501},
		{MinDefaultMemoryBudgetBytes, dag.DefaultGraphRebuildCommits}, {1 << 40, dag.DefaultGraphRebuildCommits}} {
		if got := residentCommitLimit(tc.share); got != tc.want {
			t.Errorf("residentCommitLimit(%d) = %d, want %d", tc.share, got, tc.want)
		}
	}
}

// Many namespaces on one pool hold what the pool has, not a minimum each: the documents they keep
// in memory stop growing with what is written, and every document still reads back.
func TestManyNamespacesKeepTheirDocumentsWithinThePool(t *testing.T) {
	opts := FileRuntimeOptionsFromEnv()
	opts.Storage.BoundedLiveBodies = true
	opts.Storage.Durability = storage.DurabilityAsync
	const pool = 16 << 20
	opts.Storage.MemoryBudgetBytes = pool
	host, err := OpenFileHost(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	const namespaces = 32 // 512 KiB each
	const docs = 400
	body := func(ns, n int) string {
		return fmt.Sprintf(`{"id":"00000000-0000-4000-8000-%012d","ns":%d,"p":"%s"}`, n, ns, strings.Repeat("x", 900))
	}
	rts := make([]*EmbeddedKdbRuntime, namespaces)
	name := func(i int) string { return fmt.Sprintf("app/n%02d", i) }
	for i := range rts {
		if rts[i], err = host.Namespace("app", name(i), schema.None()); err != nil {
			t.Fatal(err)
		}
	}
	for n := 0; n < docs; n++ {
		for i, rt := range rts {
			if _, err := PutJSONDocument(rt, name(i), body(i, n)); err != nil {
				t.Fatal(err)
			}
		}
	}
	host.MemoryArbiter().Rebalance()
	var held int64
	for _, rt := range rts {
		held += rt.Storage.(*engine.ServerEngine).MemoryBreakdown().DocumentBodies
	}
	// Twice the documents' share of the pool: what a small arena costs on top of the live bytes.
	share := storage.DefaultDocumentCacheFraction * pool
	if limit := int64(2 * share); held > limit {
		t.Fatalf("%d namespaces hold %d bytes of documents, want at most %d on a pool of %d", namespaces, held, limit, pool)
	}
	for i, rt := range rts {
		h, err := rt.DAG.Head()
		if err != nil {
			t.Fatal(err)
		}
		c, err := rt.DAG.GetCommitOrThrow(h)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < docs; n += 37 {
			id, _, err := document.ResolveID(body(i, n))
			if err != nil {
				t.Fatal(err)
			}
			got, err := rt.Storage.GetDocument(name(i), id, c.DocumentTreeHash)
			if err != nil || got == nil || !strings.Contains(got.JSON, fmt.Sprintf(`"ns":%d`, i)) {
				t.Fatalf("namespace %d document %d: %v, %v", i, n, got, err)
			}
		}
	}
}
