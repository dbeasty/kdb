package server

import (
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/sql"
)

// Only an immediate UPDATE reads the change log, so a namespace that runs none keeps none.
func TestChangeLogIsKeptOnlyOnceAnImmediateUpdateRan(t *testing.T) {
	for name, rt := range immediateRuntimes(t) {
		t.Run(name, func(t *testing.T) {
			for n := 0; n < 20; n++ {
				putJob(t, rt, n, "pending", 0, n)
			}
			if n := len(rt.changes.order); n != 0 {
				t.Fatalf("%d commits recorded before any immediate UPDATE", n)
			}
			upd := parseImmediate(t, immediateClaimSQL)
			if _, err := rt.ExecImmediateUpdate(upd, sql.QueryContext{NamespaceID: rt.Runtime.DefaultNamespace, Schema: rt.Schema()}, auth.Principal{}, "s", nil); err != nil {
				t.Fatal(err)
			}
			from, err := rt.Runtime.DAG.Head()
			if err != nil {
				t.Fatal(err)
			}
			putJob(t, rt, 50, "pending", 0, 1)
			to, err := rt.Runtime.DAG.Head()
			if err != nil {
				t.Fatal(err)
			}
			if ids, ok := rt.changes.changedSince(from, to, 10, 10); !ok || len(ids) != 1 || ids[0] != immediateJobID(50) {
				t.Fatalf("after an immediate UPDATE: changed %v, ok=%v", ids, ok)
			}
		})
	}
}
