package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/index/stores"
	"github.com/limidus/kdb/go/kdb/sql"
)

// #325 and #326: `_c = 'tasks' AND userId = ? AND staging IS MISSING` (qtask's task list) used to
// be served from the userId index alone, reading the body of every document of that user in every
// collection to check the other two conjuncts. Now the equalities' id sets are intersected, and
// IS [NOT] MISSING on an indexed path is answered from that index, before any body is read.

// loadStagingShape writes users' documents across four collections. Tasks carry `staging` in
// the shapes that make presence awkward: an object (what qtask stores), an empty array, an array
// of objects, null, a scalar - every one of them is present - and most carry none.
func loadStagingShape(t testing.TB, srv *KdbServerRuntime, n int) {
	t.Helper()
	collections := []string{"tasks", "projects", "notifications", "activities"}
	for i := 0; i < n; i++ {
		id, err := codec.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		c := collections[i%len(collections)]
		fields := []string{fmt.Sprintf(`"_c":%q`, c), fmt.Sprintf(`"userId":"u%d"`, i%7), fmt.Sprintf(`"n":%d`, i)}
		if c == "tasks" {
			switch i % 9 {
			case 0:
				fields = append(fields, `"staging":{"sessionId":"s1","stagedAt":"2026-12-01T00:00:00Z"}`)
			case 1:
				fields = append(fields, `"staging":[]`)
			case 2:
				fields = append(fields, `"staging":null`)
			case 3:
				fields = append(fields, `"staging":"draft"`)
			case 4:
				fields = append(fields, `"staging":[{"k":1}]`)
			}
		}
		body := "{" + strings.Join(fields, ",") + "}"
		if _, err := srv.Upsert(srv.Runtime.DefaultNamespace, id, body, auth.Principal{}); err != nil {
			t.Fatal(err)
		}
	}
}

func createStagingIndexes(t testing.TB, srv *KdbServerRuntime, paths ...string) {
	t.Helper()
	provider, err := srv.OpenIndexes(stores.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if err := provider.CreateIndex(sql.StmtCreateIndex{
			Name: "by_" + path, Table: "docs", Fields: []sql.IndexField{{Path: path}}, Using: "HASH",
		}, sql.QueryContext{NamespaceID: srv.Runtime.DefaultNamespace}); err != nil {
			t.Fatalf("CREATE INDEX %s: %v", path, err)
		}
	}
}

type explainRow struct {
	plan                         string
	rows, rowsExamined, docsRead int64
}

func explain(t testing.TB, srv *KdbServerRuntime, q string, params ...sql.Parameter) explainRow {
	t.Helper()
	ctx := sql.QueryContext{NamespaceID: srv.Runtime.DefaultNamespace, Schema: srv.Runtime.Schema, Parameters: params}
	res, err := srv.SQLEngine().Execute("EXPLAIN "+q, ctx)
	if err != nil {
		t.Fatalf("EXPLAIN %s: %v", q, err)
	}
	v := res.Rows[0].Values
	return explainRow{
		plan:         v[0].(sql.CellString).Value,
		rows:         v[1].(sql.CellLong).Value,
		rowsExamined: v[2].(sql.CellLong).Value,
		docsRead:     v[3].(sql.CellLong).Value,
	}
}

func countWhere(t testing.TB, srv *KdbServerRuntime, where string) int {
	t.Helper()
	r := runOr(t, srv, "SELECT COUNT(*) FROM docs WHERE "+where, 0)
	var n int
	fmt.Sscan(r.ids[0], &n)
	return n
}

const qtaskList = `_c = 'tasks' AND userId = 'u3' AND staging IS MISSING`

// #325: with indexes on _c and userId only, the residual `staging IS MISSING` is read from the
// bodies - but only of the documents in both id sets.
func TestEqualitiesAreIntersectedBeforeTheResidual(t *testing.T) {
	srv := newTestRuntime(t)
	loadStagingShape(t, srv, 2800)
	queries := []string{
		"SELECT kdb_id FROM docs WHERE " + qtaskList,
		"SELECT kdb_id FROM docs WHERE " + qtaskList + " ORDER BY n DESC LIMIT 5",
		"SELECT kdb_id FROM docs WHERE " + strings.Replace(qtaskList, "IS MISSING", "IS NOT MISSING", 1),
	}
	want := map[string]orRun{}
	for _, q := range queries {
		want[q] = runOr(t, srv, q, 0)
	}
	userDocs := countWhere(t, srv, `userId = 'u3'`)
	userTasks := countWhere(t, srv, `_c = 'tasks' AND userId = 'u3'`)
	createStagingIndexes(t, srv, "_c", "userId")

	for _, q := range queries {
		got := runOr(t, srv, q, 0)
		if strings.Join(got.ids, ",") != strings.Join(want[q].ids, ",") {
			t.Fatalf("%s: indexed run returned %d rows, scan returned %d", q, len(got.ids), len(want[q].ids))
		}
	}
	ex := explain(t, srv, queries[0])
	t.Logf("EXPLAIN %s: %+v (user's documents %d, user's tasks %d)", queries[0], ex, userDocs, userTasks)
	if ex.plan != "index:and(eq(userId),eq(_c))" {
		t.Fatalf("plan %q, want the userId lookup intersected with _c", ex.plan)
	}
	if ex.rowsExamined != int64(userTasks) || ex.docsRead != int64(userTasks) {
		t.Fatalf("examined %d, read %d: want the intersection's %d (the user has %d documents in all)",
			ex.rowsExamined, ex.docsRead, userTasks, userDocs)
	}
	if userTasks*3 > userDocs {
		t.Fatalf("fixture too thin: %d tasks of %d documents", userTasks, userDocs)
	}
	// The same with parameters, as a client sends it.
	pex := explain(t, srv, `SELECT kdb_id FROM docs WHERE _c = ? AND userId = ? AND staging IS MISSING`,
		sql.ParamString{Value: "tasks"}, sql.ParamString{Value: "u3"})
	if pex.plan != ex.plan || pex.rowsExamined != ex.rowsExamined || pex.rows != ex.rows {
		t.Fatalf("parameterised: %+v, literal: %+v", pex, ex)
	}
}

// #326: with an index on staging too, IS MISSING / IS NOT MISSING are answered from it. A SELECT
// reads only the documents that match; a COUNT reads none.
func TestIsMissingIsAnsweredFromTheIndex(t *testing.T) {
	srv := newTestRuntime(t)
	loadStagingShape(t, srv, 2800)
	notMissing := strings.Replace(qtaskList, "IS MISSING", "IS NOT MISSING", 1)
	queries := []string{
		"SELECT kdb_id FROM docs WHERE " + qtaskList,
		"SELECT kdb_id FROM docs WHERE " + notMissing,
		"SELECT kdb_id FROM docs WHERE " + qtaskList + " ORDER BY n DESC LIMIT 5",
		"SELECT COUNT(*) FROM docs WHERE " + qtaskList,
		"SELECT COUNT(*) FROM docs WHERE " + notMissing,
		"SELECT COUNT(*) FROM docs WHERE _c = 'tasks' AND staging IS MISSING",
	}
	want := map[string]orRun{}
	for _, q := range queries {
		want[q] = runOr(t, srv, q, 0)
	}
	userTasks := countWhere(t, srv, `_c = 'tasks' AND userId = 'u3'`)
	createStagingIndexes(t, srv, "_c", "userId", "staging")

	for _, q := range queries {
		got := runOr(t, srv, q, 0)
		if strings.Join(got.ids, ",") != strings.Join(want[q].ids, ",") {
			t.Fatalf("%s: indexed run returned %v, scan returned %v", q, got.ids, want[q].ids)
		}
	}
	for _, q := range queries[:2] {
		ex := explain(t, srv, q)
		t.Logf("EXPLAIN %s: %+v (user's tasks %d)", q, ex, userTasks)
		if !strings.HasPrefix(ex.plan, "index:and(eq(userId),eq(_c),") {
			t.Fatalf("%s: plan %q", q, ex.plan)
		}
		if ex.rowsExamined != ex.rows || ex.docsRead != ex.rows {
			t.Fatalf("%s: %d rows, %d examined, %d read: only the matches should be read", q, ex.rows, ex.rowsExamined, ex.docsRead)
		}
		if ex.rows == 0 || ex.rows >= int64(userTasks) {
			t.Fatalf("%s: %d rows of the user's %d tasks: fixture does not exercise the filter", q, ex.rows, userTasks)
		}
	}
	if p := explain(t, srv, queries[0]).plan; p != "index:and(eq(userId),eq(_c),missing(staging))" {
		t.Fatalf("plan %q", p)
	}
	if p := explain(t, srv, queries[1]).plan; p != "index:and(eq(userId),eq(_c),present(staging))" {
		t.Fatalf("plan %q", p)
	}
	for _, q := range queries[3:] {
		ex := explain(t, srv, q)
		t.Logf("EXPLAIN %s: %+v", q, ex)
		if ex.plan != "count:index" || ex.docsRead != 0 || ex.rowsExamined != 0 {
			t.Fatalf("%s: %+v, want a count from the indexes alone", q, ex)
		}
	}
}

// A document that changes whether it carries the path moves in and out of the index's presence
// set with the write, so IS MISSING follows updates and deletes of the field.
func TestIsMissingFollowsWrites(t *testing.T) {
	srv := newTestRuntime(t)
	createStagingIndexes(t, srv, "_c", "userId", "staging")
	ns := srv.Runtime.DefaultNamespace
	ids := make([]codec.UUID, 4)
	for i := range ids {
		ids[i], _ = codec.RandomUUID()
		if _, err := srv.Upsert(ns, ids[i], `{"_c":"tasks","userId":"u1"}`, auth.Principal{}); err != nil {
			t.Fatal(err)
		}
	}
	count := func() int64 {
		ex := explain(t, srv, "SELECT COUNT(*) FROM docs WHERE "+strings.Replace(qtaskList, "u3", "u1", 1))
		if ex.plan != "count:index" {
			t.Fatalf("plan %q", ex.plan)
		}
		return int64(countWhere(t, srv, strings.Replace(qtaskList, "u3", "u1", 1)))
	}
	if n := count(); n != 4 {
		t.Fatalf("missing: %d, want 4", n)
	}
	if _, err := srv.Upsert(ns, ids[0], `{"_c":"tasks","userId":"u1","staging":{"s":1}}`, auth.Principal{}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Upsert(ns, ids[1], `{"_c":"tasks","userId":"u1","staging":[]}`, auth.Principal{}); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 2 {
		t.Fatalf("after staging two: %d, want 2", n)
	}
	// Upsert merges; Replace drops the field.
	if _, err := srv.Replace(ns, ids[0], `{"_c":"tasks","userId":"u1"}`, auth.Principal{}); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 3 {
		t.Fatalf("after unstaging one: %d, want 3", n)
	}
	if _, err := srv.Delete(ns, ids[1], auth.Principal{}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Delete(ns, ids[2], auth.Principal{}); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 2 {
		t.Fatalf("after deleting a staged and an unstaged one: %d, want 2", n)
	}
}
