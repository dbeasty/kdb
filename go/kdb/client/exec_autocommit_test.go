package client_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/internal/testtime"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Exec writes the same way whichever side commits: the server in the statement's request (the
// default), the client with a TX_COMMIT of its own (DisableSqlAutoCommit, a server with
// autocommit off, or a JSON-only connection, which negotiates no features).
func TestExecCommitsInEveryAutoCommitMode(t *testing.T) {
	cases := []struct {
		name      string
		serverOff bool
		opts      client.ConnectOptions
		wantAcked bool
	}{
		{name: "default", wantAcked: true},
		{name: "client off", opts: client.ConnectOptions{DisableSqlAutoCommit: true}, wantAcked: true},
		{name: "server off", serverOff: true},
		{name: "json only", opts: client.ConnectOptions{JSONOnly: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addr, rt := startTestServer(t)
			rt.SetSqlAutoCommit(!tc.serverOff)
			ctx, cancel := context.WithTimeout(context.Background(), testtime.Scale(10*time.Second))
			defer cancel()
			c, err := client.ConnectWithOptions(ctx, addr, "", tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if got := slices.Contains(c.WireFeatures(), wire.WireFeatureSqlAutoCommit); got != tc.wantAcked {
				t.Fatalf("sql-autocommit acked = %v, want %v", got, tc.wantAcked)
			}
			if _, err := c.Exec(ctx, "app/data", `CREATE TABLE items (name VARCHAR NOT NULL)`, nil); err != nil {
				t.Fatal(err)
			}
			const n = 20
			var wg sync.WaitGroup
			errs := make([]error, n)
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					var affected int
					affected, errs[i] = c.Exec(ctx, "app/data", `INSERT INTO items (name) VALUES (?)`, []any{fmt.Sprintf("n%d", i)})
					if errs[i] == nil && affected != 1 {
						errs[i] = fmt.Errorf("affected %d rows", affected)
					}
				}(i)
			}
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("insert %d: %v", i, err)
				}
			}
			if n, err := c.Exec(ctx, "app/data", `UPDATE items SET name = 'renamed' WHERE name = 'n0'`, nil); err != nil || n != 1 {
				t.Fatalf("update: n=%d err=%v", n, err)
			}
			if n, err := c.Exec(ctx, "app/data", `DELETE FROM items WHERE name = 'missing'`, nil); err != nil || n != 0 {
				t.Fatalf("delete of a missing row: n=%d err=%v", n, err)
			}
			// Read through a second connection: only committed writes are visible there.
			other := connectTestClient(t, addr)
			var rows []struct{ Name string }
			if err := other.Query(ctx, "app/data", `SELECT name FROM items`, nil, &rows); err != nil {
				t.Fatal(err)
			}
			if len(rows) != n {
				t.Fatalf("%d rows committed, want %d", len(rows), n)
			}
		})
	}
}

// A transaction is unaffected: its statements stay buffered until Commit, and roll back.
func TestTxStillBuffersWithAutoCommit(t *testing.T) {
	addr, _ := startTestServer(t)
	c := connectTestClient(t, addr)
	ctx := context.Background()
	if _, err := c.Exec(ctx, "app/data", `CREATE TABLE items (name VARCHAR NOT NULL)`, nil); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		var rows []struct{ Name string }
		if err := c.Query(ctx, "app/data", `SELECT name FROM items`, nil, &rows); err != nil {
			t.Fatal(err)
		}
		return len(rows)
	}
	tx, err := c.Begin(ctx, "app/data")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO items (name) VALUES ('a')`); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 0 {
		t.Fatalf("%d rows visible before Commit", got)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 0 {
		t.Fatalf("%d rows after Rollback", got)
	}
}
