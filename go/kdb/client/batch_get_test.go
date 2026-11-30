package client_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/wire"
)

func TestGetBatchMixesPresentAndAbsentInOrder(t *testing.T) {
	addr, _ := startTestServer(t)
	c := connectTestClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	a, b, missing := newDocID(t), newDocID(t), newDocID(t)
	if _, err := c.Upsert(ctx, "app/data", a, []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	head, err := c.Upsert(ctx, "app/data", b, []byte(`{"n":2}`))
	if err != nil {
		t.Fatal(err)
	}
	// An id with no UUID version or variant: ids are opaque 128-bit values. The all-zero id is
	// stored like any other.
	odd := "ffffffff-ffff-ffff-ffff-ffffffffffff"
	zero := "00000000-0000-0000-0000-000000000000"
	if head, err = c.Upsert(ctx, "app/data", zero, []byte(`{"n":0}`)); err != nil {
		t.Fatal(err)
	}

	got, commit, err := c.GetBatch(ctx, "app/data", []string{b, missing, a, odd, b, zero}, client.BatchOptions{MinCommit: head})
	if err != nil {
		t.Fatal(err)
	}
	if commit == "" {
		t.Fatal("no commit")
	}
	want := []struct {
		id      string
		present bool
		json    string
	}{{b, true, `{"n":2}`}, {missing, false, ""}, {a, true, `{"n":1}`}, {odd, false, ""}, {b, true, `{"n":2}`}, {zero, true, `{"n":0}`}}
	if len(got) != len(want) {
		t.Fatalf("%d entries, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.ID != w.id || g.Present != w.present || string(g.JSON) != w.json {
			t.Fatalf("entry %d = %+v, want %+v", i, g, w)
		}
		if !w.present {
			if g.ContentHash != "" {
				t.Fatalf("entry %d: absent with hash %s", i, g.ContentHash)
			}
			continue
		}
		// The hash is the one ReplaceIf takes.
		_, single, err := c.GetJSONWithHash(ctx, "app/data", w.id)
		if err != nil {
			t.Fatal(err)
		}
		if g.ContentHash != single {
			t.Fatalf("entry %d: hash %s, single get says %s", i, g.ContentHash, single)
		}
	}

	// The batch hash works as a CAS token.
	if _, err := c.ReplaceIf(ctx, "app/data", a, []byte(`{"n":10}`), got[2].ContentHash); err != nil {
		t.Fatalf("ReplaceIf with the batch hash: %v", err)
	}
}

func TestGetBatchHashesOnlyMatchesFullRead(t *testing.T) {
	addr, _ := startTestServer(t)
	c := connectTestClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var ids []string
	for i := 0; i < 20; i++ {
		id := newDocID(t)
		if i%3 != 0 {
			if _, err := c.Upsert(ctx, "app/data", id, []byte(fmt.Sprintf(`{"i":%d,"pad":"%0200d"}`, i, i))); err != nil {
				t.Fatal(err)
			}
		}
		ids = append(ids, id)
	}
	full, fullCommit, err := c.GetBatch(ctx, "app/data", ids, client.BatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hashes, hashCommit, err := c.GetBatch(ctx, "app/data", ids, client.BatchOptions{HashesOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if fullCommit != hashCommit {
		t.Fatalf("commits differ with no writes between: %s %s", fullCommit, hashCommit)
	}
	for i := range ids {
		if hashes[i].JSON != nil {
			t.Fatalf("entry %d: hashes-only returned a body", i)
		}
		if hashes[i].Present != full[i].Present || hashes[i].ContentHash != full[i].ContentHash {
			t.Fatalf("entry %d: hashes-only %+v, full %+v", i, hashes[i], full[i])
		}
	}
}

func TestGetBatchRefusesTooManyIDs(t *testing.T) {
	addr, _ := startTestServer(t)
	c := connectTestClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ids := make([]string, wire.MaxDocumentGetBatchIDs+1)
	for i := range ids {
		ids[i] = newDocID(t)
	}
	var exhausted *client.ResourceExhaustedError
	if _, _, err := c.GetBatch(ctx, "app/data", ids, client.BatchOptions{}); !errors.As(err, &exhausted) {
		t.Fatalf("want ResourceExhaustedError, got %v", err)
	}
	// An empty batch is a valid question with an empty answer.
	got, commit, err := c.GetBatch(ctx, "app/data", nil, client.BatchOptions{})
	if err != nil || len(got) != 0 || commit == "" {
		t.Fatalf("empty batch: %v %v %q", got, err, commit)
	}
}

// TestGetBatchIsOneSnapshot writes two documents together, over and over, while batches read
// them: every batch must see both at the same version, which N single gets cannot promise.
func TestGetBatchIsOneSnapshot(t *testing.T) {
	addr, _ := startTestServer(t)
	writer := connectTestClient(t, addr)
	reader := connectTestClient(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	a, b := newDocID(t), newDocID(t)
	_, base, err := writer.GetBatch(ctx, "app/data", nil, client.BatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	write := func(v int) error {
		body := []byte(fmt.Sprintf(`{"v":%d}`, v))
		head, err := writer.Commit(ctx, client.Transaction{Namespace: "app/data", BaseVersion: base,
			Writes: []client.DocWrite{{DocID: a, JSON: body}, {DocID: b, JSON: body}}})
		base = head
		return err
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for v := 1; v <= 200 && ctx.Err() == nil; v++ {
			if err := write(v); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for reads := 0; ; reads++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			if reads == 0 {
				t.Fatal("no batch ran during the writes")
			}
			return
		default:
		}
		got, _, err := reader.GetBatch(ctx, "app/data", []string{a, b}, client.BatchOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if string(got[0].JSON) != string(got[1].JSON) {
			t.Fatalf("one batch saw two versions: %s and %s", got[0].JSON, got[1].JSON)
		}
	}
}
