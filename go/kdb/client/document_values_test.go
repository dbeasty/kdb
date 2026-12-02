package client_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/server"
)

// startValueServer serves a file-backed namespace with document values on, capped at maxBytes
// (0: off).
func startValueServer(t *testing.T, maxBytes int) string {
	t.Helper()
	raw, err := embed.OpenFileRuntimeWithOptions(t.TempDir(), "demo", "app/data", schema.None(), embed.FileRuntimeOptions{DocumentValueMaxBytes: maxBytes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	ln, err := server.ListenSqlWire("tcp://127.0.0.1:0?bind=true", server.NewKdbServerRuntime(raw))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return fmt.Sprintf("tcp://%s", ln.Addr().String())
}

func TestDocumentValueRoundTripsOverTheWire(t *testing.T) {
	c := connectTestClient(t, startValueServer(t, 64<<10))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := newDocID(t)
	secret := []byte{0, 1, 2, 0xff, 0}

	// Created in one commit, JSON and value.
	if _, err := c.PutDocumentIfAbsent(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{"v":1}`), Value: secret}); err != nil {
		t.Fatal(err)
	}
	d, _, err := c.GetDocument(ctx, "app/data", id)
	if err != nil || string(d.JSON) != `{"v":1}` || !bytes.Equal(d.Value, secret) {
		t.Fatalf("GetDocument: %s / %x, %v", d.JSON, d.Value, err)
	}
	// The old JSON-only read is unchanged, and its hash is not the one that covers the value.
	if body, h, err := c.GetJSONWithHash(ctx, "app/data", id); err != nil || string(body) != `{"v":1}` || h == d.ContentHash {
		t.Fatalf("GetJSONWithHash: %s %s %v", body, h, err)
	}
	// The batch read carries the value and the same hash.
	batch, _, err := c.GetBatch(ctx, "app/data", []string{id}, client.BatchOptions{})
	if err != nil || !bytes.Equal(batch[0].Value, secret) || batch[0].ContentHash != d.ContentHash {
		t.Fatalf("GetBatch: %+v %v", batch, err)
	}

	// A JSON-only Upsert keeps the value.
	if _, err := c.Upsert(ctx, "app/data", id, []byte(`{"w":2}`)); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, "app/data", id); !bytes.Equal(d.Value, secret) || string(d.JSON) != `{"v":1,"w":2}` {
		t.Fatalf("after Upsert: %s / %x", d.JSON, d.Value)
	}
	// Replace under the hash just read: JSON replaced, value set whole.
	if _, err := c.ReplaceDocumentIf(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{"x":3}`), Value: []byte("new")}, d.ContentHash); err != nil {
		t.Fatal(err)
	}
	// The hash taken before is stale now, even for a write that sends the same bytes again.
	_, err = c.ReplaceDocumentIf(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{"x":3}`), Value: []byte("new")}, d.ContentHash)
	if !errors.Is(err, client.ErrPreconditionFailed) {
		t.Fatalf("stale hash: %v", err)
	}
	// UpsertDocument sets, then clears.
	if _, err := c.UpsertDocument(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte("u")}); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, "app/data", id); string(d.Value) != "u" || string(d.JSON) != `{"x":3}` {
		t.Fatalf("after UpsertDocument set: %s / %q", d.JSON, d.Value)
	}
	if _, err := c.UpsertDocument(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), ClearValue: true}); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, "app/data", id); d.Value != nil {
		t.Fatalf("after clear: %x", d.Value)
	}
}

func TestDocumentValueCapIsEnforced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := connectTestClient(t, startValueServer(t, 1024))
	id := newDocID(t)
	var tooLarge *client.ValueTooLargeError
	_, err := c.UpsertDocument(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: make([]byte, 1025)})
	if !errors.As(err, &tooLarge) {
		t.Fatalf("value over the cap: %v", err)
	}
	if _, err := c.PutDocumentIfAbsent(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: make([]byte, 1025)}); !errors.As(err, &tooLarge) {
		t.Fatalf("value over the cap in a transaction: %v", err)
	}
	if _, err := c.PutDocumentIfAbsent(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: make([]byte, 1024)}); err != nil {
		t.Fatalf("value at the cap: %v", err)
	}

	// A namespace with values off refuses one outright.
	off := connectTestClient(t, startValueServer(t, 0))
	if _, err := off.UpsertDocument(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte{1}}); !errors.As(err, &tooLarge) {
		t.Fatalf("value on a namespace without values: %v", err)
	}
}

// TestReplaceKeepingValueAfterUpsertKeepsTheNewestValue: an Upsert does not move the client's
// session head, so a later conditional replace is anchored on an older commit. Keeping the value
// must keep the one stored now - the one its precondition checked - not the one at that older
// commit, which would write a superseded secret back with nothing reported.
func TestReplaceKeepingValueAfterUpsertKeepsTheNewestValue(t *testing.T) {
	c := connectTestClient(t, startValueServer(t, 64<<10))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := newDocID(t)
	if _, err := c.PutDocumentIfAbsent(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{"a":1}`), Value: []byte("v1")}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpsertDocument(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	d, _, err := c.GetDocument(ctx, "app/data", id)
	if err != nil || string(d.Value) != "v2" {
		t.Fatalf("after upsert: %q %v", d.Value, err)
	}
	if _, err := c.ReplaceDocumentIf(ctx, "app/data", client.DocWrite{DocID: id, JSON: []byte(`{"b":2}`)}, d.ContentHash); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, "app/data", id); string(d.Value) != "v2" || string(d.JSON) != `{"b":2}` {
		t.Fatalf("replace keeping the value: %s / %q, want {\"b\":2} / v2", d.JSON, d.Value)
	}
}
