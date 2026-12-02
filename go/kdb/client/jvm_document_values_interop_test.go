//go:build interop

// jvm_document_values_interop_test.go: the Go client's document-value API against a real JVM
// kdb-service (kdb-server's SqlWireHost) - values written and read through Upsert, DocumentGet,
// the batch read and TX_COMMIT's raw op values, compare-and-swap over the hash that covers them,
// and the per-namespace cap. Gated like jvm_ws_interop_test.go: the "interop" tag and a running
// server at KDB_JVM_SQL_WS_URI, started with --document-value-max-kb (CI's go-interop job passes
// 1, the cap this test expects; KDB_JVM_DOCUMENT_VALUE_MAX_KB names another).
package client_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/client"
)

func TestDocumentValuesAgainstRealJvmServer(t *testing.T) {
	uri := os.Getenv("KDB_JVM_SQL_WS_URI")
	if uri == "" {
		t.Skip("KDB_JVM_SQL_WS_URI not set - see jvm_ws_interop_test.go for how to start a JVM server to test against")
	}
	ns := os.Getenv("KDB_JVM_SQL_NAMESPACE")
	if ns == "" {
		ns = "demo/interop"
	}
	capKB := 1
	if s := os.Getenv("KDB_JVM_DOCUMENT_VALUE_MAX_KB"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatalf("KDB_JVM_DOCUMENT_VALUE_MAX_KB: %v", err)
		}
		capKB = n
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c, err := client.Connect(ctx, uri, "")
	if err != nil {
		t.Fatalf("connect to %s: %v", uri, err)
	}
	defer c.Close()
	id, err := randomUUID()
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte{0, 1, 2, 0xff, 0}

	// Created in one commit, JSON and value, through TX_COMMIT's raw op values.
	if _, err := c.PutDocumentIfAbsent(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"v":1}`), Value: secret}); err != nil {
		t.Fatalf("PutDocumentIfAbsent: %v", err)
	}
	d, _, err := c.GetDocument(ctx, ns, id)
	if err != nil || string(d.JSON) != `{"v":1}` || !bytes.Equal(d.Value, secret) {
		t.Fatalf("GetDocument: %s / %x, %v", d.JSON, d.Value, err)
	}
	// The JSON-only read is unchanged, and its hash is not the one that covers the value.
	if body, h, err := c.GetJSONWithHash(ctx, ns, id); err != nil || string(body) != `{"v":1}` || h == d.ContentHash {
		t.Fatalf("GetJSONWithHash: %s %s %v", body, h, err)
	}
	// The batch read carries the value and the same hash, computed by the server.
	batch, _, err := c.GetBatch(ctx, ns, []string{id, id}, client.BatchOptions{})
	if err != nil || len(batch) != 2 || !bytes.Equal(batch[0].Value, secret) || batch[0].ContentHash != d.ContentHash || batch[1].ContentHash != d.ContentHash {
		t.Fatalf("GetBatch: %+v %v", batch, err)
	}
	if hashes, _, err := c.GetBatch(ctx, ns, []string{id}, client.BatchOptions{HashesOnly: true}); err != nil || hashes[0].Value != nil || hashes[0].ContentHash != d.ContentHash {
		t.Fatalf("GetBatch hashes only: %+v %v", hashes, err)
	}

	// Insert-if-absent over a document that is there fails, and names the hash it found.
	_, err = c.PutDocumentIfAbsent(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte("x")})
	var pre *client.PreconditionError
	if !errors.As(err, &pre) || pre.ActualHash != d.ContentHash {
		t.Fatalf("PutDocumentIfAbsent over a document: %v", err)
	}

	// A JSON-only Upsert keeps the value.
	if _, err := c.Upsert(ctx, ns, id, []byte(`{"w":2}`)); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); !bytes.Equal(d.Value, secret) || string(d.JSON) != `{"v":1,"w":2}` {
		t.Fatalf("after Upsert: %s / %x", d.JSON, d.Value)
	}
	// A replace that names no value keeps the stored one.
	if _, err := c.ReplaceDocumentIf(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"r":1}`)}, d.ContentHash); err != nil {
		t.Fatalf("ReplaceDocumentIf keeping the value: %v", err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); !bytes.Equal(d.Value, secret) || string(d.JSON) != `{"r":1}` {
		t.Fatalf("after replace keeping the value: %s / %x", d.JSON, d.Value)
	}
	// Compare-and-swap under the hash just read: JSON replaced, value set whole.
	if _, err := c.ReplaceDocumentIf(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"x":3}`), Value: []byte("new")}, d.ContentHash); err != nil {
		t.Fatalf("ReplaceDocumentIf: %v", err)
	}
	// The hash taken before is stale now, even for a write that sends the same bytes again.
	stale := d.ContentHash
	_, err = c.ReplaceDocumentIf(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"x":3}`), Value: []byte("new")}, stale)
	if !errors.As(err, &pre) {
		t.Fatalf("stale hash: %v", err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); string(d.Value) != "new" || string(d.JSON) != `{"x":3}` || pre.ActualHash != d.ContentHash {
		t.Fatalf("after CAS: %s / %q, failure named %s, stored %s", d.JSON, d.Value, pre.ActualHash, d.ContentHash)
	}

	// A keep after an Upsert that changed the value keeps the newest value, not the one at the
	// client's older session head.
	if _, err := c.UpsertDocument(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte("u")}); err != nil {
		t.Fatalf("UpsertDocument set: %v", err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); string(d.Value) != "u" || string(d.JSON) != `{"x":3}` {
		t.Fatalf("after UpsertDocument set: %s / %q", d.JSON, d.Value)
	}
	if _, err := c.ReplaceDocumentIf(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"b":2}`)}, d.ContentHash); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); string(d.Value) != "u" || string(d.JSON) != `{"b":2}` {
		t.Fatalf("replace keeping the value after an upsert: %s / %q, want {\"b\":2} / u", d.JSON, d.Value)
	}
	// Clear, through Upsert and through a transaction.
	if _, err := c.UpsertDocument(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{}`), ClearValue: true}); err != nil {
		t.Fatalf("UpsertDocument clear: %v", err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); d.Value != nil {
		t.Fatalf("after clear: %x", d.Value)
	}
	if _, err := c.UpsertDocument(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{}`), Value: []byte("again")}); err != nil {
		t.Fatal(err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); string(d.Value) != "again" {
		t.Fatalf("set again: %q", d.Value)
	}
	if _, err := c.ReplaceDocumentIf(ctx, ns, client.DocWrite{DocID: id, JSON: []byte(`{"c":1}`), ClearValue: true}, d.ContentHash); err != nil {
		t.Fatalf("ReplaceDocumentIf clearing: %v", err)
	}
	if d, _, _ = c.GetDocument(ctx, ns, id); d.Value != nil || string(d.JSON) != `{"c":1}` {
		t.Fatalf("after a clearing replace: %s / %x", d.JSON, d.Value)
	}

	// The cap: refused whole, never truncated, in an Upsert and in a transaction.
	limit := capKB << 10
	other, err := randomUUID()
	if err != nil {
		t.Fatal(err)
	}
	var tooLarge *client.ValueTooLargeError
	if _, err := c.UpsertDocument(ctx, ns, client.DocWrite{DocID: other, JSON: []byte(`{}`), Value: make([]byte, limit+1)}); !errors.As(err, &tooLarge) {
		t.Fatalf("value over the cap: %v", err)
	}
	if _, err := c.PutDocumentIfAbsent(ctx, ns, client.DocWrite{DocID: other, JSON: []byte(`{}`), Value: make([]byte, limit+1)}); !errors.As(err, &tooLarge) {
		t.Fatalf("value over the cap in a transaction: %v", err)
	}
	if _, err := c.PutDocumentIfAbsent(ctx, ns, client.DocWrite{DocID: other, JSON: []byte(`{}`), Value: bytes.Repeat([]byte{7}, limit)}); err != nil {
		t.Fatalf("value at the cap: %v", err)
	}
	if d, _, err := c.GetDocument(ctx, ns, other); err != nil || len(d.Value) != limit {
		t.Fatalf("value at the cap read back: %d bytes, %v", len(d.Value), err)
	}
}
