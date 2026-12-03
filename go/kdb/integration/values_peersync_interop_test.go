package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/stream"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/transport/tcp"
	"github.com/limidus/kdb/go/kdb/transport/ws"
	"github.com/limidus/kdb/go/kdb/wire"
)

// TestKotlinPeerSyncDocumentValuesInterop: document values (docs/kdb-document-value-and-batch-get-
// design.md) across a mixed Go/Kotlin cluster, over real processes, both ways.
//
//   - Go to Kotlin: the Kotlin CLI bootstraps from a shallow Go node's snapshot - every document
//     with its value - then pulls commits that set, clear and change only a value, and a JSON write
//     that keeps one. Go opens the directory Kotlin wrote and reads the same values. A Kotlin
//     namespace without values refuses them.
//   - Kotlin to Go: values written to Kotlin's kdb-service through the Go client reach a fresh Go
//     node by Kotlin's snapshot, then by Kotlin's commits; a value the Go node writes is pushed to
//     Kotlin. Kotlin's host refuses a Go peer that does not take values, and a Go node with values
//     off refuses Kotlin's.
//
// Needs a JDK (it runs the Kotlin CLI and kdb-service through gradlew); skipped under -short.
func TestKotlinPeerSyncDocumentValuesInterop(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the Kotlin CLI and kdb-service through gradle")
	}
	repo := findRepoRoot(t)
	ns := "app/data"
	want := map[codec.UUID]document.Document{}

	openGo := func(root string, valuesOn bool) *server.KdbServerRuntime {
		t.Helper()
		var opts embed.FileRuntimeOptions
		if valuesOn {
			opts.DocumentValueMaxBytes = embed.DefaultDocumentValueMaxBytes
		}
		rt, err := embed.OpenFileRuntimeWithOptions(root, "app", ns, schema.None(), opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { rt.Close() })
		s := server.NewKdbServerRuntime(rt)
		s.NodeID = randomID(t)
		return s
	}
	listen := func(rt *server.KdbServerRuntime) string {
		ln, err := server.ListenPeerSync("tcp://127.0.0.1:0?bind=true", rt, ns)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		return ln.Addr().String()
	}
	goPull := func(into *server.KdbServerRuntime, uri string, prefer bool) (peersync.NamespaceSyncResult, error) {
		var transport stream.Transport = tcp.NewTransport(core.DefaultConnectOptions())
		if strings.HasPrefix(uri, "ws://") {
			transport = ws.NewTransport(core.DefaultConnectOptions())
		}
		res, err := peersync.SyncV2(wire.NewCodec(wire.EncodingJSON), transport, peersync.V2ClientConfig{
			NodeID: into.NodeID.String(), PeerURI: uri, Namespaces: []string{ns}, Local: into.PeerNamespaces(),
			Mode: peersync.SyncPull, PreferSnapshot: prefer, Timeout: time.Minute,
		})
		if err != nil {
			return peersync.NamespaceSyncResult{}, err
		}
		if len(res.Namespaces) != 1 {
			return peersync.NamespaceSyncResult{}, fmt.Errorf("%d namespaces", len(res.Namespaces))
		}
		return res.Namespaces[0], res.Namespaces[0].Err
	}
	write := func(rt *server.KdbServerRuntime, id codec.UUID, json string, value []byte, mode document.ValueMode) {
		t.Helper()
		if _, err := rt.UpsertValue(ns, id, json, value, mode, auth.Principal{}); err != nil {
			t.Fatal(err)
		}
		d := want[id]
		d.JSON = json
		switch mode {
		case document.ValueSet:
			d.Value = value
		case document.ValueClear:
			d.Value = nil
		}
		want[id] = d
	}
	requireGo := func(where string, rt *server.KdbServerRuntime) {
		t.Helper()
		for id, w := range want {
			d, _, found, err := rt.GetDocumentFull(ns, id)
			if err != nil || !found {
				t.Fatalf("%s: no document %s: %v", where, id, err)
			}
			if !sameJSON(d.JSON, w.JSON) || !bytes.Equal(d.Value, w.Value) {
				t.Fatalf("%s: document %s is %s / %x, want %s / %x", where, id, d.JSON, d.Value, w.JSON, w.Value)
			}
		}
	}
	// requireKotlinDir opens the directory Kotlin wrote with Go and checks every document and value.
	requireKotlinDir := func(where, dir, head string) {
		t.Helper()
		rt, err := embed.OpenFileRuntimeWithOptions(dir, "app", ns, schema.None(), embed.FileRuntimeOptions{})
		if err != nil {
			t.Fatalf("%s: Go cannot open Kotlin's directory: %v", where, err)
		}
		defer rt.Close()
		if !rt.DocumentValuesOn() {
			t.Fatalf("%s: Kotlin's marker does not record document values", where)
		}
		if h, _ := rt.DAG.Head(); h.Hex() != head {
			t.Fatalf("%s: Kotlin's directory is at %s, want %s", where, h.Hex(), head)
		}
		requireGo(where, server.NewKdbServerRuntime(rt))
	}
	headOf := func(rt *server.KdbServerRuntime) string {
		h, _ := rt.Runtime.DAG.Head()
		return h.Hex()
	}

	// --- Go to Kotlin ---------------------------------------------------------------------------

	// A holds the history; B bootstraps from A's snapshot, so B is shallow and a Kotlin node
	// pulling from it must take a snapshot too.
	a := openGo(t.TempDir(), true)
	ids := make([]codec.UUID, 8)
	for i := range ids {
		ids[i] = randomID(t)
		if i%2 == 0 {
			write(a, ids[i], fmt.Sprintf(`{"n":%d}`, i), []byte{byte(i), 0, 0xff, '"'}, document.ValueSet)
		} else {
			write(a, ids[i], fmt.Sprintf(`{"n":%d}`, i), nil, document.ValueKeep)
		}
	}
	b := openGo(t.TempDir(), true)
	if r, err := goPull(b, "tcp://"+listen(a), true); err != nil || r.Snapshot == "" {
		t.Fatalf("B did not bootstrap from A's snapshot: %v %+v", err, r)
	}
	requireGo("B", b)
	bAddr := listen(b)

	ktRoot := t.TempDir()
	kt := func(args ...string) string {
		return kotlinCLI(t, repo, append([]string{"--data-dir", ktRoot, "--document-value-max-kb", "64"}, args...)...)
	}
	kt("init", ns)
	kt("--peer-sync", "sync", ns, "kdb-tcp://"+bAddr)
	if got := headLine(kt("status", ns)); got != "HEAD "+headOf(b) {
		t.Fatalf("Kotlin is at %q after the bootstrap, B at %s", got, headOf(b))
	}
	requireKotlinDir("Kotlin's snapshot", ktRoot, headOf(b))

	// Commits on A: a value set, a value cleared, a value-only change, a JSON write keeping its
	// value. B pulls them, and Kotlin pulls them from B as history on top of its root.
	write(a, ids[1], `{"n":1}`, []byte("set later"), document.ValueSet)
	write(a, ids[0], `{"n":0,"cleared":true}`, nil, document.ValueClear)
	write(a, ids[2], `{"n":2}`, []byte("only the value changed"), document.ValueSet)
	write(a, ids[4], `{"n":"four"}`, nil, document.ValueKeep)
	if _, err := goPull(b, "tcp://"+listen(a), false); err != nil {
		t.Fatal(err)
	}
	requireGo("B after A's commits", b)
	kt("--peer-sync", "sync", ns, "kdb-tcp://"+bAddr)
	requireKotlinDir("Kotlin after B's commits", ktRoot, headOf(b))

	// A Kotlin namespace without values refuses them rather than hold what nothing records.
	offRoot := t.TempDir()
	kotlinCLI(t, repo, "--data-dir", offRoot, "init", ns)
	out, err := kotlinCLIErr(repo, "--data-dir", offRoot, "--peer-sync", "sync", ns, "kdb-tcp://"+bAddr)
	if err == nil || !strings.Contains(out, "takes no document values") {
		t.Fatalf("a Kotlin namespace with values off took them: %v\n%s", err, out)
	}

	// --- Kotlin to Go ---------------------------------------------------------------------------

	svc := startKdbService(t, repo, ktRoot, ns, "--document-value-max-kb", "64")
	defer svc.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var c *client.Client
	for i := 0; ; i++ {
		if c, err = client.Connect(ctx, svc.sql, ""); err == nil {
			break
		}
		if i == 50 {
			t.Fatalf("connect to kdb-service's SQL listener %s: %v", svc.sql, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer c.Close()
	kotlinWrite := func(id codec.UUID, json string, value []byte, clear bool) {
		t.Helper()
		if _, err := c.UpsertDocument(ctx, ns, client.DocWrite{DocID: id.String(), JSON: []byte(json), Value: value, ClearValue: clear}); err != nil {
			t.Fatalf("UpsertDocument on Kotlin: %v", err)
		}
		d := want[id]
		d.JSON = json
		if value != nil {
			d.Value = value
		} else if clear {
			d.Value = nil
		}
		want[id] = d
	}
	requireKotlin := func(where string) {
		t.Helper()
		for id, w := range want {
			d, _, err := c.GetDocument(ctx, ns, id.String())
			if err != nil || !sameJSON(string(d.JSON), w.JSON) || !bytes.Equal(d.Value, w.Value) {
				t.Fatalf("%s: Kotlin holds %s as %s / %x (%v), want %s / %x", where, id, d.JSON, d.Value, err, w.JSON, w.Value)
			}
		}
	}
	requireKotlin("kdb-service over Kotlin's directory")
	fresh := randomID(t)
	kotlinWrite(fresh, `{"kotlin":true}`, []byte{0xca, 0xfe}, false)

	// A fresh Go node bootstraps from Kotlin's snapshot (Kotlin is shallow and says so).
	g := openGo(t.TempDir(), true)
	if r, err := goPull(g, svc.peer, false); err != nil || r.Snapshot == "" {
		t.Fatalf("a fresh Go node did not bootstrap from Kotlin's snapshot: %v %+v", err, r)
	}
	requireGo("Go from Kotlin's snapshot", g)

	// Then Kotlin's commits: set, clear, value-only, keep.
	kotlinWrite(ids[3], `{"n":3}`, []byte("kotlin set"), false)
	kotlinWrite(ids[2], `{"n":2}`, nil, true)
	kotlinWrite(fresh, `{"kotlin":true}`, []byte{0xbe, 0xef}, false)
	kotlinWrite(ids[6], `{"n":"six"}`, nil, false)
	if _, err := goPull(g, svc.peer, false); err != nil {
		t.Fatalf("Go pulling Kotlin's commits: %v", err)
	}
	requireGo("Go after Kotlin's commits", g)

	// And a value Go writes is pushed to Kotlin's host.
	write(g, ids[5], `{"n":5}`, []byte("from go"), document.ValueSet)
	if _, err := syncWithKotlin(g, svc.peer, ns); err != nil {
		t.Fatalf("Go pushing to Kotlin: %v", err)
	}
	requireKotlin("Kotlin after Go's push")

	// Kotlin's host refuses its snapshot to a Go peer that does not take values (an older build)...
	was := peersync.ClientCapabilities
	peersync.ClientCapabilities = slices.DeleteFunc(slices.Clone(was), func(c string) bool { return c == wire.SyncCapValues })
	old := openGo(t.TempDir(), true)
	_, err = goPull(old, svc.peer, true)
	peersync.ClientCapabilities = was
	if err == nil || !strings.Contains(err.Error(), "UNSUPPORTED") && !strings.Contains(err.Error(), "does not take") {
		t.Fatalf("Kotlin sent values to a peer without the capability: %v", err)
	}
	// ...and a Go node with values off refuses Kotlin's.
	off := openGo(t.TempDir(), false)
	if _, err := goPull(off, svc.peer, true); !errors.Is(err, peersync.ErrValuesOff) {
		t.Fatalf("a Go node with values off took Kotlin's values: %v", err)
	}

	// The directory under the service still has the marker; nothing else is checked here.
	if marker, err := os.ReadFile(filepath.Join(ktRoot, "ns", "app", "data", "meta.json")); err != nil || !strings.Contains(string(marker), "document-values") {
		t.Fatalf("Kotlin's marker: %s %v", marker, err)
	}
}
