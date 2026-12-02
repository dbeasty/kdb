package server

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/transaction"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/transport/tcp"
	"github.com/limidus/kdb/go/kdb/wire"
)

// Document values over peer sync (peersync/values.go): every path that hands a document over as a
// body - snapshot pages, DOC_FETCH, OBJECT_FETCH (repair, scrub), PROJECT_PAGE - carries its value
// to a peer that agreed wire.SyncCapValues, and refuses it to one that did not.

// valueState is what a node should hold: each live document's JSON and value, and the ids that
// must be absent.
type valueState struct {
	live map[codec.UUID]document.Document
	gone []codec.UUID
}

func openValueNode(t *testing.T, root string, mode storage.HistoryMode) *KdbServerRuntime {
	t.Helper()
	rt := openValueRuntime(t, root, mode)
	rt.NodeID = codec.DerivedUUID("value-node:" + root)
	return rt
}

// seedValues writes, on rt, documents whose values went through every change across versions: set
// then replaced, never set, set then cleared, set then deleted, set late, and one big enough to
// fill pages on its own.
func seedValues(t *testing.T, rt *KdbServerRuntime) valueState {
	t.Helper()
	ids := make([]codec.UUID, 6)
	for i := range ids {
		ids[i] = codec.UUID{MSB: int64(i + 1), LSB: 77}
	}
	big := bytes.Repeat([]byte{0xa5, 0, 0x5a, '"'}, 10_000) // 40 KB, past any page size used here
	set := func(id codec.UUID, json string, v []byte) document.Op {
		return document.WriteOp{DocID: id, Patch: json, Value: v, ValueMode: document.ValueSet}
	}
	commitValueOps(t, rt,
		set(ids[0], `{"n":0}`, []byte("first")),
		document.WriteOp{DocID: ids[1], Patch: `{"n":1}`},
		set(ids[2], `{"n":2}`, []byte("to be cleared")),
		set(ids[3], `{"n":3}`, []byte("to be deleted")),
		document.WriteOp{DocID: ids[4], Patch: `{"n":4}`},
		set(ids[5], `{"n":5}`, big),
	)
	commitValueOps(t, rt,
		set(ids[0], `{"n":0,"v":2}`, []byte("second")),
		document.WriteOp{DocID: ids[2], Patch: `{"n":2,"cleared":true}`, ValueMode: document.ValueClear},
		document.DeleteOp{DocID: ids[3]},
		set(ids[4], `{"n":4}`, []byte{0, 1, 2, 0xff}),
	)
	return valueState{
		live: map[codec.UUID]document.Document{
			ids[0]: {JSON: `{"n":0,"v":2}`, Value: []byte("second")},
			ids[1]: {JSON: `{"n":1}`},
			ids[2]: {JSON: `{"n":2,"cleared":true}`},
			ids[4]: {JSON: `{"n":4}`, Value: []byte{0, 1, 2, 0xff}},
			ids[5]: {JSON: `{"n":5}`, Value: big},
		},
		gone: []codec.UUID{ids[3]},
	}
}

func requireValueState(t *testing.T, where string, rt *KdbServerRuntime, want valueState) {
	t.Helper()
	for id, d := range want.live {
		wantValue(t, fmt.Sprintf("%s: %s", where, id), readValueDoc(t, rt, id), d.JSON, d.Value)
	}
	for _, id := range want.gone {
		if d := readValueDoc(t, rt, id); d != nil {
			t.Fatalf("%s: deleted document %s is present: %s", where, id, d.JSON)
		}
	}
}

func serveValues(t *testing.T, rt *KdbServerRuntime) string {
	t.Helper()
	ln, err := ListenPeerSync("tcp://127.0.0.1:0?bind=true", rt, valueNS)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return "tcp://" + ln.Addr().String()
}

func pullValues(rt *KdbServerRuntime, addr string, snapshot bool) (peersync.V2Result, error) {
	return peersync.SyncV2(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
		NodeID: rt.NodeID.String(), PeerURI: addr, Namespaces: []string{valueNS},
		Mode: peersync.SyncPull, Local: rt.PeerNamespaces(), PreferSnapshot: snapshot, PageBytes: 200,
	})
}

// withoutValuesCap makes this process's peer-sync clients an older build's, which does not offer
// wire.SyncCapValues, until the test ends.
func withoutValuesCap(t *testing.T) {
	t.Helper()
	was := peersync.ClientCapabilities
	t.Cleanup(func() { peersync.ClientCapabilities = was })
	peersync.ClientCapabilities = slices.DeleteFunc(slices.Clone(was), func(c string) bool { return c == wire.SyncCapValues })
}

// TestPeerSyncSnapshotCarriesDocumentValues: a node bootstraps from a peer's snapshot of a
// namespace with values, in small pages, and holds every document with its value - across later
// commits that clear and set values, and across a restart. Under both history modes.
func TestPeerSyncSnapshotCarriesDocumentValues(t *testing.T) {
	for _, mode := range []storage.HistoryMode{storage.HistoryModeFull, storage.HistoryModeNone} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			source := openValueNode(t, t.TempDir(), mode)
			defer source.Runtime.Close()
			want := seedValues(t, source)
			addr := serveValues(t, source)

			dir := t.TempDir()
			b := openValueNode(t, dir, mode)
			res, err := pullValues(b, addr, true)
			if err != nil || res.Namespaces[0].Err != nil || res.Namespaces[0].Snapshot == "" {
				b.Runtime.Close()
				t.Fatalf("bootstrap: %v %+v", err, res)
			}
			requireValueState(t, "after the snapshot", b, want)

			// Later commits flow as commits, values in the stored op: clear one, set another.
			var cleared, setLate codec.UUID
			for id, d := range want.live {
				switch {
				case len(d.Value) > 0 && len(d.Value) < 100 && cleared == (codec.UUID{}):
					cleared = id
				case len(d.Value) == 0 && setLate == (codec.UUID{}):
					setLate = id
				}
			}
			commitValueOps(t, source,
				document.WriteOp{DocID: cleared, Patch: `{"later":"cleared"}`, Replace: true, ValueMode: document.ValueClear},
				document.WriteOp{DocID: setLate, Patch: `{"later":"set"}`, Replace: true, Value: []byte("late"), ValueMode: document.ValueSet},
			)
			want.live[cleared] = document.Document{JSON: `{"later":"cleared"}`}
			want.live[setLate] = document.Document{JSON: `{"later":"set"}`, Value: []byte("late")}
			if res, err := pullValues(b, addr, false); err != nil || res.Namespaces[0].Err != nil {
				b.Runtime.Close()
				t.Fatalf("pull after the snapshot: %v %+v", err, res)
			}
			requireValueState(t, "after a pull", b, want)
			bh, _ := b.Runtime.DAG.Head()
			sh, _ := source.Runtime.DAG.Head()
			if bh != sh {
				t.Fatalf("heads differ after the pull: %s vs %s", bh.Hex(), sh.Hex())
			}

			// A replace that keeps the value, on the bootstrapped node, reads the installed value.
			keep := cleared
			for id, d := range want.live {
				if len(d.Value) > 0 && len(d.Value) < 100 {
					keep = id
					break
				}
			}
			commitValueOps(t, b, document.WriteOp{DocID: keep, Patch: `{"kept":true}`, Replace: true})
			kept := want.live[keep]
			kept.JSON = `{"kept":true}`
			want.live[keep] = kept
			b.Runtime.Close()

			b = openValueNode(t, dir, mode)
			defer b.Runtime.Close()
			requireValueState(t, "after a restart", b, want)
		})
	}
}

// TestPeerSyncDocFetchAndRepairCarryDocumentValues: DOC_FETCH answers with values, proved against
// the tree, and OBJECT_FETCH (repair) returns each asked-for version with its value.
func TestPeerSyncDocFetchAndRepairCarryDocumentValues(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	want := seedValues(t, source)
	addr := serveValues(t, source)
	ids := append(slices.Collect(func(yield func(codec.UUID) bool) {
		for id := range want.live {
			if !yield(id) {
				return
			}
		}
	}), want.gone...)

	docs, err := peersync.OpenDocSession(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
		NodeID: "reader", PeerURI: addr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer docs.Close()
	_, got, err := docs.FetchDocs(valueNS, "", ids)
	if err != nil {
		t.Fatalf("DOC_FETCH: %v", err)
	}
	for id, d := range want.live {
		if g := got[id]; !g.Present || g.Body != d.JSON || !bytes.Equal(g.Value, d.Value) {
			t.Fatalf("DOC_FETCH %s: %+v", id, g)
		}
	}
	for _, id := range want.gone {
		if got[id].Present {
			t.Fatalf("DOC_FETCH: deleted %s is present", id)
		}
	}

	repair, err := peersync.OpenRepairSession(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
		NodeID: "repairer", PeerURI: addr, Namespaces: []string{valueNS},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repair.Close()
	wanted := map[codec.UUID]codec.Hash{}
	for id, d := range want.live {
		d.ID = id
		h, err := d.ContentHash()
		if err != nil {
			t.Fatal(err)
		}
		wanted[id] = h
	}
	fetched, err := repair.Fetch(valueNS, wanted, "")
	if err != nil || len(fetched) != len(wanted) {
		t.Fatalf("OBJECT_FETCH: %d of %d, %v", len(fetched), len(wanted), err)
	}
	for id, d := range want.live {
		if g := fetched[id]; g.JSON != d.JSON || !bytes.Equal(g.Value, d.Value) {
			t.Fatalf("OBJECT_FETCH %s: %s / %d-byte value", id, g.JSON, len(g.Value))
		}
	}
}

// TestScrubRepairsADocumentWithAValueFromAPeer: a body with a value damaged on disk is repaired
// from a peer with its value, and reads back whole after a restart.
func TestScrubRepairsADocumentWithAValueFromAPeer(t *testing.T) {
	dir := t.TempDir()
	a := openValueNode(t, dir, storage.HistoryModeFull)
	peer := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer peer.Runtime.Close()
	id := mustRandomUUID(t)
	secret := []byte("the secret survives the repair")
	commitValueOps(t, a, document.WriteOp{DocID: id, Patch: `{"payload":"needle-value-doc"}`, Value: secret, ValueMode: document.ValueSet})
	syncTo(t, a, peer)
	wantValue(t, "the peer", readValueDoc(t, peer, id), `{"payload":"needle-value-doc"}`, secret)
	a.Runtime.Close()

	if n := corruptOnDisk(t, dir, "needle-value-doc"); n == 0 {
		t.Fatal("the body was not found on disk to corrupt")
	}
	a = openValueNode(t, dir, storage.HistoryModeFull)
	if d, err := a.Runtime.Storage.GetDocument(valueNS, id, headTreeOf(t, a)); err == nil && d != nil && d.JSON == `{"payload":"needle-value-doc"}` {
		a.Runtime.Close()
		t.Fatal("the corrupted body still reads - the test is not exercising damage")
	}
	fetch, stop := fetcherFrom(t, peer)
	defer stop()
	rep, err := a.Scrub(fetch)
	if err != nil || len(rep.Repaired) != 1 {
		a.Runtime.Close()
		t.Fatalf("repair: %+v %v", rep, err)
	}
	wantValue(t, "repaired", readValueDoc(t, a, id), `{"payload":"needle-value-doc"}`, secret)
	a.Runtime.Close()

	a = openValueNode(t, dir, storage.HistoryModeFull)
	defer a.Runtime.Close()
	wantValue(t, "repaired, after a restart", readValueDoc(t, a, id), `{"payload":"needle-value-doc"}`, secret)
}

func headTreeOf(t *testing.T, rt *KdbServerRuntime) codec.Hash {
	t.Helper()
	_, c, _, err := rt.Runtime.DAG.HeadCommit()
	if err != nil {
		t.Fatal(err)
	}
	return c.DocumentTreeHash
}

// TestProjectionCarriesDocumentValues: a filtered projection holds the documents it takes with
// their values, follows a value being cleared at the source, and its read-through answers with the
// value too.
func TestProjectionCarriesDocumentValues(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	addr := serveValues(t, source)
	eu, us := mustRandomUUID(t), mustRandomUUID(t)
	commitValueOps(t, source,
		document.WriteOp{DocID: eu, Patch: `{"region":"EU"}`, Value: []byte("eu secret"), ValueMode: document.ValueSet},
		document.WriteOp{DocID: us, Patch: `{"region":"US"}`, Value: []byte("us secret"), ValueMode: document.ValueSet},
	)
	const filter = "region = 'EU'"
	projectInto := func(replica *KdbServerRuntime) error {
		_, err := peersync.SyncProjection(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.ProjectionConfig{
			NodeID: "replica", PeerURI: addr, Namespace: valueNS, Filter: filter, PageBytes: 60,
			Target: replica.ProjectionTarget(),
		})
		return err
	}

	// A projection whose namespace takes no values refuses them rather than holding the JSON alone.
	off, err := embed.OpenMemoryRuntime("app", peersync.ProjectionNamespace(valueNS, filter), schema.None())
	if err != nil {
		t.Fatal(err)
	}
	offReplica := NewKdbServerRuntime(off)
	offReplica.ProjectionOf = valueNS
	var tooLarge *ValueTooLargeError
	if err := projectInto(offReplica); !errors.As(err, &tooLarge) {
		t.Fatalf("a projection without values must refuse them: %v", err)
	}

	rt, err := embed.OpenFileRuntimeWithOptions(t.TempDir(), "app", peersync.ProjectionNamespace(valueNS, filter), schema.None(),
		embed.FileRuntimeOptions{DocumentValueMaxBytes: embed.MaxDocumentValueBytes})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	replica := NewKdbServerRuntime(rt)
	replica.ProjectionOf = valueNS
	project := func() {
		t.Helper()
		if err := projectInto(replica); err != nil {
			t.Fatalf("projection sync: %v", err)
		}
	}
	held := func() document.Document {
		t.Helper()
		d, _, found, err := replica.GetDocumentFull(replica.Runtime.DefaultNamespace, eu)
		if err != nil || !found {
			t.Fatalf("projection: %v %v", found, err)
		}
		return d
	}
	project()
	if d := held(); d.JSON != `{"region":"EU"}` || string(d.Value) != "eu secret" {
		t.Fatalf("projected: %s / %q", d.JSON, d.Value)
	}
	commitValueOps(t, source, document.WriteOp{DocID: eu, Patch: `{"region":"EU","n":2}`, Replace: true, ValueMode: document.ValueClear})
	project()
	if d := held(); d.JSON != `{"region":"EU","n":2}` || len(d.Value) != 0 {
		t.Fatalf("a value cleared at the source survives on the projection: %s / %q", d.JSON, d.Value)
	}

	replica.ReadThrough = &ReadThrough{Open: func() (*peersync.RepairSession, string, error) {
		s, err := peersync.OpenDocSession(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
			NodeID: "edge", PeerURI: addr,
		})
		return s, valueNS, err
	}}
	defer replica.ReadThrough.Close()
	d, _, found, err := replica.ReadDocumentFull(replica.Runtime.DefaultNamespace, us)
	if err != nil || !found || d.JSON != `{"region":"US"}` || string(d.Value) != "us secret" {
		t.Fatalf("read-through: %s / %q %v %v", d.JSON, d.Value, found, err)
	}
}

// TestPeerSyncRefusesDocumentValuesToAPeerWithoutThem: a peer that did not agree SyncCapValues
// (an older build) is refused every document with a value - snapshot, DOC_FETCH, OBJECT_FETCH -
// never sent its JSON alone, and takes nothing in. A namespace without values syncs as before.
func TestPeerSyncRefusesDocumentValuesToAPeerWithoutThem(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	want := seedValues(t, source)
	addr := serveValues(t, source)
	withoutValuesCap(t)

	old := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer old.Runtime.Close()
	res, err := pullValues(old, addr, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Namespaces) != 1 || res.Namespaces[0].Err == nil || !strings.Contains(res.Namespaces[0].Err.Error(), "does not take") {
		t.Fatalf("an old peer was not refused a snapshot with values: %+v", res.Namespaces)
	}
	if _, c, _, _ := old.Runtime.DAG.HeadCommit(); len(c.ParentHashes) != 0 {
		t.Fatal("the old peer took in the snapshot")
	}

	var valued codec.UUID
	for id, d := range want.live {
		if len(d.Value) > 0 {
			valued = id
			break
		}
	}
	docs, err := peersync.OpenDocSession(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{NodeID: "old-reader", PeerURI: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer docs.Close()
	if _, got, err := docs.FetchDocs(valueNS, "", []codec.UUID{valued}); err == nil {
		t.Fatalf("DOC_FETCH of a document with a value answered an old peer: %+v", got)
	} else if !strings.Contains(err.Error(), "does not take") {
		t.Fatalf("DOC_FETCH refused for another reason: %v", err)
	}

	repair, err := peersync.OpenRepairSession(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
		NodeID: "old-repairer", PeerURI: addr, Namespaces: []string{valueNS},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repair.Close()
	d := want.live[valued]
	d.ID = valued
	h, _ := d.ContentHash()
	got, err := repair.Fetch(valueNS, map[codec.UUID]codec.Hash{valued: h}, "")
	var remote *peersync.RemoteError
	if len(got) != 0 || !errors.As(err, &remote) || remote.Code != wire.ErrorCodeUnsupported {
		t.Fatalf("OBJECT_FETCH of a document with a value must be refused UNSUPPORTED to an old peer: %v %v", got, err)
	}

	// A namespace that holds no value syncs with the old peer exactly as before.
	plain := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer plain.Runtime.Close()
	for i := 0; i < 5; i++ {
		if _, err := plain.Upsert(valueNS, mustRandomUUID(t), fmt.Sprintf(`{"i":%d}`, i), auth.Principal{}); err != nil {
			t.Fatal(err)
		}
	}
	old2 := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer old2.Runtime.Close()
	if res, err := pullValues(old2, serveValues(t, plain), true); err != nil || res.Namespaces[0].Err != nil || res.Namespaces[0].Snapshot == "" {
		t.Fatalf("an old peer bootstrapping a namespace without values: %v %+v", err, res)
	}
}

// TestPeerSyncRefusesDocumentValuesIntoANamespaceWithoutThem: a node whose namespace takes no
// values (no --document-value-max-kb, no marker) refuses a snapshot or a commit that brings one,
// instead of holding values nothing records it holds.
func TestPeerSyncRefusesDocumentValuesIntoANamespaceWithoutThem(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	seedValues(t, source)
	addr := serveValues(t, source)

	for _, snapshot := range []bool{true, false} {
		rt, err := embed.OpenFileRuntime(t.TempDir(), "app", valueNS, schema.None())
		if err != nil {
			t.Fatal(err)
		}
		off := NewKdbServerRuntime(rt)
		off.NodeID = mustRandomUUID(t)
		res, err := pullValues(off, addr, snapshot)
		if err == nil && len(res.Namespaces) == 1 {
			err = res.Namespaces[0].Err
		}
		if !errors.Is(err, peersync.ErrValuesOff) {
			rt.Close()
			t.Fatalf("snapshot=%v: want ErrValuesOff, got %v", snapshot, err)
		}
		if _, c, _, _ := off.Runtime.DAG.HeadCommit(); len(c.ParentHashes) != 0 {
			rt.Close()
			t.Fatalf("snapshot=%v: the namespace without values moved its head", snapshot)
		}
		rt.Close()
	}
}

// TestPeerSyncMergeCarriesDocumentValues: two nodes diverge - one changes a document's value only,
// both change another's value to different ones with the same JSON - and the merge keeps the
// one-sided change and settles the conflict to one side's value, the same on both nodes.
func TestPeerSyncMergeCarriesDocumentValues(t *testing.T) {
	a := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer a.Runtime.Close()
	b := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer b.Runtime.Close()
	for _, n := range []*KdbServerRuntime{a, b} {
		n.PeerSyncConflictPolicy = transaction.ConflictPolicyLastWrite // merge divergence, settling conflicts
	}
	only, both, plain := codec.UUID{MSB: 1, LSB: 9}, codec.UUID{MSB: 2, LSB: 9}, codec.UUID{MSB: 3, LSB: 9}
	set := func(id codec.UUID, json, v string) document.Op {
		return document.WriteOp{DocID: id, Patch: json, Replace: true, Value: []byte(v), ValueMode: document.ValueSet}
	}
	commitValueOps(t, a, set(only, `{"o":1}`, "base"), set(both, `{"b":1}`, "base"), document.WriteOp{DocID: plain, Patch: `{"p":1}`})
	syncTo(t, a, b)

	// a pulls and merges: the one-sided value change comes from b, the remote side of that merge.
	commitValueOps(t, a, set(both, `{"b":1}`, "a's"))
	commitValueOps(t, b, set(only, `{"o":1}`, "changed on b"), set(both, `{"b":1}`, "b's"), document.WriteOp{DocID: plain, Patch: `{"p":2}`, Replace: true})
	syncTo(t, a, b)
	syncTo(t, b, a)

	ha, _ := a.Runtime.DAG.Head()
	hb, _ := b.Runtime.DAG.Head()
	if ha != hb {
		t.Fatalf("the nodes did not converge: %s vs %s", ha.Hex(), hb.Hex())
	}
	for _, n := range []*KdbServerRuntime{a, b} {
		wantValue(t, "the one-sided value change", readValueDoc(t, n, only), `{"o":1}`, []byte("changed on b"))
		wantValue(t, "the untouched value", readValueDoc(t, n, plain), `{"p":2}`, nil)
	}
	va, vb := readValueDoc(t, a, both), readValueDoc(t, b, both)
	if va == nil || vb == nil || va.JSON != `{"b":1}` || !bytes.Equal(va.Value, vb.Value) ||
		(string(va.Value) != "a's" && string(va.Value) != "b's") {
		t.Fatalf("the value conflict settled differently or to neither side: %v / %v", va, vb)
	}
}

// TestPeerSyncSquashCarriesDocumentValues: a squash catch-up jumps a node to the peer's head with
// the changed documents fetched by content hash - values included, and durable across a restart.
func TestPeerSyncSquashCarriesDocumentValues(t *testing.T) {
	source := openValueNode(t, t.TempDir(), storage.HistoryModeFull)
	defer source.Runtime.Close()
	addr := serveValues(t, source)
	dir := t.TempDir()
	b := openValueNode(t, dir, storage.HistoryModeFull)
	commitValueOps(t, source, document.WriteOp{DocID: codec.UUID{MSB: 99, LSB: 1}, Patch: `{"before":true}`})
	if res, err := pullValues(b, addr, false); err != nil || res.Namespaces[0].Err != nil {
		b.Runtime.Close()
		t.Fatalf("first pull: %v %+v", err, res)
	}
	want := seedValues(t, source)
	res, err := peersync.SyncV2(wire.NewCodec(wire.EncodingJSON), tcp.NewTransport(core.DefaultConnectOptions()), peersync.V2ClientConfig{
		NodeID: b.NodeID.String(), PeerURI: addr, Namespaces: []string{valueNS},
		Mode: peersync.SyncPull, Local: b.PeerNamespaces(), CatchUp: peersync.CatchUpSquash,
	})
	if err != nil || res.Namespaces[0].Err != nil || res.Namespaces[0].Squashed == "" {
		b.Runtime.Close()
		t.Fatalf("squash: %v %+v", err, res)
	}
	requireValueState(t, "after the squash", b, want)
	b.Runtime.Close()
	b = openValueNode(t, dir, storage.HistoryModeFull)
	defer b.Runtime.Close()
	requireValueState(t, "after the squash and a restart", b, want)
}
