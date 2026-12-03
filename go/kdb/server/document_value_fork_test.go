package server

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/index/stores"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/storage"
)

// "Keep both" settlements with document values: the fork copy keeps the losing side's whole
// state - its value as well as its body - and the kept document keeps its own, the same on both
// nodes. Every path that forks is covered: a stored procedure inside the merge, an operator's
// choice over a queued divergence, and an authority overruling a provisional decision.

// newValueMetaNode is newMetaNode over a file runtime with document values on.
func newValueMetaNode(t *testing.T) metaNode {
	t.Helper()
	data := openValueRuntime(t, t.TempDir(), storage.HistoryModeFull)
	t.Cleanup(func() { data.Runtime.Close() })
	set := NewNamespaceSet(data.Runtime.TxnCoordinator())
	data.NodeID = mustRandomUUID(t)
	if _, err := data.OpenIndexes(stores.Options{}); err != nil {
		t.Fatal(err)
	}
	data.Namespaces = set
	if err := set.Add(data); err != nil {
		t.Fatal(err)
	}
	mrt, err := embed.OpenMemoryRuntime("_kdb", MetaNamespace, schema.None())
	if err != nil {
		t.Fatal(err)
	}
	meta := NewKdbServerRuntime(mrt)
	meta.NodeID = data.NodeID
	set.AddSystem(meta)
	store := NewMetaStore(meta, set)
	t.Cleanup(store.Close)
	return metaNode{data: data, meta: meta, store: store}
}

// docState is a document's body and value.
type docState struct {
	json  string
	value []byte
}

func (s docState) String() string { return fmt.Sprintf("%s / %q", s.json, s.value) }

// writeState replaces doc with s on n, the value spelled out.
func writeState(t *testing.T, n metaNode, doc codec.UUID, s docState) {
	t.Helper()
	w := document.WriteOp{DocID: doc, Patch: s.json, Replace: true, ValueMode: document.ValueClear}
	if len(s.value) > 0 {
		w.Value, w.ValueMode = s.value, document.ValueSet
	}
	if _, err := n.data.writeAtHead([]document.Op{w}, auth.Principal{}); err != nil {
		t.Fatal(err)
	}
}

func holds(d *document.Document, s docState) bool {
	return d != nil && d.JSON == s.json && bytes.Equal(d.Value, s.value)
}

// diverge gives both nodes doc at base, then writes onA on a and onB on b.
func diverge(t *testing.T, a, b metaNode, base, onA, onB docState) codec.UUID {
	t.Helper()
	doc := mustRandomUUID(t)
	writeState(t, a, doc, base)
	mustSync(t, a, b)
	writeState(t, a, doc, onA)
	awaitNextTimestamp() // b's write is the later one
	writeState(t, b, doc, onB)
	return doc
}

// requireKeptBoth checks both nodes converged on doc holding kept and a fork of doc holding lost,
// value and all.
func requireKeptBoth(t *testing.T, a, b metaNode, doc codec.UUID, kept, lost docState) {
	t.Helper()
	if mustHeadOf(t, a.data) != mustHeadOf(t, b.data) {
		t.Fatal("the nodes did not converge on one head")
	}
	forkID := peersync.ForkID(doc, lost.json, lost.value)
	for name, n := range map[string]metaNode{"A": a, "B": b} {
		if d := readValueDoc(t, n.data, doc); !holds(d, kept) {
			t.Fatalf("%s: the kept document holds %v, want %v", name, d, kept)
		}
		f := readValueDoc(t, n.data, forkID)
		if f == nil {
			t.Fatalf("%s: no fork of %v at %s", name, lost, forkID)
		}
		if !strings.Contains(f.JSON, `"conflictOf"`) || !strings.Contains(f.JSON, strings.TrimSuffix(strings.TrimPrefix(lost.json, "{"), "}")) {
			t.Fatalf("%s: the fork holds %s, want %s with a back-reference", name, f.JSON, lost.json)
		}
		if !bytes.Equal(f.Value, lost.value) {
			t.Fatalf("%s: the fork's value is %q, want the losing side's %q", name, f.Value, lost.value)
		}
	}
}

// keepBothCases are divergent edits a keep-both settles. B writes last.
var keepBothCases = []struct {
	name          string
	base, onA, on docState
}{
	{"both change body and value",
		docState{`{"qty":1}`, []byte("base")}, docState{`{"qty":5}`, []byte("a-secret")}, docState{`{"qty":9}`, []byte("b-secret")}},
	{"both change only the value",
		docState{`{"qty":1}`, []byte("base")}, docState{`{"qty":1}`, []byte("a-secret")}, docState{`{"qty":1}`, []byte("b-secret")}},
	{"one side changes only the value",
		docState{`{"qty":1}`, []byte("base")}, docState{`{"qty":5}`, []byte("base")}, docState{`{"qty":1}`, []byte("b-secret")}},
	{"one side clears the value",
		docState{`{"qty":1}`, []byte("base")}, docState{`{"qty":5}`, nil}, docState{`{"qty":9}`, []byte("b-secret")}},
}

// TestProcedureForkKeepsBothValues: a stored procedure that keeps both sides, inside the merge.
func TestProcedureForkKeepsBothValues(t *testing.T) {
	for _, tc := range keepBothCases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := newValueMetaNode(t), newValueMetaNode(t)
			const keepBoth = `function main(c) { return { fork: { keep: "side0" } }; }`
			if err := a.store.SetProcedure("app/data", "keepBoth", keepBoth); err != nil {
				t.Fatal(err)
			}
			if err := a.store.SetResolution("app/data", procedureChain("keepBoth")); err != nil {
				t.Fatal(err)
			}
			shareDefinition(t, a, b, "B to apply the definitions", func() bool {
				return b.data.ProcedureHash("keepBoth") != "" && b.data.ResolutionChainOf() != nil
			})
			doc := diverge(t, a, b, tc.base, tc.onA, tc.on)
			if ns := mustSync(t, a, b); len(ns.Conflicts) > 0 {
				t.Fatalf("the procedure left conflicts: %+v", ns.Conflicts)
			}
			mustSync(t, b, a)
			// Side 0 is the merge's first parent's, which neither test node chooses; whichever it
			// was, the other side must be in the fork.
			kept, lost := tc.onA, tc.on
			if !holds(readValueDoc(t, a.data, doc), kept) {
				kept, lost = lost, kept
			}
			requireKeptBoth(t, a, b, doc, kept, lost)
		})
	}
}

// TestOperatorForkKeepsBothValues: an operator resolves a queued divergence by keeping both.
func TestOperatorForkKeepsBothValues(t *testing.T) {
	for _, tc := range keepBothCases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := newValueMetaNode(t), newValueMetaNode(t)
			doc := diverge(t, a, b, tc.base, tc.onA, tc.on)
			if _, err := syncPatterns(t, a, b, "app/data"); err != nil {
				t.Fatal(err)
			}
			// Whichever node queued the divergence resolves it, keeping its peer's side.
			n, other, kept, lost := a, b, tc.on, tc.onA
			es := a.data.Conflicts.List()
			if len(es) == 0 {
				n, other, kept, lost = b, a, tc.onA, tc.on
				es = b.data.Conflicts.List()
			}
			if len(es) != 1 || es[0].Kind != peersync.ConflictDivergence {
				t.Fatalf("expected one queued divergence, got A %+v B %+v", a.data.Conflicts.List(), b.data.Conflicts.List())
			}
			if _, err := n.data.ResolveConflict(es[0].ID, map[codec.UUID]peersync.Choice{doc: {Fork: &peersync.ForkChoice{Keep: "remote"}}}, auth.Principal{}); err != nil {
				t.Fatal(err)
			}
			mustSync(t, n, other)
			mustSync(t, other, n)
			requireKeptBoth(t, a, b, doc, kept, lost)
		})
	}
}

// TestProvisionalForkKeepsBothValues: an authority overrules a provisional decision by keeping
// both - the displaced side back at the document, the merge's choice in the fork. The chain's
// field-merge rule decides a conflict where at most one side changed the body, so only the cases
// where both sides changed it get as far as the authority.
func TestProvisionalForkKeepsBothValues(t *testing.T) {
	for _, tc := range keepBothCases {
		if tc.onA.json == tc.on.json || tc.onA.json == tc.base.json || tc.on.json == tc.base.json {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			a, b := newValueMetaNode(t), newValueMetaNode(t)
			withAuthority(t, a, b, peersync.PendingProvisional, "")
			doc := diverge(t, a, b, tc.base, tc.onA, tc.on)
			mustSync(t, a, b)
			// The provisional merge took the later write, B's, with its value.
			if d := readValueDoc(t, a.data, doc); !holds(d, tc.on) {
				t.Fatalf("the provisional merge holds %v, want %v", d, tc.on)
			}
			es := authorityEntries(a.data.Conflicts)
			if len(es) != 1 {
				t.Fatalf("expected one provisional entry, got %+v", es)
			}
			if _, err := a.data.ResolveConflict(es[0].ID, map[codec.UUID]peersync.Choice{doc: {Fork: &peersync.ForkChoice{Keep: "remote"}}}, auth.Principal{}); err != nil {
				t.Fatal(err)
			}
			mustSync(t, a, b)
			requireKeptBoth(t, a, b, doc, tc.onA, tc.on)
		})
	}
}

// TestProvisionalTakeRestoresTheDisplacedValue: taking the displaced side gives it back its value,
// and confirming the merge's choice keeps the value the document holds.
func TestProvisionalTakeRestoresTheDisplacedValue(t *testing.T) {
	tc := keepBothCases[0]
	for _, take := range []string{"remote", "local"} {
		t.Run(take, func(t *testing.T) {
			a, b := newValueMetaNode(t), newValueMetaNode(t)
			withAuthority(t, a, b, peersync.PendingProvisional, "")
			doc := diverge(t, a, b, tc.base, tc.onA, tc.on)
			mustSync(t, a, b)
			es := authorityEntries(a.data.Conflicts)
			if len(es) != 1 {
				t.Fatalf("expected one provisional entry, got %+v", es)
			}
			if _, err := a.data.ResolveConflict(es[0].ID, map[codec.UUID]peersync.Choice{doc: {Take: take}}, auth.Principal{}); err != nil {
				t.Fatal(err)
			}
			mustSync(t, a, b)
			want := tc.on
			if take == "remote" {
				want = tc.onA
			}
			for name, n := range map[string]metaNode{"A": a, "B": b} {
				if d := readValueDoc(t, n.data, doc); !holds(d, want) {
					t.Fatalf("%s holds %v, want %v", name, d, want)
				}
			}
		})
	}
}
