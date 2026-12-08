package index

import (
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
)

// #326: a single-field keyed index knows which documents carry its path - including those whose
// value it cannot key (an object, an empty array), which it files under PresentOnlyKey - and says
// whether it can vouch for the ones it does not hold.
func TestPresenceKnowsWhichDocumentsCarryThePath(t *testing.T) {
	d, err := dag.NewInMemoryCommitDag("app/presence")
	if err != nil {
		t.Fatal(err)
	}
	head, _ := d.Head()
	c, err := d.AppendCommit(document.Transaction{ID: codec.UUID{MSB: 1, LSB: 1}, BaseVersion: head}, head, document.EmptyDocumentTree(), nil, "")
	if err != nil {
		t.Fatal(err)
	}
	c1 := c.Hash
	s := NewMemoryStore(Descriptor{FieldName: "a", Fields: []string{"a"}, Type: IndexTypeBTree}, d)
	docs := []struct {
		body    string
		present bool
	}{
		{`{"a":3}`, true},
		{`{"a":{"o":1}}`, true},
		{`{"a":[]}`, true},
		{`{"a":[{"o":1}]}`, true},
		{`{"a":null}`, true},
		{`{"a":[1,{"o":1}]}`, true},
		{`{"b":1}`, false},
		{`{}`, false},
	}
	ids := make([]codec.UUID, len(docs))
	for i, doc := range docs {
		ids[i], _ = codec.RandomUUID()
		if err := s.PutDocument(ids[i], c1, doc.body); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantExact bool) {
		t.Helper()
		present, exact, err := s.Presence(ids, &c1)
		if err != nil {
			t.Fatal(err)
		}
		if exact != wantExact {
			t.Fatalf("exact=%v, want %v", exact, wantExact)
		}
		for i, doc := range docs {
			if present[i] != doc.present {
				t.Errorf("%s: present=%v", doc.body, present[i])
			}
		}
	}
	check(true)

	// The marker changes nothing the value reads return: an open range stops short of it, the
	// ordered walk still sees only natural keys, and a document filed only under it is unfiled.
	got, err := s.Range(Int64Key{Value: 0}, nil, &c1, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 { // 3, and the 1 in [1,{"o":1}]
		t.Fatalf("open range returned %d ids, want 2", len(got))
	}
	only, err := s.KeysOnlyOfTypes(naturalKindsForTest, &c1)
	if err != nil || !only {
		t.Fatalf("KeysOnlyOfTypes = %v, %v", only, err)
	}
	unfiled, err := s.Unfiled(ids, &c1)
	if err != nil {
		t.Fatal(err)
	}
	if len(unfiled) != 5 { // the object, [], [{"o":1}], and the two without the path
		t.Fatalf("unfiled %d, want 5", len(unfiled))
	}

	// A snapshot carries the guarantee across a restart.
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewMemoryStore(s.Descriptor(), d)
	if err := restored.RestoreSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	s = restored
	check(true)

	// A snapshot written before the flag existed does not: its writer filed no markers.
	old := append([]byte(nil), snap...)
	old[len(keyedSnapshotMagic)+1] &^= snapFlagPresence
	if err := s.RestoreSnapshot(old); err != nil {
		t.Fatal(err)
	}
	present, exact, err := s.Presence(ids, &c1)
	if err != nil || exact || !present[0] {
		t.Fatalf("old snapshot: present[0]=%v exact=%v err=%v", present[0], exact, err)
	}

	// Nor do raw entries (replicated hints); emptying the store restores it.
	s = NewMemoryStore(s.Descriptor(), d)
	if err := s.Put(Entry{DocID: ids[0], Key: Int64Key{Value: 3}, CommitHash: c1}); err != nil {
		t.Fatal(err)
	}
	if _, exact, _ := s.Presence(ids[:1], &c1); exact {
		t.Fatal("exact after a raw Put")
	}
	if err := s.Clear(); err != nil {
		t.Fatal(err)
	}
	if _, exact, _ := s.Presence(ids[:1], &c1); !exact {
		t.Fatal("not exact after Clear")
	}

	// A composite index does not answer.
	comp := NewMemoryStore(Descriptor{FieldName: "a", Fields: []string{"a", "b"}, Type: IndexTypeHash}, d)
	if _, _, err := comp.Presence(ids, &c1); err == nil {
		t.Fatal("composite index answered Presence")
	}
}

var naturalKindsForTest = []Key{NullKey{}, BoolKey{}, Int64Key{}, Float64Key{}, StringKey{}}
