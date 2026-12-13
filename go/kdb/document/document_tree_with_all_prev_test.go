package document

import (
	"math/rand"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
)

func seededUUID(rng *rand.Rand) codec.UUID {
	var b [16]byte
	rng.Read(b[:])
	return keyUUID(&b)
}

// A batch update gives the tree, the size and the previous versions that updating one document
// at a time gives - from an empty tree and a full one, for new documents, replaced ones and ones
// rewritten with the content they already have, with spines for all, some or none of them.
func TestWithAllPrevMatchesOneAtATime(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for _, existing := range []int{0, 1, 2, 17, 300, 5000} {
		base := emptyTree
		var ids []codec.UUID
		for i := 0; i < existing; i++ {
			id := seededUUID(rng)
			ids = append(ids, id)
			var err error
			if base, err = base.With(id, randHash(rng)); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range []int{1, 2, 3, 16, 64, 200} {
			for _, spineMode := range []string{"none", "all", "some"} {
				seen := map[codec.UUID]bool{}
				var entries []TreeEntry
				for len(entries) < n {
					en := TreeEntry{DocID: seededUUID(rng), ContentHash: randHash(rng)}
					if len(ids) > 0 {
						switch rng.Intn(4) {
						case 0: // replace an existing document
							en.DocID = ids[rng.Intn(len(ids))]
						case 1: // rewrite one with the content it has
							en.DocID = ids[rng.Intn(len(ids))]
							en.ContentHash, _ = base.HashFor(en.DocID)
						}
					}
					if seen[en.DocID] {
						continue
					}
					seen[en.DocID] = true
					entries = append(entries, en)
				}
				var spines []*LeafSpine
				if spineMode != "none" {
					spines = make([]*LeafSpine, n)
					for i, en := range entries {
						if spineMode == "all" || i%2 == 0 {
							spines[i] = NewLeafSpine(en.DocID, en.ContentHash)
						}
					}
				}
				want := base
				wantPrev := make([]TreeEntryPrev, n)
				for i, en := range entries {
					next, h, had, err := want.WithSpinePrev(en.DocID, en.ContentHash, nil)
					if err != nil {
						t.Fatal(err)
					}
					want, wantPrev[i] = next, TreeEntryPrev{ContentHash: h, Existed: had}
				}
				got, gotPrev, err := base.WithAllPrev(entries, spines)
				if err != nil {
					t.Fatal(err)
				}
				if got.TreeHash != want.TreeHash || got.Size() != want.Size() {
					t.Fatalf("existing=%d n=%d spines=%s: tree %s size %d, one at a time gives %s size %d",
						existing, n, spineMode, got.TreeHash.Hex(), got.Size(), want.TreeHash.Hex(), want.Size())
				}
				for i := range entries {
					if gotPrev[i] != wantPrev[i] {
						t.Fatalf("existing=%d n=%d spines=%s: entry %d previous %+v, want %+v", existing, n, spineMode, i, gotPrev[i], wantPrev[i])
					}
					if h, ok := got.HashFor(entries[i].DocID); !ok || h != entries[i].ContentHash {
						t.Fatalf("existing=%d n=%d: entry %d not readable from the batch's tree", existing, n, i)
					}
				}
			}
		}
	}
}

// Entries that name a document twice are applied in order, as one at a time would: the last
// wins, and the second sees the first as its previous version.
func TestWithAllPrevDuplicateDocument(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	id, other := seededUUID(rng), seededUUID(rng)
	h1, h2, h3 := randHash(rng), randHash(rng), randHash(rng)
	got, prev, err := emptyTree.WithAllPrev([]TreeEntry{{id, h1}, {other, h3}, {id, h2}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if h, _ := got.HashFor(id); h != h2 {
		t.Fatal("the later entry for a document did not win")
	}
	if prev[0].Existed || !prev[2].Existed || prev[2].ContentHash != h1 {
		t.Fatalf("previous versions %+v", prev)
	}
	want, _ := emptyTree.With(id, h2)
	want, _ = want.With(other, h3)
	if got.TreeHash != want.TreeHash || got.Size() != 2 {
		t.Fatal("tree differs from one at a time")
	}
}

// A spine that belongs to another version of the document is ignored, not trusted.
func TestWithAllPrevIgnoresAStaleSpine(t *testing.T) {
	rng := rand.New(rand.NewSource(9))
	a, b := seededUUID(rng), seededUUID(rng)
	ha, hb := randHash(rng), randHash(rng)
	stale := NewLeafSpine(a, randHash(rng))
	got, _, err := emptyTree.WithAllPrev([]TreeEntry{{a, ha}, {b, hb}}, []*LeafSpine{stale, nil})
	if err != nil {
		t.Fatal(err)
	}
	want, _ := emptyTree.With(a, ha)
	want, _ = want.With(b, hb)
	if got.TreeHash != want.TreeHash {
		t.Fatal("a stale spine changed the tree hash")
	}
}

// benchBatches is 512 batches of 16 updates to a tree of docs documents: 256 sets of documents,
// each with two versions, so that cycling through them always changes content - an update to the
// content a document already has returns early and measures nothing.
func benchBatches(docs int) (DocumentTree, [][]TreeEntry, [][]*LeafSpine) {
	rng := rand.New(rand.NewSource(1))
	base := emptyTree
	ids := make([]codec.UUID, docs)
	for i := range ids {
		ids[i] = seededUUID(rng)
		base, _ = base.With(ids[i], randHash(rng))
	}
	const sets = 256
	batches := make([][]TreeEntry, 2*sets)
	spines := make([][]*LeafSpine, len(batches))
	for i := 0; i < sets; i++ {
		for _, at := range rng.Perm(docs)[:16] {
			for v := 0; v < 2; v++ {
				en := TreeEntry{DocID: ids[at], ContentHash: randHash(rng)}
				batches[i+v*sets] = append(batches[i+v*sets], en)
				spines[i+v*sets] = append(spines[i+v*sets], NewLeafSpine(en.DocID, en.ContentHash))
			}
		}
	}
	return base, batches, spines
}

// 16 updates per commit to a 100k-document tree: what a coalesced batch of 1 KB writes is.
func BenchmarkTreeBatch16OneAtATime(b *testing.B) {
	t, batches, spines := benchBatches(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j, en := range batches[i%len(batches)] {
			t, _, _, _ = t.WithSpinePrev(en.DocID, en.ContentHash, spines[i%len(batches)][j])
		}
	}
}

func BenchmarkTreeBatch16Together(b *testing.B) {
	t, batches, spines := benchBatches(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		t, _, _ = t.WithAllPrev(batches[i%len(batches)], spines[i%len(batches)])
	}
}
