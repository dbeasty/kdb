package sstable

import (
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
	storio "github.com/limidus/kdb/go/kdb/storage/io"
)

// deleteBeforeFooterIO deletes a partial table just before the append that follows its first
// one - for a table whose blocks fit one flush, between the blocks and the footer. That is the
// window a merge's removePartialTables hit when it took an unregistered writer's partial table
// for a dead merge's leftover.
type deleteBeforeFooterIO struct {
	*storio.InMemoryPlatformIO
	appends map[string]int
}

func (d *deleteBeforeFooterIO) AppendToSegment(name string, b []byte) (int64, error) {
	if strings.Contains(name, "sstable-partial") {
		d.appends[name]++
		if d.appends[name] == 2 {
			_ = d.InMemoryPlatformIO.DeleteSegment(name)
		}
	}
	return d.InMemoryPlatformIO.AppendToSegment(name, b)
}

// TestFinishFailsWhenThePartialTableIsDeletedUnderIt is the deterministic form of the race
// TestIndexCacheConcurrentLookupAndCompaction hit about one run in ten: a partial table deleted
// after its blocks were appended and before its footer was. The footer append re-created the
// segment holding only the footer, Finish renamed it into place and returned a handle, and every
// key in it was lost - each block read landed in the footer's text ("unsupported sstable block
// version 58"). Finish must fail instead, leaving no table behind.
func TestFinishFailsWhenThePartialTableIsDeletedUnderIt(t *testing.T) {
	shim := &deleteBeforeFooterIO{InMemoryPlatformIO: storio.NewInMemoryPlatformIO(), appends: map[string]int{}}
	ns := "app/docs"
	w := NewDefaultWriter(shim, ns, 0)
	var key codec.Hash
	for i := 0; i < 40; i++ {
		key.Bytes[0], key.Bytes[1] = byte(i), 0xAA
		w.Put(key, []byte(strings.Repeat("v", 32)))
	}
	h, err := w.Finish()
	if err == nil {
		_, readErr := NewDefaultReader(shim, h).Get(key)
		t.Fatalf("Finish returned %s for a table whose blocks were deleted before its footer (reading it: %v)", h.SegmentName, readErr)
	}
	if !strings.Contains(err.Error(), "footer append") {
		t.Fatalf("Finish failed for another reason: %v", err)
	}
	names, err := shim.ListSegments(ns)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if strings.Contains(name, "/sstable/") {
			t.Fatalf("a failed Finish left a table registered on disk: %s", name)
		}
	}
}
