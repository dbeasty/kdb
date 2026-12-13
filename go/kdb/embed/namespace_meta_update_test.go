package embed

import (
	"fmt"
	"sync"
	"testing"
)

// Owners of different marker fields updating at the same time all keep their change: the
// snapshot installer's shallow roots survive the re-filing pass recording its threshold, and the
// other way round. Before updates were one step, a writer that read the marker before another's
// write and wrote after it put back a copy without the other's field - and a marker without its
// shallow roots lets the next open replay a snapshot-bootstrapped namespace into emptiness.
func TestConcurrentMarkerUpdatesKeepEveryField(t *testing.T) {
	dir := t.TempDir()
	const ns = "app/data"
	if err := writeNamespaceMeta(dir, ns, namespaceMeta{NamespaceID: ns, HistoryStrategy: "objects"}); err != nil {
		t.Fatal(err)
	}
	const roots = 64
	var wg sync.WaitGroup
	for i := 0; i < roots; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			err := updateNamespaceMeta(dir, ns, func(m *namespaceMeta, _ bool) (bool, error) {
				m.ShallowRoots = append(m.ShallowRoots, fmt.Sprintf("root-%02d", i))
				m.BodiesExternal = true
				return true, nil
			})
			if err != nil {
				t.Error(err)
			}
		}(i)
		go func() {
			defer wg.Done()
			err := updateNamespaceMeta(dir, ns, func(m *namespaceMeta, _ bool) (bool, error) {
				m.FilingThresholdBytes = 4 << 10
				return true, nil
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	m, found := readNamespaceMeta(dir, ns)
	if !found {
		t.Fatal("no marker")
	}
	if len(m.ShallowRoots) != roots || !m.BodiesExternal {
		t.Fatalf("%d of %d shallow roots survived (bodiesExternal=%v)", len(m.ShallowRoots), roots, m.BodiesExternal)
	}
	if m.FilingThresholdBytes != 4<<10 || m.HistoryStrategy != "objects" {
		t.Fatalf("threshold %d, strategy %q: a field was lost", m.FilingThresholdBytes, m.HistoryStrategy)
	}
}

// An update that declines to write leaves the marker as it was, and reports whether one existed.
func TestMarkerUpdateCanDecline(t *testing.T) {
	dir := t.TempDir()
	const ns = "app/data"
	err := updateNamespaceMeta(dir, ns, func(m *namespaceMeta, found bool) (bool, error) {
		if found {
			t.Error("a marker was found in an empty directory")
		}
		m.NamespaceID = ns
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, found := readNamespaceMeta(dir, ns); found {
		t.Fatal("a declined update wrote a marker")
	}
}
