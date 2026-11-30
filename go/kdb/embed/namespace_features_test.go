package embed

import (
	"errors"
	"testing"

	"github.com/limidus/kdb/go/kdb/schema"
)

// TestDocumentValuesFeatureIsRecordedAndSticks: turning values on records the namespace's feature
// before any write, and a later open without the setting still knows the namespace holds values.
func TestDocumentValuesFeatureIsRecordedAndSticks(t *testing.T) {
	root := t.TempDir()
	rt, err := OpenFileRuntimeWithOptions(root, "app", "app/data", schema.None(), FileRuntimeOptions{DocumentValueMaxBytes: DefaultDocumentValueMaxBytes})
	if err != nil {
		t.Fatal(err)
	}
	if !rt.DocumentValuesOn() || rt.DocumentValueMaxBytes() != DefaultDocumentValueMaxBytes {
		t.Fatalf("on=%v cap=%d", rt.DocumentValuesOn(), rt.DocumentValueMaxBytes())
	}
	rt.Close()
	if m, _ := readNamespaceMeta(root, "app/data"); !m.hasFeature(featureDocumentValues) {
		t.Fatalf("marker %+v does not record document values", m)
	}
	rt, err = OpenFileRuntime(root, "app", "app/data", schema.None())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if !rt.DocumentValuesOn() || rt.DocumentValueMaxBytes() != 0 {
		t.Fatalf("reopened without the setting: on=%v cap=%d", rt.DocumentValuesOn(), rt.DocumentValueMaxBytes())
	}
}

func TestNamespaceWithUnknownFeatureIsRefused(t *testing.T) {
	root := t.TempDir()
	rt, err := OpenFileRuntime(root, "app", "app/data", schema.None())
	if err != nil {
		t.Fatal(err)
	}
	rt.Close()
	m, _ := readNamespaceMeta(root, "app/data")
	m.Features = append(m.Features, "from-the-future")
	if err := writeNamespaceMeta(root, "app/data", m); err != nil {
		t.Fatal(err)
	}
	_, err = OpenFileRuntime(root, "app", "app/data", schema.None())
	var unknown *UnknownNamespaceFeatureError
	if !errors.As(err, &unknown) || unknown.Feature != "from-the-future" {
		t.Fatalf("want UnknownNamespaceFeatureError, got %v", err)
	}
}

func TestDocumentValueCapIsBounded(t *testing.T) {
	_, err := OpenFileRuntimeWithOptions(t.TempDir(), "app", "app/data", schema.None(), FileRuntimeOptions{DocumentValueMaxBytes: MaxDocumentValueBytes + 1})
	if err == nil {
		t.Fatal("a cap above the maximum was accepted")
	}
}

func TestNamespaceWithoutValuesHasNoFeature(t *testing.T) {
	root := t.TempDir()
	rt, err := OpenFileRuntime(root, "app", "app/data", schema.None())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if rt.DocumentValuesOn() {
		t.Fatal("values on without being turned on")
	}
	if m, _ := readNamespaceMeta(root, "app/data"); len(m.Features) != 0 {
		t.Fatalf("features %v on a namespace that never turned values on", m.Features)
	}
}
