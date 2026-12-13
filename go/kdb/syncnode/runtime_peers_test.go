package syncnode

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/replication"
)

func TestSavedPeersAreAppliedOverConfiguration(t *testing.T) {
	dir := t.TempDir()
	n := &Node{cfg: Config{DataDir: dir}}
	if err := n.storeSavedPeers(savedPeers{
		Peers: map[string]string{
			"standby": "name=standby,addr=tcp://10.0.0.2:4242,namespaces=app/orders,mode=push",
			"hub":     "name=hub,addr=tcp://ignored:1,namespaces=x",
			"broken":  "name=broken,addr=tcp://h:1,password-env=KDB_TEST_UNSET_VARIABLE",
		},
		Namespaces: map[string]savedNamespaces{"hub": {Added: []string{"app/users"}, Removed: []string{"app/old"}}},
	}); err != nil {
		t.Fatal(err)
	}
	hub, err := replication.ParsePeer("name=hub,addr=tcp://hub:4242,namespaces=app/orders|app/old")
	if err != nil {
		t.Fatal(err)
	}
	got := n.applySavedPeers([]replication.PeerConfig{hub})
	if len(got) != 2 {
		t.Fatalf("peers: %+v", got)
	}
	// The configuration's own peer wins over a saved one of the same name, and takes the saved
	// namespace changes.
	if got[0].Addr != "tcp://hub:4242" || !reflect.DeepEqual(got[0].Namespaces, []string{"app/orders", "app/users"}) {
		t.Fatalf("hub: %+v", got[0])
	}
	if got[1].Name != "standby" || got[1].Addr != "tcp://10.0.0.2:4242" {
		t.Fatalf("standby: %+v", got[1])
	}
	if !n.fromConfig["hub"] || n.fromConfig["standby"] {
		t.Fatalf("origins: %v", n.fromConfig)
	}
	// Nothing secret is written: the file holds the name of the variable only.
	body, err := os.ReadFile(filepath.Join(dir, "replication", "runtime-peers.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "KDB_TEST_UNSET_VARIABLE") {
		t.Fatalf("saved file: %s", body)
	}
}

func TestEditNamespacesNeverLeavesAPeerEmpty(t *testing.T) {
	if got := editNamespaces([]string{"a"}, nil, []string{"a"}); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("got %v", got)
	}
	if got := editNamespaces([]string{"a", "b"}, []string{"c", "a"}, []string{"b"}); !reflect.DeepEqual(got, []string{"a", "c"}) {
		t.Fatalf("got %v", got)
	}
	if got := without([]string{"a", "b", "a"}, []string{"b"}); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("got %v", got)
	}
}
