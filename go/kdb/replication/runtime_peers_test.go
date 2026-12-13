package replication

import (
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/server"
)

// TestPeerAddedAndRemovedWhileRunning: a replicator started with no peers takes one on, syncs
// with it, and stops when it is removed - without being restarted.
func TestPeerAddedAndRemovedWhileRunning(t *testing.T) {
	ns := "app/data"
	a, b := newNode(t, ns), newNode(t, ns)
	ln, err := server.ListenPeerSync("tcp://127.0.0.1:0?bind=true", b, ns)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	r, err := New(Config{NodeID: a.NodeID.String(), Local: a.PeerNamespaces()})
	if err != nil {
		t.Fatal(err)
	}
	a.CommitListener = func(n string, _ document.Commit) { r.OnLocalCommit(n) }
	r.Start()
	defer r.Stop()

	put(t, a, `{"before":"the peer existed"}`)
	peer := PeerConfig{Name: "b", Addr: "tcp://" + ln.Addr().String(), Namespaces: []string{ns}, Mode: peersync.SyncPush, Interval: 100 * time.Millisecond}
	if err := r.AddPeer(peer); err != nil {
		t.Fatal(err)
	}
	if err := r.AddPeer(peer); err == nil {
		t.Fatal("a second peer of the same name was accepted")
	}
	if err := r.AddPeer(PeerConfig{Name: "f", Addr: "tcp://h:1", Namespaces: []string{ns}, Filter: "x = 1"}); err == nil {
		t.Fatal("a filtered peer was accepted at runtime")
	}
	eventually(t, 3*time.Second, "what a held before the peer existed to reach b", func() bool { return head(t, a) == head(t, b) })
	put(t, a, `{"after":"the peer was added"}`)
	eventually(t, 3*time.Second, "a later write to reach b", func() bool { return head(t, a) == head(t, b) })

	if err := r.RemovePeer("b"); err != nil {
		t.Fatal(err)
	}
	if len(r.Status()) != 0 {
		t.Fatalf("status after removing the only peer: %+v", r.Status())
	}
	if err := r.RemovePeer("b"); err == nil {
		t.Fatal("removing a peer twice succeeded")
	}
	if _, err := r.SyncNow("b"); err == nil {
		t.Fatal("a removed peer still syncs on request")
	}
	bHead := head(t, b)
	put(t, a, `{"after":"the peer was removed"}`)
	time.Sleep(400 * time.Millisecond) // several intervals
	if head(t, b) != bHead {
		t.Fatal("a write reached a peer after it was removed")
	}
	// Progress is kept, so adding it back resumes.
	if err := r.AddPeer(peer); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "the write to reach b once the peer is back", func() bool { return head(t, a) == head(t, b) })
}
