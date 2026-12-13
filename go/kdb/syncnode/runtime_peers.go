package syncnode

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"

	"github.com/limidus/kdb/go/kdb/replication"
)

// Peers changed while the node runs.
//
// A node's peers come from its configuration, read once at startup. An operator who wants to
// start copying to a new node - or to copy one more namespace to an existing one - should not
// have to restart a serving database to do it, and what they set up should still be there after
// the next restart. So changes made here are written to a small file under the data root and
// applied on top of the configuration when the node next opens.
//
// What is saved is a peer's spec in its flag form (replication.ParsePeer), never a parsed peer:
// the spec names the environment variable a password or token comes from, and the secret itself
// is read from the environment each time. Nothing secret is written.

// savedPeers is the file's content.
type savedPeers struct {
	// Peers are specs of peers added at runtime, by name.
	Peers map[string]string `json:"peers,omitempty"`
	// Namespaces are namespace patterns added to, or removed from, a peer at runtime.
	Namespaces map[string]savedNamespaces `json:"namespaces,omitempty"`
}

type savedNamespaces struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

func (n *Node) savedPeersPath() string {
	if n.cfg.DataDir == "" {
		return ""
	}
	return filepath.Join(n.cfg.DataDir, "replication", "runtime-peers.json")
}

func (n *Node) loadSavedPeers() savedPeers {
	var sp savedPeers
	path := n.savedPeersPath()
	if path == "" {
		return n.memSaved
	}
	body, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("could not read peers saved at runtime", "path", path, "error", err)
		}
		return sp
	}
	if err := json.Unmarshal(body, &sp); err != nil {
		slog.Warn("peers saved at runtime are unreadable and were ignored", "path", path, "error", err)
		return savedPeers{}
	}
	return sp
}

// storeSavedPeers writes sp, through a temporary file so a crash leaves the old content or the
// new, never part of either.
func (n *Node) storeSavedPeers(sp savedPeers) error {
	path := n.savedPeersPath()
	if path == "" {
		n.memSaved = sp
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	body, err := json.MarshalIndent(sp, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// applySavedPeers returns configured with what was saved at runtime applied: saved peers the
// configuration does not name are added, and saved namespace changes are made to whichever peer
// they name. A saved peer whose spec no longer parses - its password variable is not set in this
// environment, say - is skipped with a warning rather than stopping the node from opening.
func (n *Node) applySavedPeers(configured []replication.PeerConfig) []replication.PeerConfig {
	sp := n.loadSavedPeers()
	n.fromConfig = map[string]bool{}
	for _, p := range configured {
		n.fromConfig[p.Name] = true
	}
	names := make([]string, 0, len(sp.Peers))
	for name := range sp.Peers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if n.fromConfig[name] {
			continue // the configuration names it now; that wins
		}
		p, err := replication.ParsePeer(sp.Peers[name])
		if err != nil {
			slog.Warn("a peer added at runtime could not be restored and is not replicating", "peer", name, "error", err)
			continue
		}
		configured = append(configured, p)
	}
	for i := range configured {
		p := &configured[i]
		change, ok := sp.Namespaces[p.Name]
		if !ok || p.Filter != "" {
			continue
		}
		p.Namespaces = editNamespaces(p.Namespaces, change.Added, change.Removed)
	}
	return configured
}

// editNamespaces is patterns with added appended and removed dropped, never left empty.
func editNamespaces(patterns, added, removed []string) []string {
	drop := map[string]bool{}
	for _, ns := range removed {
		drop[ns] = true
	}
	var out []string
	seen := map[string]bool{}
	for _, ns := range append(append([]string(nil), patterns...), added...) {
		if drop[ns] || seen[ns] {
			continue
		}
		seen[ns] = true
		out = append(out, ns)
	}
	if len(out) == 0 {
		return patterns
	}
	return out
}

// AddPeer starts replicating with the peer spec describes (the --peer form), now, and remembers
// it: the peer is still configured after a restart. It returns the peer's name.
func (n *Node) AddPeer(spec string) (string, error) {
	p, err := replication.ParsePeer(spec)
	if err != nil {
		return "", err
	}
	if p.Filter != "" {
		return "", fmt.Errorf("peer %q is filtered; a filtered peer can only be configured at startup, with --peer", p.Name)
	}
	withMetaNamespace(&p)
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	n.mu.Lock()
	started, closed := n.started, n.closed
	n.mu.Unlock()
	if !started || closed {
		return "", errors.New("syncnode: the node is not running")
	}
	if r := n.replicator.Load(); r != nil {
		if err := r.AddPeer(p); err != nil {
			return "", err
		}
	} else {
		r, err := n.newReplicator([]replication.PeerConfig{p})
		if err != nil {
			return "", err
		}
		n.replicator.Store(r)
		r.Start()
	}
	sp := n.loadSavedPeers()
	if sp.Peers == nil {
		sp.Peers = map[string]string{}
	}
	sp.Peers[p.Name] = spec
	if err := n.storeSavedPeers(sp); err != nil {
		return p.Name, fmt.Errorf("peer %q is replicating, but could not be saved and will be gone after a restart: %w", p.Name, err)
	}
	return p.Name, nil
}

// RemovePeer stops replicating with the named peer and forgets it. A peer the configuration names
// is refused: it would be back after the next restart, so the place to remove it is there.
func (n *Node) RemovePeer(name string) error {
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	if n.fromConfig[name] {
		return fmt.Errorf("peer %q comes from the service's configuration (--peer); remove it there and restart", name)
	}
	r := n.replicator.Load()
	if r == nil {
		return fmt.Errorf("replication: no peer named %q", name)
	}
	if err := r.RemovePeer(name); err != nil {
		return err
	}
	sp := n.loadSavedPeers()
	delete(sp.Peers, name)
	delete(sp.Namespaces, name)
	if err := n.storeSavedPeers(sp); err != nil {
		return fmt.Errorf("peer %q has stopped, but the change could not be saved and it will be back after a restart: %w", name, err)
	}
	return nil
}

// PeerOrigin reports whether the named peer comes from the configuration ("config") or was added
// while the node ran ("runtime").
func (n *Node) PeerOrigin(name string) string {
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	if n.fromConfig[name] {
		return "config"
	}
	return "runtime"
}

// AddPeerNamespaces adds namespaces to those synced with the named peer, and remembers it.
func (n *Node) AddPeerNamespaces(name string, namespaces ...string) error {
	return n.editPeerNamespaces(name, namespaces, nil)
}

// RemovePeerNamespaces stops syncing namespaces with the named peer, and remembers it.
func (n *Node) RemovePeerNamespaces(name string, namespaces ...string) error {
	return n.editPeerNamespaces(name, nil, namespaces)
}

func (n *Node) editPeerNamespaces(name string, add, remove []string) error {
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	r := n.replicator.Load()
	if r == nil {
		return errors.New("no replication peers are configured")
	}
	if len(add) > 0 {
		if err := r.AddNamespaces(name, add...); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		if err := r.RemoveNamespaces(name, remove...); err != nil {
			return err
		}
	}
	sp := n.loadSavedPeers()
	if sp.Namespaces == nil {
		sp.Namespaces = map[string]savedNamespaces{}
	}
	change := sp.Namespaces[name]
	change.Added = without(append(change.Added, add...), remove)
	change.Removed = without(append(change.Removed, remove...), add)
	sp.Namespaces[name] = change
	if err := n.storeSavedPeers(sp); err != nil {
		return fmt.Errorf("the change is in effect, but could not be saved and will be gone after a restart: %w", err)
	}
	return nil
}

// without is xs with duplicates and every member of drop removed.
func without(xs, drop []string) []string {
	skip := map[string]bool{}
	for _, d := range drop {
		skip[d] = true
	}
	var out []string
	for _, x := range xs {
		if !skip[x] {
			skip[x] = true
			out = append(out, x)
		}
	}
	return out
}
