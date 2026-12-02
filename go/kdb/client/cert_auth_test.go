package client_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/storage/mem"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/wire"
)

func certFingerprint(t *testing.T, certFile string) string {
	t.Helper()
	raw, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(c.Raw)
	return hex.EncodeToString(sum[:])
}

// TestClientCertificateNamesThePrincipal: over a real tcps:// listener with mTLS, the client
// certificate maps to an RBAC user (passwordjar item 4). Under require-match the token is a
// second factor; a denied certificate is refused even with a valid token; an unmapped one is
// refused.
func TestClientCertificateNamesThePrincipal(t *testing.T) {
	ca := newTestCA(t)
	serverCert := ca.issueLeaf(t, "server", true)
	vw := ca.issueLeaf(t, "vaultwarden", false)
	lost := ca.issueLeaf(t, "lost-laptop", false)
	stranger := ca.issueLeaf(t, "stranger", false)

	usersDag, _ := dag.NewInMemoryCommitDag(auth.UsersNamespace)
	rolesDag, _ := dag.NewInMemoryCommitDag(auth.RolesNamespace)
	store, err := auth.NewRegistryAuthStore(usersDag, rolesDag, mem.NewInMemoryStorageAdapter())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRole("app", []string{"read:app/*", "write:app/*"}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"vw", "eve"} {
		if err := store.CreateUser(u, u+"-pw", []string{"app"}); err != nil {
			t.Fatal(err)
		}
	}
	vwToken, _, err := store.CreateToken("vw", "test", 0)
	if err != nil {
		t.Fatal(err)
	}
	eveToken, _, err := store.CreateToken("eve", "test", 0)
	if err != nil {
		t.Fatal(err)
	}

	addr, rt := startTestServerTLS(t, &core.TransportTlsSettings{
		Enabled: true, CertFile: serverCert.CertFile, KeyFile: serverCert.KeyFile, CAFile: ca.certFile(t), RequireClientAuth: true,
	})
	rt.AuthEngine = auth.NewRegistryAuthEngine(store)

	dial := func(cert testCertFiles, token string) (*client.Client, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return client.ConnectWithOptions(ctx, addr, token, client.ConnectOptions{TLS: &core.TransportTlsSettings{
			Enabled: true, CAFile: ca.certFile(t), CertFile: cert.CertFile, KeyFile: cert.KeyFile,
		}})
	}
	use := func(c *client.Client) error {
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		id, _ := randomUUID()
		_, err := c.Upsert(ctx, "app/data", id, []byte(`{"k":1}`))
		return err
	}
	works := func(name string, cert testCertFiles, token string) {
		t.Helper()
		c, err := dial(cert, token)
		if err != nil {
			t.Fatalf("%s: connect: %v", name, err)
		}
		if err := use(c); err != nil {
			t.Fatalf("%s: write: %v", name, err)
		}
	}
	refused := func(name string, cert testCertFiles, token string) {
		t.Helper()
		c, err := dial(cert, token)
		if err == nil {
			err = use(c)
		}
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}

	setPolicy := func(mode auth.CertAuthMode) {
		p, err := auth.NewCertPolicy(mode, map[string]string{
			certFingerprint(t, vw.CertFile):   "vw",
			certFingerprint(t, lost.CertFile): "vw",
		}, nil, []string{certFingerprint(t, lost.CertFile)})
		if err != nil {
			t.Fatal(err)
		}
		rt.CertPolicy = p
	}

	setPolicy(auth.CertAuthPrincipal)
	works("principal: certificate alone", vw, "")
	works("principal: certificate and its own token", vw, vwToken)
	refused("principal: another user's token", vw, eveToken)
	refused("principal: unmapped certificate", stranger, vwToken)
	refused("principal: denied certificate", lost, "")

	setPolicy(auth.CertAuthRequireMatch)
	works("require-match: certificate and token", vw, vwToken)
	refused("require-match: certificate alone", vw, "")
	refused("require-match: denied certificate with a valid token", lost, vwToken)

	setPolicy(auth.CertAuthOff)
	works("off: token decides", stranger, eveToken)
	refused("off: the deny-list still applies", lost, vwToken)
}

// TestCertMapReloadCutsOffLiveConnections: --cert-map is reloaded while the server runs
// (auth.WatchCertMap, as kdb-service runs it). Adding a principal starts working without a
// restart; a file that does not parse changes nothing; denying a certificate closes a connection
// that already authenticated with it - an idle one at once, a busy one at its next request - and
// refuses new ones.
func TestCertMapReloadCutsOffLiveConnections(t *testing.T) {
	ca := newTestCA(t)
	serverCert := ca.issueLeaf(t, "server", true)
	laptop := ca.issueLeaf(t, "laptop", false)
	phone := ca.issueLeaf(t, "phone", false)

	usersDag, _ := dag.NewInMemoryCommitDag(auth.UsersNamespace)
	rolesDag, _ := dag.NewInMemoryCommitDag(auth.RolesNamespace)
	store, err := auth.NewRegistryAuthStore(usersDag, rolesDag, mem.NewInMemoryStorageAdapter())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRole("app", []string{"read:app/*", "write:app/*"}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"vw", "pj"} {
		if err := store.CreateUser(u, u+"-pw", []string{"app"}); err != nil {
			t.Fatal(err)
		}
	}

	mapFile := filepath.Join(t.TempDir(), "cert-map.json")
	laptopFP, phoneFP := certFingerprint(t, laptop.CertFile), certFingerprint(t, phone.CertFile)
	writeMap := func(body string) {
		t.Helper()
		// Through a rename, as an editor or config tool would: the watcher must never read a
		// half-written file.
		tmp := mapFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, mapFile); err != nil {
			t.Fatal(err)
		}
	}
	writeMap(`{"principals":[{"sha256":"` + laptopFP + `","user":"vw"}]}`)
	policy, err := auth.LoadCertPolicy(auth.CertAuthPrincipal, mapFile)
	if err != nil {
		t.Fatal(err)
	}

	addr, rt := startTestServerTLS(t, &core.TransportTlsSettings{
		Enabled: true, CertFile: serverCert.CertFile, KeyFile: serverCert.KeyFile, CAFile: ca.certFile(t), RequireClientAuth: true,
	})
	rt.AuthEngine = auth.NewRegistryAuthEngine(store)
	rt.CertPolicy = policy
	ctx, cancel := context.WithCancel(context.Background())
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		auth.WatchCertMap(ctx, policy, mapFile, 20*time.Millisecond, nil, nil)
	}()
	t.Cleanup(func() { cancel(); <-watched })

	dial := func(cert testCertFiles) (*client.Client, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return client.ConnectWithOptions(ctx, addr, "", client.ConnectOptions{TLS: &core.TransportTlsSettings{
			Enabled: true, CAFile: ca.certFile(t), CertFile: cert.CertFile, KeyFile: cert.KeyFile,
		}})
	}
	write := func(c *client.Client) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		id, _ := randomUUID()
		_, err := c.Upsert(ctx, "app/data", id, []byte(`{"k":1}`))
		return err
	}
	connectsAndWrites := func(cert testCertFiles) error {
		c, err := dial(cert)
		if err != nil {
			return err
		}
		defer c.Close()
		return write(c)
	}
	eventually := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting until %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	// A live connection on the laptop's certificate, busy (a client) and idle (a raw socket that
	// only handshakes and then waits).
	live, err := dial(laptop)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if err := write(live); err != nil {
		t.Fatal(err)
	}
	idle := rawHandshake(t, addr, ca, laptop)
	defer idle.Close()

	// Adding a principal starts working without a restart.
	if err := connectsAndWrites(phone); err == nil {
		t.Fatal("the unmapped phone was accepted")
	}
	writeMap(`{"principals":[{"sha256":"` + laptopFP + `","user":"vw"},{"sha256":"` + phoneFP + `","user":"pj"}]}`)
	eventually("the phone is accepted", func() bool { return connectsAndWrites(phone) == nil })
	if err := write(live); err != nil {
		t.Fatalf("an unrelated reload cut off the laptop: %v", err)
	}

	// A file that does not parse - or would leave principal mode with nobody mapped - changes
	// nothing: no fail-open, no empty map.
	before := policy.Current()
	for _, bad := range []string{`{"principals":[{"sha256":"` + laptopFP, `{"principals":[]}`} {
		writeMap(bad)
		time.Sleep(150 * time.Millisecond)
		if policy.Current() != before {
			t.Fatalf("an invalid map (%s) replaced the one in force", bad)
		}
		if err := write(live); err != nil {
			t.Fatalf("an invalid map cut off the laptop: %v", err)
		}
		if err := connectsAndWrites(phone); err != nil {
			t.Fatalf("an invalid map refused the phone: %v", err)
		}
	}

	// Denying the laptop: the idle connection is closed without sending anything, the busy one's
	// next request is refused, and a new connection is refused at the handshake.
	writeMap(`{"principals":[{"sha256":"` + laptopFP + `","user":"vw"},{"sha256":"` + phoneFP + `","user":"pj"}],"deny":["` + laptopFP + `"]}`)
	_ = idle.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.Copy(io.Discard, idle); err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatal("the idle connection on a denied certificate was not closed")
		}
	}
	if err := write(live); err == nil {
		t.Fatal("the busy connection on a denied certificate went on working")
	}
	if err := connectsAndWrites(laptop); err == nil {
		t.Fatal("a new connection on a denied certificate was accepted")
	}
	if err := connectsAndWrites(phone); err != nil {
		t.Fatalf("denying the laptop cut off the phone: %v", err)
	}
}

// rawHandshake opens a tcps:// connection with cert and completes a SQL handshake on it, leaving
// the socket idle: what a revocation must close without waiting for a request.
func rawHandshake(t *testing.T, addr string, ca *testCA, cert testCertFiles) *tls.Conn {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(cert.CertFile, cert.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	conn, err := tls.Dial("tcp", strings.TrimPrefix(addr, "tcps://"), &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: roots, ServerName: "localhost",
	})
	if err != nil {
		t.Fatal(err)
	}
	codec := wire.NewCodec(wire.EncodingJSON)
	frame, err := codec.Encode(wire.HandshakeMessage{
		H:       wire.Header{MessageType: wire.MsgHandshake, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: 1},
		Request: wire.HandshakePayload{NodeID: "idle", ClientMode: wire.ClientSQL},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(frame); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("handshake ack: %v", err)
	}
	// The prefix is the whole frame's length, little-endian, itself included.
	n := int(binary.LittleEndian.Uint32(lenBuf[:]))
	body := make([]byte, n-len(lenBuf))
	if _, err := io.ReadFull(conn, body); err != nil {
		t.Fatalf("handshake ack: %v", err)
	}
	ack, err := codec.Decode(append(lenBuf[:], body...))
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := ack.(wire.HandshakeAckMessage); !ok || !a.Response.Accepted {
		t.Fatalf("idle handshake refused: %+v", ack)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return conn
}
