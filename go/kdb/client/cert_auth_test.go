package client_test

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"os"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/storage/mem"
	"github.com/limidus/kdb/go/kdb/transport/core"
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
