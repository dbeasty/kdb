package kdbgrpc_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"math/big"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	kdbgrpc "github.com/limidus/kdb/go/grpc"
	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/wire"
)

type testPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	pool   *x509.CertPool
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &testPKI{caCert: ca, caKey: key, pool: pool}
}

func (p *testPKI) leaf(t *testing.T, cn string, server bool) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, hex.EncodeToString(sum[:])
}

// TestRevokedCertificateEndsTheGrpcsStream: over grpcs:// with client certificates, replacing the
// certificate map with one that denies a certificate ends the streams already open on it - an
// idle one at once, with PermissionDenied - and refuses the next handshake; other certificates
// are untouched. The deny-list applies under --cert-auth off too.
func TestRevokedCertificateEndsTheGrpcsStream(t *testing.T) {
	pki := newTestPKI(t)
	serverPair, _ := pki.leaf(t, "server", true)
	laptopPair, laptopFP := pki.leaf(t, "laptop", false)
	phonePair, _ := pki.leaf(t, "phone", false)

	rt, err := embed.OpenMemoryRuntime("demo", testNamespace, schema.None())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	srt := server.NewKdbServerRuntime(rt)
	policy, err := auth.NewCertPolicy(auth.CertAuthOff, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	srt.CertPolicy = policy

	ln, err := kdbgrpc.Listen("grpcs://127.0.0.1:0", srt, kdbgrpc.Options{TLS: &tls.Config{
		Certificates: []tls.Certificate{serverPair}, ClientCAs: pki.pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	dial := func(pair tls.Certificate) *conn {
		t.Helper()
		cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{pair}, RootCAs: pki.pool,
		})))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cc.Close() })
		return open(t, cc)
	}

	laptop := dial(laptopPair)
	laptop.handshake(t)
	phone := dial(phonePair)
	phone.handshake(t)

	revoked, err := auth.NewCertPolicy(auth.CertAuthOff, nil, nil, []string{laptopFP})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := policy.Replace(revoked); err != nil {
		t.Fatal(err)
	}

	// The idle laptop stream ends without having sent anything.
	ended := make(chan error, 1)
	go func() {
		_, err := laptop.stream.Recv()
		ended <- err
	}()
	select {
	case err := <-ended:
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("the revoked stream ended with %v, want PermissionDenied", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stream on a revoked certificate stayed open")
	}

	// A new stream on the laptop is refused at the handshake.
	again := dial(laptopPair)
	again.send(t, wire.HandshakeMessage{
		H:       wire.Header{MessageType: wire.MsgHandshake, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: again.id()},
		Request: wire.HandshakePayload{NodeID: "again", Namespaces: []string{testNamespace}, ClientMode: wire.ClientSQL},
	})
	if ack, ok := again.recv(t).(wire.HandshakeAckMessage); !ok || ack.Response.Accepted {
		t.Fatalf("a denied certificate's handshake was accepted: %+v", ack)
	}

	// The phone is untouched.
	sess := phone.beginSession(t)
	if res := phone.sql(t, sess, `INSERT INTO t (name) VALUES ('ada')`); res.Error != nil {
		t.Fatalf("the phone was cut off too: %s", *res.Error)
	}
}
