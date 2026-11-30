package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testCert(t *testing.T, cn string, dns ...string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: dns}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func fingerprint(c *x509.Certificate) string {
	s := sha256.Sum256(c.Raw)
	return hex.EncodeToString(s[:])
}

// fakeAuth authenticates tokens "tok-<user>" as <user> and looks up any user it knows.
type fakeAuth struct{ users map[string]bool }

func (f fakeAuth) Authenticate(_ context.Context, c Credentials) (Principal, error) {
	if c.Token != nil && strings.HasPrefix(*c.Token, "tok-") && f.users[strings.TrimPrefix(*c.Token, "tok-")] {
		return Principal{ID: strings.TrimPrefix(*c.Token, "tok-")}, nil
	}
	return Principal{}, errors.New("invalid credentials")
}

func (f fakeAuth) PrincipalFor(_ context.Context, user string) (Principal, error) {
	if !f.users[user] {
		return Principal{}, errors.New("unknown user")
	}
	return Principal{ID: user}, nil
}

func tok(s string) Credentials { return Credentials{Token: &s} }

func TestAuthenticateWithCertModes(t *testing.T) {
	vw := testCert(t, "vaultwarden")
	bySAN := testCert(t, "other", "vw.internal")
	stranger := testCert(t, "stranger")
	revoked := testCert(t, "revoked")
	a := fakeAuth{users: map[string]bool{"vw": true, "eve": true}}
	ctx := context.Background()
	policy := func(mode CertAuthMode) *CertPolicy {
		// Fingerprints in the colon-separated upper-case form openssl prints are accepted too.
		colons := strings.ToUpper(fingerprint(vw))
		var parts []string
		for i := 0; i < len(colons); i += 2 {
			parts = append(parts, colons[i:i+2])
		}
		p, err := NewCertPolicy(mode, map[string]string{strings.Join(parts, ":"): "vw", fingerprint(revoked): "vw"},
			map[string]string{"vw.internal": "vw"}, []string{fingerprint(revoked)})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	cases := []struct {
		name   string
		mode   CertAuthMode
		cert   *x509.Certificate
		creds  Credentials
		wantID string // "" means refused
	}{
		{"off: token decides", CertAuthOff, nil, tok("tok-eve"), "eve"},
		{"off: deny-list still applies", CertAuthOff, revoked, tok("tok-vw"), ""},
		{"principal: cert alone", CertAuthPrincipal, vw, Credentials{}, "vw"},
		{"principal: by SAN", CertAuthPrincipal, bySAN, Credentials{}, "vw"},
		{"principal: matching token too", CertAuthPrincipal, vw, tok("tok-vw"), "vw"},
		{"principal: token for another user", CertAuthPrincipal, vw, tok("tok-eve"), ""},
		{"principal: no cert", CertAuthPrincipal, nil, tok("tok-vw"), ""},
		{"principal: unmapped cert", CertAuthPrincipal, stranger, tok("tok-vw"), ""},
		{"principal: denied though mapped", CertAuthPrincipal, revoked, Credentials{}, ""},
		{"require-match: both", CertAuthRequireMatch, vw, tok("tok-vw"), "vw"},
		{"require-match: cert only", CertAuthRequireMatch, vw, Credentials{}, ""},
		{"require-match: other user's token", CertAuthRequireMatch, vw, tok("tok-eve"), ""},
		{"require-match: bad token", CertAuthRequireMatch, vw, tok("tok-nobody"), ""},
	}
	for _, c := range cases {
		p, err := AuthenticateWithCert(ctx, a, policy(c.mode), c.cert, c.creds)
		if c.wantID == "" {
			if err == nil {
				t.Errorf("%s: authenticated as %s, want refused", c.name, p.ID)
			}
			continue
		}
		if err != nil || p.ID != c.wantID {
			t.Errorf("%s: %v %q, want %s", c.name, err, p.ID, c.wantID)
		}
	}
	// No policy at all: exactly the old path.
	if p, err := AuthenticateWithCert(ctx, a, nil, vw, tok("tok-eve")); err != nil || p.ID != "eve" {
		t.Fatalf("nil policy: %v %q", err, p.ID)
	}
}

func TestLoadCertPolicy(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "map.json")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	fp := strings.Repeat("ab", 32)
	p, err := LoadCertPolicy(CertAuthRequireMatch, write(`{"principals":[{"sha256":"`+fp+`","user":"vw"},{"san":"vw.internal","user":"vw"}],"deny":["`+strings.Repeat("cd", 32)+`"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if u, ok := p.UserFor(CertIdentity{SHA256: fp}); !ok || u != "vw" {
		t.Fatalf("by fingerprint: %q %v", u, ok)
	}
	if !p.Denied(CertIdentity{SHA256: strings.Repeat("cd", 32)}) {
		t.Fatal("deny-list not loaded")
	}
	for _, bad := range []string{
		`{"principals":[{"sha256":"nothex","user":"vw"}]}`,
		`{"principals":[{"sha256":"` + fp + `","san":"x","user":"vw"}]}`,
		`{"principals":[{"sha256":"` + fp + `"}]}`,
		`{"principals":[],"deny":[],"typo":1}`,
		`{"principals":[]}`, // a mapping mode with nothing mapped
	} {
		if _, err := LoadCertPolicy(CertAuthPrincipal, write(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	if _, err := LoadCertPolicy(CertAuthOff, write(`{"deny":["`+fp+`"]}`)); err != nil {
		t.Fatalf("deny-list alone under off: %v", err)
	}
	for _, m := range []string{"", "off", "principal", "require-match"} {
		if _, err := ParseCertAuthMode(m); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ParseCertAuthMode("on"); err == nil {
		t.Fatal("accepted --cert-auth on")
	}
}
