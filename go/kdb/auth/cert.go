package auth

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// Client certificate to principal (passwordjar item 4, reduced scope - see
// docs/kdb-document-value-and-batch-get-design.md, "Decisions"). On a TLS listener with client
// authentication (--tls-client-auth: tcps:// and grpcs://), the certificate the TLS handshake
// verified against --tls-ca can name the connection's RBAC user, and a deny-list refuses a
// certificate whatever else the connection presents. Each passwordjar device has its own
// certificate (from passwordjar's CA, --tls-ca) mapped to its own user; revoking a device is
// denying its certificate. A stolen token is useless from a machine without the device's key.

// CertAuthMode says what a verified client certificate means to the handshake.
type CertAuthMode int

const (
	// CertAuthOff: the certificate only gets the connection through TLS; credentials decide the
	// principal, as before. The deny-list still applies.
	CertAuthOff CertAuthMode = iota
	// CertAuthPrincipal: the certificate names the principal; no token is needed. A token that
	// is also presented must name the same user.
	CertAuthPrincipal
	// CertAuthRequireMatch: both - a mapped certificate and credentials naming the same user. The
	// token is a second factor.
	CertAuthRequireMatch
)

// ParseCertAuthMode reads --cert-auth.
func ParseCertAuthMode(s string) (CertAuthMode, error) {
	switch s {
	case "", "off":
		return CertAuthOff, nil
	case "principal":
		return CertAuthPrincipal, nil
	case "require-match":
		return CertAuthRequireMatch, nil
	default:
		return 0, fmt.Errorf("--cert-auth %q: want off, principal or require-match", s)
	}
}

func (m CertAuthMode) String() string {
	switch m {
	case CertAuthPrincipal:
		return "principal"
	case CertAuthRequireMatch:
		return "require-match"
	default:
		return "off"
	}
}

// CertIdentity is what the handshake knows of a verified client certificate.
type CertIdentity struct {
	// SHA256 is the lower-case hex SHA-256 of the certificate's DER encoding - what
	// `openssl x509 -fingerprint -sha256` prints, without the colons.
	SHA256 string
	// SANs are its subject alternative names: DNS names, URIs, e-mail addresses and IPs.
	SANs []string
}

// CertIdentityOf describes cert.
func CertIdentityOf(cert *x509.Certificate) CertIdentity {
	sum := sha256.Sum256(cert.Raw)
	id := CertIdentity{SHA256: hex.EncodeToString(sum[:])}
	id.SANs = append(id.SANs, cert.DNSNames...)
	for _, u := range cert.URIs {
		id.SANs = append(id.SANs, u.String())
	}
	id.SANs = append(id.SANs, cert.EmailAddresses...)
	for _, ip := range cert.IPAddresses {
		id.SANs = append(id.SANs, ip.String())
	}
	return id
}

// PeerCertificateSource is implemented by connections that can say which client certificate
// their TLS handshake verified: nil when there was none, or the connection is not TLS.
type PeerCertificateSource interface {
	PeerCertificate() *x509.Certificate
}

// VerifiedLeaf is the leaf of the first verified chain, nil if none - the certificate TLS checked
// against the CA, never merely the one presented.
func VerifiedLeaf(chains [][]*x509.Certificate) *x509.Certificate {
	if len(chains) == 0 || len(chains[0]) == 0 {
		return nil
	}
	return chains[0][0]
}

// CertPolicy maps verified client certificates to RBAC users and refuses denied ones.
type CertPolicy struct {
	Mode          CertAuthMode
	byFingerprint map[string]string
	bySAN         map[string]string
	deny          map[string]bool
}

// certMapFile is --cert-map's JSON:
//
//	{"principals": [{"sha256": "ab12…", "user": "laptop"}, {"san": "phone.devices.example", "user": "phone"}],
//	 "deny": ["cd34…"]}
type certMapFile struct {
	Principals []struct {
		SHA256 string `json:"sha256"`
		SAN    string `json:"san"`
		User   string `json:"user"`
	} `json:"principals"`
	Deny []string `json:"deny"`
}

// NewCertPolicy builds a policy from its parts; fingerprints may carry colons and either case.
func NewCertPolicy(mode CertAuthMode, byFingerprint, bySAN map[string]string, deny []string) (*CertPolicy, error) {
	p := &CertPolicy{Mode: mode, byFingerprint: map[string]string{}, bySAN: map[string]string{}, deny: map[string]bool{}}
	for fp, user := range byFingerprint {
		n, err := normalizeFingerprint(fp)
		if err != nil {
			return nil, err
		}
		if user == "" {
			return nil, fmt.Errorf("certificate %s maps to no user", fp)
		}
		p.byFingerprint[n] = user
	}
	for san, user := range bySAN {
		if san == "" || user == "" {
			return nil, fmt.Errorf("certificate SAN mapping %q -> %q is incomplete", san, user)
		}
		p.bySAN[san] = user
	}
	for _, fp := range deny {
		n, err := normalizeFingerprint(fp)
		if err != nil {
			return nil, err
		}
		p.deny[n] = true
	}
	return p, nil
}

// LoadCertPolicy reads a --cert-map file (empty path: no mappings, no deny-list).
func LoadCertPolicy(mode CertAuthMode, path string) (*CertPolicy, error) {
	var f certMapFile
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("--cert-map: %w", err)
		}
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&f); err != nil {
			return nil, fmt.Errorf("--cert-map %s: %w", path, err)
		}
	}
	byFP, bySAN := map[string]string{}, map[string]string{}
	for i, e := range f.Principals {
		switch {
		case e.SHA256 != "" && e.SAN == "":
			byFP[e.SHA256] = e.User
		case e.SAN != "" && e.SHA256 == "":
			bySAN[e.SAN] = e.User
		default:
			return nil, fmt.Errorf("--cert-map %s: principals[%d] needs exactly one of sha256 and san", path, i)
		}
	}
	p, err := NewCertPolicy(mode, byFP, bySAN, f.Deny)
	if err != nil {
		return nil, fmt.Errorf("--cert-map %s: %w", path, err)
	}
	if mode != CertAuthOff && len(p.byFingerprint)+len(p.bySAN) == 0 {
		return nil, fmt.Errorf("--cert-auth %s maps certificates to users, but --cert-map names none", mode)
	}
	return p, nil
}

func normalizeFingerprint(fp string) (string, error) {
	n := strings.ToLower(strings.ReplaceAll(fp, ":", ""))
	if b, err := hex.DecodeString(n); err != nil || len(b) != sha256.Size {
		return "", fmt.Errorf("certificate fingerprint %q is not a SHA-256 in hex", fp)
	}
	return n, nil
}

// Denied reports whether id is on the deny-list.
func (p *CertPolicy) Denied(id CertIdentity) bool {
	return p != nil && p.deny[id.SHA256]
}

// UserFor is the RBAC user id names: by fingerprint first, then by its SANs in order.
func (p *CertPolicy) UserFor(id CertIdentity) (string, bool) {
	if p == nil {
		return "", false
	}
	if u, ok := p.byFingerprint[id.SHA256]; ok {
		return u, true
	}
	for _, san := range id.SANs {
		if u, ok := p.bySAN[san]; ok {
			return u, true
		}
	}
	return "", false
}

// PrincipalLookup is implemented by authenticators that can produce a user's principal without a
// secret - what a verified certificate stands in for.
type PrincipalLookup interface {
	PrincipalFor(ctx context.Context, user string) (Principal, error)
}

// PrincipalFor is PrincipalLookup: the registered user and their roles.
func (a registryAuthenticator) PrincipalFor(_ context.Context, user string) (Principal, error) {
	record, err := a.store.GetUser(user)
	if err != nil {
		return Principal{}, err
	}
	if record == nil {
		return Principal{}, fmt.Errorf("unknown user: %s", user)
	}
	roles := make(map[string]struct{}, len(record.Roles))
	for _, r := range record.Roles {
		roles[r] = struct{}{}
	}
	return Principal{ID: user, Roles: roles}, nil
}

// HasCredentials reports whether creds carries anything to authenticate.
func (c Credentials) HasCredentials() bool {
	return c.User != nil || c.Password != nil || (c.Token != nil && *c.Token != "")
}

// AuthenticateWithCert is the handshake's authentication when a CertPolicy is in force: the deny-
// list first, then the mode. cert is the verified client certificate, nil for none.
func AuthenticateWithCert(ctx context.Context, a Authenticator, p *CertPolicy, cert *x509.Certificate, creds Credentials) (Principal, error) {
	var id CertIdentity
	if cert != nil {
		id = CertIdentityOf(cert)
		if p.Denied(id) {
			return Principal{}, fmt.Errorf("client certificate %s is denied", id.SHA256)
		}
	}
	if p == nil || p.Mode == CertAuthOff {
		return a.Authenticate(ctx, creds)
	}
	if cert == nil {
		return Principal{}, fmt.Errorf("a client certificate is required (--cert-auth %s)", p.Mode)
	}
	user, ok := p.UserFor(id)
	if !ok {
		return Principal{}, fmt.Errorf("client certificate %s is not mapped to a user", id.SHA256)
	}
	lookup, ok := a.(PrincipalLookup)
	if !ok {
		return Principal{}, fmt.Errorf("this auth engine cannot map certificates to users; enable --rbac")
	}
	certPrincipal, err := lookup.PrincipalFor(ctx, user)
	if err != nil {
		return Principal{}, err
	}
	switch {
	case p.Mode == CertAuthRequireMatch && !creds.HasCredentials():
		return Principal{}, fmt.Errorf("credentials are required as well as the client certificate (--cert-auth require-match)")
	case !creds.HasCredentials():
		return certPrincipal, nil
	}
	credPrincipal, err := a.Authenticate(ctx, creds)
	if err != nil {
		return Principal{}, err
	}
	if credPrincipal.ID != certPrincipal.ID {
		return Principal{}, fmt.Errorf("the credentials name user %s, the client certificate %s", credPrincipal.ID, certPrincipal.ID)
	}
	return certPrincipal, nil
}
