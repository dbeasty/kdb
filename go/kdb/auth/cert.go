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
	"sync"
	"sync/atomic"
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

// CertPolicy maps verified client certificates to RBAC users and refuses denied ones. Its mode
// is fixed; its map can be replaced while the server runs (Replace, ReloadFile, WatchCertMap), and
// every holder of the same *CertPolicy sees the new map at once. A connection that authenticated
// under an older map is re-checked against the new one (Recheck), so denying a certificate cuts
// off the connections that already hold it.
type CertPolicy struct {
	Mode CertAuthMode
	// current is never nil once the policy is built: a reload that fails leaves it as it was.
	current atomic.Pointer[CertMapVersion]
	// swapMu serializes replacements, so each superseded version is closed exactly once.
	swapMu sync.Mutex
}

// CertMapVersion is one immutable version of a policy's map.
type CertMapVersion struct {
	byFingerprint map[string]string
	bySAN         map[string]string
	deny          map[string]bool
	// superseded is closed when a newer version replaces this one.
	superseded chan struct{}
}

// Superseded is closed once a newer map has replaced v: a connection that checked its certificate
// against v must check it again.
func (v *CertMapVersion) Superseded() <-chan struct{} { return v.superseded }

func (v *CertMapVersion) denied(id CertIdentity) bool { return v.deny[id.SHA256] }

func (v *CertMapVersion) userFor(id CertIdentity) (string, bool) {
	if u, ok := v.byFingerprint[id.SHA256]; ok {
		return u, true
	}
	for _, san := range id.SANs {
		if u, ok := v.bySAN[san]; ok {
			return u, true
		}
	}
	return "", false
}

// Current is the map in force now.
func (p *CertPolicy) Current() *CertMapVersion { return p.current.Load() }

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
	v := &CertMapVersion{byFingerprint: map[string]string{}, bySAN: map[string]string{}, deny: map[string]bool{},
		superseded: make(chan struct{})}
	for fp, user := range byFingerprint {
		n, err := normalizeFingerprint(fp)
		if err != nil {
			return nil, err
		}
		if user == "" {
			return nil, fmt.Errorf("certificate %s maps to no user", fp)
		}
		v.byFingerprint[n] = user
	}
	for san, user := range bySAN {
		if san == "" || user == "" {
			return nil, fmt.Errorf("certificate SAN mapping %q -> %q is incomplete", san, user)
		}
		v.bySAN[san] = user
	}
	for _, fp := range deny {
		n, err := normalizeFingerprint(fp)
		if err != nil {
			return nil, err
		}
		v.deny[n] = true
	}
	p := &CertPolicy{Mode: mode}
	p.current.Store(v)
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
	if v := p.Current(); mode != CertAuthOff && len(v.byFingerprint)+len(v.bySAN) == 0 {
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
	return p != nil && p.Current().denied(id)
}

// UserFor is the RBAC user id names: by fingerprint first, then by its SANs in order.
func (p *CertPolicy) UserFor(id CertIdentity) (string, bool) {
	if p == nil {
		return "", false
	}
	return p.Current().userFor(id)
}

// CertMapChange summarizes a replacement for the log: counts only, never the fingerprints
// themselves, so a reload does not copy the deny-list into every log line.
type CertMapChange struct {
	Principals, Denied     int
	DenyAdded, DenyRemoved int
	PrincipalsChanged      int
}

func (c CertMapChange) String() string {
	return fmt.Sprintf("%d principals (%d changed), %d denied (+%d -%d)",
		c.Principals, c.PrincipalsChanged, c.Denied, c.DenyAdded, c.DenyRemoved)
}

// Replace puts next's map in force, keeping p's mode, and closes the old version's Superseded so
// connections re-check their certificates. next must have been built for p's mode.
func (p *CertPolicy) Replace(next *CertPolicy) (CertMapChange, error) {
	if next.Mode != p.Mode {
		return CertMapChange{}, fmt.Errorf("certificate map built for --cert-auth %s, policy is %s", next.Mode, p.Mode)
	}
	v := next.Current()
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	old := p.current.Swap(v)
	if old != nil && old != v {
		close(old.superseded)
	}
	return diffCertMaps(old, v), nil
}

// ReloadFile reads path again and, if it is valid for p's mode, puts it in force. An invalid file
// changes nothing: the map in force stays, never an empty one.
func (p *CertPolicy) ReloadFile(path string) (CertMapChange, error) {
	if path == "" {
		return CertMapChange{}, fmt.Errorf("--cert-map: no file to reload")
	}
	next, err := LoadCertPolicy(p.Mode, path)
	if err != nil {
		return CertMapChange{}, err
	}
	return p.Replace(next)
}

func diffCertMaps(old, v *CertMapVersion) CertMapChange {
	c := CertMapChange{Principals: len(v.byFingerprint) + len(v.bySAN), Denied: len(v.deny)}
	if old == nil {
		return c
	}
	for fp := range v.deny {
		if !old.deny[fp] {
			c.DenyAdded++
		}
	}
	for fp := range old.deny {
		if !v.deny[fp] {
			c.DenyRemoved++
		}
	}
	c.PrincipalsChanged = changedEntries(old.byFingerprint, v.byFingerprint) + changedEntries(old.bySAN, v.bySAN)
	return c
}

// changedEntries counts keys added, removed or mapped to a different user.
func changedEntries(old, cur map[string]string) int {
	n := 0
	for k, u := range cur {
		if ou, ok := old[k]; !ok || ou != u {
			n++
		}
	}
	for k := range old {
		if _, ok := cur[k]; !ok {
			n++
		}
	}
	return n
}

// Recheck is the live-connection half of revocation: whether a connection that authenticated with
// certificate id as user may go on under the map now in force. It refuses a certificate that is
// now denied and, when the certificate named the principal (mode principal or require-match), one
// that no longer maps to that same user. The version it checked against is returned, so the
// caller can wait on its Superseded for the next change.
func (p *CertPolicy) Recheck(id CertIdentity, user string) (*CertMapVersion, error) {
	v := p.Current()
	if v.denied(id) {
		return v, fmt.Errorf("client certificate %s is denied", id.SHA256)
	}
	if p.Mode != CertAuthOff {
		if u, ok := v.userFor(id); !ok || u != user {
			return v, fmt.Errorf("client certificate %s no longer maps to user %s", id.SHA256, user)
		}
	}
	return v, nil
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
	var v *CertMapVersion
	if p != nil {
		v = p.Current() // one version for the whole decision, even if a reload lands meanwhile
	}
	if cert != nil {
		id = CertIdentityOf(cert)
		if v != nil && v.denied(id) {
			return Principal{}, fmt.Errorf("client certificate %s is denied", id.SHA256)
		}
	}
	if p == nil || p.Mode == CertAuthOff {
		return a.Authenticate(ctx, creds)
	}
	if cert == nil {
		return Principal{}, fmt.Errorf("a client certificate is required (--cert-auth %s)", p.Mode)
	}
	user, ok := v.userFor(id)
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
