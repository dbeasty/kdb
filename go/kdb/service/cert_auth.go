package service

import (
	"fmt"

	"github.com/limidus/kdb/go/kdb/auth"
)

// certPolicyFromFlags turns --cert-auth and --cert-map into the handshake's certificate policy,
// nil when neither is set. A mode that maps certificates to users needs --rbac (without it every
// principal is allowed everything, so naming one means nothing) and --tls-client-auth (without
// it a client need not present a certificate, so there is nothing to map). A deny-list alone
// needs only client certificates to check.
func certPolicyFromFlags(mode, mapFile string, rbac, clientAuth bool) (*auth.CertPolicy, error) {
	m, err := auth.ParseCertAuthMode(mode)
	if err != nil {
		return nil, err
	}
	if m == auth.CertAuthOff && mapFile == "" {
		return nil, nil
	}
	if m != auth.CertAuthOff && !rbac {
		return nil, fmt.Errorf("--cert-auth %s needs --rbac: without it the auth engine accepts everyone, so a certificate's user means nothing", m)
	}
	if !clientAuth {
		return nil, fmt.Errorf("--cert-auth/--cert-map need --tls-client-auth, so that every client presents a certificate the server verified")
	}
	return auth.LoadCertPolicy(m, mapFile)
}
