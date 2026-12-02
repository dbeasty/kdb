package service

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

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

// watchCertMap keeps policy in step with --cert-map while the service runs: SIGHUP re-reads it,
// and so does a change to the file's modification time or size. Without a file there is nothing
// to watch, and SIGHUP keeps its default meaning. The returned function stops watching.
func watchCertMap(policy *auth.CertPolicy, mapFile string) (stop func()) {
	if policy == nil || mapFile == "" {
		return func() {}
	}
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	reload := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				select {
				case reload <- struct{}{}:
				default: // a reload is already pending
				}
			}
		}
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		auth.WatchCertMap(ctx, policy, mapFile, auth.CertMapPollInterval, reload, slog.Default())
	}()
	return func() {
		signal.Stop(hup)
		cancel()
		<-done
	}
}
