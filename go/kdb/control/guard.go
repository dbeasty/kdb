package control

import (
	"net"
	"net/http"
	"net/url"
	"strings"
)

// browserGuard refuses requests a browser was tricked into making.
//
// The control plane is reachable from the operator's own browser, and that browser also visits
// other sites. Two attacks follow from that, and authentication alone stops neither on a server
// started without --rbac (where any credential is accepted):
//
//   - A page on another site scripts a request to http://127.0.0.1:<port>. The browser sends it
//     with an Origin header naming that other site. Such a request is refused: the only web
//     origin with any business here is the control plane's own page.
//   - DNS rebinding: a hostile name is re-pointed at 127.0.0.1, so the hostile page becomes
//     same-origin with the control plane and the Origin check passes. The Host header still
//     carries the hostile name, though. A listener bound to loopback is only ever legitimately
//     addressed by a loopback name, so anything else is refused.
//
// Requests with no Origin - curl, a script, another server - are untouched: this is a defence
// against browsers, not an authorization layer. On a non-loopback listener the Host check does
// not apply, because the names such a listener is reached by are the deployment's business;
// --rbac is required there, and a rebinding page has no credential to send.
func (s *Server) browserGuard(next http.Handler) http.Handler {
	loopbackOnly := false
	if tcp, ok := s.ln.Addr().(*net.TCPAddr); ok {
		loopbackOnly = tcp.IP.IsLoopback()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if loopbackOnly && !isLoopbackHost(r.Host) {
			writeError(w, http.StatusForbidden, "bad_host",
				"this control plane listens on loopback and answers only to a loopback host name "+
					"(localhost, 127.0.0.1, [::1]); the request named "+r.Host)
			return
		}
		if origin := r.Header.Get("Origin"); origin != "" {
			u, err := url.Parse(origin)
			if err != nil || !strings.EqualFold(u.Host, r.Host) {
				writeError(w, http.StatusForbidden, "cross_origin",
					"this request came from a page on another origin ("+origin+"); the control "+
						"plane accepts browser requests from its own page only")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func isLoopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
