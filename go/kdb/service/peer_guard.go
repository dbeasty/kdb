package service

import (
	"fmt"
	"net"
	"net/url"
	"strings"
)

// checkPeerListeners refuses to serve peer sync (--peer-addr, --peer-http) on anything but a
// loopback address while --rbac is off, unless --peer-open says the operator means it.
//
// Without --rbac the auth engine is auth.AllowAll: a peer listener on the network would let anyone
// who can reach it pull every commit in the namespace and push their own. --control-addr has
// refused the same thing since --control-open existed; this is the same rule for the listener that
// hands out more.
func checkPeerListeners(peerAddr, peerHTTPAddr string, rbac, peerOpen bool) error {
	if rbac || peerOpen {
		return nil
	}
	for _, l := range []struct{ flag, addr string }{{"--peer-addr", peerAddr}, {"--peer-http", peerHTTPAddr}} {
		if l.addr == "" || isLoopbackListenAddr(l.addr) {
			continue
		}
		return fmt.Errorf("%s %s is not a loopback address and --rbac is off, so peer sync would let anyone "+
			"who can reach it read and write every commit. Bind it to 127.0.0.1, enable --rbac (and give peers "+
			"access tokens), or pass --peer-open to accept that knowingly", l.flag, l.addr)
	}
	return nil
}

// isLoopbackListenAddr is isLoopbackAddr for a listen address that may be a URI
// (tcp://host:port?bind=true, kdb+tcps://..., ws://...) as well as a bare host:port. A host that is
// empty (":9091") or unspecified (0.0.0.0, ::) binds every interface, so it is not loopback.
func isLoopbackListenAddr(addr string) bool {
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return false
		}
		addr = u.Host
		if _, _, err := net.SplitHostPort(addr); err != nil {
			// A URI with no port: judge the host alone.
			addr = net.JoinHostPort(strings.Trim(addr, "[]"), "0")
		}
	}
	return isLoopbackAddr(addr)
}
