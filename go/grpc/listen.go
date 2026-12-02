// Package kdbgrpc carries the KDB wire protocol over gRPC.
//
// It is a transport and nothing more. Every frame it moves is one complete, length-prefixed KDB
// wire frame, byte for byte what the TCP and WebSocket listeners carry, and everything above the
// socket - handshake authentication, RBAC, sessions and their frame ordering, SQL execution,
// memory-pressure shedding, the per-request panic backstop - is the core's, reached through
// server.FrameHost. There is no second dispatch table here to keep in step with the wire message
// types, and no behaviour a gRPC client gets that a TCP client does not.
//
// Why it exists: trading a network hop and serialization for process isolation and independent
// restart is a reasonable bargain for some deployments, and gRPC is what most of them expect to
// speak. See docs/kdb-spec-layer17-multi-namespace-runtime.md §3.
package kdbgrpc

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	kdbwirev1 "github.com/limidus/kdb/go/grpc/gen/kdbwire/v1"
)

// protoOverheadBytes is slack for the Frame message wrapping a wire frame: a tag byte and a
// varint length. Ten bytes is more than a 16 MiB length needs and costs nothing.
const protoOverheadBytes = 10

// Options configures a listener.
type Options struct {
	// TLS, when set, serves grpcs:// with these settings.
	TLS *tls.Config
	// MaxFrameBytes bounds one wire frame. Zero means wire.DefaultMaxFrameBytes.
	MaxFrameBytes int
	// ServerOptions are appended to the gRPC server options this package builds, for anything
	// it does not model itself - interceptors, keepalive policy, stats handlers.
	ServerOptions []grpc.ServerOption
}

// Listener is a running gRPC listener. Close stops it gracefully.
type Listener struct {
	srv  *grpc.Server
	ln   net.Listener
	done chan struct{}
}

// Addr is the bound local address, useful when the listen URI's port was 0.
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }

// closeGrace is how long Close lets streams end on their own before cutting them off.
const closeGrace = 5 * time.Second

// Close stops accepting, gives open streams closeGrace to end, then ends the rest, and waits for
// the serve loop to exit.
//
// GracefulStop alone is not enough: it waits for every RPC to finish, and here an RPC is a whole
// client connection, which ends only when the client hangs up. With one client connected Close
// never returned, so kdb-service hung on shutdown. Stop ends the remaining streams; each
// connection's Connect then waits for its in-flight frames and releases its sessions and locks
// as it does when a client disconnects.
func (l *Listener) Close() error {
	graceful := make(chan struct{})
	go func() {
		l.srv.GracefulStop()
		close(graceful)
	}()
	select {
	case <-graceful:
	case <-time.After(closeGrace):
		l.srv.Stop()
		<-graceful
	}
	<-l.done
	return nil
}

// Listen serves the KDB wire protocol over gRPC on addr, which may be a bare host:port or a
// grpc:// / grpcs:// URI. A grpcs:// address requires Options.TLS.
//
// Mirrors server.ListenSqlWire's shape deliberately: same argument order, same Listener contract,
// so a service wiring one listener can wire the other without learning a second idiom.
func Listen(addr string, rt *server.KdbServerRuntime, opts Options) (*Listener, error) {
	hostPort, wantTLS, err := parseAddr(addr)
	if err != nil {
		return nil, err
	}
	if wantTLS && opts.TLS == nil {
		return nil, fmt.Errorf("kdbgrpc: %q requires TLS settings", addr)
	}
	maxFrame := opts.MaxFrameBytes
	if maxFrame <= 0 {
		maxFrame = wire.DefaultMaxFrameBytes
	}

	ln, err := net.Listen("tcp", hostPort)
	if err != nil {
		return nil, err
	}

	// gRPC defaults to a 4 MiB receive limit, and a KDB frame may be 16 MiB. Left at the
	// default, a large scan or snapshot response would be refused by the transport - and the
	// failure would look like a KDB error rather than a transport limit. Raised explicitly on
	// both directions so the frame bound is the wire protocol's, in one place.
	serverOpts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxFrame + protoOverheadBytes),
		grpc.MaxSendMsgSize(maxFrame + protoOverheadBytes),
	}
	if opts.TLS != nil {
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(opts.TLS)))
	}
	serverOpts = append(serverOpts, opts.ServerOptions...)

	srv := grpc.NewServer(serverOpts...)
	kdbwirev1.RegisterKdbWireServer(srv, &wireService{
		host:     server.NewFrameHost(rt),
		maxFrame: maxFrame,
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	return &Listener{srv: srv, ln: ln, done: done}, nil
}

// parseAddr accepts "host:port", "grpc://host:port" and "grpcs://host:port". The query string is
// ignored, so the "?bind=true" the other listeners' URIs carry is accepted and harmless.
func parseAddr(addr string) (hostPort string, useTLS bool, err error) {
	if !strings.Contains(addr, "://") {
		return addr, false, nil
	}
	u, err := url.Parse(addr)
	if err != nil {
		return "", false, fmt.Errorf("kdbgrpc: parsing %q: %w", addr, err)
	}
	switch u.Scheme {
	case "grpc":
		return u.Host, false, nil
	case "grpcs":
		return u.Host, true, nil
	default:
		return "", false, fmt.Errorf("kdbgrpc: %q: want a grpc:// or grpcs:// address", addr)
	}
}

type wireService struct {
	kdbwirev1.UnimplementedKdbWireServer
	host     *server.FrameHost
	maxFrame int
}

// Connect serves one client connection for the life of one stream.
//
// The reader loop runs here and dispatch runs in FrameHost.Serve, which is the same division the
// socket transports have: frames are handed over in arrival order, and the ordering sessions
// depend on is the core's to maintain, not this package's to reimplement.
func (s *wireService) Connect(stream kdbwirev1.KdbWire_ConnectServer) error {
	conn := newStreamConn(stream)

	served := make(chan struct{})
	go func() {
		defer close(served)
		// Returns once the incoming channel closes, having ended every session opened on this
		// connection and released every document lock it held - or once the core closed the
		// connection itself (a revoked client certificate).
		s.host.Serve(conn)
	}()

	// The reader runs on its own goroutine so that the core can end the stream: a server-side
	// gRPC stream ends only when this method returns, and Recv blocks until the client sends.
	received := make(chan error, 1)
	go func() { received <- s.receive(stream, conn) }()

	select {
	case recvErr := <-received:
		// Closing incoming is what tells Serve the connection is over; waiting for it is what
		// makes "the stream ended" and "this connection's sessions and locks are gone" the same
		// event, rather than leaving cleanup racing the next stream.
		conn.closeIncoming()
		<-served
		if recvErr != nil && !isStreamEnd(recvErr) {
			return recvErr
		}
		return nil
	case <-conn.closed:
		// Serve closed the connection and returns without waiting on incoming; returning ends
		// the stream, which ends the reader's Recv.
		<-served
		return status.Error(codes.PermissionDenied, "kdbgrpc: the server closed the connection: its client certificate is no longer admitted")
	}
}

// receive is the reader loop: frames off the stream, through admission, to dispatch.
func (s *wireService) receive(stream kdbwirev1.KdbWire_ConnectServer, conn *streamConn) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		frame := msg.GetPayload()
		if len(frame) > s.maxFrame {
			// Refused here rather than let through: a frame past the protocol's own bound is
			// not something the dispatch path is expected to be handed.
			return fmt.Errorf("kdbgrpc: frame of %d bytes exceeds the %d byte limit", len(frame), s.maxFrame)
		}
		// The same memory-pressure gate the socket transports apply in their frame reader. A
		// server shedding load must refuse a gRPC client exactly as it refuses a TCP one.
		if rejection := s.host.Admit(frame); rejection != nil {
			if err := conn.Send(rejection); err != nil {
				return err
			}
			continue
		}
		if !conn.push(frame) {
			return nil
		}
	}
}

// streamConn adapts one gRPC bidirectional stream to server.FrameConn.
type streamConn struct {
	stream kdbwirev1.KdbWire_ConnectServer
	in     chan []byte
	// sendMu serializes Send. FrameHost serializes its own dispatch replies, but shed
	// rejections are written from the reader goroutine, so the two can overlap - and a gRPC
	// stream is not safe for concurrent SendMsg.
	sendMu sync.Mutex
	// closed is closed by Close: the core ended the connection, so Connect returns and nothing
	// more is handed to dispatch.
	closed    chan struct{}
	closeOnce sync.Once
}

// streamConnBuffer is how many frames may sit between the reader and dispatch. Small on purpose:
// FrameHost already bounds how many frames it will dispatch at once, and a deeper buffer here
// would only move a slow server's backlog off the connection and into memory.
const streamConnBuffer = 16

func newStreamConn(stream kdbwirev1.KdbWire_ConnectServer) *streamConn {
	return &streamConn{stream: stream, in: make(chan []byte, streamConnBuffer), closed: make(chan struct{})}
}

func (c *streamConn) Incoming() <-chan []byte { return c.in }

// PeerCertificate is auth.PeerCertificateSource: the client certificate this stream's TLS
// handshake verified, nil on grpc:// or when the client sent none.
func (c *streamConn) PeerCertificate() *x509.Certificate {
	p, ok := peer.FromContext(c.stream.Context())
	if !ok {
		return nil
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil
	}
	return auth.VerifiedLeaf(info.State.VerifiedChains)
}

func (c *streamConn) Send(frame []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.stream.Send(&kdbwirev1.Frame{Payload: frame})
}

// push hands one frame to dispatch, blocking while the buffer is full - which is the
// backpressure that keeps a fast client from queueing work faster than the server retires it.
// Only ever called from the reader goroutine. false: the connection was closed and the frame
// dropped.
func (c *streamConn) push(frame []byte) bool {
	select {
	case c.in <- frame:
		return true
	case <-c.closed:
		return false
	}
}

// Close ends the stream from the server's side; the core calls it to cut off a connection whose
// client certificate was revoked. Idempotent.
func (c *streamConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *streamConn) closeIncoming() { close(c.in) }
