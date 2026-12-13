// Package client is the Go client SDK for KDB's SQL wire protocol (Layer 12 Component 40),
// purpose-built for Zolik's game/match/stats/session/user repository pattern: connect, read or
// write one document by id, commit a transaction with optimistic-concurrency semantics, upsert
// unconditionally, and run the occasional SQL statement - not a general database/sql driver.
//
// One *Client is one wire connection, one KDB session per namespace touched. Reuses go/kdb/wire
// directly, plus go/kdb/transport/tcp (the component spec's original reuse target) or
// go/kdb/transport/ws (component 25's WebSocket transport, chosen by addr's scheme - see
// Connect) - this package is request/response semantics and ergonomics on top of them, not a
// second wire implementation.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/stream"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/transport/tcp"
	"github.com/limidus/kdb/go/kdb/transport/ws"
	"github.com/limidus/kdb/go/kdb/wire"
)

// ErrConflict is returned by Commit when something else committed against the same BaseVersion
// first - the direct analogue of Zolik's match.ErrVersionConflict. Use errors.Is; unwrap a
// *ConflictError from it with errors.As for detail.
var ErrConflict = errors.New("kdb: version conflict")

// ErrBusy is returned when the server cannot admit the request right now (a full write queue or
// memory pressure - kdb-spec-layer13 Component 51 §8.1's BUSY code) but expects the same request
// to succeed later. Use errors.Is; unwrap a *BusyError from it with errors.As for RetryAfter.
var ErrBusy = errors.New("kdb: server busy")

// ErrUnavailable is returned when the server is shutting down and cannot accept new work at all
// right now (kdb-spec-layer13 Component 50's orderly abort, or a plain shutdown). Retry after
// reconnecting - likely to a different, just-restarted server instance.
var ErrUnavailable = errors.New("kdb: server unavailable")

// ErrDeadlineExceeded is returned when the caller's own deadline passed before the server could
// admit the request. Unlike ErrBusy, retrying with the same deadline is unlikely to help.
var ErrDeadlineExceeded = errors.New("kdb: deadline exceeded")

// ErrResourceExhausted is returned when the request as written is too large for the server to
// serve: a result with more rows than the server's --max-result-rows, a scan over its examined-
// rows budget, or a memory grant larger than the node can ever hold (RESOURCE_EXHAUSTED).
// Unlike ErrBusy it is never worth retrying unchanged - it fails identically next time. Narrow
// the query (a LIMIT, a more selective predicate) or raise the server's bound.
var ErrResourceExhausted = errors.New("kdb: resource exhausted")

// ResourceExhaustedError carries the server's explanation; errors.Is(err, ErrResourceExhausted)
// works via Unwrap.
type ResourceExhaustedError struct{ Message string }

func (e *ResourceExhaustedError) Error() string { return "kdb: " + e.Message }
func (e *ResourceExhaustedError) Unwrap() error { return ErrResourceExhausted }

// BusyError wraps ErrBusy with the server's suggested retry delay. errors.Is(err, ErrBusy)
// still works via Unwrap.
type BusyError struct {
	Message      string
	RetryAfterMs int
}

func (e *BusyError) Error() string { return "kdb: " + e.Message }
func (e *BusyError) Unwrap() error { return ErrBusy }

// RetryAfter returns how long to wait before retrying, as a time.Duration.
func (e *BusyError) RetryAfter() time.Duration {
	return time.Duration(e.RetryAfterMs) * time.Millisecond
}

// UnavailableError wraps ErrUnavailable. errors.Is(err, ErrUnavailable) still works via Unwrap.
type UnavailableError struct{ Message string }

func (e *UnavailableError) Error() string { return "kdb: " + e.Message }
func (e *UnavailableError) Unwrap() error { return ErrUnavailable }

// DeadlineExceededError wraps ErrDeadlineExceeded. errors.Is(err, ErrDeadlineExceeded) still
// works via Unwrap.
type DeadlineExceededError struct{ Message string }

func (e *DeadlineExceededError) Error() string { return "kdb: " + e.Message }
func (e *DeadlineExceededError) Unwrap() error { return ErrDeadlineExceeded }

// classifiedError builds the sentinel-wrapping error type matching code, so callers can use
// errors.Is(err, client.ErrBusy) etc. rather than parsing errMsg's prose - kdb-spec-layer13
// Component 51 §8.1. Falls back to a plain error carrying errMsg for a code this client version
// doesn't recognize (e.g. an older client talking to a newer server) or when code is nil (an
// older server that only ever sets Error).
func classifiedError(errMsg string, code *wire.ErrorCode, retryAfterMs *int) error {
	if code == nil {
		return fmt.Errorf("kdb: %s", errMsg)
	}
	switch *code {
	case wire.ErrorCodeBusy:
		ms := 0
		if retryAfterMs != nil {
			ms = *retryAfterMs
		}
		return &BusyError{Message: errMsg, RetryAfterMs: ms}
	case wire.ErrorCodeResourceExhausted:
		return &ResourceExhaustedError{Message: errMsg}
	case wire.ErrorCodeValueTooLarge:
		return &ValueTooLargeError{Message: errMsg}
	case wire.ErrorCodeNamespaceNotFound:
		return fmt.Errorf("%w: %s", ErrNamespaceNotFound, errMsg)
	case wire.ErrorCodeUnavailable:
		return &UnavailableError{Message: errMsg}
	case wire.ErrorCodeDeadlineExceeded:
		return &DeadlineExceededError{Message: errMsg}
	case wire.ErrorCodeUnsupported:
		return &UnsupportedError{Message: errMsg}
	case wire.ErrorCodeNotHome:
		return &NotHomeError{Message: errMsg, Home: homeAddr(errMsg)}
	case wire.ErrorCodeNotFound:
		return fmt.Errorf("%w: %s", ErrNotFound, errMsg)
	case wire.ErrorCodeIntegrity:
		// The server's stored attachment bytes no longer match their content hash - the only
		// data a client-facing reply refuses as INTEGRITY.
		return fmt.Errorf("%w: %s", ErrAttachmentCorrupt, errMsg)
	default:
		return fmt.Errorf("kdb: %s", errMsg)
	}
}

// ErrUnsupported is the sentinel every UnsupportedError unwraps to: the server has nothing
// configured to serve this request (a Search against a server with no search index). Never
// retry unmodified.
var ErrUnsupported = errors.New("kdb: unsupported")

// UnsupportedError carries the server's explanation for an ErrUnsupported refusal.
type UnsupportedError struct{ Message string }

func (e *UnsupportedError) Error() string { return "kdb: " + e.Message }
func (e *UnsupportedError) Unwrap() error { return ErrUnsupported }

// ErrNotFound is returned by GetJSON when no document exists at the given id.
var ErrNotFound = errors.New("kdb: not found")

// ErrNamespaceNotFound is returned when a request names a namespace the server does not hold
// (NAMESPACE_NOT_FOUND). A read never creates a namespace; the first write to it does.
var ErrNamespaceNotFound = errors.New("kdb: namespace not found")

// ErrUnauthenticated is returned by Connect when the handshake's auth step fails.
var ErrUnauthenticated = errors.New("kdb: unauthenticated")

// ErrClosed is returned by any call made after Close, or one in flight when the connection
// drops.
var ErrClosed = errors.New("kdb: connection closed")

// ConflictDetail carries enough of the server's ConflictReport for a caller's error handling to
// log something actionable, without modeling KDB's full internal conflict-classification types.
type ConflictDetail struct {
	DocumentID    string
	OperationType string // "CONCURRENT_WRITE" | "DELETE_WRITE" | "WRITE_DELETE"
}

// ConflictError wraps ErrConflict with the server's reported detail. errors.Is(err, ErrConflict)
// still works via Unwrap.
type ConflictError struct {
	TransactionID string
	BaseHash      string
	TargetHash    string
	Conflicts     []ConflictDetail
	// RetryAfterMs is the server's suggestion for how long to wait before re-reading and
	// retrying, sized from its live write-queue pressure and jittered per response so that N
	// clients losing the same round do not all come back at the same instant. Zero when the
	// server did not send one (an older server, or one that predates the field), in which case
	// a caller should back off on its own - see CompareAndSwap, which does.
	RetryAfterMs int
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("kdb: version conflict (%d document(s))", len(e.Conflicts))
}

// RetryAfter returns how long to wait before retrying, or 0 if the server gave no hint. Mirrors
// BusyError.RetryAfter.
func (e *ConflictError) RetryAfter() time.Duration {
	return time.Duration(e.RetryAfterMs) * time.Millisecond
}

func (e *ConflictError) Unwrap() error { return ErrConflict }

// TransportError wraps an underlying go/kdb/transport error - never swallowed or re-typed as a
// protocol error, per component 40 spec §6.
type TransportError struct{ Cause error }

func (e *TransportError) Error() string { return "kdb: transport error: " + e.Cause.Error() }
func (e *TransportError) Unwrap() error { return e.Cause }

// DocWrite is one document write within a Transaction.
type DocWrite struct {
	DocID string
	JSON  []byte
	// Replace makes JSON the whole document: a key it does not name is removed. The default is a
	// merge patch over the stored document, which can add and overwrite keys but never drop one.
	Replace bool
	// Value, when non-empty, becomes the document's value whole (see GetDocument); ClearValue
	// removes it. With neither, the write keeps the stored value - through a replace too. Values
	// need a server that agreed wire.WireFeatureDocValues and a namespace that has them on.
	Value      []byte
	ClearValue bool
}

// valueOp is w's value request as a write operation's Value and ValueMode.
func (w DocWrite) valueOp() ([]byte, document.ValueMode, error) {
	switch {
	case len(w.Value) > 0 && w.ClearValue:
		return nil, 0, fmt.Errorf("kdb: write of %s both sets and clears its value", w.DocID)
	case len(w.Value) > 0:
		return w.Value, document.ValueSet, nil
	case w.ClearValue:
		return nil, document.ValueClear, nil
	default:
		return nil, document.ValueKeep, nil
	}
}

// Transaction mirrors the wire Transaction object - the operation Commit needs: "write iff
// nothing else committed since I read BaseVersion." One Transaction is one namespace's work;
// CommitAcross commits several, in different namespaces, atomically.
type Transaction struct {
	Namespace   string
	BaseVersion string // commit hash this write is anchored on; from a prior GetJSON/PutJSON/Commit
	Writes      []DocWrite
	// Deletes removes documents by id, in the same commit as Writes. Conflict detection covers
	// them exactly as it covers writes: a document changed since BaseVersion is not deleted.
	Deletes []string
	// Attachments are attachment changes committed after Writes and Deletes (attachments.go).
	Attachments []AttachmentChange
}

// operations turns tx's writes and deletes into document operations, writes first.
func (tx Transaction) operations() ([]document.Op, error) {
	ops := make([]document.Op, 0, len(tx.Writes)+len(tx.Deletes))
	for _, w := range tx.Writes {
		id, err := codec.UUIDFromString(w.DocID)
		if err != nil {
			return nil, fmt.Errorf("kdb: invalid docID %q: %w", w.DocID, err)
		}
		value, mode, err := w.valueOp()
		if err != nil {
			return nil, err
		}
		ops = append(ops, document.WriteOp{DocID: id, Patch: string(w.JSON), Replace: w.Replace, Value: value, ValueMode: mode})
	}
	for _, d := range tx.Deletes {
		id, err := codec.UUIDFromString(d)
		if err != nil {
			return nil, fmt.Errorf("kdb: invalid docID %q: %w", d, err)
		}
		ops = append(ops, document.DeleteOp{DocID: id})
	}
	for _, a := range tx.Attachments {
		op, err := a.op()
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if len(ops) == 0 {
		return nil, fmt.Errorf("kdb: transaction for namespace %q has no writes or deletes", tx.Namespace)
	}
	return ops, nil
}

// Client is one TCP connection and one KDB session per namespace touched. Safe for concurrent
// use: every request carries its own correlation id, so multiple goroutines can have calls in
// flight on one Client at once (component 40 spec §5).
type Client struct {
	conn stream.ConnectionHandle
	// codec decodes every reply (by its own encoding tag) and encodes the handshake; requests
	// after it are encoded with encoder, which the handshake ack's wire features choose.
	codec        *wire.DefaultCodec
	encoder      atomic.Pointer[wire.DefaultCodec]
	features     []string
	authorNodeID codec.UUID
	// sqlAutoCommit: Exec asks the server to commit a write in the statement's own request
	// (off with ConnectOptions.DisableSqlAutoCommit). sqlAutoCommitAcked: the server said it
	// will (wire.WireFeatureSqlAutoCommit), so Exec need not hold the session for a TX_COMMIT.
	sqlAutoCommit      bool
	sqlAutoCommitAcked bool

	mu          sync.Mutex
	correlation int
	pending     map[int]chan wire.Message
	closed      bool

	nsMu       sync.Mutex
	namespaces map[string]*namespaceState
	// idleTxSessions holds server sessions a finished Tx left behind, keyed by namespace and read
	// consistency, for the next Tx to reuse. The wire protocol has no session end short of
	// closing the connection, so without reuse a long-lived client would leave one abandoned
	// session on the server per transaction.
	idleTxSessions map[string][]string
}

type namespaceState struct {
	// dml keeps the session's single pending transaction coherent. Exec takes it exclusively
	// unless the server commits the statement in its own request (Client.sqlAutoCommitAcked;
	// otherwise its SQL_EXEC and the empty TX_COMMIT that follows must reach the server back to back),
	// and a byte-carrying commit takes it shared (each is self-contained, but the server clears
	// the pending transaction as one lands, so it must not land inside an Exec). Without it two
	// concurrent Execs interleave and the second fails with "no pending transaction to commit"
	// although its statement was applied.
	dml sync.RWMutex

	mu        sync.Mutex
	sessionID string
	head      codec.Hash
}

// ConnectOptions extends Connect with transport-level settings that don't belong in addr/token -
// currently just TLS, for tcps:// and wss:// (see dialTransport's scheme table).
type ConnectOptions struct {
	TLS *core.TransportTlsSettings
	// Namespaces, if set, is sent in the handshake's Namespaces field so the server authorizes
	// the connection against the first entry (instead of its own default namespace). Purely an
	// authorization-scoping hint: per-namespace sessions are still opened lazily and
	// re-authorized on SessionBegin regardless.
	Namespaces []string

	// Transport replaces the transport this client would otherwise pick from the address's
	// scheme, for transports that cannot live in this module.
	//
	// The gRPC transport is the reason this exists. It ships as a *listener*
	// (grpc/register), so a service can serve it, but nothing in this module could dial one:
	// dialTransport knows tcp/tcps/ws/wss, and teaching it grpc:// would pull google.golang.org/grpc
	// into the core module - which is exactly what keeping the transport in its own module is
	// meant to prevent, since this module is what gomobile and embedbundle build from.
	//
	// So the dependency is inverted here the same way it already is on the server side, where
	// grpc/register calls service.RegisterGRPCListener: the grpc module (or any caller that
	// imports it) supplies a stream.Transport, and this module stays unaware of it. Everything
	// above the transport - handshake, correlation, sessions, retries - is the same code path
	// either way, which is the point: a client over gRPC is this client, not a reimplementation
	// of it.
	//
	// When nil, the scheme decides as before.
	Transport stream.Transport

	// JSONOnly keeps the connection on the JSON envelope: the handshake offers no wire features,
	// so neither side sends binary frames. For comparing the two encodings, and as a way out
	// should the binary one ever misbehave against a particular server.
	JSONOnly bool

	// DisableSqlAutoCommit makes Exec and ExecReturning commit a SQL write with a TX_COMMIT of
	// their own after the statement, two round trips, instead of having the server commit it in
	// the statement's own request: the client puts its session in SET AUTOCOMMIT = OFF and does
	// not ask per statement. The outcome is the same; this is the way back to the older
	// exchange, for comparing the two or should server-side autocommit ever misbehave. The
	// server has the same switch for every client at once (--sql-autocommit=false).
	DisableSqlAutoCommit bool
}

// Connect dials addr (host:port, or a tcp://... wire URI) and performs the wire handshake.
// token, if non-empty, authenticates as "user:secret" (matching wire.HandshakePayload.Token) -
// pass "" against a server with no RBAC configured (auth.AllowAll). Blocks until the handshake
// completes or ctx is cancelled. Equivalent to ConnectWithOptions with a zero ConnectOptions
// (plaintext only - see ConnectWithOptions for tcps:///wss://).
func Connect(ctx context.Context, addr string, token string) (*Client, error) {
	return ConnectWithOptions(ctx, addr, token, ConnectOptions{})
}

// ConnectWithOptions is Connect plus transport options (currently: TLS settings, required for a
// tcps:// or wss:// addr - see dialTransport).
func ConnectWithOptions(ctx context.Context, addr string, token string, opts ConnectOptions) (*Client, error) {
	uri := addr
	transport := opts.Transport
	if transport == nil {
		// Defaulting the scheme is part of *choosing* the transport, so it only
		// applies when the scheme is what does the choosing. A caller that
		// supplied its own transport gets its address passed through untouched -
		// prepending tcp:// to a bare host:port would otherwise hand a gRPC
		// dialer a target it cannot parse.
		if !hasScheme(uri) {
			uri = "tcp://" + uri
		}
		var err error
		if transport, err = dialTransport(uri, opts); err != nil {
			return nil, err
		}
	}
	conn, err := transport.Connect(uri)
	if err != nil {
		return nil, &TransportError{Cause: err}
	}
	authorNodeID, err := codec.RandomUUID()
	if err != nil {
		conn.Close()
		return nil, err
	}
	c := &Client{
		conn:          conn,
		codec:         wire.NewCodec(wire.EncodingJSON),
		authorNodeID:  authorNodeID,
		sqlAutoCommit: !opts.DisableSqlAutoCommit,
		pending:       make(map[int]chan wire.Message),
		namespaces:    make(map[string]*namespaceState),
		correlation:   1,
	}
	c.encoder.Store(c.codec)
	go c.readLoop()

	req := wire.HandshakePayload{NodeID: "kdb-client-go", ClientMode: wire.ClientSQL, Namespaces: opts.Namespaces}
	if !opts.JSONOnly {
		req.WireFeatures = wire.SupportedWireFeatures
	}
	if token != "" {
		req.Token = &token
	}
	hs := wire.HandshakeMessage{H: wire.Header{MessageType: wire.MsgHandshake, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()}, Request: req}
	reply, err := c.request(ctx, hs)
	if err != nil {
		conn.Close()
		return nil, err
	}
	ack, ok := reply.(wire.HandshakeAckMessage)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("kdb: expected HandshakeAck, got %T", reply)
	}
	if !ack.Response.Accepted {
		conn.Close()
		reason := "handshake rejected"
		if ack.Response.RejectionReason != nil {
			reason = *ack.Response.RejectionReason
		}
		return nil, fmt.Errorf("%w: %s", ErrUnauthenticated, reason)
	}
	// Only what the server acked: an older server, or the Kotlin one, acks no features and the
	// connection stays on JSON.
	if features := wire.NegotiateWireFeatures(ack.Response.WireFeatures); len(features) > 0 {
		c.features = features
		c.sqlAutoCommitAcked = c.sqlAutoCommit && slices.Contains(features, wire.WireFeatureSqlAutoCommit)
		c.encoder.Store(c.codec.WithWireFeatures(features))
	}
	return c, nil
}

// WireFeatures returns the wire features the handshake agreed (wire.WireFeatureBinary and so on),
// or nil when the connection is on the JSON envelope.
func (c *Client) WireFeatures() []string { return slices.Clone(c.features) }

// hasScheme reports whether uri already names a transport scheme (e.g. "tcp://host:port") as
// opposed to a bare "host:port" or "host:port?query" Connect is also documented to accept.
// Looking only for the first ':' is not enough: a bare IPv4 host:port (e.g. "127.0.0.1:9090")
// or an IPv6 literal both contain a ':' before any '/', which would otherwise be misread as a
// scheme separator and left unprefixed - matching "://" is what a scheme actually looks like.
func hasScheme(uri string) bool {
	return strings.Contains(uri, "://")
}

// dialTransport picks the wire transport implementation by uri's scheme: tcp:// (the component
// spec's original reuse target, and Connect's default for a bare host:port), tcps:// (the same,
// over TLS), ws:// (component 25's WebSocket transport - already real, already proven
// cross-language by go/kdb/interop's Go-WS-client-against-JVM-server interop test), or wss://
// (WebSocket over TLS). opts.TLS is only consulted for the two secure schemes - each transport's
// own Connect refuses a tcps:///wss:// URI outright if it turns out unset or disabled, rather
// than silently downgrading to plaintext.
func dialTransport(uri string, opts ConnectOptions) (stream.Transport, error) {
	connectOpts := core.DefaultConnectOptions()
	connectOpts.TLS = opts.TLS
	switch {
	case strings.HasPrefix(uri, "tcps://"):
		return tcp.NewTransport(connectOpts), nil
	case strings.HasPrefix(uri, "tcp://"):
		return tcp.NewTransport(connectOpts), nil
	case strings.HasPrefix(uri, "wss://"):
		return ws.NewTransport(connectOpts), nil
	case strings.HasPrefix(uri, "ws://"):
		return ws.NewTransport(connectOpts), nil
	default:
		return nil, fmt.Errorf("kdb: unsupported scheme in %q (expected tcp://, tcps://, ws://, wss://, or a bare host:port)", uri)
	}
}

// Close closes the underlying connection. Safe to call more than once.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	return c.conn.Close()
}

func (c *Client) readLoop() {
	for frame := range c.conn.Incoming() {
		msg, err := c.codec.Decode(frame)
		if err != nil {
			continue
		}
		cid := msg.Header().CorrelationID
		c.mu.Lock()
		ch, ok := c.pending[cid]
		if ok {
			delete(c.pending, cid)
		}
		c.mu.Unlock()
		if ok {
			ch <- msg
		}
	}
	c.mu.Lock()
	c.closed = true
	for cid, ch := range c.pending {
		close(ch)
		delete(c.pending, cid)
	}
	c.mu.Unlock()
}

func (c *Client) nextCorrelation() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := c.correlation
	// The wire carries a correlation id as an int32, so a reply decodes with int(int32(id)). Past
	// MaxInt32 the id sent and the id echoed back stopped being equal, the reply matched no pending
	// request, and every call from then on hung until its context expired - after 2^31 requests,
	// a couple of days for a busy long-lived connection. Wrap back to 1 instead (0 is left unused).
	if c.correlation >= math.MaxInt32 {
		c.correlation = 1
	} else {
		c.correlation++
	}
	return id
}

// request sends msg and waits for the correlated response, respecting ctx cancellation - a
// cancelled context aborts this call and returns ctx.Err(), leaving the connection itself
// reusable for the next call (component 40 spec §5).
func (c *Client) request(ctx context.Context, msg wire.Message) (wire.Message, error) {
	// A context cancelled before the call must not send it: once sent, a fast reply and the
	// cancellation race in the select below, and a write could commit under a cancelled context.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frame, err := c.encoder.Load().Encode(msg)
	if err != nil {
		return nil, err
	}
	cid := msg.Header().CorrelationID
	replyCh := make(chan wire.Message, 1)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	c.pending[cid] = replyCh
	c.mu.Unlock()

	if err := c.conn.Send(frame); err != nil {
		c.mu.Lock()
		delete(c.pending, cid)
		c.mu.Unlock()
		return nil, &TransportError{Cause: err}
	}

	select {
	case reply, ok := <-replyCh:
		if !ok {
			return nil, ErrClosed
		}
		return reply, nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, cid)
		c.mu.Unlock()
		return nil, ctx.Err()
	}
}

// ensureNamespace begins (or reuses) this connection's session for ns, returning its current
// tracked head - used as every subsequent write's BaseVersion anchor. Staleness is fine: the
// server's conflict detection compares per-document state between BaseVersion and the current
// head for the documents actually touched, not raw head equality, so a head cached once at
// first use and only refreshed on this client's own successful writes is sufficient - see
// go/kdb/transaction's Commit for why (conflict-detection is content-based, not head-based).
func (c *Client) ensureNamespace(ctx context.Context, ns string) (*namespaceState, error) {
	c.nsMu.Lock()
	st, ok := c.namespaces[ns]
	c.nsMu.Unlock()
	if ok {
		return st, nil
	}
	sessionID, head, err := c.beginSession(ctx, ns, "READ_COMMITTED")
	if err == nil && !c.sqlAutoCommit {
		// A session starts in autocommit; DisableSqlAutoCommit asks for the two-step exchange,
		// which needs the server to leave each write pending. A server older than the statement
		// refuses it and buffers anyway, so the refusal is not an error here.
		_, _ = c.execSqlOnSession(ctx, ns, sessionID, "SET AUTOCOMMIT = OFF", nil)
	}
	if err != nil {
		return nil, err
	}
	st = &namespaceState{sessionID: sessionID, head: head}
	c.nsMu.Lock()
	c.namespaces[ns] = st
	c.nsMu.Unlock()
	return st, nil
}

// beginSession opens a new server session on ns and returns its id and the head it started at.
func (c *Client) beginSession(ctx context.Context, ns, readConsistency string) (string, codec.Hash, error) {
	msg := wire.SessionBeginMessage{
		H:               wire.Header{MessageType: wire.MsgSessionBegin, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
		Namespace:       ns,
		ReadConsistency: readConsistency,
	}
	reply, err := c.request(ctx, msg)
	if err != nil {
		return "", codec.Hash{}, err
	}
	ack, ok := reply.(wire.SessionBeginAckMessage)
	if !ok {
		return "", codec.Hash{}, fmt.Errorf("kdb: expected SessionBeginAck, got %T", reply)
	}
	if ack.SessionID == "" {
		if ack.Error != nil && *ack.Error != "" {
			return "", codec.Hash{}, fmt.Errorf("%w: session begin rejected for namespace %s: %s", ErrUnauthenticated, ns, *ack.Error)
		}
		return "", codec.Hash{}, fmt.Errorf("kdb: session begin rejected for namespace %s", ns)
	}
	head, err := codec.HashFromHex(ack.HeadHex)
	if err != nil {
		return "", codec.Hash{}, err
	}
	return ack.SessionID, head, nil
}

// PutJSON writes one document as a new commit in namespace ns - used for the create-only /
// insert-then-later-CAS-update lifecycle. Returns the resulting commit hash, retained as the
// BaseVersion anchor for a later Commit call.
func (c *Client) PutJSON(ctx context.Context, ns string, docID string, jsonBody []byte) (string, error) {
	id, err := codec.UUIDFromString(docID)
	if err != nil {
		return "", fmt.Errorf("kdb: invalid docID: %w", err)
	}
	st, err := c.ensureNamespace(ctx, ns)
	if err != nil {
		return "", err
	}
	txID, err := codec.RandomUUID()
	if err != nil {
		return "", err
	}
	st.mu.Lock()
	base := st.head
	st.mu.Unlock()
	tx := document.Transaction{
		ID:           txID,
		BaseVersion:  base,
		Operations:   []document.Op{document.WriteOp{DocID: id, Patch: string(jsonBody)}},
		Timestamp:    codec.TimestampNow(),
		AuthorNodeID: c.authorNodeID,
	}
	return c.commitTransaction(ctx, ns, st, tx)
}

// GetJSON reads one document's current JSON by id, plus the commit hash it was read at.
// Returns ErrNotFound if no document exists at docID.
func (c *Client) GetJSON(ctx context.Context, ns string, docID string) ([]byte, string, error) {
	return c.getJSON(ctx, ns, docID, "")
}

// getJSON is GetJSON with a session token: minCommit, when set, makes the server serve the read
// only once its main contains that commit (see Session).
func (c *Client) getJSON(ctx context.Context, ns string, docID string, minCommit string) ([]byte, string, error) {
	msg := wire.DocumentGetMessage{
		H:         wire.Header{MessageType: wire.MsgDocumentGet, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
		Namespace: ns,
		DocID:     docID,
		MinCommit: minCommit,
	}
	reply, err := c.request(ctx, msg)
	if err != nil {
		return nil, "", err
	}
	result, ok := reply.(wire.DocumentGetResultMessage)
	if !ok {
		return nil, "", fmt.Errorf("kdb: expected DocumentGetResult, got %T", reply)
	}
	if result.Error != nil {
		// Classified, not bare prose: a point read can be shed under load exactly like a write,
		// and BusyError carries the server's retry-after so a caller can wait rather than
		// hammer. Falls back to a plain error against a server that sends no code.
		return nil, "", classifiedError(*result.Error, result.ErrorCode, result.RetryAfterMs)
	}
	if result.JSON == nil {
		return nil, result.CommitHex, ErrNotFound
	}
	return []byte(*result.JSON), result.CommitHex, nil
}

// Upsert writes a document unconditionally - create it if it doesn't exist, and if it does,
// merge jsonBody onto the stored body at the root level (a key jsonBody omits keeps its stored
// value; use Commit to write a body that drops keys). No BaseVersion, no conflict possible. Targets a namespace whose server-side conflict
// policy is LAST_WRITE (component 40 spec §5) - the server enforces this, not the client.
func (c *Client) Upsert(ctx context.Context, ns string, docID string, jsonBody []byte) (string, error) {
	// Resolved even though Upsert needs no session state of its own: the session id is what lets
	// the server tell a lease holder's own upsert from a stranger's.
	st, err := c.ensureNamespace(ctx, ns)
	if err != nil {
		return "", err
	}
	msg := wire.UpsertMessage{
		H:         wire.Header{MessageType: wire.MsgUpsert, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
		Namespace: ns,
		DocID:     docID,
		JSON:      string(jsonBody),
		SessionID: st.sessionID,
	}
	reply, err := c.request(ctx, msg)
	if err != nil {
		return "", err
	}
	result, ok := reply.(wire.UpsertResultMessage)
	if !ok {
		return "", fmt.Errorf("kdb: expected UpsertResult, got %T", reply)
	}
	if result.Error != nil {
		return "", classifiedError(*result.Error, result.ErrorCode, result.RetryAfterMs)
	}
	return result.CommitHex, nil
}

// ReplaceJSON makes jsonBody the whole document at docID, creating it if absent. Unlike PutJSON
// and Upsert, which merge into what is stored, a key jsonBody does not name is removed - in one
// operation and one commit, so a crash cannot leave the document missing the way a delete
// followed by a write could. Like PutJSON it is anchored on the client's last-seen head and
// returns a *ConflictError if the document changed since; use ReplaceIf to guard on content.
func (c *Client) ReplaceJSON(ctx context.Context, ns string, docID string, jsonBody []byte) (string, error) {
	return c.conditionalPut(ctx, ns, docID, jsonBody, nil, true)
}

// Commit submits tx. On success returns the new commit hash. On a conflict (something else
// committed against the same BaseVersion first) returns a *ConflictError satisfying
// errors.Is(err, ErrConflict); no partial write happens either way.
//
// Commit writes into tx.Namespace only. To change several namespaces together - all of them or
// none - use CommitAcross.
func (c *Client) Commit(ctx context.Context, tx Transaction) (string, error) {
	ops, err := tx.operations()
	if err != nil {
		return "", err
	}
	base, err := codec.HashFromHex(tx.BaseVersion)
	if err != nil {
		return "", fmt.Errorf("kdb: invalid BaseVersion: %w", err)
	}
	st, err := c.ensureNamespace(ctx, tx.Namespace)
	if err != nil {
		return "", err
	}
	txID, err := codec.RandomUUID()
	if err != nil {
		return "", err
	}
	docTx := document.Transaction{
		ID:           txID,
		BaseVersion:  base,
		Operations:   ops,
		Timestamp:    codec.TimestampNow(),
		AuthorNodeID: c.authorNodeID,
	}
	return c.commitTransaction(ctx, tx.Namespace, st, docTx)
}

func (c *Client) commitTransaction(ctx context.Context, ns string, st *namespaceState, tx document.Transaction) (string, error) {
	st.dml.RLock()
	defer st.dml.RUnlock()
	tx, opValues, err := c.splitOpValues(tx)
	if err != nil {
		return "", err
	}
	encoded, err := wire.EncodeTransaction(tx)
	if err != nil {
		return "", err
	}
	msg := wire.TxCommitMessage{
		H:                wire.Header{MessageType: wire.MsgTxCommit, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
		Namespace:        ns,
		SessionID:        st.sessionID,
		TransactionBytes: encoded,
		OpValues:         opValues,
	}
	reply, err := c.request(ctx, msg)
	if err != nil {
		return "", err
	}
	switch r := reply.(type) {
	case wire.ConflictReportMessage:
		return "", decodeConflictError(r.ReportBytes, r.RetryAfterMs)
	case wire.SqlResultMessage:
		if r.Error != nil {
			return "", classifiedError(*r.Error, r.ErrorCode, r.RetryAfterMs)
		}
		newHead, err := codec.HashFromHex(r.ResolvedCommitHex)
		if err != nil {
			return "", err
		}
		st.mu.Lock()
		st.head = newHead
		st.mu.Unlock()
		return r.ResolvedCommitHex, nil
	default:
		return "", fmt.Errorf("kdb: unexpected commit response %T", reply)
	}
}

func decodeConflictError(reportBytes []byte, retryAfterMs *int) error {
	var raw struct {
		TransactionID string `json:"transactionId"`
		BaseHash      string `json:"baseHash"`
		TargetHash    string `json:"targetHash"`
		Conflicts     []struct {
			DocumentID        string `json:"documentId"`
			OperationType     string `json:"operationType"`
			ActualContentHash string `json:"actualContentHash"`
		} `json:"conflicts"`
	}
	if err := json.Unmarshal(reportBytes, &raw); err != nil {
		return ErrConflict
	}
	// A failed precondition arrives on the same wire as an ordinary conflict but means something
	// different to the caller, so it is surfaced as its own error type rather than folded into
	// ConflictError. Reported first: if any operation's explicit assertion failed, that is the
	// reason the transaction was refused, whatever else the report also lists.
	hint := 0
	if retryAfterMs != nil {
		hint = *retryAfterMs
	}
	for _, c := range raw.Conflicts {
		if c.OperationType == "PRECONDITION_FAILED" {
			return &PreconditionError{DocumentID: c.DocumentID, ActualHash: c.ActualContentHash, RetryAfterMs: hint}
		}
	}
	details := make([]ConflictDetail, len(raw.Conflicts))
	for i, c := range raw.Conflicts {
		details[i] = ConflictDetail{DocumentID: c.DocumentID, OperationType: c.OperationType}
	}
	return &ConflictError{
		TransactionID: raw.TransactionID, BaseHash: raw.BaseHash, TargetHash: raw.TargetHash,
		Conflicts: details, RetryAfterMs: hint,
	}
}

// GetJSONWithHash reads one document plus the content hash of what it read - the token
// ReplaceIf compares against. The hash is computed locally from the returned body rather than
// carried on the wire: it is defined as a pure function of (document id, JSON), so recomputing
// it here yields exactly what the server will compare against, with no extra round trip and no
// new message to keep in sync.
//
// Returns ErrNotFound and an empty hash when the document does not exist, which is the signal
// CompareAndSwap uses to switch from ReplaceIf to PutIfAbsent.
func (c *Client) GetJSONWithHash(ctx context.Context, ns string, docID string) ([]byte, string, error) {
	body, _, err := c.GetJSON(ctx, ns, docID)
	if err != nil {
		return nil, "", err
	}
	id, err := codec.UUIDFromString(docID)
	if err != nil {
		return nil, "", fmt.Errorf("kdb: invalid docID: %w", err)
	}
	hash, err := document.Document{ID: id, JSON: string(body)}.ContentHash()
	if err != nil {
		return nil, "", err
	}
	return body, hash.Hex(), nil
}

// AppendEvent writes one entry to an APPEND_ONLY namespace - always succeeds under that
// namespace's conflict policy, no BaseVersion needed, matching Upsert's transport but for a
// namespace where every write is a new independent record rather than a wholesale replacement
// of a given docID (component 40 spec §3).
func (c *Client) AppendEvent(ctx context.Context, ns string, docID string, jsonBody []byte) error {
	_, err := c.Upsert(ctx, ns, docID, jsonBody)
	return err
}
