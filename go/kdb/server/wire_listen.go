package server

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/sql"
	"github.com/limidus/kdb/go/kdb/storage/attachstore"
	"github.com/limidus/kdb/go/kdb/stream"
	"github.com/limidus/kdb/go/kdb/transaction"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/transport/tcp"
	"github.com/limidus/kdb/go/kdb/version"
	"github.com/limidus/kdb/go/kdb/wire"
)

// ListenSqlWire starts a TCP wire listener bound to addr (a tcp://host:port?bind=true URI,
// e.g. "tcp://127.0.0.1:0?bind=true" to let the OS pick a port). Each accepted connection is
// dispatched to runtime, authenticating/authorizing via runtime.AuthEngine (auth.AllowAll by
// default - set runtime.AuthEngine = auth.NewRegistryAuthEngine(store) to enable RBAC). Modeled
// on kdb-server's SqlWireListen.kt/SqlWireHost.kt: same wire message types, same handshake, same
// framing.
//
// Layer 12 Component 38 status: Phase 1 sub-phase A (listener/framing), sub-phase B
// (Commit/Query wired to the real TransactionEngine), and sub-phase C (RBAC: authentication at
// handshake, authorization at both handshake and commit time) are all in - every connection gets
// its own SessionManager (matching sqlWireHostFactory's per-ConnectionContext SqlWireHost in the
// Kotlin reference). Still missing: committing a client-encoded transaction via TxCommit's
// transactionBytes (no Go wire codec for document.Transaction exists yet - only the session's
// server-side pending builder is supported), and the RBAC admin SQL surface (CREATE/DROP
// ROLE/USER, GRANT/REVOKE) - go/kdb/sql's parser doesn't parse those statements yet, so
// RegistryAuthStore's CRUD is Go-API-only for now, not reachable over SqlExec.
func ListenSqlWire(addr string, runtime *KdbServerRuntime) (*Listener, error) {
	return ListenSqlWireTLS(addr, runtime, nil)
}

// ListenSqlWireTLS is ListenSqlWire with TLS settings for a tcps:// addr - see
// core.TransportTlsSettings. Pass nil for plaintext (equivalent to ListenSqlWire).
func ListenSqlWireTLS(addr string, runtime *KdbServerRuntime, tlsSettings *core.TransportTlsSettings) (*Listener, error) {
	codec := wire.NewCodec(wire.EncodingJSON)
	opts := core.DefaultConnectOptions()
	opts.TLS = tlsSettings
	opts.MaxConnections = runtime.MaxConnections
	opts.WriteTimeoutMs = runtime.writeTimeoutMs()
	opts.Admitter = runtime.frameAdmitter(codec)
	transport := tcp.NewTransport(opts)
	ln, err := transport.ListenBound(addr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	l := &Listener{ln: ln, cancel: cancel, done: done}
	go func() {
		defer close(done)
		_ = transport.Serve(ctx, ln, func(conn stream.ConnectionHandle) {
			newSqlWireConnHandler(codec, runtime).run(conn)
		})
	}()
	return l, nil
}

// Listener is a running SQL-wire TCP listener; Close stops accepting and waits for the accept
// loop to exit.
type Listener struct {
	ln     net.Listener
	cancel context.CancelFunc
	done   chan struct{}
	// sessions, when set, makes Close also end the connections already accepted and wait for
	// their handlers - see ListenPeerSyncTLS. nil leaves them running, as the other listeners do.
	sessions *sessionSet
}

// Addr returns the bound local address (useful when the listen URI's port was 0).
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }

func (l *Listener) Close() error {
	l.cancel()
	<-l.done
	if l.sessions != nil {
		l.sessions.closeAndWait()
	}
	return nil
}

// sessionSet tracks the connections a listener has handed to handlers, so Close can end them and
// wait for the handlers to return.
type sessionSet struct {
	mu     sync.Mutex
	closed bool
	conns  map[stream.ConnectionHandle]struct{}
	wg     sync.WaitGroup
}

func newSessionSet() *sessionSet {
	return &sessionSet{conns: map[stream.ConnectionHandle]struct{}{}}
}

// serve runs handler on conn unless the set is already closed, in which case conn is closed
// unserved - the accept loop can hand over a connection after Close has begun.
func (s *sessionSet) serve(conn stream.ConnectionHandle, handler func(stream.ConnectionHandle)) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.wg.Done()
	}()
	handler(conn)
}

func (s *sessionSet) closeAndWait() {
	s.mu.Lock()
	s.closed = true
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// MaxInFlightFrames bounds how many frames one connection may have dispatched at once
// (kdb-spec-layer16 §12). Past it the reader stops pulling frames off the socket, so a client
// pipelining faster than the server can answer is paced by TCP backpressure rather than by an
// unbounded goroutine pile.
const MaxInFlightFrames = 64

// sqlWireConnHandler decodes and dispatches frames for one connection. Its SessionManager is
// scoped to this connection only, matching the Kotlin reference's per-ConnectionContext
// SqlWireHost.
//
// Frames are handled concurrently (§12, Component 74): each decoded frame after the handshake
// runs on its own goroutine, replies are serialized through sendMu, and frames that name a
// session are ordered per session by a FIFO ticket taken on the reader goroutine, so two
// SqlExecs on one session are still processed in the order they were sent. Sessionless frames (DocumentGet, Upsert, Search,
// TransactionReplay) run freely. Nothing is dispatched before the handshake reply is written:
// frames arriving before a successful handshake are answered inline, in order, with the
// existing "not authenticated" errors.
type sqlWireConnHandler struct {
	codec wire.Codec
	// negotiated, once a handshake has agreed wire features (binary frames, B4), is the codec
	// replies are encoded with; nil keeps them on codec. Incoming frames are decoded by codec
	// either way, since decoding goes by each frame's own encoding tag.
	negotiated atomic.Pointer[wire.DefaultCodec]
	// sqlAutoCommit is whether this connection's SQL_EXECs may ask for autocommit
	// (wire.SqlExecMessage.AutoCommit): the runtime's setting as the handshake found it.
	sqlAutoCommit atomic.Bool
	runtime       *KdbServerRuntime
	sessions      *SessionManager
	parser        sql.Parser

	// principal is set once, by a successful Handshake, and reused for every SessionBegin on
	// this connection - there is no per-connection ConnectionContext side channel to
	// re-authenticate against for TCP the way the Kotlin/WebSocket reference has (see
	// HandshakePayload's User/Password/Token doc comment), so credentials are supplied once,
	// at handshake time, for the life of the connection. Guarded by authMu: a repeated
	// Handshake frame is dispatched concurrently with everything else once the first succeeded.
	authMu        sync.RWMutex
	principal     auth.Principal
	authenticated bool
	// peerCert says which client certificate the connection's TLS handshake verified, for a
	// connection that can tell (tcps://, grpcs://); nil otherwise.
	peerCert auth.PeerCertificateSource
	// certID, certUser and certVersion record, for a connection whose certificate went through
	// a CertPolicy at the handshake, which certificate it was, which user the handshake settled
	// on, and the map version it was last checked against. When the policy's map is replaced
	// the connection is checked again (recheckCert) and cut off if the certificate is now denied
	// or no longer names that user. Guarded by authMu; certVersion nil means nothing to check.
	certID      auth.CertIdentity
	certUser    string
	certVersion *auth.CertMapVersion

	// sendMu serializes replies onto the connection.
	sendMu sync.Mutex
	// replies bounds the encoded reply bytes waiting on sendMu (B6): past its limit the reader
	// stops taking frames until they drain.
	replies *replyBudget
	// sessionMu guards sessionTails: per session, the completion channel of the most recently
	// enqueued frame naming it. Tickets are taken on the reader goroutine, in arrival order, so
	// two frames on one session run strictly in the order they were sent - a plain mutex would
	// let two already-spawned goroutines race for it.
	sessionMu    sync.Mutex
	sessionTails map[string]chan struct{}
	// attachReads are this connection's open attachment reads (attachments_wire.go).
	attachReads attachmentReads
}

func newSqlWireConnHandler(codec wire.Codec, runtime *KdbServerRuntime) *sqlWireConnHandler {
	return &sqlWireConnHandler{
		codec:        codec,
		runtime:      runtime,
		sessions:     NewSessionManager(runtime),
		parser:       sql.DefaultParser{},
		sessionTails: make(map[string]chan struct{}),
		replies:      newReplyBudget(runtime.MaxQueuedReplyBytes()),
	}
}

// principalSnapshot returns the connection's authenticated principal, if any.
func (h *sqlWireConnHandler) principalSnapshot() (auth.Principal, bool) {
	h.authMu.RLock()
	defer h.authMu.RUnlock()
	return h.principal, h.authenticated
}

func (h *sqlWireConnHandler) isAuthenticated() bool {
	_, ok := h.principalSnapshot()
	return ok
}

func (h *sqlWireConnHandler) run(conn FrameConn) {
	if src, ok := conn.(auth.PeerCertificateSource); ok {
		h.peerCert = src
	}
	// Every session on this connection dies with it. Without this, a client that dropped
	// mid-transaction left its document locks held forever (nothing else released them) and its
	// session in the manager's map for the process lifetime - the map only ever grew. Deferred
	// so it runs after the in-flight wait below: releasing a session's leases while a frame on
	// that session is still executing would let a stranger take the document mid-commit.
	defer h.closeAllSessions()
	inFlight := make(chan struct{}, MaxInFlightFrames)
	var wg sync.WaitGroup
	defer wg.Wait()
	workers := newFrameWorkers(MaxInFlightFrames)
	defer workers.close()
	for {
		// A replaced certificate map wakes an idle connection too: one whose certificate was
		// just denied is closed now, not at its next request.
		var superseded <-chan struct{}
		if v := h.certVersionSnapshot(); v != nil {
			superseded = v.Superseded()
		}
		var frame []byte
		select {
		case f, ok := <-conn.Incoming():
			if !ok {
				return
			}
			frame = f
		case <-superseded:
			if err := h.recheckCert(); err != nil {
				h.revoke(conn, nil, err)
				return
			}
			continue
		}
		message, err := h.codec.Decode(frame)
		if err != nil {
			continue
		}
		// And every request is checked against the map in force when it arrives, so no frame
		// read after a reload runs on a revoked certificate. The check is a pointer compare
		// unless the map changed.
		if err := h.recheckCert(); err != nil {
			h.revoke(conn, message, err)
			return
		}
		if !h.isAuthenticated() {
			// Before the handshake reply is written nothing runs concurrently: the handshake
			// itself, and any frame that jumped the gun, is handled inline and in order.
			h.dispatchAndSend(conn, message)
			continue
		}
		// The ticket is taken here, on the reader goroutine, so session order is arrival order.
		wait, done := h.sessionTicket(message)
		inFlight <- struct{}{}
		estimate := h.replies.reserve()
		wg.Add(1)
		workers.run(func() {
			defer wg.Done()
			defer func() { <-inFlight }()
			<-wait
			defer done()
			h.dispatchAndSendReserved(conn, message, estimate)
		})
		// Byte-based backpressure: with too many reply bytes already waiting to be written, take
		// no new frame until they drain. Frames stay in the transport's small incoming queue and
		// then in the socket, so a client pipelining faster than it reads is slowed by TCP
		// rather than buffered in server memory.
		h.replies.waitBelowLimit()
	}
}

func (h *sqlWireConnHandler) certVersionSnapshot() *auth.CertMapVersion {
	h.authMu.RLock()
	defer h.authMu.RUnlock()
	return h.certVersion
}

// recheckCert checks the connection's certificate again if the policy's map changed since it was
// last checked: nil while it may go on.
func (h *sqlWireConnHandler) recheckCert() error {
	policy := h.runtime.CertPolicy
	h.authMu.RLock()
	v, id, user := h.certVersion, h.certID, h.certUser
	h.authMu.RUnlock()
	if v == nil || policy == nil || policy.Current() == v {
		return nil
	}
	next, err := policy.Recheck(id, user)
	if err != nil {
		return err
	}
	h.authMu.Lock()
	if h.certVersion == v {
		h.certVersion = next
	}
	h.authMu.Unlock()
	return nil
}

// revoke ends a connection whose certificate a reloaded --cert-map no longer admits: message,
// the request that found it out (nil when the reload itself did), is answered UNAUTHORIZED, then
// the connection is closed. Frames already dispatched before the reload finish; nothing read
// after it runs.
func (h *sqlWireConnHandler) revoke(conn FrameConn, message wire.Message, cause error) {
	slog.Warn("kdb: closing connection: its client certificate is no longer admitted by --cert-map",
		"user", h.certUserSnapshot(), "err", cause)
	if message != nil {
		h.dispatchAndSendReply(conn, requestErrorReply(message, "unauthorized: "+cause.Error(), wire.ErrorCodeUnauthorized))
	}
	if c, ok := conn.(interface{ Close() error }); ok {
		_ = c.Close()
	}
}

func (h *sqlWireConnHandler) certUserSnapshot() string {
	h.authMu.RLock()
	defer h.authMu.RUnlock()
	return h.certUser
}

// dispatchAndSendReply writes an already-built reply under sendMu.
func (h *sqlWireConnHandler) dispatchAndSendReply(conn FrameConn, reply wire.Message) {
	frame, release, ok := encodeReplyOrError(h.replyCodec(), conn, reply)
	if !ok {
		return
	}
	h.sendMu.Lock()
	_ = conn.Send(frame)
	h.sendMu.Unlock()
	release()
}

// dispatchAndSend dispatches one decoded frame and writes its reply under sendMu.
//
// Two ways a request used to go unanswered are closed here. A reply that would not encode - one
// over the 16 MiB frame limit, which 10k rows of 2 KB reach - was dropped, leaving the client to
// wait out its own timeout; it is now answered with a typed error of the same reply type
// (RESOURCE_EXHAUSTED for size). And a handler panic on this path was not recovered at all
// (dispatchRecovering was only wired to handleFrame), so it took the process down.
func (h *sqlWireConnHandler) dispatchAndSend(conn FrameConn, message wire.Message) {
	h.dispatchAndSendReserved(conn, message, h.replies.reserve())
}

// dispatchAndSendReserved is dispatchAndSend for a frame already charged estimate reply bytes.
func (h *sqlWireConnHandler) dispatchAndSendReserved(conn FrameConn, message wire.Message, estimate int64) {
	reply := h.dispatchRecovering(message)
	if reply == nil {
		h.replies.settle(estimate, 0)
		return
	}
	frame, release, ok := encodeReplyOrError(h.replyCodec(), conn, reply)
	if !ok {
		h.replies.settle(estimate, 0)
		return
	}
	n := len(frame)
	h.replies.settle(estimate, n)
	h.sendMu.Lock()
	_ = conn.Send(frame)
	h.sendMu.Unlock()
	release()
	h.replies.release(n)
}

// sessionTicket enqueues message behind every earlier frame naming the same session: wait is
// closed once the previous frame on that session has finished, done must be called when this one
// has. A frame naming no session, or a read that uses none of its session's state
// (readsNoSessionState), gets an already-closed wait and a no-op done.
func (h *sqlWireConnHandler) sessionTicket(message wire.Message) (wait <-chan struct{}, done func()) {
	sessionID, ok := sessionIDOf(message)
	if !ok || sessionID == "" || h.readsNoSessionState(message) {
		return closedChan, func() {}
	}
	mine := make(chan struct{})
	h.sessionMu.Lock()
	prev, queued := h.sessionTails[sessionID]
	h.sessionTails[sessionID] = mine
	h.sessionMu.Unlock()
	if !queued {
		prev = closedChan
	}
	return prev, func() {
		close(mine)
		h.sessionMu.Lock()
		if h.sessionTails[sessionID] == mine {
			delete(h.sessionTails, sessionID)
		}
		h.sessionMu.Unlock()
	}
}

// readsNoSessionState reports whether message is a SELECT whose result does not depend on where
// it falls among its session's other frames, so it need not wait behind them. As with Cassandra's
// native-protocol stream ids, requests on one connection then run concurrently, and ordering is
// kept only where session state makes it matter.
//
// A SELECT reads one piece of session state: a SNAPSHOT session's read pin, which moves at every
// transaction boundary (KdbSession.ReadHead, crossReadHead). A READ_COMMITTED or
// READ_YOUR_WRITES session reads the live head and never its pending transaction, so the same
// SELECT gives the same answer whether or not the session's earlier frames have finished. Its
// consistency is fixed when the session opens. Without this, every query an app process sends on
// its one session ran one at a time: qtask, at 8 users, had 2 requests in flight across 4
// connections while the rest queued here.
//
// Everything else stays ordered: SNAPSHOT sessions, DML (buffered on the session), transaction
// control, and any statement that does not start with SELECT. An unknown session stays ordered
// too; handleSqlExec rejects it either way.
func (h *sqlWireConnHandler) readsNoSessionState(message wire.Message) bool {
	msg, ok := message.(wire.SqlExecMessage)
	if !ok || !isPlainSelect(msg.SQL) {
		return false
	}
	sess, ok := h.sessions.Get(msg.SessionID)
	return ok && sess.ReadConsistency != Snapshot
}

// isPlainSelect reports whether sql starts with the SELECT keyword. Deliberately literal: a
// statement it does not recognise is only ordered, never wrong.
func isPlainSelect(sql string) bool {
	s := strings.TrimLeft(sql, " \t\r\n")
	if len(s) < len("SELECT") || !strings.EqualFold(s[:len("SELECT")], "SELECT") {
		return false
	}
	if len(s) == len("SELECT") {
		return false
	}
	switch s[len("SELECT")] {
	case ' ', '\t', '\r', '\n', '(', '*':
		return true
	}
	return false
}

var closedChan = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// sessionIDOf names the session a frame is ordered by. Only frames whose semantics depend on
// session state are ordered: SqlExec (pending builder, read pin), TxCommit/TxRollback (the
// transaction boundary), and the lock verbs (the session's leases). Upsert carries an optional
// session id purely for the lease check and is sessionless for ordering purposes, as §12 says.
func sessionIDOf(message wire.Message) (string, bool) {
	switch msg := message.(type) {
	case wire.SqlExecMessage:
		return msg.SessionID, true
	case wire.TxCommitMessage:
		return msg.SessionID, true
	case wire.TxRollbackMessage:
		return msg.SessionID, true
	case wire.LockAcquireMessage:
		return msg.SessionID, true
	case wire.LockRenewMessage:
		return msg.SessionID, true
	case wire.LockReleaseMessage:
		return msg.SessionID, true
	case wire.AttachmentUploadMessage:
		// Chunks of one upload apply in the order they were sent, so a client may pipeline them.
		if msg.UploadID != "" {
			return "upload:" + msg.UploadID, true
		}
		return "", false
	case wire.AttachmentGetMessage:
		if msg.ReadID != "" {
			return "read:" + msg.ReadID, true
		}
		return "", false
	default:
		return "", false
	}
}

// closeAllSessions releases every lock and drops every session belonging to this connection.
// Safe to call more than once; a second call finds nothing left to do.
func (h *sqlWireConnHandler) closeAllSessions() {
	h.attachReads.closeAll()
	for _, sess := range h.sessions.All() {
		h.sessionRuntime(sess).DocumentLocks.ReleaseAll(sess.ID.Value)
		sess.ClearLeases()
		h.sessions.End(sess.ID.Value)
	}
}

// handleFrame decodes, dispatches, and encodes one frame synchronously - the in-process path
// tests and StreamHub use; the listener's connection loop goes through handleAndSend.
func (h *sqlWireConnHandler) handleFrame(frame []byte) ([]byte, error) {
	message, err := h.codec.Decode(frame)
	if err != nil {
		return nil, err
	}
	reply := h.dispatchRecovering(message)
	if reply == nil {
		return nil, nil
	}
	return h.replyCodec().Encode(reply)
}

// replyCodec is the codec this connection's replies are encoded with.
func (h *sqlWireConnHandler) replyCodec() wire.Codec {
	if c := h.negotiated.Load(); c != nil {
		return c
	}
	return h.codec
}

// dispatchRecovering is dispatch with a panic backstop: a panic costs one request, not the
// process, and the client gets a typed INTERNAL error rather than silence.
//
// This was added for a concrete bug, not as speculative hardening. `SELECT 1` used to panic the
// SQL parser (readIdentifier, reached for a projection that is a literal rather than an
// identifier), and with nothing recovering on this path the panic unwound out of the connection
// goroutine and took the whole server down - every other connection, every other namespace.
// Any client able to run a query could do it by accident, and a browser-reachable listener
// widens who "any client" is.
//
// That parser bug is now fixed at the source: readIdentifier returns an error, and
// handleSqlExec turns it into a clean sqlResultError the way it always intended to. This
// backstop stays anyway, because the property worth having is not "that one statement is safe"
// but "no single request can end the process" - which is the contract a Go network server is
// expected to honour, and the reason net/http recovers per request.
//
// Answering rather than dropping matters as much as not crashing. The finish-up plan's item
// 4.H records that a request the server declines to answer leaves the caller hanging until its
// own deadline - the failure mode where the client cannot tell a wedged server from a slow one.
func (h *sqlWireConnHandler) dispatchRecovering(message wire.Message) (reply wire.Message) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		// Log with the stack: a recovered panic that leaves no trace is a bug that never gets
		// found, and this backstop exists precisely because such a bug is already present.
		slog.Error("kdb: recovered panic while handling frame",
			"panic", fmt.Sprint(r),
			"message_type", message.Header().MessageType.String(),
			"stack", string(debug.Stack()),
		)
		reply = internalErrorReply(message)
	}()
	stats := h.runtime.Operations
	if stats == nil {
		return h.dispatch(message)
	}
	start := time.Now()
	reply = h.dispatch(message)
	stats.record(opKindOf(message), time.Since(start), replyFailed(reply),
		func() (string, string) { return slowDetail(message) })
	return reply
}

// internalErrorReply builds the response for a request whose handler panicked, preserving the
// correlation id so the client can match it to the call it is waiting on - without that, the
// reply is indistinguishable from an unrelated frame and the caller still hangs.
func internalErrorReply(message wire.Message) wire.Message {
	return requestErrorReply(message, "internal server error", wire.ErrorCodeInternal)
}

// requestErrorReply answers message with error msg in the reply type its client waits for.
func requestErrorReply(message wire.Message, msg string, errCode wire.ErrorCode) wire.Message {
	correlationID := message.Header().CorrelationID
	if m, ok := message.(wire.TxCommitMultiMessage); ok {
		// Its client waits for TX_COMMIT_MULTI_RESULT specifically; a SQL_RESULT would arrive as
		// an unexpected reply type instead of as the error it is.
		return multiCommitError(m, "", errors.New(msg))
	}
	if m, ok := message.(wire.DocumentGetBatchMessage); ok {
		return documentGetBatchError(m, errors.New(msg))
	}
	namespace, sessionID := "", ""
	switch m := message.(type) {
	case wire.SqlExecMessage:
		namespace, sessionID = m.Namespace, m.SessionID
	case wire.TxCommitMessage:
		namespace, sessionID = m.Namespace, m.SessionID
	case wire.UpsertMessage:
		namespace, sessionID = m.Namespace, m.SessionID
	case wire.DocumentGetMessage:
		namespace = m.Namespace
	}
	errMsg := msg
	code := errCode
	return wire.SqlResultMessage{
		H:         header(correlationID, wire.MsgSqlResult),
		Namespace: namespace,
		SessionID: sessionID,
		ReadOnly:  true,
		Error:     &errMsg,
		ErrorCode: &code,
	}
}

func (h *sqlWireConnHandler) dispatch(message wire.Message) wire.Message {
	switch msg := message.(type) {
	case wire.HandshakeMessage:
		return h.handleHandshake(msg)
	case wire.SessionBeginMessage:
		return h.handleSessionBegin(msg)
	case wire.SqlExecMessage:
		return h.handleSqlExec(msg)
	case wire.TxCommitMessage:
		return h.handleTxCommit(msg)
	case wire.TxRollbackMessage:
		return h.handleTxRollback(msg)
	case wire.DocumentGetMessage:
		return h.handleDocumentGet(msg)
	case wire.DocumentGetBatchMessage:
		return h.handleDocumentGetBatch(msg)
	case wire.UpsertMessage:
		return h.handleUpsert(msg)
	case wire.TransactionReplayMessage:
		return h.handleTransactionReplay(msg)
	case wire.LockAcquireMessage:
		return h.handleLockAcquire(msg)
	case wire.LockRenewMessage:
		return h.handleLockRenew(msg)
	case wire.LockReleaseMessage:
		return h.handleLockRelease(msg)
	case wire.SearchMessage:
		return h.handleSearch(msg)
	case wire.HistoryListMessage:
		return h.handleHistoryList(msg)
	case wire.RevertMessage:
		return h.handleRevert(msg)
	case wire.TxCommitMultiMessage:
		return h.handleTxCommitMulti(msg)
	case wire.AttachmentUploadMessage:
		return h.handleAttachmentUpload(msg)
	case wire.AttachmentGetMessage:
		return h.handleAttachmentGet(msg)
	case wire.AttachmentListMessage:
		return h.handleAttachmentList(msg)
	default:
		return nil
	}
}

func (h *sqlWireConnHandler) handleHandshake(msg wire.HandshakeMessage) wire.Message {
	if msg.Request.ClientMode != wire.ClientSQL {
		reason := "SQL_CLIENT mode required"
		return handshakeAck(msg, false, "", &reason)
	}
	creds := auth.Credentials{User: msg.Request.User, Password: msg.Request.Password, Token: msg.Request.Token}
	var cert *x509.Certificate
	if h.peerCert != nil {
		cert = h.peerCert.PeerCertificate()
	}
	// The map version is taken before authenticating: if a reload lands during the handshake,
	// the connection's first request finds the version stale and is checked again.
	var certVersion *auth.CertMapVersion
	if h.runtime.CertPolicy != nil && cert != nil {
		certVersion = h.runtime.CertPolicy.Current()
	}
	principal, err := auth.AuthenticateWithCert(context.Background(), h.runtime.AuthEngine.Authenticator(), h.runtime.CertPolicy, cert, creds)
	if err != nil {
		reason := err.Error()
		return handshakeAck(msg, false, "", &reason)
	}
	ns := defaultNamespaceFrom(msg.Request.Namespaces)
	if ns == "" {
		// A client with no single target namespace at handshake time (e.g. client.Connect,
		// which opens per-namespace sessions lazily) is authorized against the server's
		// default namespace - matching Kotlin's SqlWireHost.handleHandshake, and closing the
		// hole where the check ran against the namespace "" (which no real grant names).
		// Per-namespace authorization still happens at every SessionBegin.
		ns = h.runtime.Runtime.DefaultNamespace
	}
	if err := h.runtime.AuthEngine.Authorizer().Authorize(context.Background(), principal, auth.SessionBeginAction{Namespace: ns}); err != nil {
		reason := err.Error()
		return handshakeAck(msg, false, "", &reason)
	}
	head, err := h.runtime.Runtime.DAG.Head()
	if err != nil {
		reason := err.Error()
		return handshakeAck(msg, false, "", &reason)
	}
	ack := handshakeAck(msg, true, head.Hex(), nil)
	// Wire features are agreed only on an accepted handshake, and only with a codec that can
	// produce them. The ack itself is a JSON frame either way (a handshake has no binary form),
	// so a client reads it before it has switched anything.
	// Decided once per connection, so a feature this handshake acks stays true for as long as the
	// client relies on it.
	h.sqlAutoCommit.Store(h.runtime.SqlAutoCommit())
	if dc, ok := h.codec.(*wire.DefaultCodec); ok {
		features := wire.NegotiateWireFeatures(msg.Request.WireFeatures)
		if !h.sqlAutoCommit.Load() {
			features = slices.DeleteFunc(features, func(f string) bool { return f == wire.WireFeatureSqlAutoCommit })
		}
		if len(features) > 0 {
			ack.Response.WireFeatures = features
			h.negotiated.Store(dc.WithWireFeatures(features))
		}
	}
	h.authMu.Lock()
	h.principal = principal
	h.authenticated = true
	if certVersion != nil {
		h.certID, h.certUser, h.certVersion = auth.CertIdentityOf(cert), principal.ID, certVersion
	}
	h.authMu.Unlock()
	return ack
}

// sessionBeginError is a rejected SessionBeginAck (empty SessionID) carrying an explicit error
// string - Phase 2.7's explicit auth-failure frame, mirroring Kotlin's sessionBeginAuthError.
func sessionBeginError(msg wire.SessionBeginMessage, errText string) wire.SessionBeginAckMessage {
	return wire.SessionBeginAckMessage{
		H:               header(msg.H.CorrelationID, wire.MsgSessionBeginAck),
		Namespace:       msg.Namespace,
		SessionID:       "",
		HeadHex:         "",
		ReadConsistency: msg.ReadConsistency,
		Error:           &errText,
	}
}

func defaultNamespaceFrom(namespaces []string) string {
	if len(namespaces) > 0 {
		return namespaces[0]
	}
	return ""
}

func handshakeAck(msg wire.HandshakeMessage, accepted bool, headHex string, rejectionReason *string) wire.HandshakeAckMessage {
	remoteHeads := map[string]string{}
	if accepted {
		ns := defaultNamespaceFrom(msg.Request.Namespaces)
		remoteHeads[ns] = headHex
	}
	return wire.HandshakeAckMessage{
		H: wire.Header{
			MessageType:     wire.MsgHandshake,
			ProtocolVersion: wire.KdbWireProtocolVersion,
			CorrelationID:   msg.H.CorrelationID,
		},
		Response: wire.HandshakeAckPayload{
			Accepted:           accepted,
			NegotiatedEncoding: wire.EncodingJSON,
			ProtocolVersion:    wire.KdbWireProtocolVersion,
			RemoteHeads:        remoteHeads,
			RejectionReason:    rejectionReason,
			ServerVersion:      version.Get().Version,
		},
	}
}

func (h *sqlWireConnHandler) handleSessionBegin(msg wire.SessionBeginMessage) wire.Message {
	principal, authenticated := h.principalSnapshot()
	if !authenticated {
		return sessionBeginError(msg, "not authenticated: handshake required before session begin")
	}
	// The session is bound to the runtime serving the namespace it names (with a NamespaceSet;
	// without one, every session is on this listener's runtime, as before), and everything the
	// session later does - SQL, commit, rollback, leases - happens there.
	rt, err := h.runtimeForWrite(msg.Namespace)
	if err != nil {
		return sessionBeginError(msg, err.Error())
	}
	if err := rt.AuthEngine.Authorizer().Authorize(context.Background(), principal, auth.SessionBeginAction{Namespace: msg.Namespace}); err != nil {
		return sessionBeginError(msg, err.Error())
	}
	sessionID := ""
	if msg.SessionID != nil {
		sessionID = *msg.SessionID
	}
	baseVersionHex := ""
	if msg.BaseVersionHex != nil {
		baseVersionHex = *msg.BaseVersionHex
	}
	sess, err := h.sessions.BeginOn(rt, msg.Namespace, parseReadConsistency(msg.ReadConsistency), baseVersionHex, sessionID, principal)
	if err != nil {
		return wire.SessionBeginAckMessage{
			H:               header(msg.H.CorrelationID, wire.MsgSessionBeginAck),
			Namespace:       msg.Namespace,
			SessionID:       "",
			HeadHex:         "",
			ReadConsistency: msg.ReadConsistency,
		}
	}
	return wire.SessionBeginAckMessage{
		H:               header(msg.H.CorrelationID, wire.MsgSessionBeginAck),
		Namespace:       msg.Namespace,
		SessionID:       sess.ID.Value,
		HeadHex:         sess.BaseVersion().Hex(),
		ReadConsistency: sess.ReadConsistency.String(),
	}
}

// handleSqlExec runs SELECT immediately (read-only, at the session's read head), applies DDL
// (CREATE TABLE, CREATE/DROP INDEX) immediately, and turns DML - INSERT, UPDATE, DELETE, and any
// statement kind that is neither a SELECT nor DDL - into document ops on the session's pending
// transaction builder. In autocommit, the mode a session starts in, that transaction is committed
// before the reply (autoCommit). Inside BEGIN, or in SET AUTOCOMMIT = OFF, the writes stay
// buffered: persisted by TxCommit or SQL COMMIT and discarded by TxRollback or SQL ROLLBACK
// (execTransactionControl). With a NamespaceSet, a statement whose table names another namespace
// runs there, and the commit spans every namespace the transaction touched - see
// sql_cross_namespace.go.
func (h *sqlWireConnHandler) handleSqlExec(msg wire.SqlExecMessage) wire.Message {
	if hook := h.runtime.beforeSqlExecHook(); hook != nil {
		hook(msg)
	}
	sess, ok := h.sessions.Get(msg.SessionID)
	if !ok {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, "unknown session: "+msg.SessionID)
	}
	stmt, err := h.parser.Parse(strings.TrimSpace(msg.SQL))
	if err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err.Error())
	}
	if sql.IsTransactionControl(stmt) {
		return h.execTransactionControl(msg, sess, stmt)
	}
	// ReadOnly must be false for anything that isn't actually a read - a read-only principal
	// must be able neither to buffer writes (DML) nor to rewrite the namespace's schema (DDL,
	// kdb-finish-up-plan.md's 1-G6).
	isSelect, isDDL := classifyStatement(stmt)
	// The namespace the statement's table names, which is the session's own unless a
	// NamespaceSet routes it elsewhere (sql_cross_namespace.go). Authorized there, by that
	// namespace's engine: the grant that matters is the one on the data being touched.
	target, err := h.statementTarget(sess, stmt, !isSelect)
	if err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	actionNS := msg.Namespace
	if !target.own {
		actionNS = target.ns
	}
	action := auth.SqlExecAction{Namespace: actionNS, ReadOnly: isSelect}
	if err := target.rt.AuthEngine.Authorizer().Authorize(context.Background(), sess.Principal, action); err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, (&AuthorizationError{Cause: err}).Error())
	}
	params, err := decodeParametersJSON(msg.ParametersJSON)
	if err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, "invalid parameters: "+err.Error())
	}
	if isSelect || isDDL {
		return h.execRead(msg, sess, target, params, stmt)
	}
	if upd, ok := sql.ImmediateUpdate(stmt); ok {
		return h.execImmediate(msg, sess, target, params, "UPDATE with ORDER BY, LIMIT or RETURNING",
			func(rt *KdbServerRuntime, qctx sql.QueryContext, check func(sql.DMLResult) error) (immediateOutcome, error) {
				out, err := rt.ExecImmediateUpdate(upd, qctx, sess.Principal, sess.ID.Value, check)
				return immediateOutcome{out.DML, out.Commit, out.Committed, out.Head}, err
			})
	}
	if ins, ok := sql.ImmediateInsert(stmt); ok {
		return h.execImmediate(msg, sess, target, params, "INSERT with ON CONFLICT or RETURNING",
			func(rt *KdbServerRuntime, qctx sql.QueryContext, check func(sql.DMLResult) error) (immediateOutcome, error) {
				out, err := rt.ExecImmediateInsert(ins, qctx, sess.Principal, sess.ID.Value, check)
				return immediateOutcome{out.DML, out.Commit, out.Committed, out.Head}, err
			})
	}
	reply := h.execDML(msg, sess, target, params)
	// Asked for by the request, or the session's mode (autocommit unless SET AUTOCOMMIT = OFF)
	// outside a transaction it opened with BEGIN.
	wanted := msg.AutoCommit || (!sess.manual.Load() && !sess.explicitTx.Load())
	if wanted && h.sqlAutoCommit.Load() {
		return h.autoCommit(msg, sess, reply)
	}
	return reply
}

// autoCommit finishes a DML statement on a session in autocommit mode outside a transaction, or
// one sent with SqlExecMessage.AutoCommit: buffered is execDML's
// reply, and the session's transaction - this statement, and anything the session had already
// buffered, exactly what the TX_COMMIT the client would otherwise send next commits - is
// committed before replying. One round trip instead of two, and nothing for another request on
// the session to land between: frames naming one session are dispatched in order
// (sessionTicket), so the statement and its commit are one step to every other request.
//
// The reply is the statement's own - its row count and generated ids - with the commit in
// ResolvedCommitHex and ReadOnly set, as an immediate statement's is, because nothing is left
// for the client to commit. A statement that failed commits nothing. A commit that failed
// (a conflict, a lease someone else holds) is returned as TX_COMMIT would return it, and the
// statement's writes are dropped rather than left pending for a later statement to commit by
// accident: the client was told this one did not happen.
func (h *sqlWireConnHandler) autoCommit(msg wire.SqlExecMessage, sess *KdbSession, buffered wire.Message) wire.Message {
	res, ok := buffered.(wire.SqlResultMessage)
	if !ok || res.Error != nil {
		return buffered
	}
	committed := h.commitSession(msg.H.CorrelationID, msg.Namespace, sess, nil, nil)
	if c, ok := committed.(wire.SqlResultMessage); ok && c.Error == nil {
		res.ResolvedCommitHex = c.ResolvedCommitHex
		res.ReadOnly = true
		return res
	}
	if sess.hasPendingWrites() {
		// Refused before the commit ran, which is the one case commitSession leaves the
		// transaction buffered. Leases the client took explicitly stay its own.
		h.sessions.ClearPending(sess)
		sess.clearCross()
	}
	return committed
}

// immediateOutcome is what an immediate statement did, for its reply.
type immediateOutcome struct {
	DML       sql.DMLResult
	Commit    document.Commit
	Committed bool
	Head      codec.Hash
}

// execImmediate runs an immediate statement - an UPDATE with ORDER BY, LIMIT or RETURNING (a
// queue claim), or an INSERT with ON CONFLICT or RETURNING (an upsert) - as its own statement:
// decided, written and committed in one step under the write gate
// (KdbServerRuntime.ExecImmediateUpdate, ExecImmediateInsert), not buffered on the session. The
// reply carries the RETURNING rows and the commit, and is ReadOnly like a DDL statement's,
// because there is nothing left for the client to commit: a client that auto-commits after a
// write (Exec) must not send a TX_COMMIT for it. what names the statement kind in refusals.
func (h *sqlWireConnHandler) execImmediate(msg wire.SqlExecMessage, sess *KdbSession, target sqlTarget, params []sql.Parameter, what string,
	run func(rt *KdbServerRuntime, qctx sql.QueryContext, check func(sql.DMLResult) error) (immediateOutcome, error)) wire.Message {
	if !target.own {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
			what+" runs only on the session's own namespace")
	}
	if sess.hasPendingWrites() {
		// It commits on its own, and it cannot take the open transaction's writes with it.
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
			what+" commits on its own; COMMIT or ROLLBACK the open transaction first")
	}
	rt := target.rt
	qctx := sql.QueryContext{
		NamespaceID: sess.NamespaceID,
		Schema:      rt.Schema(),
		Parameters:  params,
		MaxRows:     rt.MaxResultRows(),
		RowBudget:   int(rt.admission.ScanRowBudget()),
	}
	// Refused before it commits, not after: a claim whose reply cannot be sent must not take
	// the documents.
	check := func(res sql.DMLResult) error {
		if max := rt.MaxResultRows(); max > 0 && len(res.Rows) > max {
			return &sql.ResultRowLimitError{Limit: max}
		}
		rows, _ := rowsToStrings(res.Rows)
		if fit, _ := boundResultRows(rows, rt.MaxResultBytes()); fit < len(rows) {
			total := 0
			for _, row := range rows {
				total += rowEncodedBytes(row)
			}
			return &ReplyTooLargeError{Bytes: total, Limit: rt.MaxResultBytes(), What: "result",
				Remedy: "add a LIMIT or return fewer columns"}
		}
		return nil
	}
	out, err := run(rt, qctx, check)
	if err != nil {
		var conflictErr *ConflictError
		if asError(err, &conflictErr) {
			return conflictReport(msg.H.CorrelationID, msg.Namespace, conflictErr)
		}
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	if out.Committed {
		// As after any commit of this session's: the next transaction anchors on - and a
		// SNAPSHOT session reads at - the commit just made.
		sess.startTransactionAt(out.Commit.Hash)
	}
	rows, kinds := rowsToStrings(out.DML.Rows)
	return wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		SessionID:         msg.SessionID,
		Columns:           columnNames(out.DML.Columns),
		Rows:              rows,
		CellKinds:         kinds,
		RowsAffected:      out.DML.RowsAffected,
		ResolvedCommitHex: out.Head.Hex(),
		ReadOnly:          true,
		GeneratedIDs:      out.DML.GeneratedIDs,
	}
}

// classifyStatement sorts a parsed statement into the three paths handleSqlExec has: a SELECT
// (read), DDL (applied immediately through Engine.Execute), or - everything else - DML buffered
// on the session. Unknown statement kinds are DML on purpose: a new mutating statement added to
// package sql then works over the wire without this switch having to learn its name, and the
// worst case for a new read-like kind is a "not a DML statement" error rather than a write
// slipping through as a read.
func classifyStatement(stmt sql.Statement) (isSelect, isDDL bool) {
	switch stmt.(type) {
	case sql.StmtSelect:
		return true, false
	case sql.StmtCreateTable, sql.StmtCreateIndex, sql.StmtDropIndex:
		return false, true
	default:
		return false, false
	}
}

// readAcquireTimeout bounds how long a read waits for grant capacity before being told Busy.
// Short on purpose: a read queued behind a full grant table is a read the client is still
// synchronously waiting on, and a fast typed Busy beats a slow success at the tail.
const readAcquireTimeout = 2 * time.Second

func (h *sqlWireConnHandler) execRead(msg wire.SqlExecMessage, sess *KdbSession, target sqlTarget, params []sql.Parameter, stmt sql.Statement) wire.Message {
	// A SNAPSHOT session reads at the pin its current transaction started from;
	// READ_COMMITTED/READ_YOUR_WRITES follow the live head. See KdbSession.ReadHead for the
	// two bugs this has had - a pin that was computed and never read, then a pin that was read
	// but never advanced.
	rt, namespaceID := target.rt, sess.NamespaceID
	var resolved codec.Hash
	var err error
	if target.own {
		resolved, err = sess.ReadHead(target.rt.Runtime.DAG.Head)
	} else {
		namespaceID = target.ns
		resolved, err = sess.crossReadHead(target)
	}
	if err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err.Error())
	}
	head := &resolved

	// A paged SELECT resumes at the commit its first page read, so every page is one snapshot; a
	// first page reads at the session's head as usual and mints the token that pins it.
	var page *sql.PageRequest
	if msg.PageSize > 0 || msg.Continuation != "" {
		page = &sql.PageRequest{Size: msg.PageSize}
		if msg.Continuation != "" {
			commit, offset, after, err := decodePageToken(msg.Continuation, msg.SQL, msg.ParametersJSON)
			if err != nil {
				return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err.Error())
			}
			if !rt.dag.HasCommit(commit) {
				return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
					"continuation expired: the commit the first page read at is no longer held; restart the query")
			}
			resolved, page.Offset, page.After = commit, offset, after
			page.OffsetOnly = after == nil
		}
	}

	// A SELECT reserves the memory it is expected to materialize before it runs - sized from
	// the namespace's O(1) cardinality at the read head, the observed document sizes, and the
	// query's shape, not from the SQL string's length, which predicts nothing (kdb-spec-layer13
	// Component 48 §5.2's "hard case"). Non-SELECT statements reaching this path (CREATE TABLE)
	// materialize nothing worth reserving for.
	var (
		scanIn   ScanEstimateInput
		estimate int64
		grant    *Grant
	)
	adm := rt.admission
	if sel, ok := stmt.(sql.StmtSelect); ok && adm != nil {
		scanIn = ScanEstimateInput{
			Namespace: namespaceID,
			Shape:     sql.ShapeOfSelect(sel.Query),
			TreeSize:  rt.treeSizeAt(*head),
			MaxRows:   rt.MaxResultRows(),
			RowBudget: int(adm.ScanRowBudget()),
		}
		if page != nil {
			scanIn.PageSize = page.Size
		}
		if est, ok := rt.SQLEngine().(sql.CandidateEstimator); ok {
			scanIn.Candidates = est.EstimateCandidates(sel.Query, sql.QueryContext{
				NamespaceID: namespaceID, Schema: rt.Schema(), AtCommit: head, Parameters: params,
			})
			scanIn.CandidatesKnown = scanIn.Candidates >= 0
		}
		estimate = adm.Costs().EstimateScan(scanIn)
		grantBytes := estimate
		if max := adm.MaxQueryBytes(); max > 0 && grantBytes > max {
			grantBytes = max
		}
		actx, cancel := context.WithTimeout(context.Background(), readAcquireTimeout)
		g, err := adm.AcquireBytes(actx, ClassScan, grantBytes)
		cancel()
		if err != nil {
			return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
		}
		grant = g
		defer grant.Release()
	}

	stats := &sql.ExecStats{}
	ctx := sql.QueryContext{
		NamespaceID: namespaceID,
		Schema:      rt.Schema(),
		AtCommit:    head,
		Parameters:  params,
		MaxRows:     rt.MaxResultRows(),
		// Bounds rows *examined*, and shrinks automatically as memory pressure rises - a scan
		// that reads the whole namespace to return nothing is otherwise unbounded work no
		// admission decision can see coming (kdb-spec-layer13 §2.8).
		RowBudget: int(rt.admission.ScanRowBudget()),
		Stats:     stats,
		Page:      page,
		// What the query really holds is charged as it runs, and stops it at the most one query
		// may hold - the grant above is an estimate and may be capped (Admission.MaxQueryBytes).
		RetainedLimit: rt.admission.MaxQueryBytes(),
	}
	result, err := rt.SQLEngine().Execute(msg.SQL, ctx)
	if err != nil {
		// Classified, not a bare string: a scan aborted for exceeding its row budget has to reach
		// the client as RESOURCE_EXHAUSTED, or the one signal telling them to narrow the query
		// is lost in prose.
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	if result.AppliedSchema != nil {
		// Checked, not blind: a schema that turns a field unique must be rejected outright when
		// the data already there violates it, rather than applied and left permanently at odds
		// with its own namespace.
		if err := rt.Meta.Local(func() error {
			previous := rt.Schema()
			if err := rt.SetSchemaChecked(*result.AppliedSchema); err != nil {
				return err
			}
			// Recorded, or undone: a schema applied but not recorded would neither survive a
			// restart nor replicate, and the next reconciliation would revert it.
			if err := rt.Meta.RecordSchema(rt.Runtime.DefaultNamespace, *result.AppliedSchema); err != nil {
				rt.SetSchema(previous)
				return err
			}
			return nil
		}); err != nil {
			return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
		}
	}
	rows, kinds := rowsToStrings(result.Rows)
	// Bound the reply by bytes as well as rows (B1). MaxResultRows alone let 10k rows of 2 KB
	// through to the encoder, which refused the 20 MB frame - and the client heard nothing. A
	// paged request ends its page early instead, and the continuation picks up from the first
	// row that did not fit; an unpaged one is told how to ask for less.
	if fit, _ := boundResultRows(rows, rt.MaxResultBytes()); fit < len(rows) {
		if page == nil || fit == 0 {
			total := 0
			for _, row := range rows {
				total += rowEncodedBytes(row)
			}
			remedy := "page it (pageSize), add a LIMIT, or select fewer columns"
			if page != nil {
				remedy = "a single row exceeds the limit; select fewer columns"
			}
			return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
				&ReplyTooLargeError{Bytes: total, Limit: rt.MaxResultBytes(), What: "result", Remedy: remedy})
		}
		cells := 0
		for _, row := range rows[:fit] {
			cells += len(row)
		}
		rows, kinds = rows[:fit], kinds[:cells]
		result.More = true
	}
	if grant != nil {
		// Feed back what the query really cost: the executor's exactly-attributed retained
		// bytes plus the wire copy built above. This is the P2 loop ("cost is estimated, then
		// measured") running on real numbers instead of a process-wide allocation counter.
		actual := stats.RetainedBytes + stringsBytes(rows)
		adm.Costs().ObserveScanActual(scanIn, estimate, actual)
		if stats.DocsRead > 0 {
			adm.Costs().ObserveDocSize(namespaceID, int(stats.DocBytesRead/int64(stats.DocsRead)))
		}
	}
	reply := wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		SessionID:         msg.SessionID,
		Columns:           columnNames(result.Columns),
		Rows:              rows,
		CellKinds:         kinds,
		RowsAffected:      result.RowsAffected,
		ResolvedCommitHex: head.Hex(),
		ReadOnly:          true,
		GeneratedIDs:      result.GeneratedIDs,
	}
	if page != nil && result.More {
		// A keyset page continues after the last row this reply carries - not the last the
		// executor produced, which the byte cap above may have cut.
		var after *codec.UUID
		if len(rows) > 0 && len(result.RowDocIDs) >= len(rows) {
			last := result.RowDocIDs[len(rows)-1]
			after = &last
		}
		reply.ContinuationToken = encodePageToken(*head, page.Offset+len(rows), after, msg.SQL, msg.ParametersJSON)
	}
	return reply
}

// stringsBytes sizes the wire row copy: cell content plus per-string header overhead.
func stringsBytes(rows [][]string) int64 {
	total := int64(0)
	for _, row := range rows {
		for _, cell := range row {
			total += int64(len(cell)) + 16
		}
	}
	return total
}

// execDML resolves a mutating statement into document ops (INSERT mints or derives ids; UPDATE
// and DELETE scan for their targets at the session's read head) and buffers them on the
// session's pending transaction.
func (h *sqlWireConnHandler) execDML(msg wire.SqlExecMessage, sess *KdbSession, target sqlTarget, params []sql.Parameter) wire.Message {
	rt, namespaceID := target.rt, sess.NamespaceID
	var readHead codec.Hash
	var err error
	if target.own {
		readHead, err = sess.ReadHead(target.rt.Runtime.DAG.Head)
	} else {
		namespaceID = target.ns
		readHead, err = sess.crossReadHead(target)
	}
	if err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err.Error())
	}
	ctx := sql.QueryContext{
		AtCommit:    &readHead,
		NamespaceID: namespaceID,
		Schema:      rt.Schema(),
		Parameters:  params,
		// UPDATE/DELETE resolve their target rows by scanning too, so the same bound applies -
		// an unbounded DML predicate is unbounded work for exactly the same reason a SELECT's is.
		RowBudget: int(rt.admission.ScanRowBudget()),
	}
	dmlResult, err := rt.SQLEngine().ExecuteDML(msg.SQL, ctx)
	if err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	var builder *transaction.Builder
	if target.own {
		builder = h.sessions.PendingBuilder(sess)
	} else if builder, err = sess.crossBuilder(target); err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	for _, op := range dmlResult.Operations {
		switch o := op.(type) {
		case document.WriteOp:
			builder.Write(o.DocID, o.Patch)
		case document.DeleteOp:
			builder.Delete(o.DocID)
		case document.AttachmentPutOp, document.AttachmentDeleteOp:
			builder.Append(o)
		}
	}
	return wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		SessionID:         msg.SessionID,
		RowsAffected:      dmlResult.RowsAffected,
		ResolvedCommitHex: builder.BaseVersion.Hex(),
		ReadOnly:          false,
		GeneratedIDs:      dmlResult.GeneratedIDs,
	}
}

// handleTxCommit commits the session's buffered pending transaction - see commitSession.
func (h *sqlWireConnHandler) handleTxCommit(msg wire.TxCommitMessage) wire.Message {
	sess, ok := h.sessions.Get(msg.SessionID)
	if !ok {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID, "unknown session: "+msg.SessionID)
	}
	return h.commitSession(msg.H.CorrelationID, msg.Namespace, sess, msg.TransactionBytes, msg.OpValues)
}

// commitSession commits the session's current transaction: TX_COMMIT, and SQL COMMIT.
//
// encoded, when non-empty, is a client-built transaction for the session's own namespace (the Go
// client SDK's path: PutJSON/Commit build one directly with wire.EncodeTransaction, since it is the
// only way to write at a caller-chosen document id). It takes priority over the session's pending
// builder, matching the Kotlin reference's commitEncodedTransaction.
//
// When the transaction also buffered writes in other namespaces (SQL naming another namespace's
// table), every namespace commits together or none does, through NamespaceSet.CommitAcross.
func (h *sqlWireConnHandler) commitSession(correlationID int, namespace string, sess *KdbSession, encoded []byte, opValues []wire.TxOpValue) wire.Message {
	// Whatever BEGIN opened ends here, unless the commit was refused before it ran and the
	// transaction is still there to retry or roll back.
	defer func() {
		if !sess.hasPendingWrites() {
			sess.explicitTx.Store(false)
		}
	}()
	srv := h.sessionRuntime(sess)
	var tx *document.Transaction
	if len(encoded) > 0 {
		decoded, err := wire.DecodeTransaction(encoded)
		if err != nil {
			return sqlResultError(correlationID, namespace, sess.ID.Value, "invalid transactionBytes: "+err.Error())
		}
		if err := applyOpValues(&decoded, opValues); err != nil {
			return sqlResultError(correlationID, namespace, sess.ID.Value, "invalid op values: "+err.Error())
		}
		tx = &decoded
	} else if sess.Pending != nil {
		built, err := sess.Pending.Build(codec.Timestamp{})
		if err != nil {
			return sqlResultError(correlationID, namespace, sess.ID.Value, err.Error())
		}
		tx = &built
	}
	others := sess.pendingCross()
	if tx == nil && len(others) == 0 {
		return sqlResultError(correlationID, namespace, sess.ID.Value, "no pending transaction to commit")
	}
	if tx != nil {
		// Any lease this session took explicitly must still be current before the commit runs.
		// Acquiring below would happily re-grant a document whose lease had lapsed and been
		// picked up by nobody - under a brand-new fence token - which would let a writer that had
		// already lost its claim land the write anyway. Checking the fences first is what closes
		// that.
		held := sess.LeasesFor(transaction.DocumentIDsIn(tx.Operations))
		if err := srv.DocumentLocks.ValidateFences(held); err != nil {
			return sqlResultErrorClassified(correlationID, namespace, sess.ID.Value, err)
		}
	}
	if len(others) > 0 {
		return h.commitSessionAcross(correlationID, namespace, sess, tx, others)
	}
	// Refuse only what someone else is actually holding. The commit does not take locks of its
	// own: writes into a runtime are already serialized by the write gate, and taking fail-fast
	// locks on top of that meant a writer waiting its turn in the gate refused every other
	// writer to the same document instead of letting them queue behind it.
	if err := srv.DocumentLocks.AssertUnheldByOthers(sess.NamespaceID, sess.ID.Value, *tx); err != nil {
		return sqlResultErrorClassified(correlationID, namespace, sess.ID.Value, err)
	}
	commit, err := srv.Commit(sess.NamespaceID, *tx, sess.ID.Value, sess.Principal)
	h.sessions.ClearPending(sess)
	if err != nil {
		var conflictErr *ConflictError
		if asError(err, &conflictErr) {
			return conflictReport(correlationID, namespace, conflictErr)
		}
		return sqlResultErrorClassified(correlationID, namespace, sess.ID.Value, err)
	}
	// The transaction is over: the next one anchors on - and, for a SNAPSHOT session, reads at -
	// the commit just produced. Without re-pinning here a SNAPSHOT session kept reading at the
	// version it opened with and could not see its own committed writes.
	sess.startTransactionAt(commit.Hash)
	return wire.SqlResultMessage{
		H:                 header(correlationID, wire.MsgSqlResult),
		Namespace:         namespace,
		SessionID:         sess.ID.Value,
		RowsAffected:      len(tx.Operations),
		ResolvedCommitHex: commit.Hash.Hex(),
		ReadOnly:          false,
	}
}

// commitSessionAcross commits a transaction that wrote to namespaces besides the session's own.
// own is the session's own namespace's share, nil when the transaction wrote nothing there.
func (h *sqlWireConnHandler) commitSessionAcross(correlationID int, namespace string, sess *KdbSession, own *document.Transaction, others []string) wire.Message {
	srv := h.sessionRuntime(sess)
	ownNS := srv.Runtime.DefaultNamespace
	var parts []NamespaceTransaction
	rows := 0
	if own != nil {
		parts = append(parts, NamespaceTransaction{Namespace: ownNS, Tx: *own, SessionID: sess.ID.Value})
		rows += len(own.Operations)
	}
	sess.crossMu.Lock()
	for _, ns := range others {
		built, err := sess.cross[ns].builder.Build(codec.Timestamp{})
		if err != nil {
			sess.crossMu.Unlock()
			return sqlResultError(correlationID, namespace, sess.ID.Value, err.Error())
		}
		parts = append(parts, NamespaceTransaction{Namespace: ns, Tx: built, SessionID: sess.ID.Value})
		rows += len(built.Operations)
	}
	sess.crossMu.Unlock()

	result, err := srv.namespaceSet().CommitAcross(parts, sess.Principal)
	h.sessions.ClearPending(sess)
	if err != nil {
		// The transaction is over either way, in every namespace it touched.
		sess.clearCross()
		var conflictErr *ConflictError
		if asError(err, &conflictErr) {
			// The report names the namespace that refused, which need not be the session's.
			failedNS := namespace
			var cne *CrossNamespaceError
			if asError(err, &cne) {
				failedNS = cne.Namespace
			}
			return conflictReport(correlationID, failedNS, conflictErr)
		}
		return sqlResultErrorClassified(correlationID, namespace, sess.ID.Value, err)
	}
	next, wrote := result.Commit(ownNS)
	resolved := next.Hash
	if !wrote {
		head, herr := srv.Runtime.DAG.Head()
		if herr != nil {
			return sqlResultErrorClassified(correlationID, namespace, sess.ID.Value, herr)
		}
		resolved = head
	}
	sess.startTransactionAt(resolved)
	return wire.SqlResultMessage{
		H:                 header(correlationID, wire.MsgSqlResult),
		Namespace:         namespace,
		SessionID:         sess.ID.Value,
		RowsAffected:      rows,
		ResolvedCommitHex: resolved.Hex(),
		ReadOnly:          false,
	}
}

func (h *sqlWireConnHandler) handleTxRollback(msg wire.TxRollbackMessage) wire.Message {
	return h.rollbackSession(msg.H.CorrelationID, msg.Namespace, msg.SessionID)
}

// rollbackSession abandons the session's current transaction in every namespace it touched:
// TX_ROLLBACK, and SQL ROLLBACK.
func (h *sqlWireConnHandler) rollbackSession(correlationID int, namespace, sessionID string) wire.Message {
	sess, ok := h.sessions.Get(sessionID)
	srv := h.sessionRuntime(sess)
	head, headErr := srv.Runtime.DAG.Head()
	headHex := ""
	if headErr == nil {
		headHex = head.Hex()
	}
	if !ok {
		return wire.SqlResultMessage{
			H:                 header(correlationID, wire.MsgSqlResult),
			Namespace:         namespace,
			SessionID:         sessionID,
			ResolvedCommitHex: headHex,
			ReadOnly:          false,
		}
	}
	// Rollback abandons this session's write state wholesale, explicitly-held leases included -
	// a client that rolled back is done with the work those leases were protecting. Clearing the
	// session's own tracking keeps its view from outliving the manager's.
	srv.DocumentLocks.ReleaseAll(sess.ID.Value)
	sess.ClearLeases()
	h.sessions.ClearPending(sess)
	sess.clearCross()
	sess.explicitTx.Store(false)
	// Rollback ends the transaction too, so the next one starts from the current head rather
	// than from the abandoned transaction's snapshot.
	if headErr == nil {
		sess.startTransactionAt(head)
	}
	return wire.SqlResultMessage{
		H:                 header(correlationID, wire.MsgSqlResult),
		Namespace:         namespace,
		SessionID:         sessionID,
		ResolvedCommitHex: headHex,
		ReadOnly:          false,
	}
}

// execTransactionControl runs BEGIN, COMMIT, ROLLBACK and SET AUTOCOMMIT sent as SQL text.
//
// The wire session has always had an implicit transaction - DML buffers until TX_COMMIT - so
// COMMIT and ROLLBACK are exactly TX_COMMIT and TX_ROLLBACK. BEGIN starts the next transaction
// fresh at the current head (re-pinning a SNAPSHOT session's reads), and for a SNAPSHOT session
// on a runtime with a NamespaceSet, takes one consistent snapshot of every namespace, so a
// transaction that reads several of them sees them all as of one instant.
func (h *sqlWireConnHandler) execTransactionControl(msg wire.SqlExecMessage, sess *KdbSession, stmt sql.Statement) wire.Message {
	srv := h.sessionRuntime(sess)
	switch s := stmt.(type) {
	case sql.StmtCommit:
		return h.commitSession(msg.H.CorrelationID, msg.Namespace, sess, nil, nil)
	case sql.StmtRollback:
		return h.rollbackSession(msg.H.CorrelationID, msg.Namespace, msg.SessionID)
	case sql.StmtSetAutoCommit:
		return h.setSessionAutoCommit(msg, sess, s.On)
	}
	if sess.hasPendingWrites() {
		// Not an implicit COMMIT (MySQL) and not a warning that is easy to miss (PostgreSQL):
		// silently committing or keeping writes the client may have forgotten about are both
		// worse than asking it to say which it meant.
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
			"a transaction with pending writes is already open; COMMIT or ROLLBACK it first")
	}
	head, err := srv.Runtime.DAG.Head()
	if err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
	}
	var heads map[string]codec.Hash
	if set := srv.Namespaces; set != nil && sess.ReadConsistency == Snapshot {
		heads, err = set.Snapshot(set.Namespaces()...)
		if err != nil {
			return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, msg.SessionID, err)
		}
		if own, ok := heads[srv.Runtime.DefaultNamespace]; ok {
			head = own
			delete(heads, srv.Runtime.DefaultNamespace)
		}
	}
	sess.startTransactionAt(head)
	sess.explicitTx.Store(true)
	if heads != nil {
		sess.crossMu.Lock()
		sess.snapshotHeads = heads
		sess.crossMu.Unlock()
	}
	return wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		SessionID:         msg.SessionID,
		ResolvedCommitHex: head.Hex(),
		ReadOnly:          true,
	}
}

// setSessionAutoCommit runs SET AUTOCOMMIT. ON, the mode a session starts in, makes every DML
// statement on the session commit in its own request, except between BEGIN and the COMMIT or
// ROLLBACK that ends it. OFF is manual mode: a statement is buffered until COMMIT unless its
// request asks otherwise (wire.SqlExecMessage.AutoCommit). On a server with SQL autocommit
// switched off every session buffers whatever its mode, and ON is refused so that a client is
// not told otherwise.
func (h *sqlWireConnHandler) setSessionAutoCommit(msg wire.SqlExecMessage, sess *KdbSession, on bool) wire.Message {
	if on {
		if !h.sqlAutoCommit.Load() {
			return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
				"SQL autocommit is switched off on this server (--sql-autocommit=false)")
		}
		if sess.hasPendingWrites() {
			// As BEGIN refuses: neither committing nor keeping writes the client may have
			// forgotten is right without being told which.
			return sqlResultError(msg.H.CorrelationID, msg.Namespace, msg.SessionID,
				"a transaction with pending writes is open; COMMIT or ROLLBACK it before SET AUTOCOMMIT = ON")
		}
	}
	sess.manual.Store(!on)
	headHex := ""
	if head, err := h.sessionRuntime(sess).Runtime.DAG.Head(); err == nil {
		headHex = head.Hex()
	}
	return wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		SessionID:         msg.SessionID,
		ResolvedCommitHex: headHex,
		ReadOnly:          true,
	}
}

// handleTransactionReplay applies a Mode 2 (write-back stream) client's already-built
// transaction directly onto the current head - the wire counterpart to
// KdbServerRuntime.Replay, mirroring Kotlin's SqlWireHost.handleTransactionReplay exactly
// (including ignoring msg.BaseVersion server-side and computing replayTarget independently from
// this node's own current head - the Kotlin reference never reads that field either). No
// session: unlike TxCommit, this isn't building on a session's pending statement builder, it's
// one self-contained transaction the caller already fully built (go/kdb/stream's write-back
// subscriber, once wired - component 40's Go client SDK doesn't need this path, it always has a
// real BaseVersion and uses Commit/TxCommit instead).
func (h *sqlWireConnHandler) handleTransactionReplay(msg wire.TransactionReplayMessage) wire.Message {
	principal, authenticated := h.principalSnapshot()
	if !authenticated {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, "", "not authenticated")
	}
	rt, err := h.runtimeForWrite(msg.Namespace)
	if err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, "", err)
	}
	action := auth.TxCommitAction{Namespace: msg.Namespace}
	if err := rt.AuthEngine.Authorizer().Authorize(context.Background(), principal, action); err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, "", (&AuthorizationError{Cause: err}).Error())
	}
	return replayTransaction(rt, principal, msg)
}

// replayTransaction is handleTransactionReplay's shared core, reused by both entry points that
// can reach TransactionReplay: SQL_CLIENT connections (above) and StreamHub's write-back
// subscribers (stream_listen.go) - identical response shaping either way, only auth differs
// (StreamHub has no per-connection authenticated principal the way a SQL_CLIENT handshake
// establishes one, matching Kotlin's StreamBroadcastHub.handleHandshake, which never
// authenticates stream connections at all).
func replayTransaction(runtime *KdbServerRuntime, principal auth.Principal, msg wire.TransactionReplayMessage) wire.Message {
	tx, err := wire.DecodeTransaction(msg.TransactionBytes)
	if err != nil {
		return sqlResultError(msg.H.CorrelationID, msg.Namespace, "", "invalid transactionBytes: "+err.Error())
	}
	head, err := runtime.Runtime.DAG.Head()
	if err != nil {
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, "", err)
	}
	commit, err := runtime.Replay(msg.Namespace, tx, head, principal)
	if err != nil {
		var conflictErr *ConflictError
		if asError(err, &conflictErr) {
			return conflictReport(msg.H.CorrelationID, msg.Namespace, conflictErr)
		}
		return sqlResultErrorClassified(msg.H.CorrelationID, msg.Namespace, "", err)
	}
	return wire.SqlResultMessage{
		H:                 header(msg.H.CorrelationID, wire.MsgSqlResult),
		Namespace:         msg.Namespace,
		RowsAffected:      len(tx.Operations),
		ResolvedCommitHex: commit.Hash.Hex(),
		ReadOnly:          false,
	}
}

// handleDocumentGet is a direct point lookup by document id (component 40's GetJSON) - unlike
// SqlExec's SELECT, this doesn't scan the namespace, and doesn't require a session (no
// transactional/read-consistency semantics to track for a single unconditional read of current
// head). Still gated on authentication/authorization like every other op.
func (h *sqlWireConnHandler) handleDocumentGet(msg wire.DocumentGetMessage) wire.Message {
	principal, authenticated := h.principalSnapshot()
	if !authenticated {
		return documentGetError(msg, "not authenticated")
	}
	docID, err := codec.UUIDFromString(msg.DocID)
	if err != nil {
		return documentGetError(msg, "invalid docId: "+err.Error())
	}
	// Routed by namespace when this listener serves several (see runtimeFor); the runtime serving
	// the namespace is the one whose grants, admission and data apply.
	rt, err := h.runtimeFor(msg.Namespace)
	if err != nil {
		return documentGetErrorClassified(msg, err)
	}
	action := auth.DocumentReadAction{Namespace: msg.Namespace, DocID: msg.DocID}
	if err := rt.AuthEngine.Authorizer().Authorize(context.Background(), principal, action); err != nil {
		return documentGetError(msg, (&AuthorizationError{Cause: err}).Error())
	}
	// Point reads take a small grant too - not because one is dangerous, but because a flood
	// of them against a namespace of large documents is real memory the sampler would otherwise
	// meet only after the fact. Estimated from observed document sizes; the class is never
	// zone-shed (admitInZone admits point reads everywhere), so this only queues when grant
	// capacity is genuinely exhausted.
	var (
		grant    *Grant
		estimate int64
	)
	if adm := rt.admission; adm != nil {
		estimate = adm.Costs().EstimatePointRead(msg.Namespace)
		actx, cancel := context.WithTimeout(context.Background(), readAcquireTimeout)
		g, err := adm.AcquireBytes(actx, ClassPointRead, estimate)
		cancel()
		if err != nil {
			return documentGetErrorClassified(msg, err)
		}
		grant = g
		defer grant.Release()
	}
	if err := rt.AwaitCommit(msg.MinCommit, rt.sessionWait()); err != nil {
		return documentGetErrorClassified(msg, err)
	}
	doc, commitHex, found, err := rt.ReadDocumentFull(msg.Namespace, docID)
	if err != nil {
		return documentGetErrorClassified(msg, err)
	}
	jsonBody := doc.JSON
	if adm := rt.admission; adm != nil && found {
		adm.Costs().ObserveDocSize(msg.Namespace, len(jsonBody))
		// Actual: the document plus its response copy - the same two terms the estimate models.
		adm.Costs().ObservePointReadActual(msg.Namespace, estimate, int64(len(jsonBody))*2)
	}
	if !found {
		return wire.DocumentGetResultMessage{
			H:         header(msg.H.CorrelationID, wire.MsgDocumentGetResult),
			Namespace: msg.Namespace,
			DocID:     msg.DocID,
			CommitHex: commitHex,
		}
	}
	return wire.DocumentGetResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgDocumentGetResult),
		Namespace: msg.Namespace,
		DocID:     msg.DocID,
		JSON:      &jsonBody,
		Value:     doc.Value,
		CommitHex: commitHex,
	}
}

// conflictReport shapes a lost optimistic-concurrency race, carrying the structured report the
// client needs to decide *what* to do and the code/retry-after it needs to decide *when*. Before
// these fields existed a conflict was the one refusal the server could not pace: BUSY and
// memory-pressure sheds have carried a retry-after since Component 51, but a conflict - the
// refusal a contended workload produces by far the most of - arrived with nothing, so every
// client retried instantly and collided again. See KdbServerRuntime.conflictRetryAfterMs.
func conflictReport(correlationID int, namespace string, conflictErr *ConflictError) wire.Message {
	reportBytes, _ := json.Marshal(conflictErr.Report)
	code, retryAfterMs := classifyError(conflictErr)
	return wire.ConflictReportMessage{
		H:            header(correlationID, wire.MsgConflictReport),
		Namespace:    namespace,
		ReportBytes:  reportBytes,
		ErrorCode:    &code,
		RetryAfterMs: retryAfterMs,
	}
}

func documentGetError(msg wire.DocumentGetMessage, errMsg string) wire.Message {
	return wire.DocumentGetResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgDocumentGetResult),
		Namespace: msg.Namespace,
		DocID:     msg.DocID,
		Error:     &errMsg,
	}
}

// documentGetErrorClassified is documentGetError plus ErrorCode/RetryAfterMs from err's concrete
// type - see upsertErrorClassified's doc comment. Used at the two call sites carrying a real
// typed error: the admission grant (which refuses with BusyError or ResourceExhaustedError under
// load) and the read itself. Reads reaching for a grant can be shed exactly like writes, so a
// reading client needs the same "whether and when to retry" answer a writing one already got;
// until DocumentGetResultMessage carried these fields it got prose.
func documentGetErrorClassified(msg wire.DocumentGetMessage, err error) wire.Message {
	errMsg := err.Error()
	code, retryAfterMs := classifyError(err)
	return wire.DocumentGetResultMessage{
		H:            header(msg.H.CorrelationID, wire.MsgDocumentGetResult),
		Namespace:    msg.Namespace,
		DocID:        msg.DocID,
		Error:        &errMsg,
		ErrorCode:    &code,
		RetryAfterMs: retryAfterMs,
	}
}

// handleUpsert writes msg.JSON at msg.DocID unconditionally (component 40's Upsert) via
// KdbServerRuntime.Upsert's LAST_WRITE-policy engine - no session, no BaseVersion, per spec §5.
// Creating stores the body verbatim; updating merges it onto the stored one at the root level.
func (h *sqlWireConnHandler) handleUpsert(msg wire.UpsertMessage) wire.Message {
	principal, authenticated := h.principalSnapshot()
	if !authenticated {
		return upsertError(msg, "not authenticated")
	}
	docID, err := codec.UUIDFromString(msg.DocID)
	if err != nil {
		return upsertError(msg, "invalid docId: "+err.Error())
	}
	// A lease binds every write path, not only TxCommit. Upsert is the one that most needs
	// saying so: it is the unconditional verb, so a client holding a document while it edits
	// would otherwise watch a stranger's Upsert land on top of it.
	rt, err := h.upsertRuntime(msg)
	if err != nil {
		return upsertErrorClassified(msg, err)
	}
	leaseCheck := document.Transaction{Operations: []document.Op{document.WriteOp{DocID: docID}}}
	if err := rt.DocumentLocks.AssertUnheldByOthers(msg.Namespace, msg.SessionID, leaseCheck); err != nil {
		return upsertErrorClassified(msg, err)
	}
	mode, err := wire.ParseValueMode(msg.ValueMode)
	if err != nil {
		return upsertError(msg, err.Error())
	}
	commit, err := rt.UpsertValue(msg.Namespace, docID, msg.JSON, msg.Value, mode, principal)
	if err != nil {
		return upsertErrorClassified(msg, err)
	}
	return wire.UpsertResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgUpsertResult),
		Namespace: msg.Namespace,
		CommitHex: commit.Hash.Hex(),
	}
}

// upsertRuntime resolves where an UPSERT lands: the runtime of the session it names, when it
// names one on the same namespace - so a lease the session holds there is the one checked - and
// otherwise the runtime serving the namespace it names.
func (h *sqlWireConnHandler) upsertRuntime(msg wire.UpsertMessage) (*KdbServerRuntime, error) {
	if msg.SessionID != "" {
		if sess, ok := h.sessions.Get(msg.SessionID); ok && sess.NamespaceID == msg.Namespace {
			return h.sessionRuntime(sess), nil
		}
	}
	return h.runtimeForWrite(msg.Namespace)
}

func upsertError(msg wire.UpsertMessage, errMsg string) wire.Message {
	return wire.UpsertResultMessage{
		H:         header(msg.H.CorrelationID, wire.MsgUpsertResult),
		Namespace: msg.Namespace,
		Error:     &errMsg,
	}
}

// upsertErrorClassified builds the same error response as upsertError, additionally populating
// ErrorCode/RetryAfterMs from err's concrete type via classifyError - see that function's doc
// comment (kdb-spec-layer13 Component 51 §8.1). Used at the one call site where err is a real
// error value from KdbServerRuntime.Upsert, as opposed to the plain-string cases elsewhere in
// this file (invalid docId, not authenticated) that have no typed error to classify.
func upsertErrorClassified(msg wire.UpsertMessage, err error) wire.Message {
	errMsg := err.Error()
	code, retryAfterMs := classifyError(err)
	return wire.UpsertResultMessage{
		H:            header(msg.H.CorrelationID, wire.MsgUpsertResult),
		Namespace:    msg.Namespace,
		Error:        &errMsg,
		ErrorCode:    &code,
		RetryAfterMs: retryAfterMs,
	}
}

func header(correlationID int, msgType wire.MessageType) wire.Header {
	return wire.Header{MessageType: msgType, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: correlationID}
}

func sqlResultError(correlationID int, namespace, sessionID, errMsg string) wire.Message {
	return wire.SqlResultMessage{
		H:         header(correlationID, wire.MsgSqlResult),
		Namespace: namespace,
		SessionID: sessionID,
		ReadOnly:  true,
		Error:     &errMsg,
	}
}

// sqlResultErrorClassified builds the same error response as sqlResultError, additionally
// populating ErrorCode/RetryAfterMs from err's concrete type - see upsertErrorClassified's doc
// comment; same reasoning, TxCommit's call site instead of Upsert's.
func sqlResultErrorClassified(correlationID int, namespace, sessionID string, err error) wire.Message {
	attachstore.ReportCorrupt(err, "namespace", namespace, "via", "sql")
	errMsg := err.Error()
	code, retryAfterMs := classifyError(err)
	return wire.SqlResultMessage{
		H:            header(correlationID, wire.MsgSqlResult),
		Namespace:    namespace,
		SessionID:    sessionID,
		ReadOnly:     true,
		Error:        &errMsg,
		ErrorCode:    &code,
		RetryAfterMs: retryAfterMs,
	}
}

// asError reports whether err (or something in its chain) is a *T, setting target if so - a
// thin generic wrapper around errors.As (which can't be called directly with a type parameter
// as its target type). Previously this did a plain err.(T) type assertion with no chain
// unwrapping, contradicting its own doc comment: any *ConflictError wrapped in the future (e.g.
// via fmt.Errorf("%w", ...)) would have been silently reclassified as a generic SQL error at
// every call site instead of surfacing as a ConflictReportMessage (kdb-finish-up-plan.md's 1-G7).
func asError[T error](err error, target *T) bool {
	if err == nil {
		return false
	}
	return errors.As(err, target)
}

func columnNames(cols []sql.ResultColumn) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names
}

// rowsToStrings renders rows as the wire's text cells, and returns every cell's kind alongside,
// row by row (wire.SqlResultMessage.CellKinds). All rows' cells share one backing array.
func rowsToStrings(rows []sql.QueryRow) ([][]string, []wire.CellKind) {
	n := 0
	for _, row := range rows {
		n += len(row.Values)
	}
	out := make([][]string, len(rows))
	cells := make([]string, n)
	kinds := make([]wire.CellKind, n)
	k := 0
	for i, row := range rows {
		start := k
		for _, v := range row.Values {
			cells[k], kinds[k] = cellToString(v), cellKind(v)
			k++
		}
		out[i] = cells[start:k:k]
	}
	return out, kinds
}

func cellKind(c sql.Cell) wire.CellKind {
	switch c.(type) {
	case sql.CellNull:
		return wire.CellKindNull
	case sql.CellLong:
		return wire.CellKindLong
	case sql.CellDouble:
		return wire.CellKindDouble
	case sql.CellBool:
		return wire.CellKindBool
	case sql.CellJSON:
		return wire.CellKindJSON
	case sql.CellBytes:
		return wire.CellKindBytes
	default:
		return wire.CellKindString
	}
}

func cellToString(c sql.Cell) string {
	switch v := c.(type) {
	case sql.CellNull:
		return ""
	case sql.CellString:
		return v.Value
	case sql.CellLong:
		return strconv.FormatInt(v.Value, 10)
	case sql.CellDouble:
		return strconv.FormatFloat(v.Value, 'g', -1, 64)
	case sql.CellBool:
		// "1"/"0", not "true"/"false": the wire has no typed booleans, and CellBool compares
		// equal to CellLong 0/1 inside the engine, so a client sorting or comparing the string
		// form sees the same values either way.
		if v.Value {
			return "1"
		}
		return "0"
	case sql.CellJSON:
		return v.JSON
	case sql.CellBytes:
		return base64.StdEncoding.EncodeToString(v.Value)
	default:
		return fmt.Sprintf("%v", c)
	}
}

// decodeParametersJSON decodes a wire SqlExec ParametersJSON string into []sql.Parameter. Each
// element is a plain JSON scalar, an array of numbers (a vector), an attachment object form
// (objectParam), or Kotlin's tagged {"t":..,"v":..} form (taggedParam) - so a Kotlin client that
// encodes parameters the way the Kotlin server decodes them works against this server too.
func decodeParametersJSON(raw *string) ([]sql.Parameter, error) {
	if raw == nil || *raw == "" {
		return nil, nil
	}
	var elems []json.RawMessage
	if err := json.Unmarshal([]byte(*raw), &elems); err != nil {
		return nil, err
	}
	params := make([]sql.Parameter, len(elems))
	for i, elem := range elems {
		var v any
		if err := json.Unmarshal(elem, &v); err != nil {
			return nil, err
		}
		switch t := v.(type) {
		case nil:
			params[i] = sql.ParamNull{}
		case string:
			params[i] = sql.ParamString{Value: t}
		case bool:
			params[i] = sql.ParamBool{Value: t}
		case float64:
			if t == float64(int64(t)) {
				params[i] = sql.ParamInt{Value: int64(t)}
			} else {
				params[i] = sql.ParamDouble{Value: t}
			}
		case map[string]any:
			if _, tagged := t["t"]; tagged {
				p, err := taggedParam(elem, i)
				if err != nil {
					return nil, err
				}
				params[i] = p
				continue
			}
			p, err := objectParam(t, i)
			if err != nil {
				return nil, err
			}
			params[i] = p
		case []any:
			// A JSON array of numbers is the vector parameter type (kdb-spec-layer16 §9.1),
			// which SIMILARITY takes. An array holding anything else is a client mistake worth
			// naming rather than a vector of zeros.
			vec, err := vectorParam(t, i)
			if err != nil {
				return nil, err
			}
			params[i] = vec
		default:
			return nil, fmt.Errorf("unsupported parameter type %T at index %d", v, i)
		}
	}
	return params, nil
}

// objectParam decodes the object parameter forms (wire feature "attachments"):
//
//	{"$bytes": "<standard base64>"}                      bytes (sql.ParamBytes)
//	{"$attachment": {"hash": "<hex>", "size": <n>}}      an uploaded blob (sql.ParamAttachmentRef)
func objectParam(obj map[string]any, index int) (sql.Parameter, error) {
	if raw, ok := obj["$bytes"]; ok && len(obj) == 1 {
		s, ok := raw.(string)
		if !ok {
			return nil, fmt.Errorf("parameter %d: $bytes must be a base64 string", index)
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("parameter %d: $bytes is not valid base64", index)
		}
		return sql.ParamBytes{Value: b}, nil
	}
	if raw, ok := obj["$attachment"]; ok && len(obj) == 1 {
		ref, ok := raw.(map[string]any)
		hashHex, okH := ref["hash"].(string)
		size, okS := ref["size"].(float64)
		if !ok || !okH || !okS || size < 0 {
			return nil, fmt.Errorf("parameter %d: $attachment must be {\"hash\": hex, \"size\": n}", index)
		}
		h, err := codec.HashFromHex(hashHex)
		if err != nil {
			return nil, fmt.Errorf("parameter %d: $attachment hash: %v", index, err)
		}
		return sql.ParamAttachmentRef{ContentHash: h, Size: int64(size)}, nil
	}
	return nil, fmt.Errorf("unsupported object parameter at index %d (want {\"$bytes\": ..} or {\"$attachment\": ..})", index)
}

// taggedParam decodes Kotlin's tagged parameter form (dev.kdb.sql.encodeSqlParameters, what the
// Kotlin JDBC driver and CLI send to a server that did not agree "attachments"):
//
//	{"t":"n"}  {"t":"s","v":"x"}  {"t":"i","v":7}  {"t":"d","v":1.5}  {"t":"b","v":true}  {"t":"v","v":[0.5,1]}
//
// "i" is decoded exactly (json.Number), so a Long beyond 2^53 is not rounded through a float64.
func taggedParam(elem json.RawMessage, index int) (sql.Parameter, error) {
	var p struct {
		T string          `json:"t"`
		V json.RawMessage `json:"v"`
	}
	dec := json.NewDecoder(bytes.NewReader(elem))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parameter %d: tagged parameter: %v", index, err)
	}
	bad := func(want string) error {
		return fmt.Errorf("parameter %d: tagged parameter %q needs a %s \"v\"", index, p.T, want)
	}
	switch p.T {
	case "n":
		return sql.ParamNull{}, nil
	case "s":
		var s string
		if json.Unmarshal(p.V, &s) != nil {
			return nil, bad("string")
		}
		return sql.ParamString{Value: s}, nil
	case "i":
		var n int64
		if json.Unmarshal(p.V, &n) != nil {
			return nil, bad("integer")
		}
		return sql.ParamInt{Value: n}, nil
	case "d":
		var f float64
		if json.Unmarshal(p.V, &f) != nil {
			return nil, bad("number")
		}
		return sql.ParamDouble{Value: f}, nil
	case "b":
		var b bool
		if json.Unmarshal(p.V, &b) != nil {
			return nil, bad("boolean")
		}
		return sql.ParamBool{Value: b}, nil
	case "v":
		var vals []any
		if json.Unmarshal(p.V, &vals) != nil {
			return nil, bad("number array")
		}
		return vectorParam(vals, index)
	default:
		return nil, fmt.Errorf("parameter %d: unknown tagged parameter type %q", index, p.T)
	}
}

// vectorParam converts a decoded JSON array into sql.ParamVector.
func vectorParam(values []any, index int) (sql.ParamVector, error) {
	out := make([]float32, len(values))
	for i, v := range values {
		n, ok := v.(float64)
		if !ok {
			return sql.ParamVector{}, fmt.Errorf("vector parameter at index %d: element %d is %T, want a number", index, i, v)
		}
		out[i] = float32(n)
	}
	return sql.ParamVector{Value: out}, nil
}
