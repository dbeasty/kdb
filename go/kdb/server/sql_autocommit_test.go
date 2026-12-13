package server

import (
	"slices"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/wire"
)

// sqlExecAuto is sqlExec with SqlExecMessage.AutoCommit set, returning whatever came back.
func (c *rawWireClient) sqlExecAuto(t *testing.T, namespace, sessionID, sqlText string) wire.Message {
	t.Helper()
	return c.request(t, wire.SqlExecMessage{
		H:          wire.Header{MessageType: wire.MsgSqlExec, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c.nextCorrelation()},
		Namespace:  namespace,
		SessionID:  sessionID,
		SQL:        sqlText,
		AutoCommit: true,
	})
}

func mustSqlResult(t *testing.T, reply wire.Message) wire.SqlResultMessage {
	t.Helper()
	res, ok := reply.(wire.SqlResultMessage)
	if !ok {
		t.Fatalf("expected SqlResultMessage, got %T", reply)
	}
	if res.Error != nil {
		t.Fatalf("statement failed: %s", *res.Error)
	}
	return res
}

// noPendingTransaction asserts the session has nothing buffered, the way a client would find out:
// a TX_COMMIT is refused.
func noPendingTransaction(t *testing.T, c *rawWireClient, sessionID string) {
	t.Helper()
	res, ok := c.txCommit(t, "app/data", sessionID).(wire.SqlResultMessage)
	if !ok || res.Error == nil || !strings.Contains(*res.Error, "no pending transaction") {
		t.Fatalf("expected nothing left to commit, got %+v", res)
	}
}

// A session starts in autocommit: a DML statement is committed by its own request without the
// request asking. The reply says nothing is left to commit and names the new head, another
// session sees the row, and a TX_COMMIT after it finds nothing pending.
func TestSqlAutoCommitIsTheSessionDefault(t *testing.T) {
	rt := newTestRuntime(t)
	addr := listenFor(t, rt)
	a := dialRawWireClient(t, addr)
	a.handshake(t, wire.ClientSQL, "app/data")
	sess := a.sessionBeginAuto(t, "app/data", "READ_COMMITTED").SessionID
	a.sqlExec(t, "app/data", sess, `CREATE TABLE items (name VARCHAR NOT NULL)`)

	res := a.sqlExec(t, "app/data", sess, `INSERT INTO items (name) VALUES ('x')`)
	if res.Error != nil || !res.ReadOnly || res.RowsAffected != 1 || len(res.GeneratedIDs) != 1 {
		t.Fatalf("reply should be the statement's own, with nothing left to commit: %+v", res)
	}
	head, err := rt.Runtime.DAG.Head()
	if err != nil {
		t.Fatal(err)
	}
	if res.ResolvedCommitHex != head.Hex() {
		t.Fatalf("reply names commit %s, head is %s", res.ResolvedCommitHex, head.Hex())
	}
	noPendingTransaction(t, a, sess)

	b := dialRawWireClient(t, addr)
	b.handshake(t, wire.ClientSQL, "app/data")
	bSess := b.sessionBeginAuto(t, "app/data", "READ_COMMITTED").SessionID
	if rows := b.sqlExec(t, "app/data", bSess, `SELECT name FROM items`).Rows; len(rows) != 1 {
		t.Fatalf("another session sees %d rows, want 1", len(rows))
	}

	// A statement that changes nothing still leaves nothing pending.
	res = a.sqlExec(t, "app/data", sess, `DELETE FROM items WHERE name = 'missing'`)
	if res.Error != nil || res.RowsAffected != 0 {
		t.Fatalf("delete of a missing row: %+v", res)
	}
	noPendingTransaction(t, a, sess)
}

// In manual mode (SET AUTOCOMMIT = OFF) a write is buffered until TX_COMMIT, unless its request
// asks for the commit - which then carries along whatever the session had already buffered,
// exactly as the TX_COMMIT it replaces would.
func TestSqlAutoCommitRequestFlagInManualMode(t *testing.T) {
	rt := newTestRuntime(t)
	addr := listenFor(t, rt)
	a := dialRawWireClient(t, addr)
	a.handshake(t, wire.ClientSQL, "app/data")
	sess := a.sessionBegin(t, "app/data", "READ_COMMITTED").SessionID // manual
	a.sqlExec(t, "app/data", sess, `CREATE TABLE items (name VARCHAR NOT NULL)`)

	buffered := a.sqlExec(t, "app/data", sess, `INSERT INTO items (name) VALUES ('first')`)
	if buffered.Error != nil || buffered.ReadOnly {
		t.Fatalf("a statement in manual mode should stay pending: %+v", buffered)
	}
	if rows := a.sqlExec(t, "app/data", sess, `SELECT name FROM items`).Rows; len(rows) != 0 {
		t.Fatalf("buffered row is visible before commit: %v", rows)
	}
	res := mustSqlResult(t, a.sqlExecAuto(t, "app/data", sess, `INSERT INTO items (name) VALUES ('second')`))
	if !res.ReadOnly {
		t.Fatalf("the request asked for the commit: %+v", res)
	}
	if rows := a.sqlExec(t, "app/data", sess, `SELECT name FROM items`).Rows; len(rows) != 2 {
		t.Fatalf("%d rows after the autocommitted statement, want both", len(rows))
	}
	noPendingTransaction(t, a, sess)
}

// With autocommit switched off on the server the flag is ignored and the feature is not acked.
func TestSqlAutoCommitServerSwitch(t *testing.T) {
	rt := newTestRuntime(t)
	rt.SetSqlAutoCommit(false)
	addr := listenFor(t, rt)
	a := dialRawWireClient(t, addr)
	ack := a.request(t, wire.HandshakeMessage{
		H:       wire.Header{MessageType: wire.MsgHandshake, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: a.nextCorrelation()},
		Request: wire.HandshakePayload{NodeID: "t", ClientMode: wire.ClientSQL, Namespaces: []string{"app/data"}, WireFeatures: wire.SupportedWireFeatures},
	}).(wire.HandshakeAckMessage)
	if !ack.Response.Accepted || slices.Contains(ack.Response.WireFeatures, wire.WireFeatureSqlAutoCommit) {
		t.Fatalf("a server with autocommit off must not ack it: %+v", ack.Response)
	}
	if !slices.Contains(ack.Response.WireFeatures, wire.WireFeatureBinary) {
		t.Fatalf("the other features should still be acked: %v", ack.Response.WireFeatures)
	}
	sess := a.sessionBeginAuto(t, "app/data", "READ_COMMITTED").SessionID
	a.sqlExec(t, "app/data", sess, `CREATE TABLE items (name VARCHAR NOT NULL)`)
	// Neither the session's default mode nor the request's flag commits here.
	if res := a.sqlExec(t, "app/data", sess, `INSERT INTO items (name) VALUES ('w')`); res.Error != nil || res.ReadOnly {
		t.Fatalf("the write should be left pending: %+v", res)
	}
	res := mustSqlResult(t, a.sqlExecAuto(t, "app/data", sess, `INSERT INTO items (name) VALUES ('x')`))
	if res.ReadOnly {
		t.Fatalf("the write should be left pending: %+v", res)
	}
	if _, ok := a.txCommit(t, "app/data", sess).(wire.SqlResultMessage); !ok {
		t.Fatal("TX_COMMIT of the pending write failed")
	}
}

// A commit that is refused takes the statement with it: the client was told the write did not
// happen, so it must not sit on the session for a later statement to commit.
func TestSqlAutoCommitRefusedCommitLeavesNothingPending(t *testing.T) {
	rt := newTestRuntime(t)
	addr := listenFor(t, rt)
	a := dialRawWireClient(t, addr)
	a.handshake(t, wire.ClientSQL, "app/data")
	aSess := a.sessionBegin(t, "app/data", "READ_COMMITTED").SessionID
	a.sqlExec(t, "app/data", aSess, `CREATE TABLE items (name VARCHAR NOT NULL)`)
	ins := mustSqlResult(t, a.sqlExecAuto(t, "app/data", aSess, `INSERT INTO items (name) VALUES ('x')`))
	docID := ins.GeneratedIDs[0]
	if held := a.lockAcquire(t, "app/data", aSess, docID, 60_000); !held.Granted {
		t.Fatalf("lease not granted: %+v", held)
	}

	b := dialRawWireClient(t, addr)
	b.handshake(t, wire.ClientSQL, "app/data")
	bSess := b.sessionBeginAuto(t, "app/data", "READ_COMMITTED").SessionID
	refused := b.sqlExec(t, "app/data", bSess, `UPDATE items SET name = 'y' WHERE name = 'x'`)
	if refused.Error == nil {
		t.Fatalf("an update of a document another session holds should be refused, got %+v", refused)
	}
	noPendingTransaction(t, b, bSess)
	if rows := b.sqlExec(t, "app/data", bSess, `SELECT name FROM items WHERE name = 'y'`).Rows; len(rows) != 0 {
		t.Fatal("the refused update was applied")
	}
}

// SET AUTOCOMMIT sets the session's mode, and no transaction changes it: BEGIN opens a
// transaction that buffers until COMMIT or ROLLBACK, after which the session is back in the mode
// it was in, on or off.
func TestSetAutoCommitOnSession(t *testing.T) {
	rt := newTestRuntime(t)
	addr := listenFor(t, rt)
	a := dialRawWireClient(t, addr)
	a.handshake(t, wire.ClientSQL, "app/data")
	sess := a.sessionBegin(t, "app/data", "READ_COMMITTED").SessionID // manual
	exec := func(q string) wire.SqlResultMessage {
		t.Helper()
		res := a.sqlExec(t, "app/data", sess, q)
		if res.Error != nil {
			t.Fatalf("%s: %s", q, *res.Error)
		}
		return res
	}
	rows := func() int { return len(exec(`SELECT name FROM items`).Rows) }
	exec(`CREATE TABLE items (name VARCHAR NOT NULL)`)

	// Refused while writes are pending.
	exec(`INSERT INTO items (name) VALUES ('pending')`)
	if res := a.sqlExec(t, "app/data", sess, `SET AUTOCOMMIT = ON`); res.Error == nil {
		t.Fatal("SET AUTOCOMMIT = ON with pending writes was accepted")
	}
	exec(`ROLLBACK`)

	if res := exec(`SET AUTOCOMMIT = ON`); !res.ReadOnly {
		t.Fatalf("SET leaves nothing to commit: %+v", res)
	}
	if res := exec(`INSERT INTO items (name) VALUES ('a')`); !res.ReadOnly || res.RowsAffected != 1 {
		t.Fatalf("the write should have been committed by its request: %+v", res)
	}
	noPendingTransaction(t, a, sess)
	if got := rows(); got != 1 {
		t.Fatalf("%d rows, want 1", got)
	}

	exec(`BEGIN`)
	if res := exec(`INSERT INTO items (name) VALUES ('b')`); res.ReadOnly {
		t.Fatalf("a write inside BEGIN should buffer: %+v", res)
	}
	exec(`INSERT INTO items (name) VALUES ('c')`)
	if got := rows(); got != 1 {
		t.Fatalf("%d rows visible inside the transaction, want 1", got)
	}
	exec(`ROLLBACK`)
	exec(`BEGIN`)
	exec(`INSERT INTO items (name) VALUES ('d')`)
	exec(`COMMIT`)
	// The transaction is over: autocommit again.
	if res := exec(`INSERT INTO items (name) VALUES ('e')`); !res.ReadOnly {
		t.Fatalf("after COMMIT the session should autocommit again: %+v", res)
	}
	if got := rows(); got != 3 {
		t.Fatalf("%d rows, want 3 (a, d, e)", got)
	}

	exec(`SET AUTOCOMMIT = OFF`)
	if res := exec(`INSERT INTO items (name) VALUES ('f')`); res.ReadOnly {
		t.Fatalf("after SET AUTOCOMMIT = OFF a write should buffer: %+v", res)
	}
	exec(`COMMIT`)

	// A transaction does not switch a manual session back to autocommit either.
	exec(`BEGIN`)
	exec(`INSERT INTO items (name) VALUES ('g')`)
	exec(`COMMIT`)
	if res := exec(`INSERT INTO items (name) VALUES ('h')`); res.ReadOnly {
		t.Fatalf("after BEGIN ... COMMIT a manual session should still buffer: %+v", res)
	}
	exec(`COMMIT`)
	if got := rows(); got != 6 {
		t.Fatalf("%d rows, want 6", got)
	}

	// A server with autocommit switched off says so rather than silently buffering.
	off := newTestRuntime(t)
	off.SetSqlAutoCommit(false)
	b := dialRawWireClient(t, listenFor(t, off))
	b.handshake(t, wire.ClientSQL, "app/data")
	bSess := b.sessionBegin(t, "app/data", "READ_COMMITTED").SessionID
	if res := b.sqlExec(t, "app/data", bSess, `SET AUTOCOMMIT = ON`); res.Error == nil || !strings.Contains(*res.Error, "switched off") {
		t.Fatalf("expected a refusal, got %+v", res)
	}
	if res := b.sqlExec(t, "app/data", bSess, `SET AUTOCOMMIT = OFF`); res.Error != nil {
		t.Fatalf("OFF is always allowed: %s", *res.Error)
	}
}
