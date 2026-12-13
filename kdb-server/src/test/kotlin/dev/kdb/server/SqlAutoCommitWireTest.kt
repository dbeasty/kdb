package dev.kdb.server

import dev.kdb.auth.ConnectionContext
import dev.kdb.embed.openMemoryRuntime
import dev.kdb.query.hybrid.ReadConsistency
import dev.kdb.schema.KdbFieldType
import dev.kdb.schema.KdbSchema
import dev.kdb.schema.SchemaField
import dev.kdb.stream.WireConnection
import dev.kdb.wire.KDB_WIRE_PROTOCOL_VERSION
import dev.kdb.wire.WireHeader
import dev.kdb.wire.WireMessage
import dev.kdb.wire.WireMessageType
import dev.kdb.wire.defaultWireCodec
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * SQL autocommit on the wire: SET AUTOCOMMIT sets the session's mode, a transaction (BEGIN to
 * COMMIT or ROLLBACK) never changes it, and a statement that asks for the commit
 * ([WireMessage.SqlExec.autoCommit]) is told nothing is left to commit, as the Go server tells it.
 */
class SqlAutoCommitWireTest {
    private val wire = defaultWireCodec()
    private val ns = "demo/users"
    private val schema =
        KdbSchema.build(
            listOf(
                SchemaField("userId", KdbFieldType.StringType, required = true, indexed = true),
                SchemaField("name", KdbFieldType.StringType, required = true, indexed = false),
            ),
        )

    @Test
    fun setAutoCommitSwitchesTheSessionMode() =
        runTest {
            val server = KdbServerRuntime(openMemoryRuntime("demo", ns, schema))
            val hostFactory = sqlWireHostFactory(wire, server, ns)
            val writer = FakeWireConnection()
            val writerLoop = launch { pipelinedPerConnection(writer, hostFactory(ConnectionContext.EMPTY)) }
            val reader = FakeWireConnection()
            val readerLoop = launch { pipelinedPerConnection(reader, hostFactory(ConnectionContext.EMPTY)) }
            val w = sessionBegin(writer, "writer", 1).sessionId
            val r = sessionBegin(reader, "reader", 1).sessionId
            var corr = 10

            suspend fun exec(sql: String): WireMessage.SqlResult {
                val res = execSql(writer, w, corr++, sql)
                assertNull(res.error, "$sql failed: ${res.error}")
                return res
            }

            suspend fun committedRows(): Int = execSql(reader, r, corr++, "SELECT userId FROM users").rows.size

            exec("SET AUTOCOMMIT = OFF")
            exec("INSERT INTO users (userId, name) VALUES ('u1', 'a')")
            assertEquals(0, committedRows(), "a write in manual mode must wait for COMMIT")
            val refused = execSql(writer, w, corr++, "SET AUTOCOMMIT = ON")
            assertNotNull(refused.error, "SET AUTOCOMMIT = ON with pending writes must be refused")
            exec("COMMIT")
            assertEquals(1, committedRows())

            exec("SET AUTOCOMMIT = ON")
            exec("INSERT INTO users (userId, name) VALUES ('u2', 'b')")
            assertEquals(2, committedRows(), "after SET AUTOCOMMIT = ON a write commits with its statement")

            // A transaction returns the session to the mode it was in: on ...
            exec("BEGIN")
            exec("INSERT INTO users (userId, name) VALUES ('u3', 'c')")
            assertEquals(2, committedRows(), "inside BEGIN a write waits for COMMIT")
            exec("COMMIT")
            exec("INSERT INTO users (userId, name) VALUES ('u4', 'd')")
            assertEquals(4, committedRows(), "COMMIT must return the session to autocommit")
            exec("BEGIN")
            exec("INSERT INTO users (userId, name) VALUES ('u5', 'e')")
            exec("ROLLBACK")
            exec("INSERT INTO users (userId, name) VALUES ('u6', 'f')")
            assertEquals(5, committedRows(), "ROLLBACK must return the session to autocommit")

            // ... and off.
            exec("SET AUTOCOMMIT = OFF")
            exec("BEGIN")
            exec("INSERT INTO users (userId, name) VALUES ('u7', 'g')")
            exec("COMMIT")
            exec("INSERT INTO users (userId, name) VALUES ('u8', 'h')")
            assertEquals(6, committedRows(), "COMMIT must not switch a manual session to autocommit")
            exec("COMMIT")
            assertEquals(7, committedRows())

            writer.close()
            reader.close()
            writerLoop.join()
            readerLoop.join()
            server.close()
        }

    @Test
    fun aStatementThatAskedIsToldNothingIsLeftToCommit() =
        runTest {
            val server = KdbServerRuntime(openMemoryRuntime("demo", ns, schema))
            val conn = FakeWireConnection()
            val loop = launch { pipelinedPerConnection(conn, sqlWireHostFactory(wire, server, ns)(ConnectionContext.EMPTY)) }
            val s = sessionBegin(conn, "s", 1).sessionId

            val asked = execSql(conn, s, 2, "INSERT INTO users (userId, name) VALUES ('u1', 'a')", autoCommit = true)
            assertNull(asked.error)
            assertTrue(asked.readOnly, "the commit was made by the statement's request")
            assertEquals(server.runtime.dag.head().toHex(), asked.resolvedCommitHex)

            val plain = execSql(conn, s, 3, "INSERT INTO users (userId, name) VALUES ('u2', 'b')")
            assertNull(plain.error)
            assertFalse(plain.readOnly, "a statement that did not ask is answered as before")
            assertEquals(2, execSql(conn, s, 4, "SELECT userId FROM users").rows.size)

            conn.close()
            loop.join()
            server.close()
        }

    private suspend fun sessionBegin(
        conn: FakeWireConnection,
        sessionId: String,
        corr: Int,
    ): WireMessage.SessionBeginAck {
        val frame =
            wire.encode(
                WireMessage.SessionBegin(
                    WireHeader(WireMessageType.SESSION_BEGIN, KDB_WIRE_PROTOCOL_VERSION, corr, 0),
                    namespace = ns,
                    sessionId = sessionId,
                    readConsistency = ReadConsistency.READ_COMMITTED.name,
                    baseVersionHex = null,
                ),
            )
        return wire.decode(conn.roundTrip(frame)) as WireMessage.SessionBeginAck
    }

    private suspend fun execSql(
        conn: FakeWireConnection,
        sessionId: String,
        corr: Int,
        sql: String,
        autoCommit: Boolean = false,
    ): WireMessage.SqlResult {
        val frame =
            wire.encode(
                WireMessage.SqlExec(
                    WireHeader(WireMessageType.SQL_EXEC, KDB_WIRE_PROTOCOL_VERSION, corr, 0),
                    namespace = ns,
                    sessionId = sessionId,
                    sql = sql,
                    parametersJson = null,
                    autoCommit = autoCommit,
                ),
            )
        return wire.decode(conn.roundTrip(frame)) as WireMessage.SqlResult
    }

    /** See SqlWireDisconnectCleanupTest's identically-named class for the rationale. */
    private class FakeWireConnection : WireConnection {
        private val inbound = Channel<ByteArray>(Channel.UNLIMITED)
        private val outbound = Channel<ByteArray>(Channel.UNLIMITED)

        suspend fun roundTrip(frame: ByteArray): ByteArray {
            inbound.send(frame)
            return outbound.receive()
        }

        override suspend fun send(frame: ByteArray) {
            outbound.send(frame)
        }

        override fun incoming(): Flow<ByteArray> = inbound.receiveAsFlow()

        override suspend fun close() {
            inbound.close()
        }
    }
}
