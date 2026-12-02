package dev.kdb.server

import dev.kdb.auth.ConnectionContext
import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbTransaction
import dev.kdb.document.KdbValueMode
import dev.kdb.embed.openMemoryRuntime
import dev.kdb.schema.KdbSchema
import dev.kdb.stream.WireConnection
import dev.kdb.wire.KDB_WIRE_PROTOCOL_VERSION
import dev.kdb.wire.WireErrorCodes
import dev.kdb.wire.WireHeader
import dev.kdb.wire.WireMessage
import dev.kdb.wire.WireMessageType
import dev.kdb.wire.WireTxOpValue
import dev.kdb.wire.defaultWireCodec
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Document values through the Kotlin wire host, as Go's handleUpsert, handleDocumentGet and
 * handleDocumentGetBatch serve them: set, keep and clear over Upsert; the value read back with its
 * document and in a batch, under a hash that covers it; the namespace cap refused as
 * VALUE_TOO_LARGE before the write gate. go/kdb/client/jvm_document_values_interop_test.go runs the
 * Go client against a real kdb-service the same way.
 */
class DocumentValueHostTest {
    private val wire = defaultWireCodec()
    private val ns = "demo/values"

    @Test
    fun upsertSetsKeepsAndClearsTheValue() =
        runTest {
            val (conn, loop) = startHost(capBytes = 8)
            val id = KdbUuid.random()
            assertNull(upsert(conn, id, """{"a":1}""", byteArrayOf(0, 1, 2), "set", 1).error)
            var got = get(conn, id, 2)
            assertContentEquals(byteArrayOf(0, 1, 2), got.value)
            // A JSON-only Upsert keeps it.
            assertNull(upsert(conn, id, """{"b":2}""", null, "", 3).error)
            got = get(conn, id, 4)
            assertEquals("""{"a":1,"b":2}""", got.json)
            assertContentEquals(byteArrayOf(0, 1, 2), got.value)
            // The batch read carries it, under the hash that covers it.
            val batch = batch(conn, listOf(id, KdbUuid.random()), 5)
            assertNull(batch.error)
            assertContentEquals(byteArrayOf(0, 1, 2), batch.entries[0].value)
            assertEquals(dev.kdb.document.KdbDocument(id, got.json!!, got.value).contentHash, batch.entries[0].contentHash)
            assertEquals(false, batch.entries[1].present)
            assertEquals(got.commitHex, batch.commitHex)
            // Clear.
            assertNull(upsert(conn, id, "{}", null, "clear", 6).error)
            assertNull(get(conn, id, 7).value)
            // Over the cap: refused whole, typed.
            val tooLarge = upsert(conn, id, "{}", ByteArray(9) { 1 }, "set", 8)
            assertEquals(WireErrorCodes.VALUE_TOO_LARGE, tooLarge.errorCode)
            assertNull(get(conn, id, 9).value)
            // A mode this build does not know is refused, never a silent keep.
            assertTrue(upsert(conn, id, "{}", null, "merge", 10).error!!.contains("merge"))
            conn.close()
            loop.join()
        }

    @Test
    fun aNamespaceWithoutValuesRefusesOne() =
        runTest {
            val (conn, loop) = startHost(capBytes = 0)
            val id = KdbUuid.random()
            assertEquals(WireErrorCodes.VALUE_TOO_LARGE, upsert(conn, id, "{}", byteArrayOf(1), "set", 1).errorCode)
            // Keeping and clearing need no values.
            assertNull(upsert(conn, id, "{}", null, "clear", 2).error)
            conn.close()
            loop.join()
        }

    @Test
    fun opValuesGoOnlyIntoWritesThatSetAnEmptyValue() {
        val id = KdbUuid.random()
        val tx =
            KdbTransaction(
                KdbUuid.random(), KdbHash(ByteArray(32)),
                listOf(
                    KdbOp.Write(id, "{}", valueMode = KdbValueMode.SET),
                    KdbOp.Delete(id),
                    KdbOp.Write(id, "{}", value = byteArrayOf(1), valueMode = KdbValueMode.SET),
                ),
                KdbTimestamp.now(), KdbUuid.random(),
            )
        val applied = applyOpValues(tx, listOf(WireTxOpValue(0, byteArrayOf(0, 1))))
        assertContentEquals(byteArrayOf(0, 1), (applied.operations[0] as KdbOp.Write).value)
        for (bad in listOf(WireTxOpValue(1, byteArrayOf(1)), WireTxOpValue(2, byteArrayOf(1)), WireTxOpValue(9, byteArrayOf(1)), WireTxOpValue(-1, byteArrayOf(1)))) {
            assertFailsWith<IllegalArgumentException> { applyOpValues(tx, listOf(bad)) }
        }
    }

    private suspend fun kotlinx.coroutines.CoroutineScope.startHost(capBytes: Int): Pair<FakeWireConnection, kotlinx.coroutines.Job> {
        val runtime = openMemoryRuntime("demo", ns, KdbSchema.NONE)
        if (capBytes > 0) {
            runtime.documentValuesOn = true
            runtime.documentValueMaxBytes = capBytes
        }
        val host = sqlWireHostFactory(wire, KdbServerRuntime(runtime), ns)(ConnectionContext.EMPTY)
        val conn = FakeWireConnection()
        val loop = launch { pipelinedPerConnection(conn, host) }
        return conn to loop
    }

    private fun hdr(
        type: WireMessageType,
        corr: Int,
    ) = WireHeader(type, KDB_WIRE_PROTOCOL_VERSION, corr, 0)

    private suspend fun upsert(
        conn: FakeWireConnection,
        id: KdbUuid,
        json: String,
        value: ByteArray?,
        mode: String,
        corr: Int,
    ): WireMessage.UpsertResult =
        wire.decode(conn.roundTrip(wire.encode(WireMessage.Upsert(hdr(WireMessageType.UPSERT, corr), ns, id.toString(), json, value, mode))))
            as WireMessage.UpsertResult

    private suspend fun get(
        conn: FakeWireConnection,
        id: KdbUuid,
        corr: Int,
    ): WireMessage.DocumentGetResult =
        wire.decode(conn.roundTrip(wire.encode(WireMessage.DocumentGet(hdr(WireMessageType.DOCUMENT_GET, corr), ns, id.toString()))))
            as WireMessage.DocumentGetResult

    private suspend fun batch(
        conn: FakeWireConnection,
        ids: List<KdbUuid>,
        corr: Int,
    ): WireMessage.DocumentGetBatchResult =
        wire.decode(conn.roundTrip(wire.encode(WireMessage.DocumentGetBatch(hdr(WireMessageType.DOCUMENT_GET_BATCH, corr), ns, ids))))
            as WireMessage.DocumentGetBatchResult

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
