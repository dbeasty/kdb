package dev.kdb.wire

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbPrecondition
import dev.kdb.document.KdbPreconditionKind
import dev.kdb.document.KdbTransaction
import dev.kdb.document.KdbValueMode
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * Transactions as Go encodes them (go/kdb/wire/transaction_codec_test.go transactionValueGolden and
 * transactionPreconditionGolden): a write's value as base64 under "value" with the request's
 * "valueMode", and preconditions. Kotlin decodes them, refuses what it does not know rather than
 * dropping it, and encodes them back to the same JSON.
 */
class TransactionValueParityTest {
    private val goValues =
        """{"id":"00000000-0000-0001-0000-000000000002","baseVersionHex":"0303030303030303030303030303030303030303030303030303030303030303","timestampMicros":1700000000000000,"authorNodeId":"00000000-0000-0003-0000-000000000004","operations":[{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{\"b\":\"x\"}","value":"AAEC/w==","valueMode":"set"},{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}","valueMode":"clear"},{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}"}]}"""
    private val goPreconditions =
        """{"id":"00000000-0000-0001-0000-000000000002","baseVersionHex":"0303030303030303030303030303030303030303030303030303030303030303","timestampMicros":1700000000000000,"authorNodeId":"00000000-0000-0003-0000-000000000004","operations":[{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}","replace":true},{"kind":"write","docId":"00000000-0000-0005-0000-000000000006","patch":"{}"}],"preconditions":[{"opIndex":0,"kind":"EXPECT_CONTENT_HASH","contentHashHex":"0909090909090909090909090909090909090909090909090909090909090909"},{"opIndex":1,"kind":"EXPECT_ABSENT"}]}"""

    @Test
    fun decodesGoValueModes() {
        val tx = TransactionWireCodec.decode(goValues.encodeToByteArray())
        val (set, clear, keep) = tx.operations.map { it as KdbOp.Write }
        assertContentEquals(byteArrayOf(0, 1, 2, 0xff.toByte()), set.value)
        assertEquals(KdbValueMode.SET, set.valueMode)
        assertEquals(KdbValueMode.CLEAR, clear.valueMode)
        assertEquals(KdbValueMode.KEEP, keep.valueMode)
        assertNull(keep.value)
        assertEquals(goValues, TransactionWireCodec.encode(tx).decodeToString())
    }

    @Test
    fun decodesGoPreconditions() {
        val tx = TransactionWireCodec.decode(goPreconditions.encodeToByteArray())
        assertEquals(
            listOf(
                KdbPrecondition(0, KdbPreconditionKind.EXPECT_CONTENT_HASH, KdbHash.fromHex("09".repeat(32))),
                KdbPrecondition(1, KdbPreconditionKind.EXPECT_ABSENT),
            ),
            tx.preconditions,
        )
        assertEquals(goPreconditions, TransactionWireCodec.encode(tx).decodeToString())
    }

    @Test
    fun refusesWhatItDoesNotKnow() {
        assertFailsWith<Exception> { TransactionWireCodec.decode(goValues.replace("\"clear\"", "\"merge\"").encodeToByteArray()) }
        assertFailsWith<Exception> { TransactionWireCodec.decode(goPreconditions.replace("EXPECT_ABSENT", "EXPECT_MAYBE").encodeToByteArray()) }
    }

    @Test
    fun aStoredOpCarriesItsValueWithoutAMode() {
        val stored = KdbOp.Write(KdbUuid(1L, 2L), "{}", value = byteArrayOf(9))
        val back = TransactionWireCodec.decode(TransactionWireCodec.encode(tx(stored))).operations[0] as KdbOp.Write
        assertEquals(KdbValueMode.KEEP, back.valueMode)
        assertContentEquals(byteArrayOf(9), back.value)
        assertEquals(KdbValueMode.SET, back.effectiveValueMode)
    }

    private fun tx(op: KdbOp) =
        KdbTransaction(KdbUuid(1L, 2L), KdbHash.fromHex("03".repeat(32)), listOf(op), KdbTimestamp.fromEpochMicros(1L), KdbUuid(3L, 4L))
}
