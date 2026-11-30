package dev.kdb.wire

import dev.kdb.document.KdbOp
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * A write's document value in the transaction JSON, as Go encodes it
 * (go/kdb/wire/transaction_codec_test.go transactionValueGolden): base64 under "value", with the
 * request's "valueMode". Kotlin reads "set" and stored values, and refuses a mode it cannot honour
 * rather than dropping it.
 */
class TransactionValueParityTest {
    private val goSetAndKeep =
        """{"id":"00000000-0000-0001-0000-000000000002","baseVersionHex":"0303030303030303030303030303030303030303030303030303030303030303","timestampMicros":1700000000000000,"authorNodeId":"00000000-0000-0003-0000-000000000004","operations":[{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{\"b\":\"x\"}","value":"AAEC/w==","valueMode":"set"},{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}"}]}"""

    @Test
    fun decodesGoValues() {
        val tx = TransactionWireCodec.decode(goSetAndKeep.encodeToByteArray())
        assertContentEquals(byteArrayOf(0, 1, 2, 0xff.toByte()), (tx.operations[0] as KdbOp.Write).value)
        assertNull((tx.operations[1] as KdbOp.Write).value)
        // Kotlin's own encoding round-trips the value.
        val back = TransactionWireCodec.decode(TransactionWireCodec.encode(tx))
        assertContentEquals(byteArrayOf(0, 1, 2, 0xff.toByte()), (back.operations[0] as KdbOp.Write).value)
    }

    @Test
    fun refusesAClearItCannotHonour() {
        val clear = goSetAndKeep.replace("""{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}"}""", """{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}","valueMode":"clear"}""")
        assertFailsWith<Exception> { TransactionWireCodec.decode(clear.encodeToByteArray()) }
    }
}
