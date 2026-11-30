package dev.kdb.wire

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbUuid
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Batch point-read messages (0x58-0x59). The samples and golden frames are ported from
 * go/kdb/wire/document_batch_ops_test.go (documentBatchSamples / documentBatchGoldenFrames): Kotlin
 * must decode each frame to the same message and encode it to the same bytes.
 */
class DocumentBatchWireTest {
    private fun hex(s: String): ByteArray = ByteArray(s.length / 2) { s.substring(it * 2, it * 2 + 2).toInt(16).toByte() }

    private fun toHex(b: ByteArray): String = b.joinToString("") { (it.toInt() and 0xFF).toString(16).padStart(2, '0') }

    private fun repeatHash(b: Int): KdbHash = KdbHash(ByteArray(32) { b.toByte() })

    private fun h(corr: Int, type: WireMessageType): WireHeader = WireHeader(type, KDB_WIRE_PROTOCOL_VERSION, corr, 0)

    private val a = KdbUuid.fromString("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
    private val b = KdbUuid.fromString("0b6f3c1e-2a4d-4e8f-9a1b-3c5d7e9f1a2b")
    private val c = KdbUuid.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff")
    private val z = KdbUuid(0L, 0L)

    private fun samples(): List<WireMessage> =
        listOf(
            WireMessage.DocumentGetBatch(h(1, WireMessageType.DOCUMENT_GET_BATCH), "vault/items", listOf(a, b, c, z), repeatHash(3).toHex()),
            WireMessage.DocumentGetBatchResult(
                h(1, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/items", repeatHash(4).toHex(),
                listOf(
                    WireDocumentGetBatchEntry(a, true, repeatHash(7), """{"b":"x"}"""),
                    WireDocumentGetBatchEntry(b),
                    WireDocumentGetBatchEntry(c, true, repeatHash(8), "{}"),
                    WireDocumentGetBatchEntry(z),
                ),
            ),
            WireMessage.DocumentGetBatch(h(2, WireMessageType.DOCUMENT_GET_BATCH), "vault/items", listOf(a, a), hashesOnly = true),
            WireMessage.DocumentGetBatchResult(
                h(2, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/items", repeatHash(4).toHex(),
                listOf(WireDocumentGetBatchEntry(a, true, repeatHash(7)), WireDocumentGetBatchEntry(a, true, repeatHash(7))),
            ),
            WireMessage.DocumentGetBatch(h(3, WireMessageType.DOCUMENT_GET_BATCH), "vault/items"),
            WireMessage.DocumentGetBatchResult(
                h(3, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/items",
                error = "batch of 257 ids exceeds 256", errorCode = "RESOURCE_EXHAUSTED",
            ),
            WireMessage.DocumentGetBatchResult(
                h(4, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/items", error = "busy", errorCode = "BUSY", retryAfterMs = 50,
            ),
            WireMessage.DocumentGetBatchResult(
                h(6, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/never",
                error = "kdb server: unknown namespace: vault/never", errorCode = WireErrorCodes.NAMESPACE_NOT_FOUND,
            ),
            WireMessage.DocumentGetBatchResult(
                h(5, WireMessageType.DOCUMENT_GET_BATCH_RESULT), "vault/items", repeatHash(4).toHex(),
                listOf(WireDocumentGetBatchEntry(a, true, repeatHash(9), """{"b":"x"}""", byteArrayOf(0, 1, 2, 0xff.toByte()))),
            ),
        )

    private val golden =
        listOf(
            "a40000005800010001000000020a0b7661756c742f6974656d7312106f9619ff8b86d011b42d00cf4fc964ff12100b6f3c1e2a4d4e8f9a1b3c5d7e9f1a2b1210ffffffffffffffffffffffffffffffff1210000000000000000000000000000000001a4030333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033",
            "030100005900010001000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a410a106f9619ff8b86d011b42d00cf4fc964ff10011a20070707070707070707070707070707070707070707070707070707070707070722097b2262223a2278227d1a120a100b6f3c1e2a4d4e8f9a1b3c5d7e9f1a2b1a3a0a10ffffffffffffffffffffffffffffffff10011a20080808080808080808080808080808080808080808080808080808080808080822027b7d1a120a1000000000000000000000000000000000",
            "400000005800010002000000020a0b7661756c742f6974656d7312106f9619ff8b86d011b42d00cf4fc964ff12106f9619ff8b86d011b42d00cf4fc964ff2001",
            "cc0000005900010002000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a360a106f9619ff8b86d011b42d00cf4fc964ff10011a2007070707070707070707070707070707070707070707070707070707070707071a360a106f9619ff8b86d011b42d00cf4fc964ff10011a200707070707070707070707070707070707070707070707070707070707070707",
            "1a0000005800010003000000020a0b7661756c742f6974656d73",
            "4c0000005900010003000000020a0b7661756c742f6974656d73221c6261746368206f6620323537206964732065786365656473203235362a125245534f555243455f455848415553544544",
            "280000005900010004000000020a0b7661756c742f6974656d732204627573792a04425553593032",
            "5b0000005900010006000000020a0b7661756c742f6e65766572222a6b6462207365727665723a20756e6b6e6f776e206e616d6573706163653a207661756c742f6e657665722a134e414d4553504143455f4e4f545f464f554e44",
            "a50000005900010005000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a470a106f9619ff8b86d011b42d00cf4fc964ff10011a20090909090909090909090909090909090909090909090909090909090909090922097b2262223a2278227d2a04000102ff",
        )

    /** The decoded header carries the payload length; the samples' headers leave it zero. An
     * absent error decodes as null, as the samples write it. */
    private fun withLength(m: WireMessage, frame: ByteArray): WireMessage {
        val hd = m.header.copy(payloadLength = frame.size - 12)
        return when (m) {
            is WireMessage.DocumentGetBatch -> m.copy(header = hd)
            is WireMessage.DocumentGetBatchResult -> m.copy(header = hd)
            else -> error("not a batch message")
        }
    }

    @Test
    fun codesMatchGo() {
        assertEquals(WireMessageType.DOCUMENT_GET_BATCH, WireMessageType.fromCode(0x58.toShort()))
        assertEquals(WireMessageType.DOCUMENT_GET_BATCH_RESULT, WireMessageType.fromCode(0x59.toShort()))
        assertEquals("doc-get-batch", WIRE_FEATURE_DOC_GET_BATCH)
        assertTrue(WIRE_FEATURE_DOC_GET_BATCH in SUPPORTED_WIRE_FEATURES)
        assertEquals(256, MAX_DOCUMENT_GET_BATCH_IDS)
        assertEquals("NAMESPACE_NOT_FOUND", WireErrorCodes.NAMESPACE_NOT_FOUND)
        assertEquals("VALUE_TOO_LARGE", WireErrorCodes.VALUE_TOO_LARGE)
    }

    @Test
    fun encodesGoGoldenFrames() {
        val samples = samples()
        assertEquals(golden.size, samples.size)
        for (codec in listOf(defaultWireCodec(PayloadEncoding.JSON), defaultWireCodec().withWireFeatures(SUPPORTED_WIRE_FEATURES))) {
            for ((i, msg) in samples.withIndex()) {
                assertEquals(golden[i], toHex(codec.encode(msg)), "${msg.header.messageType} #$i")
            }
        }
    }

    @Test
    fun decodesGoGoldenFrames() {
        val codec = defaultWireCodec()
        for ((i, msg) in samples().withIndex()) {
            val frame = hex(golden[i])
            val decoded = codec.decode(frame)
            assertEquals(withLength(msg, frame), decoded, "${msg.header.messageType} #$i")
            assertEquals(golden[i], toHex(codec.encode(decoded)))
        }
    }
}
