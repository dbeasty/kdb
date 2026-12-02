package dev.kdb.wire

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * The document-value wire fields ([WIRE_FEATURE_DOC_VALUES]) against go/kdb/wire/
 * document_value_frames_test.go, which pins the same hex: Upsert's value and valueMode (binary 5/6),
 * DocumentGetResult's value (8), TxCommit's raw op values (4), and the JSON forms of the first three.
 * Kotlin decodes Go's frames to the same messages and encodes them back to the same bytes.
 */
class DocumentValueWireTest {
    private val json = defaultWireCodec(PayloadEncoding.JSON)
    private val binary = json.withWireFeatures(listOf(WIRE_FEATURE_BINARY))
    private val docId = "6f9619ff-8b86-d011-b42d-00cf4fc964ff"
    private val value = byteArrayOf(0, 1, 2, 0xff.toByte())

    private fun hex(s: String): ByteArray = ByteArray(s.length / 2) { s.substring(it * 2, it * 2 + 2).toInt(16).toByte() }

    private fun toHex(b: ByteArray): String = b.joinToString("") { (it.toInt() and 0xFF).toString(16).padStart(2, '0') }

    private fun hdr(
        type: WireMessageType,
        correlationId: Int,
        hex: String,
    ): WireHeader = WireHeader(type, KDB_WIRE_PROTOCOL_VERSION, correlationId, hex.length / 2 - 12)

    private val upsertSet =
        "530000001600010015000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a097b2262223a2278227d2a04000102ff3203736574"
    private val upsertClear =
        "480000001600010016000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a027b7d3205636c656172"
    private val getResult =
        "520000001500010017000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a097b2262223a2278227d220261624204000102ff"
    private val txCommit = "2b0000001100010018000000020a086170702f646174611201731a027b7d2204120200ff22050803120107"
    private val upsertSetJson =
        "ab0000001600010015000000017b226b696e64223a22757073657274222c22757073657274223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b5c22625c223a5c22785c227d222c2276616c7565223a22414145432f773d3d222c2276616c75654d6f6465223a22736574227d7d"
    private val upsertClearJson =
        "8f0000001600010016000000017b226b696e64223a22757073657274222c22757073657274223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b7d222c2276616c75654d6f6465223a22636c656172227d7d"
    private val getResultJson =
        "c00000001500010017000000017b226b696e64223a22646f63756d656e74476574526573756c74222c22646f63756d656e74476574526573756c74223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b5c22625c223a5c22785c227d222c2276616c7565223a22414145432f773d3d222c22636f6d6d6974486578223a226162227d7d"

    private fun binaryFrames(): List<Pair<String, WireMessage>> =
        listOf(
            upsertSet to WireMessage.Upsert(hdr(WireMessageType.UPSERT, 21, upsertSet), "app/data", docId, """{"b":"x"}""", value, "set"),
            upsertClear to WireMessage.Upsert(hdr(WireMessageType.UPSERT, 22, upsertClear), "app/data", docId, "{}", null, "clear"),
            getResult to
                WireMessage.DocumentGetResult(
                    hdr(WireMessageType.DOCUMENT_GET_RESULT, 23, getResult), "app/data", docId, """{"b":"x"}""", "ab", value = value,
                ),
            txCommit to
                WireMessage.TxCommit(
                    hdr(WireMessageType.TX_COMMIT, 24, txCommit), "app/data", "s", "{}".encodeToByteArray(),
                    listOf(WireTxOpValue(0, byteArrayOf(0, 0xff.toByte())), WireTxOpValue(3, byteArrayOf(7))),
                ),
        )

    @Test
    fun binaryFramesMatchGoByteForByte() {
        for ((frame, want) in binaryFrames()) {
            assertEquals(want, json.decode(hex(frame)), frame)
            assertEquals(frame, toHex(binary.encode(want)))
        }
    }

    @Test
    fun decodesGoJsonForms() {
        val set = json.decode(hex(upsertSetJson)) as WireMessage.Upsert
        assertContentEquals(value, set.value)
        assertEquals("set", set.valueMode)
        val clear = json.decode(hex(upsertClearJson)) as WireMessage.Upsert
        assertEquals("clear", clear.valueMode)
        assertEquals(null, clear.value)
        val got = json.decode(hex(getResultJson)) as WireMessage.DocumentGetResult
        assertContentEquals(value, got.value)
        assertEquals("""{"b":"x"}""", got.json)
        // Kotlin's own JSON round-trips them.
        for (m in listOf(set, clear, got)) assertEquals(m, json.decode(json.encode(m)))
    }

    @Test
    fun opValuesHaveNoJsonForm() {
        val (_, commit) = binaryFrames()[3]
        assertFailsWith<WireDecodeException> { json.encode(commit) }
    }

    @Test
    fun valuesAreNeverPrinted() {
        val m = WireMessage.Upsert(hdr(WireMessageType.UPSERT, 1, "00".repeat(12)), "n", docId, "{}", byteArrayOf(0x5a, 0x5a), "set")
        assertTrue("2 bytes" in m.toString())
        assertTrue("90" !in m.toString().substringAfter("value="))
    }

    @Test
    fun docValuesIsAgreedOnlyWithBinary() {
        assertTrue(WIRE_FEATURE_DOC_VALUES in SUPPORTED_WIRE_FEATURES)
        assertEquals(listOf(WIRE_FEATURE_BINARY, WIRE_FEATURE_DOC_VALUES), negotiateWireFeatures(listOf(WIRE_FEATURE_DOC_VALUES, WIRE_FEATURE_BINARY)))
        assertEquals(emptyList(), negotiateWireFeatures(listOf(WIRE_FEATURE_DOC_VALUES)))
    }
}
