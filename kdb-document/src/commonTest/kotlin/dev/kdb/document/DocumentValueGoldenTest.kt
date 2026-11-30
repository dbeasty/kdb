package dev.kdb.document

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.codec.encodeToBytes
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Document values (docs/kdb-document-value-and-batch-get-design.md §2), against the goldens of
 * go/kdb/document/document_value_test.go: Kotlin writes the same DocumentBody bytes and content
 * hash, and reads, re-encodes and hashes Go's commit to the same bytes.
 */
class DocumentValueGoldenTest {
    private val id = KdbUuid.fromString("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
    private val value = byteArrayOf(0, 1, 2, 0xff.toByte())

    private val bodyGolden = "26010f6f9619ff8b86d011b42d00cf4fc964ff0209097b2262223a2278227d030e0104000102ff"
    private val hashGolden = "52d172068fdaa24fc338947d63cd0af6cc9a4d9e0bf7862e779d4845e0d90cdc"
    private val noValueHashGolden = "340b166b16ccd581802d54c98ab567b766ecd60487d79ca9441bdc4f1f5b93af"
    private val commitGolden =
        "df01010a0101000000000000000000000000000000000000000000000000000000000000000209086170702f64617461030f00000000000000050000000000000000040500401e18240a0600050f00000000000000060000000000000000060a030026010f6f9619ff8b86d011b42d00cf4fc964ff0209097b2262223a2278227d030e0104000102ff001c010f000000000000000100000000000000020209077b2261223a317d0112010f00000000000000030000000000000000070fcd000000000000000000000000000000000000000000000000000000000000000909016d"
    private val commitGoldenHash = "fc294854cec9156b2df0217d743834d554bac7cbe7ae0dc5782cff23d34db0eb"

    private fun hex(s: String): ByteArray = ByteArray(s.length / 2) { s.substring(it * 2, it * 2 + 2).toInt(16).toByte() }

    private fun toHex(b: ByteArray): String = b.joinToString("") { (it.toInt() and 0xFF).toString(16).padStart(2, '0') }

    @Test
    fun documentBodyAndHashMatchGo() {
        val d = KdbDocument(id, """{"b":"x"}""", value)
        assertEquals(bodyGolden, toHex(d.toDocumentBodyValue().encodeToBytes(DocumentBodyType, KdbDocumentWireRegistry())))
        assertEquals(hashGolden, d.contentHash.toHex())
        assertEquals(noValueHashGolden, KdbDocument(id, """{"b":"x"}""").contentHash.toHex())
        // Empty is no value.
        assertEquals(noValueHashGolden, KdbDocument(id, """{"b":"x"}""", ByteArray(0)).contentHash.toHex())
    }

    @Test
    fun storedBodyFramingMatchesGo() {
        val d = KdbDocument(id, """{"b":"x"}""", value)
        assertEquals("00097b2262223a2278227d000102ff", toHex(KdbDocumentBody.encode(d)))
        assertEquals(d, KdbDocumentBody.decode(id, KdbDocumentBody.encode(d)))
        val plain = KdbDocument(id, """{"b":"x"}""")
        assertEquals("""{"b":"x"}""", KdbDocumentBody.encode(plain).decodeToString())
        assertEquals(plain, KdbDocumentBody.decode(id, KdbDocumentBody.encode(plain)))
        assertNull(KdbDocumentBody.split(byteArrayOf(0)))
        assertNull(KdbDocumentBody.split(byteArrayOf(0, 2, '{'.code.toByte(), '}'.code.toByte())))
    }

    @Test
    fun decodesAndReencodesGoCommitWithValue() {
        val c = KdbCommit.fromPayloadBytes(hex(commitGolden))
        assertEquals(commitGoldenHash, c.hash.toHex())
        val w = c.operations[0] as KdbOp.Write
        assertContentEquals(value, w.value)
        assertNull((c.operations[1] as KdbOp.Write).value)
        assertEquals(commitGolden, toHex(c.toPayloadBytes()))
        assertEquals(commitGoldenHash, computeCommitHash(c).toHex())
    }

    @Test
    fun buildsTheSameCommitAsGo() {
        val ops =
            listOf(
                KdbOp.Write(id, """{"b":"x"}""", value = value),
                KdbOp.Write(KdbUuid(1L, 2L), """{"a":1}"""),
                KdbOp.Delete(KdbUuid(3L, 0L)),
            )
        val parent = KdbHash(ByteArray(32).also { it[0] = 1 })
        val tree = KdbHash(ByteArray(32).also { it[0] = 0xcd.toByte() })
        val c =
            KdbCommit.build(
                listOf(parent), "app/data", KdbUuid(5L, 0L), KdbTimestamp.fromEpochMicros(1700000000000000L),
                KdbUuid(6L, 0L), ops, tree, null, "m",
            )
        assertEquals(commitGolden, toHex(c.toPayloadBytes()))
        assertEquals(commitGoldenHash, c.hash.toHex())
    }

    @Test
    fun valueIsADocumentFieldNotAMergedOne() {
        val d = KdbDocument(id, """{"b":"x"}""", value)
        assertContentEquals(value, d.merge("""{"c":1}""").value)
        val before = KdbDocument(id, """{"b":"x"}""", byteArrayOf(1))
        val onto = KdbDocument(id, """{"b":"x","z":2}""", byteArrayOf(2))
        assertContentEquals(byteArrayOf(3), KdbDocument(id, """{"b":"x"}""", byteArrayOf(3)).rebasedOnto(before, onto).value)
        assertContentEquals(byteArrayOf(2), KdbDocument(id, """{"b":"y"}""", byteArrayOf(1)).rebasedOnto(before, onto).value)
        assertNull(KdbDocument(id, """{"b":"x"}""").rebasedOnto(before, onto).value)
        // Equality is by content, and the value never reaches toString.
        assertEquals(d, KdbDocument(id, """{"b":"x"}""", value.copyOf()))
        assertNotEquals(d, KdbDocument(id, """{"b":"x"}"""))
        assertTrue("4 bytes" in d.toString())
        assertFalse("ff" in d.toString().substringAfter("value="))
    }
}
