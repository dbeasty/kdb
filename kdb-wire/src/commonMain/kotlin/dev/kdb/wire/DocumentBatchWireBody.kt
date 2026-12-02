package dev.kdb.wire

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbUuid

/*
 * Binary bodies of the batch point-read messages, matching go/kdb/wire/document_batch_ops.go
 * (appendDocumentBatchBody / decodeDocumentBatchBody) field for field. Like the attachment
 * messages they have no JSON form: every codec writes them as tag-2 bodies, and a client sends them
 * only to a server that agreed WIRE_FEATURE_DOC_GET_BATCH.
 *
 * As in Go, an empty string, zero integer, false and zero hash are omitted - but an id is a list
 * element and is always written, the all-zero id included.
 */

/** The peer serves DOCUMENT_GET_BATCH (Go's WireFeatureDocGetBatch). Only meaningful with
 * [WIRE_FEATURE_BINARY]. */
public const val WIRE_FEATURE_DOC_GET_BATCH: String = "doc-get-batch"

/** The peer reads and writes document values (Go's WireFeatureDocValues): Upsert's value and
 * valueMode, DocumentGetResult's and a batch entry's value, a transaction write's value and
 * valueMode, and TxCommit's raw op values. Only meaningful with [WIRE_FEATURE_BINARY]. A server acks
 * it whether or not its namespace has values on; a write of one to a namespace without is refused
 * with VALUE_TOO_LARGE. */
public const val WIRE_FEATURE_DOC_VALUES: String = "doc-values"

/** One write's document value carried beside its transaction (Go's wire.TxOpValue;
 * [WireMessage.TxCommit.opValues]). Never printed. */
public class WireTxOpValue(
    public val opIndex: Int,
    public val value: ByteArray,
) {
    override fun equals(other: Any?): Boolean = other is WireTxOpValue && opIndex == other.opIndex && value.contentEquals(other.value)

    override fun hashCode(): Int = 31 * opIndex + value.contentHashCode()

    override fun toString(): String = "WireTxOpValue(opIndex=$opIndex, value=${value.size} bytes)"
}

/** Whether two optional byte strings are the same, null and empty being the same. */
internal fun sameBytes(
    a: ByteArray?,
    b: ByteArray?,
): Boolean = if (a == null || a.isEmpty()) b == null || b.isEmpty() else b != null && a.contentEquals(b)

/** At most this many ids per batch (Go's MaxDocumentGetBatchIDs). */
public const val MAX_DOCUMENT_GET_BATCH_IDS: Int = 256

/** One id's answer in a DOCUMENT_GET_BATCH_RESULT (Go's wire.DocumentGetBatchEntry). [present] is
 * false for a document absent at the result's commit; [json] is empty when absent or hashes-only. */
public data class WireDocumentGetBatchEntry(
    val id: KdbUuid,
    val present: Boolean = false,
    val contentHash: KdbHash? = null,
    val json: String = "",
    /** The document's value (Go: DocumentGetBatchEntry.Value), null for none. Never printed. */
    val value: ByteArray? = null,
) {
    override fun equals(other: Any?): Boolean =
        other is WireDocumentGetBatchEntry && id == other.id && present == other.present && contentHash == other.contentHash &&
            json == other.json && (value ?: ByteArray(0)).contentEquals(other.value ?: ByteArray(0))

    override fun hashCode(): Int = 31 * (31 * id.hashCode() + json.hashCode()) + present.hashCode()

    override fun toString(): String =
        "WireDocumentGetBatchEntry(id=$id, present=$present, contentHash=$contentHash, json=$json, value=${value?.let { "${it.size} bytes" } ?: "none"})"
}

/** Whether [type] is one of the always-binary batch-read messages. */
internal fun documentBatchBinaryForm(type: WireMessageType): Boolean =
    type == WireMessageType.DOCUMENT_GET_BATCH || type == WireMessageType.DOCUMENT_GET_BATCH_RESULT

private fun BinWriter.listUuid(field: Int, id: KdbUuid) {
    val out = ByteArray(16)
    for (i in 0 until 8) {
        out[i] = (id.msb ushr (56 - 8 * i)).toByte()
        out[8 + i] = (id.lsb ushr (56 - 8 * i)).toByte()
    }
    bytesField(field, out)
}

private fun BinReader.uuid16(wireType: Int): KdbUuid {
    val p = bytes(wireType)
    if (p.size != 16) throw WireDecodeException("malformed binary body: uuid is not 16 bytes")
    var msb = 0L
    var lsb = 0L
    for (i in 0 until 8) {
        msb = (msb shl 8) or (p[i].toLong() and 0xFF)
        lsb = (lsb shl 8) or (p[8 + i].toLong() and 0xFF)
    }
    return KdbUuid(msb, lsb)
}

private fun BinReader.hash32(wireType: Int): KdbHash {
    val p = bytes(wireType)
    if (p.size != 32) throw WireDecodeException("malformed binary body: hash is not 32 bytes")
    return KdbHash.fromBytes(p)
}

/** Writes [message]'s body to [w] if it is a batch-read message; false otherwise. */
internal fun encodeDocumentBatchBody(w: BinWriter, message: WireMessage): Boolean {
    when (val m = message) {
        is WireMessage.DocumentGetBatch -> {
            w.string(1, m.namespace)
            for (id in m.ids) w.listUuid(2, id)
            w.string(3, m.minCommit)
            w.bool(4, m.hashesOnly)
        }
        is WireMessage.DocumentGetBatchResult -> {
            w.string(1, m.namespace)
            w.string(2, m.commitHex)
            for (e in m.entries) {
                w.nested(3) {
                    listUuid(1, e.id)
                    bool(2, e.present)
                    val h = e.contentHash
                    if (e.present && h != null && !h.bytes.all { it == 0.toByte() }) bytesField(3, h.bytes)
                    string(4, e.json)
                    e.value?.let { bytes(5, it) }
                }
            }
            w.string(4, m.error ?: "")
            w.string(5, m.errorCode ?: "")
            w.int(6, m.retryAfterMs.toLong())
        }
        else -> return false
    }
    return true
}

internal fun decodeDocumentBatchBody(header: WireHeader, r: BinReader): WireMessage? =
    when (header.messageType) {
        WireMessageType.DOCUMENT_GET_BATCH -> {
            var namespace = ""
            val ids = ArrayList<KdbUuid>()
            var minCommit = ""
            var hashesOnly = false
            r.forEachField { f, wt ->
                when (f) {
                    1 -> namespace = r.string(wt)
                    2 -> ids.add(r.uuid16(wt))
                    3 -> minCommit = r.string(wt)
                    4 -> hashesOnly = r.long(wt) != 0L
                    else -> return@forEachField false
                }
                true
            }
            WireMessage.DocumentGetBatch(header, namespace, ids, minCommit, hashesOnly)
        }
        WireMessageType.DOCUMENT_GET_BATCH_RESULT -> {
            var namespace = ""
            var commitHex = ""
            val entries = ArrayList<WireDocumentGetBatchEntry>()
            var error: String? = null
            var errorCode: String? = null
            var retryAfterMs = 0
            r.forEachField { f, wt ->
                when (f) {
                    1 -> namespace = r.string(wt)
                    2 -> commitHex = r.string(wt)
                    3 -> {
                        val e = r.nested(wt)
                        var id = KdbUuid(0L, 0L)
                        var present = false
                        var hash: KdbHash? = null
                        var json = ""
                        var value: ByteArray? = null
                        e.forEachField { ef, ewt ->
                            when (ef) {
                                1 -> id = e.uuid16(ewt)
                                2 -> present = e.long(ewt) != 0L
                                3 -> hash = e.hash32(ewt)
                                4 -> json = e.string(ewt)
                                5 -> value = e.bytes(ewt).takeIf { it.isNotEmpty() }
                                else -> return@forEachField false
                            }
                            true
                        }
                        entries.add(WireDocumentGetBatchEntry(id, present, hash, json, value))
                    }
                    4 -> error = r.string(wt)
                    5 -> errorCode = r.string(wt)
                    6 -> retryAfterMs = r.int(wt)
                    else -> return@forEachField false
                }
                true
            }
            WireMessage.DocumentGetBatchResult(header, namespace, commitHex, entries, error, errorCode, retryAfterMs)
        }
        else -> null
    }
