package dev.kdb.document

/**
 * A document version's stored body - its bytes as a blob store keeps them, keyed by content hash
 * (Go: go/kdb/document/body.go, same bytes). A body without a value is its JSON text alone, as it
 * always was; one with a value is `0x00 || uvarint(len(json)) || json || value`. A JSON object never
 * starts with 0x00, so the two forms are told apart without a version field.
 */
public object KdbDocumentBody {
    private const val VALUE_MARKER: Byte = 0

    /** [doc]'s stored body. */
    public fun encode(doc: KdbDocument): ByteArray {
        val json = doc.json.encodeToByteArray()
        val value = normalizeValue(doc.value) ?: return json
        val len = uvarint(json.size.toLong())
        return byteArrayOf(VALUE_MARKER) + len + json + value
    }

    /** The JSON text and value (null for none) of stored body [raw]; null if [raw] is malformed. */
    public fun split(raw: ByteArray): Pair<String, ByteArray?>? {
        if (raw.isEmpty() || raw[0] != VALUE_MARKER) return raw.decodeToString() to null
        var n = 0L
        var shift = 0
        var i = 1
        while (true) {
            if (i >= raw.size || shift > 63) return null
            val b = raw[i++].toInt() and 0xFF
            n = n or ((b and 0x7F).toLong() shl shift)
            if (b and 0x80 == 0) break
            shift += 7
        }
        if (n < 0 || n > raw.size - i) return null
        val end = i + n.toInt()
        if (end == raw.size) return null // a framed body always has a value
        return raw.copyOfRange(i, end).decodeToString() to raw.copyOfRange(end, raw.size)
    }

    /** The document [id] whose stored body is [raw], or null if [raw] is malformed. */
    public fun decode(
        id: dev.kdb.codec.KdbUuid,
        raw: ByteArray,
    ): KdbDocument? = split(raw)?.let { (json, value) -> KdbDocument(id, json, value) }

    private fun uvarint(v: Long): ByteArray {
        val out = ArrayList<Byte>()
        var x = v
        while (x >= 0x80) {
            out.add(((x and 0x7F) or 0x80).toByte())
            x = x ushr 7
        }
        out.add(x.toByte())
        return out.toByteArray()
    }
}
