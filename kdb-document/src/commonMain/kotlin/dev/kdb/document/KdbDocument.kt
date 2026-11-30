package dev.kdb.document

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbUuid
import dev.kdb.codec.KdbValue
import dev.kdb.codec.encodeToBytes
import dev.kdb.codec.toUuidVal
import dev.kdb.codec.toKdbUuid
import dev.kdb.document.internal.sha256Digest
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlin.LazyThreadSafetyMode

/**
 * A KDB document: stable identity + canonical JSON object text, plus an optional bounded opaque
 * [value] (Go: Document.Value; docs/kdb-document-value-and-batch-get-design.md). The value is in the
 * content hash, written and read with the JSON, never merged, and invisible to SQL. Null and empty
 * are the same: no value. It is never printed: [toString] shows only its length.
 */
public data class KdbDocument(
    public val id: KdbUuid,
    public val json: String,
    public val value: ByteArray? = null,
) {
    override fun equals(other: Any?): Boolean =
        other is KdbDocument && id == other.id && json == other.json && sameValue(value, other.value)

    override fun hashCode(): Int = 31 * (31 * id.hashCode() + json.hashCode()) + (value?.takeIf { it.isNotEmpty() }?.contentHashCode() ?: 0)

    override fun toString(): String = "KdbDocument(id=$id, json=$json, value=${value?.let { "${it.size} bytes" } ?: "none"})"

    private val contentHashLazy =
        lazy(LazyThreadSafetyMode.PUBLICATION) {
            computeContentHash(this)
        }

    public val contentHash: KdbHash
        get() = contentHashLazy.value

    public fun toDocumentBodyValue(): KdbValue {
        val fields = mutableMapOf<Int, KdbValue>(1 to id.toUuidVal(), 2 to KdbValue.StringVal(json))
        val v = value
        fields[3] = if (v != null && v.isNotEmpty()) KdbValue.BytesVal(v) else KdbValue.Null
        return KdbValue.RecordVal(fields)
    }

    public fun merge(patchJson: String): KdbDocument {
        val baseEl =
            try {
                jsonParser.parseToJsonElement(json)
            } catch (e: Throwable) {
                throw DocumentDecodeException("invalid document json", docId = id, cause = e)
            }
        val patchEl =
            try {
                jsonParser.parseToJsonElement(patchJson)
            } catch (e: Throwable) {
                throw DocumentDecodeException("invalid patch json", docId = id, cause = e)
            }
        if (baseEl !is JsonObject) {
            throw DocumentDecodeException("document root must be a JSON object", docId = id)
        }
        if (patchEl !is JsonObject) {
            throw DocumentDecodeException("patch root must be a JSON object", docId = id)
        }
        val merged =
            buildJsonObject {
                for ((k, v) in baseEl) {
                    put(k, v)
                }
                for ((k, v) in patchEl) {
                    put(k, v)
                }
            }
        // A merge patch is JSON only: the value is carried over untouched.
        return KdbDocument(id, jsonParser.encodeToString(JsonObject.serializer(), merged), value)
    }

    /**
     * Carries the root-level change from [before] to this document over onto [onto]: keys this
     * document added or changed take its value, keys it dropped are removed, and every other key
     * keeps [onto]'s value. [onto]'s key order is kept and new keys follow in this document's order
     * (as [merge] orders them). A null [before] is a creation, so every key counts as changed; a
     * null [onto] is an empty document. Values are compared by their JSON text, as Go compares
     * them, so both engines agree on what changed. Go: Document.RebasedOnto.
     *
     * A logged write is the whole stored document, so this is how a merge re-applies one branch's
     * write without overwriting the other branch's concurrent changes to other fields.
     */
    public fun rebasedOnto(
        before: KdbDocument?,
        onto: KdbDocument?,
    ): KdbDocument {
        val after = parseObject(json, "invalid document json")
        val prev = before?.let { parseObject(it.json, "invalid base document json") } ?: JsonObject(emptyMap())
        val target = onto?.let { parseObject(it.json, "invalid target document json") } ?: JsonObject(emptyMap())
        val rebased =
            buildJsonObject {
                for ((k, v) in target) {
                    when {
                        k !in after -> if (k !in prev) put(k, v)
                        changed(after[k], prev[k]) -> put(k, after.getValue(k))
                        else -> put(k, v)
                    }
                }
                for ((k, v) in after) {
                    if (k !in target && changed(v, prev[k])) put(k, v)
                }
            }
        // The value is one more root-level field: ours if we changed it, otherwise onto's.
        val rebasedValue = if (!sameValue(value, before?.value)) value else onto?.value
        return KdbDocument(id, jsonParser.encodeToString(JsonObject.serializer(), rebased), normalizeValue(rebasedValue))
    }

    /** An absent value differs from every present one, JSON null included. */
    private fun changed(
        a: JsonElement?,
        b: JsonElement?,
    ): Boolean = if (a == null || b == null) (a == null) != (b == null) else a.toString() != b.toString()

    private fun parseObject(
        text: String,
        what: String,
    ): JsonObject {
        val el =
            try {
                jsonParser.parseToJsonElement(text)
            } catch (e: Throwable) {
                throw DocumentDecodeException(what, docId = id, cause = e)
            }
        return el as? JsonObject ?: throw DocumentDecodeException("document root must be a JSON object", docId = id)
    }

    public fun withJson(newJson: String): KdbDocument {
        validateObjectJson(newJson)
        return KdbDocument(id, newJson, value)
    }

    public companion object {
        private val jsonParser =
            Json {
                ignoreUnknownKeys = true
            }

        public fun fromJson(json: String): KdbDocument {
            validateObjectJson(json)
            return KdbDocument(KdbUuid.random(), json)
        }

        public fun fromJson(
            id: KdbUuid,
            json: String,
        ): KdbDocument {
            validateObjectJson(json)
            return KdbDocument(id, json)
        }

        public fun fromDocumentBodyValue(value: KdbValue): KdbDocument {
            val rec = value as? KdbValue.RecordVal ?: throw DocumentDecodeException("expected DocumentBody record")
            val idVal =
                rec.fields[1] as? KdbValue.UuidVal
                    ?: throw DocumentDecodeException("DocumentBody missing id")
            val js =
                (rec.fields[2] as? KdbValue.StringVal)?.v
                    ?: throw DocumentDecodeException("DocumentBody missing json")
            try {
                validateObjectJson(js)
            } catch (e: DocumentDecodeException) {
                throw DocumentDecodeException(e.message ?: "bad json", docId = idVal.toKdbUuid(), cause = e)
            }
            val v =
                when (val f = rec.fields[3]) {
                    null, KdbValue.Null -> null
                    is KdbValue.BytesVal -> normalizeValue(f.v)
                    else -> throw DocumentDecodeException("DocumentBody value must be bytes", docId = idVal.toKdbUuid())
                }
            return KdbDocument(idVal.toKdbUuid(), js, v)
        }

        private fun validateObjectJson(json: String) {
            val el =
                try {
                    jsonParser.parseToJsonElement(json)
                } catch (e: Throwable) {
                    throw DocumentDecodeException("invalid json", cause = e)
                }
            if (el !is JsonObject) {
                throw DocumentDecodeException("root must be a JSON object")
            }
        }
    }
}

/** SHA-256 of canonical Layer 0 `DocumentBody` bytes. */
public fun computeContentHash(doc: KdbDocument): KdbHash {
    val reg = KdbDocumentWireRegistry()
    val bytes = doc.toDocumentBodyValue().encodeToBytes(DocumentBodyType, reg)
    return KdbHash.fromBytes(sha256Digest(bytes))
}

/** A zero-length value is no value (Go: NormalizeValue). */
public fun normalizeValue(v: ByteArray?): ByteArray? = if (v == null || v.isEmpty()) null else v

/** Whether two values are the same, null and empty being the same. */
internal fun sameValue(
    a: ByteArray?,
    b: ByteArray?,
): Boolean = (normalizeValue(a) ?: EMPTY_VALUE).contentEquals(normalizeValue(b) ?: EMPTY_VALUE)

private val EMPTY_VALUE = ByteArray(0)
