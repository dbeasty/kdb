package dev.kdb.wire

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbUuid
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbValueMode
import dev.kdb.document.normalizeValue
import kotlin.io.encoding.Base64
import kotlin.io.encoding.ExperimentalEncodingApi
import dev.kdb.index.IndexHint
import dev.kdb.index.IndexHintAction
import dev.kdb.index.IndexKey
import dev.kdb.index.IndexType

@OptIn(ExperimentalEncodingApi::class)
internal fun KdbOp.toOpDto(): OpDto =
    when (this) {
        is KdbOp.Write ->
            OpDto(
                kind = "write",
                docId = docId.toString(),
                patch = patch,
                replace = replace,
                value = normalizeValue(value)?.let { Base64.encode(it) },
                // Only a request's mode travels; a stored op (value, mode keep) carries its value alone.
                valueMode = valueMode.wireName.ifEmpty { null },
            )
        is KdbOp.Delete ->
            OpDto(
                kind = "delete",
                docId = docId.toString(),
            )
        is KdbOp.FileWrite ->
            OpDto(
                kind = "fileWrite",
                path = path,
                blobHashHex = blobHash.toHex(),
            )
        is KdbOp.SchemaMigration ->
            OpDto(
                kind = "schemaMigration",
                migrationId = migrationId.toString(),
                migrationPayload = migrationPayload,
            )
        is KdbOp.AttachmentPut ->
            OpDto(
                kind = "attachmentPut",
                docId = docId.toString(),
                attachmentId = attachmentId.toString(),
                name = name,
                scheme = scheme,
                blobHashHex = contentHash.toHex(),
                size = size,
                mime = mime,
            )
        is KdbOp.AttachmentDelete ->
            OpDto(kind = "attachmentDelete", docId = docId.toString(), attachmentId = attachmentId.toString())
    }

@OptIn(ExperimentalEncodingApi::class)
internal fun OpDto.toKdbOp(): KdbOp =
    when (kind) {
        "write" ->
            KdbOp.Write(
                docId = KdbUuid.fromString(docId ?: error("write missing docId")),
                patch = patch ?: error("write missing patch"),
                replace = replace,
                // A stored op carries its value with no mode; a request says set or clear. A mode
                // this build does not know is refused, never a silent keep (Go: ParseValueMode).
                value = value?.let { normalizeValue(Base64.decode(it)) },
                valueMode = KdbValueMode.fromWireName(valueMode),
            )
        "delete" ->
            KdbOp.Delete(
                docId = KdbUuid.fromString(docId ?: error("delete missing docId")),
            )
        "fileWrite" ->
            KdbOp.FileWrite(
                path = path ?: error("fileWrite missing path"),
                blobHash = KdbHash.fromHex(blobHashHex ?: error("fileWrite missing blobHash")),
            )
        "schemaMigration" ->
            KdbOp.SchemaMigration(
                migrationId = KdbUuid.fromString(migrationId ?: error("schemaMigration missing id")),
                migrationPayload = migrationPayload ?: error("schemaMigration missing payload"),
            )
        "attachmentPut" ->
            KdbOp.AttachmentPut(
                docId = KdbUuid.fromString(docId ?: error("attachmentPut missing docId")),
                attachmentId = KdbUuid.fromString(attachmentId ?: error("attachmentPut missing attachmentId")),
                name = name ?: error("attachmentPut missing name"),
                scheme = scheme?.takeIf { it in 0..255 } ?: error("attachmentPut missing scheme"),
                contentHash = KdbHash.fromHex(blobHashHex ?: error("attachmentPut missing contentHash")),
                size = size?.takeIf { it >= 0 } ?: error("attachmentPut missing size"),
                mime = mime ?: error("attachmentPut missing mime"),
            )
        "attachmentDelete" ->
            KdbOp.AttachmentDelete(
                docId = KdbUuid.fromString(docId ?: error("attachmentDelete missing docId")),
                attachmentId = KdbUuid.fromString(attachmentId ?: error("attachmentDelete missing attachmentId")),
            )
        else -> error("unknown op kind: $kind")
    }

internal fun IndexHint.toHintDto(): IndexHintDto =
    IndexHintDto(
        indexId = indexId.toString(),
        fieldName = fieldName,
        indexType = type.name,
        action = action.name,
        docId = docId.toString(),
        key = key?.let { indexKeyLabel(it) },
        commitHashHex = commitHash.toHex(),
    )

internal fun IndexHintDto.toIndexHint(): IndexHint =
    IndexHint(
        indexId = KdbUuid.fromString(indexId),
        fieldName = fieldName,
        type = IndexType.valueOf(indexType),
        action = IndexHintAction.valueOf(action),
        docId = KdbUuid.fromString(docId),
        key = null,
        commitHash = KdbHash.fromHex(commitHashHex),
    )

private fun indexKeyLabel(key: IndexKey): String =
    when (key) {
        IndexKey.NullKey -> "null"
        is IndexKey.BoolKey -> key.value.toString()
        is IndexKey.Int32Key -> key.value.toString()
        is IndexKey.Int64Key -> key.value.toString()
        is IndexKey.Float64Key -> key.value.toString()
        is IndexKey.TimestampKey -> key.epochMillis.toString()
        is IndexKey.StringKey -> key.value
        is IndexKey.UuidKey -> key.id.toString()
        is IndexKey.VectorKey -> "vector"
        is IndexKey.CompositeKey -> "composite"
    }
