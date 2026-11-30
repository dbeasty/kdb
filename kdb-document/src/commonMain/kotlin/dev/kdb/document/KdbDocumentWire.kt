package dev.kdb.document

import dev.kdb.codec.schema.FieldSchema
import dev.kdb.codec.schema.FixedSchema
import dev.kdb.codec.schema.KdbType
import dev.kdb.codec.schema.KdbTypeRegistry
import dev.kdb.codec.schema.LogicalAnnotation
import dev.kdb.codec.schema.PhysicalKind
import dev.kdb.codec.schema.RecordSchema

internal object DocFqn {
    const val NS = "dev.kdb.document"
    const val HASH32 = "$NS.Hash32"
    const val DOCUMENT_BODY = "$NS.DocumentBody"
    const val OP_WRITE = "$NS.OpWrite"
    const val OP_DELETE = "$NS.OpDelete"
    const val OP_FILE_WRITE = "$NS.OpFileWrite"
    const val OP_SCHEMA_MIGRATION = "$NS.OpSchemaMigration"
    const val OP_ATTACHMENT_PUT = "$NS.OpAttachmentPut"
    const val OP_ATTACHMENT_DELETE = "$NS.OpAttachmentDelete"
    const val DOC_TREE_ENTRY = "$NS.DocumentTreeEntry"
    const val COMMIT_PAYLOAD = "$NS.CommitPayload"
    const val COMMIT_STUB_WIRE = "$NS.CommitStubWire"
}

private val uuidTy = KdbType.Primitive(PhysicalKind.FIXED, LogicalAnnotation.Uuid)

private val hashRef = KdbType.Ref(DocFqn.HASH32)

private val timestampTy =
    KdbType.Primitive(PhysicalKind.INT64, LogicalAnnotation.TimestampMicros(null))

private fun buildRegistry(): KdbTypeRegistry {
    val reg = KdbTypeRegistry.create()
    reg.registerFixed(
        FixedSchema(
            name = "Hash32",
            namespace = DocFqn.NS,
            size = 32,
        ),
    )
    val opWrite =
        RecordSchema(
            name = "OpWrite",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "docId", uuidTy),
                    FieldSchema(2, "patch", KdbType.Primitive(PhysicalKind.STRING)),
                    // The written document's value; omitted when it has none (Go: OpWrite field 3).
                    FieldSchema(3, "value", KdbType.Nullable(KdbType.Primitive(PhysicalKind.BYTES)), default = dev.kdb.codec.KdbValue.Null),
                ),
        )
    val opDelete =
        RecordSchema(
            name = "OpDelete",
            namespace = DocFqn.NS,
            fields = listOf(FieldSchema(1, "docId", uuidTy)),
        )
    val opFileWrite =
        RecordSchema(
            name = "OpFileWrite",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "path", KdbType.Primitive(PhysicalKind.STRING)),
                    FieldSchema(2, "blobHash", hashRef),
                ),
        )
    val opSchemaMigration =
        RecordSchema(
            name = "OpSchemaMigration",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "migrationId", uuidTy),
                    FieldSchema(2, "migrationPayload", KdbType.Primitive(PhysicalKind.STRING)),
                ),
        )
    // One attachment per record (docs/kdb-attachments-plan.md). Appended: a branch's position is its tag.
    val opAttachmentPut =
        RecordSchema(
            name = "OpAttachmentPut",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "docId", uuidTy),
                    FieldSchema(2, "attachmentId", uuidTy),
                    FieldSchema(3, "name", KdbType.Primitive(PhysicalKind.STRING)),
                    FieldSchema(4, "scheme", KdbType.Primitive(PhysicalKind.INT32)),
                    FieldSchema(5, "contentHash", hashRef),
                    FieldSchema(6, "size", KdbType.Primitive(PhysicalKind.INT64)),
                    FieldSchema(7, "mime", KdbType.Primitive(PhysicalKind.STRING)),
                ),
        )
    val opAttachmentDelete =
        RecordSchema(
            name = "OpAttachmentDelete",
            namespace = DocFqn.NS,
            fields = listOf(FieldSchema(1, "docId", uuidTy), FieldSchema(2, "attachmentId", uuidTy)),
        )
    reg.registerRecord(opWrite)
    reg.registerRecord(opDelete)
    reg.registerRecord(opFileWrite)
    reg.registerRecord(opSchemaMigration)
    reg.registerRecord(opAttachmentPut)
    reg.registerRecord(opAttachmentDelete)

    val kdbOpWire =
        KdbType.Union(
            listOf(
                KdbType.Ref(DocFqn.OP_WRITE),
                KdbType.Ref(DocFqn.OP_DELETE),
                KdbType.Ref(DocFqn.OP_FILE_WRITE),
                KdbType.Ref(DocFqn.OP_SCHEMA_MIGRATION),
                KdbType.Ref(DocFqn.OP_ATTACHMENT_PUT),
                KdbType.Ref(DocFqn.OP_ATTACHMENT_DELETE),
            ),
        )

    val documentBody =
        RecordSchema(
            name = "DocumentBody",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "id", uuidTy),
                    FieldSchema(2, "json", KdbType.Primitive(PhysicalKind.STRING)),
                    // The document's bounded opaque value; omitted when it has none, so a document
                    // without one hashes exactly as before (Go: DocumentBody field 3).
                    FieldSchema(3, "value", KdbType.Nullable(KdbType.Primitive(PhysicalKind.BYTES)), default = dev.kdb.codec.KdbValue.Null),
                ),
        )
    reg.registerRecord(documentBody)

    val treeEntry =
        RecordSchema(
            name = "DocumentTreeEntry",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "docId", uuidTy),
                    FieldSchema(2, "contentHash", hashRef),
                ),
        )
    reg.registerRecord(treeEntry)

    val commitPayload =
        RecordSchema(
            name = "CommitPayload",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "parentHashes", KdbType.Array(hashRef)),
                    FieldSchema(2, "namespaceId", KdbType.Primitive(PhysicalKind.STRING)),
                    FieldSchema(3, "transactionId", uuidTy),
                    FieldSchema(4, "timestamp", timestampTy),
                    FieldSchema(5, "authorNodeId", uuidTy),
                    FieldSchema(6, "operations", KdbType.Array(kdbOpWire)),
                    FieldSchema(7, "documentTreeHash", hashRef),
                    FieldSchema(
                        8,
                        "schemaHash",
                        KdbType.Nullable(hashRef),
                        default = dev.kdb.codec.KdbValue.Null,
                    ),
                    FieldSchema(9, "message", KdbType.Primitive(PhysicalKind.STRING)),
                    // The commit's attachment table root; omitted (null) when it has none, so a
                    // commit without attachments hashes as before.
                    FieldSchema(
                        10,
                        "attachmentTreeHash",
                        KdbType.Nullable(hashRef),
                        default = dev.kdb.codec.KdbValue.Null,
                    ),
                ),
        )
    reg.registerRecord(commitPayload)

    reg.registerRecord(
        RecordSchema(
            name = "CommitStubWire",
            namespace = DocFqn.NS,
            fields =
                listOf(
                    FieldSchema(1, "originalHash", hashRef),
                    FieldSchema(2, "archiveLocation", KdbType.Primitive(PhysicalKind.STRING)),
                    FieldSchema(3, "stubbedAt", timestampTy),
                ),
        ),
    )

    reg.freeze()
    return reg
}

private val documentWireRegistryLazy: KdbTypeRegistry by lazy { buildRegistry() }

/** Builtin wire registry for [KdbDocumentWireRegistry]. */
public fun KdbDocumentWireRegistry(): KdbTypeRegistry = documentWireRegistryLazy

/** Resolved types from [KdbDocumentWireRegistry]. */
public val DocumentBodyType: KdbType = KdbType.Ref(DocFqn.DOCUMENT_BODY)

public val CommitPayloadType: KdbType = KdbType.Ref(DocFqn.COMMIT_PAYLOAD)

public val KdbOpWireType: KdbType =
    KdbType.Union(
        listOf(
            KdbType.Ref(DocFqn.OP_WRITE),
            KdbType.Ref(DocFqn.OP_DELETE),
            KdbType.Ref(DocFqn.OP_FILE_WRITE),
            KdbType.Ref(DocFqn.OP_SCHEMA_MIGRATION),
        ),
    )

public val DocumentTreeWireType: KdbType = KdbType.Array(KdbType.Ref(DocFqn.DOC_TREE_ENTRY))

public val CommitStubWireType: KdbType = KdbType.Ref(DocFqn.COMMIT_STUB_WIRE)
