package dev.kdb.wire

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.document.KdbPrecondition
import dev.kdb.document.KdbPreconditionKind
import dev.kdb.document.KdbTransaction
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

private val json = Json { ignoreUnknownKeys = true }

@Serializable
private data class WireKdbTransactionDto(
    val id: String,
    val baseVersionHex: String,
    val timestampMicros: Long,
    val authorNodeId: String,
    val operations: List<OpDto>,
    // Additive and omitted when empty, exactly as Go's transactionDto.Preconditions.
    val preconditions: List<PreconditionDto>? = null,
)

/** One entry of a transaction's preconditions (Go: preconditionDto); kind travels as its name. */
@Serializable
private data class PreconditionDto(
    // Always written, 0 included, as Go writes it.
    val opIndex: Int,
    val kind: String,
    val contentHashHex: String? = null,
)

public object TransactionWireCodec {
    public fun encode(transaction: KdbTransaction): ByteArray {
        val dto =
            WireKdbTransactionDto(
                id = transaction.id.toString(),
                baseVersionHex = transaction.baseVersion.toHex(),
                timestampMicros = transaction.timestamp.toEpochMicros(),
                authorNodeId = transaction.authorNodeId.toString(),
                operations = transaction.operations.map { it.toOpDto() },
                preconditions =
                    transaction.preconditions.map { p ->
                        PreconditionDto(
                            opIndex = p.opIndex,
                            kind = p.kind.name,
                            contentHashHex = p.contentHash?.takeIf { p.kind == KdbPreconditionKind.EXPECT_CONTENT_HASH }?.toHex(),
                        )
                    }.ifEmpty { null },
            )
        return json.encodeToString(dto).encodeToByteArray()
    }

    public fun decode(bytes: ByteArray): KdbTransaction {
        val dto = json.decodeFromString<WireKdbTransactionDto>(bytes.decodeToString())
        return KdbTransaction(
            id = KdbUuid.fromString(dto.id),
            baseVersion = KdbHash.fromHex(dto.baseVersionHex),
            operations = dto.operations.map { it.toKdbOp() },
            timestamp = KdbTimestamp.fromEpochMicros(dto.timestampMicros),
            authorNodeId = KdbUuid.fromString(dto.authorNodeId),
            preconditions =
                dto.preconditions.orEmpty().map { p ->
                    // An unrecognized kind is an error, never a silent EXPECT_ANY: a dropped
                    // assertion is precisely the lost update the precondition was preventing.
                    val kind =
                        KdbPreconditionKind.entries.firstOrNull { it.name == p.kind }
                            ?: throw IllegalArgumentException("kdb wire: unrecognized precondition kind \"${p.kind}\"")
                    val hash =
                        if (kind == KdbPreconditionKind.EXPECT_CONTENT_HASH) {
                            KdbHash.fromHex(p.contentHashHex ?: throw IllegalArgumentException("kdb wire: EXPECT_CONTENT_HASH without contentHashHex"))
                        } else {
                            null
                        }
                    KdbPrecondition(p.opIndex, kind, hash)
                },
        )
    }
}
