package dev.kdb.document

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid

/**
 * In-flight transaction (not persisted until part of a [KdbCommit]).
 */
public data class KdbTransaction(
    val id: KdbUuid,
    val baseVersion: KdbHash,
    val operations: List<KdbOp>,
    val timestamp: KdbTimestamp,
    val authorNodeId: KdbUuid,
    val resultVersion: KdbHash? = null,
    /**
     * Per-operation assertions about the state each write lands on, checked against the tree the
     * transaction commits onto, inside the write gate (Go: Transaction.Preconditions). Not part of
     * the commit.
     */
    val preconditions: List<KdbPrecondition> = emptyList(),
)

/** The assertion a write makes about its document's state when it lands (Go: PreconditionKind). The
 * names are the wire's. */
public enum class KdbPreconditionKind {
    EXPECT_ANY,
    EXPECT_ABSENT,
    EXPECT_PRESENT,
    EXPECT_CONTENT_HASH,
}

/** One operation's assertion about the document it writes over (Go: document.Precondition).
 * [contentHash] is set for [KdbPreconditionKind.EXPECT_CONTENT_HASH] only. */
public data class KdbPrecondition(
    val opIndex: Int,
    val kind: KdbPreconditionKind,
    val contentHash: KdbHash? = null,
)
