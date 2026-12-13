package dev.kdb.server

import dev.kdb.auth.Principal
import dev.kdb.codec.KdbHash
import dev.kdb.query.hybrid.CheckoutHandle
import dev.kdb.query.hybrid.ReadConsistency
import dev.kdb.transaction.TransactionBuilder

public data class SessionId(val value: String)

public data class KdbSession(
    val id: SessionId,
    val namespaceId: String,
    var baseVersion: KdbHash,
    var readPin: KdbHash?,
    var readConsistency: ReadConsistency,
    var pending: TransactionBuilder?,
    var sessionCheckout: CheckoutHandle? = null,
    /** The session's SET AUTOCOMMIT mode. A transaction does not change it: BEGIN opens one
     * ([explicitTx]) and its COMMIT or ROLLBACK returns the session to this mode. */
    var autoCommit: Boolean = true,
    /** Set from BEGIN until the COMMIT or ROLLBACK that ends the transaction. */
    var explicitTx: Boolean = false,
    var principal: Principal? = null,
    // Drops the DAG retention pin taken for readPin - null whenever readPin is, since a
    // non-SNAPSHOT session reads the live head, which is a branch head and therefore already a
    // retention root. Holding the hash in readPin is not by itself protection: nothing stops a
    // compaction reclaiming that commit while a session reads at it, because a read pin is not a
    // branch head - see CommitDag.pin. Set by SessionManager.begin and SqlWireHost's
    // finishCommittedSession; released by SessionManager.end.
    var pinRelease: (suspend () -> Unit)? = null,
) {
    /** Whether a write is buffered for a COMMIT rather than committed with its statement: the
     * session is in manual mode, or inside a transaction BEGIN opened. */
    val inTransaction: Boolean get() = !autoCommit || explicitTx
}

/**
 * A write whose document value is longer than its namespace allows - [maxBytes] 0 meaning the
 * namespace takes none (Go: server.ValueTooLargeError). Never truncated: the same write is refused
 * again. The wire classifies it VALUE_TOO_LARGE.
 */
public class ValueTooLargeException(
    public val docId: String,
    public val bytes: Int,
    public val maxBytes: Int,
) : IllegalArgumentException(
        if (maxBytes == 0) {
            "kdb server: document $docId: this namespace does not take document values"
        } else {
            "kdb server: document $docId: value of $bytes bytes exceeds this namespace's $maxBytes"
        },
    )

/** A batch read refused whole because its answer would be too large (Go: ResourceExhaustedError);
 * the client asks again with fewer ids. The wire classifies it RESOURCE_EXHAUSTED. */
public class BatchTooLargeException(
    message: String,
) : IllegalStateException(message)

/** The most body bytes one DOCUMENT_GET_BATCH answer may carry before it is refused (Go:
 * maxDocumentGetBatchBytes). */
public const val MAX_DOCUMENT_GET_BATCH_BYTES: Long = 12L shl 20
