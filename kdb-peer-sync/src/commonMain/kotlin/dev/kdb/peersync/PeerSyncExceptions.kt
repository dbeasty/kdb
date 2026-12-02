package dev.kdb.peersync

import dev.kdb.error.KdbErrorCode
import dev.kdb.error.KdbException

public open class PeerSyncException(
    message: String,
    cause: Throwable? = null,
) : KdbException(message, cause) {
    override val code: KdbErrorCode get() = KdbErrorCode.UNSUPPORTED_PROTOCOL_VERSION
}

/** A peer refused a request: its PEER_ERROR, or a failed entry of a blob fetch or upload.
 * [errorCode] is Go's wire.ErrorCode string ([PeerErrorCodes]). */
public class RemotePeerException(
    public val errorCode: String,
    message: String,
) : PeerSyncException("peer sync: the peer answered $errorCode: $message")

/** A blob a peer sent does not match what was asked for - a chunk failing its Merkle proof, a
 * tree that does not hash to the blob's content hash. Nothing of it was stored. */
public class BlobIntegrityException(message: String) : PeerSyncException(message)

/**
 * A document with a value (KdbDocument.value) that would leave this node as JSON alone: the peer
 * did not agree the values capability ([SyncV2.CAP_VALUES]: an older build), so the page is refused
 * rather than sent without the value. Go's storage.ErrDocumentValueNotSyncable; answered UNSUPPORTED.
 */
public class DocumentValueNotSyncableException(
    public val docId: String,
) : PeerSyncException("peer sync: document $docId has a value, which the peer does not take")

/**
 * A document value arriving - in a snapshot page or a commit - for a namespace that takes none on
 * this node (Go's peersync.ErrValuesOff): it would be held where nothing records that the namespace
 * holds values. Turn values on for the namespace (--document-value-max-kb) to replicate it.
 */
public class DocumentValuesOffException(
    public val namespaceId: String,
    public val docId: String,
    commitHex: String? = null,
) : PeerSyncException(
        "peer sync: $namespaceId: " + (if (commitHex != null) "commit $commitHex writes a value to document $docId" else "document $docId") +
            ": this namespace takes no document values on this node",
    )

/** The peer's build cannot decode commits carrying attachments (it did not advertise
 * [SyncV2.CAP_ATTACHMENTS]); Go's AttachmentsUnsupportedError. */
public class AttachmentsUnsupportedException(
    public val namespace: String,
    public val commitHex: String,
) : PeerSyncException(
        "peer sync: namespace $namespace has attachments (commit $commitHex) and the peer's build does not support them - upgrade it",
    )
