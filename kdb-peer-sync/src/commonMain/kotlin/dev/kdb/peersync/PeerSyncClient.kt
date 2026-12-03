package dev.kdb.peersync

import dev.kdb.codec.KdbHash
import dev.kdb.dag.CommitDag
import dev.kdb.document.KdbCommit
import dev.kdb.storage.StorageAdapter
import dev.kdb.auth.toHttpHeaders
import dev.kdb.stream.WireConnection
import dev.kdb.transport.core.OptionAwareWireTransport
import dev.kdb.transport.core.TransportConnectOptions
import dev.kdb.transaction.ConflictPolicy
import dev.kdb.transaction.TransactionEngine
import dev.kdb.wire.*
import kotlinx.coroutines.delay

public interface PeerSyncClient {
    public suspend fun connect(config: PeerClientConfig): PeerSession
    public suspend fun disconnect()
}

public interface PeerSession {
    public val namespaceId: String
    public val remoteHead: KdbHash
    public suspend fun pullMissing(): PeerSyncResult
    public suspend fun pushCommits(commits: List<KdbCommit>): Int
    public suspend fun syncBidirectional(): PeerSyncResult
    /** Fetches commits from the peer's tip back to [sinceHash] (exclusive). */
    public suspend fun fetchCommitsSince(sinceHash: KdbHash?): List<KdbCommit>
}

public fun peerSyncClient(
    wire: WireCodec,
    transport: dev.kdb.stream.WireTransport,
    dag: CommitDag,
    storage: StorageAdapter,
    transactionEngine: TransactionEngine? = null,
): PeerSyncClient = DefaultPeerSyncClient(wire, transport, dag, storage, transactionEngine)

internal class DefaultPeerSyncClient(
    private val wire: WireCodec,
    private val transport: dev.kdb.stream.WireTransport,
    private val dag: CommitDag,
    private val storage: StorageAdapter,
    @Suppress("UNUSED_PARAMETER") private val transactionEngine: TransactionEngine?,
) : PeerSyncClient {
    private var connection: WireConnection? = null
    private var correlation = 2000

    override suspend fun connect(config: PeerClientConfig): PeerSession {
        if (config.protocolV2) {
            val conn = open(config)
            connection = conn
            val ns =
                PeerSyncNamespace(
                    config.namespaceId, dag, storage, config.blobs, config.materializeCommit, config.conflictPolicy, config.snapshots,
                    config.documentValuesOn,
                )
            val session =
                try {
                    openV2Session(wire, conn, ns, config)
                } catch (e: Throwable) {
                    disconnect()
                    throw e
                }
            if (session != null) return session
            // A v1-only peer: v1 on a fresh connection, as Go's SyncV2 falls back.
            disconnect()
        }
        val conn = open(config)
        connection = conn
        val localHead = dag.head()
        val hs =
            WireMessage.Handshake(
                WireHeader(WireMessageType.HANDSHAKE, KDB_WIRE_PROTOCOL_VERSION, nextCorrelation(), 0),
                HandshakePayload(
                    nodeId = config.nodeId,
                    namespaces = listOf(config.namespaceId),
                    localHeads = mapOf(config.namespaceId to localHead.toHex()),
                    clientMode = WireClientMode.FULL_PEER,
                ),
            )
        val ack =
            request(conn, hs) as? WireMessage.HandshakeAck
                ?: throw PeerSyncException("expected HandshakeAck")
        if (!ack.response.accepted) {
            throw PeerSyncException(ack.response.rejectionReason ?: "handshake rejected")
        }
        val remoteHex =
            ack.response.remoteHeads[config.namespaceId]
                ?: throw PeerSyncException("remote head missing for ${config.namespaceId}")
        val remoteHead = KdbHash.fromHex(remoteHex)
        return DefaultPeerSession(this, dag, storage, config.namespaceId, remoteHead, conn, config.conflictPolicy)
    }

    private suspend fun open(config: PeerClientConfig): WireConnection =
        when (transport) {
            is OptionAwareWireTransport ->
                transport.connect(
                    config.peerUri,
                    TransportConnectOptions(
                        connectHeaders = config.connectionContext.toHttpHeaders(),
                        tls = config.tls,
                    ),
                )
            else -> transport.connect(config.peerUri)
        }

    override suspend fun disconnect() {
        connection?.close()
        connection = null
    }

    internal fun nextCorrelation(): Int = correlation++

    internal suspend fun request(
        conn: WireConnection,
        message: WireMessage,
    ): WireMessage {
        val cid =
            when (message) {
                is WireMessage.Handshake -> message.header.correlationId
                is WireMessage.CommitFetch -> message.header.correlationId
                is WireMessage.CommitPush -> message.header.correlationId
                else -> message.header.correlationId
            }
        conn.send(wire.encode(message))
        repeat(4_000) {
            val frame = conn.tryPoll()
            if (frame != null) {
                val decoded = wire.decode(frame)
                if (decoded.header.correlationId == cid) return decoded
            }
            delay(5)
        }
        throw PeerSyncException("no response for correlation $cid")
    }

    internal suspend fun fetchRemote(
        conn: WireConnection,
        namespaceId: String,
        sinceHash: KdbHash?,
        maxCommits: Int = 100,
    ): List<KdbCommit> {
        val fetch =
            WireMessage.CommitFetch(
                WireHeader(WireMessageType.COMMIT_FETCH, KDB_WIRE_PROTOCOL_VERSION, nextCorrelation(), 0),
                namespaceId,
                sinceHash,
                maxCommits,
            )
        val response =
            request(conn, fetch) as? WireMessage.CommitPush
                ?: throw PeerSyncException("expected CommitPush response to CommitFetch")
        return response.commits
    }

    internal suspend fun pushToRemote(
        conn: WireConnection,
        namespaceId: String,
        commits: List<KdbCommit>,
    ): Int {
        if (commits.isEmpty()) return 0
        val push =
            WireMessage.CommitPush(
                WireHeader(WireMessageType.COMMIT_PUSH, KDB_WIRE_PROTOCOL_VERSION, nextCorrelation(), 0),
                namespaceId,
                commits,
            )
        request(conn, push)
        return commits.size
    }
}

internal class DefaultPeerSession(
    private val client: DefaultPeerSyncClient,
    private val dag: CommitDag,
    private val storage: StorageAdapter,
    override val namespaceId: String,
    override val remoteHead: KdbHash,
    private val conn: WireConnection,
    private val conflictPolicy: ConflictPolicy = ConflictPolicy.STRICT,
) : PeerSession {

    override suspend fun pullMissing(): PeerSyncResult {
        val localHead = dag.head()
        if (localHead == remoteHead) {
            return PeerSyncResult(0, 0, localHead, computeSyncPlan(dag, localHead, remoteHead))
        }
        // putCommit always stores every fetched commit, same as the push-receiving side
        // (component 39 spec §5) - only the branch-pointer decision below is gated.
        val fetched = client.fetchRemote(conn, namespaceId, sinceHash = localHead)
        var applied = 0
        for (commit in fetched) {
            if (dag.hasCommit(commit.hash)) continue
            dag.putCommit(commit, requireParents = true)
            applied++
        }
        val incomingHead = fetched.lastOrNull()?.hash ?: remoteHead
        // Same resolveDivergence call as the push-receiving side (§5's symmetry contract: one
        // shared decision function, not two that can drift) - this is the fix for pullMissing's
        // half of the original blind dag.setHead("main", fetched.last().hash) bug.
        val outcome = resolveDivergence(dag, storage, namespaceId, incomingHead, conflictPolicy)
        val conflictReport = (outcome as? CommitPushOutcome.Conflict)?.report
        val finalHead = dag.head()
        val plan = computeSyncPlan(dag, finalHead, remoteHead)
        return PeerSyncResult(applied, 0, finalHead, plan, conflict = conflictReport)
    }

    override suspend fun pushCommits(commits: List<KdbCommit>): Int = client.pushToRemote(conn, namespaceId, commits)

    override suspend fun syncBidirectional(): PeerSyncResult {
        val pull = pullMissing()
        val localHead = dag.head()
        val toPush = commitsToPush(dag, localHead, remoteHead)
        val pushed = pushCommits(toPush)
        return pull.copy(pushedCommits = pushed, finalHead = dag.head())
    }

    override suspend fun fetchCommitsSince(sinceHash: KdbHash?): List<KdbCommit> =
        client.fetchRemote(conn, namespaceId, sinceHash = sinceHash)
}
