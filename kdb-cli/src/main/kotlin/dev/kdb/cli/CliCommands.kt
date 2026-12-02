package dev.kdb.cli

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.dag.CommitRef
import dev.kdb.dag.TraversalEntry
import dev.kdb.query.hybrid.HybridQueryRequest
import dev.kdb.schema.KdbSchema
import dev.kdb.document.KdbDocument
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbTransaction
import dev.kdb.document.resolveDocumentId
import dev.kdb.error.DataDirectoryLockedException
import dev.kdb.error.KdbException
import dev.kdb.jdbc.file.StaleLockReleaseResult
import dev.kdb.jdbc.file.releaseStaleDataDirectoryLock
import dev.kdb.config.requireNetworkPeerSyncEnabled
import dev.kdb.peersync.PeerClientConfig
import dev.kdb.peersync.peerSyncClient
import dev.kdb.embed.AttachmentSelector
import dev.kdb.embed.AttachmentSource
import dev.kdb.embed.PutAttachmentOptions
import dev.kdb.embed.getAttachment
import dev.kdb.embed.listAttachments
import dev.kdb.embed.peerBlobStore
import dev.kdb.embed.peerSnapshots
import dev.kdb.embed.putAttachment
import dev.kdb.transport.tcp.defaultTcpWireTransport
import dev.kdb.wire.defaultWireCodec
import kotlinx.coroutines.runBlocking
import java.nio.file.Path

internal object CliCommands {
    fun execute(config: CliConfig, command: CliCommand): Int {
        return try {
            when (command) {
                is CoreCliCommand.Init -> cmdInit(config, command.namespace)
                is CoreCliCommand.Put -> runBlocking { cmdPut(config, command) }
                is CoreCliCommand.Get -> runBlocking { cmdGet(config, command) }
                is CoreCliCommand.Query -> runBlocking { cmdQuery(config, command) }
                is CoreCliCommand.Log -> runBlocking { cmdLog(config, command) }
                is CoreCliCommand.Status -> runBlocking { cmdStatus(config, command) }
                is CoreCliCommand.Sync -> runBlocking { cmdSync(config, command) }
                is CoreCliCommand.Attach -> runBlocking { cmdAttach(config, command) }
                is CoreCliCommand.Shell -> runShell(config, command.namespace)
                is CoreCliCommand.Unlock -> cmdUnlock(config)
                is FileCliWrapper -> runBlocking { cmdFile(config, command.command) }
            }
        } catch (e: IllegalArgumentException) {
            System.err.println("Error: ${e.message}")
            2
        } catch (e: DataDirectoryLockedException) {
            System.err.println("Error: ${e.message}")
            1
        } catch (e: KdbException) {
            System.err.println("Error: ${e.message}")
            1
        } catch (e: Exception) {
            System.err.println("Error: ${e.message}")
            1
        }
    }

    private fun cmdInit(config: CliConfig, namespace: String): Int {
        openCliRuntime(config, namespace).use {
            if (!config.quiet) println("Initialized namespace $namespace")
        }
        return 0
    }

    private fun cmdUnlock(config: CliConfig): Int {
        when (val result = releaseStaleDataDirectoryLock(config.dataDir)) {
            StaleLockReleaseResult.NoLockFile -> {
                if (!config.quiet) println("No lock file at ${config.dataDir}")
            }
            is StaleLockReleaseResult.Removed -> {
                val prev = result.previous
                if (!config.quiet) {
                    if (prev != null) {
                        println(
                            "Removed stale lock (pid ${prev.pid}, ${prev.holder} on ${prev.host}, acquired ${prev.acquiredAt})",
                        )
                    } else {
                        println("Removed stale lock file")
                    }
                }
            }
            is StaleLockReleaseResult.StillHeld -> {
                val info = result.info
                throw DataDirectoryLockedException(
                    "database workspace is still open (pid ${info.pid}, ${info.holder} on ${info.host}); stop that process before unlock",
                    dataRoot = config.dataDir,
                    holderPid = info.pid,
                    holderLabel = info.holder,
                )
            }
        }
        return 0
    }

    private suspend fun cmdFile(config: CliConfig, cmd: FileCliCommand): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            val session = CliSession(config, cmd.namespace, rt)
            when (cmd) {
                is FileCliCommand.Put -> FileCli.executePut(session, cmd)
                is FileCliCommand.Get -> FileCli.executeGet(session, cmd)
                is FileCliCommand.Meta -> FileCli.executeMeta(session, cmd)
            }
        }
        return 0
    }

    private suspend fun cmdPut(config: CliConfig, cmd: CoreCliCommand.Put): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executePut(CliSession(config, cmd.namespace, rt), cmd.payload)
        }
        return 0
    }

    private suspend fun cmdGet(config: CliConfig, cmd: CoreCliCommand.Get): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executeGet(CliSession(config, cmd.namespace, rt), cmd.docId)
        }
        return 0
    }

    private suspend fun cmdQuery(config: CliConfig, cmd: CoreCliCommand.Query): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executeQuery(CliSession(config, cmd.namespace, rt), cmd.sql)
        }
        return 0
    }

    private suspend fun cmdAttach(config: CliConfig, cmd: CoreCliCommand.Attach): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            val runtime = rt.embedded
            val docId = KdbUuid.fromString(cmd.args[0])
            val asOf = cmd.at?.let { runtime.dag.resolveRefOrThrow(CommitRef.ByHash(it)) }
            when (cmd.action) {
                "put" -> {
                    val bytes = Path.of(cmd.args[2]).toFile().readBytes()
                    val (commit, info) =
                        runtime.putAttachment(
                            cmd.namespace, docId, AttachmentSource.of(bytes),
                            PutAttachmentOptions(name = cmd.args[1], mime = cmd.args.getOrElse(3) { "" }),
                        )
                    if (!config.quiet) {
                        println(
                            "{\"id\":\"${info.id}\",\"hash\":\"${info.contentHash.toHex()}\",\"size\":${info.size}," +
                                "\"commit\":\"${commit.hash.toHex()}\"}",
                        )
                    }
                }
                "get" -> {
                    val read = runtime.getAttachment(cmd.namespace, docId, AttachmentSelector.ByName(cmd.args[1]), asOf)
                    try {
                        Path.of(cmd.args[2]).toFile().outputStream().use { out ->
                            val buf = ByteArray(1 shl 20)
                            while (true) {
                                val n = read.reader.read(buf)
                                if (n <= 0) break
                                out.write(buf, 0, n)
                            }
                        }
                    } finally {
                        read.reader.close()
                    }
                }
                else ->
                    for (a in runtime.listAttachments(cmd.namespace, docId, asOf)) {
                        println("${a.name}\t${a.contentHash.toHex()}\t${a.size}")
                    }
            }
        }
        return 0
    }

    private suspend fun cmdLog(config: CliConfig, cmd: CoreCliCommand.Log): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executeLog(CliSession(config, cmd.namespace, rt))
        }
        return 0
    }

    private suspend fun cmdStatus(config: CliConfig, cmd: CoreCliCommand.Status): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executeStatus(CliSession(config, cmd.namespace, rt))
        }
        return 0
    }

    private suspend fun cmdSync(config: CliConfig, cmd: CoreCliCommand.Sync): Int {
        openCliRuntime(config, cmd.namespace).use { rt ->
            executeSync(CliSession(config, cmd.namespace, rt), cmd.peerUri)
        }
        return 0
    }

    internal suspend fun executePut(session: CliSession, payload: String) {
        val json = readPayload(payload)
        // Layer 16 §9.4: the body is stored exactly as provided - no `id` is injected and no key is
        // reordered. A supplied top-level `id` is the identity (a UUID directly; any other non-empty
        // string through the derived id); without one a random id is minted and reported below.
        val docId = resolveDocumentId(json).id
        val doc = KdbDocument(docId, json)
        val ns = session.namespaceId
        session.runtime.embedded.storage.putDocument(ns, doc)
        val parent = session.runtime.embedded.dag.head()
        val parentTree = session.runtime.embedded.dag.getCommitOrThrow(parent).documentTreeHash
        val tree = session.runtime.embedded.storage.commitTree(ns, parentTree)
        val tx =
            KdbTransaction(
                KdbUuid.random(),
                parent,
                listOf(KdbOp.Write(doc.id, doc.json)),
                KdbTimestamp.now(),
                KdbUuid.random(),
            )
        val commit = session.runtime.embedded.dag.appendCommit(tx, parent, tree, null)
        if (!session.config.quiet) {
            val short = docId.toString().replace("-", "").lowercase().take(8)
            println(
                """{"docId":"${docId}","docIdShort":"$short","commit":"${commit.hash.toHex()}"}""",
            )
        }
    }

    internal suspend fun executeGet(session: CliSession, docId: String) {
        val head = session.runtime.embedded.dag.head()
        val id =
            runCatching { KdbUuid.fromString(docId) }.getOrNull()
                ?: resolveDocIdPrefix(session, docId, head)
        val doc =
            session.runtime.embedded.storage.getDocument(session.namespaceId, id, head)
                ?: throw IllegalArgumentException("document not found: $docId")
        println(doc.json)
    }

    private suspend fun resolveDocIdPrefix(session: CliSession, input: String, head: KdbHash): KdbUuid {
        val prefix =
            input.trim()
                .removePrefix("0x")
                .replace("-", "")
                .lowercase()
        require(prefix.length >= 8) { "doc id prefix too short: $input" }
        require(prefix.length <= 32) { "doc id too long: $input" }
        require(prefix.all { it in '0'..'9' || it in 'a'..'f' }) { "invalid doc id prefix: $input" }

        val matches = mutableListOf<KdbUuid>()
        session.runtime.embedded.storage.scanDocuments(session.namespaceId, head, batchSize = 256) { batch ->
            for (d in batch) {
                val full = d.id.toString().replace("-", "").lowercase()
                if (full.startsWith(prefix)) {
                    matches += d.id
                    if (matches.size > 16) break
                }
            }
        }
        if (matches.isEmpty()) throw IllegalArgumentException("document not found: $input")
        if (matches.size == 1) return matches.single()
        val sample = matches.take(5).joinToString(",") { it.toString() }
        throw IllegalArgumentException("ambiguous document id prefix: $input (matches: $sample${if (matches.size > 5) ",..." else ""})")
    }

    internal suspend fun executeQuery(session: CliSession, sql: String) {
        val result =
            session.runtime.embedded.hybrid.execute(
                sql,
                HybridQueryRequest(session.namespaceId, KdbSchema.NONE),
            )
        for (row in result.result.rows) {
            println(row.values.joinToString("\t") { it?.toString() ?: "null" })
        }
    }

    internal suspend fun executeLog(session: CliSession) {
        val walked = session.runtime.embedded.dag.walk(session.runtime.embedded.dag.head())
        for (entry in walked.filterIsInstance<TraversalEntry.Full>()) {
            println("${entry.commit.hash.toHex()}\t${entry.commit.message}")
        }
    }

    internal suspend fun executeStatus(session: CliSession) {
        val head: KdbHash = session.runtime.embedded.dag.head()
        println("HEAD ${head.toHex()}")
        println("namespace ${session.namespaceId}")
    }

    internal suspend fun executeSync(session: CliSession, peerUri: String) {
        requireNetworkPeerSyncEnabled(session.config.productConfig.features, peerUri)
        val wire = defaultWireCodec()
        val transport =
            when {
                peerUri.startsWith("memory://") ->
                    dev.kdb.stream.InMemoryWireTransport()
                peerUri.startsWith("kdb-tcp://") || peerUri.startsWith("tcp://") ->
                    defaultTcpWireTransport()
                else -> throw IllegalArgumentException("unsupported peer URI: $peerUri")
            }
        val client =
            peerSyncClient(
                wire,
                transport,
                session.runtime.embedded.dag,
                session.runtime.embedded.storage,
            )
        // v2, with attachments: a pull fetches the blobs its commits attach before storing them, a
        // push uploads them before proposing its ref.
        val peerSession =
            client.connect(
                PeerClientConfig(
                    session.namespaceId, session.config.nodeId, peerUri,
                    blobs = session.runtime.embedded.peerBlobStore(session.namespaceId),
                    // A fresh namespace whose peer cannot send its history (a shallow root, a
                    // retention floor) bootstraps from the peer's state, durably.
                    snapshots = session.runtime.embedded.peerSnapshots(session.namespaceId),
                    // Values arrive only into a namespace that takes them (--document-value-max-kb,
                    // or a marker that records it): otherwise the pull is refused, not dropped.
                    documentValuesOn = { session.runtime.embedded.documentValuesOn },
                ),
            )
        val result = peerSession.syncBidirectional()
        if (!session.config.quiet) {
            println(
                "applied=${result.appliedCommits} pushed=${result.pushedCommits} head=${result.finalHead.toHex()}",
            )
        }
        client.disconnect()
    }

    internal fun executeUse(session: CliSession, namespaceId: String) {
        session.namespaceId = namespaceId
        session.runtime = session.runtime.switchNamespace(session.config, namespaceId)
        if (!session.config.quiet) {
            println("namespace $namespaceId")
        }
    }

    private fun readPayload(payload: String): String {
        val trimmed = payload.trim()
        return if (trimmed.startsWith('{')) trimmed else Path.of(trimmed).toFile().readText()
    }
}
