package dev.kdb.service

import dev.kdb.config.KdbFeatures
import dev.kdb.config.KdbProductConfig
import dev.kdb.config.resolveKdbProductConfig
import dev.kdb.embed.EmbeddedKdbRuntime
import dev.kdb.embed.materializeCommit
import dev.kdb.embed.openMemoryRuntimeBlocking
import dev.kdb.embed.peerBlobStore
import dev.kdb.embed.peerSnapshots
import dev.kdb.embed.runPeerSyncOverWebSocketListen
import dev.kdb.embed.runStreamOverWebSocketListen
import dev.kdb.stream.StreamBroadcastHub
import dev.kdb.stream.publishedCommitFrom
import dev.kdb.transaction.TransactionResult
import dev.kdb.wire.KDB_WIRE_PROTOCOL_VERSION
import dev.kdb.wire.TransactionWireCodec
import dev.kdb.wire.WireHeader
import dev.kdb.wire.WireMessage
import dev.kdb.wire.WireMessageType
import dev.kdb.auth.AllowAllAuth
import dev.kdb.auth.AuthEngine
import dev.kdb.auth.static.staticAuthEngineFromFile
import dev.kdb.auth.store.RegistryAuthStore
import dev.kdb.auth.store.dynamicAuthEngine
import dev.kdb.dag.inMemoryCommitDag
import dev.kdb.server.runSqlWireListen
import dev.kdb.server.sqlWireHostFactory
import dev.kdb.embed.MAX_DOCUMENT_VALUE_BYTES
import dev.kdb.jdbc.file.openFileRuntime
import dev.kdb.peersync.PeerHostConfig
import dev.kdb.peersync.peerSyncHostFactory
import dev.kdb.server.KdbServerRuntime
import dev.kdb.transport.ws.defaultWebSocketWireTransport
import dev.kdb.policy.DocumentExpiryPolicy
import dev.kdb.schema.KdbSchema
import dev.kdb.wire.defaultWireCodec
import kotlin.time.Duration
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.nio.file.Path

public fun main(args: Array<String>) {
    val config = ServiceConfig.parse(args)
    val runtime = openRuntime(config)
    // An orderly shutdown (SIGTERM, SIGINT) seals the delta log and writes the namespace's
    // checkpoint in Go's format, as Go's kdb-service does at close.
    Runtime.getRuntime().addShutdownHook(
        Thread {
            try {
                runBlocking { runtime.close() }
            } catch (e: Exception) {
                System.err.println("kdb: closing namespace ${config.namespace}: ${e.message}")
            }
        },
    )
    val wire = defaultWireCodec()
    val serverRuntime = KdbServerRuntime(runtime)
    // Layer 16 §9.5: --expire-* installs a documentExpiry policy on the served namespace; start()
    // rebuilds the unique-key registry (§9.6) and launches the expiry sweeper when configured.
    runBlocking {
        config.expiry?.let { expiry ->
            val current = runtime.policyRegistry.get(config.namespace)
            runtime.policyRegistry.put(current.copy(namespaceId = config.namespace, documentExpiry = expiry))
        }
        serverRuntime.start(config.namespace)
    }
    val product = config.productConfig
    // Registry auth (--auth-registry) takes precedence over --auth-config: it's the durable,
    // runtime-editable user/role store (docs/kdb-rbac-plan.md phases 2-4), backed by the same
    // storage adapter the runtime already uses. It's checked first so a deployment migrating
    // off the static file doesn't need to also drop --auth-config from its launch command.
    val registryAuthStore =
        if (config.authRegistry) {
            RegistryAuthStore(
                userDag = inMemoryCommitDag(RegistryAuthStore.USERS_NAMESPACE),
                roleDag = inMemoryCommitDag(RegistryAuthStore.ROLES_NAMESPACE),
                storage = runtime.storage,
            )
        } else {
            null
        }
    val auth: AuthEngine =
        registryAuthStore?.let { dynamicAuthEngine(it) }
            ?: product.authConfigPath?.let { staticAuthEngineFromFile(it) }
            ?: AllowAllAuth
    val peerListenUri = KdbFeatures.peerListenUri(product.features)
    val streamListenUri = KdbFeatures.streamListenUri(product.features)
    val sqlListenUri = KdbFeatures.sqlListenUri(product.features)
    val streamHub =
        StreamBroadcastHub(
            wire = wire,
            namespaceId = config.namespace,
            headProvider = { runtime.dag.head() },
            // Component 46: route an incoming Mode 2 write-back TransactionReplay into the
            // same TransactionEngine/commit path SqlWireHost.handleTransactionReplay uses -
            // this stream host has no per-connection auth/principal concept today (its
            // Handshake doesn't check credentials either), so this matches that existing scope
            // rather than introducing a new authorization dimension as a side effect.
            transactionReplayer = { msg ->
                val tx = TransactionWireCodec.decode(msg.transactionBytes)
                val replayTarget = runtime.dag.head()
                when (val result = serverRuntime.replay(msg.namespace, tx, replayTarget)) {
                    is TransactionResult.Success ->
                        WireMessage.SqlResult(
                            WireHeader(WireMessageType.SQL_RESULT, KDB_WIRE_PROTOCOL_VERSION, msg.header.correlationId, 0),
                            namespace = msg.namespace,
                            sessionId = "",
                            columns = emptyList(),
                            rows = emptyList(),
                            rowsAffected = tx.operations.size,
                            resolvedCommitHex = result.commit.hash.toHex(),
                            readOnly = false,
                        )
                    is TransactionResult.Conflict ->
                        WireMessage.ConflictReport(
                            WireHeader(WireMessageType.CONFLICT_REPORT, KDB_WIRE_PROTOCOL_VERSION, msg.header.correlationId, 0),
                            namespace = msg.namespace,
                            reportBytes = encodeConflictReportBytes(result.report),
                        )
                    is TransactionResult.SchemaError ->
                        WireMessage.SqlResult(
                            WireHeader(WireMessageType.SQL_RESULT, KDB_WIRE_PROTOCOL_VERSION, msg.header.correlationId, 0),
                            namespace = msg.namespace,
                            sessionId = "",
                            columns = emptyList(),
                            rows = emptyList(),
                            rowsAffected = 0,
                            resolvedCommitHex = "",
                            readOnly = false,
                            error = "schema rejection",
                        )
                    is TransactionResult.Aborted ->
                        WireMessage.SqlResult(
                            WireHeader(WireMessageType.SQL_RESULT, KDB_WIRE_PROTOCOL_VERSION, msg.header.correlationId, 0),
                            namespace = msg.namespace,
                            sessionId = "",
                            columns = emptyList(),
                            rows = emptyList(),
                            rowsAffected = 0,
                            resolvedCommitHex = "",
                            readOnly = false,
                            error = "transaction aborted: ${result.cause.message ?: result.cause.toString()}",
                        )
                }
            },
        )
    // Component 44: fires for every commit through EmbedWrites.commitViaEngine (the SQL wire
    // path via serverRuntime.commit(), and any embedded/local write sharing this same
    // `runtime`) - not just peer-sync's own materializeCommit below, which is the only place
    // this ever published from before.
    runBlocking {
        runtime.addCommitListener { _, commit -> streamHub.publish(publishedCommitFrom(commit)) }
    }
    val peerHostConfig =
        PeerHostConfig(
            namespaceId = config.namespace,
            nodeId = "kdb-service",
            transportHub = "ws",
            materializeCommit = { commit ->
                materializeCommit(runtime, config.namespace, commit)
                streamHub.publish(publishedCommitFrom(commit))
            },
            // v2 peers fetch the namespace's attachment blobs (BLOB_FETCH) and upload theirs.
            blobs = runtime.peerBlobStore(config.namespace),
            snapshots = runtime.peerSnapshots(config.namespace),
            // A peer's commit writing a value is refused unless the namespace takes values here.
            documentValuesOn = { runtime.documentValuesOn },
        )
    val peerHostFactory = peerSyncHostFactory(wire, runtime.dag, runtime.storage, peerHostConfig, auth)
    val sqlHostFactory =
        sqlWireHostFactory(
            wire,
            serverRuntime,
            config.namespace,
            auth,
            userStore = registryAuthStore,
            roleStore = registryAuthStore,
        )
    val transportOptions = transportOptionsForProduct(product.tls)
    val transport = defaultWebSocketWireTransport()
    val peerStatus = peerListenUri ?: "disabled"
    val streamStatus = streamListenUri ?: "disabled"
    val sqlStatus = sqlListenUri ?: "disabled"
    println("KDB service peer=$peerStatus stream=$streamStatus sql=$sqlStatus namespace=${config.namespace}")
    runBlocking {
        if (peerListenUri != null) {
            launch {
                runPeerSyncOverWebSocketListen(
                    transport,
                    peerListenUri,
                    peerHostFactory,
                    transportOptions = transportOptions,
                )
            }
        }
        if (streamListenUri != null) {
            launch {
                runStreamOverWebSocketListen(
                    transport,
                    streamListenUri,
                    streamHub,
                    transportOptions = transportOptions,
                )
            }
        }
        if (sqlListenUri != null) {
            runSqlWireListen(transport, sqlListenUri, sqlHostFactory, transportOptions = transportOptions)
        } else {
            error("sql wire is disabled and no listener is configured")
        }
    }
}

/** Matches SqlWireHost's own (private) encodeConflictReport exactly - kept in sync manually
 * since the two live in different modules (kdb-server can't expose it without widening its
 * visibility for one caller, and kdb-stream can't depend on kdb-error's full serialization
 * story - see StreamSubscriber.decodeConflictReport's matching hand-rolled parser). */
private fun encodeConflictReportBytes(report: dev.kdb.error.ConflictReport): ByteArray =
    (
        """{"transactionId":"${report.transactionId}","baseHash":"${report.baseHash}","targetHash":"${report.targetHash}"}"""
    ).encodeToByteArray()

private fun openRuntime(config: ServiceConfig): EmbeddedKdbRuntime =
    when {
        config.dataDir != null ->
            openFileRuntime(
                dataRoot = config.dataDir,
                catalog = config.namespace.substringBefore('/').ifEmpty { "app" },
                namespaceId = config.namespace,
                schema = config.schema,
                documentValueMaxBytes = config.documentValueMaxKB shl 10,
            )
        // A memory namespace has no marker to record values in: they are simply on.
        else ->
            openMemoryRuntimeBlocking("app", config.namespace, config.schema).also { rt ->
                if (config.documentValueMaxKB > 0) {
                    rt.documentValuesOn = true
                    rt.documentValueMaxBytes = config.documentValueMaxKB shl 10
                }
            }
    }

internal data class ServiceConfig(
    val dataDir: String?,
    val namespace: String,
    val schema: KdbSchema,
    val productConfig: KdbProductConfig,
    /** --auth-registry: use a [dev.kdb.auth.store.RegistryAuthStore] (runtime-editable
     * users/roles, see docs/kdb-rbac-plan.md) instead of the static --auth-config file. */
    val authRegistry: Boolean = false,
    /** Layer 16 §9.5: `--expire-field <path>` [`--expire-grace <duration>`] [`--expire-interval <duration>`]. */
    val expiry: DocumentExpiryPolicy? = null,
    /**
     * `--document-value-max-kb` (env KDB_DOCUMENT_VALUE_MAX_KB; Go's storage.documentValueMaxKB):
     * turns document values on and caps each at this many KiB, at most 256. 0 leaves them off.
     * Turning them on marks the namespace (meta.json `features: ["document-values"]`), after which
     * builds older than this one must not open it: they would drop the values.
     */
    val documentValueMaxKB: Int = 0,
) {
    companion object {
        /** Accepts Go-style `30s`/`5m`/`1h30m`, ISO-8601 `PT30S`, or a bare number of milliseconds. */
        internal fun parseDurationMillis(flag: String, raw: String?): Long {
            require(!raw.isNullOrBlank()) { "$flag requires a duration" }
            raw.toLongOrNull()?.let { return it }
            val d = runCatching { Duration.parse(raw) }.getOrElse { error("$flag: invalid duration '$raw'") }
            return d.inWholeMilliseconds
        }

        /** A document value cap in KiB: 0 (off) to 256 (Go: config validation of documentValueMaxKB). */
        internal fun parseValueMaxKB(
            flag: String,
            raw: String?,
        ): Int {
            val kb = raw?.trim()?.toIntOrNull() ?: error("$flag requires a whole number of KiB")
            require(kb in 0..(MAX_DOCUMENT_VALUE_BYTES shr 10)) { "$flag must be 0..${MAX_DOCUMENT_VALUE_BYTES shr 10} KiB, not $kb" }
            return kb
        }

        fun parse(
            args: Array<String>,
            env: Map<String, String> = System.getenv(),
        ): ServiceConfig {
            var dataDir: String? = null
            var memory = false
            var namespace = "demo/users"
            var configPath: String? = null
            var listenWs: String? = null
            var listenSqlWs: String? = null
            var authConfigPath: String? = null
            var authRegistry = false
            var peerSyncEnabled: Boolean? = null
            var sqlWireEnabled: Boolean? = null
            var tlsEnabled: Boolean? = null
            var tlsKeyStore: String? = null
            var tlsTrustStore: String? = null
            var tlsRequireClientAuth: Boolean? = null
            var expireField: String? = null
            var expireGraceMillis = 0L
            var expireIntervalMillis = 60_000L
            var documentValueMaxKB = env["KDB_DOCUMENT_VALUE_MAX_KB"]?.let { parseValueMaxKB("KDB_DOCUMENT_VALUE_MAX_KB", it) } ?: 0
            var i = 0
            while (i < args.size) {
                when (args[i]) {
                    "--data-dir" -> dataDir = args.getOrNull(++i)
                    "--memory" -> memory = true
                    "--namespace" -> namespace = args.getOrNull(++i) ?: namespace
                    "--config" -> configPath = args.getOrNull(++i)
                    "--listen-ws" -> listenWs = args.getOrNull(++i)
                    "--listen-sql-ws" -> listenSqlWs = args.getOrNull(++i)
                    "--auth-config" -> authConfigPath = args.getOrNull(++i)
                    "--auth-registry" -> authRegistry = true
                    "--peer-sync" -> peerSyncEnabled = true
                    "--no-peer-sync" -> peerSyncEnabled = false
                    "--tls" -> tlsEnabled = true
                    "--no-tls" -> tlsEnabled = false
                    "--tls-key-store" -> tlsKeyStore = args.getOrNull(++i)
                    "--tls-trust-store" -> tlsTrustStore = args.getOrNull(++i)
                    "--tls-require-client-auth" -> tlsRequireClientAuth = true
                    "--expire-field" -> expireField = args.getOrNull(++i) ?: error("--expire-field requires a path")
                    "--expire-grace" -> expireGraceMillis = parseDurationMillis("--expire-grace", args.getOrNull(++i))
                    "--expire-interval" -> expireIntervalMillis = parseDurationMillis("--expire-interval", args.getOrNull(++i))
                    "--document-value-max-kb" -> documentValueMaxKB = parseValueMaxKB("--document-value-max-kb", args.getOrNull(++i))
                    "--auth" -> {
                        when (args.getOrNull(++i)) {
                            "none" -> authConfigPath = null
                            else -> error("--auth requires 'none' in v1 (use --auth-config for static auth)")
                        }
                    }
                    else -> error("unknown argument: ${args[i]}")
                }
                i++
            }
            if (dataDir == null && !memory) {
                memory = true
            }
            if (dataDir != null && memory) {
                error("use either --data-dir or --memory")
            }
            val productConfig =
                resolveKdbProductConfig(
                    configFile = configPath?.let { Path.of(it) },
                    dataDirConfig = null,
                    peerSyncEnabledOverride = peerSyncEnabled,
                    sqlWireEnabledOverride = sqlWireEnabled,
                    listenWsOverride = listenWs,
                    listenSqlWsOverride = listenSqlWs,
                    authConfigPathOverride = authConfigPath,
                    tlsEnabledOverride = tlsEnabled,
                    tlsKeyStorePathOverride = tlsKeyStore,
                    tlsTrustStorePathOverride = tlsTrustStore,
                    tlsRequireClientAuthOverride = tlsRequireClientAuth,
                )
            val expiry =
                expireField?.let {
                    require(it.isNotBlank()) { "--expire-field must not be blank" }
                    require(expireIntervalMillis > 0) { "--expire-interval must be > 0" }
                    DocumentExpiryPolicy(it, expireGraceMillis, expireIntervalMillis)
                }
            return ServiceConfig(dataDir, namespace, KdbSchema.NONE, productConfig, authRegistry, expiry, documentValueMaxKB)
        }
    }
}
