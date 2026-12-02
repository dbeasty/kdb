package dev.kdb.embed

import dev.kdb.codec.KdbHash
import dev.kdb.dag.CommitDag
import dev.kdb.dag.inMemoryCommitDag
import dev.kdb.document.KdbCommit
import dev.kdb.index.InMemoryIndexBlobStore
import dev.kdb.index.IndexBlobStore
import dev.kdb.index.IndexManager
import dev.kdb.index.IndexStoreFactory
import dev.kdb.index.compositeIndexStoreFactory
import dev.kdb.index.productionIndexManager
import dev.kdb.index.storageAdapterIndexBlobStore
import dev.kdb.policy.NamespacePolicyRegistry
import dev.kdb.policy.inMemoryNamespacePolicyRegistry
import dev.kdb.query.hybrid.HybridQueryEngine
import dev.kdb.query.hybrid.hybridQueryEngine
import dev.kdb.schema.KdbSchema
import dev.kdb.schema.isNone
import dev.kdb.sql.SqlEngine
import dev.kdb.sql.sqlEngine
import dev.kdb.storage.PlatformIoShim
import dev.kdb.storage.StorageAdapter
import dev.kdb.storage.mem.InMemoryPlatformIoShim
import dev.kdb.storage.mem.InMemoryStorageAdapter
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

public class EmbeddedKdbRuntime(
    public val catalog: String,
    public val dag: CommitDag,
    public val storage: StorageAdapter,
    public val indexManager: IndexManager,
    public val hybrid: HybridQueryEngine,
    public val schema: KdbSchema,
    public val defaultNamespace: String,
    public val policyRegistry: NamespacePolicyRegistry,
    /** When set, [putJson] commits from this parent instead of [CommitDag.head]. */
    public var writeBaseVersion: KdbHash? = null,
    /**
     * The one keyed blob store this runtime's index snapshots and index catalog live in (Layer 16
     * §6.5/§9.2). It must be the same instance the [indexManager] and [indexStoreFactory] were built
     * with, or a snapshot written by a store would be invisible to the catalog that reopens it -
     * which is why it is held here rather than re-derived per caller. A memory runtime passes an
     * in-memory store; a file runtime passes one whose key→hash pointers are durable.
     */
    public val indexBlobs: IndexBlobStore = storageAdapterIndexBlobStore(storage),
    /** The factory every index-creating path in this runtime must use (schema sync, SQL
     * `CREATE INDEX`, catalog reload), so every store shares [indexBlobs]. */
    public val indexStoreFactory: IndexStoreFactory = compositeIndexStoreFactory(dag, storage, blobs = indexBlobs),
    /** Where attachment bytes live ([AttachmentBlobStore]); a file runtime passes its data
     * directory's shim, a memory runtime keeps them in memory. */
    public val attachmentShim: PlatformIoShim = InMemoryPlatformIoShim(),
) {
    /**
     * The cap on a write's document value in bytes, 0 when this runtime takes none (Go:
     * EmbeddedKdbRuntime.DocumentValueMaxBytes; docs/kdb-document-value-and-batch-get-design.md).
     * A file runtime sets it from openFileRuntime's documentValueMaxBytes.
     */
    public var documentValueMaxBytes: Int = 0

    /** Whether the namespace's documents may carry values: its marker records the feature (Go:
     * DocumentValuesOn). A value write is refused unless this is on and the value fits the cap. */
    public var documentValuesOn: Boolean = false

    /** Attachment stores and settings (EmbedAttachments.kt). */
    internal val attachments: AttachmentState = AttachmentState()

    /** Makes a snapshot install durable before it is applied (EmbedSnapshot.kt): a file runtime
     * sets it; a memory runtime keeps none. */
    public var snapshotPersistence: SnapshotPersistence? = null

    /** Makes a squash catch-up durable after it is applied (EmbedSquash.kt): a file runtime sets
     * it; a memory runtime keeps none. */
    public var squashPersistence: SquashPersistence? = null

    /** Commits this runtime holds without their parents - roots of snapshots it was bootstrapped
     * from - by namespace. A file runtime fills it from the namespace marker at open. */
    public val shallowRoots: MutableMap<String, MutableSet<KdbHash>> = mutableMapOf()

    private val closeMutex = Mutex()
    private val closeHooks = mutableListOf<suspend () -> Unit>()
    private var closed = false

    /** Runs [hook] at [close], after the hooks added before it. A file runtime adds one that writes
     * the namespace's checkpoint (Go's checkpointOnClose); a memory runtime has none. */
    public suspend fun addCloseHook(hook: suspend () -> Unit) {
        closeMutex.withLock { closeHooks.add(hook) }
    }

    /**
     * Ends the runtime: an orderly shutdown, after which nothing more is written to it. Runs each
     * close hook once; a hook that throws does not stop the others, and the first failure is
     * rethrown after they have all run. Closing again does nothing.
     */
    public suspend fun close() {
        val hooks =
            closeMutex.withLock {
                if (closed) return
                closed = true
                closeHooks.toList()
            }
        var failure: Throwable? = null
        for (hook in hooks) {
            try {
                hook()
            } catch (e: Throwable) {
                if (failure == null) failure = e
            }
        }
        failure?.let { throw it }
    }

    // Component 44 (Layer 12): a single hook point every commit path shares -
    // EmbedWrites.commitViaEngine notifies through this after every successful commit,
    // regardless of whether the caller is kdb-server's KdbServerRuntime.commit() (the SQL wire
    // path) or kdb-jdbc's EmbeddedSqlSession (the embedded/local path) - both already hold the
    // same EmbeddedKdbRuntime instance when they share one process, so registering here
    // (rather than on either caller separately) is what actually satisfies "fires from every
    // commit path" instead of being bolted onto just one. Mutex-guarded mutable list matches
    // this codebase's existing idiom (see StreamBroadcastHub.subscribers) rather than
    // introducing a SharedFlow, which this codebase reserves for the stream-subscription
    // layer's own event bus.
    private val commitListenersMutex = Mutex()
    private val commitListeners = mutableListOf<suspend (namespaceId: String, commit: KdbCommit) -> Unit>()

    /** Registers a listener invoked after every successful commit through
     * [dev.kdb.embed.commitViaEngine], from any caller sharing this runtime instance. A listener
     * that throws is caught and does not fail the commit - a broken notification must never take
     * down the write path it's observing. */
    public suspend fun addCommitListener(listener: suspend (namespaceId: String, commit: KdbCommit) -> Unit) {
        commitListenersMutex.withLock { commitListeners.add(listener) }
    }

    internal suspend fun notifyCommit(
        namespaceId: String,
        commit: KdbCommit,
    ) {
        val listeners = commitListenersMutex.withLock { commitListeners.toList() }
        for (listener in listeners) {
            try {
                listener(namespaceId, commit)
            } catch (_: Exception) {
                // Intentionally swallowed - see addCommitListener's doc comment.
            }
        }
    }
}

public suspend fun openMemoryRuntime(
    catalog: String,
    namespaceId: String,
    schema: KdbSchema = KdbSchema.NONE,
): EmbeddedKdbRuntime {
    val dag = inMemoryCommitDag(namespaceId)
    val storage = InMemoryStorageAdapter()
    // Memory runtimes never persist (§6.5), so the snapshot/catalog store is purely in-memory -
    // but it is still one shared instance, so a snapshot written by a store is the one the
    // catalog reload path would read.
    val blobs: IndexBlobStore = InMemoryIndexBlobStore()
    val storeFactory = compositeIndexStoreFactory(dag, storage, blobs = blobs)
    val indexManager = productionIndexManager(dag, storage, blobs = blobs)
    indexManager.bindNamespace(namespaceId, dag)
    val policies = inMemoryNamespacePolicyRegistry()
    val sql: SqlEngine = sqlEngine(indexManager, storage, dag, indexStoreFactory = storeFactory)
    val hybrid = hybridQueryEngine(sql, dag, policies, indexManager, storage)
    val runtime =
        EmbeddedKdbRuntime(
            catalog = catalog,
            dag = dag,
            storage = storage,
            indexManager = indexManager,
            hybrid = hybrid,
            schema = schema,
            defaultNamespace = namespaceId,
            policyRegistry = policies,
            indexBlobs = blobs,
            indexStoreFactory = storeFactory,
        )
    if (!schema.isNone) {
        syncEmbedSchema(runtime, namespaceId, schema)
    }
    return runtime
}

/** The largest document value any namespace may allow (Go: embed.MaxDocumentValueBytes): values
 * are for small secrets and keys, carried inline with their document; files go in attachments. */
public const val MAX_DOCUMENT_VALUE_BYTES: Int = 256 shl 10

/** The cap a deployment that turns values on without naming one gets (Go:
 * DefaultDocumentValueMaxBytes). */
public const val DEFAULT_DOCUMENT_VALUE_MAX_BYTES: Int = 64 shl 10
