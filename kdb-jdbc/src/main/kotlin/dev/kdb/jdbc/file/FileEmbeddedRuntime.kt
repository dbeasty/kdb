package dev.kdb.jdbc.file

import dev.kdb.codec.KdbHash
import dev.kdb.dag.CommitDag
import dev.kdb.dag.inMemoryCommitDag
import dev.kdb.index.IndexCatalog
import dev.kdb.index.compositeIndexStoreFactory
import dev.kdb.index.productionIndexManager
import dev.kdb.index.storageAdapterIndexBlobStore
import dev.kdb.embed.EmbeddedKdbRuntime
import dev.kdb.policy.inMemoryNamespacePolicyRegistry
import dev.kdb.query.hybrid.hybridQueryEngine
import dev.kdb.schema.KdbSchema
import dev.kdb.schema.isNone
import dev.kdb.sql.sqlEngine
import dev.kdb.storage.DeltaSegmentReader
import dev.kdb.storage.DeltaSegmentWriter
import dev.kdb.storage.PlatformIoShim
import dev.kdb.storage.StorageAdapter
import dev.kdb.storage.StorageEngineConfig
import dev.kdb.storage.delta.DefaultDeltaSegmentReader
import dev.kdb.storage.delta.DefaultDeltaSegmentWriter
import dev.kdb.storage.engine.DefaultStorageEngineFactory
import dev.kdb.storage.engine.ServerStorageEngine
import dev.kdb.storage.engine.StorageEngineTarget
import dev.kdb.storage.io.FileBackedPlatformIoShimFactory
import dev.kdb.storage.io.SegmentNameBuilder
import dev.kdb.storage.io.PlatformIoConfig
import dev.kdb.embed.MAX_DOCUMENT_VALUE_BYTES
import kotlinx.coroutines.runBlocking

private const val DEFAULT_MEMORY_BUDGET: Long = 64L * 1024 * 1024

/**
 * Records that [namespaceId] under [dataRoot] holds document values - the marker's
 * `features: ["document-values"]`, as [openFileRuntime] writes it when values are turned on - and
 * turns them on in [runtime], which must be that namespace's file runtime. For a writer that takes
 * values it did not decide on itself (a replica holding what its host sends): call it before the
 * first value is written, so no build that knows the marker opens them without understanding them.
 * A no-op once marked.
 */
public fun markDocumentValues(
    runtime: EmbeddedKdbRuntime,
    dataRoot: String,
    namespaceId: String,
) {
    if (!NamespaceMarker.hasFeature(dataRoot, namespaceId, FEATURE_DOCUMENT_VALUES)) {
        NamespaceMarker.addFeature(dataRoot, namespaceId, FEATURE_DOCUMENT_VALUES)
    }
    runtime.documentValuesOn = true
}

public fun openFileRuntime(
    dataRoot: String,
    catalog: String,
    namespaceId: String,
    schema: KdbSchema = KdbSchema.NONE,
    acquireDirectoryLock: Boolean = true,
    lockHolder: String = "kdb-jdbc",
    /**
     * Turns document values on for [namespaceId] with this cap in bytes (Go:
     * FileRuntimeOptions.DocumentValueMaxBytes): 1..[MAX_DOCUMENT_VALUE_BYTES]. Turning them on
     * records `features: ["document-values"]` in the namespace marker before any write, and never
     * comes off. 0 takes no values - though a namespace whose marker has them still reads them.
     */
    documentValueMaxBytes: Int = 0,
): EmbeddedKdbRuntime {
    require(documentValueMaxBytes in 0..MAX_DOCUMENT_VALUE_BYTES) {
        "kdb: document value cap $documentValueMaxBytes bytes is outside 0..$MAX_DOCUMENT_VALUE_BYTES"
    }
    if (acquireDirectoryLock) {
        DataDirectoryLockRegistry.acquire(dataRoot, lockHolder)
    }
    NamespacePaths.ensureDirs(dataRoot, namespaceId)
    NamespaceMarker.checkFeatures(dataRoot, namespaceId)
    if (documentValueMaxBytes > 0 && !NamespaceMarker.hasFeature(dataRoot, namespaceId, FEATURE_DOCUMENT_VALUES)) {
        // Turned on: recorded before any write can carry a value, so a build that knows the marker
        // never opens these documents without understanding them (Go: OpenFileRuntime).
        NamespaceMarker.addFeature(dataRoot, namespaceId, FEATURE_DOCUMENT_VALUES)
    }
    val io =
        FileBackedPlatformIoShimFactory.open(
            PlatformIoConfig(
                rootDirectory = dataRoot,
                fsyncOnFlush = true,
            ),
        )
    val config =
        StorageEngineConfig(
            globalMemoryBudgetBytes = DEFAULT_MEMORY_BUDGET,
            ioShim = io,
        )
    val handle =
        runBlocking {
            DefaultStorageEngineFactory(StorageEngineTarget.SERVER).open(namespaceId, config)
        }
    runBlocking {
        (handle.adapter as? ServerStorageEngine)?.recoverBlobsFromWal()
    }
    val deltaWriter =
        handle.deltaWriter
            ?: error("SERVER storage engine requires delta writer for file mode")
    val restored = runBlocking { restoreNamespace(dataRoot, namespaceId, io, handle.adapter, handle.deltaReader!!) }
    val dag: CommitDag =
        PersistingCommitDag(
            restored.dag,
            DeltaCommitPersistence(namespaceId, deltaWriter),
        )
    val storage = handle.adapter
    // Layer 16 §6.5/§9.2: one blob store shared by the manager (catalog) and the store factory
    // (snapshots), with pointers that survive a restart - otherwise the snapshot bytes are on disk
    // under a name nothing can resolve, and every index is silently rebuilt by scan on each open.
    val blobs =
        storageAdapterIndexBlobStore(
            storage,
            FileIndexBlobPointers(NamespacePaths.indexPointersFile(dataRoot, namespaceId)),
        )
    val storeFactory = compositeIndexStoreFactory(dag, storage, blobs = blobs)
    val indexManager = productionIndexManager(dag, storage, blobs = blobs)
    runBlocking {
        indexManager.bindNamespace(namespaceId, dag)
        val registry = indexManager.registryFor(namespaceId)
        // Recreate the indexes this namespace had before the restart, then restore each snapshot -
        // a missing or stale one rebuilds from a scan at head (§6.5, §10).
        IndexCatalog.load(blobs, namespaceId)?.let { registry.loadCatalog(it, storeFactory) }
        registry.restoreOrRebuild(dag, storage)
        if (!schema.isNone) {
            registry.syncSchema(
                KdbSchema.NONE,
                schema,
                storeFactory,
                dag,
                storage,
            )
            indexManager.writer.rebuildAll(
                dag.head(),
                dag,
                registry,
                storage,
                schema,
            )
        }
    }
    val policies = inMemoryNamespacePolicyRegistry()
    val sql = sqlEngine(indexManager, storage, dag, indexStoreFactory = storeFactory)
    val hybrid = hybridQueryEngine(sql, dag, policies, indexManager, storage)
    return EmbeddedKdbRuntime(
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
        attachmentShim = io,
    ).also { rt ->
        rt.documentValueMaxBytes = documentValueMaxBytes
        rt.documentValuesOn = NamespaceMarker.hasFeature(dataRoot, namespaceId, FEATURE_DOCUMENT_VALUES)
        // A snapshot installed from a peer is made durable as Go makes it (FileSnapshotPersistence),
        // and the roots earlier installs left are known again.
        rt.snapshotPersistence = FileSnapshotPersistence(dataRoot, io)
        val roots = NamespaceMarker.shallowRoots(dataRoot, namespaceId).mapNotNull { runCatching { KdbHash.fromHex(it) }.getOrNull() }
        if (roots.isNotEmpty()) rt.shallowRoots[namespaceId] = roots.toMutableSet()
        val engine = storage as? ServerStorageEngine
        runBlocking {
            if (engine != null) installCheckpoints(rt, dataRoot, namespaceId, io, engine, deltaWriter, restored)
            rt.addCloseHook { handle.close() }
        }
    }
}

/**
 * Go's checkpoint policy for a file runtime: one right after an open that replayed the whole log
 * (checkpointAfterFullReplay), and one at close once the writer is sealed (checkpointOnClose) -
 * skipped at close when nothing has changed since the checkpoint this runtime opened from or wrote.
 */
private suspend fun installCheckpoints(
    rt: EmbeddedKdbRuntime,
    dataRoot: String,
    namespaceId: String,
    io: PlatformIoShim,
    engine: ServerStorageEngine,
    writer: DeltaSegmentWriter,
    restored: Restored,
) {
    val cp = NamespaceCheckpointer(dataRoot, namespaceId, io, engine, rt.dag) { rt.shallowRoots[namespaceId]?.toSet().orEmpty() }
    cp.foreignOnDisk = restored.foreignCheckpoint
    restored.fromCheckpoint?.let { cp.remember(it.segments) }
    val writerSeq = (writer as? DefaultDeltaSegmentWriter)?.sequence
    // A squash catch-up is durable only through a checkpoint (Go's PersistSquash).
    if (writerSeq != null) rt.squashPersistence = FileSquashPersistence(dataRoot, io, cp, writerSeq)
    var current = restored.fromCheckpoint != null && restored.tailSegments == 0
    if (!current && restored.replayedInFull && writerSeq != null && writerSeq > 0) {
        // Strictly below the writer's own segment: that one takes this session's commits.
        cp.save(writerSeq - 1)?.let { why ->
            System.err.println("kdb: namespace $namespaceId: no checkpoint after the full replay ($why) - the next open will replay the log again")
        } ?: run { current = true }
    }
    val refsAtOpen = refsOf(rt)
    val rootsAtOpen = rt.shallowRoots[namespaceId]?.toSet().orEmpty()
    rt.addCloseHook {
        writer.flush()
        val wrote = writer.currentSizeBytes > 0
        if (!writer.isSealed) writer.seal()
        val changed = !current || wrote || refsOf(rt) != refsAtOpen || rt.shallowRoots[namespaceId]?.toSet().orEmpty() != rootsAtOpen
        if (!changed) return@addCloseHook
        val through = (writerSeq ?: 0).let { if (wrote) it else it - 1 }
        // As Go's saveCheckpoint: an empty log has nothing to claim, and a snapshot install's own
        // checkpoint (through -1) already records the state.
        if (through < 0) return@addCloseHook
        cp.save(through)?.let { why ->
            System.err.println("kdb: namespace $namespaceId: no checkpoint on close ($why) - the next open will replay the log")
        }
    }
}

private suspend fun refsOf(rt: EmbeddedKdbRuntime): Pair<List<Any>, List<Any>> =
    rt.dag.listBranches().map { it.name to it.headHash } to rt.dag.listTags().map { it.name to it.commitHash }

/** How [restoreNamespace] rebuilt the namespace. */
private class Restored(
    val dag: CommitDag,
    /** The checkpoint it opened from, or null when it replayed the log. */
    val fromCheckpoint: GoCheckpoint? = null,
    val tailSegments: Int = 0,
    val replayedInFull: Boolean = false,
    /** A checkpoint is on disk that this build does not read (CheckpointOpen.foreign). */
    val foreignCheckpoint: Boolean = false,
)

/**
 * Rebuilds the namespace's DAG and live state: from Go's checkpoint and the log after it when the
 * checkpoint is usable (CheckpointOpen), else by replaying the whole log - Go's restoreNamespace.
 * A full replay is refused, as Go refuses it, where it cannot rebuild the namespace: one with
 * shallow roots (state only the checkpoint holds) or a truncated log.
 */
private suspend fun restoreNamespace(
    dataRoot: String,
    namespaceId: String,
    io: PlatformIoShim,
    storage: StorageAdapter,
    reader: DeltaSegmentReader,
): Restored {
    NamespaceMarker.checkFeatures(dataRoot, namespaceId)
    val marker = NamespaceMarker.roots(dataRoot, namespaceId)
    fun hashes(hexes: List<String>): Set<KdbHash> = hexes.mapNotNull { runCatching { KdbHash.fromHex(it) }.getOrNull() }.toSet()
    val graft = hashes(marker.graftRoots)
    val decisions = CrossNamespaceDecisions(dataRoot)
    val engine = storage as? ServerStorageEngine
    val opener =
        if (engine != null && reader is DefaultDeltaSegmentReader) {
            CheckpointOpen(dataRoot, namespaceId, io, engine, reader, decisions, hashes(marker.shallowRoots), graft)
        } else {
            null
        }
    if (opener != null) opener.open()?.let { return Restored(it, opener.opened, opener.tailSegments) }
    val why = opener?.whyNot ?: "this storage engine cannot restore one"
    if (marker.shallowRoots.isNotEmpty()) {
        throw ShallowNamespaceException(namespaceId, marker.shallowRoots, "the checkpoint: $why")
    }
    val deltaPrefix = SegmentNameBuilder.namespacePrefix(namespaceId) + "delta/"
    val lowest =
        io.listSegments(namespaceId)
            .filter { it.startsWith(deltaPrefix) }
            .mapNotNull { SegmentNameBuilder.parseDeltaSequencedFileName(it.removePrefix(deltaPrefix)) }
            .minOrNull()
    if (lowest != null && lowest > 0) {
        // Sequences start at zero and are never reused: segments below this were deleted.
        throw TruncatedLogException(namespaceId, lowest, "the checkpoint: $why")
    }
    if (why != "there is none") {
        System.err.println("kdb: namespace $namespaceId: ignoring the checkpoint and replaying the log in full - $why")
    }
    val dag = inMemoryCommitDag(namespaceId)
    DeltaNamespaceReplayer.replay(dag, storage, reader, decisions, shallow = graft)
    return Restored(dag, replayedInFull = true, foreignCheckpoint = opener?.foreign == true)
}
