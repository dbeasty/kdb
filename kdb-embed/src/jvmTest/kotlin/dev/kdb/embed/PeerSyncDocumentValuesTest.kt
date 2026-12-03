package dev.kdb.embed

import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.document.KdbDocument
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbTransaction
import dev.kdb.document.KdbValueMode
import dev.kdb.peersync.DocumentValuesOffException
import dev.kdb.peersync.PeerClientConfig
import dev.kdb.peersync.PeerHostConfig
import dev.kdb.peersync.RemotePeerException
import dev.kdb.peersync.peerSyncClient
import dev.kdb.peersync.peerSyncHost
import dev.kdb.stream.InMemoryWireTransport
import dev.kdb.wire.defaultWireCodec
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * Document values over Kotlin peer sync v2 (docs/kdb-document-value-and-batch-get-design.md, Item 1
 * part 3): a snapshot page carries each document's value beside its body, a pulled commit carries
 * it in its write, and a namespace that takes no values here refuses both rather than hold values
 * nothing records (Go's ErrValuesOff).
 */
class PeerSyncDocumentValuesTest {
    private val wire = defaultWireCodec()
    private val ns = "app/values"

    private suspend fun runtime(valuesOn: Boolean): EmbeddedKdbRuntime =
        openMemoryRuntime("app", ns).also {
            it.documentValuesOn = valuesOn
            it.documentValueMaxBytes = if (valuesOn) 64 shl 10 else 0
        }

    private suspend fun host(
        rt: EmbeddedKdbRuntime,
        hub: String,
    ) = peerSyncHost(wire, rt.dag, rt.storage).also {
        it.start(
            PeerHostConfig(
                ns, "host-$hub", hub, materializeCommit = { c -> materializeCommit(rt, ns, c) }, blobs = rt.peerBlobStore(ns),
                snapshots = rt.peerSnapshots(ns), documentValuesOn = { rt.documentValuesOn },
            ),
        )
    }

    private suspend fun sync(
        rt: EmbeddedKdbRuntime,
        hub: String,
        prefer: Boolean,
        push: Boolean = false,
    ) {
        val client = peerSyncClient(wire, InMemoryWireTransport(), rt.dag, rt.storage)
        try {
            val session =
                client.connect(
                    PeerClientConfig(
                        ns, "node-$hub-${KdbUuid.random()}", "memory://$hub", blobs = rt.peerBlobStore(ns),
                        snapshots = rt.peerSnapshots(ns), materializeCommit = { materializeCommit(rt, ns, it) },
                        preferSnapshot = prefer, documentValuesOn = { rt.documentValuesOn },
                    ),
                )
            if (push) session.syncBidirectional() else session.pullMissing()
        } finally {
            client.disconnect()
        }
    }

    /** One commit of [ops] on [rt]'s head, through the engine (which resolves each value mode). */
    private suspend fun write(
        rt: EmbeddedKdbRuntime,
        vararg ops: KdbOp,
    ) {
        val head = rt.dag.head()
        val tx = KdbTransaction(KdbUuid.random(), head, ops.toList(), KdbTimestamp.now(), KdbUuid.random())
        commitViaEngine(rt, ns, tx, targetHead = head)
    }

    private fun set(
        id: KdbUuid,
        json: String,
        value: ByteArray,
    ) = KdbOp.Write(id, json, value = value, valueMode = KdbValueMode.SET)

    private suspend fun doc(
        rt: EmbeddedKdbRuntime,
        id: KdbUuid,
    ): KdbDocument? = rt.storage.getDocument(ns, id, rt.dag.getCommitOrThrow(rt.dag.head()).documentTreeHash)

    private suspend fun assertSameDocs(
        want: EmbeddedKdbRuntime,
        got: EmbeddedKdbRuntime,
        ids: List<KdbUuid>,
    ) {
        assertEquals(want.dag.head(), got.dag.head())
        for (id in ids) {
            val w = doc(want, id)
            val g = doc(got, id)
            assertEquals(w?.json, g?.json, "$id json")
            assertEquals(w?.value?.toList(), g?.value?.toList(), "$id value")
        }
    }

    @Test
    fun snapshotsAndPulledCommitsCarryValues() =
        runBlocking {
            val a = runtime(valuesOn = true)
            val ids = (0 until 12).map { KdbUuid.random() }
            for ((i, id) in ids.withIndex()) {
                if (i % 3 == 0) write(a, set(id, """{"n":$i}""", byteArrayOf(i.toByte(), 0, -1))) else write(a, KdbOp.Write(id, """{"n":$i}"""))
            }
            val hostA = host(a, "val-a")

            // A fresh node bootstraps from A's snapshot: every document with its value.
            val b = runtime(valuesOn = true)
            sync(b, "val-a", prefer = true)
            assertEquals(listOf(a.dag.head()), b.shallowRootsOf(ns), "bootstrapped from a snapshot")
            assertSameDocs(a, b, ids)
            assertEquals(listOf<Byte>(3, 0, -1), doc(b, ids[3])?.value?.toList())

            // Then commits: a value set, a value cleared, a value-only change, a JSON write keeping
            // its value - each pulled as history on top of the root.
            write(a, set(ids[1], """{"n":1}""", byteArrayOf(9, 9)))
            write(a, KdbOp.Write(ids[0], """{"n":0}""", valueMode = KdbValueMode.CLEAR))
            write(a, set(ids[3], """{"n":3}""", byteArrayOf(42)))
            write(a, KdbOp.Write(ids[6], """{"n":"six"}"""))
            sync(b, "val-a", prefer = true)
            assertSameDocs(a, b, ids)
            assertEquals(listOf<Byte>(9, 9), doc(b, ids[1])?.value?.toList())
            assertNull(doc(b, ids[0])?.value)
            assertEquals(listOf<Byte>(42), doc(b, ids[3])?.value?.toList())
            assertEquals(listOf<Byte>(6, 0, -1), doc(b, ids[6])?.value?.toList(), "a JSON write keeps the value")

            // B is shallow: its own host serves a snapshot with values to a third fresh node.
            val hostB = host(b, "val-b")
            val c = runtime(valuesOn = true)
            sync(c, "val-b", prefer = false)
            assertEquals(listOf(b.dag.head()), c.shallowRootsOf(ns))
            assertSameDocs(b, c, ids)
            hostA.stop()
            hostB.stop()
        }

    @Test
    fun aNamespaceWithValuesOffRefusesASnapshotWithValues() =
        runBlocking {
            val a = runtime(valuesOn = true)
            val id = KdbUuid.random()
            write(a, set(id, """{"k":1}""", byteArrayOf(1)))
            val hostA = host(a, "off-snap")
            val b = runtime(valuesOn = false)
            val genesis = b.dag.head()
            val e = runCatching { sync(b, "off-snap", prefer = true) }.exceptionOrNull()
            assertTrue(e is DocumentValuesOffException, "$e")
            assertEquals(genesis, b.dag.head(), "nothing was installed")
            assertTrue(b.shallowRootsOf(ns).isEmpty())
            hostA.stop()
        }

    @Test
    fun aNamespaceWithValuesOffRefusesPulledAndPushedCommitsWithValues() =
        runBlocking {
            // Pulled: B replays A's history, then A writes a value.
            val a = runtime(valuesOn = true)
            write(a, KdbOp.Write(KdbUuid.random(), """{"plain":true}"""))
            val hostA = host(a, "off-pull")
            val b = runtime(valuesOn = false)
            sync(b, "off-pull", prefer = false)
            assertEquals(a.dag.head(), b.dag.head())
            val before = b.dag.head()
            write(a, set(KdbUuid.random(), """{"k":2}""", byteArrayOf(2)))
            val e = runCatching { sync(b, "off-pull", prefer = false) }.exceptionOrNull()
            assertTrue(e is DocumentValuesOffException, "$e")
            assertEquals(before, b.dag.head())
            assertTrue(!b.dag.hasCommit(a.dag.head()), "the commit was not stored")
            hostA.stop()

            // Pushed: a node with values pushes a commit carrying one to a host that takes none.
            val host = runtime(valuesOn = false)
            val hostH = host(host, "off-push")
            val p = runtime(valuesOn = true)
            sync(p, "off-push", prefer = false)
            write(p, set(KdbUuid.random(), """{"k":3}""", byteArrayOf(3)))
            val pushed = runCatching { sync(p, "off-push", prefer = false, push = true) }.exceptionOrNull()
            val remote = pushed as? RemotePeerException ?: fail("push was not refused: $pushed")
            assertTrue("takes no document values" in (remote.message ?: ""), remote.message)
            assertTrue(!host.dag.hasCommit(p.dag.head()))
            hostH.stop()
        }

    @Test
    fun aNamespaceWithValuesOffStillSyncsDocumentsWithout() =
        runBlocking {
            val a = runtime(valuesOn = true)
            val id = KdbUuid.random()
            write(a, KdbOp.Write(id, """{"k":0}"""))
            val hostA = host(a, "off-none")
            val b = runtime(valuesOn = false)
            sync(b, "off-none", prefer = true)
            assertNotNull(doc(b, id))
            assertEquals(a.dag.head(), b.dag.head())
            hostA.stop()
        }
}
