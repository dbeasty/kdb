package dev.kdb.replica

import kotlinx.coroutines.runBlocking
import org.junit.AfterClass
import org.junit.Assume.assumeTrue
import org.junit.BeforeClass
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Document values (docs/kdb-document-value-and-batch-get-design.md) between a real Go node
 * (go/cmd/kdb-replicahost, values on) and a Kotlin replica, which offers the "values" capability:
 * each document's value arrives beside its body in snapshot, object-fetch and projection pages and
 * in pulled commits, is checked with it against the content hash, and survives a local JSON write.
 * Skipped when there is no Go toolchain.
 */
class LiveValuesTest {
    companion object {
        private var host: GoHost? = null

        @BeforeClass
        @JvmStatic
        fun startHost() {
            if (goAvailable()) host = GoHost.start()
        }

        @AfterClass
        @JvmStatic
        fun stopHost() {
            host?.stop()
        }
    }

    private val opened = ArrayList<Replica>()

    @AfterTest
    fun closeReplicas() =
        runBlocking {
            for (r in opened) r.close()
        }

    private fun host(): GoHost {
        assumeTrue("no Go toolchain", host != null)
        return host!!
    }

    private suspend fun replica(
        spec: NamespaceSpec,
        configure: (ReplicaOptions) -> ReplicaOptions = { it },
    ): Replica =
        Replica.open(
            configure(
                ReplicaOptions(store = MemoryReplicaStore(), url = host().url, namespaces = listOf(spec), token = "rw-token", autoSync = false),
            ),
        ).also { opened += it }

    private fun bytes(vararg b: Int) = ByteArray(b.size) { b[it].toByte() }

    /** Seeds [n] documents, every third with a value; returns their ids. */
    private fun seed(
        h: GoHost,
        ns: String,
        n: Int,
        region: (Int) -> String = { "EU" },
    ): List<String> =
        List(n) { i ->
            randomUuid().also { id ->
                val json = """{"region":"${region(i)}","i":$i}"""
                if (i % 3 == 0) h.putValue(ns, id, json, bytes(i, 0, 255)) else h.put(ns, id, json)
            }
        }

    private suspend fun assertSameAsHost(
        h: GoHost,
        r: Replica,
        ns: String,
    ) {
        assertEquals(h.docs(ns), docsOf(r, ns))
        assertEquals(h.values(ns), valuesOf(r, ns))
        val (head, tree) = h.head(ns)
        assertEquals(head, r.namespace(ns).head)
        assertEquals(tree, r.namespace(ns).rootHash(), "the replica's tree, values hashed in, is the host's")
    }

    /** Sets, clears, changes only the value of, and JSON-writes (keeping the value of) four documents. */
    private fun changeValues(
        h: GoHost,
        ns: String,
        ids: List<String>,
    ) {
        h.putValue(ns, ids[1], """{"region":"EU","i":1}""", bytes(7, 7))
        h.putValue(ns, ids[0], """{"region":"EU","i":0}""", null)
        h.putValue(ns, ids[3], """{"region":"EU","i":3}""", bytes(42))
        h.put(ns, ids[6], """{"region":"EU","i":"six"}""")
    }

    @Test
    fun aSnapshotThenReplayedCommitsCarryValues() =
        runBlocking {
            val h = host()
            val ns = "app/v/boot"
            val ids = seed(h, ns, 12)
            val r = replica(NamespaceSpec.Full(ns)) { it.copy(pageBytes = 256) } // several snapshot pages
            assertEquals("snapshot", r.syncNow().single().route)
            assertSameAsHost(h, r, ns)
            assertEquals(bytes(3, 0, 255).toList(), r.document(ns, ids[3])?.value?.toList())

            changeValues(h, ns, ids)
            val res = r.syncNow().single()
            assertEquals("replay", res.route)
            assertSameAsHost(h, r, ns)
            assertNull(r.document(ns, ids[0])?.value, "a cleared value is gone")
            assertEquals(listOf<Byte>(42), r.document(ns, ids[3])?.value?.toList())
            assertEquals(bytes(6, 0, 255).toList(), r.document(ns, ids[6])?.value?.toList(), "a JSON write keeps the value")
        }

    @Test
    fun aSquashConvergesValuesThroughObjectFetch() =
        runBlocking {
            val h = host()
            val ns = "app/v/squash"
            val ids = seed(h, ns, 9)
            val r = replica(NamespaceSpec.Full(ns)) { it.copy(catchUp = CatchUp.SQUASH) }
            r.syncNow()
            changeValues(h, ns, ids)
            assertEquals("squash", r.syncNow().single().route)
            assertSameAsHost(h, r, ns)
        }

    @Test
    fun localWritesKeepSetAndClearValuesAndPushThem() =
        runBlocking {
            val h = host()
            val ns = "app/v/local"
            val ids = seed(h, ns, 4)
            val r = replica(NamespaceSpec.Full(ns))
            r.syncNow()
            r.put(ns, ids[0], """{"local":"keeps"}""") // keeps ids[0]'s value
            r.put(ns, ids[1], """{"local":"sets"}""", bytes(1, 2, 3))
            r.put(ns, ids[3], """{"local":"clears"}""", null)
            r.syncNow()
            assertEquals(bytes(0, 0, 255).toList(), h.values(ns)[ids[0]])
            assertEquals(bytes(1, 2, 3).toList(), h.values(ns)[ids[1]])
            assertNull(h.values(ns)[ids[3]])
            assertSameAsHost(h, r, ns)
        }

    @Test
    fun aFileReplicaHoldsValuesAcrossAReopenAndMarksItsNamespace() =
        runBlocking {
            val h = host()
            val ns = "app/v/file"
            val ids = seed(h, ns, 9)
            val dir = Files.createTempDirectory("kdb-replica-values").toString()
            suspend fun open() = replica(NamespaceSpec.Full(ns)) { it.copy(fullNamespaces = fileNamespaces(dir)) }
            val r1 = open()
            assertEquals("snapshot", r1.syncNow().single().route)
            assertSameAsHost(h, r1, ns)
            changeValues(h, ns, ids)
            assertEquals("replay", r1.syncNow().single().route)
            assertSameAsHost(h, r1, ns)
            opened.remove(r1)
            r1.close()
            val marker = Files.readString(Path.of(dir, "ns", "app", "v", "file", "meta.json"))
            assertTrue("document-values" in marker, "the namespace's marker records values: $marker")

            val r2 = open()
            assertSameAsHost(h, r2, ns)
        }

    @Test
    fun aProjectionHoldsValuesAndItsWriteBackKeepsThem() =
        runBlocking {
            val h = host()
            val ns = "shop/v/orders"
            val ids = seed(h, ns, 9) { if (it % 2 == 0) "EU" else "US" }
            val r = replica(NamespaceSpec.Filtered(ns, "region = 'EU'", true))
            r.syncNow()
            val eu = ids.filterIndexed { i, _ -> i % 2 == 0 }
            assertEquals(h.values(ns).filterKeys { it in eu }, valuesOf(r, ns))
            assertEquals(bytes(0, 0, 255).toList(), r.document(ns, ids[0])?.value?.toList())

            // Write-back carries JSON; the source keeps the value, and so does the projection. The
            // write's base hash covers the value, so the source takes it.
            r.put(ns, ids[0], """{"region":"EU","written":true}""")
            val res = r.syncNow()
            assertTrue(r.lastProjectionResults.single().rejected.isEmpty(), "$res")
            assertEquals("""{"region":"EU","written":true}""", h.docs(ns)[ids[0]])
            assertEquals(bytes(0, 0, 255).toList(), h.values(ns)[ids[0]])
            assertEquals(bytes(0, 0, 255).toList(), r.document(ns, ids[0])?.value?.toList())

            // A value change at the source reaches the projection.
            h.putValue(ns, ids[2], """{"region":"EU","i":2}""", bytes(5))
            r.syncNow()
            assertEquals(listOf<Byte>(5), r.document(ns, ids[2])?.value?.toList())
            // And a value write on a projection is refused, not sent without its value.
            assertFailsWith<IllegalArgumentException> { r.put(ns, ids[0], "{}", bytes(1)) }
            Unit
        }
}
