package dev.kdb.jdbc.file

import kotlin.io.path.createTempDirectory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class NamespaceMarkerTest {
    private fun writeMarker(
        dir: String,
        ns: String,
        json: String,
    ) {
        NamespacePaths.ensureDirs(dir, ns)
        NamespacePaths.metaFile(dir, ns).toFile().writeText(json)
    }

    @Test
    fun shallowRootsInGosMarker_refuseTheOpen() {
        val dir = createTempDirectory("kdb-shallow").toString()
        val root = "ab".repeat(32)
        writeMarker(dir, "app/data", """{"namespaceId":"app/data","shallowRoots":["$root"],"bodiesExternal":true}""")
        val e = assertFailsWith<ShallowNamespaceException> { openFileRuntime(dir, "app", "app/data", acquireDirectoryLock = false) }
        assertEquals(listOf(root), e.shallowRoots)
        assertTrue(e.message!!.contains("shallow root"), e.message)
    }

    @Test
    fun markersWithoutShallowRoots_open() {
        val dir = createTempDirectory("kdb-deep").toString()
        // Go's marker once a deepen has emptied the roots, and the CLI's own marker.
        writeMarker(dir, "app/deepened", """{"namespaceId":"app/deepened","bodiesExternal":true}""")
        writeMarker(dir, "app/cli", """{"namespaceId":"app/cli","createdAt":"1"}""")
        writeMarker(dir, "app/garbled", "not json")
        for (ns in listOf("app/deepened", "app/cli", "app/garbled", "app/none")) {
            assertEquals(emptyList(), NamespaceMarker.shallowRoots(dir, ns))
            openFileRuntime(dir, "app", ns, acquireDirectoryLock = false)
        }
    }

    @Test
    fun turningValuesOnRecordsTheFeatureBeforeAnyWrite() {
        val dir = createTempDirectory("kdb-values").toString()
        writeMarker(dir, "app/data", """{"namespaceId":"app/data","historyMode":"full"}""")
        val rt = openFileRuntime(dir, "app", "app/data", acquireDirectoryLock = false, documentValueMaxBytes = 1024)
        assertTrue(rt.documentValuesOn)
        assertEquals(1024, rt.documentValueMaxBytes)
        kotlinx.coroutines.runBlocking { rt.close() }
        // Recorded, every other field kept - as Go writes it.
        val marker = NamespacePaths.metaFile(dir, "app/data").toFile().readText()
        assertTrue(""""features":["document-values"]""" in marker, marker)
        assertTrue(""""historyMode":"full"""" in marker, marker)
        // Never comes off: reopened without the setting, the namespace still holds values but takes
        // no new ones (cap 0), as Go's reopen does.
        val again = openFileRuntime(dir, "app", "app/data", acquireDirectoryLock = false)
        assertTrue(again.documentValuesOn)
        assertEquals(0, again.documentValueMaxBytes)
        kotlinx.coroutines.runBlocking { again.close() }
        // A namespace that never turned them on has them off.
        val off = openFileRuntime(dir, "app", "app/other", acquireDirectoryLock = false)
        assertTrue(!off.documentValuesOn)
        kotlinx.coroutines.runBlocking { off.close() }
        assertFailsWith<IllegalArgumentException> {
            openFileRuntime(dir, "app", "app/big", acquireDirectoryLock = false, documentValueMaxBytes = (256 shl 10) + 1)
        }
    }
}
