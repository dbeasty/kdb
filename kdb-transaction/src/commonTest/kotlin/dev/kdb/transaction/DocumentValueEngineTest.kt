package dev.kdb.transaction

import dev.kdb.codec.KdbHash
import dev.kdb.codec.KdbTimestamp
import dev.kdb.codec.KdbUuid
import dev.kdb.dag.CommitDag
import dev.kdb.dag.inMemoryCommitDag
import dev.kdb.document.KdbDocument
import dev.kdb.document.KdbOp
import dev.kdb.document.KdbPrecondition
import dev.kdb.document.KdbPreconditionKind
import dev.kdb.document.KdbTransaction
import dev.kdb.document.KdbValueMode
import dev.kdb.error.ConflictOperationType
import dev.kdb.storage.mem.InMemoryStorageAdapter
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull

/**
 * Document values in the engine, as Go stages them (go/kdb/transaction default_engine.go and
 * preconditions.go): keep, set and clear; a replace keeps the stored value, read from the tree the
 * write lands on; preconditions are checked there, whatever the conflict policy; and a merge rebase
 * spells a branch's value out as set or clear.
 */
class DocumentValueEngineTest {
    private val ns = "app/values"
    private val id = KdbUuid(7L, 7L)

    private class Fixture(
        val dag: CommitDag,
        val storage: InMemoryStorageAdapter,
        val engine: TransactionEngine,
    )

    private fun fixture(policy: ConflictPolicy = ConflictPolicy.STRICT) = Fixture(inMemoryCommitDag("app/values"), InMemoryStorageAdapter(), transactionEngine(policy))

    private suspend fun Fixture.commit(
        vararg ops: KdbOp,
        base: KdbHash? = null,
        pre: List<KdbPrecondition> = emptyList(),
    ): TransactionResult =
        engine.commit(
            KdbTransaction(KdbUuid.random(), base ?: dag.head(), ops.toList(), KdbTimestamp.now(), KdbUuid.random(), preconditions = pre),
            dag,
            storage,
        )

    private suspend fun Fixture.ok(
        vararg ops: KdbOp,
        base: KdbHash? = null,
        pre: List<KdbPrecondition> = emptyList(),
    ): KdbHash = assertIs<TransactionResult.Success>(commit(*ops, base = base, pre = pre)).commit.hash

    private suspend fun Fixture.doc(): KdbDocument? = storage.getDocument(ns, id, dag.getCommitOrThrow(dag.head()).documentTreeHash)

    private fun set(
        json: String,
        v: String,
        replace: Boolean = false,
    ) = KdbOp.Write(id, json, replace = replace, value = v.encodeToByteArray(), valueMode = KdbValueMode.SET)

    @Test
    fun keepSetAndClear() =
        runTest {
            val f = fixture()
            f.ok(set("""{"a":1}""", "v1"))
            // A merge keeps it; so does a replace that names none.
            f.ok(KdbOp.Write(id, """{"b":2}"""))
            assertEquals("""{"a":1,"b":2}""", f.doc()?.json)
            assertContentEquals("v1".encodeToByteArray(), f.doc()?.value)
            f.ok(KdbOp.Write(id, """{"c":3}""", replace = true))
            assertEquals("""{"c":3}""", f.doc()?.json)
            assertContentEquals("v1".encodeToByteArray(), f.doc()?.value)
            // Set replaces it whole; clear drops it, JSON merged as ever.
            f.ok(set("{}", "v2"))
            assertContentEquals("v2".encodeToByteArray(), f.doc()?.value)
            f.ok(KdbOp.Write(id, """{"d":4}""", valueMode = KdbValueMode.CLEAR))
            assertNull(f.doc()?.value)
            assertEquals("""{"c":3,"d":4}""", f.doc()?.json)
            // A set with no bytes is a clear: empty is no value.
            f.ok(set("{}", "v3"))
            f.ok(KdbOp.Write(id, "{}", valueMode = KdbValueMode.SET))
            assertNull(f.doc()?.value)
        }

    @Test
    fun aReplaceKeepsTheValueStoredNowNotTheOneAtItsBase() =
        runTest {
            val f = fixture(ConflictPolicy.LAST_WRITE)
            val old = f.ok(set("""{"a":1}""", "v1"))
            f.ok(set("{}", "v2"))
            // Based on the older head: keeping the value from there would write v1 back over v2.
            f.ok(KdbOp.Write(id, """{"b":2}""", replace = true), base = old)
            assertContentEquals("v2".encodeToByteArray(), f.doc()?.value)
            assertEquals("""{"b":2}""", f.doc()?.json)
        }

    @Test
    fun preconditionsAreCheckedAgainstTheTreeTheWriteLandsOn() =
        runTest {
            for (policy in listOf(ConflictPolicy.STRICT, ConflictPolicy.LAST_WRITE)) {
                val f = fixture(policy)
                val first = f.ok(set("""{"a":1}""", "v1"), pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_ABSENT)))
                val hash = f.doc()!!.contentHash

                // Insert-if-absent over a document: refused, naming the hash that is there.
                val absent = assertIs<TransactionResult.Conflict>(f.commit(set("{}", "x"), pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_ABSENT))))
                assertEquals(ConflictOperationType.PRECONDITION_FAILED, absent.report.conflicts.single().operationType)
                assertEquals(hash.toHex(), absent.report.conflicts.single().actualContentHash)

                // Compare-and-set on the current hash passes, even from an older base under STRICT:
                // the precondition was the check.
                f.ok(KdbOp.Write(id, """{"b":2}"""), base = first, pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_CONTENT_HASH, hash)))
                val now = f.doc()!!
                assertEquals("""{"a":1,"b":2}""", now.json, "$policy")
                // The hash it compared is stale now - refused even for a write identical to what is stored.
                val stale =
                    assertIs<TransactionResult.Conflict>(
                        f.commit(KdbOp.Write(id, now.json, replace = true), pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_CONTENT_HASH, hash))),
                    )
                assertEquals(now.contentHash.toHex(), stale.report.conflicts.single().actualContentHash)
                // The value is in the hash: a value change alone makes it stale.
                f.ok(set("{}", "v2"))
                assertIs<TransactionResult.Conflict>(
                    f.commit(KdbOp.Write(id, "{}"), pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_CONTENT_HASH, now.contentHash))),
                )
                // A malformed set is the client's error, not a conflict.
                assertIs<TransactionResult.SchemaError>(
                    f.commit(
                        KdbOp.Write(id, "{}"),
                        pre = listOf(KdbPrecondition(0, KdbPreconditionKind.EXPECT_PRESENT), KdbPrecondition(0, KdbPreconditionKind.EXPECT_ABSENT)),
                    ),
                )
                assertIs<TransactionResult.SchemaError>(f.commit(KdbOp.Write(id, "{}"), pre = listOf(KdbPrecondition(1, KdbPreconditionKind.EXPECT_PRESENT))))
            }
        }

    @Test
    fun aMergeCarriesTheBranchesValueChange() =
        runTest {
            for (branchClears in listOf(false, true)) {
                val f = fixture()
                suspend fun on(
                    target: KdbHash,
                    vararg ops: KdbOp,
                ): KdbHash {
                    val tx = KdbTransaction(KdbUuid.random(), target, ops.toList(), KdbTimestamp.now(), KdbUuid.random())
                    return assertIs<TransactionResult.Success>(f.engine.replay(tx, f.dag, f.storage, replayTarget = target)).commit.hash
                }
                val base = on(f.dag.head(), set("""{"a":1}""", "v1"))
                val primary = on(base, KdbOp.Write(id, """{"p":1}"""))
                val branch = on(base, if (branchClears) KdbOp.Write(id, "{}", valueMode = KdbValueMode.CLEAR) else set("{}", "v2"))
                val merged = assertIs<TransactionResult.Success>(f.engine.merge(primary, branch, f.dag, f.storage)).commit
                val d = f.storage.getDocument(ns, id, merged.documentTreeHash)!!
                assertEquals("""{"a":1,"p":1}""", d.json)
                if (branchClears) assertNull(d.value) else assertContentEquals("v2".encodeToByteArray(), d.value)
            }
        }
}
