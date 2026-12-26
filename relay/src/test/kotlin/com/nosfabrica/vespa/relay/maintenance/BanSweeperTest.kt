/*
 * Copyright (c) 2026 NosFabrica
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
 * Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN
 * AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
 * WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.ErasedEvent
import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip11RelayInfo.Nip11RelayInformation
import com.vitorpamplona.quartz.nip86RelayManagement.rpc.Nip86Request
import com.vitorpamplona.quartz.nip86RelayManagement.server.BanStore
import com.vitorpamplona.quartz.nip86RelayManagement.server.Nip86Server
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A ban erases in the background, remembers before it erases, survives failures, and an unban forgets. */
class BanSweeperTest {
    private val root = Files.createTempDirectory("bans").toFile()
    private val spammer = NostrSignerSync()
    private val bystander = NostrSignerSync()
    private val ledger = BlockedLedger(root, "relay", refreshMs = 0)
    private val store = NostrSemanticsStore(InMemoryEventIndex(), relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))
    private val theirs = Filter(authors = listOf(spammer.pubKey))

    @Volatile private var banned: Set<HexKey> = emptySet()

    /** How often [sweeper]'s poll has read the ban list. */
    private val polls = AtomicInteger()

    private fun note(
        signer: NostrSignerSync,
        n: Int,
    ): Event = signer.sign(1_700_000_000L + n * 40_000L, 1, emptyArray(), "note $n")

    private fun sweeper(
        ledger: BlockedLedger? = this.ledger,
        erase: suspend (HexKey, suspend (List<ErasedEvent>) -> Unit) -> Long = store::eraseAuthor,
    ) = BanSweeper({ banned.also { polls.incrementAndGet() } }, erase, ledger, pollMs = 10, settleMs = 10)

    /** Until the sweeper has polled a few times more, so one that was going to act has. */
    private suspend fun pollsAgain() {
        val from = polls.get()
        until { polls.get() >= from + 4 }
    }

    private suspend fun until(condition: suspend () -> Boolean) = withTimeout(10_000) { while (!condition()) delay(5) }

    @AfterTest
    fun clean() {
        root.deleteRecursively()
    }

    @Test
    fun `a banned author is erased and remembered and nobody else is touched`() =
        runBlocking {
            val spam = (1..30).map { note(spammer, it) }
            store.batchInsert(spam + note(bystander, 1))
            sweeper().start().use {
                banned = setOf(spammer.pubKey)
                until { store.count(theirs) == 0 }
            }
            assertEquals(spam.map { it.id }.toSet(), ledger.entries(theirs).map { it.id }.toSet())
            assertEquals(1, store.count(Filter()))
        }

    @Test
    fun `every id is in the ledger before it leaves the store`() =
        runBlocking {
            store.batchInsert((1..30).map { note(spammer, it) })
            var announced = 0
            banned = setOf(spammer.pubKey)
            sweeper(erase = { author, onErasing ->
                store.eraseAuthor(author) { batch ->
                    onErasing(batch)
                    announced += batch.size
                    val known = ledger.entries(theirs).map { it.id }.toSet()
                    assertTrue(batch.all { it.id in known })
                    assertEquals(batch.size, store.count(Filter(ids = batch.map { it.id })), "still stored when it is announced")
                }
            }).start().use { until { store.count(theirs) == 0 } }
            assertEquals(30, announced)
        }

    @Test
    fun `a ban answers while its erase still runs`() =
        runBlocking {
            val erasing = CompletableDeferred<Unit>()
            banned = setOf(spammer.pubKey)
            sweeper(erase = { _, _ ->
                erasing.complete(Unit)
                CompletableDeferred<Long>().await()
            }).use {
                it.reconcile()
                assertEquals(setOf(spammer.pubKey), ledger.blocked(), "blocked by the time the ban is answered")
                withTimeout(5_000) { erasing.await() }
            }
        }

    @Test
    fun `quartz's banpubkey reaches the sweep and its banevent the plain delete`() =
        runBlocking {
            val spam = (1..5).map { note(spammer, it) }
            val single = note(bystander, 1)
            store.batchInsert(spam + single)
            val bans = BanStore()
            val deleted = mutableListOf<Filter>()
            val info =
                object : Nip86Server.InfoHolder {
                    override fun get(): Nip11RelayInformation = error("no info call here")

                    override fun set(info: Nip11RelayInformation) = error("no info call here")
                }
            BanSweeper({ bans.listBannedPubkeys().mapTo(HashSet()) { it.first } }, store::eraseAuthor, ledger, pollMs = 60_000, settleMs = 10).use { sweeper ->
                val admin = "ad".repeat(32)
                val server =
                    Nip86Server(bans, info, { filter ->
                        sweeper.purge(filter) {
                            deleted += it
                            store.delete(it)
                        }
                    }, setOf(admin))
                server.dispatch(admin, Nip86Request("banpubkey", JsonArray(listOf(JsonPrimitive(spammer.pubKey), JsonPrimitive("spam")))))
                until { store.count(theirs) == 0 }
                assertTrue(deleted.isEmpty(), "a delete keeps no ids")
                assertEquals(spam.map { it.id }.toSet(), ledger.entries(theirs).map { it.id }.toSet())
                server.dispatch(admin, Nip86Request("banevent", JsonArray(listOf(JsonPrimitive(single.id), JsonPrimitive("spam")))))
                assertEquals(listOf(single.id), deleted.single().ids)
            }
        }

    @Test
    fun `a write admitted before the ban is caught by a later pass`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            val passes = AtomicInteger()
            banned = setOf(spammer.pubKey)
            sweeper(erase = { author, onErasing ->
                store.eraseAuthor(author, onErasing).also { if (passes.incrementAndGet() == 1) store.insert(note(spammer, 2)) }
            }).start().use {
                until { ledger.count(theirs) == 2 && store.count(theirs) == 0 }
            }
        }

    @Test
    fun `a failed erase is tried again`() =
        runBlocking {
            store.batchInsert((1..5).map { note(spammer, it) })
            val tries = AtomicInteger()
            banned = setOf(spammer.pubKey)
            sweeper(erase = { author, onErasing ->
                if (tries.incrementAndGet() < 3) error("vespa is away")
                store.eraseAuthor(author, onErasing)
            }).start().use { until { store.count(theirs) == 0 } }
            assertEquals(5, ledger.count(theirs))
        }

    @Test
    fun `an erase cancelled from within is tried again, and an unban still ends it`() =
        runBlocking {
            store.batchInsert((1..5).map { note(spammer, it) })
            val tries = AtomicInteger()
            banned = setOf(spammer.pubKey)
            sweeper(erase = { author, onErasing ->
                if (tries.incrementAndGet() < 3 || store.count(theirs) == 0) throw CancellationException("a request the engine client gave up on")
                store.eraseAuthor(author, onErasing)
            }).start().use {
                until { store.count(theirs) == 0 }
                banned = emptySet()
                until { ledger.blocked().isEmpty() }
                val ended = tries.get()
                delay(100)
                assertTrue(tries.get() <= ended + 1, "a lifted ban's sweep goes on")
            }
        }

    @Test
    fun `a ban list that could not be read is read again`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            val reads = AtomicInteger()
            BanSweeper({ if (reads.incrementAndGet() == 1) error("half written") else setOf(spammer.pubKey) }, store::eraseAuthor, ledger, pollMs = 10, settleMs = 10)
                .start()
                .use { until { store.count(theirs) == 0 } }
        }

    @Test
    fun `nothing is erased while the ledger cannot be written, and all of it once it can`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            val file = File(root, "a-file").apply { writeText("") }
            val late = BlockedLedger(file, "relay", refreshMs = 0)
            banned = setOf(spammer.pubKey)
            sweeper(ledger = late).start().use {
                pollsAgain()
                assertEquals(1, store.count(theirs))
                assertTrue(file.delete())
                until { store.count(theirs) == 0 }
            }
            assertEquals(1, late.count(theirs))
        }

    @Test
    fun `an erase a restart cut is finished by the next boot`() =
        runBlocking {
            store.batchInsert((1..5).map { note(spammer, it) })
            ledger.block(spammer.pubKey)
            banned = setOf(spammer.pubKey)
            sweeper().start().use { until { store.count(theirs) == 0 } }
            assertEquals(5, ledger.count(theirs))
        }

    @Test
    fun `an unban forgets the author`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            banned = setOf(spammer.pubKey)
            sweeper().start().use {
                until { store.count(theirs) == 0 }
                banned = emptySet()
                until { ledger.blocked().isEmpty() }
                store.insert(note(spammer, 2))
                pollsAgain()
            }
            assertEquals(1, store.count(theirs), "a lifted ban erases nothing more")
        }

    @Test
    fun `without a ledger the events still go`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            banned = setOf(spammer.pubKey, "not a key")
            sweeper(ledger = null).start().use { until { store.count(theirs) == 0 } }
        }

    @Test
    fun `a boot without its ban list keeps the ids`() =
        runBlocking {
            val spam = (1..5).map { note(spammer, it) }
            store.batchInsert(spam)
            banned = setOf(spammer.pubKey)
            sweeper().start().use { until { store.count(theirs) == 0 } }
            banned = emptySet()
            sweeper().start().use {
                pollsAgain()
                assertEquals(spam.map { it.id }.toSet(), ledger.entries(theirs).map { it.id }.toSet())
                // Banned again and then unbanned here, it is forgotten as any other.
                banned = setOf(spammer.pubKey)
                it.purge(theirs) { error("not a plain delete") }
                banned = emptySet()
                until { ledger.blocked().isEmpty() }
            }
        }

    @Test
    fun `a new ban sweeps an author whose unban no poll saw`() =
        runBlocking {
            store.batchInsert(listOf(note(spammer, 1)))
            banned = setOf(spammer.pubKey)
            val passes = AtomicInteger()
            BanSweeper({ banned }, { author, onErasing -> store.eraseAuthor(author, onErasing).also { passes.incrementAndGet() } }, ledger, pollMs = 60_000, settleMs = 10).use {
                it.purge(theirs) { error("not a plain delete") }
                // One pass that erased, then the two that find nothing.
                until { store.count(theirs) == 0 && passes.get() >= 3 }
                delay(50)
                store.insert(note(spammer, 2))
                it.purge(theirs) { error("not a plain delete") }
                until { store.count(theirs) == 0 }
            }
            assertEquals(2, ledger.count(theirs))
        }
}
