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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.sync.heal.HealQueue
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.nosfabrica.vespa.relay.sync.refused.RouterRefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.utils.EventFactory
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.File
import java.io.IOException
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A blocked author's events are downloaded from no peer twice, and from none at all once the relay erased them. */
class BlockedIndexTest {
    private val root = Files.createTempDirectory("blocked-sync").toFile()
    private val relaySide = BlockedLedger(root, "relay", refreshMs = 0)
    private val ledger = BlockedLedger(root, "sync", refreshMs = 0)
    private val url = RelayUrlNormalizer.normalize("wss://peer.example")
    private val spammer = NostrSignerSync()
    private val friend = NostrSignerSync()
    private val spam = (1..40).map { note(spammer, it) }
    private val wanted = (1..7).map { note(friend, it) }
    private val notes = Filter(kinds = listOf(1))

    private fun note(
        signer: NostrSignerSync,
        n: Int,
    ): Event = signer.sign(1_700_000_000L + n * 10_000L, 1, emptyArray(), "note $n")

    private fun remembered(events: List<Event>) = events.map { BlockedId(it.id, it.createdAt, it.kind) }

    private fun held(events: List<Event>) = NegentropyLocalIndex.of(events.map { IdAndTime(it.createdAt, it.id) }).held()

    @AfterTest
    fun clean() {
        root.deleteRecursively()
    }

    /** What one NIP-77 reconcile with a peer holding [corpus] downloads. */
    private fun downloads(
        corpus: List<Event>,
        local: NegentropyLocalIndex,
    ): List<Event> =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            try {
                val client = NostrClient(GatedPeer(scope, corpus, gated = false), scope)
                client.connect()
                val got = java.util.Collections.synchronizedList(mutableListOf<Event>())
                withTimeout(30_000) {
                    ClientWindowSync(client, FilterWidths(), idleTimeoutMs = 2_000, waivers = LensWaivers(log = {}))
                        .reconcile(url, notes, local, 100_000, null, {}) { got += it }
                }
                got
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a reconcile downloads nothing the relay erased of a blocked author`() {
        assertEquals(47, downloads(spam + wanted, held(emptyList())).size, "the premise: an empty store fetches everything")
        relaySide.block(spammer.pubKey)
        relaySide.record(spammer.pubKey, remembered(spam))
        assertEquals(wanted.map { it.id }.toSet(), downloads(spam + wanted, BlockedIndex(held(emptyList()), ledger)).map { it.id }.toSet())
        assertTrue(downloads(spam + wanted, BlockedIndex(held(wanted), ledger)).isEmpty())
    }

    @Test
    fun `events of a blocked author this relay never held are downloaded once`() {
        relaySide.block(spammer.pubKey)
        val drops = BlockedDrops(ledger)
        val index = BlockedIndex(held(wanted), ledger)
        val first = downloads(spam + wanted, index)
        assertEquals(spam.size, first.size)
        assertTrue(first.all(drops::drops))
        assertTrue(downloads(spam + wanted, index).isEmpty())
        assertEquals(spam.size.toLong(), drops.learned.get())
    }

    @Test
    fun `a reconcile before the ledger is copied fails instead of downloading the history`() {
        val state = LedgerCopy()
        val copy = BlockedLedger(File(root, "copy"), "sync", refreshMs = 0, copy = state)
        assertFailsWith<IOException> { downloads(spam + wanted, BlockedIndex(held(emptyList()), copy)) }
        assertTrue("not copied yet" in BlockedDrops(copy).summary()!!)
        state.whole = true
        assertEquals(47, downloads(spam + wanted, BlockedIndex(held(emptyList()), copy)).size)
    }

    @Test
    fun `an unblocked author is downloaded again`() {
        relaySide.block(spammer.pubKey)
        relaySide.record(spammer.pubKey, remembered(spam))
        relaySide.unblock(spammer.pubKey)
        assertEquals(spam.size, downloads(spam, BlockedIndex(held(emptyList()), ledger)).size)
        assertFalse(BlockedDrops(ledger).drops(spam.first()))
    }

    @Test
    fun `an id in both the store and the ledger is offered once`() =
        runBlocking {
            relaySide.block(spammer.pubKey)
            relaySide.record(spammer.pubKey, remembered(spam) + remembered(spam.take(3)))
            val ids = BlockedIndex(held(spam.take(10) + wanted), ledger).entriesFor(notes).map { it.id }
            assertEquals((spam + wanted).map { it.id }.toSet(), ids.toSet())
            assertEquals(ids.toSet().size, ids.size)
        }

    @Test
    fun `a lookup among a relay's ids counts the erased ones as ours, and no others`() =
        runBlocking {
            relaySide.block(spammer.pubKey)
            relaySide.record(spammer.pubKey, remembered(spam))
            val asked = (spam.take(5) + wanted.take(3)).map { it.id }
            val found = BlockedIndex(held(spam.take(2) + wanted.take(1)), ledger).heldAmong(notes, asked).map { it.id }
            assertEquals((spam.take(5) + wanted.take(1)).map { it.id }.sorted(), found.sorted())
        }

    @Test
    fun `ids the store holds are not looked for in the ledger`() =
        runBlocking {
            // A copy that is not whole refuses every read, so an answer says that none was made.
            val unread = BlockedLedger(File(root, "copy"), "sync", refreshMs = 0, copy = LedgerCopy())
            val index = BlockedIndex(held(wanted), unread)
            assertEquals(wanted.map { it.id }.toSet(), index.heldAmong(notes, wanted.map { it.id }).map { it.id }.toSet())
            assertFailsWith<IOException> { index.heldAmong(notes, (wanted + spam.first()).map { it.id }) }
            Unit
        }

    @Test
    fun `a forged event is dropped and does not reach the ledger`() {
        relaySide.block(spammer.pubKey)
        val victim = wanted.first()
        val forged = EventFactory.create<Event>(victim.id, spammer.pubKey, victim.createdAt, 1, emptyArray(), "not mine", "b2".repeat(64))
        val drops = BlockedDrops(ledger)
        assertTrue(drops.drops(forged))
        assertEquals(0, ledger.count(Filter()), "the victim's id must still be fetched")
        assertFalse(drops.drops(victim))
    }

    @Test
    fun `the sink suppresses a blocked author with the refused filters off`() {
        relaySide.block(spammer.pubKey)
        val sink = RouterRefusalSink(RefusedIds.disabled(), HealQueue(), suppressionEnabled = false, blocked = BlockedDrops(ledger)::drops)
        assertTrue(sink.isSuppressed(spam.first()))
        assertFalse(sink.isSuppressed(wanted.first()))
    }

    @Test
    fun `an event whose id cannot be recorded is still dropped and ends no visit`() {
        relaySide.block(spammer.pubKey)
        // A directory in the day file's place fails every write, for root too.
        File(File(root, spammer.pubKey), "${spam.first().createdAt / 86_400}.sync").mkdirs()
        val drops = BlockedDrops(ledger)
        relaySide.markRelay()
        assertTrue(drops.drops(spam.first()))
        assertTrue("NOT remembered" in drops.summary()!!)
    }

    @Test
    fun `a directory no relay blocks in is said on the health line`() {
        val drops = BlockedDrops(ledger)
        assertTrue("BLOCKED_IDS_DIR" in drops.summary()!!)
        relaySide.markRelay()
        assertNull(drops.summary())
    }
}
