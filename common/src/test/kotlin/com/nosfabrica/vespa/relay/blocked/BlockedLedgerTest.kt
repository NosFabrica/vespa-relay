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
package com.nosfabrica.vespa.relay.blocked

import com.sun.management.ThreadMXBean
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.utils.Hex
import java.io.File
import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.security.MessageDigest
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What a blocked author's ledger remembers, answers, shares between its two writers, and forgets. */
class BlockedLedgerTest {
    private val root = Files.createTempDirectory("blocked").toFile()
    private val spammer = "a1".repeat(32)
    private val other = "c3".repeat(32)
    private val day = 86_400L
    private val noon = 20_000L * day + day / 2

    private fun ledger(writer: String = "relay") = BlockedLedger(root, writer, refreshMs = 0)

    private fun entry(
        n: Int,
        createdAt: Long = noon,
        kind: Int = 4,
    ) = BlockedId(Hex.encode(MessageDigest.getInstance("SHA-256").digest("blocked-$n".toByteArray())), createdAt, kind)

    private fun BlockedLedger.ids(filter: Filter) = entries(filter).map { it.id }.toSet()

    @AfterTest
    fun clean() {
        root.deleteRecursively()
    }

    @Test
    fun `what one process records the other answers`() {
        val relay = ledger()
        relay.block(spammer)
        val events = (1..500).map { entry(it, noon + it * 1_000L) }
        relay.record(spammer, events)

        val sync = ledger("sync")
        assertEquals(setOf(spammer), sync.blocked())
        assertEquals(events.map { it.id to it.createdAt }.toSet(), sync.entries(Filter()).map { it.id to it.createdAt }.toSet())
        assertEquals(500, sync.count(Filter(authors = listOf(spammer))))
    }

    @Test
    fun `every id is on the device before record returns, since its event is erased next`() {
        val synced = ArrayList<Long>()
        val relay = BlockedLedger(root, "relay", refreshMs = 0, sync = { synced += it.size() })
        relay.block(spammer)
        relay.record(spammer, (1..30).map { entry(it, noon + it % 3 * day) })
        assertEquals(3, synced.size, "one sync per file written")
        val onDisk = File(root, spammer).listFiles { f -> f.name.endsWith(".relay") }.orEmpty().map { it.length() }
        assertEquals(onDisk.sorted(), synced.sorted(), "a file was synced before all of it was written")
    }

    @Test
    fun `count and entries agree with a brute match for any window and kind`() {
        val ledger = ledger()
        ledger.block(spammer)
        val events = (1..400).map { entry(it, noon + it * 1_700L, if (it % 3 == 0) 1059 else 4) }
        ledger.record(spammer, events)
        val edges = listOf(null, noon, noon + day / 2 - 1, noon + day / 2, noon + 2 * day, noon + 2 * day + 77, noon + 30 * day)
        for (since in edges) {
            for (until in edges) {
                for (kinds in listOf(null, listOf(4), listOf(4, 1059, 4), listOf(1))) {
                    val expected = events.filter { (since == null || it.createdAt >= since) && (until == null || it.createdAt <= until) && (kinds == null || it.kind in kinds) }.map { it.id }.toSet()
                    val window = Filter(kinds = kinds, since = since, until = until)
                    assertEquals(expected, ledger.ids(window), "$since..$until $kinds")
                    assertEquals(expected.size, ledger.count(window), "$since..$until $kinds")
                }
            }
        }
    }

    @Test
    fun `a lookup among ids answers what the window's entries would, each once`() {
        val ledger = ledger()
        ledger.block(spammer)
        val events = (1..400).map { entry(it, noon + it * 1_700L, if (it % 3 == 0) 1059 else 4) }
        ledger.record(spammer, events + events.take(20))
        // Same first eight bytes as a remembered id, and not it.
        val lookalike = events.first().id.take(16) + "0".repeat(48)
        val asked = events.filterIndexed { n, _ -> n % 7 == 0 }.map { it.id } + entry(9_999).id + lookalike
        for (window in listOf(Filter(), Filter(kinds = listOf(4)), Filter(since = noon + day, until = noon + 3 * day), Filter(authors = listOf(other)))) {
            val found = ledger.among(window, asked).map { it.id to it.createdAt }
            assertEquals(
                ledger
                    .entries(window)
                    .map { it.id to it.createdAt }
                    .filter { it.first in asked }
                    .toSet(),
                found.toSet(),
                window.toJson(),
            )
            assertEquals(found.toSet().size, found.size)
        }
        assertTrue(ledger.among(Filter(), emptyList()).isEmpty())
    }

    @Test
    fun `a lookup among a few ids does not build the rest of the window`() {
        val ledger = ledger()
        ledger.block(spammer)
        val events = (1..100_000).map { entry(it) }
        ledger.record(spammer, events)
        val onDisk = File(root, spammer).listFiles { f -> f.name.endsWith(".relay") }.orEmpty().sumOf { it.length() }
        val asked = events.take(10).map { it.id }
        val threads = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val before = threads.currentThreadAllocatedBytes
        assertEquals(10, ledger.among(Filter(), asked).size)
        val allocated = threads.currentThreadAllocatedBytes - before
        assertTrue(allocated < onDisk / 4, "$allocated bytes for 10 ids over $onDisk on disk")
    }

    @Test
    fun `a count follows an append made after it`() {
        val ledger = ledger()
        ledger.block(spammer)
        ledger.record(spammer, listOf(entry(1)))
        assertEquals(1, ledger.count(Filter()))
        ledger.record(spammer, listOf(entry(2)))
        assertEquals(2, ledger.count(Filter()))
    }

    @Test
    fun `a filter of other authors is not answered with this one`() {
        val ledger = ledger()
        ledger.block(spammer)
        ledger.record(spammer, listOf(entry(1)))
        assertEquals(0, ledger.count(Filter(authors = listOf(other))))
        assertTrue(ledger.entries(Filter(authors = listOf(other))).isEmpty())
    }

    @Test
    fun `a filter the ledger cannot judge is answered with nothing`() {
        val ledger = ledger()
        ledger.block(spammer)
        ledger.record(spammer, listOf(entry(1)))
        val unanswerable =
            listOf(
                Filter(tags = mapOf("p" to listOf(other))),
                Filter(search = "bitcoin"),
                Filter(ids = listOf(entry(1).id)),
                Filter(limit = 10),
            )
        for (filter in unanswerable) {
            assertEquals(0, ledger.count(filter), filter.toJson())
            assertTrue(ledger.entries(filter).isEmpty(), filter.toJson())
        }
        assertEquals(1, ledger.count(Filter(search = "include:spam")), "the waiver alone narrows nothing")
    }

    @Test
    fun `an unblocked author is forgotten by both processes and starts empty if blocked again`() {
        val relay = ledger()
        val sync = ledger("sync")
        relay.block(spammer)
        relay.record(spammer, listOf(entry(1)))
        assertTrue(sync.recordIfNew(spammer, entry(2)) { true })
        assertEquals(2, relay.count(Filter()))

        relay.unblock(spammer)
        assertTrue(sync.blocked().isEmpty())
        assertEquals(0, sync.count(Filter()))
        assertTrue(root.listFiles().orEmpty().isEmpty(), "nothing is left on disk")

        relay.block(spammer)
        assertEquals(0, sync.count(Filter()))
        assertTrue(sync.recordIfNew(spammer, entry(2)) { true })
        assertEquals(1, sync.count(Filter()), "the earlier ban's cached ids do not count as recorded")
    }

    @Test
    fun `a late sync write does not block an author again`() {
        val relay = ledger()
        val stale = BlockedLedger(root, "sync", refreshMs = 60_000)
        relay.block(spammer)
        assertEquals(setOf(spammer), stale.blocked())
        relay.unblock(spammer)
        assertFalse(stale.recordIfNew(spammer, entry(1)) { true })
        assertTrue(relay.blocked().isEmpty())
    }

    @Test
    fun `an id is recorded once and only when genuine`() {
        val ledger = ledger("sync")
        ledger.block(spammer)
        assertFalse(ledger.recordIfNew(spammer, entry(1)) { false })
        assertEquals(0, ledger.count(Filter()))
        repeat(3) { assertTrue(ledger.recordIfNew(spammer, entry(1)) { it == 0 }) }
        assertEquals(1, ledger.count(Filter()))
    }

    @Test
    fun `an id the relay recorded needs no second record`() {
        val relay = ledger()
        relay.block(spammer)
        relay.record(spammer, listOf(entry(1)))
        val sync = ledger("sync")
        assertTrue(sync.recordIfNew(spammer, entry(1)) { error("already known: nothing to verify") })
        assertEquals(1, sync.count(Filter()))
    }

    @Test
    fun `an entry torn by a crash is skipped and written over`() {
        val ledger = ledger()
        ledger.block(spammer)
        ledger.record(spammer, listOf(entry(1), entry(2)))
        val file = File(root, spammer).listFiles()!!.single()
        file.writeBytes(file.readBytes().dropLast(7).toByteArray())
        assertEquals(setOf(entry(1).id), ledger.ids(Filter()))
        ledger.record(spammer, listOf(entry(3)))
        assertEquals(setOf(entry(1).id, entry(3).id), ledger.ids(Filter()))
    }

    @Test
    fun `a missing directory blocks nobody and an unset one is no ledger`() {
        assertTrue(BlockedLedger(File(root, "absent"), "sync").blocked().isEmpty())
        assertNull(BlockedLedger.fromEnv(mapOf("BLOCKED_IDS_DIR" to " "), "sync"))
    }

    @Test
    fun `the prefix set holds what was added and nothing else`() {
        val set = IdPrefixes()
        // Mined ids share leading zeros, and zero itself is the empty slot's mark.
        val added = (0L..5_000L).map { it * 2 } + listOf(-1L, Long.MIN_VALUE)
        repeat(2) { added.forEach(set::add) }
        assertEquals(added.size, set.size)
        assertTrue(added.all { it in set })
        assertTrue((0L..5_000L).none { it * 2 + 1 in set })
    }

    @Test
    fun `a listing that fails keeps the authors known and is never read as no ids`() {
        val ledger = ledger()
        ledger.block(spammer)
        ledger.record(spammer, listOf(entry(1)))
        assertEquals(setOf(spammer), ledger.blocked())
        val aside = File(root.parentFile, "${root.name}-aside")
        // A file where the directory was fails to list as a process out of descriptors does.
        Files.move(root.toPath(), aside.toPath())
        root.writeText("")
        try {
            assertEquals(setOf(spammer), ledger.blocked())
            assertFailsWith<IOException> { ledger.count(Filter()) }
            assertFailsWith<IOException> { ledger.entries(Filter()) }
        } finally {
            root.delete()
            Files.move(aside.toPath(), root.toPath())
        }
        assertEquals(setOf(entry(1).id), ledger.ids(Filter()))
    }

    @Test
    fun `an author's own stamps cannot fill the directory with files`() {
        val now = 1_800_000_000L
        val ledger = BlockedLedger(root, "relay", refreshMs = 0, nowMs = { now * 1000 })
        ledger.block(spammer)
        ledger.record(spammer, (1..200).map { entry(it, now + it * 10 * day) } + entry(0, -5) + entry(300, now))
        assertTrue(ledger.recordIfNew(spammer, entry(301, now + 60)) { true })
        assertFalse(ledger.recordIfNew(spammer, entry(302, now + 900 * day)) { true })
        assertEquals(setOf(entry(300).id, entry(301).id), ledger.ids(Filter()))
        assertEquals(1, File(root, spammer).listFiles()!!.size)
    }

    @Test
    fun `days of known ids stay within the memory cap`() {
        val relay = ledger()
        relay.block(spammer)
        val events = (0 until 200).map { entry(it, noon + it / 10 * day) }
        relay.record(spammer, events)
        val sync = BlockedLedger(root, "sync", refreshMs = 0, maxCachedIds = 35)
        for (event in events) {
            assertTrue(sync.recordIfNew(spammer, event) { error("already known: nothing to verify") })
            assertTrue(sync.cachedIds <= 35, "${sync.cachedIds} ids held")
        }
    }

    @Test
    fun `only the relay's directory carries its mark`() {
        val sync = ledger("sync")
        assertFalse(sync.relayWritesHere())
        ledger().markRelay()
        assertTrue(sync.relayWritesHere())
        assertTrue(sync.blocked().isEmpty(), "the mark blocks nobody")
    }
}
