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

import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.utils.Hex
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.security.MessageDigest
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/** A copy of the relay's ledger holds what the relay's does, forgets only what the relay unblocked, and never answers short. */
class LedgerCopyTest {
    private val base = Files.createTempDirectory("ledger-copy").toFile()
    private val relayRoot = File(base, "relay")
    private val copyRoot = File(base, "sync")
    private val spammer = "a1".repeat(32)
    private val other = "c3".repeat(32)
    private val day = 86_400L
    private val noon = 20_000L * day + day / 2
    private val relay = BlockedLedger(relayRoot, "relay", refreshMs = 0).apply { markRelay() }
    private val state = LedgerCopy().apply { whole = true }
    private val copy = BlockedLedger(copyRoot, "sync", refreshMs = 0, copy = state)

    /** Bytes the last [sync] moved. */
    private var moved = 0

    private fun entry(
        n: Int,
        createdAt: Long = noon + n * 10_000L,
    ) = BlockedId(Hex.encode(MessageDigest.getInstance("SHA-256").digest("copied-$n".toByteArray())), createdAt, 1)

    private fun BlockedLedger.ids(vararg authors: String) = entries(Filter(authors = authors.toList().ifEmpty { null })).map { it.id }.toSet()

    private fun ids(range: IntRange) = range.map { entry(it).id }.toSet()

    /** One poll's worth, over bytes as they would go on the wire. */
    private fun sync(from: BlockedLedger = relay) {
        moved = 0
        for (blocked in copy.adopt(LedgerManifest.parse(from.manifest().toJson()))) {
            val held = HeldDays.decode(HeldDays.encode(copy.held(blocked)))!!
            val answer = ByteArrayOutputStream().also { from.send(blocked.author, held, it) }.toByteArray()
            moved += answer.size
            copy.receive(blocked, ByteArrayInputStream(answer))
        }
    }

    @AfterTest
    fun clean() {
        base.deleteRecursively()
    }

    @Test
    fun `a copy holds every id of every author and a second round moves only what is new`() {
        relay.block(spammer)
        relay.block(other)
        relay.record(spammer, (1..300).map { entry(it) })
        relay.record(other, (301..310).map { entry(it) })
        sync()
        assertEquals(setOf(spammer, other), copy.blocked())
        assertEquals(ids(1..300), copy.ids(spammer))
        assertEquals(ids(301..310), copy.ids(other))
        sync()
        assertEquals(0, moved)
        relay.record(spammer, listOf(entry(311)))
        sync()
        assertTrue(moved in 1..100, "$moved byte(s) for one id")
        assertEquals(ids(1..300) + entry(311).id, copy.ids(spammer))
    }

    @Test
    fun `ids the copy learned itself stay beside the relay's and are not known twice`() {
        relay.block(spammer)
        sync()
        assertTrue(copy.recordIfNew(spammer, entry(1)) { true })
        relay.record(spammer, listOf(entry(2)))
        sync()
        assertEquals(ids(1..2), copy.ids())
        assertTrue(copy.recordIfNew(spammer, entry(2)) { error("the relay recorded it: nothing to verify") })
    }

    @Test
    fun `an unblocked author is forgotten and the ids of an earlier ban do not outlive it`() {
        relay.block(spammer)
        relay.record(spammer, listOf(entry(1), entry(2)))
        sync()
        relay.unblock(spammer)
        sync()
        assertTrue(copy.blocked().isEmpty())

        relay.block(spammer)
        relay.record(spammer, listOf(entry(1), entry(2)))
        sync()
        // Lifted and banned again between two polls, with as many bytes as before.
        relay.unblock(spammer)
        relay.block(spammer)
        relay.record(spammer, listOf(entry(3), entry(4)))
        sync()
        assertEquals(ids(3..4), copy.ids())
    }

    @Test
    fun `a relay that lost its directory unblocks nobody`() {
        relay.block(spammer)
        relay.block(other)
        relay.record(spammer, listOf(entry(1)))
        relay.record(other, listOf(entry(2)))
        sync()

        relayRoot.deleteRecursively()
        assertFailsWith<IOException>("no mark, no answer") { relay.manifest() }
        relay.markRelay()
        relay.block(spammer)
        relay.record(spammer, listOf(entry(3)))
        repeat(2) { sync() }
        assertEquals(setOf(entry(1).id, entry(3).id), copy.ids(spammer))
        assertEquals(setOf(entry(2).id), copy.ids(other))
        assertEquals(setOf(other), copy.keptBeyond(relay.manifest()))

        relay.unblock(spammer)
        relay.block(other)
        sync()
        relay.unblock(other)
        sync()
        assertTrue(copy.blocked().isEmpty(), "an unblock in the new ledger still forgets")
    }

    @Test
    fun `an answer cut anywhere keeps what came and the next one completes it`() {
        relay.block(spammer)
        relay.record(spammer, (1..40).map { entry(it) })
        val blocked = copy.adopt(relay.manifest()).single()
        val answer = ByteArrayOutputStream().also { relay.send(spammer, emptyMap(), it) }.toByteArray()
        for (cut in 0 until answer.size step 13) {
            runCatching { copy.receive(blocked, ByteArrayInputStream(answer.copyOf(cut))) }.onFailure { assertTrue(it is IOException, "$it") }
            assertTrue(ids(1..40).containsAll(copy.ids()))
            sync()
            assertEquals(ids(1..40), copy.ids(), "cut at $cut")
            copy.unblock(spammer)
            copy.adopt(relay.manifest())
        }
    }

    @Test
    fun `a day the relay lost the end of is copied again and the ids it lost are kept`() {
        relay.block(spammer)
        relay.record(spammer, (1..3).map { entry(it, noon) })
        sync()
        val file = File(File(relayRoot, spammer), "${noon / day}.relay")
        file.writeBytes(file.readBytes().copyOf(44))
        relay.record(spammer, listOf(entry(4, noon)))
        sync()
        sync()
        assertEquals(0, moved)
        assertEquals(ids(1..4), copy.ids())
    }

    @Test
    fun `a copy that was never whole answers no reconcile`() {
        relay.block(spammer)
        relay.record(spammer, listOf(entry(1)))
        sync()
        state.whole = false
        assertFailsWith<IOException> { copy.count(Filter()) }
        assertFailsWith<IOException> { copy.entries(Filter()) }
        assertEquals(setOf(spammer), copy.blocked(), "who is blocked is still known")
    }

    @Test
    fun `the relay's own directory is refused as a copy`() {
        relay.block(spammer)
        relay.record(spammer, listOf(entry(1)))
        val misplaced = BlockedLedger(relayRoot, "sync", refreshMs = 0, copy = state)
        assertFailsWith<IOException> { misplaced.adopt(relay.manifest()) }
        assertEquals(ids(1..1), relay.ids())
    }

    @Test
    fun `the relay's mark keeps its id over a restart and a mark without one is given one`() {
        val before = relay.manifest().ledger
        relay.markRelay()
        assertEquals(before, relay.manifest().ledger)
        // As written before the ledger was served.
        File(relayRoot, ".relay").writeBytes(ByteArray(0))
        relay.markRelay()
        assertNotEquals(before, relay.manifest().ledger)
    }

    @Test
    fun `a manifest that is not whole and well formed is refused`() {
        val good = """{"ledger":"${"0".repeat(32)}","blocked":[{"author":"$spammer","ban":"${"1".repeat(32)}","bytes":44}]}"""
        assertEquals(
            44,
            LedgerManifest
                .parse(good)
                .authors
                .single()
                .bytes,
        )
        for (bad in listOf("", "{}", good.dropLast(5), good.replace("1".repeat(32), "../../etc"), good.replace("44", "\"x\""), "[]", good.replace(spammer, "a1"))) {
            assertFailsWith<IOException>(bad) { LedgerManifest.parse(bad) }
        }
    }
}
