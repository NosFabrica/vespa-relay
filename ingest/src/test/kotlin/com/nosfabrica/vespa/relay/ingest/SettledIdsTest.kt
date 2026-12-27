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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** A copy of an event the store said it holds is answered without the store, and nothing else is. */
class SettledIdsTest {
    private val signer = NostrSignerSync()
    private val accepted = IEventStore.InsertOutcome.Accepted
    private val duplicate = IEventStore.InsertOutcome.Rejected(RejectionReason.DUPLICATE)

    private fun event(
        kind: Int,
        at: Long,
        tags: Array<Array<String>> = emptyArray(),
        content: String = "",
    ): Event = signer.sign(at, kind, tags, content)

    @Test
    fun `only what the store said it holds is held`() {
        val settled = SettledIds()
        val outcomes =
            listOf(
                accepted to true,
                duplicate to true,
                IEventStore.InsertOutcome.Rejected(RejectionReason.REPLACED) to false,
                BAD_SIGNATURE to false,
                IEventStore.InsertOutcome.Failed("error: down") to false,
            )
        outcomes.forEachIndexed { i, (outcome, held) ->
            val e = signer.note(i)
            assertFalse(settled.holds(e))
            settled.settle(e, outcome)
            assertEquals(held, settled.holds(e), "$outcome")
        }
    }

    @Test
    fun `an ephemeral event is never held, since accepting one stores nothing`() {
        val settled = SettledIds()
        val e = event(20_001, 100)
        settled.settle(e, accepted)
        assertFalse(settled.holds(e))
    }

    @Test
    fun `a newer version of an address ends what was known of the older one`() {
        for ((kind, tags) in listOf(0 to emptyArray(), 30_023 to arrayOf(arrayOf("d", "post")))) {
            val settled = SettledIds()
            val old = event(kind, 100, tags, "old")
            val new = event(kind, 200, tags, "new")
            settled.settle(old, accepted)
            settled.settle(new, accepted)
            assertFalse(settled.holds(old), "kind $kind: the store must say `replaced:`, which the healer reads")
            assertTrue(settled.holds(new))
        }
    }

    @Test
    fun `an older version stays unknown when its newer one was learned a generation later`() {
        var now = 0L
        val settled = SettledIds(ttlMs = 1_000, nowMs = { now })
        val old = event(0, 100, content = "old")
        settled.settle(old, accepted)
        now = 600
        settled.settle(event(0, 200, content = "new"), accepted)
        assertFalse(settled.holds(old))
    }

    @Test
    fun `a deletion forgets the events and addresses it names, and a vanish everything`() {
        val settled = SettledIds()
        val note = signer.note(1)
        val kept = signer.note(2)
        val post = event(30_023, 100, arrayOf(arrayOf("d", "post")))
        listOf(note, kept, post).forEach { settled.settle(it, accepted) }
        settled.settle(event(5, 200, arrayOf(arrayOf("e", note.id), arrayOf("a", "30023:${signer.pubKey}:post"))), accepted)
        assertFalse(settled.holds(note))
        assertFalse(settled.holds(post))
        assertTrue(settled.holds(kept))
        settled.settle(event(62, 300, arrayOf(arrayOf("relay", "ALL_RELAYS"))), accepted)
        assertFalse(settled.holds(kept))
    }

    @Test
    fun `an older version answered after a newer one does not take its place`() {
        var now = 0L
        val settled = SettledIds(ttlMs = 1_000, nowMs = { now })
        val old = event(0, 100, content = "old")
        val new = event(0, 200, content = "new")
        settled.settle(new, accepted)
        settled.settle(old, accepted)
        assertFalse(settled.holds(old))
        assertTrue(settled.holds(new))
        now = 600
        settled.settle(old, accepted)
        assertFalse(settled.holds(old), "nor from a newer generation")
        assertTrue(settled.holds(new))
    }

    @Test
    fun `a deletion that names a replaceable by its id forgets it`() {
        for ((kind, tags) in listOf(0 to emptyArray(), 30_023 to arrayOf(arrayOf("d", "post")))) {
            for (outcome in listOf(accepted, duplicate)) {
                val settled = SettledIds()
                val replaceable = event(kind, 100, tags)
                settled.settle(replaceable, accepted)
                settled.settle(event(5, 200, arrayOf(arrayOf("e", replaceable.id))), outcome)
                assertFalse(settled.holds(replaceable), "kind $kind, deletion $outcome")
            }
        }
    }

    @Test
    fun `a forged copy of a held id forgets nothing and keeps nothing long`() {
        val settled = SettledIds()
        val note = signer.note(1)
        settled.settle(note, accepted)

        fun forged(
            kind: Int,
            tags: Array<Array<String>>,
        ) = Event(note.id, note.pubKey, 300, kind, tags, "", note.sig)
        settled.settle(forged(62, arrayOf(arrayOf("relay", "ALL_RELAYS"))), duplicate)
        settled.settle(forged(5, arrayOf(arrayOf("e", note.id))), duplicate)
        assertTrue(settled.holds(note))

        val long = forged(30_023, arrayOf(arrayOf("d", "x".repeat(100_000))))
        settled.settle(long, duplicate)
        assertFalse(settled.holds(long), "its address would be kept whole")
    }

    @Test
    fun `an entry ends with its clock, and the oldest go when there are too many`() {
        var now = 0L
        val aged = SettledIds(ttlMs = 1_000, nowMs = { now })
        aged.settle(signer.note(0), accepted)
        now = 999
        assertTrue(aged.holds(signer.note(0)))
        now = 1_000
        assertFalse(aged.holds(signer.note(0)))

        val full = SettledIds(capacity = 10)
        val events = (0 until 100).map { signer.note(it) }
        events.forEach { full.settle(it, accepted) }
        assertTrue(events.takeLast(10).all(full::holds))
        assertTrue(events.count(full::holds) <= 20)
    }

    private class Counting(
        private val inner: IEventStore,
    ) : IEventStore by inner {
        val written = AtomicInteger()

        override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
            written.addAndGet(events.size)
            return inner.batchInsert(events)
        }
    }

    private class Refusals : RefusalSink by RefusalSink.None {
        val refused = CopyOnWriteArrayList<String>()

        override fun onRefused(
            event: Event,
            origin: IngestOrigin,
            reason: String,
        ) {
            refused += event.id
        }
    }

    @Test
    fun `a second upstream's copy is counted a duplicate and never reaches the store until it is forgotten`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val store = Counting(NostrSemanticsStore(InMemoryEventIndex(), relay = null))
            val refusals = Refusals()
            val pipeline =
                IngestPipeline(store, IngestTuning(1, 100), audit = null, servingPressure = null, scope = scope, logPrefix = "test", refusals = refusals, settled = SettledIds())
                    .also { it.start() }

            suspend fun offer(e: Event): IEventStore.InsertOutcome {
                val heard = CompletableDeferred<IEventStore.InsertOutcome>()
                pipeline.submit(e, skipVerify = false) { heard.complete(it) }
                return withTimeout(10_000) { heard.await() }
            }
            try {
                val v1 = event(0, 100, content = "v1")
                val v2 = event(0, 200, content = "v2")
                assertEquals(accepted, offer(v1))
                assertEquals(DUPLICATE, offer(v1))
                assertEquals(1, store.written.get())

                assertEquals(accepted, offer(v2))
                val stale = offer(v1)
                assertTrue(stale is IEventStore.InsertOutcome.Rejected && stale.reason.startsWith(RejectionReason.PREFIX_REPLACED), "$stale")

                pipeline.forgetSettled()
                val before = store.written.get()
                offer(v2)
                assertEquals(before + 1, store.written.get())

                // The books close after each answer, so they are read once the worker is done.
                pipeline.closeIntake()
                assertTrue(pipeline.awaitDrained(System.nanoTime() + 10_000_000_000))
                assertEquals(5, pipeline.submitted.get())
                assertEquals(2, pipeline.accepted.get())
                assertEquals(3, pipeline.rejected.get())
                assertEquals(v1.id, refusals.refused.first())
            } finally {
                scope.cancel()
                pipeline.close()
            }
        }
}
