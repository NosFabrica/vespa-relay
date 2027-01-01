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
import com.nosfabrica.vespa.relay.pulse.Volume
import com.nosfabrica.vespa.relay.util.jsonBytes
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals

/** `submitted` counts what entered the channel, not what the refusal filter turned away. */
class IngestArrivalsTest {
    private fun event(n: Int) =
        Event(
            id = "%064x".format(n),
            pubKey = "a1".repeat(32),
            createdAt = 1_700_000_000L + n,
            kind = 1,
            tags = emptyArray(),
            content = "e$n",
            sig = "b2".repeat(32),
        )

    private class OddsSuppressed : RefusalSink {
        override val tracksOrigins = false

        override fun isSuppressed(
            event: Event,
            origin: IngestOrigin,
        ) = event.createdAt % 2 == 1L

        override fun onRefused(
            event: Event,
            origin: IngestOrigin,
            reason: String,
        ) = Unit
    }

    private fun store(): IEventStore = NostrSemanticsStore(InMemoryEventIndex(), relay = null)

    @Test
    fun `submitted counts what entered the queue and not what the filter turned away`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            val pipeline = pipelineOver(store(), IngestTuning(concurrency = 1, batch = 8), scope, OddsSuppressed())
            try {
                pipeline.start()
                repeat(20) { pipeline.submit(event(it), skipVerify = true, IngestOrigin.Local) }
                // Wait for the drain rather than a clock.
                var spins = 0
                while (pipeline.queued.get() > 0 && spins++ < 400) delay(25)
                delay(200)

                assertEquals(10L, pipeline.submitted.get(), "the ten even events reached the channel")
                assertEquals(10L, pipeline.suppressed.get(), "the ten odd ones were turned away before it")
                // Once the queue is empty, what arrived is what left.
                assertEquals(pipeline.submitted.get(), pipeline.accepted.get() + pipeline.rejected.get())
                assertEquals(0, pipeline.queued.get())

                // Ten more, all held already: submitted again, stored once.
                repeat(20) { pipeline.submit(event(it), skipVerify = true, IngestOrigin.Local) }
                while (pipeline.accepted.get() + pipeline.rejected.get() < 20L && spins++ < 800) delay(25)
                val bytes = (0 until 20 step 2).sumOf { event(it).jsonBytes() }
                val traffic = listOf(pipeline).traffic()
                assertEquals(Volume(20, 2 * bytes), traffic.submitted)
                assertEquals(Volume(10, bytes), traffic.stored)
                assertEquals(10L, traffic.refused.values.sum())
            } finally {
                pipeline.close()
                scope.cancel()
            }
        }

    /** The pulse page may be public, and a failing store's message is not ours to publish. */
    @Test
    fun `a failure is published without its message and a refusal with its words`() {
        assertEquals("store failed", publishable("store failed: http://vespa-3:8080 refused"))
        assertEquals("store IllegalStateException", publishable("store IllegalStateException: note text"))
        assertEquals("bad signature", publishable("bad signature"))
        for (refusal in listOf("duplicate: already have this event", "blocked: a deletion event exists", "invalid: created_at is …")) {
            assertEquals(refusal, publishable(refusal))
        }
    }

    @Test
    fun `an ephemeral event a forwarding writer hands on is not counted as stored`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            val store = store()
            val forwarding =
                object : StoreWriter by StoreWriter.local(store) {
                    override val acceptsEphemeralUnwritten = false
                }
            val pipeline = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 8), null, null, scope, "test", writer = forwarding)
            try {
                pipeline.start()
                val typing = Event("e".repeat(64), "a1".repeat(32), 1_700_000_000, 20_001, emptyArray(), "", "b2".repeat(32))
                pipeline.submit(typing, skipVerify = true, IngestOrigin.Local)
                pipeline.submit(event(1), skipVerify = true, IngestOrigin.Local)
                var spins = 0
                while (pipeline.accepted.get() < 2L && spins++ < 400) delay(25)
                val traffic = listOf(pipeline).traffic()
                assertEquals(1L, traffic.ephemeral)
                assertEquals(Volume(1, event(1).jsonBytes()), traffic.stored)
            } finally {
                pipeline.close()
                scope.cancel()
            }
        }
}
