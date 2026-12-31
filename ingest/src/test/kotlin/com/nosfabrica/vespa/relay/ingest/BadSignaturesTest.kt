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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Every copy refused for its id or signature is counted against the relay that sent it, wherever it was refused. */
class BadSignaturesTest {
    private val signer = NostrSignerSync()
    private val honest = IngestOrigin(RelayUrlNormalizer.normalize("wss://honest.example"))
    private val forger = IngestOrigin(RelayUrlNormalizer.normalize("wss://forger.example"))
    private val other = IngestOrigin(RelayUrlNormalizer.normalize("wss://other.example"))

    private fun Event.with(
        id: String = this.id,
        content: String = this.content,
        sig: String = this.sig,
    ) = Event(id, pubKey, createdAt, kind, tags, content, sig)

    private fun Event.badSig() = with(sig = "f".repeat(128))

    private fun Event.badId() = with(content = "not what was signed")

    /** Offers [copies] as one batch; [relayVerifies] is the sync's writer, whose far side checks what no copy contests. */
    private fun ingest(
        copies: List<Pair<Event, IngestOrigin>>,
        relayVerifies: Boolean = false,
        trusted: Boolean = false,
    ): IngestPipeline =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = honest.url!!)
            val writer =
                if (!relayVerifies) {
                    StoreWriter.local(store)
                } else {
                    object : StoreWriter by StoreWriter.local(store) {
                        override val checksSignatures = true

                        override suspend fun batchInsert(events: List<Event>) = events.map { if (!it.verify()) BAD_SIGNATURE else IEventStore.InsertOutcome.Accepted }
                    }
                }
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(store, IngestTuning(concurrency = 1, batch = 1000), audit = null, servingPressure = null, scope = scope, logPrefix = "router", writer = writer)
            for ((event, origin) in copies) pipeline.submit(event, skipVerify = trusted, origin = origin)
            pipeline.start()
            withTimeout(30_000) { while (pipeline.accepted.get() + pipeline.rejected.get() < copies.size) delay(5) }
            scope.cancel()
            pipeline.close()
            pipeline
        }

    @Test
    fun `a copy is charged to its own relay, not to the one that sent the genuine event`() {
        val note = signer.note(1)
        val alone = signer.note(2)
        val pipeline = ingest(listOf(note.badId() to forger, note.badSig() to other, note to honest, alone.badId() to forger))

        assertEquals(1, pipeline.accepted.get())
        assertEquals(listOf("wss://forger.example/" to 2L, "wss://other.example/" to 1L), pipeline.badSignatures.byRelay())
        val lines = pipeline.badSignatures.takeLines()
        assertEquals(2, lines.size, "$lines")
        assertTrue("x2 from wss://forger.example/: its id does not match" in lines[0] && note.id in lines[0], lines[0])
        assertTrue("x1 from wss://other.example/" in lines[1] && "its signature does not verify" in lines[1], lines[1])
    }

    @Test
    fun `one the relay behind the writer refused is charged to its upstream too`() {
        val pipeline = ingest(listOf(signer.note(1) to honest, signer.note(2).badSig() to forger), relayVerifies = true)

        assertEquals(listOf("wss://forger.example/" to 1L), pipeline.badSignatures.byRelay())
        val line = pipeline.badSignatures.takeLines().single()
        assertTrue("its signature does not verify" in line, line)
    }

    @Test
    fun `one the relay refused is one reason, so the reasons still add up to the total`() {
        val pipeline = ingest(listOf(signer.note(1).badSig() to forger, signer.note(2).badId() to forger), relayVerifies = true)

        assertEquals(2, pipeline.rejected.get())
        assertEquals(listOf("bad signature" to 2L), pipeline.rejectionReasons())
    }

    @Test
    fun `a trusted stream's event, sent on unchecked, is still told apart by which check it failed`() {
        val pipeline = ingest(listOf(signer.note(1).badId() to forger, signer.note(2).badSig() to other), relayVerifies = true, trusted = true)

        val lines = pipeline.badSignatures.takeLines()
        assertTrue(lines.single { "forger.example" in it }.contains("its id does not match"), "$lines")
        assertTrue(lines.single { "other.example" in it }.contains("its signature does not verify"), "$lines")
    }

    @Test
    fun `the log says each minute only what that minute brought, and the count stays`() {
        val bad = BadSignatures()
        bad.note(signer.note(1).badSig(), forger)
        assertEquals(1, bad.takeLines().size)
        assertEquals(emptyList(), bad.takeLines())
        bad.note(signer.note(2).badSig(), forger)
        assertTrue("x1 from" in bad.takeLines().single())
        assertEquals(listOf("wss://forger.example/" to 2L), bad.byRelay())
    }

    @Test
    fun `relays past the lines are summed, none dropped`() {
        val bad = BadSignatures()
        repeat(5) { i -> repeat(i + 1) { bad.note(signer.note(i).badSig(), IngestOrigin(RelayUrlNormalizer.normalize("wss://r$i.example"))) } }
        val lines = bad.takeLines(limit = 2)
        assertEquals(3, lines.size)
        assertTrue("x5 from wss://r4.example/" in lines[0], lines[0])
        assertTrue(lines[2].startsWith("bad signature x6 in 3 more"), lines[2])
    }

    @Test
    fun `an id that is not one never reaches the log`() {
        val bad = BadSignatures()
        bad.note(signer.note(1).with(id = "x\nrouter: forged line"), forger)
        assertFalse("forged line" in bad.takeLines().single())
    }

    @Test
    fun `a copy with no origin is charged to nobody`() {
        val bad = BadSignatures()
        bad.note(signer.note(1).badSig(), IngestOrigin.Local)
        assertEquals(emptyList(), bad.byRelay())
        assertEquals(emptyList(), bad.takeLines())
    }
}
