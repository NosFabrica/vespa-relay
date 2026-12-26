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
package com.nosfabrica.vespa.relay.server

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import io.netty.buffer.ByteBuf
import io.netty.channel.embedded.EmbeddedChannel
import io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

/** What every native connection holds of its input together is bounded, and a connection over it is told why it ends. */
class InboundBudgetTest {
    private val signer = NostrSignerSync()
    private val limits = InboundLimits(maxMessageBytes = 16L shl 20, streamPastBytes = 786_432)

    private fun connection(budget: ProcessBudget) = EmbeddedChannel(InboundFrameDecoder(limits, InflaterPool(), budget))

    /** [text] in one frame that leaves its message open, compressed or not. */
    private fun open(
        text: String,
        compressed: Boolean,
    ): ByteBuf {
        val wire = clientFrame(if (compressed) deflateMessage(text.toByteArray()) else text.toByteArray(), fin = false)
        if (compressed) wire.setByte(0, wire.getByte(0).toInt() or 0x40)
        return wire
    }

    @Test
    fun `open messages count until their connection ends, compressed ones inflated, and one past the budget is refused`() {
        for (compressed in listOf(false, true)) {
            val budget = ProcessBudget(limit = 800_000)
            val first = connection(budget)
            val second = connection(budget)
            first.writeInbound(open("y".repeat(300_000), compressed))
            assertTrue(budget.held() >= 300_000, "counted ${budget.held()}")

            val refused = assertFailsWith<CorruptedWebSocketFrameException> { second.writeInbound(open("y".repeat(600_000), compressed)) }
            assertEquals(1013, refused.closeStatus().code())
            assertTrue(budget.held() <= 800_000, "the refused message left the budget: ${budget.held()}")

            val heldBefore = budget.held()
            val third = connection(budget)
            third.writeInbound(clientFrame("z".repeat(60_000).toByteArray()))
            assertEquals(60_000, (third.readInbound<TextWebSocketFrame>()).run { content().readableBytes().also { release() } }, "an ordinary message is read however short the budget")
            assertEquals(heldBefore, budget.held(), "a message handed on is counted out")

            for (c in listOf(first, second, third)) c.finishAndReleaseAll()
            assertEquals(0, budget.held())
        }
    }

    @Test
    fun `a message past the process's budget is answered with a NOTICE and closed 1013, after what came before it`() {
        withRawRelay(native = true, inboundBudgetBytes = 100_000) { ws ->
            val before = signer.sign<Event>(1_700_000_000L, 1, emptyArray(), "before")
            ws.text("""["EVENT",${before.toJson()}]""")
            ws.send(ByteArray(300_000) { 'y'.code.toByte() }, fin = false)
            val frames = ws.untilClose()
            val texts = frames.filter { it.opcode == 0x1 }.map { it.text }
            assertTrue(texts.any { it.startsWith("""["OK","${before.id}",true""") }, "$texts")
            assertTrue(texts.any { it.startsWith("""["NOTICE","rate-limited:""") }, "$texts")
            assertEquals(1013, frames.last().closeCode)
        }
    }

    /** Fewer commands than either other pause waits for, so only the budget pauses these reads. */
    @Test
    fun `commands waiting past the process's budget pause their connection's reads, and all are answered`() {
        val events = (0 until 20).map { signer.sign<Event>(1_700_000_000L + it, 1, emptyArray(), "$it".padEnd(30_000, 'z')) }
        val pauses = InboundReads.pauses.get()
        withRawRelay(native = true, ingest = SlowIngest(50), inboundBudgetBytes = 1, soTimeoutMs = 15_000) { ws ->
            for (e in events) ws.text("""["EVENT",${e.toJson()}]""")
            val _ = ws.textsUntil { seen -> seen.count { it.startsWith("[\"OK\"") } == events.size }
            assertTrue(InboundReads.pauses.get() > pauses, "reads never paused")
            ws.stillServes()
        }
    }

    /** Throws an [Error] rather than an exception, as an exhausted heap does. */
    private class Failing : EventIngest {
        override suspend fun submit(
            event: Event,
            skipVerify: Boolean,
            onComplete: (IEventStore.InsertOutcome) -> Unit,
        ): Unit = throw NoClassDefFoundError("a test's error")

        override fun hasBacklog() = false

        override fun close() = Unit
    }

    @Test
    fun `a connection whose reader dies of an Error ends instead of staying open unread, and the process hears of it`() {
        val heard = CompletableFuture<Throwable>()
        val previous = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler { _, e -> heard.complete(e) }
        try {
            withRawRelay(native = true, ingest = Failing()) { ws ->
                ws.text("""["EVENT",${signer.sign<Event>(1_700_000_000L, 1, emptyArray(), "x").toJson()}]""")
                ws.awaitEnd()
            }
            assertIs<NoClassDefFoundError>(heard.get(10, TimeUnit.SECONDS))
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(previous)
        }
    }
}
