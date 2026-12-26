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

import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.embedded.EmbeddedChannel
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What one native connection is sent, and when it is given up on, without a socket or a session. */
class NativeOutboundTest {
    private lateinit var context: ChannelHandlerContext
    private val channel =
        EmbeddedChannel(
            object : ChannelInboundHandlerAdapter() {
                override fun handlerAdded(ctx: ChannelHandlerContext) {
                    context = ctx
                }
            },
        )
    private val budget = ProcessBudget(Long.MAX_VALUE)
    private var now = 0L

    private fun outbound(
        maxFrames: Int = 100,
        budget: ProcessBudget = this.budget,
    ) = NativeOutbound(context, EventLoopSessions.of(channel.eventLoop()), maxFrames, null, { throw it }, budget) { now }

    /** Whether the socket takes writes, as its peer reading or not makes it. */
    private fun NativeOutbound.reading(yes: Boolean) {
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, yes)
        writabilityChanged()
    }

    private val overBudget = "x".repeat(MAX_OUTGOING_CHARS.toInt() + 1)

    private fun NativeOutbound.offer(text: String) = offer(text, text.length)

    /** The text of every frame written since the last call. */
    private fun sent(): String {
        channel.runPendingTasks()
        return generateSequence { channel.readOutbound<Any>() }.joinToString("") {
            when (it) {
                is ByteBuf -> it.toString(Charsets.UTF_8).also { _ -> it.release() }.filter { c -> c.code in 32..126 }
                is CloseWebSocketFrame -> "close ${it.statusCode()}".also { _ -> it.release() }
                else -> error("$it")
            }
        }
    }

    @AfterTest
    fun tearDown() {
        channel.finishAndReleaseAll()
    }

    @Test
    fun `frames wait while the socket takes none, and go out in order once it does, live ones included`() {
        val out = outbound()
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false)
        out.offer("[1]", 3)
        out.live("[2,", "{}")
        out.offer("[3]", 3)
        assertEquals("", sent())
        assertTrue(budget.held() > 0)

        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, true)
        out.writabilityChanged()
        val sent = sent()
        assertEquals(listOf("[1]", "[2,{}]", "[3]"), Regex("\\[[^\\]]*]").findAll(sent).map { it.value }.toList(), sent)
        assertEquals(0, budget.held())
        assertTrue(out.sent)
    }

    @Test
    fun `a connection past its frames is closed as a slow consumer and takes nothing more`() {
        val out = outbound(maxFrames = 2)
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false)
        repeat(3) { out.offer("[$it]", 3) }
        assertTrue(out.closing)
        out.live("[4,", "{}")
        assertEquals("close 1013", sent())
        assertTrue(out.sent, "nothing is queued behind the close")
        out.end()
        assertEquals(0, budget.held(), "what it held left the process's budget")
    }

    @Test
    fun `a client that never reads is closed once it has held too much for the whole stall window`() {
        val out = outbound()
        out.reading(false)
        out.offer(overBudget)
        now += WRITER_STALL_MS - 1
        out.offer("[]")
        assertTrue(out.tick() && !out.closing, "inside the window its size alone closes nobody")
        now += 1
        assertFalse(out.tick(), "no write taken for the whole window")
        assertTrue(out.closing)
        assertEquals("close 1013", sent())
    }

    @Test
    fun `a stalled client holding little is not a slow consumer`() {
        val out = outbound()
        out.reading(false)
        out.offer("[]")
        now += 2 * WRITER_STALL_MS
        out.offer("[]")
        assertTrue(out.tick() && !out.closing)
    }

    @Test
    fun `a client that reads now and then is not cut off, however much it is owed`() {
        val out = outbound()
        repeat(3) {
            out.reading(false)
            out.offer(overBudget)
            now += WRITER_STALL_MS - 1
            assertTrue(out.tick(), "round $it")
            out.reading(true)
        }
        assertFalse(out.closing)
    }

    /**
     * A page no single connection is cut for, held by many slow readers at once, is what exhausts a heap: past the
     * process budget, a connection over its own is a slow consumer without waiting out a stall.
     */
    @Test
    fun `past the process budget a connection over its own budget is a slow consumer, one under it is not`() {
        val short = ProcessBudget(limit = MAX_OUTGOING_CHARS + 10)
        val large = outbound(budget = short)
        val small = outbound(budget = short)
        large.reading(false)
        large.offer(overBudget)
        assertTrue(large.tick(), "over its own budget, the process under its: still served")
        small.offer("x".repeat(60))
        assertTrue(short.exhausted())
        assertFalse(large.tick())
        assertTrue(small.tick() && !small.closing)
        large.end()
        assertEquals(60, short.held(), "what the closed connection held left the budget")
        small.end()
        assertEquals(0, short.held())
    }

    /** Many clients under their own budgets, none reading, exhaust a heap as surely as one far over its own. */
    @Test
    fun `past the process budget a connection that reads nothing is a slow consumer whatever it holds`() {
        val short = ProcessBudget(limit = 150)
        val out = outbound(budget = short)
        out.reading(false)
        out.offer("x".repeat(100))
        now += PRESSED_STALL_MS - 1
        short.add(100)
        assertTrue(out.tick(), "it may still be reading")
        now += 1
        short.add(-100)
        assertTrue(out.tick(), "the process is under its budget")
        short.add(100)
        assertFalse(out.tick())
        assertEquals("close 1013", sent())
        assertEquals(100, short.held(), "what it held left the budget at once, before its socket closed")
    }

    /** A client that reads a trickle never stalls: a few of them would hold the process over its budget for as long as they liked. */
    @Test
    fun `past the process budget a connection must read half of what it holds in thirty seconds`() {
        val short = ProcessBudget(limit = 1_000_000)
        val chars = QueuedChars(short)
        chars.add(900_000)
        assertFalse(chars.hoards(0), "the process is under its budget")
        short.add(900_000)
        assertFalse(chars.hoards(100_000), "the first look only starts the clock")
        assertFalse(chars.hoards(100_000 + WRITER_STALL_MS - 1))
        chars.add(-500_000)
        assertFalse(chars.hoards(100_000 + WRITER_STALL_MS), "slow, and still reading")
        chars.add(-100_000)
        assertFalse(chars.hoards(100_000 + 2 * WRITER_STALL_MS - 1))
        assertTrue(chars.hoards(100_000 + 2 * WRITER_STALL_MS), "a quarter of it in thirty seconds")
        short.add(-900_000)
        assertFalse(chars.hoards(100_000 + 2 * WRITER_STALL_MS), "the shortage is over")
        short.add(900_000)
        assertFalse(chars.hoards(100_000 + 3 * WRITER_STALL_MS), "and a new one starts a new clock")
        chars.release()
        assertFalse(chars.hoards(100_000 + 9 * WRITER_STALL_MS))
        assertEquals(900_000, short.held())
    }

    @Test
    fun `past the process budget a connection that reads what it held is kept, however much arrives meanwhile`() {
        val chars = QueuedChars(ProcessBudget(limit = 100))
        chars.add(900_000)
        assertFalse(chars.hoards(0))
        repeat(20) {
            chars.add(400_000)
            chars.add(-400_000)
        }
        assertFalse(chars.hoards(WRITER_STALL_MS), "it read eight millions and holds as much as before")
        assertTrue(chars.hoards(2 * WRITER_STALL_MS), "and then nothing")
        chars.release()
    }

    @Test
    fun `raised limits do not unbound the frame count`() {
        assertEquals(MAX_OUTGOING_FRAMES, outboundFrameCap(RelayLimits(maxFilters = 1_000, maxLimit = Int.MAX_VALUE)))
        assertEquals(10 * 5_000 + MAX_OUTGOING_BUFFER, outboundFrameCap(RelayLimits(maxFilters = 10, maxLimit = 5_000)))
    }
}
