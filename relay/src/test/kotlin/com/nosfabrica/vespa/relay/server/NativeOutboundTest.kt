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

import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.embedded.EmbeddedChannel
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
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

    private fun outbound(maxFrames: Int = 100) = NativeOutbound(context, EventLoopSessions.of(channel.eventLoop()), maxFrames, null, { throw it }, budget)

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
}
