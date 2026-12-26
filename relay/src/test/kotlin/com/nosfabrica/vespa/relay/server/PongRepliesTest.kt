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
import io.netty.buffer.Unpooled
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.embedded.EmbeddedChannel
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** What a ping is answered with, and what a client that never reads the answers can make the relay hold. */
class PongRepliesTest {
    private lateinit var context: ChannelHandlerContext
    private val channel =
        EmbeddedChannel(
            object : ChannelInboundHandlerAdapter() {
                override fun handlerAdded(ctx: ChannelHandlerContext) {
                    context = ctx
                }
            },
        )
    private val pongs = PongReplies(context)

    @AfterTest
    fun close() {
        channel.finishAndReleaseAll()
    }

    private fun PongReplies.reading(yes: Boolean) {
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, yes)
        writabilityChanged()
    }

    private fun ping(text: String): ByteBuf = Unpooled.copiedBuffer(text, Charsets.UTF_8)

    private fun sent(): List<String> =
        generateSequence { channel.readOutbound<PongWebSocketFrame>() }
            .map { pong -> pong.content().toString(Charsets.UTF_8).also { pong.release() } }
            .toList()

    @Test
    fun `each ping is answered in turn while the socket takes writes`() {
        listOf("a", "b").forEach { pongs.answer(ping(it)) }
        assertEquals(listOf("a", "b"), sent())
    }

    @Test
    fun `while the socket takes none only the latest ping is held, and answered once it does`() {
        pongs.reading(false)
        val pings = List(1_000) { ping("$it") }
        pings.forEach(pongs::answer)
        assertEquals(emptyList(), sent())
        assertEquals(1, pings.count { it.refCnt() > 0 }, "a ping passed over is let go")
        pongs.reading(true)
        assertEquals(listOf("999"), sent())
        assertEquals(0, pings.sumOf { it.refCnt() })
    }

    @Test
    fun `a connection that ends lets go of the ping it held`() {
        pongs.reading(false)
        val held = ping("held")
        pongs.answer(held)
        pongs.end()
        assertEquals(0, held.refCnt())
    }
}
