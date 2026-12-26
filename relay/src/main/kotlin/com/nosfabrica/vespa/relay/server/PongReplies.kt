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
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame

/**
 * Answers one connection's pings, on its event loop. While the socket takes no writes only the latest ping is held,
 * which is the one RFC 6455 §5.5.3 asks to be answered: a client that pings and never reads costs one buffer.
 */
internal class PongReplies(
    private val context: ChannelHandlerContext,
) {
    private var held: ByteBuf? = null

    /** Takes [ping]'s payload over. */
    fun answer(ping: ByteBuf) {
        if (context.channel().isWritable) {
            context.writeAndFlush(PongWebSocketFrame(ping))
        } else {
            held?.release()
            held = ping
        }
    }

    /** Sends the ping held, once the socket takes writes again. */
    fun writabilityChanged() {
        if (!context.channel().isWritable) return
        val ping = held ?: return
        held = null
        context.writeAndFlush(PongWebSocketFrame(ping))
    }

    fun end() {
        held?.release()
        held = null
    }
}
