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
package com.nosfabrica.vespa.relay.web

import io.ktor.server.engine.connector
import io.ktor.server.netty.NettyApplicationEngine
import io.netty.buffer.PooledByteBufAllocator
import io.netty.channel.ChannelDuplexHandler
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelOption
import io.netty.channel.ChannelPipeline
import io.netty.channel.ChannelPromise
import io.netty.handler.codec.http.HttpRequest
import io.netty.handler.codec.http.HttpResponse
import io.netty.handler.codec.http.HttpResponseStatus
import io.netty.handler.codec.http.HttpStatusClass
import io.netty.handler.codec.http.LastHttpContent
import io.netty.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * How every HTTP server here listens on [port]. [pipeline] adds a server's own handlers to a connection, after the
 * one that closes it when its client stalls ([HttpPatience]).
 */
fun NettyApplicationEngine.Configuration.listenOn(
    port: Int,
    patience: HttpPatience = HttpPatience(),
    pipeline: ChannelPipeline.() -> Unit = {},
) {
    connector { this.port = port }
    // Not Ktor's 32 answers in the making per connection: clients that pipeline and never read filled the heap with them.
    // Two is the least: at one, Ktor never reads a body that arrives after its headers.
    runningLimit = 2
    // Not Netty's default allocator, which keeps what a burst took in chunks no other size can use:
    // readers who stall until direct memory runs out left every later page empty for good.
    configureBootstrap = { childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT) }
    // Ktor gives each write ten seconds to leave whole, which cut an export at 100 KB/s; [HttpPatience.reading] asks for progress.
    responseWriteTimeoutSeconds = 0
    channelPipelineConfig = {
        // A connection without Ktor's HTTP/1.1 codec is HTTP/2, which nothing here turns on.
        if (get(KTOR_CODEC) != null) addAfter(KTOR_CODEC, "stalled", StalledConnection(patience))
        pipeline()
    }
}

private const val KTOR_CODEC = "codec"

/** How long an HTTP connection may stand still, by what it waits for. Nothing bounds an answer the server is still making. */
class HttpPatience(
    /** For a first request, and for the rest of a body once it has begun. */
    val request: Duration = 60.seconds,
    /** For another request once one was answered: past the two minutes some proxies keep a connection for reuse. */
    val another: Duration = 3.minutes,
    /**
     * For the client to read more of what was written. The kernel takes megabytes ahead of a slow reader and asks for
     * more once about a third has gone, so a reader slower than some 30 KB/s of a large answer looks like none.
     */
    val reading: Duration = 60.seconds,
)

/**
 * Closes an HTTP/1.1 connection whose client keeps it waiting past [patience]. It counts whole heads and pieces of
 * body, not bytes, so a head sent a byte at a time is no request. An upgrade to a websocket takes it out.
 */
private class StalledConnection(
    private val patience: HttpPatience,
) : ChannelDuplexHandler() {
    private var movedAt = System.nanoTime()
    private var answered = false

    /** Requests whose answer has not been written whole. */
    private var owed = 0
    private var bodyOpen = false

    /** The server asked for input and got none yet; while it asks for none, a body that stands still is its own doing. */
    private var reading = false

    /** What is written and the socket has not taken, and how far into it the socket is; either moving is a client that reads. */
    private var unsent = 0L
    private var sent = 0L
    private var check: ScheduledFuture<*>? = null

    override fun handlerAdded(ctx: ChannelHandlerContext) {
        val period = (minOf(patience.request, patience.another, patience.reading) / 4).inWholeMilliseconds.coerceAtLeast(1)
        check = ctx.executor().scheduleAtFixedRate({ if (stalled(ctx)) close(ctx) }, period, period, TimeUnit.MILLISECONDS)
    }

    override fun handlerRemoved(ctx: ChannelHandlerContext) {
        check?.cancel(false)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        check?.cancel(false)
        ctx.fireChannelInactive()
    }

    override fun read(ctx: ChannelHandlerContext) {
        reading = true
        ctx.read()
    }

    override fun channelRead(
        ctx: ChannelHandlerContext,
        msg: Any,
    ) {
        moved()
        reading = false
        if (msg is HttpRequest) {
            owed++
            bodyOpen = true
        }
        if (msg is LastHttpContent) bodyOpen = false
        ctx.fireChannelRead(msg)
    }

    override fun write(
        ctx: ChannelHandlerContext,
        msg: Any,
        promise: ChannelPromise,
    ) {
        moved()
        val head = msg as? HttpResponse
        if (head?.status() == HttpResponseStatus.SWITCHING_PROTOCOLS) {
            ctx.write(msg, promise)
            ctx.pipeline().remove(this)
            return
        }
        // A `100 Continue` is whole and answers nothing.
        if (msg is LastHttpContent && head?.status()?.codeClass() != HttpStatusClass.INFORMATIONAL) {
            owed--
            answered = true
        }
        ctx.write(msg, promise)
    }

    private fun close(ctx: ChannelHandlerContext) {
        // Reset where the client reads nothing: the kernel would keep megabytes it will never take.
        if (unsent > 0) ctx.channel().config().setOption(ChannelOption.SO_LINGER, 0)
        ctx.close()
    }

    private fun moved() {
        movedAt = System.nanoTime()
    }

    private fun stalled(ctx: ChannelHandlerContext): Boolean {
        val buffer = ctx.channel().unsafe().outboundBuffer() ?: return false
        val pending = buffer.totalPendingWriteBytes()
        if (pending != unsent || buffer.currentProgress() != sent) moved()
        unsent = pending
        sent = buffer.currentProgress()
        val limit =
            when {
                pending > 0 -> patience.reading
                bodyOpen && reading -> patience.request
                owed > 0 -> return false.also { moved() }
                answered -> patience.another
                else -> patience.request
            }
        return System.nanoTime() - movedAt >= limit.inWholeNanoseconds
    }
}
