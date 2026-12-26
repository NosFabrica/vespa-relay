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

import com.vitorpamplona.quartz.nip01Core.relay.server.FanoutExecutor
import io.netty.buffer.ByteBuf
import io.netty.buffer.ByteBufAllocator
import io.netty.channel.EventLoop
import io.netty.util.concurrent.ScheduledFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * The connections served by one event loop. Those with frames waiting are drained by one task on the loop however
 * many a fan-out touched, and one timer a second ticks them all, so neither costs a task per connection.
 * [sessions] is the loop's own: touched only on the loop thread.
 */
internal class EventLoopSessions(
    private val loop: EventLoop,
) : FanoutExecutor {
    private val dirty = ConcurrentLinkedQueue<NativeOutbound>()
    private val scheduled = AtomicBoolean()
    private val drainTask = Runnable { drain() }
    private val sessions = LinkedHashSet<NativeWebSocketSession>()
    private var ticker: ScheduledFuture<*>? = null

    fun join(session: NativeWebSocketSession) {
        sessions.add(session)
        if (ticker == null) ticker = loop.scheduleAtFixedRate({ tick() }, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS)
    }

    fun leave(session: NativeWebSocketSession) {
        sessions.remove(session)
    }

    fun mark(outbound: NativeOutbound) {
        dirty.add(outbound)
        if (scheduled.compareAndSet(false, true)) loop.execute(drainTask)
    }

    private fun drain() {
        scheduled.set(false)
        while (true) dirty.poll()?.let { isolated(it.fail) { it.drain() } } ?: break
    }

    /** Connections written to since the last flush; this loop's own. */
    private val written = ArrayList<NativeOutbound>()
    private var flushQueued = false
    private val flushTask = Runnable { flushWritten() }

    /** Quartz's fan-out for this loop's subscriptions, run here. */
    override fun execute(task: () -> Unit) = loop.execute(task)

    /**
     * Flushes [outbound] from a task queued behind the work already on the loop: on an idle loop that runs next, and
     * under load it waits out the fan-outs queued ahead of it, so a socket those events reach takes them in one write.
     */
    fun wrote(outbound: NativeOutbound) {
        written.add(outbound)
        if (!flushQueued) {
            flushQueued = true
            loop.execute(flushTask)
        }
    }

    private fun flushWritten() {
        flushQueued = false
        for (outbound in written) isolated(outbound.fail) { outbound.flushWritten() }
        written.clear()
    }

    private var lastBody: String? = null
    private var lastBodyBytes: ByteBuf? = null

    /**
     * [body] and the frame's closing `]` as bytes, encoded once per event however many of this loop's sockets
     * it reaches: fan-out hands every subscription the same string, so identity finds it. The loop's own buffer,
     * valid until the next event: copy it or take a retained duplicate, never keep it.
     */
    fun sharedBody(
        body: String,
        alloc: ByteBufAllocator,
    ): ByteBuf {
        if (body !== lastBody) {
            lastBodyBytes?.release()
            val utf8 = utf8(body)
            val bytes = alloc.directBuffer(utf8.size + 1)
            bytes.writeBytes(utf8)
            bytes.writeByte(']'.code)
            lastBody = body
            lastBodyBytes = bytes
        }
        return lastBodyBytes!!
    }

    /** This loop's compression, made the first time a socket on it agrees to permessage-deflate. */
    val deflate by lazy(LazyThreadSafetyMode.NONE) { LoopDeflate() }

    private var lastDeflatedBody: String? = null
    private var lastDeflatedBytes: ByteBuf? = null

    /** [sharedBody] deflated on an empty window, once per event for every compressed socket here; held as it is. */
    fun sharedDeflatedBody(
        body: String,
        alloc: ByteBufAllocator,
    ): ByteBuf {
        if (body !== lastDeflatedBody) {
            lastDeflatedBytes?.release()
            lastDeflatedBytes = null
            val plain = sharedBody(body, alloc)
            val bytes = alloc.directBuffer(plain.readableBytes() / 2 + 64)
            try {
                deflate.fresh.deflate(plain, bytes, keepContext = false)
            } catch (e: Throwable) {
                bytes.release()
                throw e
            }
            lastDeflatedBody = body
            lastDeflatedBytes = bytes
        }
        return lastDeflatedBytes!!
    }

    // A copy, since a tick can close a connection and so leave this set mid-walk.
    private fun tick() = sessions.toTypedArray().forEach { isolated(it::fail) { it.tick() } }

    private fun goAway(relay: NostrRelayServer) {
        try {
            loop.execute { sessions.toTypedArray().forEach { isolated(it::fail) { it.goAway(relay) } } }
        } catch (_: RejectedExecutionException) {
            // The server stopped first, and its sockets with it.
        }
    }

    /** One connection's failure ends that connection; it never escapes into the shared task, which a periodic one would not survive. */
    private inline fun isolated(
        fail: (Throwable) -> Unit,
        block: () -> Unit,
    ) {
        try {
            block()
        } catch (e: Throwable) {
            fail(e)
        }
    }

    companion object {
        private val byLoop = ConcurrentHashMap<EventLoop, EventLoopSessions>()

        fun of(loop: EventLoop): EventLoopSessions = byLoop.computeIfAbsent(loop, ::EventLoopSessions)

        fun goAway(relay: NostrRelayServer) = byLoop.values.forEach { it.goAway(relay) }
    }
}
