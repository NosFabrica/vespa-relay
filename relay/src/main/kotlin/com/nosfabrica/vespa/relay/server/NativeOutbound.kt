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
import io.netty.channel.socket.DuplexChannel
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/** Live bodies up to this size are copied into a socket's batch; larger ones are written as a shared duplicate. */
private const val LIVE_COPY_MAX_BYTES = 4_096

/** A live `EVENT` frame queued in its two parts; [body] is shared by every subscription it reaches. */
private class LiveFrame(
    val prefix: String,
    val body: String,
)

/**
 * What one native connection is sent. Live frames from its own loop's fan-out join a batch its [EventLoopSessions]
 * flushes; frames from any other thread join a lock-free queue it drains while the socket takes writes. A connection
 * that stops taking them is a slow consumer, and is ended.
 */
internal class NativeOutbound(
    /** The session's place in the pipeline: a write from here passes the frame encoder by, which a whole frame needs none of. */
    private val context: ChannelHandlerContext,
    private val loop: EventLoopSessions,
    private val maxFrames: Int,
    /** Set when the handshake agreed permessage-deflate; the event loop's alone. */
    private val deflate: SocketDeflate?,
    /** Ends the connection after a failure in its own work. */
    val fail: (Throwable) -> Unit,
    budget: ProcessBudget = PROCESS_OUTBOUND,
    private val nowMs: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    private val channel = context.channel()
    private val outbox = ConcurrentLinkedQueue<Any>()
    private val queuedFrames = AtomicInteger()
    private val queuedChars = QueuedChars(budget)
    private val drainScheduled = AtomicBoolean()

    @Volatile
    private var unwritableSince = IDLE

    /** Nothing more is sent: the connection's close is on its way, or it is gone. */
    @Volatile
    var closing = false
        private set

    /** On the event loop: everything offered has been handed to the socket. */
    val sent: Boolean get() = outbox.isEmpty() && pendingLive == null

    /** A live event from any thread, its two parts one frame. */
    fun live(
        framePrefix: String,
        body: String,
    ) {
        // On this socket's own loop, with nothing queued ahead, the frame joins the batch the loop flushes.
        if (!closing && channel.eventLoop().inEventLoop() && outbox.isEmpty() && channel.isWritable) {
            // Quartz logs and skips a sink that throws; this connection ends instead of losing the event.
            try {
                writeLive(framePrefix, body)
            } catch (e: Throwable) {
                fail(e)
            }
        } else {
            offer(LiveFrame(framePrefix, body), framePrefix.length + body.length + 1)
        }
    }

    /** From any thread: queues a frame of [chars] characters, or ends a connection that has stopped taking what it is sent. */
    fun offer(
        frame: Any,
        chars: Int,
    ) {
        if (closing) return
        if (queuedFrames.incrementAndGet() > maxFrames || stalled() || queuedChars.overBudget(MAX_OUTGOING_CHARS)) {
            queuedFrames.decrementAndGet()
            endSlowConsumer()
            return
        }
        queuedChars.add(chars.toLong())
        outbox.add(frame)
        if (drainScheduled.compareAndSet(false, true)) loop.mark(this)
    }

    /** This socket's live frames since its loop last flushed, in one buffer not yet handed to the socket. */
    private var pendingLive: ByteBuf? = null

    /** Set when this socket was written to since its loop last flushed. */
    private var flushOwed = false

    /** The channel's write high-water mark, read once: past it a batch goes to the socket without waiting for the flush. */
    private val batchLimit = channel.config().writeBufferHighWaterMark

    /**
     * On the event loop, inside a fan-out task: the frame joins this socket's batch, and the flush is left to the loop.
     * A batch past the socket's high-water mark, or a body too large to copy, is handed to the socket now, so its
     * writability, and with it the outbox's slow-consumer limits, govern what follows.
     */
    private fun writeLive(
        prefix: String,
        body: String,
    ) {
        val deflated = deflatesLive(prefix)
        val shared = liveBody(body, deflated)
        if (shared.readableBytes() > LIVE_COPY_MAX_BYTES) {
            writePendingLive()
            writeLiveFrame(prefix, shared, deflated)
        } else {
            val pending = pendingLive
            if (pending == null) {
                pendingLive = encodeLiveFrame(context.alloc(), prefix, shared, deflated)
            } else {
                appendLiveFrame(pending, prefix, shared, deflated)
                if (pending.readableBytes() >= batchLimit) writePendingLive()
            }
        }
        if (!flushOwed) {
            flushOwed = true
            loop.wrote(this)
        }
    }

    fun flushWritten() {
        if (!flushOwed) return
        flushOwed = false
        if (closing) return
        writePendingLive()
        context.flush()
        if (!channel.isWritable && unwritableSince == IDLE) unwritableSince = nowMs()
    }

    /** One live frame to the socket, unflushed: a small body copied in with its head, a large one shared after it. */
    private fun writeLiveFrame(
        prefix: String,
        shared: ByteBuf,
        deflated: Boolean,
    ) {
        if (shared.readableBytes() > LIVE_COPY_MAX_BYTES) {
            context.write(encodeLiveFrameHead(context.alloc(), prefix, shared.readableBytes(), deflated), context.voidPromise())
            context.write(shared.retainedDuplicate(), context.voidPromise())
        } else {
            context.write(encodeLiveFrame(context.alloc(), prefix, shared, deflated), context.voidPromise())
        }
    }

    /** Whether a live frame for [prefix] goes out compressed: its prefix must fit the stored block it rides in. */
    private fun deflatesLive(prefix: String): Boolean = deflate != null && prefix.length <= MAX_STORED_PREFIX_CHARS

    /** The event's bytes as this socket sends them, shared with every other socket on the loop. */
    private fun liveBody(
        body: String,
        deflated: Boolean,
    ): ByteBuf {
        if (!deflated) return loop.sharedBody(body, context.alloc())
        deflate?.bypassed()
        return loop.sharedDeflatedBody(body, context.alloc())
    }

    /** Hands the socket the live frames held for the loop's flush, ahead of anything queued after them; false if none. */
    private fun writePendingLive(): Boolean {
        val pending = pendingLive ?: return false
        pendingLive = null
        context.write(pending, context.voidPromise())
        return true
    }

    /** On the event loop: writes the live batch, then what is queued while the socket takes it, then flushes once. */
    fun drain() {
        drainScheduled.set(false)
        var wrote = writePendingLive()
        while (channel.isWritable) {
            val frame = outbox.poll() ?: break
            queuedFrames.decrementAndGet()
            // From this handler's place in the pipeline: past the tail, and past the frame encoder a buffer skips.
            if (frame is LiveFrame) {
                queuedChars.add(-(frame.prefix.length + frame.body.length + 1).toLong())
                val deflated = deflatesLive(frame.prefix)
                writeLiveFrame(frame.prefix, liveBody(frame.body, deflated), deflated)
            } else {
                val text = frame as String
                queuedChars.add(-text.length.toLong())
                context.write(deflate?.encodeText(context.alloc(), text) ?: encodeTextFrame(context.alloc(), text), context.voidPromise())
            }
            wrote = true
        }
        if (wrote) context.flush()
        if (!channel.isWritable) {
            if (unwritableSince == IDLE) unwritableSince = nowMs()
            // Held until the socket takes writes again, when channelWritabilityChanged drains: offers schedule nothing meanwhile.
            drainScheduled.set(true)
        }
    }

    /** On the event loop, when the socket starts or stops taking writes. */
    fun writabilityChanged() {
        if (channel.isWritable) {
            unwritableSince = IDLE
            drain()
        } else if (unwritableSince == IDLE) {
            unwritableSince = nowMs()
        }
    }

    /** Once a second on the event loop; false if the connection was ended as a slow consumer. */
    fun tick(): Boolean {
        if (stalled() || queuedChars.overBudget(MAX_OUTGOING_CHARS) || queuedChars.hoards(nowMs())) {
            endSlowConsumer()
            return false
        }
        deflate?.tick()
        return true
    }

    /** Sends what a writability change missed. */
    fun drainMissed() {
        if (!outbox.isEmpty() && channel.isWritable) drain()
    }

    private fun stalled(): Boolean {
        val since = unwritableSince
        return since != IDLE && queuedChars.stalled(nowMs() - since, MAX_OUTGOING_CHARS, WRITER_STALL_MS)
    }

    /** Suspends while this client leaves too much unread for the process to answer it more ([QueuedChars.awaitRoom]). */
    suspend fun awaitRoom() = queuedChars.awaitRoom()

    private fun endSlowConsumer() {
        if (closing) return
        closing = true
        channel.eventLoop().execute {
            dropUnsent()
            channel.writeAndFlush(CloseWebSocketFrame(WebSocketCloseStatus.TRY_AGAIN_LATER, "slow consumer: outbound buffer full"))
            channel.eventLoop().schedule({ channel.close() }, CLOSE_GRACE_MS, TimeUnit.MILLISECONDS)
        }
    }

    /**
     * [frame], then the output side shut and input still read and dropped: the client gets a FIN behind the
     * close rather than a reset that could discard it. The socket closes on the client's EOF, or after the grace.
     */
    fun close(frame: CloseWebSocketFrame) {
        if (closing) return frame.release().let { }
        dropUnsent()
        context.writeAndFlush(frame).addListener {
            val duplex = channel as? DuplexChannel
            if (it.isSuccess && duplex != null) duplex.shutdownOutput() else channel.close()
        }
        channel.eventLoop().schedule({ channel.close() }, CLOSE_GRACE_MS, TimeUnit.MILLISECONDS)
    }

    /** The connection is gone: gives back everything it held. */
    fun end() {
        dropUnsent()
        deflate?.end()
    }

    private fun dropUnsent() {
        closing = true
        outbox.clear()
        queuedChars.release()
        releasePendingLive()
    }

    private fun releasePendingLive() {
        pendingLive?.release()
        pendingLive = null
    }

    private companion object {
        const val IDLE = Long.MIN_VALUE
    }
}
