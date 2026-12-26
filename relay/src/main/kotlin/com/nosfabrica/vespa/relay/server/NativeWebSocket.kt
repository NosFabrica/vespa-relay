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

import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.NoticeMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.server.FanoutExecutor
import com.vitorpamplona.quartz.nip01Core.relay.server.LiveFrameSink
import com.vitorpamplona.quartz.nip01Core.relay.server.RelaySession
import com.vitorpamplona.quartz.nip01Core.relay.server.SessionSink
import io.netty.buffer.ByteBuf
import io.netty.buffer.Unpooled
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.ChannelPipeline
import io.netty.channel.socket.DuplexChannel
import io.netty.handler.codec.http.DefaultFullHttpRequest
import io.netty.handler.codec.http.DefaultHttpHeaders
import io.netty.handler.codec.http.EmptyHttpHeaders
import io.netty.handler.codec.http.HttpHeaderNames
import io.netty.handler.codec.http.HttpHeaderValues
import io.netty.handler.codec.http.HttpMethod
import io.netty.handler.codec.http.HttpRequest
import io.netty.handler.codec.http.QueryStringDecoder
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus
import io.netty.handler.codec.http.websocketx.WebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketServerHandshaker
import io.netty.handler.codec.http.websocketx.WebSocketServerHandshakerFactory
import io.netty.util.ReferenceCountUtil
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/** Ktor's HTTP/1.1 handlers, in the order its channel initializer adds them; an upgraded socket keeps none. */
private val KTOR_HTTP1_HANDLERS = listOf("readTimeout", "continue", "timeout", "http1")
private const val KTOR_HTTP1 = "http1"

/** Where the handshake puts its frame decoder, which [InboundFrameDecoder] replaces. */
private const val WS_DECODER = "wsdecoder"

/** Live bodies up to this size are copied into a socket's batch; larger ones are written as a shared duplicate. */
private const val LIVE_COPY_MAX_BYTES = 4_096

/** The keepalive tick, and the ping period in ticks; the slow-consumer and silence rules are the Ktor path's (RelayWebSocket.kt). */
internal const val TICK_MS = 1_000L

/** The least a closing connection waits for answers to the commands it already read. */
private const val ANSWER_SETTLE_MS = 1_000L

/** How long a message may take to arrive while its bytes are held. */
internal const val OPEN_MESSAGE_DEADLINE_MS = 120_000L

private val inboundScope =
    CoroutineScope(
        SupervisorJob() + Dispatchers.Default +
            // An Error a reader rethrows is the process's to hear of (watchForFatals), on whichever thread it ran.
            CoroutineExceptionHandler { _, e -> Thread.currentThread().let { it.uncaughtExceptionHandler.uncaughtException(it, e) } },
    )

/**
 * Serves the relay's websocket on Netty directly, ahead of Ktor's HTTP/1.1 handler: an upgrade on `/` is
 * taken here and every other request goes on to Ktor. HTTP/2 connections are left to Ktor entirely. With
 * [compression], a client that offers permessage-deflate (RFC 7692) is answered compressed.
 */
internal fun ChannelPipeline.installNativeWebSocket(
    relay: NostrRelayServer,
    inbound: NativeInbound,
    onionLocation: () -> String?,
    compression: Boolean = true,
) {
    if (get(KTOR_HTTP1) != null) addBefore(KTOR_HTTP1, "nostrUpgrade", NativeWebSocketUpgrade(relay, inbound, onionLocation, compression))
}

/**
 * How the native transport reads: [frames] bounds a message, [maxMessageLength] is the engine's, which a
 * streamed message is padded past so quartz refuses it, and [openMessageDeadlineMs] bounds a held one. [budget]
 * counts the bytes of every message being read and the characters of every command waiting: while it is exhausted a
 * connection's reads pause past [INBOUND_SHARE_BYTES] of commands, and a message growing past that share ends its connection.
 */
internal class NativeInbound(
    val frames: InboundLimits,
    val maxMessageLength: Int?,
    val openMessageDeadlineMs: Long,
    val keepalive: Keepalive,
    val budget: ProcessBudget,
) {
    /** Spaces past the engine's length, built once: a streamed message's head plus these is one string to build. */
    val padding: String by lazy { " ".repeat((maxMessageLength ?: 0) + 1) }
}

private class NativeWebSocketUpgrade(
    private val relay: NostrRelayServer,
    private val inbound: NativeInbound,
    private val onionLocation: () -> String?,
    private val compression: Boolean,
) : ChannelInboundHandlerAdapter() {
    override fun channelRead(
        ctx: ChannelHandlerContext,
        msg: Any,
    ) {
        if (msg !is HttpRequest || !isUpgrade(msg)) {
            ctx.fireChannelRead(msg)
            return
        }
        // Built before anything is released: a GET upgrade carries no body, and the handshake wants a whole request.
        val request = DefaultFullHttpRequest(msg.protocolVersion(), msg.method(), msg.uri(), Unpooled.EMPTY_BUFFER, msg.headers(), EmptyHttpHeaders.INSTANCE)
        ReferenceCountUtil.release(msg)
        val host = msg.headers()[HttpHeaderNames.HOST].orEmpty()
        val deflate = if (compression) negotiateDeflate(msg.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)) else null
        // RSV bits are a protocol error on a socket that agreed no extension, so the decoder allows them only here.
        val handshaker =
            WebSocketServerHandshakerFactory("ws://$host/", null, deflate != null).newHandshaker(request)
                ?: return WebSocketServerHandshakerFactory.sendUnsupportedVersionResponse(ctx.channel()).let { }
        // Every check the handshake makes is behind us before the pipeline changes or a session connects.
        val pipeline = ctx.pipeline()
        for (name in KTOR_HTTP1_HANDLERS) if (pipeline.get(name) != null) pipeline.remove(name)
        val decoder = InboundFrameDecoder(inbound.frames, if (deflate != null) EventLoopSessions.of(ctx.channel().eventLoop()).deflate.inflaters else null, inbound.budget)
        pipeline.replace(this, "nostrSocket", NativeWebSocketSession(relay, handshaker, decoder, inbound, deflate))
        val headers = DefaultHttpHeaders()
        deflate?.let { headers.set(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, it.response) }
        if (!host.substringBefore(':').endsWith(".onion", ignoreCase = true)) onionLocation()?.let { headers.set("Onion-Location", it) }
        handshaker.handshake(ctx.channel(), request, headers, ctx.channel().newPromise()).addListener { if (!it.isSuccess) ctx.close() }
        // The handshake installs Netty's decoder before it returns, on this loop, so no frame has been read by it.
        if (pipeline.get(WS_DECODER) != null) pipeline.replace(WS_DECODER, WS_DECODER, decoder)
    }

    /** A whole RFC 6455 upgrade on `/`; anything less is Ktor's to answer, as it was before this handler. */
    private fun isUpgrade(request: HttpRequest): Boolean {
        val headers = request.headers()
        return request.method() == HttpMethod.GET &&
            headers.containsValue(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET, true) &&
            headers.containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE, true) &&
            !headers[HttpHeaderNames.SEC_WEBSOCKET_KEY].isNullOrBlank() &&
            QueryStringDecoder(request.uri()).path() == "/"
    }
}

/** A live `EVENT` frame queued in its two parts; [body] is shared by every subscription it reaches. */
private class LiveFrame(
    val prefix: String,
    val body: String,
)

/**
 * One relay connection over an upgraded channel. Live frames from its own loop's fan-out join a batch its
 * [EventLoopSessions] flushes; frames from any other thread join a lock-free queue it drains while the socket takes
 * writes. Commands are read in order by one coroutine per connection.
 */
internal class NativeWebSocketSession(
    private val relay: NostrRelayServer,
    private val handshaker: WebSocketServerHandshaker,
    private val decoder: InboundFrameDecoder,
    private val inbound: NativeInbound,
    private val deflateTerms: DeflateTerms?,
) : ChannelInboundHandlerAdapter() {
    private lateinit var context: ChannelHandlerContext
    private lateinit var channel: io.netty.channel.Channel
    private lateinit var session: RelaySession
    private lateinit var reader: Job

    private val outbox = ConcurrentLinkedQueue<Any>()
    private val maxFrames = outboundFrameCap(relay.limits)
    private val queuedFrames = AtomicInteger()
    private val queuedChars = QueuedChars(PROCESS_OUTBOUND)
    private val drainScheduled = AtomicBoolean()
    private lateinit var loop: EventLoopSessions

    /** Set when the handshake agreed permessage-deflate; the event loop's alone. */
    private var deflate: SocketDeflate? = null

    @Volatile
    private var unwritableSince = IDLE

    @Volatile
    private var closing = false

    /** Set on the loop once this connection takes no more input: what it still sends is read and dropped. */
    private var inputEnded = false

    /** Since when the commands already read have had to be answered, and the close that follows; [IDLE] if not ending. */
    private var endingSince = IDLE
    private var endingClose: CloseWebSocketFrame? = null
    private val ended = AtomicBoolean()

    /** Commands read and not yet run: a String, or an [OversizedMessage]. */
    private val inbox = Channel<Any>(Channel.UNLIMITED)
    private val inboxDepth = AtomicInteger()
    private val inboxChars = QueuedChars(inbound.budget)

    /** OKs this connection is owed: an EVENT or AUTH read and not yet answered, which a store may answer late. */
    private val oksOwed = AtomicInteger()
    private var lastHeard = System.nanoTime()
    private var ticks = 0

    override fun handlerAdded(ctx: ChannelHandlerContext) {
        context = ctx
        channel = ctx.channel()
        loop = EventLoopSessions.of(channel.eventLoop())
        deflate = deflateTerms?.let { SocketDeflate(it, loop.deflate) }
        batchLimit = channel.config().writeBufferHighWaterMark
        session =
            relay.connect(
                object : SessionSink, LiveFrameSink {
                    override val liveExecutor: FanoutExecutor get() = loop

                    override fun message(message: Message) {
                        if (message is OkMessage) oksOwed.decrementAndGet()
                        raw(message.toJson())
                    }

                    override fun raw(json: String) = offer(json, json.length)

                    override fun liveEvent(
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
                },
            )
        reader =
            inboundScope.launch {
                try {
                    for (item in inbox) {
                        val length = charsOf(item)
                        val chars = inboxChars.add(-length.toLong())

                        fun crossed(mark: Long) = chars <= mark && chars + length > mark
                        if (inboxDepth.decrementAndGet() == RESUME_READS_AT || crossed(RESUME_READS_AT_CHARS) || crossed(INBOUND_SHARE_BYTES.toLong())) channel.eventLoop().execute(resumeReads)
                        session.receive(if (item is OversizedMessage) refusable(item) else item as String)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    // As on the Ktor path, where the throw leaves serve(): a connection that cannot answer its commands ends.
                    fail(e)
                    if (e is Error) throw e
                }
            }
        // Closed only once the reader is done, as serve() does: a close from the loop could land between a REQ starting
        // and its registering, and leave that subscription live, unreachable, in the fan-out index for good.
        reader.invokeOnCompletion { session.close() }
        loop.join(this)
        // Ktor reads a request at a time with autoRead off; from here the socket is read as fast as commands drain.
        channel.config().isAutoRead = true
        ctx.read()
    }

    override fun channelRead(
        ctx: ChannelHandlerContext,
        msg: Any,
    ) {
        if (inputEnded) return ReferenceCountUtil.release(msg).let { }
        if (msg is OversizedMessage) return queue(msg)
        if (msg !is WebSocketFrame) {
            // The upgrade request's empty trailer, decoded before the codec was swapped out.
            ReferenceCountUtil.release(msg)
            return
        }
        lastHeard = System.nanoTime()
        when (msg) {
            is TextWebSocketFrame -> {
                val text = msg.text()
                msg.release()
                queue(text)
            }

            is PingWebSocketFrame -> {
                ctx.writeAndFlush(PongWebSocketFrame(msg.content()))
            }

            is CloseWebSocketFrame -> {
                handshaker.close(channel, msg)
            }

            else -> {
                msg.release()
            }
        }
    }

    /** A command for the reader, counted before it is queued: the reader may take it, and count it out, at once. */
    private fun queue(item: Any) {
        lastHeard = System.nanoTime()
        val length = charsOf(item)
        val owesOk = owesOk(if (item is OversizedMessage) item.head else item as String)
        val chars = inboxChars.add(length.toLong())
        val depth = inboxDepth.incrementAndGet()
        if (owesOk) oksOwed.incrementAndGet()
        if (inbox.trySend(item).isFailure) {
            inboxChars.add(-length.toLong())
            inboxDepth.decrementAndGet()
            if (owesOk) oksOwed.decrementAndGet()
        } else if (depth >= PAUSE_READS_AT || chars >= PAUSE_READS_AT_CHARS || overShare(chars)) {
            pauseReads()
        }
    }

    /** Whether [chars] of waiting commands are more than this connection may hold while the process is short. */
    private fun overShare(chars: Long): Boolean = chars > INBOUND_SHARE_BYTES && inbound.budget.exhausted()

    /** Since when this connection's reads have been paused for its own backlog, or [IDLE]; the loop's own. */
    private var pausedSince = IDLE

    private fun pauseReads() {
        channel.config().isAutoRead = false
        if (pausedSince == IDLE) {
            pausedSince = System.nanoTime()
            InboundReads.pauses.incrementAndGet()
        }
    }

    /** Reads on again, and the time they were paused taken off the held message's clock: it was ours, not the client's. */
    private fun resumeReadsNow() {
        channel.config().isAutoRead = true
        val since = pausedSince
        if (since != IDLE) {
            decoder.resumedAfter(since)
            InboundReads.resumes.incrementAndGet()
        }
        pausedSince = IDLE
    }

    /** An EVENT or AUTH, which NIP-01 and NIP-42 owe an OK; one that never gets one is waited for until the grace ends. */
    private fun owesOk(command: String): Boolean {
        var i = 0
        while (i < command.length && command[i].isWhitespace()) i++
        if (i >= command.length || command[i] != '[') return false
        i++
        while (i < command.length && command[i].isWhitespace()) i++
        return command.startsWith("\"EVENT\"", i) || command.startsWith("\"AUTH\"", i)
    }

    private fun charsOf(item: Any): Int = if (item is OversizedMessage) item.head.length else (item as String).length

    /**
     * The head of a message too long for the engine, padded past its length: quartz refuses it on length
     * and reads the id or sub id off the head, so the answer is quartz's own. Remove with [FrameIdScanner].
     */
    private fun refusable(message: OversizedMessage): String = message.head + inbound.padding

    /** On the event loop, where reads are also paused, so the two never cross: reads resume once the backlog is short. */
    private val resumeReads =
        Runnable {
            if (!closing && inboxDepth.get() <= RESUME_READS_AT && inboxChars.held() <= RESUME_READS_AT_CHARS && !overShare(inboxChars.held())) resumeReadsNow()
        }

    /** Ends this connection after an unexpected failure in its own work. */
    fun fail(cause: Throwable) {
        System.err.println("websocket: closing a connection after ${cause::class.simpleName}: ${cause.message}")
        channel.close()
    }

    /** From any thread: queues a frame of [chars] characters, or ends a connection that has stopped taking what it is sent. */
    private fun offer(
        frame: Any,
        chars: Int,
    ) {
        if (closing) return
        if (queuedFrames.incrementAndGet() > maxFrames || stalled() || queuedChars.overBudget(MAX_OUTGOING_CHARS)) {
            queuedFrames.decrementAndGet()
            disconnectSlowConsumer()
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
    private var batchLimit = 0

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

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (channel.isWritable) {
            unwritableSince = IDLE
            drain()
        } else if (unwritableSince == IDLE) {
            unwritableSince = nowMs()
        }
        ctx.fireChannelWritabilityChanged()
    }

    /** A message whose bytes are held has been arriving for longer than the deadline, pings or not. */
    private fun heldTooLong(): Boolean {
        val since = decoder.holdingSince
        if (since == InboundFrameDecoder.IDLE || pausedSince != IDLE) return false
        return (System.nanoTime() - since) / 1_000_000 >= inbound.openMessageDeadlineMs
    }

    private fun stalled(): Boolean {
        if (queuedChars.held() <= MAX_OUTGOING_CHARS) return false
        val since = unwritableSince
        return since != IDLE && nowMs() - since >= WRITER_STALL_MS
    }

    private fun disconnectSlowConsumer() {
        if (closing) return
        closing = true
        channel.eventLoop().execute {
            outbox.clear()
            releasePendingLive()
            channel.writeAndFlush(CloseWebSocketFrame(WebSocketCloseStatus.TRY_AGAIN_LATER, "slow consumer: outbound buffer full"))
            channel.eventLoop().schedule({ channel.close() }, CLOSE_GRACE_MS, TimeUnit.MILLISECONDS)
        }
    }

    /** Once a second on the event loop: catches a queue a writability change missed, a stall, paused reads and a silent peer. */
    fun tick() {
        if (closing) return
        if (stalled() || queuedChars.overBudget(MAX_OUTGOING_CHARS)) return disconnectSlowConsumer()
        deflate?.tick()
        if (endingSince != IDLE) return closeWhenAnswered()
        if (heldTooLong()) {
            val seconds = inbound.openMessageDeadlineMs / 1_000
            return endInput(
                NoticeMessage("error: a message took over $seconds s to arrive; closing").toJson(),
                CloseWebSocketFrame(WebSocketCloseStatus.POLICY_VIOLATION, "message not finished within $seconds s"),
            )
        }
        if (!outbox.isEmpty() && channel.isWritable) drain()
        // Paused reads are our backlog, not the peer's silence: its pongs wait unread behind its commands.
        if (!channel.config().isAutoRead) {
            lastHeard = System.nanoTime()
            resumeReads.run()
        }
        // Bytes of a message still arriving are the client heard from, as much as a whole frame.
        val heard = maxOf(lastHeard, decoder.lastRead)
        if ((System.nanoTime() - heard) / 1_000_000 >= inbound.keepalive.silenceTimeoutMs) return channel.close().let { }
        if (++ticks % (inbound.keepalive.pingPeriodMs / TICK_MS).coerceAtLeast(1) == 0L) channel.writeAndFlush(PingWebSocketFrame())
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        end()
        ctx.fireChannelInactive()
    }

    override fun handlerRemoved(ctx: ChannelHandlerContext) = end()

    override fun exceptionCaught(
        ctx: ChannelHandlerContext,
        cause: Throwable,
    ) {
        val maxBytes = inbound.frames.maxMessageBytes
        when {
            // A message past the cap, judged from the header of the frame that passes it.
            cause is CorruptedWebSocketFrameException && cause.closeStatus() == WebSocketCloseStatus.MESSAGE_TOO_BIG -> {
                endInput(
                    NoticeMessage("error: a message over $maxBytes bytes is past this relay's websocket limit; closing").toJson(),
                    CloseWebSocketFrame(WebSocketCloseStatus.MESSAGE_TOO_BIG, "message over $maxBytes bytes"),
                )
            }

            cause is CorruptedWebSocketFrameException && cause.closeStatus() == WebSocketCloseStatus.TRY_AGAIN_LATER -> {
                endInput(
                    NoticeMessage("rate-limited: this relay is holding as much unread input as it can; send the message again shortly").toJson(),
                    CloseWebSocketFrame(WebSocketCloseStatus.TRY_AGAIN_LATER, "inbound buffers full"),
                )
            }

            // A client that breaks the protocol is owed nothing more.
            cause is CorruptedWebSocketFrameException -> {
                stopInput()
                sendClose(CloseWebSocketFrame(cause.closeStatus(), cause.message ?: cause.closeStatus().reasonText()))
            }

            else -> {
                ctx.close()
            }
        }
    }

    /** On the loop: reads go on, so a close never meets unread input (which would reset it), but nothing is decoded. */
    private fun stopInput() {
        inputEnded = true
        decoder.discard()
        resumeReadsNow()
    }

    /**
     * Takes no more input and ends the connection: [notice] goes out behind the answers already queued, and
     * [close] once the commands already read are answered, or after [CLOSE_GRACE_MS] (checked each tick).
     */
    private fun endInput(
        notice: String,
        close: CloseWebSocketFrame,
    ) {
        if (closing || endingSince != IDLE) return close.release().let { }
        stopInput()
        endingSince = nowMs()
        endingClose = close
        offer(notice, notice.length)
    }

    /** Answers can trail their commands (an EVENT's OK waits on its write), so the close waits at least a tick. */
    private fun closeWhenAnswered() {
        val waited = nowMs() - endingSince
        val answered = inboxDepth.get() == 0 && oksOwed.get() <= 0 && outbox.isEmpty() && pendingLive == null && waited >= ANSWER_SETTLE_MS
        if (answered || waited >= CLOSE_GRACE_MS) endingClose?.let { sendClose(it) }
    }

    /**
     * [close], then the output side shut and input still read and dropped: the client gets a FIN behind the
     * close rather than a reset that could discard it. The socket closes on the client's EOF, or after the grace.
     */
    private fun sendClose(close: CloseWebSocketFrame) {
        if (closing) return close.release().let { }
        closing = true
        endingClose = null
        outbox.clear()
        releasePendingLive()
        context.writeAndFlush(close).addListener {
            val duplex = channel as? DuplexChannel
            if (it.isSuccess && duplex != null) duplex.shutdownOutput() else channel.close()
        }
        channel.eventLoop().schedule({ channel.close() }, CLOSE_GRACE_MS, TimeUnit.MILLISECONDS)
    }

    private fun end() {
        if (!ended.compareAndSet(false, true)) return
        closing = true
        loop.leave(this)
        outbox.clear()
        queuedChars.release()
        inboxChars.release()
        releasePendingLive()
        endingClose?.release()
        endingClose = null
        deflate?.end()
        inbox.close()
        reader.cancel()
    }

    private fun releasePendingLive() {
        pendingLive?.release()
        pendingLive = null
    }

    private fun nowMs() = System.nanoTime() / 1_000_000

    private companion object {
        const val IDLE = Long.MIN_VALUE
    }
}
