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
import io.netty.buffer.Unpooled
import io.netty.channel.Channel
import io.netty.channel.ChannelFutureListener
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.ChannelPipeline
import io.netty.handler.codec.http.DefaultFullHttpRequest
import io.netty.handler.codec.http.DefaultFullHttpResponse
import io.netty.handler.codec.http.DefaultHttpHeaders
import io.netty.handler.codec.http.EmptyHttpHeaders
import io.netty.handler.codec.http.HttpHeaderNames
import io.netty.handler.codec.http.HttpHeaderValues
import io.netty.handler.codec.http.HttpMethod
import io.netty.handler.codec.http.HttpRequest
import io.netty.handler.codec.http.HttpResponseStatus
import io.netty.handler.codec.http.HttpVersion
import io.netty.handler.codec.http.QueryStringDecoder
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus
import io.netty.handler.codec.http.websocketx.WebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketServerHandshaker
import io.netty.handler.codec.http.websocketx.WebSocketServerHandshakerFactory
import io.netty.util.ReferenceCountUtil
import java.util.concurrent.atomic.AtomicBoolean

/** Ktor's HTTP/1.1 handlers, in the order its channel initializer adds them; an upgraded socket keeps none. */
private val KTOR_HTTP1_HANDLERS = listOf("readTimeout", "continue", "timeout", "http1")
private const val KTOR_HTTP1 = "http1"

/** Where the handshake puts its frame decoder, which [InboundFrameDecoder] replaces. */
private const val WS_DECODER = "wsdecoder"

/** The keepalive tick, and the ping period in ticks. */
internal const val TICK_MS = 1_000L

/** The least a closing connection waits for answers to the commands it already read. */
private const val ANSWER_SETTLE_MS = 1_000L

/** How long a message may take to arrive while its bytes are held. */
internal const val OPEN_MESSAGE_DEADLINE_MS = 120_000L

/**
 * Serves the relay's websocket on Netty directly, ahead of Ktor's HTTP/1.1 handler: an upgrade on `/` is
 * taken here and every other request goes on to Ktor, which serves no websocket. With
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

/** Tells every native websocket of [relay] it is going away (1001), and returns at once: nothing waits for the clients. */
internal fun closeNativeWebSockets(relay: NostrRelayServer) = EventLoopSessions.goAway(relay)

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
        if (msg.headers()[HttpHeaderNames.SEC_WEBSOCKET_KEY].isNullOrBlank()) {
            // RFC 6455 4.2.2: an upgrade without its key is a bad request, not a page.
            ReferenceCountUtil.release(msg)
            val refusal = DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST, Unpooled.EMPTY_BUFFER)
            refusal.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0).set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
            ctx.writeAndFlush(refusal).addListener(ChannelFutureListener.CLOSE)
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

    /** A websocket upgrade asked for on `/`; anything else is Ktor's to answer. */
    private fun isUpgrade(request: HttpRequest): Boolean {
        val headers = request.headers()
        return request.method() == HttpMethod.GET &&
            headers.containsValue(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET, true) &&
            headers.containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE, true) &&
            QueryStringDecoder(request.uri()).path() == "/"
    }
}

/**
 * One relay connection over an upgraded channel, from its handshake to its close: [NativeInbox] runs what it sends,
 * [NativeOutbound] sends what it is owed, and this decides when it ends and what it is told first.
 */
internal class NativeWebSocketSession(
    private val relay: NostrRelayServer,
    private val handshaker: WebSocketServerHandshaker,
    private val decoder: InboundFrameDecoder,
    private val inbound: NativeInbound,
    private val deflateTerms: DeflateTerms?,
) : ChannelInboundHandlerAdapter() {
    private lateinit var context: ChannelHandlerContext
    private lateinit var channel: Channel
    private lateinit var loop: EventLoopSessions
    private lateinit var outbound: NativeOutbound
    private lateinit var inbox: NativeInbox
    private lateinit var pongs: PongReplies

    private lateinit var session: RelaySession

    /** Set before the first command runs. */
    private var negSessions: NegSessions.Connection? = null

    /** Whether the idle ones are being ended: once is enough while the commands ahead of it run. */
    private val endingIdle = AtomicBoolean()

    /** Set on the loop once this connection takes no more input: what it still sends is read and dropped. */
    private var inputEnded = false

    /** Since when the commands already read have had to be answered, and the close that follows; [IDLE] if not ending. */
    private var endingSince = IDLE
    private var endingClose: CloseWebSocketFrame? = null
    private val ended = AtomicBoolean()
    private var lastHeard = System.nanoTime()
    private var ticks = 0

    override fun handlerAdded(ctx: ChannelHandlerContext) {
        context = ctx
        channel = ctx.channel()
        loop = EventLoopSessions.of(channel.eventLoop())
        outbound = NativeOutbound(ctx, loop, outboundFrameCap(relay.limits), deflateTerms?.let { SocketDeflate(it, loop.deflate) }, ::fail)
        pongs = PongReplies(ctx)
        inbox = NativeInbox(channel, inbound, decoder, outbound::awaitRoom) { outbound.closing }
        session =
            relay.connect(
                object : SessionSink, LiveFrameSink {
                    override val liveExecutor: FanoutExecutor get() = loop

                    override fun message(message: Message) {
                        if (message is OkMessage) inbox.okSent()
                        negSessions?.sent(message)
                        raw(message.toJson())
                    }

                    override fun raw(json: String) = outbound.offer(json, json.length)

                    override fun liveEvent(
                        framePrefix: String,
                        body: String,
                    ) = outbound.live(framePrefix, body)
                },
            )
        negSessions = NegSessions.of(session.policy)
        inbox.start(session, ::fail)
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
        if (msg is OversizedMessage) {
            lastHeard = System.nanoTime()
            return inbox.queue(msg)
        }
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
                inbox.queue(text)
            }

            is PingWebSocketFrame -> {
                pongs.answer(msg.content())
            }

            is CloseWebSocketFrame -> {
                handshaker.close(channel, msg)
            }

            else -> {
                msg.release()
            }
        }
    }

    /** Ends this connection after an unexpected failure in its own work. */
    fun fail(cause: Throwable) {
        System.err.println("websocket: closing a connection after ${cause::class.simpleName}: ${cause.message}")
        channel.close()
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        // Nothing follows a close.
        if (!outbound.closing) pongs.writabilityChanged()
        outbound.writabilityChanged()
        ctx.fireChannelWritabilityChanged()
    }

    /** A message whose bytes are held has been arriving for longer than the deadline, pings or not. */
    private fun heldTooLong(): Boolean {
        val since = decoder.holdingSince
        if (since == InboundFrameDecoder.IDLE || inbox.paused) return false
        return (System.nanoTime() - since) / 1_000_000 >= inbound.openMessageDeadlineMs
    }

    /** Once a second on the event loop: catches a queue a writability change missed, a stall, paused reads and a silent peer. */
    fun tick() {
        if (outbound.closing || !outbound.tick()) return
        if (endingSince != IDLE) return closeWhenAnswered()
        if (heldTooLong()) {
            val seconds = inbound.openMessageDeadlineMs / 1_000
            return endInput(
                NoticeMessage("error: a message took over $seconds s to arrive; closing").toJson(),
                CloseWebSocketFrame(WebSocketCloseStatus.POLICY_VIOLATION, "message not finished within $seconds s"),
            )
        }
        outbound.drainMissed()
        // Paused reads are our backlog, not the peer's silence: its pongs wait unread behind its commands.
        if (!channel.config().isAutoRead) {
            lastHeard = System.nanoTime()
            inbox.resumeIfShort.run()
        } else {
            endIdleNegSessions()
        }
        // Bytes of a message still arriving are the client heard from, as much as a whole frame.
        val heard = maxOf(lastHeard, decoder.lastRead)
        if ((System.nanoTime() - heard) / 1_000_000 >= inbound.keepalive.silenceTimeoutMs) return channel.close().let { }
        if (++ticks % (inbound.keepalive.pingPeriodMs / TICK_MS).coerceAtLeast(1) == 0L) channel.writeAndFlush(PingWebSocketFrame())
    }

    /** Not while reads are paused: a session's next message may be waiting unread behind our own backlog. */
    private fun endIdleNegSessions() {
        val sessions = negSessions ?: return
        if (!sessions.anyIdle || !endingIdle.compareAndSet(false, true)) return
        inbox.afterCommands {
            try {
                sessions.endIdle(session)
            } finally {
                endingIdle.set(false)
            }
        }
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
        inbox.resumeReads()
    }

    /**
     * Takes no more input and ends the connection: [notice] goes out behind the answers already queued, and
     * [close] once the commands already read are answered, or after [CLOSE_GRACE_MS] (checked each tick).
     */
    private fun endInput(
        notice: String,
        close: CloseWebSocketFrame,
    ) {
        if (outbound.closing || endingSince != IDLE) return close.release().let { }
        stopInput()
        endingSince = nowMs()
        endingClose = close
        outbound.offer(notice, notice.length)
    }

    /** Answers can trail their commands (an EVENT's OK waits on its write), so the close waits at least a tick. */
    private fun closeWhenAnswered() {
        val waited = nowMs() - endingSince
        val answered = inbox.answered && outbound.sent && waited >= ANSWER_SETTLE_MS
        if (answered || waited >= CLOSE_GRACE_MS) {
            endingClose?.let {
                endingClose = null
                sendClose(it)
            }
        }
    }

    private fun sendClose(close: CloseWebSocketFrame) {
        endingClose?.release()
        endingClose = null
        outbound.close(close)
    }

    /** What is queued, as far as the socket takes it, then the close: [from] is shutting down and waits for nothing. */
    fun goAway(from: NostrRelayServer) {
        if (relay !== from || outbound.closing) return
        outbound.drain()
        stopInput()
        sendClose(CloseWebSocketFrame(WebSocketCloseStatus.ENDPOINT_UNAVAILABLE, "relay shutting down"))
    }

    private fun end() {
        if (!ended.compareAndSet(false, true)) return
        loop.leave(this)
        outbound.end()
        pongs.end()
        inbox.end()
        endingClose?.release()
        endingClose = null
    }

    private fun nowMs() = System.nanoTime() / 1_000_000

    private companion object {
        const val IDLE = Long.MIN_VALUE
    }
}
