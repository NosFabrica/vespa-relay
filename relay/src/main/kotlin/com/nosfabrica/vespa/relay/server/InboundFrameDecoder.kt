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
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame
import io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus
import java.nio.CharBuffer
import java.nio.charset.CodingErrorAction
import java.util.zip.DataFormatException
import java.util.zip.Inflater

/**
 * What the native transport reads of one message: a text message up to [streamPastBytes] is held and
 * handed on whole; past it, it streams through a [FrameIdScanner] and only its head is kept; past
 * [maxMessageBytes] the connection closes. [streamPastBytes] is null when the engine has no length limit.
 */
internal class InboundLimits(
    val maxMessageBytes: Long,
    val streamPastBytes: Long?,
    val headBytes: Int = HEAD_BYTES,
)

/** Kept of a streamed message: room for a frame's label and sub id, or an event's id read late. */
internal const val HEAD_BYTES = 65_536

/**
 * A text message too long for the engine, read without being held: [head] is what quartz needs to
 * refuse it by id, `["EVENT",{"id":…}]` when the scan found the id, else the message's first bytes.
 */
internal class OversizedMessage(
    val head: String,
)

/**
 * RFC 6455 frames in, whole messages out, replacing Netty's decoder and aggregator: each check and
 * close code is theirs, but a frame's payload is copied as it arrives into a buffer sized by what has arrived,
 * and a message past [InboundLimits.streamPastBytes] is scanned and dropped instead of held.
 * One per connection, on its event loop.
 */
internal class InboundFrameDecoder(
    private val limits: InboundLimits,
    // Set when permessage-deflate was agreed: RSV1 marks a compressed message on its first frame (RFC 7692 6.1).
    private val inflaters: InflaterPool? = null,
    /** Every connection's held input; see [makeRoom] for a message that finds it exhausted. */
    private val budget: ProcessBudget = ProcessBudget(Long.MAX_VALUE),
) : ChannelInboundHandlerAdapter() {
    private val compressed = inflaters != null

    /** Bytes inflated for the compressed message being read, or the last one. */
    var inflatedBytes = 0L
        private set

    /** Borrowed from [inflaters] while a compressed message is open, given back at its end. */
    private var inflater: Inflater? = null

    private val header = ByteArray(MAX_HEADER)
    private var headerLength = 0

    /** The length of the frame whose header is being read, once read; -1 before. */
    private var frameLength = -1L
    private var state = State.HEADER

    // The frame being read.
    private var fin = false
    private var opcode = 0
    private var mask = 0
    private var payloadRead = 0L
    private var payloadLength = 0L
    private var sink = Sink.SKIP
    private var control: ByteBuf? = null

    /** Where the frame's bytes begin in the held message, and up to where they are unmasked: whole words as they come. */
    private var frameStart = 0
    private var unmaskedTo = 0

    // The data message the frame belongs to.
    private var fragmented = false
    private var messageIsText = false
    private var messageCompressed = false
    private var frameRsv = 0
    private var messageBytes = 0L
    private var message: ByteBuf? = null
    private var scanner: FrameIdScanner? = null

    /** What [message] counts for in [budget]: its capacity. */
    private var counted = 0

    /** Since when the bytes of an unfinished message have been held, less any time reads were paused, or [IDLE]. */
    var holdingSince = IDLE
        private set

    /** When bytes last arrived, as `System.nanoTime()`. */
    var lastRead = System.nanoTime()
        private set

    /** Takes the time the relay's reads were paused, from [pausedAt] to now, off the held message's clock. */
    fun resumedAfter(pausedAt: Long) {
        if (holdingSince != IDLE) holdingSince += System.nanoTime() - maxOf(pausedAt, holdingSince)
    }

    /** Drops everything read from now on: the connection is closing. */
    fun discard() {
        state = State.DISCARD
        release()
    }

    override fun channelRead(
        ctx: ChannelHandlerContext,
        msg: Any,
    ) {
        if (msg !is ByteBuf) return ctx.fireChannelRead(msg).let { }
        lastRead = System.nanoTime()
        try {
            while (msg.isReadable) {
                when (state) {
                    State.HEADER -> readHeader(ctx, msg)
                    State.PAYLOAD -> readPayload(ctx, msg)
                    State.DISCARD -> msg.skipBytes(msg.readableBytes())
                }
            }
        } finally {
            msg.release()
        }
    }

    private fun readHeader(
        ctx: ChannelHandlerContext,
        buf: ByteBuf,
    ) {
        val before = headerLength
        val needed =
            when {
                headerLength < 2 -> 2
                frameLength < 0 -> 2 + lengthBytes()
                else -> 2 + lengthBytes() + 4
            }
        val take = minOf(needed - headerLength, buf.readableBytes())
        buf.readBytes(header, headerLength, take)
        headerLength += take
        if (before < 2 && headerLength == 2 && !checkFirstBytes(ctx)) return
        if (headerLength < 2) return
        // The length is judged as soon as it is read, before the mask, as in Netty's decoder.
        if (frameLength < 0) {
            if (headerLength < 2 + lengthBytes()) return
            frameLength = readLength(ctx) ?: return
        }
        if (headerLength < 2 + lengthBytes() + 4) return
        val m = 2 + lengthBytes()
        mask = (header[m].toInt() and 0xFF shl 24) or (header[m + 1].toInt() and 0xFF shl 16) or (header[m + 2].toInt() and 0xFF shl 8) or (header[m + 3].toInt() and 0xFF)
        val length = frameLength
        headerLength = 0
        frameLength = -1
        beginFrame(ctx, length)
    }

    /** The frame's payload length, or null after refusing it: not minimal, negative, or a message past the cap. */
    private fun readLength(ctx: ChannelHandlerContext): Long? {
        val length =
            when (val short = header[1].toInt() and 0x7F) {
                126 -> {
                    ((header[2].toInt() and 0xFF) shl 8 or (header[3].toInt() and 0xFF)).toLong().also {
                        if (it < 126) return violation(ctx, "invalid data frame length (not using minimal length encoding)").let { null }
                    }
                }

                127 -> {
                    var l = 0L
                    for (i in 2 until 10) l = (l shl 8) or (header[i].toLong() and 0xFF)
                    if (l < 0) return violation(ctx, "invalid data frame length (negative length)").let { null }
                    if (l < 65_536) return violation(ctx, "invalid data frame length (not using minimal length encoding)").let { null }
                    l
                }

                else -> {
                    short.toLong()
                }
            }
        val total = if (opcode == OPCODE_CONT) messageBytes + length else length
        if (opcode <= 7 && total > limits.maxMessageBytes) {
            return violation(ctx, "Max frame length of ${limits.maxMessageBytes} has been exceeded.", WebSocketCloseStatus.MESSAGE_TOO_BIG).let { null }
        }
        return length
    }

    /** The checks Netty's decoder makes once it has a frame's first two bytes, in its order and words. */
    private fun checkFirstBytes(ctx: ChannelHandlerContext): Boolean {
        val b0 = header[0].toInt()
        val b1 = header[1].toInt()
        fin = b0 and 0x80 != 0
        opcode = b0 and 0x0F
        val rsv = (b0 and 0x70) shr 4
        frameRsv = rsv
        val len7 = b1 and 0x7F
        val problem =
            when {
                rsv != 0 && !compressed -> "RSV != 0 and no extension negotiated, RSV:$rsv"
                rsv != 0 && (rsv != RSV1 || opcode !in 1..2) -> "RSV1 only on a message's first data frame, RSV:$rsv"
                b1 and 0x80 == 0 -> "received a frame that is not masked as expected"
                opcode > 7 && !fin -> "fragmented control frame"
                opcode > 7 && len7 > 125 -> "control frame with payload length > 125 octets"
                opcode > 7 && opcode != OPCODE_CLOSE && opcode != OPCODE_PING && opcode != OPCODE_PONG -> "control frame using reserved opcode $opcode"
                opcode == OPCODE_CLOSE && len7 == 1 -> "received close control frame with payload len 1"
                opcode in 3..7 -> "data frame using reserved opcode $opcode"
                opcode == OPCODE_CONT && !fragmented -> "received continuation data frame outside fragmented message"
                opcode in 1..2 && fragmented -> "received non-continuation data frame while inside fragmented message"
                else -> null
            }
        if (problem != null) violation(ctx, problem)
        return problem == null
    }

    private fun lengthBytes(): Int =
        when (header[1].toInt() and 0x7F) {
            126 -> 2
            127 -> 8
            else -> 0
        }

    private fun beginFrame(
        ctx: ChannelHandlerContext,
        length: Long,
    ) {
        payloadLength = length
        payloadRead = 0
        if (opcode > 7) {
            control = ctx.alloc().buffer(length.toInt())
            sink = Sink.CONTROL
        } else {
            if (opcode != OPCODE_CONT) startMessage(opcode == OPCODE_TEXT, frameRsv == RSV1)
            val total = messageBytes + length
            messageBytes = total
            fragmented = !fin
            sink =
                when {
                    !messageIsText -> Sink.SKIP
                    messageCompressed -> Sink.INFLATE
                    scanner != null -> Sink.SCAN
                    limits.streamPastBytes != null && total > limits.streamPastBytes -> startScanning()
                    else -> Sink.HOLD
                }
            frameStart = message?.writerIndex() ?: 0
            unmaskedTo = frameStart
        }
        state = State.PAYLOAD
        if (length == 0L) endFrame(ctx)
    }

    /** A binary message is read and dropped, as the relay has no use for one. */
    private fun startMessage(
        text: Boolean,
        deflated: Boolean,
    ) {
        messageBytes = 0
        messageIsText = text
        messageCompressed = deflated && text
        if (messageCompressed) {
            inflatedBytes = 0
            inflater = inflaters!!.borrow()
        }
        if (text) holdingSince = System.nanoTime()
    }

    /**
     * Room in the held message for [n] bytes that have arrived: at most twice what is held, never what a header only
     * declares, and no more than [end], the message's own end where known. Past [INBOUND_SHARE_BYTES] it grows only
     * while the process's [budget] has room; false once that refused it (1013), which closes the connection.
     */
    private fun makeRoom(
        ctx: ChannelHandlerContext,
        n: Int,
        end: Int = heldAtMost(),
    ): Boolean {
        val held = message
        val capacity = held?.capacity() ?: 0
        val needed = (held?.writerIndex() ?: 0) + n
        if (needed <= capacity) return true
        val next = maxOf(needed.toLong(), capacity * 2L).coerceAtMost(end.toLong()).toInt()
        if (next > INBOUND_SHARE_BYTES && budget.exhausted((next - counted).toLong())) {
            violation(ctx, "over the relay's inbound budget", WebSocketCloseStatus.TRY_AGAIN_LATER)
            return false
        }
        // On the heap, so its string is decoded from the array itself, without the copy a direct buffer needs first.
        if (held == null) message = ctx.alloc().heapBuffer(next, heldAtMost()) else held.capacity(next)
        budget.add((next - counted).toLong())
        counted = next
        return true
    }

    /** [message] is no longer this decoder's: handed on, or let go. */
    private fun uncount() {
        budget.add(-counted.toLong())
        counted = 0
    }

    /** From here the message is only scanned: what was held goes through the scanner and is let go. */
    private fun startScanning(): Sink {
        val s = FrameIdScanner(limits.headBytes)
        message?.let { held ->
            s.feed(held, held.readerIndex(), held.readableBytes(), 0, 0)
            held.release()
        }
        message = null
        uncount()
        scanner = s
        holdingSince = IDLE
        return Sink.SCAN
    }

    private fun readPayload(
        ctx: ChannelHandlerContext,
        buf: ByteBuf,
    ) {
        val n = minOf(payloadLength - payloadRead, buf.readableBytes().toLong()).toInt()
        val offset = (payloadRead and 3).toInt()
        when (sink) {
            Sink.CONTROL -> {
                control!!.writeBytes(buf, n)
            }

            Sink.HOLD -> {
                if (!holdBytes(ctx, buf, n)) return
            }

            Sink.SCAN -> {
                scanner!!.feed(buf, buf.readerIndex(), n, mask, offset)
                buf.skipBytes(n)
            }

            Sink.INFLATE -> {
                inflateFrom(ctx, buf, n, offset)
                buf.skipBytes(n)
                if (state == State.DISCARD) return
            }

            Sink.SKIP -> {
                buf.skipBytes(n)
            }
        }
        payloadRead += n
        if (payloadRead == payloadLength) endFrame(ctx)
    }

    /** Copied in still masked; every whole 8-byte word from the frame's start is unmasked now, the rest at its end. False if refused. */
    private fun holdBytes(
        ctx: ChannelHandlerContext,
        from: ByteBuf,
        n: Int,
    ): Boolean {
        // The last frame's end is the message's; with more to come, doubling keeps many small fragments cheap.
        if (n > 0 && !makeRoom(ctx, n, if (fin) frameStart + payloadLength.toInt() else heldAtMost())) return false
        val to = message ?: return true
        val at = to.writerIndex()
        if (!to.hasArray()) {
            to.writeBytes(from, n)
            unmask(to, at, n, mask, (at - frameStart) and 3)
            unmaskedTo = at + n
            return true
        }
        from.readBytes(to.array(), to.arrayOffset() + at, n)
        to.writerIndex(at + n)
        unmaskedTo = unmaskWords(to.array(), to.arrayOffset(), unmaskedTo, at + n, mask)
        return true
    }

    /** The bytes past the frame's last whole word, once it has all arrived. */
    private fun finishUnmask() {
        val to = message ?: return
        val end = to.writerIndex()
        if (unmaskedTo < end) unmask(to, unmaskedTo, end - unmaskedTo, mask, (unmaskedTo - frameStart) and 3)
        unmaskedTo = end
    }

    private fun heldAtMost(): Int = (limits.streamPastBytes ?: limits.maxMessageBytes).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()

    /** [n] compressed bytes of [buf], unmasked a slice at a time into the loop's scratch, through the message's inflater. */
    private fun inflateFrom(
        ctx: ChannelHandlerContext,
        buf: ByteBuf,
        n: Int,
        offset: Int,
    ) {
        val input = inflaters!!.input
        var k = 0
        while (k < n && state != State.DISCARD) {
            val c = minOf(input.size, n - k)
            buf.getBytes(buf.readerIndex() + k, input, 0, c)
            unmaskArray(input, 0, c, mask, (offset + k) and 3)
            inflate(ctx, input, 0, c)
            k += c
        }
    }

    /**
     * Inflates [length] bytes of [input] to the end, each slice of output held, scanned or refused as it comes: the
     * message is judged by its inflated size, and inflating stops once that passes the cap.
     */
    private fun inflate(
        ctx: ChannelHandlerContext,
        input: ByteArray,
        from: Int,
        length: Int,
    ) {
        val inflater = inflater ?: return
        val output = inflaters!!.output
        inflater.setInput(input, from, length)
        try {
            while (true) {
                val n = inflater.inflate(output)
                if (n > 0 && !takeInflated(ctx, output, n)) return
                // Output that did not fill the scratch and an inflater wanting input: nothing more to inflate yet.
                if (n < output.size && inflater.needsInput()) return
                if (n == 0) {
                    if (inflater.needsDictionary()) return violation(ctx, "malformed compressed frame", WebSocketCloseStatus.INVALID_PAYLOAD_DATA)
                    if (inflater.needsInput() || inflater.finished()) return
                }
            }
        } catch (_: DataFormatException) {
            violation(ctx, "malformed compressed frame", WebSocketCloseStatus.INVALID_PAYLOAD_DATA)
        }
    }

    /** False once the message is refused: inflated past the cap, or past what the process may hold. */
    private fun takeInflated(
        ctx: ChannelHandlerContext,
        bytes: ByteArray,
        n: Int,
    ): Boolean {
        inflatedBytes += n
        if (inflatedBytes > limits.maxMessageBytes) {
            violation(ctx, "message inflates past ${limits.maxMessageBytes} bytes", WebSocketCloseStatus.MESSAGE_TOO_BIG)
            return false
        }
        val past = limits.streamPastBytes
        if (scanner == null && past != null && inflatedBytes > past) startScanning()
        val scanning = scanner
        if (scanning != null) {
            scanning.feed(bytes, 0, n)
        } else {
            if (!makeRoom(ctx, n)) return false
            message!!.writeBytes(bytes, 0, n)
        }
        return true
    }

    private fun giveBackInflater() {
        inflater?.let { inflaters?.giveBack(it) }
        inflater = null
    }

    private fun endFrame(ctx: ChannelHandlerContext) {
        state = State.HEADER
        if (sink == Sink.CONTROL) return endControlFrame(ctx)
        if (sink == Sink.HOLD) finishUnmask()
        if (!fin) return
        if (messageCompressed) {
            // The four bytes a sender leaves off each message's sync flush (RFC 7692 7.2.2).
            inflate(ctx, SYNC_FLUSH_TAIL, 0, SYNC_FLUSH_TAIL.size)
            if (state == State.DISCARD) return
            giveBackInflater()
        }
        val held = message
        val scanned = scanner
        message = null
        scanner = null
        holdingSince = IDLE
        messageBytes = 0
        uncount()
        if (held != null) ctx.fireChannelRead(TextWebSocketFrame(held))
        if (scanned != null) ctx.fireChannelRead(OversizedMessage(scanned.head()))
        // An empty message is still a message.
        if (held == null && scanned == null && messageIsText) ctx.fireChannelRead(TextWebSocketFrame(Unpooled.EMPTY_BUFFER))
    }

    private fun endControlFrame(ctx: ChannelHandlerContext) {
        val body = control!!
        control = null
        unmask(body, body.readerIndex(), body.readableBytes(), mask, 0)
        when (opcode) {
            OPCODE_PING -> {
                ctx.fireChannelRead(PingWebSocketFrame(body))
            }

            OPCODE_PONG -> {
                ctx.fireChannelRead(PongWebSocketFrame(body))
            }

            else -> {
                closeBodyProblem(body)?.let { (status, reason) ->
                    body.release()
                    return violation(ctx, reason, status)
                }
                // Nothing after a close is read, as in Netty's decoder.
                discard()
                ctx.fireChannelRead(CloseWebSocketFrame(true, 0, body))
            }
        }
    }

    /** Netty's checks on a close frame's body: a valid status code, and a reason in UTF-8. */
    private fun closeBodyProblem(body: ByteBuf): Pair<WebSocketCloseStatus, String>? {
        if (!body.isReadable) return null
        val code = body.getShort(body.readerIndex()).toInt()
        if (!WebSocketCloseStatus.isValidStatusCode(code)) return WebSocketCloseStatus.PROTOCOL_ERROR to "Invalid close frame getStatus code: $code"
        if (body.readableBytes() > 2) {
            // Not the end of input: like Netty's check, a reason cut inside a character passes, a wrong byte does not.
            val reason = body.nioBuffer(body.readerIndex() + 2, body.readableBytes() - 2)
            val result =
                Charsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(reason, CharBuffer.allocate(reason.remaining()), false)
            if (result.isError) return WebSocketCloseStatus.INVALID_PAYLOAD_DATA to "bytes are not UTF-8"
        }
        return null
    }

    private fun violation(
        ctx: ChannelHandlerContext,
        reason: String,
        status: WebSocketCloseStatus = WebSocketCloseStatus.PROTOCOL_ERROR,
    ) {
        discard()
        ctx.fireExceptionCaught(CorruptedWebSocketFrameException(status, reason))
    }

    private fun release() {
        giveBackInflater()
        message?.release()
        message = null
        uncount()
        control?.release()
        control = null
        scanner = null
        holdingSince = IDLE
    }

    override fun handlerRemoved(ctx: ChannelHandlerContext) = release()

    override fun channelInactive(ctx: ChannelHandlerContext) {
        release()
        ctx.fireChannelInactive()
    }

    private enum class State { HEADER, PAYLOAD, DISCARD }

    /** Where a frame's payload goes: a control frame's body, the held message, the scanner, the inflater, or nowhere. */
    private enum class Sink { CONTROL, HOLD, SCAN, INFLATE, SKIP }

    companion object {
        const val IDLE = Long.MIN_VALUE
        private const val RSV1 = 0x4

        /** The four bytes each message's sync flush ends with, which its sender leaves off. */
        private val SYNC_FLUSH_TAIL = byteArrayOf(0, 0, -1, -1)
        private const val MAX_HEADER = 14
        private const val OPCODE_CONT = 0x0
        private const val OPCODE_TEXT = 0x1
        private const val OPCODE_CLOSE = 0x8
        private const val OPCODE_PING = 0x9
        private const val OPCODE_PONG = 0xA
    }
}
