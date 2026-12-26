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
import io.netty.buffer.ByteBufAllocator
import io.netty.buffer.ByteBufUtil

/**
 * [text] as one server-to-client websocket text frame (RFC 6455 §5.2: final, unmasked) in a pooled buffer: the
 * header and the UTF-8 written once, with no frame object or encoder between it and the socket.
 */
internal fun encodeTextFrame(
    alloc: ByteBufAllocator,
    text: CharSequence,
): ByteBuf = encodeTextFrame(alloc, utf8(text))

/** A text frame of [bytes], already UTF-8. */
internal fun encodeTextFrame(
    alloc: ByteBufAllocator,
    bytes: ByteArray,
): ByteBuf {
    val frame = alloc.ioBuffer(frameHeaderSize(bytes.size) + bytes.size)
    writeFrameHeader(frame, bytes.size)
    frame.writeBytes(bytes)
    return frame
}

/**
 * [text] as UTF-8 in one pass, the JDK's: an all-ASCII string, which nearly every Nostr frame is, encodes as a
 * near-copy of its bytes. Netty's `utf8Bytes` + `writeUtf8` walked it twice a char at a time into the frame,
 * and under read load that walk was the relay's largest single method (5% of its CPU, JFR, 2026-11-25).
 * Measured on one core: a 600-byte EVENT frame 650 -> 220 ns, a 64 KB page 177 -> 12 us, a 600-byte
 * non-ASCII one 1.5 -> 1.1 us. The bytes are the same for every input, an unpaired surrogate included: both
 * write it as `?` (WebSocketProtocolTest). What it costs is one short-lived array per frame.
 */
internal fun utf8(text: CharSequence): ByteArray = text.toString().toByteArray(Charsets.UTF_8)

/**
 * A live frame appended to [out]: its header, [prefix], and a copy of [body], the event's shared bytes with the
 * closing `]`. One buffer whole, so a frame costs the socket one write, not a head and a body to track and release.
 * [deflated] when [body] is that compressed once for every socket ([encodeLiveFrameHead] says how the two join).
 */
internal fun appendLiveFrame(
    out: ByteBuf,
    prefix: String,
    body: ByteBuf,
    deflated: Boolean = false,
) {
    val prefixBytes = ByteBufUtil.utf8Bytes(prefix)
    val length = liveFrameLength(prefixBytes, body.readableBytes(), deflated)
    out.ensureWritable(frameHeaderSize(length) + length)
    writeLiveFrameHead(out, prefix, prefixBytes, length, deflated)
    out.writeBytes(body, body.readerIndex(), body.readableBytes())
}

/**
 * The header and [prefix] of a live frame whose body, `]` included, is [bodyBytes] long and written after it. A
 * [deflated] prefix rides uncompressed as a stored block, so the body after it can be deflated once per event.
 */
internal fun encodeLiveFrameHead(
    alloc: ByteBufAllocator,
    prefix: String,
    bodyBytes: Int,
    deflated: Boolean = false,
): ByteBuf {
    val prefixBytes = ByteBufUtil.utf8Bytes(prefix)
    val length = liveFrameLength(prefixBytes, bodyBytes, deflated)
    val head = alloc.ioBuffer(frameHeaderSize(length) + length - bodyBytes)
    writeLiveFrameHead(head, prefix, prefixBytes, length, deflated)
    return head
}

/** [appendLiveFrame] into a buffer of its own. */
internal fun encodeLiveFrame(
    alloc: ByteBufAllocator,
    prefix: String,
    body: ByteBuf,
    deflated: Boolean = false,
): ByteBuf = alloc.ioBuffer(prefix.length + body.readableBytes() + 16).also { appendLiveFrame(it, prefix, body, deflated) }

private fun liveFrameLength(
    prefixBytes: Int,
    bodyBytes: Int,
    deflated: Boolean,
): Int = prefixBytes + bodyBytes + if (deflated) STORED_BLOCK_HEADER else 0

private fun writeLiveFrameHead(
    frame: ByteBuf,
    prefix: String,
    prefixBytes: Int,
    length: Int,
    deflated: Boolean,
) {
    writeFrameHeader(frame, length, deflated)
    if (deflated) writeStoredBlockHeader(frame, prefixBytes)
    ByteBufUtil.writeUtf8(frame, prefix)
}

/** The longest header RFC 6455 §5.2 gives a server's frame: the 64-bit length form. */
internal const val MAX_FRAME_HEADER = 10

internal fun frameHeaderSize(length: Int): Int =
    when {
        length < 126 -> 2
        length <= 0xFFFF -> 4
        else -> 10
    }

private fun writeFrameHeader(
    frame: ByteBuf,
    length: Int,
    compressed: Boolean = false,
) {
    val at = frame.writerIndex()
    frame.ensureWritable(frameHeaderSize(length))
    frame.writerIndex(at + setFrameHeader(frame, at, length, compressed))
}

/** A final text frame's header at [at], RSV1 set when [compressed] (RFC 7692 §6); its size in bytes. */
internal fun setFrameHeader(
    frame: ByteBuf,
    at: Int,
    length: Int,
    compressed: Boolean,
): Int {
    frame.setByte(at, if (compressed) 0xC1 else 0x81)
    val size = frameHeaderSize(length)
    when (size) {
        2 -> {
            frame.setByte(at + 1, length)
        }

        4 -> {
            frame.setByte(at + 1, 126)
            frame.setShort(at + 2, length)
        }

        else -> {
            frame.setByte(at + 1, 127)
            frame.setLong(at + 2, length.toLong())
        }
    }
    return size
}
