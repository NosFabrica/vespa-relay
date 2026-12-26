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

/**
 * The bytes of one connection's unfinished message, in a heap buffer sized by what has arrived, never by what a header
 * declares, and counted in the process's [budget] at its capacity. Reused message after message, on one event loop.
 */
internal class HeldMessage(
    /** The most a message is held to. */
    val atMost: Int,
    private val budget: ProcessBudget,
) {
    private var bytes: ByteBuf? = null

    /** What [bytes] counts for in [budget]: its capacity. */
    private var counted = 0

    /** Where the frame's bytes begin, and up to where they are unmasked: whole words as they come. */
    var frameStart = 0
        private set
    private var unmaskedTo = 0

    /** What [append] adds from here is a new frame's payload, under its own mask. */
    fun startFrame() {
        frameStart = bytes?.writerIndex() ?: 0
        unmaskedTo = frameStart
    }

    /**
     * Copies [n] bytes in still masked; every whole 8-byte word from the frame's start is unmasked now, the rest in
     * [endFrame]. [end] is the message's own end where known, else [atMost]. False if the budget refused the room.
     */
    fun append(
        alloc: ByteBufAllocator,
        from: ByteBuf,
        n: Int,
        mask: Int,
        end: Int,
    ): Boolean {
        if (n > 0 && !makeRoom(alloc, n, end)) return false
        val to = bytes ?: return true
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

    /** Adds the first [n] of [from], already plain. False if the budget refused the room. */
    fun append(
        alloc: ByteBufAllocator,
        from: ByteArray,
        n: Int,
    ): Boolean {
        if (!makeRoom(alloc, n, atMost)) return false
        bytes!!.writeBytes(from, 0, n)
        return true
    }

    /** Unmasks the bytes past the frame's last whole word, once it has all arrived. */
    fun endFrame(mask: Int) {
        val to = bytes ?: return
        val end = to.writerIndex()
        if (unmaskedTo < end) unmask(to, unmaskedTo, end - unmaskedTo, mask, (unmaskedTo - frameStart) and 3)
        unmaskedTo = end
    }

    /** What is held, now the caller's to release and no longer counted; null if nothing is. */
    fun take(): ByteBuf? {
        budget.add(-counted.toLong())
        counted = 0
        return bytes.also { bytes = null }
    }

    /**
     * Room for [n] bytes that have arrived, at most twice what is held and no more than [end]. Past
     * [INBOUND_SHARE_BYTES] it grows only while the [budget] has room.
     */
    private fun makeRoom(
        alloc: ByteBufAllocator,
        n: Int,
        end: Int,
    ): Boolean {
        val held = bytes
        val capacity = held?.capacity() ?: 0
        val needed = (held?.writerIndex() ?: 0) + n
        if (needed <= capacity) return true
        val next = maxOf(needed.toLong(), capacity * 2L).coerceAtMost(end.toLong()).toInt()
        if (next > INBOUND_SHARE_BYTES && budget.exhausted((next - counted).toLong())) return false
        // On the heap, so its string is decoded from the array itself, without the copy a direct buffer needs first.
        if (held == null) bytes = alloc.heapBuffer(next, atMost) else held.capacity(next)
        budget.add((next - counted).toLong())
        counted = next
        return true
    }
}
