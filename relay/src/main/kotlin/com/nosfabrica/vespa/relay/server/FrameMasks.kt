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
import java.lang.invoke.MethodHandles
import java.lang.invoke.VarHandle
import java.nio.ByteOrder

/** Big-endian longs over a byte array, at any index: the JDK's own word access, whatever Netty's is. */
private val LONGS: VarHandle = MethodHandles.byteArrayViewVarHandle(LongArray::class.java, ByteOrder.BIG_ENDIAN)

/**
 * XORs whole 8-byte words of [array] (a buffer's backing array, from [base]) with [mask], from buffer index [from], a
 * multiple of 8 past the frame's first byte, while a whole word lies before [to]; returns where it stopped.
 */
internal fun unmaskWords(
    array: ByteArray,
    base: Int,
    from: Int,
    to: Int,
    mask: Int,
): Int {
    if (to - from < 8) return from
    if (mask == 0) return from + (to - from) / 8 * 8
    val wide = (mask.toLong() shl 32) or (mask.toLong() and 0xFFFFFFFFL)
    var i = base + from
    val end = base + to
    while (i + 8 <= end) {
        LONGS.set(array, i, LONGS.get(array, i) as Long xor wide)
        i += 8
    }
    return i - base
}

/** XORs [length] bytes of [array] from [from] with [mask], the first of them being byte [phase] of the payload mod 4. */
internal fun unmaskArray(
    array: ByteArray,
    from: Int,
    length: Int,
    mask: Int,
    phase: Int,
) {
    if (mask == 0) return
    val m = Integer.rotateLeft(mask, 8 * phase)
    val words = unmaskWords(array, 0, from, from + length, m)
    for (i in words until from + length) array[i] = (array[i].toInt() xor (m ushr (24 - 8 * ((i - from) and 3)))).toByte()
}

/** XORs [length] bytes of [buf] from [start] with [mask], the first of them being byte [offset] of the frame's payload mod 4. */
internal fun unmask(
    buf: ByteBuf,
    start: Int,
    length: Int,
    mask: Int,
    offset: Int,
) {
    if (mask == 0) return
    val m = Integer.rotateLeft(mask, 8 * offset)
    val wide = (m.toLong() shl 32) or (m.toLong() and 0xFFFFFFFFL)
    var i = start
    val end = start + length
    while (i + 8 <= end) {
        buf.setLong(i, buf.getLong(i) xor wide)
        i += 8
    }
    while (i < end) {
        buf.setByte(i, buf.getByte(i).toInt() xor (m ushr (24 - 8 * ((i - start) and 3))))
        i++
    }
}
