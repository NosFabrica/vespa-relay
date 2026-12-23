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
package com.nosfabrica.vespa.relay.blocked

/** A set of ids by their first eight bytes, unboxed: 8 to 16 bytes of table per id. Not thread-safe. */
internal class IdPrefixes {
    private var table = LongArray(INITIAL_SLOTS)

    /** Zero marks an empty slot, so the zero prefix is kept beside the table. */
    private var hasZero = false

    var size = 0
        private set

    operator fun contains(prefix: Long): Boolean = if (prefix == 0L) hasZero else table[slotOf(prefix, table)] == prefix

    fun add(prefix: Long) {
        if (prefix in this) return
        size++
        if (prefix == 0L) {
            hasZero = true
            return
        }
        if (size * 2 > table.size) {
            val grown = LongArray(table.size * 2)
            for (p in table) if (p != 0L) grown[slotOf(p, grown)] = p
            table = grown
        }
        table[slotOf(prefix, table)] = prefix
    }

    /** Where [prefix] is, or the empty slot it would take. */
    private fun slotOf(
        prefix: Long,
        slots: LongArray,
    ): Int {
        // Spread first: a mined id's leading bytes are zeros.
        var at = ((prefix * SPREAD) ushr 32).toInt() and (slots.size - 1)
        while (slots[at] != 0L && slots[at] != prefix) at = (at + 1) and (slots.size - 1)
        return at
    }

    private companion object {
        const val INITIAL_SLOTS = 64
        const val SPREAD = -7046029254386353131L
    }
}
