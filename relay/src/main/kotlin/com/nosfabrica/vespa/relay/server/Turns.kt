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

import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.suspendCancellableCoroutine

/**
 * [permits] that connections take turns at: a freed one goes to the next connection waiting, and within a
 * connection to the reader that has waited longest. A connection that comes to wait joins behind the others.
 */
internal class Turns(
    permits: Int,
) {
    private var free = permits
    private val waiting = LinkedHashMap<Long, LinkedHashSet<CancellableContinuation<Unit>>>()

    val available: Int get() = synchronized(waiting) { free }

    /** Nobody waits while a permit is free, so taking one here passes nobody. */
    fun tryAcquire(): Boolean = synchronized(waiting) { (free > 0).also { if (it) free-- } }

    /** Waits for [connection]'s turn; a cancel leaves nothing held. */
    suspend fun acquire(connection: Long) {
        suspendCancellableCoroutine { reader ->
            val taken =
                synchronized(waiting) {
                    if (free > 0) {
                        free--
                        true
                    } else {
                        waiting.getOrPut(connection) { LinkedHashSet() }.add(reader)
                        false
                    }
                }
            if (taken) reader.resume(Unit) { _, _, _ -> release() } else reader.invokeOnCancellation { leave(connection, reader) }
        }
    }

    fun release() {
        val next = synchronized(waiting) { next().also { if (it == null) free++ } }
        // Cancelled after it was picked, the reader hands the permit on.
        next?.resume(Unit) { _, _, _ -> release() }
    }

    private fun next(): CancellableContinuation<Unit>? {
        val (connection, readers) = waiting.entries.firstOrNull() ?: return null
        waiting.remove(connection)
        val reader = readers.first()
        readers.remove(reader)
        if (readers.isNotEmpty()) waiting[connection] = readers
        return reader
    }

    private fun leave(
        connection: Long,
        reader: CancellableContinuation<Unit>,
    ) {
        synchronized(waiting) {
            val readers = waiting[connection] ?: return
            readers.remove(reader)
            if (readers.isEmpty()) waiting.remove(connection)
        }
    }
}
