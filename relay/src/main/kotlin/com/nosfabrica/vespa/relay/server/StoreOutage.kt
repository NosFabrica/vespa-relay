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

import java.io.IOException
import java.util.concurrent.atomic.AtomicLong

/**
 * Quartz answers a failed read with the exception's message, and a transport failure's names the store's address
 * (`Failed to connect to vespa/10.0.0.7:8080`). The client is told the store is out of reach, the log the rest,
 * at most once every [everyMillis]: an outage fails every read.
 */
internal class StoreOutage(
    private val everyMillis: Long = SAY_EVERY_MS,
    private val now: () -> Long = System::currentTimeMillis,
    private val log: (String) -> Unit = System.err::println,
) {
    private val lastSaidAt = AtomicLong(Long.MIN_VALUE)
    private val failed = AtomicLong()

    suspend fun <T> unnamed(read: suspend () -> T): T =
        try {
            read()
        } catch (e: IOException) {
            say(e)
            throw StoreUnreachable(e)
        }

    private fun say(cause: IOException) {
        val count = failed.incrementAndGet()
        val t = now()
        val last = lastSaidAt.get()
        if (last != Long.MIN_VALUE && t - last < everyMillis) return
        if (lastSaidAt.compareAndSet(last, t)) log("relay: the store did not answer, $count read(s) failed since boot (last: ${cause::class.simpleName}: ${cause.message})")
    }

    private companion object {
        const val SAY_EVERY_MS = 10_000L
    }
}

/** What the client of a read the store never answered is told. */
internal class StoreUnreachable(
    cause: IOException,
) : Exception("this relay cannot reach its store; try again shortly", cause)
