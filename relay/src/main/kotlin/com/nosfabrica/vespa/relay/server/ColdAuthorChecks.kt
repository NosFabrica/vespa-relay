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

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration.Companion.milliseconds

/**
 * The store reads that judge a live event from an author the gate has not cached, bounded across the
 * relay. Fail closed: a check whose read fails, or that gets no read slot within [queueMillis], drops its event, counted.
 */
internal class ColdAuthorChecks(
    val max: Int = MAX_IN_FLIGHT,
    private val maxWaiting: Int = MAX_WAITING,
    private val queueMillis: Long = QUEUE_MS,
    private val everyMillis: Long = SAY_EVERY_MS,
    private val now: () -> Long = System::currentTimeMillis,
    private val log: (String) -> Unit = System.err::println,
) {
    private enum class Read { DONE, FAILED, SHED, ABANDONED }

    private val slots = Semaphore(max)
    private val checks = AtomicInteger()
    private val reads = ConcurrentHashMap<String, CompletableDeferred<Read>>()
    private val failed = AtomicLong()
    private val shed = AtomicLong()
    private val lastSaidAt = AtomicLong(Long.MIN_VALUE)

    /** Events dropped because their check failed, and because no read slot came free in time. */
    val failures: Long get() = failed.get()
    val shedding: Long get() = shed.get()

    /**
     * Judges one event by [author] in [scope] and calls [send] if admitted; returns at once. Checks on
     * one author wait on the read already in flight, then ask [known], which answers once the cache is warm.
     */
    fun start(
        scope: CoroutineScope,
        author: String,
        known: () -> Boolean?,
        admits: suspend () -> Boolean,
        send: () -> Unit,
    ) {
        if (checks.incrementAndGet() > maxWaiting) {
            checks.decrementAndGet()
            dropShed()
            return
        }
        // Counted down on completion, not in the body: a launch into a cancelled scope never runs its body.
        scope.launch { if (judge(author, known, admits)) send() }.invokeOnCompletion { checks.decrementAndGet() }
    }

    private suspend fun judge(
        author: String,
        known: () -> Boolean?,
        admits: suspend () -> Boolean,
    ): Boolean {
        val mine = CompletableDeferred<Read>()
        val ahead = reads.putIfAbsent(author, mine)
        if (ahead != null) {
            when (ahead.await()) {
                Read.FAILED -> return false.also { failed.incrementAndGet() }
                Read.SHED -> return false.also { dropShed() }
                Read.DONE, Read.ABANDONED -> known()?.let { return it }
            }
            // This subscription's rule reads a cell the read ahead did not warm: read it alongside.
        }
        val leads = ahead == null || reads.putIfAbsent(author, mine) == null
        var outcome = Read.ABANDONED
        try {
            if (!takeSlot()) {
                outcome = Read.SHED
                dropShed()
                return false
            }
            try {
                return admits().also { outcome = Read.DONE }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                outcome = Read.FAILED
                failed.incrementAndGet()
                say(e)
                return false
            } finally {
                slots.release()
            }
        } finally {
            if (leads) {
                reads.remove(author, mine)
                mine.complete(outcome)
            }
        }
    }

    /** A read slot within [queueMillis]. */
    private suspend fun takeSlot(): Boolean = slots.tryAcquire() || slots.acquireWithin(queueMillis.milliseconds)

    private fun dropShed() {
        shed.incrementAndGet()
        say(null)
    }

    private fun say(cause: Exception?) {
        val t = now()
        val last = lastSaidAt.get()
        if (last != Long.MIN_VALUE && t - last < everyMillis) return
        if (!lastSaidAt.compareAndSet(last, t)) return
        val why = cause?.let { " (last: ${it::class.simpleName}: ${it.message?.take(80)})" } ?: ""
        log(
            "live gate: ${failed.get()} cold-author check(s) failed$why, ${shed.get()} shed waiting on $max reads in flight" +
                " — those live events were not delivered",
        )
    }

    companion object {
        /** Store reads in flight for cold authors across every subscription. */
        const val MAX_IN_FLIGHT = 512

        /** Checks running or parked at once; one waiting on another's read holds no read slot. */
        const val MAX_WAITING = 16_384

        /** How long a check waits for a read slot before its event is dropped. */
        const val QUEUE_MS = 5_000L

        private const val SAY_EVERY_MS = 60_000L
    }
}
