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
package com.nosfabrica.vespa.relay.mcp

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration

/** A bound on reads running at once: a slot is taken within a wait or not at all, and given back once. */
internal interface Permits {
    suspend fun take(wait: Duration): Boolean

    fun giveBack()
}

/** [Permits] over a semaphore of [n]. */
internal class SharedPermits(
    n: Int,
) : Permits {
    private val semaphore = Semaphore(n)

    val available: Int get() = semaphore.availablePermits

    override suspend fun take(wait: Duration): Boolean {
        // The flag, not the timeout's result: the timeout can land after acquire() returned, and the permit would leak.
        var acquired = false
        withTimeoutOrNull(wait) {
            semaphore.acquire()
            acquired = true
        }
        return acquired
    }

    override fun giveBack() = semaphore.release()
}

/** At most [perClient] slots per client key, refused at once past it; a key holding none is forgotten. */
internal class ClientPermits(
    private val perClient: Int,
) {
    private val held = HashMap<String, Int>()

    fun of(key: String): Permits =
        object : Permits {
            override suspend fun take(wait: Duration): Boolean =
                synchronized(held) {
                    val n = held[key] ?: 0
                    if (n >= perClient) return false
                    held[key] = n + 1
                    true
                }

            override fun giveBack() {
                synchronized(held) {
                    val n = (held[key] ?: 1) - 1
                    if (n <= 0) held.remove(key) else held[key] = n
                }
            }
        }

    /** Keys holding a slot now. */
    val clients: Int get() = synchronized(held) { held.size }
}

/**
 * The reads a call answered without that are still running on the engine. A slot is given back when they end, not when
 * the call answered, so the slots count the engine's work and not only the answers in flight.
 */
internal class Lingering(
    private val parent: Lingering?,
) : AbstractCoroutineContextElement(Lingering) {
    private val jobs = ConcurrentLinkedQueue<Job>()

    fun add(job: Job) {
        jobs += job
        parent?.add(job)
    }

    fun running(): List<Job> = jobs.filter { it.isActive }

    companion object Key : CoroutineContext.Key<Lingering>
}

/** Keeps every slot the calling read holds until [job], the engine work it left behind, ends. */
internal suspend fun lingerOn(job: Job) {
    currentCoroutineContext()[Lingering]?.add(job)
}

/**
 * [work]'s answer within [time], or null past it. The engine is still working then (or when the caller is cancelled), so
 * [work] runs on in [background] for at most [linger], and the caller's slots wait for it.
 */
internal suspend fun <T : Any> answerWithin(
    time: Duration,
    linger: Duration,
    background: CoroutineScope,
    work: suspend () -> T,
): T? {
    val asked = background.async { work() }

    fun runOn(): Job =
        background.launch {
            withTimeoutOrNull(linger) { asked.join() }
            asked.cancel()
        }
    val answer =
        try {
            withTimeoutOrNull(time) { asked.await() }
        } catch (e: CancellationException) {
            if (asked.isActive) lingerOn(runOn())
            throw e
        }
    if (answer == null) lingerOn(runOn())
    return answer
}

/**
 * Runs [block] holding one of [permits] taken within [wait], or returns null when none was. The permit goes back when
 * [block] returns and every read it left [lingerOn] has ended, which [background] waits for.
 */
internal suspend fun <T> Permits.holding(
    wait: Duration,
    background: CoroutineScope,
    block: suspend () -> T,
): T? {
    if (!take(wait)) return null
    val lingering = Lingering(currentCoroutineContext()[Lingering])
    try {
        return withContext(lingering) { block() }
    } finally {
        val left = lingering.running()
        if (left.isEmpty()) {
            giveBack()
        } else {
            background.launch {
                try {
                    left.joinAll()
                } finally {
                    giveBack()
                }
            }
        }
    }
}
