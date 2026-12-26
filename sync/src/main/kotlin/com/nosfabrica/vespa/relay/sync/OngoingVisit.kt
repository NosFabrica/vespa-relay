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
package com.nosfabrica.vespa.relay.sync

import java.util.concurrent.atomic.AtomicLong

/** What a row is doing: the pool word the page groups by, and the sentence it prints. */
internal class Stage(
    /** One of the `POOL_` constants of [VisitPool], or null for a visit between jobs. */
    val pool: String?,
    val word: String,
) {
    /** This job, held up: the same pool, saying [word] instead. */
    fun waiting(word: String) = Stage(pool, word)

    companion object {
        /** The `doing` sentences. Each names what the visit is for and how, since neither implies the other. */
        val CLAIMING = Stage(null, "claiming the socket")
        val ASKING = Stage(null, "checking what this ask still owes")
        val CATCHING_UP = Stage(VisitPool.POOL_CATCHING_UP, "catching up (paging)")
        val REFETCHING = Stage(VisitPool.POOL_REFETCHING, "re-fetching the past (paging)")
        val NEGENTROPY = Stage(VisitPool.POOL_NEGENTROPY, "negentropy sync of the past")
        val RETRACTING = Stage(VisitPool.POOL_NEGENTROPY, "negentropy sync of the provider's own records")
        val FINISHING = Stage(null, "draining queued heals, then the tail")
        val TAILING = Stage(VisitPool.POOL_LIVE, "holding a live tail")

        /** What a job says while it is held up ([OngoingVisit.waiting]). */
        const val PAUSED = "paused: waiting for our ingest queue to drain"
        const val AWAITING_STORE = "walk read, waiting for the store's verdicts on its events"
    }
}

/** One visit in progress, for the in-flight list; tails are listed separately. */
internal class OngoingVisit(
    val startedMs: Long,
) {
    @Volatile var stage: Stage = Stage.CLAIMING

    /** The `created_at` second the walk or audit window has reached. */
    @Volatile var pagingUntil: Long? = null

    val events = AtomicLong()

    /** Any sign of life: an event, an answered ask, a negentropy frame, a window opening. */
    @Volatile var lastActivityMs: Long = startedMs

    /** Runs [block] with the row saying it is [word], then puts its stage back. */
    suspend fun <T> waiting(
        word: String,
        block: suspend () -> T,
    ): T {
        val before = stage
        stage = before.waiting(word)
        try {
            return block()
        } finally {
            stage = before
        }
    }
}
