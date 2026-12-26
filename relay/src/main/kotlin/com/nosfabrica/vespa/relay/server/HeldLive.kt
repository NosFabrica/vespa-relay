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

import com.nosfabrica.vespa.eventstore.LiveGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.selects.select
import kotlin.coroutines.CoroutineContext

/**
 * Live events a subscription holds while its ranked read waits behind another search on the connection; past it the
 * REQ is CLOSED, never sent ungated. A read that does not queue holds what arrives in its brief setup, unbounded as before.
 */
internal const val MAX_HELD_LIVE = 1_000

/** A subscription that matched more live events than [MAX_HELD_LIVE] while its replay waited its turn. */
internal class HeldLiveOverflow :
    Exception(
        "more than $MAX_HELD_LIVE live events matched while this REQ waited for its turn to read; send it again",
    )

/**
 * A registered subscription's live listener. Events wait here until [open] has the gate, in
 * arrival order; after that each is sent, dropped, or judged by [coldChecks] in this
 * subscription's own scope, which [close] cancels.
 */
internal class HeldLive(
    private val ctx: RequestContext,
    private val onLive: LiveListener,
    private val coldChecks: ColdAuthorChecks,
) : LiveListener {
    private val lock = Any()
    private var waiting: ArrayList<Pair<Event, String>>? = ArrayList()
    private var checks: CoroutineScope? = null

    /** Completed when more than [MAX_HELD_LIVE] events arrived before [open] on a [bounded] read; nothing is held after it. */
    private val overflowed = CompletableDeferred<Unit>()

    /** Set by [endingOnOverflow] for a read that queues for its turn: only such a read is held to [MAX_HELD_LIVE]. */
    @Volatile
    private var bounded = false

    @Volatile
    private var admit: ((Event, String) -> Unit)? = null

    @Volatile
    private var closed = false

    override fun onLive(
        event: Event,
        body: String,
    ) {
        val decide =
            admit ?: synchronized(lock) {
                waiting?.let { held ->
                    if (!bounded || held.size < MAX_HELD_LIVE) {
                        held.add(event to body)
                    } else {
                        waiting = null
                        overflowed.complete(Unit)
                    }
                    return
                }
                admit
            } ?: return
        decide(event, body)
    }

    /**
     * Runs [replay], ended by [HeldLiveOverflow] if the bound is passed before [open]: a read that [queues] for
     * its turn could otherwise hold every live match until then. Only such a read is bounded and races, so the
     * rest pay nothing and are never closed for it.
     */
    suspend fun <T> endingOnOverflow(
        queues: Boolean,
        replay: suspend () -> T,
    ): T {
        if (!queues) return replay()
        bounded = true
        return coroutineScope {
            val work = async(start = CoroutineStart.UNDISPATCHED) { replay() }
            select {
                work.onAwait { it }
                overflowed.onAwait {
                    work.cancel()
                    throw HeldLiveOverflow()
                }
            }
        }
    }

    fun open(
        live: LiveGate?,
        context: CoroutineContext,
    ): Unit =
        synchronized(lock) {
            if (closed) return
            if (overflowed.isCompleted) throw HeldLiveOverflow()
            val decide = if (live == null) ::send else judge(live, CoroutineScope(context.minusKey(Job) + SupervisorJob()).also { checks = it })
            // Drained and switched under the lock, so a live event cannot overtake the ones held.
            waiting?.forEach { (event, body) -> decide(event, body) }
            waiting = null
            admit = decide
        }

    fun close() {
        val scope =
            synchronized(lock) {
                closed = true
                waiting = null
                checks
            }
        scope?.cancel()
    }

    private fun judge(
        live: LiveGate,
        scope: CoroutineScope,
    ): (Event, String) -> Unit =
        { event, body ->
            when (live.admitsNow(event)) {
                true -> send(event, body)
                false -> Unit
                null -> coldChecks.start(scope, event.pubKey, { live.admitsNow(event) }, { live.admits(event) }) { sendFromCheck(event, body) }
            }
        }

    private fun send(
        event: Event,
        body: String,
    ) {
        if (!closed) onLive.onLive(event, body)
    }

    /** A cold check answers on a coroutine, and the connection may take its live frames on its own thread. */
    private fun sendFromCheck(
        event: Event,
        body: String,
    ) {
        ctx.liveExecutor?.execute { send(event, body) } ?: send(event, body)
    }
}
