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

import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.LiveGate
import com.nosfabrica.vespa.eventstore.PartialServed
import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.ReadShape
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.CountResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveEventStore
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveSubscription
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveSubscriptionBackend
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip01Core.store.StoreQueryContext
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withContext
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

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
 * The session-facing wrapper over [LiveEventStore]. A REQ goes through [openSubscription],
 * a reconcile through the caller's [sealedNegentropyStorage]: a read path left to the interface's default
 * would not be gated. An authenticated read runs in a [StoreQueryContext] carrying the caller's pubkey.
 */
internal class ObserverBackend(
    private val inner: LiveEventStore,
    private val onObserver: ((String) -> Unit)? = null,
    /**
     * Sampled from the start of a read to its EOSE: a REQ parks until the client closes it, so
     * timing the whole call would record subscription lifetimes as read latency.
     */
    private val pressure: ServingPressure? = null,
    /** Taken inside the timed span: a read queued behind a previous search took that long for the client. */
    private val gate: SearchGate = SearchGate(0),
    /**
     * The store's observer gate for LIVE events (see [LiveGate]); null for a store that has none.
     * The stored replay is gated in the engine; events arriving after EOSE are matched in memory
     * by quartz and would otherwise stream a below-floor author the replay just dropped.
     */
    private val liveGates: (suspend (List<Filter>) -> LiveGate?)? = null,
    /** Shared by every subscription, so a burst of cold authors costs a bounded number of store reads. */
    private val coldChecks: ColdAuthorChecks = ColdAuthorChecks(),
    /** Taken inside the connection's search lane, so a reader waiting on its own lane holds no relay-wide permit. */
    private val replays: ReplayGate = ReplayGate(0),
) : LiveSubscriptionBackend {
    /** Quartz's REQ path: [inner]'s registration, its replay and its live events both held to the gates. */
    override fun openSubscription(
        ctx: RequestContext,
        filters: List<Filter>,
        onLive: LiveListener,
    ): LiveSubscription {
        val held = HeldLive(ctx, onLive)
        return GatedSubscription(ctx, filters, held, inner.openSubscription(ctx, filters, held))
    }

    private inner class GatedSubscription(
        private val ctx: RequestContext,
        private val filters: List<Filter>,
        private val live: HeldLive,
        private val registered: LiveSubscription,
    ) : LiveSubscription {
        override suspend fun replayRaw(
            onEachStored: (RawEvent) -> Unit,
            onEose: () -> Unit,
        ) = replayGated(onEose) { eose -> registered.replayRaw(onEachStored, eose) }

        override suspend fun replay(
            onEach: (Event) -> Unit,
            onEose: () -> Unit,
        ) = replayGated(onEose) { eose -> registered.replay(onEach, eose) }

        /**
         * The gate is read before the stored rows, in the connection's context, so it reads that observer's. A replay
         * that waits for a permit, on its lane or relay-wide, holds its live events to [MAX_HELD_LIVE] meanwhile.
         */
        private suspend fun replayGated(
            onEose: () -> Unit,
            block: suspend (eose: () -> Unit) -> Unit,
        ) = ranked(ctx) {
            timedEose(onEose) { onReplayed ->
                val held = replays.tryEnter(filters)
                try {
                    live.endingOnOverflow(queues = gate.gates(filters) || (held == null && replays.gates(filters))) {
                        gate.through(ctx, filters, onReplayed) { eose ->
                            replays.through(filters, held, eose) { admitted ->
                                live.open(liveGates?.invoke(filters), currentCoroutineContext())
                                partial(ctx, admitted) { told -> block(told) }
                            }
                        }
                    }
                } finally {
                    held?.release()
                }
            }
        }

        override fun cancel() {
            registered.cancel()
            live.close()
        }
    }

    /**
     * A registered subscription's live listener. Events wait here until [open] has the gate, in
     * arrival order; after that each is sent, dropped, or judged by [coldChecks] in this
     * subscription's own scope, which [close] cancels.
     */
    private inner class HeldLive(
        private val ctx: RequestContext,
        private val onLive: LiveListener,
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

    /** Unreached: quartz serves every REQ of a [LiveSubscriptionBackend] through [openSubscription], which holds the gates. */
    override suspend fun query(
        ctx: RequestContext,
        filters: List<Filter>,
        onEach: (Event) -> Unit,
        onEose: () -> Unit,
    ): Unit = error("a REQ is served by openSubscription; this path is not gated")

    override suspend fun count(
        ctx: RequestContext,
        filters: List<Filter>,
    ): Int = ranked(ctx) { timed { gate.throughPrompt(ctx, filters) { inner.count(ctx, filters) } } }

    override suspend fun countResult(
        ctx: RequestContext,
        filters: List<Filter>,
    ): CountResult = ranked(ctx) { timed { gate.throughPrompt(ctx, filters) { inner.countResult(ctx, filters) } } }

    override suspend fun submit(
        event: Event,
        onComplete: (IEventStore.InsertOutcome) -> Unit,
    ) = inner.submit(event, onComplete)

    override suspend fun snapshotIdsForNegentropy(
        filters: List<Filter>,
        maxEntries: Int?,
    ): List<IdAndTime> = inner.snapshotIdsForNegentropy(filters, maxEntries)

    override suspend fun sealedNegentropyStorage(
        filters: List<Filter>,
        maxEntries: Int,
    ): IStorage? = inner.sealedNegentropyStorage(filters, maxEntries)

    /**
     * The NEG-OPEN path: the snapshot is taken as the caller, so a reconcile answers the set its REQ
     * serves; filters whose set is every caller's, by the store's [ReadShape], share one snapshot, the
     * one quartz caches for all.
     */
    override suspend fun sealedNegentropyStorage(
        ctx: RequestContext,
        filters: List<Filter>,
        maxEntries: Int,
    ): IStorage? =
        if (filters.all { ReadShape.of(it).answersEveryConnectionAlike }) {
            inner.sealedNegentropyStorage(filters, maxEntries)
        } else {
            ranked(ctx) { inner.sealedNegentropyStorage(ctx, filters, maxEntries) }
        }

    private suspend fun <T> ranked(
        ctx: RequestContext,
        block: suspend () -> T,
    ): T {
        val observer = ctx.authenticatedUsers.firstOrNull()
        observer?.let { onObserver?.invoke(it) }
        val asked: CoroutineContext = observer?.let { StoreQueryContext(setOf(it)) } ?: EmptyCoroutineContext
        val bounded = ReadTimeLimit.of(ctx.policy)?.limit?.let { asked + ReadDeadline(it) } ?: asked
        if (bounded === EmptyCoroutineContext) return block()
        return withContext(bounded) { block() }
    }

    /**
     * Runs the store call that replays a REQ's stored rows, and nothing else, under [AcceptPartial]:
     * served from the reachable corpus while a Vespa node is down, and said so before its [eose].
     */
    private suspend fun <T> partial(
        ctx: RequestContext,
        eose: () -> Unit,
        block: suspend (eose: () -> Unit) -> T,
    ): T {
        val report = PartialServed()
        val told = {
            if (report.served) PartialNotice.of(ctx.policy)?.tell()
            eose()
        }
        return withContext(AcceptPartial + report) { block(told) }
    }

    /** Runs [block] with an EOSE that records the replay span; a read that ends before its EOSE records nothing. */
    private suspend fun <T> timedEose(
        onEose: () -> Unit,
        block: suspend (eose: () -> Unit) -> T,
    ): T {
        val read = pressure?.begin() ?: return block(onEose)
        try {
            return block {
                read.finish()
                onEose()
            }
        } finally {
            // A no-op after the EOSE; otherwise the read leaves the in-flight count unsampled.
            read.abandon()
        }
    }

    private suspend fun <T> timed(block: suspend () -> T): T {
        val read = pressure?.begin() ?: return block()
        try {
            return block()
        } finally {
            read.finish()
        }
    }
}
