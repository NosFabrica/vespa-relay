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

import com.nosfabrica.vespa.eventstore.AbandonedReads
import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.LiveGate
import com.nosfabrica.vespa.eventstore.PartialServed
import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.ReadShape
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.VolumeCounter
import com.nosfabrica.vespa.relay.util.jsonBytes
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
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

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
    private val outage: StoreOutage = StoreOutage(),
    /** The stored events REQs were answered with. */
    private val served: VolumeCounter = VolumeCounter(),
) : LiveSubscriptionBackend {
    /** Quartz's REQ path: [inner]'s registration, its replay and its live events both held to the gates. */
    override fun openSubscription(
        ctx: RequestContext,
        filters: List<Filter>,
        onLive: LiveListener,
    ): LiveSubscription {
        val held = HeldLive(ctx, onLive, coldChecks)
        // Kept while the subscription is open, unlike a COUNT's or a NEG-OPEN's.
        val kept = filters.map { it.sharingStrings() }
        return GatedSubscription(ctx, kept, held, inner.openSubscription(ctx, kept, held))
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
        ) = replayGated(onEose) { eose ->
            registered.replayRaw({
                served.add(it.jsonBytes())
                onEachStored(it)
            }, eose)
        }

        override suspend fun replay(
            onEach: (Event) -> Unit,
            onEose: () -> Unit,
        ) = replayGated(onEose) { eose ->
            registered.replay({
                served.add(it.jsonBytes())
                onEach(it)
            }, eose)
        }

        /**
         * The gate is read before the stored rows, in the connection's context, so it reads that observer's. A replay
         * that waits for a permit, on its lane or relay-wide, holds its live events to [MAX_HELD_LIVE] meanwhile.
         */
        private suspend fun replayGated(
            onEose: () -> Unit,
            block: suspend (eose: () -> Unit) -> Unit,
        ) = ranked(ctx) {
            val read = pressure?.begin()
            val need = replays.needOf(filters)
            var permit = replays.tryEnter(need)
            var lane: SearchGate.Permit? = null
            val abandoned = AbandonedReads()
            try {
                live.endingOnOverflow(queues = gate.gates(filters) || (permit == null && need != null)) {
                    lane = gate.enter(ctx, filters)
                    if (permit == null) permit = need?.let { replays.enter(ctx.connectionId, it) }
                    // The live events outlast this replay, so their checks do not run under [abandoned].
                    val asked = currentCoroutineContext()
                    // Everything the read holds is given back at its EOSE, before the client hears it.
                    val eose = {
                        permit?.release()
                        lane?.release()
                        read?.finish()
                        onEose()
                    }
                    withContext(abandoned) {
                        live.open(liveGates?.invoke(filters), asked)
                        partial(ctx, eose, block)
                    }
                }
            } finally {
                // The engine may still be working for a client that left. Its permit waits for that; its lane does not.
                permit?.let { abandoned.whenSettled(it::release) }
                lane?.release()
                // A no-op after the EOSE; a read that ended before it leaves the in-flight count unsampled.
                read?.abandon()
            }
        }

        override fun cancel() {
            registered.cancel()
            live.close()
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
    ): Int = ranked(ctx) { timed { gate.throughPrompt(ctx, filters) { replays.throughCount(ctx.connectionId, filters) { inner.count(ctx, filters) } } } }

    override suspend fun countResult(
        ctx: RequestContext,
        filters: List<Filter>,
    ): CountResult = ranked(ctx) { timed { gate.throughPrompt(ctx, filters) { replays.throughCount(ctx.connectionId, filters) { inner.countResult(ctx, filters) } } } }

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
     * one quartz caches for all. One the open sessions' budget has no room for is refused, and only so many are built at once ([NegSessions.pacing]).
     */
    override suspend fun sealedNegentropyStorage(
        ctx: RequestContext,
        filters: List<Filter>,
        maxEntries: Int,
    ): IStorage? {
        val sessions = NegSessions.of(ctx.policy) ?: return snapshot(ctx, filters, maxEntries)
        var snapshot: IStorage? = null
        try {
            snapshot = withContext(NegSessions.Asker(ctx.connectionId)) { snapshot(ctx, filters, maxEntries) }
        } finally {
            if (snapshot == null) sessions.unbuilt(filters.single())
        }
        // The session's from here: nothing between this and quartz storing it may fail.
        return snapshot?.also { check(sessions.hold(filters.single(), it)) { NegSessions.OVER_BUDGET } }
    }

    private suspend fun snapshot(
        ctx: RequestContext,
        filters: List<Filter>,
        maxEntries: Int,
    ): IStorage? =
        if (filters.all { ReadShape.of(it).answersEveryConnectionAlike }) {
            outage.unnamed { inner.sealedNegentropyStorage(filters, maxEntries) }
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
        return outage.unnamed { if (bounded === EmptyCoroutineContext) block() else withContext(bounded) { block() } }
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

    private suspend fun <T> timed(block: suspend () -> T): T {
        val read = pressure?.begin() ?: return block()
        try {
            return block()
        } finally {
            read.finish()
        }
    }
}
