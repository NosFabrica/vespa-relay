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

import com.nosfabrica.vespa.eventstore.FilterLocality
import com.nosfabrica.vespa.eventstore.LensedEventStore
import com.nosfabrica.vespa.eventstore.StoreGateState
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.Volume
import com.nosfabrica.vespa.relay.pulse.VolumeCounter
import com.nosfabrica.vespa.relay.server.config.DEFAULT_REJECT_FUTURE_SECONDS
import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerBase
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.IngestQueue
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveEventStore
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.SessionBackend
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.IRelayPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.KindAllowDenyPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyStack
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PubkeyAllowDenyPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RejectFutureEventsPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.VerifyAuthOnlyPolicy
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import com.vitorpamplona.quartz.nip77Negentropy.NegentropySettings
import com.vitorpamplona.quartz.nip86RelayManagement.server.BanListPolicy
import com.vitorpamplona.quartz.nip86RelayManagement.server.BanStore
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlin.coroutines.CoroutineContext

/**
 * The Nostr relay: quartz's protocol engine ([RelayServerBase]) over the Vespa-backed store.
 * [limits] are enforced by the engine and render the NIP-11 `limitation` block. Publishes go to
 * [ingest] when given, else to a quartz [IngestQueue] built here. [close] shuts the connections and
 * that queue, never a given [ingest] or the store, which the composition root owns.
 */
class NostrRelayServer(
    private val store: IEventStore,
    private val relayUrl: NormalizedRelayUrl,
    // Asked per connection: the hidden service's address can appear after this server started.
    private val alsoServedAt: () -> Set<NormalizedRelayUrl> = { emptySet() },
    parentContext: CoroutineContext = SupervisorJob(),
    listener: RelayServerListener = RelayServerListener.None,
    limits: RelayLimits? = defaultRelayLimits(),
    negentropySettings: NegentropySettings = NegentropySettings.Default,
    // Shared with the NIP-86 admin endpoint; bans apply before ingest.
    banStore: BanStore? = null,
    // Empty allowlists are permissive; denylists always subtract.
    pubkeyAllow: Set<String> = emptySet(),
    pubkeyDeny: Set<String> = emptySet(),
    kindAllow: Set<Int> = emptySet(),
    kindDeny: Set<Int> = emptySet(),
    // How far ahead of the clock an event may be dated; 0 accepts any date.
    rejectFutureSeconds: Int = DEFAULT_REJECT_FUTURE_SECONDS,
    // False answers anonymous reads out of the whole corpus, see [LensRequiredPolicy].
    requireReadLens: Boolean = true,
    onObserver: ((String) -> Unit)? = null,
    // Fires once per successful NIP-42 AUTH with the connection's send.
    onAuthenticated: AuthNotifier? = null,
    private val servingPressure: ServingPressure? = null,
    // Ranked reads one connection may run at once; 0 turns the gate off.
    searchConcurrencyPerConnection: Int = SearchGate.DEFAULT_PERMITS,
    // Plain REQ replays the whole relay runs at once, and how many may wait; see ReplayGate.
    private val replays: ReplayGate = ReplayGate(ReplayGate.DEFAULT_PERMITS),
    // Published events one store write may take; see ingestBatchFromEnv.
    ingestBatch: Int = IngestQueue.DEFAULT_MAX_BATCH,
    ingest: EventIngest? = null,
    // The sync process's lane: what a connection signed in as this relay's own key publishes.
    private val mirrorLane: MirrorLane? = null,
    // The operator's bulk publishers' lane: what a connection signed in as a listed key publishes.
    private val publisherLane: PublisherLane? = null,
    // Publishes one connection may have unanswered on the clients' lane; see PublishSlots.
    private val publishSlots: PublishSlots = PublishSlots(),
    // RELAY_READ_ONLY: every EVENT refused, before any other policy reads it.
    readOnly: Boolean = false,
    // The store's gate, asked per command; null leaves refusing to the store.
    storeGate: (() -> StoreGateState)? = null,
    /** What the open NIP-77 sessions hold together, and their bound. */
    val negSessions: NegSessions = NegSessions.of(negentropySettings),
) : RelayServerBase(
        // Cheap rejections first; a policy an operator can turn off is installed only while it is on.
        policyBuilder = {
            PolicyStack(
                *listOfNotNull(
                    if (readOnly) ReadOnlyPolicy() else null,
                    EventRangePolicy(),
                    banStore?.let(::BanListPolicy),
                    if (pubkeyAllow.isNotEmpty() || pubkeyDeny.isNotEmpty()) PubkeyAllowDenyPolicy(pubkeyAllow, pubkeyDeny) else null,
                    // An AUTH event sent as an EVENT is ephemeral, and NIP-42 has no relay broadcast one: always denied.
                    KindAllowDenyPolicy(kindAllow, kindDeny + RelayAuthEvent.KIND),
                    if (rejectFutureSeconds > 0) RejectFutureEventsPolicy(rejectFutureSeconds) else null,
                    if (requireReadLens) LensRequiredPolicy() else null,
                    VerifyAuthOnlyPolicy,
                    MultiAddressAuthPolicy(relayUrl, alsoServedAt(), onAuthenticated),
                    // After every final refusal, before the lane tags: what it refuses may be sent again.
                    storeGate?.let(::StoreGatePolicy),
                    // After the lens and auth gates, so a refused read hears why before it hears "busy".
                    replays.policy(),
                    PartialNotice(),
                    ReadTimeLimit(),
                    // After what refuses: a tag must mean every other policy accepted the event.
                    mirrorLane?.policy(),
                    // A connection signed in as both keys writes on the mirror lane.
                    publisherLane?.policy(skip = mirrorLane?.let { it::carries }),
                    // After the tags it reads; it refuses nothing, so a tag still means accepted.
                    publishSlots.policy(skip = { event -> mirrorLane?.carries(event) == true || publisherLane?.carries(event) == true }),
                    // The very last: a NEG-OPEN it accepts is one quartz opens, and a message it reads is one quartz runs.
                    negSessions.policy(),
                ).toTypedArray<IRelayPolicy>(),
            )
        },
        parentContext = parentContext,
        negentropySettings = negentropySettings,
        listener = negSessions.watching(listener),
        limits = limits,
    ) {
    init {
        // Whoever installs a handler of its own wraps it in one of these. A read-only relay refuses every event itself.
        if (!readOnly) eventCommandHandler = ProtectedEventAnswer()
    }

    /** The queue this server built, and so the one it closes; null when the root handed it an [EventIngest]. */
    private val ownQueue =
        if (ingest != null) {
            null
        } else {
            IngestQueue(
                store = store,
                parentContext = parentContext,
                maxBatch = ingestBatch,
                capacity = ingestCapacity(ingestBatch),
                verify = { it.verify() },
            )
        }

    // Every lane behind one, so an id two of them accept together is fanned out once; only the clients' lane is held per connection.
    private val acceptedOnce =
        AcceptedOnce(
            listOfNotNull(publisherLane, mirrorLane).fold(publishSlots.over(ingest ?: ownQueue!!)) { rest, lane -> lane.over(rest) },
        )

    private val ingest: EventIngest = acceptedOnce

    private val searchGate = SearchGate(searchConcurrencyPerConnection)

    private val coldChecks = ColdAuthorChecks()

    private val servedCounter = VolumeCounter()

    override val backend: SessionBackend =
        ObserverBackend(liveEventStore(negSessions.pacing(store), this.ingest), onObserver, servingPressure, searchGate, (store as? LensedEventStore)?.let { it::liveGate }, coldChecks, replays, served = servedCounter)

    /** Stored events returned to REQs since boot. */
    val served: Volume get() = servedCounter.read()

    /** What lets the mirror, signed in as [relayPubkey], update or delete what this relay holds with a protected event; for whoever installs the command handler. */
    fun protectedUpdates(relayPubkey: HexKey) = ProtectedUpdates(relayPubkey, store, backend) { alsoServedAt() + relayUrl }

    /** Connections with a ranked read running or queued right now. */
    val searchLanesOpen: Int get() = searchGate.lanesOpen

    /** The relay-wide bound on plain replays, for its counters. */
    val replayGate: ReplayGate get() = replays

    /** The per-connection bound on publishes in flight, for its counters. */
    val publishGate: PublishSlots get() = publishSlots

    /** Live events the gate dropped since boot: their cold-author check failed, or got no read in time. */
    val liveGateFailed: Long get() = coldChecks.failures
    val liveGateShed: Long get() = coldChecks.shedding

    /** Acceptances of an id another in-flight submission had already won, answered as duplicates and not fanned out again. */
    val racedAccepts: Long get() = acceptedOnce.racedAccepts

    override fun close() {
        closeConnections()
        ownQueue?.close()
        scope.cancel()
    }
}

/**
 * Room for four batches before a publisher's submit suspends, and never less than quartz's own
 * queue, so the default batch keeps the default capacity.
 */
internal fun ingestCapacity(batch: Int): Int = (batch * 4).coerceAtLeast(IngestQueue.DEFAULT_CAPACITY)

/**
 * The relay's [LiveEventStore]: a cached NEG-OPEN snapshot survives every write and search the store
 * says cannot change its set ([FilterLocality]), for this store gates on what some writes feed.
 */
internal fun liveEventStore(
    store: IEventStore,
    ingest: EventIngest,
) = LiveEventStore(store, ingest, LiveEventStore.DEFAULT_MAX_HELD_BEFORE_EOSE, FilterLocality::writeIsFilterLocal, FilterLocality::searchIsFilterLocal)
