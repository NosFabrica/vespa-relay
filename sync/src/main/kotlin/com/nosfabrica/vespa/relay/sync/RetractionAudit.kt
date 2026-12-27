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

import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.peers.probeIdleMs
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.DONE_REASON_EOSE
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyIdDiff
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.fetchAllWithHooks
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.negentropyReconcileIds
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/** The two reads the retraction audit makes of a relay, and the seam its tests stand in for. */
internal interface RetractionReads {
    /** The id diff of [filter] against [local]; throws [NegentropySyncException] when no reconcile completed. */
    suspend fun reconcileIds(
        url: NormalizedRelayUrl,
        filter: Filter,
        local: List<IdAndTime>,
    ): NegentropyIdDiff

    /** Delivers what [url] serves of [ids]. True only when the relay ended the answer with an EOSE. */
    suspend fun fetchIds(
        url: NormalizedRelayUrl,
        ids: List<String>,
        onEvent: suspend (Event) -> Unit,
    ): Boolean
}

/** Quartz, given up on a relay that repeats itself: a by-id answer reports how it ended, so a stall never reads as an empty answer. */
internal class ClientRetractionReads(
    private val client: NostrClient,
    private val waivers: LensWaivers = LensWaivers.none(),
    private val tor: TorTransport? = null,
    /** How long a by-id answer may bring nothing it was asked for before it is given up. */
    private val quietMs: Long = LEG_QUIET_GIVE_UP_MS,
) : RetractionReads {
    override suspend fun reconcileIds(
        url: NormalizedRelayUrl,
        filter: Filter,
        local: List<IdAndTime>,
    ): NegentropyIdDiff =
        waivers.onWire(url, filter).let { wire ->
            client.boundedNegentropy(url, wire) { client.negentropyReconcileIds(url, wire, local, idleTimeoutMs = probeIdleMs(url, tor, NEG_IDLE_MS)) }
        }

    override suspend fun fetchIds(
        url: NormalizedRelayUrl,
        ids: List<String>,
        onEvent: suspend (Event) -> Unit,
    ): Boolean {
        val awaited = ConcurrentHashMap.newKeySet<String>().apply { addAll(ids) }
        val hook = ClosableHook()
        val answered =
            client.unlessStuck(url, quietMs = quietMs, onStuck = { false }) {
                val result =
                    client.fetchAllWithHooks(filters = mapOf(url to listOf(waivers.onWire(url, Filter(ids = ids)))), idleTimeoutMs = probeIdleMs(url, tor, NEG_IDLE_MS)) { relay, event ->
                        if (relay == url && awaited.remove(event.id)) hook.run { onEvent(event) }
                        // Handed on above; true would have quartz keep every event in a result list no one reads.
                        false
                    }
                result.doneReasons[url] == DONE_REASON_EOSE && url !in result.stalled && url !in result.dead
            }
        hook.close()
        return answered
    }
}

/**
 * The `deleteMissing` comparison, run in a retracting ask's audit slot: download what the
 * upstream has and we lack, delete what we hold and it no longer serves. The catch-up has
 * already paged the ask, so a failed reconcile decides nothing.
 */
internal class RetractionAudit(
    private val reads: RetractionReads,
    private val store: IEventStore,
    private val bands: SyncBands,
    private val ingest: IngestPipeline,
    private val refusedIds: RefusedIds,
    /** Where the deletes go: the store, or the serving relay as signed `MirrorDelete` requests. */
    private val writer: StoreWriter = StoreWriter.local(store),
    /** Whose ids are not worth fetching. The comparison never reads it: what it holds is not ours. */
    private val blockedIds: BlockedLedger? = null,
) {
    /** Holds back deletes on an answer that shrank too far to believe. */
    private val shrink = ShrinkGuard()

    /** Records dropped because their owning upstream stopped serving them. */
    val deleted = AtomicLong()

    /** Audits whose deletes were held back because the peer's answer shrank too far to believe. */
    val withheld = AtomicLong()

    /** Forgets the shrink baselines of (stream, relay) units not [wanted]. */
    fun retain(wanted: (String, NormalizedRelayUrl) -> Boolean) = shrink.retain { wanted(it.stream, it.url) }

    /**
     * The ask's owned-kind projection, the one filter the audit clock, the reconcile and the
     * deletes all run on. Null when the ask carries no owned kind.
     */
    internal fun ownedAskOf(
        stream: SyncStream,
        ask: Filter,
    ): Filter? {
        val ownedKinds = ask.kinds.orEmpty().filter { it in stream.ownedKinds }
        if (ownedKinds.isEmpty()) return null
        return ask.copy(kinds = ownedKinds)
    }

    /**
     * When this ask's comparison next comes due, read-only. An ask with no owned kind is
     * [AuditClock.NOT_SCHEDULED], not due.
     */
    fun auditClock(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        ask: Filter,
        negentropySyncThePastSeconds: Long,
    ): AuditClock {
        val ownedAsk = ownedAskOf(stream, ask) ?: return AuditClock.NOT_SCHEDULED
        return AuditClock.of(bands.asks.auditDueAt(stream.name, url, ownedAsk, negentropySyncThePastSeconds))
    }

    /** [AskLedger.claimAudit] on the owned ask. True commits the caller to running the reconcile. */
    fun claimAudit(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        ask: Filter,
        negentropySyncThePastSeconds: Long,
    ): Boolean {
        val ownedAsk = ownedAskOf(stream, ask) ?: return false
        return bands.asks.claimAudit(stream.name, url, ownedAsk, negentropySyncThePastSeconds)
    }

    /**
     * Reconcile one ask's owned kinds both ways and act on the difference. [sharedAuthors] are
     * found at more than one relay, so their asks are never judged: one relay's empty answer
     * does not retract what a sibling still serves.
     */
    suspend fun reconcileAndDelete(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        ask: Filter,
        sharedAuthors: Set<String>,
        onActivity: () -> Unit = {},
        /** How long the recovered events may wait for the store's verdicts; past it nothing is recorded or deleted. */
        verdictWaitMs: Long = LEG_QUIET_GIVE_UP_MS,
        onEvent: suspend (Event) -> Unit = {},
    ) {
        val ownedAsk = ownedAskOf(stream, ask) ?: return
        // Enforced here, not only in the loader: an unbound ask would judge every provider at once.
        val bound = ask.authors
        if (bound.isNullOrEmpty()) {
            System.err.println(
                "router: ${stream.name} ${url.url} retraction ask binds no authors — refusing to judge every provider at once",
            )
            return
        }
        if (bound.any { it in sharedAuthors }) return

        val mine =
            storeCall(StoreCalls.CALLER_AUDIT_RETRACTION, StoreCalls.OP_SNAPSHOT_IDS, StoreCalls.summarise(ownedAsk)) {
                store.snapshotIdsForNegentropy(listOf(ownedAsk))
            }
        // No early return on an empty local set: that is "give me everything", and the delete side no-ops.

        // Stamped before the comparison: the band claims coverage through this moment.
        val startedAt = nowSeconds()

        // A completed reconcile is the whole licence to delete.
        val diff =
            try {
                reads.reconcileIds(url, ownedAsk, mine)
            } catch (e: NegentropySyncException) {
                System.err.println(
                    "router: ${stream.name} ${url.url} could not reconcile (${e.reason}) — deleting nothing; the catch-up already mirrors this ask",
                )
                return
            }
        onActivity()

        val compared = diff.windows >= 1

        val observed = mirrorNeeded(stream, url, ownedAsk, diff.needIds, onEvent)

        // The claim rests on `reconciledThrough`, not event times, so an empty reconcile still records;
        // a by-id answer that stalled or was refused leaves ids unfetched, so it claims nothing, and
        // neither does one whose events did not all reach the store ([IngestAcks]).
        val verdicts = observed.acks.awaitWithin(verdictWaitMs)
        // The wait was ours, not the relay's silence.
        onActivity()
        if (verdicts is IngestAcks.Verdicts.Unanswered) {
            // A store that has not taken what we recovered is not one to delete from.
            System.err.println(
                "router: ${stream.name} ${url.url} — ${verdicts.count} recovered event(s) had no verdict from the store after " +
                    "${verdictWaitMs / 1000}s; the band stays unverified and nothing is deleted until the next audit",
            )
            return
        }
        val stored = verdicts == IngestAcks.Verdicts.Stored
        if (compared && observed.drained && verdicts is IngestAcks.Verdicts.Failed) {
            System.err.println(
                "router: ${stream.name} ${url.url} — ${verdicts.count} recovered event(s) did not reach the store; " +
                    "the band stays unverified and the next audit fetches them again",
            )
        }
        // The one licence both the band and the delete run on. Fail closed: a peer reading us through a
        // trust lens answers next to nothing and refuses nothing, so its answer verifies no band either.
        val peerHeld = mine.size - diff.haveIds.size + diff.needIds.size
        val believed = compared && shrink.mayDelete(ShrinkGuard.Key(stream.name, url, ownedAsk), mine.size, peerHeld)
        if (believed && observed.drained && stored) {
            bands.record(
                stream.name,
                url,
                ownedAsk,
                observed.min,
                observed.max,
                paged = false,
                reconciledThrough = startedAt,
                observedByKind = observed.byKind,
            )
        }
        if (compared && !observed.drained) {
            // The clock stays put, so without a backoff the whole audit would re-run at every attempt spacing.
            val inARow = bands.asks.noteIncompleteAudit(stream.name, url, ownedAsk)
            System.err.println(
                "router: ${stream.name} ${url.url} did not answer every by-id ask in full — the band stays unverified" +
                    " ($inARow audit(s) in a row; the next waits longer)",
            )
        }
        if (!compared) {
            if (diff.haveIds.isNotEmpty()) {
                System.err.println(
                    "router: ${stream.name} ${url.url} reconciled 0 window(s) — nothing was compared, deleting nothing",
                )
            }
            return
        }
        if (!believed) {
            // One backoff per audit: a short download above has already counted this one.
            if (observed.drained) bands.asks.noteIncompleteAudit(stream.name, url, ownedAsk)
            if (diff.haveIds.isNotEmpty()) withheld.incrementAndGet()
            System.err.println(
                "router: ${stream.name} ${url.url} answered $peerHeld of the ${mine.size} record(s) we hold — too few to believe; " +
                    "the band stays unverified and none of the ${diff.haveIds.size} it lacks is deleted (retractionsWithheld)",
            )
            return
        }
        if (diff.haveIds.isEmpty()) return
        deleteRetracted(stream, url, ask, ownedAsk, mine.size, diff)
    }

    /** What the download half saw, for the band record, and whether every chunk was answered in full. */
    private class Observed {
        var min: Long? = null
        var max: Long? = null
        val byKind = mutableMapOf<Int, SyncCoverage.Span>()
        var drained = true

        /** The store's answers to what this download handed ingest. */
        val acks = IngestAcks()
    }

    /**
     * The download half, by id rather than paged: an id set is not a time range. Twice refused
     * ids are dropped before any REQ is sent.
     */
    private suspend fun mirrorNeeded(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        ownedAsk: Filter,
        needIds: List<String>,
        onEvent: suspend (Event) -> Unit,
    ): Observed {
        val observed = Observed()
        val origin = IngestOrigin(url, stream.healContent, stream.healRetractions)
        val blocked = if (needIds.isEmpty()) emptySet() else blockedIds?.entries(ownedAsk).orEmpty().mapTo(HashSet()) { it.id }
        val fetchable = needIds.filterNot { it in blocked }
        val wanted = fetchable.filterNot { refusedIds.suppressedInWindow(it, ownedAsk.since, ownedAsk.until) }
        val skipped = fetchable.size - wanted.size
        if (skipped > 0) {
            System.err.println("router: ${stream.name} ${url.url} skipped $skipped id(s) already twice refused")
        }
        var unansweredInARow = 0
        for (chunk in wanted.chunked(ID_FETCH_CHUNK)) {
            val answered =
                reads.fetchIds(url, chunk) { event ->
                    onEvent(event)
                    // Matched against the owned ask, so extras in a by-id answer cannot widen a trusted ingest.
                    if (ownedAsk.match(event)) {
                        if (SyncCoverage.isPlausible(event.createdAt)) {
                            observed.min = minOf(observed.min ?: event.createdAt, event.createdAt)
                            observed.max = maxOf(observed.max ?: event.createdAt, event.createdAt)
                        }
                        SyncCoverage.observe(observed.byKind, event.kind, event.createdAt)
                        ingest.submit(event, stream.trusted, origin, observed.acks.track())
                    }
                }
            unansweredInARow = if (answered) 0 else unansweredInARow + 1
            if (!answered) observed.drained = false
            // Each may have taken minutes, holding the visit's permits; not the first, or one id it never serves would hide every id behind it.
            if (unansweredInARow >= MAX_UNANSWERED_CHUNKS) break
        }
        return observed
    }

    /** The delete half, dry-run or enforce. Only called after `compared` held. */
    private suspend fun deleteRetracted(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        ask: Filter,
        ownedAsk: Filter,
        mine: Int,
        diff: NegentropyIdDiff,
    ) {
        // A retraction past ShrinkGuard's share is held back above, and left to the operator.
        val share = diff.haveIds.size.toDouble() / mine
        if (stream.deleteMissing == DeleteMissing.DRY_RUN) {
            System.err.println(
                "router: ${stream.name} would delete ${diff.haveIds.size}/$mine record(s) (${(share * 100).toInt()}%)" +
                    " for ${url.url} after a clean ${diff.windows}-window reconcile — set deleteMissing = true to apply",
            )
            return
        }
        // By id and inside the ask, so a delete never reaches past what this reconcile compared.
        for (chunk in diff.haveIds.chunked(ID_FETCH_CHUNK)) {
            try {
                storeCall(StoreCalls.CALLER_AUDIT_RETRACTION, StoreCalls.OP_DELETE, StoreCalls.ids(chunk.size)) {
                    writer.delete(ownedAsk.copy(ids = chunk, since = null, until = null, limit = null))
                }
            } finally {
                // A delete that throws may have been made: the relay's answer is what went missing.
                ingest.forgetSettled()
            }
        }
        deleted.addAndGet(diff.haveIds.size.toLong())
        System.err.println(
            "router: ${stream.name} deleted ${diff.haveIds.size}/$mine record(s) (${(share * 100).toInt()}%)" +
                " ${url.url} no longer serves, after a clean ${diff.windows}-window reconcile",
        )
    }

    companion object {
        /** Ids per by-id REQ, and per delete. The store's own bulk chunk. */
        private const val ID_FETCH_CHUNK = 500

        /** By-id REQs that may go unanswered in a row before the audit leaves the rest to its next run. */
        const val MAX_UNANSWERED_CHUNKS = 3
    }
}
