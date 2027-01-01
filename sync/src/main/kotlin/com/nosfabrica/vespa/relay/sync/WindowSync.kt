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

import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.peers.probeIdleMs
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.DownloadPace
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.fetchByIds
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.negentropyReconcile
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.negentropySync
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip50Search.SearchQuery
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

/** Ids per second ask: small, so an id the relay will not answer for takes few others with it. */
private const val OWED_BATCH = 50

/** Quartz's own failure for ids a relay named and would not serve. Remove when quartz makes `downloadsGaveUp` public. */
private fun downloadsGaveUp(
    relay: NormalizedRelayUrl,
    filter: Filter,
) = NegentropySyncException(
    relay = relay,
    window = filter,
    reason = NegentropySyncException.Reason.UNAVAILABLE,
    detail = "by-id downloads kept failing (DownloadPace gave up: rounds in a row dropped or went silent)",
    failure = NegentropySyncException.Failure.DOWNLOADS_FAILED,
)

/** One window against one peer: reconcile it, or page it. */
internal interface WindowSync {
    /** @throws NegentropySyncException when NIP-77 cannot enumerate this window. */
    suspend fun reconcile(
        url: NormalizedRelayUrl,
        window: Filter,
        local: NegentropyLocalIndex,
        targetWindow: Int,
        onProgress: ((Int, Int) -> Unit)?,
        onUnreconcilable: suspend (Filter) -> Unit,
        onEvent: suspend (Event) -> Unit,
    ): NegentropySyncResult

    /**
     * Every id the relay holds in [window], or null once there are more than [limit]. [onListed] is
     * told how many so far.
     *
     * @throws NegentropySyncException when NIP-77 cannot enumerate this window.
     */
    suspend fun list(
        url: NormalizedRelayUrl,
        window: Filter,
        limit: Int,
        onListed: (Int) -> Unit,
    ): List<String>?

    /**
     * The terminal fallback: walk this window over a plain REQ. Says whether it was refused as
     * its own fact, since a refusal delivers zero events exactly as an empty window does.
     */
    suspend fun page(
        url: NormalizedRelayUrl,
        window: Filter,
        onEvent: suspend (Event) -> Unit,
    ): PagedWindow
}

/** What one fallback walk delivered, and whether any part of it went unread. */
internal class PagedWindow(
    val downloaded: Int,
    /** The relay refused or cut short some chunk, so the window may not be claimed. */
    val refused: Boolean,
)

internal class ClientWindowSync(
    private val client: NostrClient,
    /** Per-relay kind caps, the same instance the pool learns into. */
    private val widths: FilterWidths,
    private val idleTimeoutMs: Long = NEG_IDLE_MS,
    /** The twice-refused ids, declined before the REQ that would fetch them. */
    private val refused: RefusedIds = RefusedIds.disabled(),
    /** Which relays take the lens waiver; the same instance the pool learns into. */
    private val waivers: LensWaivers = LensWaivers.none(),
    /** How a window is paged; quartz's own pager unless a test stands in for the relay. */
    private val reads: RelayReads = WaivedReads(ClientRelayReads(client), waivers),
    /** Adds the circuit's connect budget to [idleTimeoutMs] over Tor; [reads] adds its own. */
    private val tor: TorTransport? = null,
    /** How long a by-id answer may bring nothing it was asked for before the window is given up. */
    private val quietMs: Long = LEG_QUIET_GIVE_UP_MS,
) : WindowSync {
    private val batches = ByIdBatches()

    /** Whether an id the reconcile names is worth fetching, or null when suppression is off. */
    private fun wantIdFor(window: Filter): ((String) -> Boolean)? =
        if (!refused.enabled) {
            null
        } else {
            { id -> !refused.suppressedInWindow(id, window.since, window.until) }
        }

    override suspend fun reconcile(
        url: NormalizedRelayUrl,
        window: Filter,
        local: NegentropyLocalIndex,
        targetWindow: Int,
        onProgress: ((Int, Int) -> Unit)?,
        onUnreconcilable: suspend (Filter) -> Unit,
        onEvent: suspend (Event) -> Unit,
    ): NegentropySyncResult {
        // The NEG-OPEN, the by-id fetches and the truncation probe all read through this filter.
        val wire = waivers.onWire(url, window)
        val gate = wantIdFor(window)
        val ownFetch = fetchesOwnIds(url, wire)
        val named = Collections.synchronizedList(ArrayList<String>())
        val owed = OwedIds(url)
        var served = false
        val weight = batches.of(url, window.kinds)
        val batch = weight.batch()
        val deliver: suspend (Event) -> Unit = { event ->
            served = true
            weight.delivered(event)
            onEvent(event)
            owed.delivered(event.id)
        }
        client.addConnectionListener(owed)
        try {
            var walkedBack: ListedIndex.WalkedBack? = null
            var unserved: NegentropySyncException? = null
            val result =
                try {
                    client.boundedNegentropy(url, wire, quietMs = quietMs) {
                        client.negentropySync(
                            relay = url,
                            filter = wire,
                            maxConcurrentReqs = ByIdBatches.BY_ID_FETCHES,
                            fetchBatch = batch,
                            idBufferBatches = ByIdBatches.aheadOf(batch),
                            idleTimeoutMs = probeIdleMs(url, tor, idleTimeoutMs),
                            localIndex = owed.settledBy(local),
                            targetWindow = targetWindow,
                            onUnreconcilableWindow = onUnreconcilable,
                            wantId = { id ->
                                val wanted = gate?.invoke(id) != false
                                if (wanted) owed.named(id)
                                if (wanted && ownFetch) named += id
                                wanted && !ownFetch
                            },
                            onProgress = onProgress,
                            onEvent = deliver,
                        )
                    }
                } catch (e: ListedIndex.WalkedBack) {
                    // Said once what it did name is in: the caller claims the part above its reach.
                    walkedBack = e
                    null
                } catch (e: NegentropySyncException) {
                    if (e.failure != NegentropySyncException.Failure.DOWNLOADS_FAILED) throw e
                    unserved = e
                    null
                }
            val byId = if (ownFetch) window.copy(search = LensWaivers.TOKEN) else wire
            var fetched = 0
            if (ownFetch && unserved == null) fetched += fetchByIds(url, wire, byId, named.toList(), ByIdBatches.BY_ID_FETCHES, deliver, batch)
            // One more ask, a REQ at a time: what silenced or closed them is often how many ran at once.
            val left = owed.left()
            // Not of a relay that served none of many: it answers no by-id REQ, and the wait can be minutes.
            if (left.isNotEmpty() && (unserved == null || served || left.size <= ByIdBatches.MAX_BATCH)) {
                try {
                    fetched += fetchByIds(url, wire, byId, left, 1, deliver, minOf(OWED_BATCH, batch))
                } catch (e: NegentropySyncException) {
                    throw unserved ?: e
                }
            }
            // Even with nothing left owed: quartz may have given up before every id was named.
            unserved?.let { throw it }
            if (owed.left().isNotEmpty()) throw downloadsGaveUp(url, wire)
            if (result == null) throw checkNotNull(walkedBack)
            return NegentropySyncResult(result.needCount, result.haveCount, result.downloaded + fetched, result.windows, result.peerCap, result.skipped - named.size)
        } finally {
            client.removeConnectionListener(owed)
        }
    }

    /** A reconcile against nothing: the relay names its whole set, by id. */
    override suspend fun list(
        url: NormalizedRelayUrl,
        window: Filter,
        limit: Int,
        onListed: (Int) -> Unit,
    ): List<String>? {
        val wire = waivers.onWire(url, window)
        val ids = ArrayList<String>()
        return try {
            client.boundedNegentropy(url, wire, quietMs = quietMs) {
                client.negentropyReconcile(relay = url, filter = wire, idleTimeoutMs = probeIdleMs(url, tor, idleTimeoutMs)) { batch ->
                    if (ids.size + batch.size > limit) throw ListTooLong()
                    ids += batch
                    onListed(ids.size)
                }
            }
            ids
        } catch (_: ListTooLong) {
            null
        }
    }

    private class ListTooLong : Exception()

    /**
     * Quartz fetches a reconcile's ids bare when its search has words, and re-asks with the search
     * once that is refused. A signed-in connection to a gated relay is not refused: it answers bare
     * ids through our key's lens, empty. There the ids are fetched here, with the waiver alone.
     */
    private fun fetchesOwnIds(
        url: NormalizedRelayUrl,
        wire: Filter,
    ): Boolean {
        val search = SearchQuery.parse(wire.search ?: return false)
        return search.includeSpam && search.hasText && waivers.mayAuthenticate(url)
    }

    /**
     * [ids] by batch, [atOnce] over one [DownloadPace], as quartz's pipeline fetches
     * them; throws its `DOWNLOADS_FAILED` once the pace gives up, so the window is never claimed.
     */
    private suspend fun fetchByIds(
        url: NormalizedRelayUrl,
        wire: Filter,
        byId: Filter,
        ids: List<String>,
        atOnce: Int,
        onEvent: suspend (Event) -> Unit,
        batchSize: Int,
    ): Int {
        val pace = DownloadPace()
        val fetched = AtomicInteger()
        // One caller's onEvent at a time, as quartz's single consumer delivers.
        val delivering = Mutex()
        client.boundedNegentropy(url, wire, quietMs = quietMs) {
            coroutineScope {
                val batches = Channel<List<String>>(Channel.UNLIMITED)
                ids.chunked(batchSize).forEach(batches::trySend)
                batches.close()
                repeat(atOnce) {
                    launch {
                        for (batch in batches) {
                            for (event in client.fetchByIds(url, batch, probeIdleMs(url, tor, idleTimeoutMs), byId, pace)) {
                                delivering.withLock { onEvent(event) }
                                fetched.incrementAndGet()
                            }
                            if (pace.gaveUp) throw downloadsGaveUp(url, wire)
                        }
                    }
                }
            }
        }
        return fetched.get()
    }

    /**
     * Pages a window in chunks of the width this relay takes. A page here is a sub-window of a
     * leg, so its drain settles nothing. The NEG-OPEN itself is not chunked: a width-refused
     * one throws `UNAVAILABLE` and lands here. A chunk cut short is unread, even if it delivered.
     */
    override suspend fun page(
        url: NormalizedRelayUrl,
        window: Filter,
        onEvent: suspend (Event) -> Unit,
    ): PagedWindow {
        var downloaded = 0
        for (chunk in widths.chunk(url, window)) {
            val walked = reads.page(url, chunk, idleTimeoutMs, onEvent)
            downloaded += walked.downloaded
            // The first unread chunk ends it; what was delivered is kept, and the window is not claimed.
            if (!WalkEnding.readToTheEnd(walked)) return PagedWindow(downloaded, refused = true)
        }
        return PagedWindow(downloaded, refused = false)
    }
}
