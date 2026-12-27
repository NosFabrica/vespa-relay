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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.reqs.SubscriptionListener
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * The three things the visit pool asks of a relay, and the seam that lets the pool's
 * scheduling be tested without a network. Three methods, not a client abstraction.
 */
internal interface RelayReads {
    /**
     * Walks [filter] newest-first until the relay drains, refuses, or goes quiet for
     * [idleTimeoutMs].
     */
    suspend fun page(
        url: NormalizedRelayUrl,
        filter: Filter,
        idleTimeoutMs: Long,
        onEvent: suspend (Event) -> Unit,
    ): PagedFetchResult

    /**
     * Holds a live subscription on [url] under [subId], delivering only that relay's events:
     * one listener can be fed by several relays. Called again under the same [subId], it replaces
     * the filters; a `since` that only moved forward is stored without a new REQ and asked from
     * on the next connection.
     */
    suspend fun tail(
        subId: String,
        url: NormalizedRelayUrl,
        filters: List<Filter>,
        onEvent: suspend (Event) -> Unit,
    )

    /** Drops the subscription. Idempotent, because every caller is racing another. */
    fun untail(subId: String)
}

/** Quartz with the relay check folded in, and a walk that gets nowhere ended. */
internal class ClientRelayReads(
    private val client: NostrClient,
) : RelayReads {
    override suspend fun page(
        url: NormalizedRelayUrl,
        filter: Filter,
        idleTimeoutMs: Long,
        onEvent: suspend (Event) -> Unit,
    ): PagedFetchResult {
        var dense = 0
        var newest: Long? = null
        val walked =
            client.fetchAllPagesOrGiveUp(url, filter, idleTimeoutMs, onDenseSecond = { second, _ ->
                dense++
                if (newest == null) newest = second
            }, onEvent = onEvent)
        if (dense > 0) {
            System.err.println(
                "router: ${url.url} [${VisitAborts.asked(filter)}] filled whole pages with one second, $dense time(s), the newest at $newest: " +
                    "a REQ cannot reach what else those seconds hold, only the negentropy audit can",
            )
        }
        return walked
    }

    override suspend fun tail(
        subId: String,
        url: NormalizedRelayUrl,
        filters: List<Filter>,
        onEvent: suspend (Event) -> Unit,
    ) {
        client.subscribe(
            subId,
            mapOf(url to filters),
            object : SubscriptionListener {
                override suspend fun onEvent(
                    event: Event,
                    isLive: Boolean,
                    relay: NormalizedRelayUrl,
                    forFilters: List<Filter>?,
                ) {
                    if (relay != url) return
                    onEvent(event)
                }
            },
        )
    }

    override fun untail(subId: String) {
        val _ = runCatching { client.unsubscribe(subId) }
    }
}

/** [inner] with every filter carrying the lens waiver where [waivers] says the relay takes it. */
internal class WaivedReads(
    private val inner: RelayReads,
    private val waivers: LensWaivers,
) : RelayReads {
    override suspend fun page(
        url: NormalizedRelayUrl,
        filter: Filter,
        idleTimeoutMs: Long,
        onEvent: suspend (Event) -> Unit,
    ): PagedFetchResult = inner.page(url, waivers.onWire(url, filter), idleTimeoutMs, onEvent)

    override suspend fun tail(
        subId: String,
        url: NormalizedRelayUrl,
        filters: List<Filter>,
        onEvent: suspend (Event) -> Unit,
    ) = inner.tail(subId, url, waivers.onWire(url, filters), onEvent)

    override fun untail(subId: String) = inner.untail(subId)
}

/** What the ending of a walk says about the ground it covered and about who ended it. */
internal object WalkEnding {
    /**
     * Whether a walk ended in a way that makes the next leg futile: nothing delivered, and
     * an ending that is the relay declining rather than an empty page or our own limit.
     */
    fun refusedOutright(walked: PagedFetchResult): Boolean = walked.downloaded == 0 && !readToTheEnd(walked)

    /**
     * Whether a walk read its filter to the end: the relay drained it, or the filter's own
     * limit stopped it. Any other ending leaves ground below the oldest event unread.
     */
    fun readToTheEnd(walked: PagedFetchResult): Boolean =
        when (walked.end) {
            PagedFetchResult.End.DRAINED, PagedFetchResult.End.LIMIT_REACHED -> true

            PagedFetchResult.End.IDLE, PagedFetchResult.End.CLOSED,
            PagedFetchResult.End.AUTH_REQUIRED, PagedFetchResult.End.CANNOT_CONNECT,
            PagedFetchResult.End.UNPAGEABLE,
            -> false
        }

    /**
     * The endings a socket parked in one of our hooks can manufacture: silence, and a first
     * page received but never counted as delivered.
     */
    fun stalledByUs(end: PagedFetchResult.End): Boolean =
        when (end) {
            PagedFetchResult.End.IDLE, PagedFetchResult.End.UNPAGEABLE -> true

            PagedFetchResult.End.DRAINED, PagedFetchResult.End.LIMIT_REACHED,
            PagedFetchResult.End.CLOSED, PagedFetchResult.End.AUTH_REQUIRED,
            PagedFetchResult.End.CANNOT_CONNECT,
            -> false
        }
}

/** [inner] with the circuit's connect budget added to a walk's silence window, which starts before the dial. */
internal class TorPatientReads(
    private val inner: RelayReads,
    private val tor: TorTransport?,
) : RelayReads by inner {
    override suspend fun page(
        url: NormalizedRelayUrl,
        filter: Filter,
        idleTimeoutMs: Long,
        onEvent: suspend (Event) -> Unit,
    ): PagedFetchResult = inner.page(url, filter, probeIdleMs(url, tor, idleTimeoutMs), onEvent)
}
