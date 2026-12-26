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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.fetchAllWithHooks
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import java.util.Collections

/**
 * One relay's newest [target] events, as the set of ids in them: the measurement [RelayAliases]
 * folds on. Paged from one shared `anchor`, so every url of a group walks the same window. Null
 * is a url that never spoke, empty a relay that answered with nothing, throughout.
 * Remove the hand-written page walk when quartz's `fetchAllPages` hands a page's off-filter events to its caller.
 */
class AliasProbe(
    /**
     * One page: url, page size, the inclusive `until` cursor (null for the newest page) and the
     * kinds (null for a bare filter).
     */
    private val fetch: suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> Page,
    /** How many ids make a fingerprint. */
    private val target: Int = RelayAliases.DEFAULT_PROBE_TARGET,
    /** How many events one REQ asks for. */
    private val page: Int = RelayAliases.DEFAULT_PROBE_PAGE,
    /** The humbler page size, tried once when the first ask comes back empty. */
    private val fallbackPage: Int = RelayAliases.FALLBACK_PROBE_PAGE,
    /** A hard stop, so a relay answering every `until` with the same events cannot page forever. */
    private val maxPages: Int = DEFAULT_MAX_PAGES,
    /** How long one ask of this url may sit silent, per url because a hidden service gets its own budget. */
    private val idleMs: (NormalizedRelayUrl) -> Long = { DEFAULT_IDLE_MS },
    /** Urls whose timed-out dial is worth a second rung: a Tor circuit is rebuilt on every attempt. */
    private val retriesTimeouts: (NormalizedRelayUrl) -> Boolean = { false },
) {
    /**
     * Whether a ladder stops on [window], its first rung: our dial ran out of time and nothing
     * answered, so the next rung is a fresh dial on the same clock. One rule for every pass's ladder.
     */
    fun endsLadder(
        url: NormalizedRelayUrl,
        window: Window,
    ): Boolean = window.dialTimedOut && !retriesTimeouts(url)

    /**
     * The wall clock one url's work gets; quartz's idle window is not a hard cap, since a relay
     * that never stops sending never arms it. Nothing is published about a url this cuts.
     */
    fun deadlineMs(url: NormalizedRelayUrl): Long = WINDOWS_PER_URL * idleMs(url)

    /** One page, and the one thing about it that ends a walk early. */
    data class Page(
        /** The events, by id, kind and time only on the live wiring, or null when the url could not be asked at all. */
        val events: List<Event>?,
        /** The relay refused our credentials. Terminal for the whole ladder: no filter can fix it. */
        val authRefused: Boolean = false,
        /** Quartz's terminal reason for this url when [events] is null, raw; [Silence] classifies it. */
        val reason: String? = null,
        /** The relay's CLOSED message: it heard this shape of ask and turned it down. Null for an EOSE. */
        val refusal: String? = null,
    )

    /**
     * The leader's fingerprint and the filter that produced it, so every sibling asks the same
     * thing. The ladder is bare, then [FALLBACK_KINDS], then [RelayAliases.GROUP_METADATA_KINDS],
     * and a rung is earned only by a refusal: a url silent on both first rungs is not asked again.
     */
    suspend fun leaderPrint(
        url: NormalizedRelayUrl,
        anchor: Long,
    ): Attempt {
        var silent = 0
        // A refused credential is not a refused filter, and one shape refusing our key leaves the others to ask.
        var authRefused = false
        for (shape in SHAPES) {
            val window = window(url, anchor, shape)
            if (!window.ids.isNullOrEmpty()) return Attempt(Leader(window.ids, shape, window.drained), spoke = true)
            // Silence after refusing us is the connection gone quiet: each further shape would wait
            // out the whole idle window.
            if (window.ids == null && authRefused) return Attempt(null, spoke = true, authRefused = true)
            if (window.authRefused) authRefused = true
            // Silent on both general shapes is a url that is not there; one answer earns the rest,
            // since a kinds walk refused beside a bare walk our transport cut is a live server.
            if (window.ids == null) silent++
            if (shape == FALLBACK_KINDS && silent == 2) return Attempt(null, spoke = false)
            if (shape == SHAPES.first() && !authRefused && endsLadder(url, window)) return Attempt(null, spoke = false)
        }
        return Attempt(null, spoke = true, authRefused = authRefused)
    }

    /** What one url gave up: a window, and whether the relay answered at all. */
    data class Attempt(
        /** The window and the filter that produced it, or null when none was had. */
        val leader: Leader?,
        /** Did the relay answer at all, with an EOSE or a CLOSED, rather than silence? */
        val spoke: Boolean,
        /** It answered by refusing our NIP-42 key: about us, never about its window. */
        val authRefused: Boolean = false,
    ) {
        /** Answered with something a fold may rest on; an auth refusal reads the same from any server. */
        val answeredForFold: Boolean get() = spoke && !authRefused
    }

    /** What a group's leader answered, and what it had to be asked to get it. */
    data class Leader(
        val ids: Set<String>,
        val kinds: List<Int>?,
        /** [ids] is the relay's whole store through [kinds], not a sample of it. */
        val drained: Boolean = false,
    )

    /** The ids at [url], or null when it could not be asked at all. A short walk is a fine answer. */
    suspend fun fingerprint(
        url: NormalizedRelayUrl,
        /** Where the walk starts. Every url in a group shares one; null walks from now. */
        anchor: Long? = null,
        /** The kinds to ask for, or null for a bare filter. Set by the group's leader, never per url. */
        kinds: List<Int>? = null,
    ): Set<String>? = window(url, anchor, kinds).ids

    /** What one url's window turned out to be, and whether the ladder may go on. */
    data class Window(
        /** Null is a url that never spoke, empty is one that answered with nothing. */
        val ids: Set<String>?,
        val authRefused: Boolean = false,
        /** Why [ids] is null, raw. */
        val reason: String? = null,
        /** The relay CLOSED this shape without serving anything: a refusal, not an empty answer. */
        val refusal: String? = null,
        /** How long the first page took, ask to answer: NIP-66's `rtt-read`. Null when no page came back. */
        val firstPageMs: Long? = null,
        /** What the relay did with the filter. Read [Compliance.seen] before believing a zero. */
        val compliance: Compliance = Compliance(),
        /**
         * The oldest `created_at` among the kept ids, where a second page would be anchored. Null
         * when nothing came back.
         */
        val oldestAt: Long? = null,
        /**
         * The walk served events and then an empty EOSE below them, short of its target: [ids] is
         * everything the relay holds through this filter, not a sample of it.
         */
        val drained: Boolean = false,
    ) {
        /** Our dial ran out of time before any answer, at the connect, the TLS handshake or the upgrade. */
        val dialTimedOut: Boolean get() = ids == null && reason?.startsWith(CANNOT_CONNECT) == true && Silence.of(reason) == Silence.TIMEOUT
    }

    /**
     * Did the answer match the ask: the counters, and nothing that judges them. Each event is
     * checked against its own page's filter, since `until` steps down as the walk pages.
     */
    data class Compliance(
        /** Events the answer carried, off-filter ones included. The denominator. */
        val seen: Int = 0,
        /** Of which carried a kind the filter did not ask for. Only meaningful when [kindsAsked]. */
        val offKind: Int = 0,
        /** Of which were stamped above the `until` they were asked under, past [WINDOW_SLACK_SECONDS]. */
        val offWindow: Int = 0,
        /** Events served beyond the `limit` asked for, summed over pages. Not a per-event fault. */
        val overLimit: Int = 0,
        /** Distinct events failing a per-event check; one event can be both [offKind] and [offWindow]. */
        val offFilter: Int = 0,
        /** Was a `kinds` actually asked? A zero [offKind] means nothing without it. */
        val kindsAsked: Boolean = false,
    ) {
        /** Two tallies of the same relay. */
        operator fun plus(other: Compliance) =
            Compliance(
                seen = seen + other.seen,
                offKind = offKind + other.offKind,
                offWindow = offWindow + other.offWindow,
                overLimit = overLimit + other.overLimit,
                offFilter = offFilter + other.offFilter,
                kindsAsked = kindsAsked || other.kindsAsked,
            )

        companion object {
            /** One page against the filter that asked for it. */
            fun of(
                events: List<Event>,
                limit: Int,
                until: Long?,
                kinds: List<Int>?,
                /**
                 * How far above [until] an event may be stamped before it counts: zero where the
                 * cursor is one of the relay's own stamps.
                 */
                slack: Long = WINDOW_SLACK_SECONDS,
            ): Compliance {
                var offKind = 0
                var offWindow = 0
                var offFilter = 0
                for (event in events) {
                    val wrongKind = kinds != null && event.kind !in kinds
                    val aboveWindow = until != null && event.createdAt > until + slack
                    if (wrongKind) offKind++
                    if (aboveWindow) offWindow++
                    if (wrongKind || aboveWindow) offFilter++
                }
                return Compliance(
                    seen = events.size,
                    offKind = offKind,
                    offWindow = offWindow,
                    overLimit = (events.size - limit).coerceAtLeast(0),
                    offFilter = offFilter,
                    kindsAsked = kinds != null,
                )
            }
        }
    }

    /**
     * The second page: one ask strictly below where the first ended, and the only evidence that
     * a relay can be walked. Null is the relay not answering. [kinds] must be the rung that
     * answered, null included: page two must be page two of page one, or a drain proves nothing.
     */
    suspend fun pageBelow(
        url: NormalizedRelayUrl,
        until: Long,
        /** The shape the rung that answered used, unchanged; null for the bare rung. */
        kinds: List<Int>?,
    ): Compliance? {
        val events = fetch(url, COMPLIANCE_LIMIT, until, kinds).events ?: return null
        // No slack: this cursor is one of the relay's own timestamps minus one.
        return Compliance.of(events, COMPLIANCE_LIMIT, until, kinds, slack = 0)
    }

    /**
     * The same walk as [fingerprint], keeping whether the relay refused our credentials and what
     * the pages did with the filter.
     */
    suspend fun window(
        url: NormalizedRelayUrl,
        anchor: Long? = null,
        kinds: List<Int>? = null,
    ): Window {
        // id -> created_at: only the timestamp says which ids are the newest when urls page at different sizes.
        val ids = HashMap<String, Long>()
        var until: Long? = anchor
        var size = page
        var spoke = false
        var stalls = 0
        var firstPageMs: Long? = null
        // Accumulated over pages: one honest page and then a cursor ignored are both things the relay did.
        var compliance = Compliance()
        var pagesAsked = 0

        // Every exit goes through here, so no return can drop the measurement.
        fun done(
            found: Set<String>?,
            authRefused: Boolean = false,
            reason: String? = null,
            refusal: String? = null,
            drained: Boolean = false,
        ) = Window(
            found,
            authRefused,
            reason,
            refusal,
            firstPageMs,
            compliance,
            found?.let { kept -> ids.entries.filter { it.key in kept }.minOfOrNull { it.value } },
            drained,
        )

        repeat(maxPages) {
            if (ids.size >= target) return done(newest(ids))
            // A full page every time, never trimmed to what is missing: `until` is inclusive, so a
            // trimmed last ask always falls short by its re-read boundary.
            val startedNs = System.nanoTime()
            val page = fetch(url, size, until, kinds)
            // An empty page and a CLOSED are answers; only a transport that never returned one
            // leaves this null.
            if (firstPageMs == null && (page.events != null || page.authRefused)) {
                firstPageMs = (System.nanoTime() - startedNs) / 1_000_000
            }
            val events = page.events
            if (events == null) {
                if (page.authRefused) return done(newest(ids), authRefused = true)
                // Mid-walk the transport gave up: keep what the walk proved, if it got a page to stand behind.
                return if (spoke) done(newest(ids)) else done(null, reason = page.reason)
            }
            spoke = true
            if (events.isEmpty()) {
                if (page.authRefused) return done(newest(ids), authRefused = true)
                // The first empty page is ambiguous: an empty relay, or one refusing this page size.
                if (ids.isEmpty() && size > fallbackPage) {
                    size = fallbackPage
                    return@repeat
                }
                // Refused at the humbler size too: the shape, not the size, is what it declines.
                if (ids.isEmpty()) return done(newest(ids), refusal = page.refusal)
                // An EOSE with nothing below what was served is the bottom of the store; a CLOSED is not.
                return done(newest(ids), drained = page.refusal == null)
            }
            // Tallied before the events are folded into `ids`, so a duplicate counts twice. Only page
            // one's `until` is our clock; every later page is asked below a stamp the relay served.
            compliance += Compliance.of(events, size, until, kinds, slack = if (pagesAsked == 0) WINDOW_SLACK_SECONDS else 0)
            pagesAsked++
            val before = ids.size
            for (event in events) ids[event.id] = event.createdAt
            // Kept before the flag is checked: a page can carry events and a refusal at once.
            if (page.authRefused) return done(newest(ids), authRefused = true)
            // `until` is inclusive, so a page that added nothing steps strictly below its oldest stamp.
            val oldest = events.minOf { it.createdAt }
            if (ids.size == before) {
                until = oldest - 1
                if (++stalls >= MAX_STALLS) return done(newest(ids))
            } else {
                until = oldest
                stalls = 0
            }
        }
        return done(newest(ids))
    }

    /** The [target] newest ids of a walk that may have overshot by up to a page. */
    private fun newest(ids: Map<String, Long>): Set<String> =
        if (ids.size <= target) {
            ids.keys.toSet()
        } else {
            ids.entries
                .sortedByDescending { it.value }
                .take(target)
                .mapTo(HashSet()) { it.key }
        }

    companion object {
        /** Only a spin guard; a relay capping small needs many pages to reach the same depth. */
        const val DEFAULT_MAX_PAGES = 32

        /** Idle windows one url's job may spend: what the widest pass asks, not [DEFAULT_MAX_PAGES]. */
        const val WINDOWS_PER_URL = 12

        /** The window assumed when nobody named one; [over] always passes the real one. */
        const val DEFAULT_IDLE_MS = 8_000L

        /**
         * How far behind the clock an anchor sits, so every walk of a group sees the same events
         * however staggered the dials are, a full sweep's guard walk included.
         */
        const val ANCHOR_LAG_SECONDS = 30L * 60

        /** The newest `created_at` a fingerprint will look at: the same value for every url of a group. */
        fun settledAnchor(now: Long): Long = now - ANCHOR_LAG_SECONDS

        /** Consecutive pages that add nothing before the walk gives up. */
        private const val MAX_STALLS = 2

        /**
         * How far above an `until` an event may be stamped before the cursor counts as ignored;
         * the cursor is our clock and the stamp is the author's.
         */
        const val WINDOW_SLACK_SECONDS = 300L

        /**
         * The live wiring: one paged REQ per ask. `fetchAllWithHooks` for `doneOut`, so a relay
         * that never spoke does not arrive as one that holds nothing.
         */
        fun over(
            client: NostrClient,
            target: Int,
            /** Sized from the target, so a small-target pass does not ask each relay for a full page. */
            page: Int = maxOf(target, MIN_PAGE),
            /** Hears every page with how long it took, for a probe that profiles a pass. */
            observe: ((NormalizedRelayUrl, Long, Page) -> Unit)? = null,
            /** See [AliasProbe.retriesTimeouts]. */
            retriesTimeouts: (NormalizedRelayUrl) -> Boolean = { false },
            idleMs: (NormalizedRelayUrl) -> Long,
        ): AliasProbe =
            AliasProbe(
                fetch = { url, size, until, kinds ->
                    val startedNs = System.nanoTime()
                    // An ask after a failed connect would otherwise wait out quartz's reconnect backoff
                    // undialled and come back as a whole idle window of silence; a live socket is untouched.
                    client.resetBackoff(url)
                    val served = Collections.synchronizedList(ArrayList<Event>())
                    val result =
                        client.fetchAllWithHooks(
                            filters = mapOf(url to listOf(Filter(limit = size, until = until, kinds = kinds))),
                            idleTimeoutMs = idleMs(url),
                        ) { _, event ->
                            if (served.size < size * MAX_PAGE_OVERRUN) served.add(stampOf(event))
                            // Kept here; true would have quartz hold all of a page that never ends.
                            false
                        }
                    // Any terminal state is "spoke", a CLOSED included: `blocked: limit too high` is what
                    // the fallback-page retry exists for. Not `anyRelayServed`, which is EOSE alone.
                    val spoke = result.doneReasons.values.any { !it.startsWith(CANNOT_CONNECT) }
                    val done = result.doneReasons[url]
                    Page(
                        events = if (spoke) served.toList() else null,
                        reason = done,
                        authRefused = url in result.authRefused,
                        refusal = done?.takeIf { it.startsWith(CLOSED) }?.removePrefix(CLOSED)?.trim(),
                    ).also { observe?.invoke(url, (System.nanoTime() - startedNs) / 1_000_000, it) }
                },
                target = target,
                page = page,
                // Never above the page itself: a fallback bigger than what was just refused is not humbler.
                fallbackPage = minOf(RelayAliases.FALLBACK_PROBE_PAGE, page),
                idleMs = idleMs,
                retriesTimeouts = retriesTimeouts,
            )

        /** What the walk reads of an event, so a page of large ones costs what its stamps do. */
        private fun stampOf(event: Event) = Event(event.id, "", event.createdAt, event.kind, emptyArray(), "", "")

        /** How many times its `limit` a page is kept to: past it the relay is proven to ignore the limit. */
        const val MAX_PAGE_OVERRUN = 4

        /** The smallest page [over] will ask for; a one-event ask reads as a probe to some relays. */
        const val MIN_PAGE = 10

        /** How many events the second page asks for; "did the cursor move" is answered by the first event. */
        const val COMPLIANCE_LIMIT = MIN_PAGE

        /** Quartz's prefix for a terminal reason that is our connect failing, not the relay answering. */
        private const val CANNOT_CONNECT = "cannot:"

        /** Quartz's prefix for a terminal reason that is the relay's own CLOSED. */
        private const val CLOSED = "closed:"

        /** What to ask a relay that will not take a bare filter. */
        val FALLBACK_KINDS = listOf(1)

        /** Profiles: what an indexer serves when it refuses everything else. */
        val PROFILE_KINDS = listOf(0)

        /** Relay lists: the other half of an indexer, and all some of them serve. */
        val RELAY_LIST_KINDS = listOf(10002)

        /**
         * The shapes a relay is asked in, in order, until one serves events: a bare filter, notes,
         * the two kinds an indexer serves, then NIP-29 group metadata. Null is the bare filter.
         */
        val SHAPES: List<List<Int>?> = listOf(null, FALLBACK_KINDS, PROFILE_KINDS, RELAY_LIST_KINDS, RelayAliases.GROUP_METADATA_KINDS)

        /** How [kinds] reads in a verdict's evidence. */
        fun shapeOf(kinds: List<Int>?): String = kinds?.let { "kinds ${it.joinToString(",")}" } ?: "a bare filter"
    }
}
