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

import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.config.SyncTier
import com.vitorpamplona.quartz.nip01Core.core.OptimizedJsonMapper
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.io.File
import java.util.concurrent.ConcurrentHashMap

/**
 * The router's sync bands: file persistence around quartz's [SyncCoverage], one coverage per
 * stream so two streams asking one relay the same filter never resume from each other's claim.
 * The file nests stream, filter, relay; a null [file] is the in-memory mode.
 */
class SyncBands(
    private val file: File?,
    /** The re-fetch period for streams that name none; a seam for tests. */
    internal val refetchThePastSeconds: Long = NEVER,
    /** Per-stream re-fetch periods. Fixed at construction: a coverage carries its period for the process's life. */
    private val perStream: Map<String, Long> = emptyMap(),
) : AutoCloseable {
    private val state = PersistedJsonState(file, "sync bands", "sync-cursor-flush", ::build)

    /** Every mutation of persisted state ends here, after the mutation itself. */
    private fun changed() = state.changed()

    private val coverageByStream = ConcurrentHashMap<String, SyncCoverage>()

    /** The audit clocks and standing verdicts, in the same file. */
    internal val asks = AskLedger(::changed) { stream, url, filter -> band(stream, url, filter)?.fullAt }

    /**
     * stream -> the relays it currently folds away, left out of the file but kept in memory so
     * an expired verdict resumes where it was. Replaced whole, never mutated, for the flusher.
     */
    private val folded = ConcurrentHashMap<String, Set<String>>()

    /** One piece of held state's owner: a coverage or stream key, the filter's JSON, the relay. */
    data class Held(
        val key: String,
        val filter: String,
        val relay: String,
    )

    private val unowned = UnownedClock<Held>()

    /**
     * Forgets the bands, clocks and verdicts no roster unit has owned for
     * [UnownedClock.UNOWNED_TTL_SECONDS]. [owned] is everything the current roster files under.
     */
    fun retain(
        owned: Set<Held>,
        now: Long = System.currentTimeMillis() / 1000,
    ): Int {
        val held = HashSet<Held>()
        coverageByStream.forEach { (key, coverage) -> coverage.export().keys.forEach { held += Held(key, it.filter, it.relay) } }
        held += asks.held()
        val clocksBefore = unowned.stamps()
        val doomed = unowned.expired(held, owned, now)
        if (doomed.isEmpty()) {
            if (unowned.stamps() != clocksBefore) changed()
            return 0
        }
        val gone = doomed.groupBy { it.key }
        for ((key, ofKey) in gone) {
            val old = coverageByStream[key] ?: continue
            val drop = ofKey.mapTo(HashSet()) { SyncCoverage.BandKey(it.relay, it.filter) }
            val kept = old.export().filterKeys { it !in drop }
            // quartz has no removal, so the coverage is rebuilt; a record racing the swap costs a re-walk, never a claim.
            if (kept.isEmpty()) {
                coverageByStream.remove(key, old)
            } else {
                coverageByStream.replace(key, old, SyncCoverage(refetchThePastSecondsFor(key), onChange = { changed() }).also { it.restore(kept) })
            }
        }
        asks.forget(doomed)
        changed()
        System.err.println("router: forgot ${doomed.size} band(s) no roster unit has owned for ${UnownedClock.UNOWNED_TTL_SECONDS / 86_400}d")
        return doomed.size
    }

    /** When the band expires onto the re-fetch. Null before a first full pass or where the stream sets no period. */
    fun refetchDueAt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
    ): Long? {
        val period = refetchThePastSecondsFor(stream)
        if (period == NEVER) return null
        val fullAt = band(stream, url, filter)?.fullAt ?: 0L
        return if (fullAt <= 0L) null else fullAt + period
    }

    init {
        val pruned = load()
        // Reopening a file is not a change; a prune is, and only a write takes the keys off disk.
        state.loaded(dirty = pruned > 0)
    }

    /** The bands of one stream, created on first use. */
    private fun coverage(stream: String): SyncCoverage =
        coverageByStream.computeIfAbsent(stream) {
            SyncCoverage(refetchThePastSecondsFor(stream), onChange = { changed() })
        }

    /** What [stream]'s bands are trusted for: its own period, else the router's. */
    internal fun refetchThePastSecondsFor(stream: String): Long = perStream[stream] ?: refetchThePastSeconds

    /**
     * Names the streams with neither a negentropy audit nor a re-fetch period at boot. A
     * forward-only mirror is legitimate; being in one by accident is not.
     */
    private fun announceUncheckedPasts(streams: List<SyncStream>) {
        val blind =
            streams.filter { stream ->
                val refetchTiers = stream.refetchSchedule
                stream.negentropySchedule.isEmpty() &&
                    // A banded re-fetch checks the past unless every band of it is NEVER.
                    if (refetchTiers.isEmpty()) {
                        refetchThePastSecondsFor(stream.name) == NEVER
                    } else {
                        refetchTiers.all { it.everySeconds == NEVER }
                    }
            }
        if (blind.isEmpty()) return
        System.err.println(
            "router: stream(s) ${blind.joinToString(", ") { it.name }} have neither `negentropySyncThePastSeconds` nor " +
                "`refetchThePastSeconds` — they page forward only, and nothing will re-read the history they " +
                "have already walked. Set one if a relay of theirs can back-fill",
        )
    }

    // ---- the band arithmetic, upstream's ------------------------------------

    fun legs(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
    ): List<Filter> = coverage(stream).legs(url, filter)

    fun record(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        observedMin: Long?,
        observedMax: Long?,
        paged: Boolean,
        reconciledThrough: Long? = null,
        /** Required for a multi-kind filter on the paged path; quartz records no band without it. */
        observedByKind: Map<Int, SyncCoverage.Span>? = null,
        /** The relay EOSEd on an empty page. Gate every call site on [drainSettlesThePast]. */
        drained: Boolean = false,
        /** The age band [reconciledThrough] verified. Coverage is always recorded against the whole [filter]. */
        band: String = "",
        now: Long = System.currentTimeMillis() / 1000,
    ) {
        // A future-dated event proves nothing about what is written before its stamp.
        val present = observedMin == null || observedMin <= now
        coverage(stream).record(
            url,
            filter,
            observedMin.takeIf { present },
            observedMax?.coerceAtMost(now).takeIf { present },
            paged,
            reconciledThrough,
            presentOnly(observedByKind, now),
            drained,
        )
        if (reconciledThrough != null) asks.noteVerified(stream, url, filter, band, reconciledThrough)
    }

    /**
     * Records a paged walk the relay cut short. Newest-first, it read from [walkedTop] down to
     * its oldest event, so a kind whose span would bridge unwalked ground to the band records nothing.
     * Returns whether any kind was recorded.
     */
    fun recordCut(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        observedByKind: Map<Int, SyncCoverage.Span>,
        walkedTop: Long,
        now: Long = System.currentTimeMillis() / 1000,
    ): Boolean {
        val held = band(stream, url, filter)?.takeUnless { isStale(stream, it, now) }
        // Keyed as quartz files them: a filter naming no kinds holds one span for all of them.
        val spans =
            if (filter.kinds.isNullOrEmpty() && observedByKind.isNotEmpty()) {
                mapOf(SyncCoverage.ALL_KINDS to observedByKind.values.reduce { a, b -> a.widen(b) })
            } else {
                observedByKind
            }
        val kept = presentOnly(spans, now)!!.filter { (kind, span) -> touches(held?.spans?.get(kind), span.min, walkedTop) }
        if (kept.isEmpty()) return false
        coverage(stream).record(
            url,
            filter,
            kept.values.minOf { it.min },
            kept.values.maxOf { it.max },
            paged = true,
            reconciledThrough = null,
            observedByKind = kept,
            drained = false,
        )
        return true
    }

    /**
     * Marks complete each kind of [held] whose walk already passed [edge], which quartz then owes no older leg.
     * Remove when quartz's `SyncCoverage.windows()` settles an incomplete span reaching its floor itself.
     */
    fun settleAtFloor(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        edge: Long,
        held: SyncCoverage.Band?,
        now: Long = System.currentTimeMillis() / 1000,
    ): Boolean {
        if (held == null || held.complete || isStale(stream, held, now)) return false
        // Only kinds quartz records against [filter]: it drops a legacy all-kinds span under a filter naming kinds.
        val named = filter.kinds?.takeIf { it.isNotEmpty() }?.toSet()
        val reached = held.spans.filter { (kind, span) -> !span.complete && span.min <= edge && (named == null || kind in named) }
        if (reached.isEmpty()) return false
        // Drained without [drainSettlesThePast]: the walk is already below the floor, which is what that gate asks.
        record(stream, url, filter, reached.values.minOf { it.min }, reached.values.maxOf { it.max }, paged = true, observedByKind = reached, drained = true, now = now)
        return true
    }

    /**
     * A completed audit of the window between [olderEdge] and [newerEdge]: its clock under [stream], and
     * its reconcile under the catch-up band with that window, else under [stream] when it reaches the floor.
     */
    fun recordStreamAudit(
        stream: SyncStream,
        url: NormalizedRelayUrl,
        filter: Filter,
        window: Filter,
        olderEdge: Long?,
        newerEdge: Long?,
        verifiedAt: Long,
        band: String,
        now: Long = System.currentTimeMillis() / 1000,
    ) {
        val coverageKey = coverageKeyFor(stream, olderEdge, newerEdge)
        recordAudit(stream.name, url, filter, window, coverageKey != null || olderEdge == null, verifiedAt, band, now, coverageKey ?: stream.name)
    }

    /**
     * A completed audit: its clock, and coverage only for ground it reconciled. A window short of
     * the filter's floor claims none, since quartz's reconcile record would close the older leg.
     */
    fun recordAudit(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        /** The window the audit reconciled; its `since` and `until` bound what may be claimed. */
        window: Filter,
        /** The window starts at the floor of the coverage at [coverageKey], so everything below its `until` was reconciled. */
        reachesFloor: Boolean,
        verifiedAt: Long,
        band: String = "",
        now: Long = System.currentTimeMillis() / 1000,
        /** Where the reconcile is claimed; the clock stays under [stream], where the schedule reads it. */
        coverageKey: String = stream,
    ) {
        val through = minOf(window.until ?: verifiedAt, verifiedAt)
        val stored = band(coverageKey, url, filter)
        val held = stored?.takeUnless { isStale(coverageKey, it, now) }
        // A held span starting above `through` would be joined to it across ground nobody walked.
        val bridges = held != null && held.spans.values.any { it.min > through }
        // A stale catch-up band is owed its re-walk; a reconcile there would replace it and restart that clock.
        val dueRewalk = coverageKey != stream && stored != null && held == null
        if (reachesFloor && !bridges && !dueRewalk) {
            // From the window's own floor: a span starting at `through` would leave the band's
            // floor below it, and a caller passing that floor to [legs] would re-walk the window.
            coverage(coverageKey).record(url, filter, window.since?.takeIf { it <= through }, null, paged = false, reconciledThrough = through, observedByKind = null, drained = false)
        }
        asks.noteVerified(stream, url, filter, band, verifiedAt)
    }

    /** [spans] cut at [now]; quartz accepts a stamp a day ahead, and a band ending there would skip the present. */
    private fun presentOnly(
        spans: Map<Int, SyncCoverage.Span>?,
        now: Long,
    ): Map<Int, SyncCoverage.Span>? =
        spans
            ?.filterValues { it.min <= now }
            ?.mapValues { (_, span) -> if (span.max > now) span.copy(max = now) else span }

    /** quartz's own staleness rule: past its period a band is replaced by the next record, not widened. */
    private fun isStale(
        stream: String,
        band: SyncCoverage.Band,
        now: Long,
    ): Boolean = now - band.fullAt >= refetchThePastSecondsFor(stream)

    fun band(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
    ): SyncCoverage.Band? = coverage(stream).band(url, filter)

    fun size(): Int = coverageByStream.values.sumOf { it.size() }

    /**
     * Hides the bands of urls the alias fold proved are another relay's from the file. [urls]
     * replaces the stream's folded set, since a verdict expires; [keep] protects configured
     * upstreams. Returns how many held bands this call hid.
     */
    fun dropFolded(
        stream: String,
        urls: Collection<NormalizedRelayUrl>,
        keep: Set<NormalizedRelayUrl> = emptySet(),
    ): Int {
        val before = folded[stream].orEmpty()
        val now = urls.mapNotNullTo(HashSet()) { if (it in keep) null else it.url }
        if (now.isEmpty() && before.isEmpty()) return 0
        if (now.isEmpty()) folded.remove(stream) else folded[stream] = now
        // Only a url whose verdict changed this pass can change the file.
        val hidden = now.filterTo(HashSet()) { it !in before }
        val shown = before.filterTo(HashSet()) { it !in now }
        if (hidden.isEmpty() && shown.isEmpty()) return 0
        val held =
            coverageByStream[stream]
                ?.export()
                ?.keys
                ?.mapTo(HashSet()) { it.relay }
                .orEmpty()
        val gone = hidden.count { it in held }
        val back = shown.count { it in held }
        if (gone > 0 || back > 0) changed()
        return gone
    }

    // ---- the file ------------------------------------------------------------

    /** Writes the map every [intervalSec] on a daemon thread. Unchanged intervals write nothing. */
    fun startPeriodicFlush(intervalSec: Long = PersistedJsonState.DEFAULT_FLUSH_SECONDS): SyncBands = also { state.startPeriodicFlush(intervalSec) }

    /** Stop the periodic flush and write anything outstanding. */
    override fun close() = state.close()

    /** Write the map if anything changed since the last write. */
    fun flush() = state.flush()

    /**
     * Reads the file and prunes the flat pre-stream keys, returning how many were dropped. A
     * flat key names no stream, so nothing can ever claim it.
     */
    private fun load(): Int {
        var pruned = 0
        // Applied only once the whole file has parsed, so a half-read one leaves nothing to discard.
        state.read(restore = { root -> pruned = apply(SyncBandsFormat.read(root)) }, discard = {})
        if (pruned > 0) {
            System.err.println("router: dropped $pruned pre-stream band(s) from ${file?.path} — flat keys name no stream, so nothing can ever claim them")
        }
        return pruned
    }

    /** Takes [doc] as what is held; returns how many flat keys it skipped. */
    private fun apply(doc: SyncBandsFormat.Document): Int {
        val now = System.currentTimeMillis() / 1000
        doc.coverage.forEach { (key, bands) ->
            // Cut on the way in too: a file written before the cut can hold an edge past the present.
            val present = LinkedHashMap<SyncCoverage.BandKey, SyncCoverage.Band>()
            bands.forEach { (at, band) ->
                presentOnly(band.spans, now)?.takeIf { it.isNotEmpty() }?.let { present[at] = SyncCoverage.Band(it, band.fullAt) }
            }
            if (present.isNotEmpty()) coverage(key).restore(present)
        }
        asks.restore(doc.asks)
        doc.unownedSince.forEach { (held, since) -> unowned.restore(held, since) }
        return doc.flatKeys
    }

    /** Every band this router holds, in the one shape the file holds and the status page reads. */
    internal fun snapshot(): JsonObject = state.current()

    /** The part of [snapshot] holding [held], looked up band by band: a request must not build the whole document. */
    internal fun snapshotOf(held: Collection<Held>): JsonObject =
        buildJsonObject {
            val verified = asks.persisted().verified
            held.groupBy { it.key }.forEach { (stream, ofStream) ->
                val coverage = coverageByStream[stream] ?: return@forEach
                val skip = folded[stream].orEmpty()
                put(
                    stream,
                    buildJsonObject {
                        ofStream.groupBy { it.filter }.forEach { (filter, ofFilter) ->
                            // The same canonical JSON the band is keyed by, so the parsed filter finds it.
                            val asked = OptimizedJsonMapper.fromJsonTo<Filter>(filter)
                            put(
                                filter,
                                buildJsonObject {
                                    for ((_, _, relay) in ofFilter) {
                                        if (relay in skip) continue
                                        val band = coverage.band(NormalizedRelayUrl(relay), asked) ?: continue
                                        put(relay, SyncBandsFormat.bandOf(band, verified[AskKey(stream, filter, relay)]))
                                    }
                                },
                            )
                        }
                    },
                )
            }
        }

    private fun build(): JsonObject =
        SyncBandsFormat.write(
            SyncBandsFormat.Document(
                coverage =
                    coverageByStream.mapValues { (stream, coverage) ->
                        val skip = folded[stream].orEmpty()
                        coverage.export().filterKeys { it.relay !in skip }
                    },
                asks = asks.persisted(),
                unownedSince = unowned.stamps(),
            ),
        )

    companion object {
        /**
         * Whether ground walked from [walkedTop] down to [walkedMin] meets [held] with no gap,
         * so widening one by the other claims only walked time. Nothing held always meets.
         */
        internal fun touches(
            held: SyncCoverage.Span?,
            walkedMin: Long,
            walkedTop: Long,
        ): Boolean = held == null || (walkedMin <= held.max && held.min <= walkedTop)

        /** No period, as a number quartz's `isStale` can hold. Zero would mean always stale. */
        internal const val NEVER = Long.MAX_VALUE

        /** A stream's re-fetch bands as the pool walks them: its own, else one unbounded band that never re-fetches. */
        internal fun catchUpBands(stream: SyncStream): List<SyncTier> = stream.refetchSchedule.ifEmpty { listOf(SyncTier(maxAgeSeconds = null, everySeconds = NEVER)) }

        /** Every key [stream]'s catch-up coverage is filed under, one per band; the report joins on these. */
        internal fun coverageKeys(stream: SyncStream): List<String> = catchUpBands(stream).let { tiers -> tiers.map { SyncTier.keyFor(stream.name, tiers, it) } }

        /** Where an audit reaching the floor with no catch-up band of its window files its reconcile; null when every audit has one. */
        internal fun auditKey(stream: SyncStream): String? =
            stream.name.takeIf {
                SyncTier.tile(stream.negentropySchedule).any { (_, older, newer) -> older == null && coverageKeyFor(stream, older, newer) == null }
            }

        /** The catch-up band with the same edges as this audit window, so the same window at every `now`; null when none. */
        internal fun coverageKeyFor(
            stream: SyncStream,
            olderEdge: Long?,
            newerEdge: Long?,
        ): String? {
            val tiers = catchUpBands(stream)
            return SyncTier.tile(tiers).firstOrNull { (_, older, newer) -> older == olderEdge && newer == newerEdge }?.let { SyncTier.keyFor(stream.name, tiers, it.first) }
        }

        /** `SYNC_STATE_FILE`, unset for in-memory. [streams] are the only source of a re-fetch period. */
        fun fromEnv(
            env: Map<String, String>,
            streams: List<SyncStream> = emptyList(),
        ): SyncBands =
            refuseRemovedEnv(env).let {
                SyncBands(
                    env["SYNC_STATE_FILE"]
                        ?.trim()
                        ?.takeIf { it.isNotEmpty() }
                        ?.let(::File),
                    // One entry per band: a coverage carries its period for the process's life,
                    // so a banded re-fetch needs a coverage — and therefore a key — per band.
                    perStream =
                        streams
                            .flatMap { stream ->
                                val tiers = stream.refetchSchedule
                                tiers.map { tier -> SyncTier.keyFor(stream.name, tiers, tier) to tier.everySeconds }
                            }.toMap(),
                ).also { it.announceUncheckedPasts(streams) }.startPeriodicFlush()
            }

        /** Retired env names, refused by name so an upgrade cannot silently drop a schedule. */
        private fun refuseRemovedEnv(env: Map<String, String>) {
            val set =
                listOf("SYNC_REFETCH_THE_PAST_SECONDS", "SYNC_FULL_RESYNC_SECONDS")
                    .filter { env[it]?.isNotBlank() == true }
            require(set.isEmpty()) {
                "router: ${set.joinToString(", ")} is set — one number used to mean two things and now means " +
                    "neither. Re-walking a relay's whole history is per STREAM (`refetchThePastSeconds` in " +
                    "sync.conf, unset meaning never, because one period cannot be right for a 130-kind content " +
                    "mirror and a five-relay bootstrap at once); how old an INTERRUPTED sweep's cursor may be and " +
                    "still resume is `SYNC_SWEEP_CURSOR_STALE_AFTER_SECONDS`. Set whichever you meant and unset this"
            }
        }
    }
}

/**
 * The leg as it goes on the wire, floored at [SyncCoverage.PLAUSIBLE_FLOOR] when it carries no
 * `since`. Apply to every filter handed to `fetchAllPages` and only those: on a negentropy leg
 * it would narrow the remote set while the local snapshot stayed wide.
 */
internal fun Filter.flooredForPaging(): Filter = if (since != null) this else copy(since = SyncCoverage.PLAUSIBLE_FLOOR)

/**
 * Whether a drained leg says anything about history: the guard between [PagedFetchResult] and
 * [SyncBands.record]. Only the leg reaching [filter]'s floor settles the past; for an age band,
 * pass the ask bounded by the band's older edge. Compared as floors: the sweep fallback materialises a null `since`.
 */
internal fun drainSettlesThePast(
    walk: PagedFetchResult?,
    leg: Filter,
    filter: Filter,
): Boolean {
    if (walk == null || !walk.drained) return false
    val legFloor = leg.since ?: Long.MIN_VALUE
    val filterFloor = filter.since ?: SyncCoverage.PLAUSIBLE_FLOOR
    return legFloor <= filterFloor
}

/**
 * [observed] plus what a drained walk of a closed [chunk] read: the whole chunk, for every kind
 * it names, events or none. An open chunk adds nothing, since its forward edge is the newest event.
 */
internal fun withDrainedWindow(
    observed: Map<Int, SyncCoverage.Span>,
    walk: PagedFetchResult,
    chunk: Filter,
    filter: Filter,
    askedAt: Long,
): Map<Int, SyncCoverage.Span> {
    if (walk.end != PagedFetchResult.End.DRAINED) return observed
    val top = drainedTop(chunk, filter, askedAt) ?: return observed
    val bottom = maxOf(chunk.since ?: SyncCoverage.PLAUSIBLE_FLOOR, SyncCoverage.PLAUSIBLE_FLOOR)
    if (bottom > top) return observed
    val window = SyncCoverage.Span(bottom, top)
    val kinds = chunk.kinds?.takeIf { it.isNotEmpty() } ?: listOf(SyncCoverage.ALL_KINDS)
    return observed + kinds.associateWith { observed[it]?.widen(window) ?: window }
}

/**
 * The newest second a drained [chunk] vouches for, held back by the landing overlap. Reaching
 * [filter]'s own past `until`, it is the ask itself: the filter matches nothing above its bound.
 */
private fun drainedTop(
    chunk: Filter,
    filter: Filter,
    askedAt: Long,
): Long? {
    val top = chunk.until ?: return null
    val landed = askedAt - VisitPool.TAIL_OVERLAP_SECONDS
    val bound = filter.until
    if (bound != null && top >= bound && bound <= landed) return askedAt
    return minOf(top, landed)
}
