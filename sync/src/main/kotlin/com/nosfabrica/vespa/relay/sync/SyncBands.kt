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
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.longOrNull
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

    /**
     * stream -> the relays it currently folds away, left out of the file but kept in memory so
     * an expired verdict resumes where it was. Replaced whole, never mutated, for the flusher.
     */
    private val folded = ConcurrentHashMap<String, Set<String>>()

    /**
     * The audit's own clock, advanced on every `reconciledThrough` record; quartz's `fullAt`
     * is kept across merges and only serves before the first one.
     */
    private data class VerifiedKey(
        val stream: String,
        val filter: String,
        val relay: String,
        /** The age band this clock is for, empty for an unbanded stream. Never the window, which slides with `now`. */
        val band: String = "",
    )

    private val verified = ConcurrentHashMap<VerifiedKey, Long>()

    /**
     * A band negentropy cannot verify whatever the clock says, because the relay would not open a
     * NEG-OPEN for this ask: neither complete nor incomplete. The re-fetch plane covers it meanwhile.
     */
    data class CannotReconcile(
        /** First windows refused in a row. `UNAVAILABLE` is also a failed dial, so one is not a verdict. */
        val strikes: Int,
        /** When the last was measured, so the verdict lapses and the band is tried again. */
        val at: Long,
        /** What the relay, or the transport, said. */
        val why: String,
    )

    private val cannot = ConcurrentHashMap<VerifiedKey, CannotReconcile>()

    /**
     * An ask the relay refuses as policy ([StandingRefusal]) every time it is paged: neither
     * covered nor outstanding, so the pool stops asking it until the reading lapses.
     */
    data class Unreadable(
        /** Standing refusals since the last clean read; other endings neither add nor reset. */
        val strikes: Int,
        /** When the last was measured, so the verdict lapses and the ask is tried again. */
        val at: Long,
        /** How the walk ended, in the abort vocabulary. */
        val reason: String,
        /** What the relay said, when it said anything. */
        val said: String?,
    )

    /** Keyed by the stream's name and its own filter, whatever band a refusal arrived in. */
    private val unreadableAsks = ConcurrentHashMap<VerifiedKey, Unreadable>()

    /** When each ask's audit was last claimed, complete or not. In memory only. */
    private val attempts = ConcurrentHashMap<VerifiedKey, Long>()

    /** Audits in a row that compared but could not download in full, and when the last one ended. */
    data class IncompleteAudits(
        val count: Int,
        val at: Long,
    )

    /** Persisted, so a restart does not re-run an audit its backoff is still holding off. */
    private val incomplete = ConcurrentHashMap<VerifiedKey, IncompleteAudits>()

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
        for (map in listOf(verified.keys, cannot.keys, attempts.keys, incomplete.keys, unreadableAsks.keys)) map.forEach { held += Held(it.stream, it.filter, it.relay) }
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
        for (map in listOf(verified.keys, cannot.keys, attempts.keys, incomplete.keys, unreadableAsks.keys)) map.removeIf { Held(it.stream, it.filter, it.relay) in doomed }
        changed()
        System.err.println("router: forgot ${doomed.size} band(s) no roster unit has owned for ${UnownedClock.UNOWNED_TTL_SECONDS / 86_400}d")
        return doomed.size
    }

    /**
     * The audit gate: due by [auditDueAt] and outside the attempt spacing, which grows with each
     * [noteIncompleteAudit]. True claims the attempt, so an audit that cannot complete is not retried on every visit.
     */
    fun claimAudit(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        negentropySyncThePastSeconds: Long,
        now: Long = System.currentTimeMillis() / 1000,
        band: String = "",
    ): Boolean {
        val dueAt = auditDueAt(stream, url, filter, negentropySyncThePastSeconds, band)
        if (dueAt != null && now < dueAt) return false
        val key = VerifiedKey(stream, filter.toJson(), url.url, band)
        val behind = incomplete[key]
        val last = maxOf(attempts[key] ?: 0L, behind?.at ?: 0L)
        if (now - last < attemptSpacingSeconds(negentropySyncThePastSeconds, behind?.count ?: 0)) return false
        attempts[key] = now
        return true
    }

    /** When this band's audit was last attempted, or 0. */
    fun auditAttemptedAt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
    ): Long = VerifiedKey(stream, filter.toJson(), url.url, band).let { maxOf(attempts[it] ?: 0L, incomplete[it]?.at ?: 0L) }

    /**
     * An audit that compared but left ids undownloaded: its clock stays where it was, so this
     * backs off the next attempt instead. Returns how many have ended so in a row.
     */
    fun noteIncompleteAudit(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
        at: Long = System.currentTimeMillis() / 1000,
    ): Int {
        val key = VerifiedKey(stream, filter.toJson(), url.url, band)
        val after = incomplete.compute(key) { _, was -> IncompleteAudits((was?.count ?: 0) + 1, at) }!!
        changed()
        return after.count
    }

    /**
     * When this ask's audit comes due, the one arithmetic [claimAudit] gates on and the status
     * page certifies by. Null is never audited, which is always due. Stamps nothing.
     */
    fun auditDueAt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        negentropySyncThePastSeconds: Long,
        band: String = "",
    ): Long? {
        // Only an unbanded stream falls back to the coverage's `fullAt`: bands share one coverage,
        // so its `fullAt` would hand every band the first one's clock.
        val own = verified[VerifiedKey(stream, filter.toJson(), url.url, band)]
        val clock = own ?: (if (band.isEmpty()) band(stream, url, filter)?.fullAt else null) ?: 0L
        return if (clock <= 0L) null else clock + negentropySyncThePastSeconds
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

    /**
     * One sweep of this band whose first window never reconciled. Returns the strikes so far;
     * the band only reads as impossible once they reach [STRIKES_BEFORE_IMPOSSIBLE].
     */
    fun noteCannotReconcile(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String,
        why: String,
        at: Long = System.currentTimeMillis() / 1000,
    ): Int {
        val key = VerifiedKey(stream, filter.toJson(), url.url, band)
        val after = cannot.compute(key) { _, was -> CannotReconcile((was?.strikes ?: 0) + 1, at, why) }!!
        changed()
        return after.strikes
    }

    /** A window reconciled: the band is ordinary work again, whatever the last attempts looked like. */
    fun clearCannotReconcile(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String,
    ) {
        if (cannot.remove(VerifiedKey(stream, filter.toJson(), url.url, band)) != null) changed()
    }

    /**
     * Whether negentropy cannot verify this band right now. Lapses on its own, so a relay that
     * gains NIP-77 — or was merely unreachable for an hour — is tried again without an operator.
     */
    fun cannotReconcile(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
        at: Long = System.currentTimeMillis() / 1000,
    ): Boolean {
        val state = cannot[VerifiedKey(stream, filter.toJson(), url.url, band)] ?: return false
        if (state.strikes < STRIKES_BEFORE_IMPOSSIBLE) return false
        return at - state.at < CANNOT_RECONCILE_TTL_SECONDS
    }

    /** One standing refusal of this ask. Returns the strikes so far; it reads as unreadable at [STRIKES_BEFORE_UNREADABLE]. */
    fun noteUnreadable(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        reason: String,
        said: String?,
        at: Long = System.currentTimeMillis() / 1000,
    ): Int {
        val key = VerifiedKey(stream, filter.toJson(), url.url)
        val after = unreadableAsks.compute(key) { _, was -> Unreadable((was?.strikes ?: 0) + 1, at, reason, said) }!!
        changed()
        return after.strikes
    }

    /** The ask was read to the end: whatever the relay refused before, it serves it now. */
    fun clearUnreadable(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
    ) {
        if (unreadableAsks.isEmpty()) return
        if (unreadableAsks.remove(VerifiedKey(stream, filter.toJson(), url.url)) != null) changed()
    }

    /** The standing verdict on this ask, or null while it is ordinary work. Lapses on its own, so a relay that changes policy is read again. */
    fun unreadable(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        at: Long = System.currentTimeMillis() / 1000,
    ): Unreadable? {
        if (unreadableAsks.isEmpty()) return null
        val state = unreadableAsks[VerifiedKey(stream, filter.toJson(), url.url)] ?: return null
        return state.takeIf { it.strikes >= STRIKES_BEFORE_UNREADABLE && at - it.at < UNREADABLE_TTL_SECONDS }
    }

    /** Every (stream, relay) with an ask it cannot read, to that verdict; one pass, as [cannotReconcileByUnit]. */
    fun unreadableByUnit(at: Long = System.currentTimeMillis() / 1000): Map<Pair<String, String>, Unreadable> {
        val out = HashMap<Pair<String, String>, Unreadable>()
        unreadableAsks.forEach { (key, state) ->
            if (state.strikes >= STRIKES_BEFORE_UNREADABLE && at - state.at < UNREADABLE_TTL_SECONDS) out[key.stream to key.relay] = state
        }
        return out
    }

    /**
     * Every (stream, relay) with at least one band negentropy cannot walk, to what the relay
     * said about it. Built in one pass: a per-row lookup would scan this map once per roster
     * row, and the roster is thousands of rows wide.
     */
    fun cannotReconcileByUnit(at: Long = System.currentTimeMillis() / 1000): Map<Pair<String, String>, String> {
        val out = HashMap<Pair<String, String>, String>()
        cannot.forEach { (key, state) ->
            if (state.strikes < STRIKES_BEFORE_IMPOSSIBLE) return@forEach
            if (at - state.at >= CANNOT_RECONCILE_TTL_SECONDS) return@forEach
            out[key.stream to key.relay] = state.why
        }
        return out
    }

    /** When this ask's history was last verified by a completed reconcile, or null before its first. */
    fun verifiedAt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
    ): Long? = verified[VerifiedKey(stream, filter.toJson(), url.url, band)]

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
        if (reconciledThrough != null) {
            val key = VerifiedKey(stream, filter.toJson(), url.url, band)
            verified[key] = reconciledThrough
            incomplete.remove(key)
            changed()
        }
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
        val key = VerifiedKey(stream, filter.toJson(), url.url, band)
        verified[key] = verifiedAt
        incomplete.remove(key)
        changed()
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
        val parsed =
            state.read(restore = { root -> pruned = restore(root) }, discard = ::forgetEverything)
        // A count from a parse that stopped is not a fact about the file.
        if (!parsed) return 0
        if (pruned > 0) {
            System.err.println("router: dropped $pruned pre-stream band(s) from ${file?.path} — flat keys name no stream, so nothing can ever claim them")
        }
        return pruned
    }

    /** Fills the maps from the file's root and returns how many flat pre-stream keys it skipped. */
    private fun restore(root: JsonObject): Int {
        var pruned = 0
        root.forEach { (streamOrFlatKey, v) ->
            val o = v.jsonObject
            if (streamOrFlatKey == BAND_CLOCKS) {
                readByKey(o) { key, ts -> ts.jsonPrimitive.longOrNull?.let { verified[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == UNOWNED_SINCE) {
                o.forEach { (key, byFilter) ->
                    byFilter.jsonObject.forEach { (filter, byRelay) ->
                        byRelay.jsonObject.forEach { (relay, ts) ->
                            ts.jsonPrimitive.longOrNull?.let { unowned.restore(Held(key, filter, relay), it) }
                        }
                    }
                }
                return@forEach
            }
            if (streamOrFlatKey == CANNOT_RECONCILE) {
                readByKey(o) { key, entry -> cannotOf(entry.jsonObject)?.let { cannot[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == UNREADABLE) {
                readByKey(o) { key, entry -> unreadableOf(entry.jsonObject)?.let { unreadableAsks[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == INCOMPLETE_AUDITS) {
                readByKey(o) { key, entry -> incompleteOf(entry.jsonObject)?.let { incomplete[key] = it } }
                return@forEach
            }
            // Told apart by shape: a filter is serialised JSON and can never be named `min`.
            if (o["min"] != null) {
                pruned++
                return@forEach
            }
            val restored = LinkedHashMap<SyncCoverage.BandKey, SyncCoverage.Band>()
            o.forEach { (filter, byRelay) ->
                byRelay.jsonObject.forEach { (relay, band) ->
                    bandOf(band.jsonObject)?.let { restored[SyncCoverage.BandKey(relay, filter)] = it }
                    band.jsonObject["verifiedAt"]?.jsonPrimitive?.longOrNull?.let {
                        verified[VerifiedKey(streamOrFlatKey, filter, relay)] = it
                    }
                }
            }
            if (restored.isNotEmpty()) coverage(streamOrFlatKey).restore(restored)
        }
        return pruned
    }

    /** Empties every map the file fills, so a half-read file leaves nothing behind. */
    private fun forgetEverything() {
        coverageByStream.clear()
        verified.clear()
        cannot.clear()
        unreadableAsks.clear()
        incomplete.clear()
        unowned.clear()
    }

    /** One band, as it is written. */
    private fun bandOf(
        band: SyncCoverage.Band,
        verifiedAt: Long?,
    ): JsonObject =
        buildJsonObject {
            // The outer edges across every kind, so a build without per-kind spans still parses it.
            put("min", band.minCreatedAt)
            put("max", band.maxCreatedAt)
            put("complete", band.complete)
            put("fullAt", band.fullAt)
            verifiedAt?.let { put("verifiedAt", it) }
            put(
                "spans",
                buildJsonObject {
                    band.spans.forEach { (kind, span) ->
                        put(
                            kind.toString(),
                            buildJsonObject {
                                put("min", span.min)
                                put("max", span.max)
                                put("complete", span.complete)
                            },
                        )
                    }
                },
            )
        }

    /** One band as it is written, or null for an entry too damaged to restore. */
    private fun bandOf(o: JsonObject): SyncCoverage.Band? {
        // Cut on the way in too: a file written before the cut can hold an edge past the present.
        val spans = runCatching { presentOnly(spansOf(o), System.currentTimeMillis() / 1000) }.getOrNull()?.takeIf { it.isNotEmpty() } ?: return null
        return SyncCoverage.Band(
            spans,
            o["fullAt"]?.jsonPrimitive?.longOrNull ?: 0L,
        )
    }

    /**
     * The per-kind spans. A band written before spans existed is read as one span over
     * [SyncCoverage.ALL_KINDS], and a span without `complete` inherits the band's.
     */
    private fun spansOf(o: JsonObject): Map<Int, SyncCoverage.Span> {
        val bandComplete = o["complete"]?.jsonPrimitive?.booleanOrNull ?: false
        o["spans"]?.jsonObject?.let { spans ->
            return spans.entries.associate { (kind, v) ->
                val span = v.jsonObject
                kind.toInt() to
                    SyncCoverage.Span(
                        span.getValue("min").jsonPrimitive.long,
                        span.getValue("max").jsonPrimitive.long,
                        span["complete"]?.jsonPrimitive?.booleanOrNull ?: bandComplete,
                    )
            }
        }
        return mapOf(
            SyncCoverage.ALL_KINDS to
                SyncCoverage.Span(
                    o.getValue("min").jsonPrimitive.long,
                    o.getValue("max").jsonPrimitive.long,
                    bandComplete,
                ),
        )
    }

    /** Every band this router holds, in the one shape the file holds and the status page reads. */
    internal fun snapshot(): JsonObject = state.current()

    /** The part of [snapshot] holding [held], looked up band by band: a request must not build the whole document. */
    internal fun snapshotOf(held: Collection<Held>): JsonObject =
        buildJsonObject {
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
                                        put(relay, bandOf(band, verified[VerifiedKey(stream, filter, relay)]))
                                    }
                                },
                            )
                        }
                    },
                )
            }
        }

    private fun build(): JsonObject =
        buildJsonObject {
            coverageByStream.forEach { (stream, coverage) ->
                val byFilter = LinkedHashMap<String, LinkedHashMap<String, SyncCoverage.Band>>()
                // Folded urls are skipped per entry, so a filter with every relay folded leaves no empty husk.
                val skip = folded[stream].orEmpty()
                coverage.export().forEach { (k, band) ->
                    if (k.relay in skip) return@forEach
                    byFilter.getOrPut(k.filter) { LinkedHashMap() }[k.relay] = band
                }
                // A stream that has only asked holds no bands and gets no group.
                if (byFilter.isEmpty()) return@forEach
                put(
                    stream,
                    buildJsonObject {
                        byFilter.forEach { (filter, byRelay) ->
                            put(
                                filter,
                                buildJsonObject {
                                    byRelay.forEach { (relay, band) ->
                                        put(relay, bandOf(band, verified[VerifiedKey(stream, filter, relay)]))
                                    }
                                },
                            )
                        }
                    },
                )
            }
            putBandClocks()
            putCannotReconcile()
            putUnreadable()
            putIncompleteAudits()
            putUnownedSince()
        }

    /**
     * The banded audits' clocks, in a section of their own: a band's coverage is the stream's
     * whole filter, so no per-band object exists to carry a `verifiedAt` across a restart.
     */
    private fun JsonObjectBuilder.putBandClocks() = putByKey(BAND_CLOCKS, verified.filterKeys { it.band.isNotEmpty() }) { JsonPrimitive(it) }

    /** One impossible band, as it is written. */
    private fun cannotOf(c: CannotReconcile): JsonObject =
        buildJsonObject {
            put("strikes", c.strikes)
            put("at", c.at)
            put("why", c.why)
        }

    /** One impossible band read back, or null for an entry too damaged to stand for one. */
    private fun cannotOf(o: JsonObject): CannotReconcile? {
        val strikes = o["strikes"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return CannotReconcile(strikes, at, o["why"]?.jsonPrimitive?.contentOrNull ?: "")
    }

    /** One unreadable ask, as it is written. */
    private fun unreadableOf(u: Unreadable): JsonObject =
        buildJsonObject {
            put("strikes", u.strikes)
            put("at", u.at)
            put("reason", u.reason)
            u.said?.let { put("said", it) }
        }

    /** One unreadable ask read back, or null for an entry too damaged to stand for one. */
    private fun unreadableOf(o: JsonObject): Unreadable? {
        val strikes = o["strikes"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return Unreadable(strikes, at, o["reason"]?.jsonPrimitive?.contentOrNull ?: "", o["said"]?.jsonPrimitive?.contentOrNull)
    }

    /** One audit backoff, as it is written. */
    private fun incompleteOf(c: IncompleteAudits): JsonObject =
        buildJsonObject {
            put("count", c.count)
            put("at", c.at)
        }

    /** One audit backoff read back, or null for an entry too damaged to stand for one. */
    private fun incompleteOf(o: JsonObject): IncompleteAudits? {
        val count = o["count"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return IncompleteAudits(count, at)
    }

    /**
     * The bands negentropy cannot walk, in the same stream/band/filter/relay nesting as the
     * clocks. Written apart from the coverage so a band with no coverage at all — which is
     * exactly what one of these is — still has somewhere to say so.
     */
    private fun JsonObjectBuilder.putCannotReconcile() = putByKey(CANNOT_RECONCILE, cannot) { cannotOf(it) }

    /** The asks a relay refuses as policy, so a restart does not ask each one twice more to learn it again. */
    private fun JsonObjectBuilder.putUnreadable() = putByKey(UNREADABLE, unreadableAsks) { unreadableOf(it) }

    /** The audits backing off an incomplete download, so a restart does not re-run one at once. */
    private fun JsonObjectBuilder.putIncompleteAudits() = putByKey(INCOMPLETE_AUDITS, incomplete) { incompleteOf(it) }

    /** [entries] under [section] in the stream/band/filter/relay nesting; nothing when empty. */
    private fun <T> JsonObjectBuilder.putByKey(
        section: String,
        entries: Map<VerifiedKey, T>,
        write: (T) -> JsonElement,
    ) {
        if (entries.isEmpty()) return
        put(
            section,
            buildJsonObject {
                entries.entries.groupBy { it.key.stream }.forEach { (stream, ofStream) ->
                    put(
                        stream,
                        buildJsonObject {
                            ofStream.groupBy { it.key.band }.forEach { (band, ofBand) ->
                                put(
                                    band,
                                    buildJsonObject {
                                        ofBand.groupBy { it.key.filter }.forEach { (filter, ofFilter) ->
                                            put(filter, buildJsonObject { ofFilter.forEach { put(it.key.relay, write(it.value)) } })
                                        }
                                    },
                                )
                            }
                        },
                    )
                }
            },
        )
    }

    /** The inverse of [putByKey]: every entry of a section, with the key it was filed under. */
    private fun readByKey(
        section: JsonObject,
        read: (VerifiedKey, JsonElement) -> Unit,
    ) {
        section.forEach { (stream, byBand) ->
            byBand.jsonObject.forEach { (band, byFilter) ->
                byFilter.jsonObject.forEach { (filter, byRelay) ->
                    byRelay.jsonObject.forEach { (relay, entry) -> read(VerifiedKey(stream, filter, relay, band), entry) }
                }
            }
        }
    }

    /** The unowned clocks, so a restart does not hand every orphan a fresh grace period. */
    private fun JsonObjectBuilder.putUnownedSince() {
        val stamps = unowned.stamps()
        if (stamps.isEmpty()) return
        put(
            UNOWNED_SINCE,
            buildJsonObject {
                stamps.entries.groupBy { it.key.key }.forEach { (key, ofKey) ->
                    put(
                        key,
                        buildJsonObject {
                            ofKey.groupBy { it.key.filter }.forEach { (filter, ofFilter) ->
                                put(filter, buildJsonObject { ofFilter.forEach { put(it.key.relay, it.value) } })
                            }
                        },
                    )
                }
            },
        )
    }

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

        /**
         * How long after an audit ran before the same ask may try again, whatever the outcome.
         * Floored above the revisit floor, capped so a weekly audit still retries within a shift.
         */
        internal fun attemptSpacingSeconds(negentropySyncThePastSeconds: Long): Long = (negentropySyncThePastSeconds / 4).coerceIn(900L, 21_600L)

        /** The spacing after [incompleteInARow] audits that left ids undownloaded: doubling, capped at the audit's own period. */
        internal fun attemptSpacingSeconds(
            negentropySyncThePastSeconds: Long,
            incompleteInARow: Int,
        ): Long {
            val base = attemptSpacingSeconds(negentropySyncThePastSeconds)
            if (incompleteInARow <= 0) return base
            return (base shl incompleteInARow.coerceAtMost(MAX_BACKOFF_DOUBLINGS)).coerceAtMost(maxOf(base, negentropySyncThePastSeconds))
        }

        /** Enough doublings to reach any period from the spacing's floor, few enough that the shift cannot overflow. */
        private const val MAX_BACKOFF_DOUBLINGS = 20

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

        /**
         * The band-clock section's key in the state file. `#` cannot start a HOCON key that
         * reaches us as a stream name, so it can never collide with one.
         */
        private const val BAND_CLOCKS = "#bandClocks"

        /** Where the impossible bands are written, beside [BAND_CLOCKS] and out of the url namespace. */
        private const val CANNOT_RECONCILE = "#cannotReconcile"

        /** Where the unreadable asks are written, beside [CANNOT_RECONCILE]. */
        private const val UNREADABLE = "#unreadable"

        /** Where the audit backoffs are written, beside [CANNOT_RECONCILE]. */
        private const val INCOMPLETE_AUDITS = "#incompleteAudits"

        /** Where the unowned clocks are written, out of the stream namespace like the others. */
        private const val UNOWNED_SINCE = "#unownedSince"

        /**
         * First windows a band must lose in a row before it reads as impossible. More than one,
         * because quartz's `UNAVAILABLE` is also a failed dial or a mid-reconcile silence.
         */
        const val STRIKES_BEFORE_IMPOSSIBLE = 3

        /** How long that reading stands before the band is swept again. */
        const val CANNOT_RECONCILE_TTL_SECONDS = 7L * 24 * 60 * 60

        /** Standing refusals before an ask reads as unreadable. More than one, so a relay mid-deploy is not believed. */
        const val STRIKES_BEFORE_UNREADABLE = 2

        /** How long that reading stands before the ask is paged again: one REQ a day against a policy that rarely moves. */
        const val UNREADABLE_TTL_SECONDS = 24L * 60 * 60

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
