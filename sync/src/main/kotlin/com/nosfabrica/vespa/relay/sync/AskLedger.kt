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

import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import java.util.concurrent.ConcurrentHashMap

/**
 * What a clock or a verdict is filed under. [filter] is the ask's own JSON, whole whatever the band.
 */
internal data class AskKey(
    val stream: String,
    val filter: String,
    val relay: String,
    /** The age band this is for, empty for an unbanded stream. Never the window, which slides with `now`. */
    val band: String = "",
)

/**
 * What is known of each ask besides the ground it covers: when its audit last ran, was tried and fell short,
 * and whether negentropy or the relay's policy rules it out. [SyncBands] holds the one instance and its file.
 */
internal class AskLedger(
    /** Called after every change the state file is owed. */
    private val changed: () -> Unit,
    /** The `fullAt` of an ask's coverage: an unbanded audit's clock before its first own one. */
    private val coverageFullAt: (stream: String, url: NormalizedRelayUrl, filter: Filter) -> Long?,
) {
    /**
     * The audit's own clock, advanced on every `reconciledThrough` record; quartz's `fullAt`
     * is kept across merges and only serves before the first one.
     */
    private val verified = ConcurrentHashMap<AskKey, Long>()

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

    private val cannot = ConcurrentHashMap<AskKey, CannotReconcile>()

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
    private val unreadableAsks = ConcurrentHashMap<AskKey, Unreadable>()

    /** When each ask's audit was last claimed, complete or not. In memory only. */
    private val attempts = ConcurrentHashMap<AskKey, Long>()

    /** Audits in a row that compared but could not download in full, and when the last one ended. */
    data class IncompleteAudits(
        val count: Int,
        val at: Long,
    )

    /** Persisted, so a restart does not re-run an audit its backoff is still holding off. */
    private val incomplete = ConcurrentHashMap<AskKey, IncompleteAudits>()

    /** A completed reconcile of this ask: its clock moves and its backoff is over. */
    fun noteVerified(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String,
        at: Long,
    ) {
        val key = AskKey(stream, filter.toJson(), url.url, band)
        verified[key] = at
        incomplete.remove(key)
        changed()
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
        val key = AskKey(stream, filter.toJson(), url.url, band)
        val behind = incomplete[key]
        val last = maxOf(attempts[key] ?: 0L, behind?.at ?: 0L)
        if (now - last < attemptSpacingSeconds(negentropySyncThePastSeconds, behind?.count ?: 0)) return false
        attempts[key] = now
        return true
    }

    /** Hands back the attempt [claimAudit] took: the audit stopped for a reason of ours, so its spacing is not owed. */
    fun releaseAttempt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
    ) {
        attempts.remove(AskKey(stream, filter.toJson(), url.url, band))
    }

    /** When this band's audit was last attempted, or 0. */
    fun auditAttemptedAt(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        band: String = "",
    ): Long = AskKey(stream, filter.toJson(), url.url, band).let { maxOf(attempts[it] ?: 0L, incomplete[it]?.at ?: 0L) }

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
        val key = AskKey(stream, filter.toJson(), url.url, band)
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
        val own = verified[AskKey(stream, filter.toJson(), url.url, band)]
        val clock = own ?: (if (band.isEmpty()) coverageFullAt(stream, url, filter) else null) ?: 0L
        return if (clock <= 0L) null else clock + negentropySyncThePastSeconds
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
        val key = AskKey(stream, filter.toJson(), url.url, band)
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
        if (cannot.remove(AskKey(stream, filter.toJson(), url.url, band)) != null) changed()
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
        val state = cannot[AskKey(stream, filter.toJson(), url.url, band)] ?: return false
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
        val key = AskKey(stream, filter.toJson(), url.url)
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
        if (unreadableAsks.remove(AskKey(stream, filter.toJson(), url.url)) != null) changed()
    }

    /** The standing verdict on this ask, or null while it is ordinary work. Lapses on its own, so a relay that changes policy is read again. */
    fun unreadable(
        stream: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        at: Long = System.currentTimeMillis() / 1000,
    ): Unreadable? {
        if (unreadableAsks.isEmpty()) return null
        val state = unreadableAsks[AskKey(stream, filter.toJson(), url.url)] ?: return null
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
    ): Long? = verified[AskKey(stream, filter.toJson(), url.url, band)]

    /** Everything held, by owner, for [SyncBands.retain]. */
    fun held(): Set<SyncBands.Held> {
        val held = HashSet<SyncBands.Held>()
        for (keys in keySets()) keys.forEach { held += SyncBands.Held(it.stream, it.filter, it.relay) }
        return held
    }

    /** Drops everything the [doomed] owners held. The caller owes the [changed]. */
    fun forget(doomed: Set<SyncBands.Held>) {
        for (keys in keySets()) keys.removeIf { SyncBands.Held(it.stream, it.filter, it.relay) in doomed }
    }

    private fun keySets() = listOf(verified.keys, cannot.keys, attempts.keys, incomplete.keys, unreadableAsks.keys)

    /** What the state file holds of this, [attempts] left out. */
    class Persisted(
        val verified: Map<AskKey, Long>,
        val cannotReconcile: Map<AskKey, CannotReconcile>,
        val unreadable: Map<AskKey, Unreadable>,
        val incompleteAudits: Map<AskKey, IncompleteAudits>,
    )

    /** Live views, not copies. */
    fun persisted() = Persisted(verified, cannot, unreadableAsks, incomplete)

    fun restore(from: Persisted) {
        // One by one: `putAll` sizes the tables for the count, which reorders the file.
        from.verified.forEach { (key, at) -> verified[key] = at }
        from.cannotReconcile.forEach { (key, verdict) -> cannot[key] = verdict }
        from.unreadable.forEach { (key, verdict) -> unreadableAsks[key] = verdict }
        from.incompleteAudits.forEach { (key, backoff) -> incomplete[key] = backoff }
    }

    companion object {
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
    }
}
