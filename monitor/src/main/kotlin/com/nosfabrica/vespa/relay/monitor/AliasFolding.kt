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

import com.nosfabrica.vespa.relay.config.MonitorConfig
import com.nosfabrica.vespa.relay.fold.FoldReading
import com.nosfabrica.vespa.relay.fold.FoldReading.collapse
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.fold.ServerIndex
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.util.fmtDuration
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

/**
 * Which urls are one server: fingerprints the groups nothing is known about on [AliasMonitor]'s
 * schedule and publishes what that proves. Any reader collapses a candidate set off those records,
 * without a socket, through [FoldReading.readBack]. Each host is a [HostFold], asked through its
 * [HostDials] and written through the pass's one [FoldWriter].
 */
class AliasFolding(
    private val record: RelayVerdictRecord,
    private val probe: AliasProbe,
    /** The monitor's one dial gate, shared with every other pass. */
    private val gate: DialGate = DialGate(MonitorConfig.DEFAULT_DIAL_CONCURRENCY),
    /** How long a host that could not be decided is left alone. */
    private val undecidableCooldownMs: Long = DEFAULT_UNDECIDABLE_COOLDOWN_MS,
    /** Fold a group every url answered and none would serve from. */
    private val foldUnreadableGroups: Boolean = DEFAULT_FOLD_UNREADABLE_GROUPS,
    /** Where each pass reports, or null; [AliasMonitor] writes the clock to the same handle. */
    override val progress: Processors.Handle? = null,
    /** The wall clock on one verdict write. */
    private val publishDeadlineMs: Long = WriteLimits.PUBLISH_DEADLINE_MS,
    /** The urls the monitor knows, so a narrower read still takes in the other urls on each candidate's server. */
    private val world: () -> ServerIndex = { ServerIndex.EMPTY },
    /** Whether the pre-probe lets a url be fingerprinted. */
    private val canDial: suspend (NormalizedRelayUrl) -> Boolean = { true },
    /** The socket refcount; without one every fingerprint leaves a websocket behind. */
    private val sockets: Sockets = Sockets.NONE,
) : AliasMonitor.Pass {
    private val cooldowns = FoldCooldowns(undecidableCooldownMs)

    /**
     * Fingerprint every group left unresolved once [candidates] are grouped against the whole
     * recorded world, and publish what that proves. Returns how many new aliases it learned.
     */
    override suspend fun measure(
        kind: RunKind,
        candidates: List<NormalizedRelayUrl>,
    ): Int {
        if (candidates.isEmpty()) return 0
        val label = kind.label
        val startedMs = System.currentTimeMillis()

        // The store is authoritative on every pass, which is what gives its TTL its teeth.
        val held = readStanding("fold", label) { readWorld(label, candidates) }
        // The candidates, first so the caller's order holds, and every survivor a verdict names; never the urls that folded away.
        val world = (LinkedHashSet(candidates) + held.aliases.values + held.distinct).toList()
        // A sweep's world is everything the fold can be asked about; a fast-lane batch is a handful of urls.
        if (kind == RunKind.SWEEP) cooldowns.retainOnly(world.mapTo(HashSet()) { RelayAliases.hostOf(it.url) }, System.currentTimeMillis())
        if (world.size < 2) return 0
        val view = FoldReading.view(held, world)
        // With `unmeasured` after the pass it makes the card's fraction.
        val fresh = candidates.count { !view.measured(it) }

        val dialledAtMs = System.currentTimeMillis()
        val writer = FoldWriter(record, progress, publishDeadlineMs)
        val undecided = UndecidedHosts()
        // Hosts on cooldown are held back, not dropped.
        val (cooling, groups) = view.unresolved(world).partition { cooldowns.holds(RelayAliases.hostOf(it.first().url), dialledAtMs) }
        for (group in cooling) undecided.add(RelayAliases.hostOf(group.first().url), Undecided.COOLDOWN)
        val sites = SiteBudget(probe::deadlineMs)
        val hosts =
            groups
                // Widest group first, so the pass's wall clock clears the most pollution earliest.
                .sortedByDescending { it.size }
                .map { HostFold(label, view, it, HostDials(probe, gate, sockets, progress, canDial, writer::stopped, sites), writer, foldUnreadableGroups) }
        decideAll(hosts)
        // The one writer of the pass's state, after the join: each host's delta holds only what the store took.
        val after = view + hosts.map { it.learned }
        for (host in hosts) {
            host.undecided?.let { undecided.add(host.name, it) }
            cooldowns.settle(host.name, host.cooldown, dialledAtMs)
        }
        val probed = hosts.sumOf { it.dialled }
        val learned = hosts.sumOf { it.learned.folded.size }
        writer.reportUnwritten(label)
        val cleaned = if (probed > 0 || learned > 0 || progress != null) collapse(candidates, after) else null
        if (cleaned != null && (probed > 0 || learned > 0)) {
            System.err.println(
                "monitor: $label measured $probed fingerprint(s) — $learned new alias(es), " +
                    "${candidates.size} url(s) now fold onto ${cleaned.dial.size} relay(s) " +
                    "(${after.size()} known, ${cleaned.unmeasured.size} unmeasured) " +
                    "in ${fmtDuration(System.currentTimeMillis() - startedMs)}",
            )
        }
        progress?.record(
            Processors.Work(
                stream = label,
                candidates = candidates.size,
                newUrls = fresh,
                unmeasured = cleaned?.unmeasured?.size ?: candidates.size,
                dialled = probed,
                decided = learned,
                undecided = undecided.rows(),
            ),
        )
        undecided.line(label)?.let(System.err::println)
        return learned
    }

    /** Every host at once, started in order; the gate decides how many dial. */
    private suspend fun decideAll(hosts: List<HostFold>) {
        if (hosts.isEmpty()) return
        progress?.measuring(hosts.size, Processors.UNIT_HOST)
        coroutineScope {
            hosts
                .map { host ->
                    async {
                        try {
                            host.decide()
                        } finally {
                            // In the coroutine, not from `invokeOnCompletion`, which can run after the scope resumes.
                            progress?.attempted()
                        }
                    }
                }.awaitAll()
        }
    }

    /**
     * Every verdict we hold, or, when that paged walk fails, the verdicts over [candidates] and the other
     * urls on their servers: narrower, but still a read, so nothing is signed blind. Throws when both fail.
     * The fallback reads the store by `#d`, since inside a sweep [RelayVerdictRecord.load] would walk again.
     */
    private suspend fun readWorld(
        label: String,
        candidates: List<NormalizedRelayUrl>,
    ): RelayVerdictRecord.Verdicts =
        try {
            record.loadAll()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            System.err.println("monitor: fold [$label] — the walk over every verdict failed (${whyUnread(e)}); reading the candidates' own instead")
            record.loadFromStore(candidates + world().matesOf(candidates))
        }

    companion object {
        /** Far shorter than the verdict TTL: only a note that our pass could not take a measurement. */
        const val DEFAULT_UNDECIDABLE_COOLDOWN_MS = 24L * 60 * 60 * 1000

        const val DEFAULT_FOLD_UNREADABLE_GROUPS = true
    }
}
