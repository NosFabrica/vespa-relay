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
package com.nosfabrica.vespa.relay.boot

import com.nosfabrica.vespa.eventstore.ErasedEvent
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.maintenance.AddressKeyMover
import com.nosfabrica.vespa.relay.maintenance.BanSweeper
import com.nosfabrica.vespa.relay.maintenance.MoveFiles
import com.nosfabrica.vespa.relay.maintenance.RelayProfile
import com.nosfabrica.vespa.relay.maintenance.RelayProfilePublisher
import com.nosfabrica.vespa.relay.maintenance.StatsRollup
import com.nosfabrica.vespa.relay.maintenance.keyingStage
import com.nosfabrica.vespa.relay.maintenance.launchFtsReindex
import com.nosfabrica.vespa.relay.maintenance.launchOrphanScoreSweep
import com.nosfabrica.vespa.relay.maintenance.launchStatsRollup
import com.nosfabrica.vespa.relay.maintenance.orphanSweepDryRun
import com.nosfabrica.vespa.relay.maintenance.reconcileTrustWithRetry
import com.nosfabrica.vespa.relay.maintenance.trustVerifyRepair
import com.nosfabrica.vespa.relay.maintenance.verifyTrustOnStart
import com.nosfabrica.vespa.relay.pulse.StoreMetricsLog
import com.nosfabrica.vespa.relay.server.Nip11Info
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip11RelayInfo.Nip11RelayInformation
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonObject
import java.io.IOException
import java.util.concurrent.atomic.AtomicReference

/** The background repairs and the metrics line, each only when switched on. */
internal fun startMaintenance(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
) {
    val reindex =
        if (boot.switches.reindexFts) {
            scope.launch {
                store.awaitCorpus(heavy = true)
                launchFtsReindex(scope, store, boot.files.ftsCursor.path, boot.reindexKinds, ready = { store.awaitWritable(heavy = true) }).join()
            }
        } else {
            null
        }
    if (!boot.readOnly) launchAddressKeyMover(scope, store, MoveFiles(boot.files.addressKeys), reindex)
    scope.launch {
        store.awaitCorpus(heavy = true)
        boot.orphanSweepDryRun?.let { dryRun -> launchOrphanScoreSweep(scope, store, dryRun) }
    }
    // On by default: the page is gated, these counters are not, and a diagnostic nobody enables is missing.
    StoreMetricsLog.startLogging("relay", store, boot.switches.storeMetricsLogSeconds)
    launchTrustWork(
        scope,
        reconcile = if (boot.switches.trustReconcile) ({ reconcileTrustWithRetry(store) }) else null,
        verify = boot.trustVerifyRepair?.let { repair -> { verifyTrustOnStart(store, repair) } },
        ready = { store.awaitWritable(heavy = true) },
    )
}

/** What runs `vespa-address-keys start`, at any time while the relay is up; never beside [reindex], which rewrites the same documents. */
private fun launchAddressKeyMover(
    scope: CoroutineScope,
    store: VespaEventStore,
    files: MoveFiles,
    reindex: Job?,
) {
    val mover =
        AddressKeyMover(
            files,
            move = { onMoved -> store.migrateToAddressKeys(onMoved) },
            ready = { waitingFor ->
                if (reindex?.isActive == true) {
                    waitingFor("the full-text reindex of this boot (REINDEX_FTS_ON_START) goes first")
                    reindex.join()
                }
                if (store.gate?.value?.writes != null) waitingFor("the store holds writes")
                store.awaitWritable(heavy = true)
            },
        )
    scope.launch { mover.watch() }
    scope.launch {
        store.awaitCorpus(heavy = true)
        // A request lost with its disk leaves a move that nothing would go on with.
        val stage = runCatching { store.keyingStage() }.getOrNull()
        if (stage?.begun == true && !files.wanted) System.err.println("address keys: this store's move to address keys is UNFINISHED and nothing is asked to go on with it: run vespa-address-keys start")
    }
}

/** The trust [reconcile] once the store is [ready], then [verify]: beside it, a service the reconcile is still walking would read as drift. */
internal fun launchTrustWork(
    scope: CoroutineScope,
    reconcile: (suspend () -> Unit)?,
    verify: (suspend () -> Unit)?,
    ready: suspend () -> Unit = {},
) {
    if (reconcile == null && verify == null) return
    scope.launch {
        ready()
        if (reconcile != null) {
            println("trust: reconciling in the background — ranked search may return less until this finishes")
            val startedMs = System.currentTimeMillis()
            reconcile()
            println("trust: background reconcile finished in ${(System.currentTimeMillis() - startedMs) / 1000}s")
            BootClock.mark("relay: trust reconciled (ranked search complete)")
        }
        verify?.invoke()
    }
}

/** The `/stats.json` [rollup], computed only while the store is [ready], or a snapshot that says it is off; either carries [gate]. */
internal fun startStats(
    boot: Boot,
    scope: CoroutineScope,
    gate: () -> JsonObject? = { null },
    ready: suspend () -> Unit = {},
    rollup: () -> StatsRollup,
): StatsSnapshot {
    val charts = boot.stats.chartsSeconds
    if (boot.readOnly) {
        println("stats: RELAY_READ_ONLY — no rollup; /stats.json answers 503 and says so")
        return StatsSnapshot(gateNow = gate, offBecause = "This is a read-only instance of the relay; its corpus statistics are served by the relay that writes the store.")
    }
    if (charts == 0L) {
        println("stats: STATS_INTERVAL_SECONDS=0 — no rollup; /stats.json answers 503 and says so")
        return StatsSnapshot(gateNow = gate, offBecause = "This relay's operator has turned the corpus statistics off (STATS_INTERVAL_SECONDS=0).")
    }
    val snapshot = StatsSnapshot(gateNow = gate)
    launchStatsRollup(scope, rollup(), snapshot, charts, ready = ready)
    return snapshot
}

/** The relay's own kind 0 and 10002 when it has an identity: published at boot and on every NIP-86 rewrite. */
internal class Profile(
    private val base: Nip11Info,
    publisher: (source: () -> Nip11Info) -> RelayProfilePublisher?,
) {
    // Read by the publisher when it runs, so the newest rewrite is what gets signed.
    private val current = AtomicReference(base)
    private val publisher = publisher(current::get)

    fun publish() {
        publisher?.request()
    }

    fun rewritten(doc: Nip11RelayInformation) {
        current.set(base.copy(name = doc.name ?: base.name, description = doc.description, icon = doc.icon, banner = doc.banner))
        publish()
    }
}

internal fun startProfile(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
): Profile =
    Profile(boot.nip11) { source ->
        // A read-only relay publishes nothing, its own profile included: the writing relay's is the one.
        boot.identity?.takeUnless { boot.readOnly }?.let { RelayProfilePublisher(scope, RelayProfile(store, it, boot.endpoint.ws), source, ready = { store.awaitWritable() }) }
    }.also { it.publish() }

/** The background half of a NIP-86 pubkey ban; null where this process keeps no ban list or writes nothing. */
internal fun startBanSweeper(
    boot: Boot,
    erase: suspend (HexKey, suspend (List<ErasedEvent>) -> Unit) -> Long,
): BanSweeper? {
    if (boot.readOnly) return null
    boot.blockedIds?.let {
        try {
            it.markRelay()
        } catch (e: IOException) {
            System.err.println("relay: BLOCKED_IDS_DIR cannot be written (${e::class.simpleName}: ${e.message}), so a NIP-86 pubkey ban will erase nothing")
        }
    }
    val bans = boot.banStore
    if (bans == null) {
        boot.blockedIds?.blocked()?.takeIf { it.isNotEmpty() }?.let {
            System.err.println("relay: ${it.size} author(s) are blocked in BLOCKED_IDS_DIR and RELAY_ADMIN_PUBKEYS is unset — the relay accepts them and the sync still drops them")
        }
        return null
    }
    if (boot.blockedIds != null && boot.files.banState == null) {
        System.err.println("relay: RELAY_STATE_FILE is unset, so a restart lifts every NIP-86 ban here while the sync still drops those authors")
    }
    return BanSweeper(
        banned = { bans.listBannedPubkeys().mapTo(HashSet()) { it.first } },
        erase = erase,
        ledger = boot.blockedIds,
    ).start()
}
