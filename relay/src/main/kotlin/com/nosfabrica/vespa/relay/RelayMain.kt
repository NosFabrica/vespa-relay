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
package com.nosfabrica.vespa.relay

import com.nosfabrica.vespa.eventstore.SchemaDeploy
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.boot.Boot
import com.nosfabrica.vespa.relay.boot.buildRelay
import com.nosfabrica.vespa.relay.boot.readSettings
import com.nosfabrica.vespa.relay.boot.serve
import com.nosfabrica.vespa.relay.boot.startBanSweeper
import com.nosfabrica.vespa.relay.boot.startBlockedIdsSite
import com.nosfabrica.vespa.relay.boot.startMaintenance
import com.nosfabrica.vespa.relay.boot.startProfile
import com.nosfabrica.vespa.relay.boot.startPulseSite
import com.nosfabrica.vespa.relay.boot.startStats
import com.nosfabrica.vespa.relay.boot.startWriteLanes
import com.nosfabrica.vespa.relay.maintenance.ExpirationSweeper
import com.nosfabrica.vespa.relay.maintenance.StatsRollup
import com.nosfabrica.vespa.relay.maintenance.StatsVespa
import com.nosfabrica.vespa.relay.maintenance.deployBundledSchema
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.TrustNotice
import com.nosfabrica.vespa.relay.store.STORE_WRITERS
import com.nosfabrica.vespa.relay.store.awaitFirstLook
import com.nosfabrica.vespa.relay.store.gateDocument
import com.nosfabrica.vespa.relay.store.logStoreGate
import com.nosfabrica.vespa.relay.store.providerRefreshSeconds
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.BootTask
import com.nosfabrica.vespa.relay.util.applyQuartzLogLevel
import com.nosfabrica.vespa.relay.util.cacheDnsBriefly
import com.nosfabrica.vespa.relay.util.exitOnBootFailure
import com.nosfabrica.vespa.relay.util.loadTimeZoneRules
import com.nosfabrica.vespa.relay.util.shutdownStep
import com.nosfabrica.vespa.relay.util.stopPageStep
import com.nosfabrica.vespa.relay.util.watchForFatals
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel

/**
 * The relay process: open the store, serve the NIP-50 relay and the NIP-11 doc, and block.
 * Configured from the environment (`docs/configuration.md` lists every variable); `RELAY_URL`
 * is required. Mirroring into the same store is the sync process's job.
 */
fun main() {
    cacheDnsBriefly()
    loadTimeZoneRules()
    BootClock.main("relay")
    exitOnBootFailure()
    watchForFatals("relay")
    val env = System.getenv()
    val boot = readSettings(env)
    BootClock.mark("relay: settings read")
    val converging = deploySchema(boot)
    BootClock.mark("relay: Vespa serves the application")
    val store = openStore(boot)
    BootClock.mark("relay: store open")
    // Before the first write, the maintenance's included: see deployBundledSchema.
    if (converging?.await() == true) BootClock.mark("relay: every Vespa service runs the package")
    // The pulse page states its totals over this window, which opens with the store, not the process.
    val storeOpenedAt = System.currentTimeMillis()
    // Runs behind the server and is awaited nowhere; blocking the port on it makes a restart an outage.
    val maintenance = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    logStoreGate("relay", store, boot.gateAlarmMs, maintenance)
    if (!awaitFirstLook(store)) BootClock.mark("relay: serving with writes held — ${store.gate?.value?.writes?.detail}")
    startMaintenance(boot, store, maintenance)
    val corpusReady: suspend () -> Unit = { store.awaitCorpus(heavy = true) }
    val statsSnapshot =
        startStats(
            boot,
            maintenance,
            gate = { store.gate?.value?.let { gateDocument(it, boot.gateAlarmMs) } },
            ready = corpusReady,
        ) { StatsRollup(StatsVespa(store.engine), relayUrl = boot.endpoint.ws.url, allTimeAuthors = boot.stats.allTimeAuthors, ready = corpusReady) }
    val profile = startProfile(boot, store, maintenance)
    val servingPressure = ServingPressure(thresholdMs = boot.pressureThresholdMs)
    val lanes = startWriteLanes(boot, store, servingPressure, maintenance)
    val relay = buildRelay(boot, store, servingPressure, TrustNotice(store, maintenance), lanes)
    val sweeper = ExpirationSweeper(store, boot.expirationSweepSeconds, ready = { store.awaitCorpus(heavy = true) }).start()
    val banSweeper =
        startBanSweeper(boot) { author, onErased ->
            store.awaitCorpus(heavy = true)
            store.eraseAuthor(author, onErased)
        }
    val blockedIdsSite = startBlockedIdsSite(boot)
    applyQuartzLogLevel(env)
    val pulseSite = startPulseSite(boot, store, storeOpenedAt) { lanes.traffic(relay.served) }

    Runtime.getRuntime().addShutdownHook(
        Thread {
            // Cancelled and not waited for: an unfinished reconcile costs what it costs anyway.
            shutdownStep("cancel the maintenance", "relay") { maintenance.cancel() }
            // Before the store: the page reads counters the store is about to stop keeping.
            stopPageStep("stop the pulse page", "relay") { pulseSite?.stop(0, 0) }
            stopPageStep("stop the ban ledger's site", "relay") { blockedIdsSite?.stop(0, 0) }
            shutdownStep("stop the expiration sweeper", "relay") { sweeper.close() }
            shutdownStep("stop the ban sweeper", "relay") { banSweeper?.close() }
            shutdownStep("close the connections", "relay") { relay.close() }
            shutdownStep("drain the ingest", "relay") { lanes.drain() }
            shutdownStep("close the store", "relay") { store.close() }
        },
    )
    BootClock.mark("relay: built, starting the server")
    serve(boot, relay, store, servingPressure, statsSnapshot, profile, banSweeper)
}

/** The convergence check still running for an unchanged package, if any; see [deployBundledSchema]. */
private fun deploySchema(boot: Boot): BootTask<Boolean>? {
    if (boot.readOnly) {
        System.err.println("schema: RELAY_READ_ONLY — not deploying; waiting until an application serves at ${boot.vespaUrl} (the writing relay deploys it)")
        VespaEventStore.deploySchema(boot.vespaUrl, boot.configUrl, SchemaDeploy.AWAIT, boot.storeTuning)
        return null
    }
    if (!boot.autoDeploy) {
        System.err.println("schema: AUTO_DEPLOY=false — not deploying; Vespa serves the application package it already has")
        return null
    }
    return deployBundledSchema(boot.vespaUrl, boot.configUrl, boot.storeTuning)
}

private fun openStore(boot: Boot): VespaEventStore =
    VespaEventStore.open(
        boot.vespaUrl,
        relay = boot.endpoint.ws,
        // NIP-62: a vanish naming any name this relay answers at (RELAY_ALIASES, the onion) reached this relay.
        // An onion Tor mints after boot joins at the next restart.
        relayAliases = boot.addresses.alternates(),
        // Deployed, or deliberately not, by deploySchema above.
        schema = if (boot.readOnly) SchemaDeploy.AWAIT else SchemaDeploy.NEVER,
        readOnly = boot.readOnly,
        feedEndpoints = boot.vespa.feed,
        queryEndpoints = boot.vespa.query,
        configUrl = boot.configUrl,
        writers = STORE_WRITERS,
        providerRefreshSeconds = boot.providerRefreshSeconds,
        searchExpansion = boot.searchExpansion,
        slowQueryThresholdMillis = boot.pulse.slowReadMs,
        tuning = boot.storeTuning,
        gate = boot.storeGate,
    )
