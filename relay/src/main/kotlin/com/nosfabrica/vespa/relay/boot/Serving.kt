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

import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.maintenance.BanSweeper
import com.nosfabrica.vespa.relay.maintenance.StatsVespa
import com.nosfabrica.vespa.relay.mcp.EventGroupings
import com.nosfabrica.vespa.relay.mcp.McpConfig
import com.nosfabrica.vespa.relay.mcp.RelayMcp
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.PulseDocument
import com.nosfabrica.vespa.relay.pulse.StoreTraffic
import com.nosfabrica.vespa.relay.server.ConnectionCountListener
import com.nosfabrica.vespa.relay.server.MirrorDeleteHandler
import com.nosfabrica.vespa.relay.server.MirrorLane
import com.nosfabrica.vespa.relay.server.Nip86Admin
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.nosfabrica.vespa.relay.server.OpenRanking
import com.nosfabrica.vespa.relay.server.ProtectedEventAnswer
import com.nosfabrica.vespa.relay.server.PublisherLane
import com.nosfabrica.vespa.relay.server.RelayPages
import com.nosfabrica.vespa.relay.server.RelayReports
import com.nosfabrica.vespa.relay.server.TrustDocument
import com.nosfabrica.vespa.relay.server.TrustNotice
import com.nosfabrica.vespa.relay.server.WebSocketOptions
import com.nosfabrica.vespa.relay.server.serveBlockedIds
import com.nosfabrica.vespa.relay.server.serveRelay
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.nosfabrica.vespa.relay.web.pageWithSyncUrl
import com.nosfabrica.vespa.relay.web.servePulseSite
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerListener

/** The relay over [store], its publishes through [lanes], answering the sync's delete hook where it writes. */
internal fun buildRelay(
    boot: Boot,
    store: VespaEventStore,
    pressure: ServingPressure,
    trustNotice: TrustNotice,
    lanes: WriteLanes,
): NostrRelayServer =
    NostrRelayServer(
        store = store,
        servingPressure = pressure,
        relayUrl = boot.endpoint.ws,
        onAuthenticated = trustNotice::check,
        alsoServedAt = boot.addresses::alternates,
        listener = if (boot.switches.logConnections) ConnectionCountListener() else RelayServerListener.None,
        limits = boot.limits,
        negentropySettings = boot.negentropy,
        banStore = boot.banStore,
        pubkeyAllow = boot.pubkeyAllow,
        pubkeyDeny = boot.pubkeyDeny,
        kindAllow = boot.kindAllow,
        kindDeny = boot.kindDeny,
        rejectFutureSeconds = boot.rejectFutureSeconds,
        requireReadLens = boot.requireReadLens,
        searchConcurrencyPerConnection = boot.searchConcurrency,
        replays = boot.replays,
        ingestBatch = boot.ingest.batch,
        ingest = lanes.publish,
        mirrorLane = lanes.mirror?.let { pipeline -> boot.identity?.let { MirrorLane(it.pubKey, pipeline) } },
        publisherLane = lanes.publisher?.let { pipeline -> boot.publisherIngest?.let { PublisherLane(it.pubkeys, pipeline) } },
        publishSlots = boot.publishSlots,
        readOnly = boot.readOnly,
        storeGate = store.gate?.let { gate -> { gate.value } },
    ).also { relay ->
        // The retraction audit's deletes, from a sync that forwards here; see MirrorDelete.
        if (!boot.readOnly) {
            boot.identity?.let {
                relay.eventCommandHandler =
                    ProtectedEventAnswer(
                        next = MirrorDeleteHandler(it.pubKey, purge = { filter -> store.delete(filter) }),
                        mirrored = relay.protectedUpdates(it.pubKey),
                    )
            }
        }
    }

/** Administrators only, on its own port: the pulse names the lenses and terms driving the load. */
internal fun startPulseSite(
    boot: Boot,
    store: VespaEventStore,
    storeOpenedAt: Long,
    traffic: () -> StoreTraffic?,
) = boot.pulse.guard?.let { guard ->
    val pulse = boot.pulse
    val page = resourceText("/pulse.html") ?: error("pulse.html is missing from the :web jar — no pulse page can be served.")
    servePulseSite(
        port = pulse.port,
        page = page,
        guard = guard,
        public = pulse.public,
        document =
            PulseDocument.reader(
                store,
                startedAtMillis = storeOpenedAt,
                title = "Eventstore pulse — relay",
                scope = "The serving relay's own store: what reads cost, what the engine did, and what the write path is waiting on.",
                clientDerived = pulse.clientDetail,
                gateAlarmMillis = boot.gateAlarmMs,
                traffic = traffic,
            ),
        icon = pulse.icon,
    ).also {
        println(
            "vespa-relay pulse page on http://localhost:${pulse.port}/  [${boot.adminPubkeys.size} admin key(s)" +
                (if (pulse.clientDetail) ", client detail ON" else "") + "]",
        )
    }
}

/** After [startBanSweeper], which marks the ledger: unmarked, it is refused rather than served as nobody blocked. */
internal fun startBlockedIdsSite(boot: Boot) =
    boot.blockedIdsPort?.let { port ->
        serveBlockedIds(port, boot.blockedIds!!, boot.identity!!.pubKey).also {
            println("vespa-relay ban ledger on http://localhost:$port/blocked  [the relay's own key only]")
        }
    }

/** Serves the relay on its port and blocks. */
internal fun serve(
    boot: Boot,
    relay: NostrRelayServer,
    store: VespaEventStore,
    pressure: ServingPressure,
    statsSnapshot: StatsSnapshot,
    profile: Profile,
    banSweeper: BanSweeper?,
) {
    val admin =
        boot.banStore?.takeUnless { boot.readOnly }?.let {
            Nip86Admin(
                banStore = it,
                adminPubkeys = boot.adminPubkeys,
                relayHttpUrl = boot.endpoint.http,
                // Banning a source also drops what it already published.
                purge = { filter -> if (banSweeper != null) banSweeper.purge(filter) { store.delete(it) } else store.delete(filter) },
            )
        }
    serveRelay(
        relay = relay,
        port = boot.port,
        nip11 = boot.nip11,
        limits = boot.limits,
        socket = WebSocketOptions(compression = boot.websocketCompression, maxFrameBytes = boot.maxFrameBytes),
        pages =
            RelayPages(
                landing = resourceText("/index.html")?.let { pageWithSyncUrl(it, boot.syncPublicUrl) },
                observerStats = resourceText("/observer_stats.html"),
                stats = resourceText("/stats.html"),
                // Public on purpose (docs/decisions/relay-server.md); the pulse's gate is for what people searched for.
                trust = resourceText("/trust.html"),
            ),
        reports =
            RelayReports(
                stats = statsSnapshot,
                trust = TrustDocument.reader(store, "This relay's trust projection"),
                trustExplain = { key -> TrustDocument.explain(store, key) },
                pressure = pressure,
            ),
        admin = admin,
        // The doc is the kind 0's source: a NIP-86 rewrite republishes it, clearing what the doc dropped.
        onInfoChanged = profile::rewritten,
        onionLocation = boot.addresses::onionLocation,
        openRanking = boot.openRanking?.let { config -> OpenRanking(store::scoredProfileSearch, config, pressure = pressure) },
        mcp = boot.mcp?.let { config -> relayMcp(boot, config, relay, store, pressure) },
        selfIconUrl = boot.endpoint.selfIconUrl,
        httpRelay = boot.httpRelay,
        // Once the port is bound: printed before the server started, this line claimed a port that
        // refused connections for another second or more.
        onReady = {
            BootClock.mark("relay: accepting connections (REQ, EVENT, NIP-11)")
            println(
                "vespa-relay listening on :${boot.port}  (vespa ${boot.vespaUrl}, relay ${boot.endpoint.ws})" +
                    (if (admin != null) "  [NIP-86 admin: ${boot.adminPubkeys.size} key(s)]" else ""),
            )
        },
    )
}

/** The Relay MCP over [relay]'s sessions, its groupings through the store's metered seam under their own time limit. */
private fun relayMcp(
    boot: Boot,
    config: McpConfig,
    relay: NostrRelayServer,
    store: VespaEventStore,
    pressure: ServingPressure,
): RelayMcp =
    RelayMcp(
        config = config,
        relay = relay,
        defaultLimit = boot.limits.defaultLimit ?: boot.limits.maxLimit ?: DEFAULT_PAGE,
        maxLimit = boot.limits.maxLimit ?: Int.MAX_VALUE,
        // The 20 s is EventGroupings' answer; the engine stops just past it, so a grouping nobody waits for holds its slots no longer.
        groupings = StatsVespa(store.engine, requestTimeout = EventGroupings.LINGER, logDetail = false, engineTimeout = EventGroupings.ENGINE_LIMIT),
        expansionPerRead = boot.searchExpansion.takeIf { it.enabled }?.maxPerRequest ?: 0,
        // What TrustNotice tells a websocket reader at sign-in, asked here only behind an empty ranked answer.
        trustChain = { observer -> store.lensOf(observer) },
        profiles = store::scoredProfileSearch,
        pressure = pressure,
    ).also {
        println("vespa-relay MCP at ${config.publicUrl}  [${config.concurrency} slot(s)]")
    }

/** A REQ's page when the limits name none, as the engine serves one. */
private const val DEFAULT_PAGE = 500

/** A bundled classpath resource, or null if it isn't there. */
private fun resourceText(path: String): String? = object {}.javaClass.getResource(path)?.readText()
