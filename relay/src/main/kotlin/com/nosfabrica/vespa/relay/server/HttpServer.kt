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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.relay.mcp.RelayMcp
import com.nosfabrica.vespa.relay.mcp.relayMcp
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.config.defaultMaxFrameBytes
import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.nosfabrica.vespa.relay.server.config.messageBytes
import com.nosfabrica.vespa.relay.web.IconedPage
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.nosfabrica.vespa.relay.web.favicon
import com.nosfabrica.vespa.relay.web.iconOverride
import com.nosfabrica.vespa.relay.web.installPageDefaults
import com.nosfabrica.vespa.relay.web.respondPage
import com.nosfabrica.vespa.relay.web.statsDocument
import com.nosfabrica.vespa.relay.web.webModules
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip11RelayInfo.Nip11RelayInformation
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.application.ServerReady
import io.ktor.server.application.createApplicationPlugin
import io.ktor.server.application.install
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.netty.NettyApplicationEngine
import io.ktor.server.request.host
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondRedirect
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.websocket.WebSockets
import io.ktor.websocket.ChannelOverflow
import kotlinx.coroutines.sync.Semaphore
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject

/**
 * The NIP-11 relay identity served on `GET /` (Accept: application/nostr+json).
 * [selfPubkey] is the relay's own key; [contactPubkey] the admin contact key.
 */
data class Nip11Info(
    val name: String = "vespa-relay",
    val description: String? = null,
    val icon: String? = null,
    val banner: String? = null,
    val contactPubkey: String? = null,
    val selfPubkey: String? = null,
    val contact: String? = null,
    val version: String? = null,
    val postingPolicy: String? = null,
    val privacyPolicy: String? = null,
    val termsOfService: String? = null,
)

/** How the relay's websocket is served and how much of a client's input it takes. */
class WebSocketOptions(
    /** On Netty directly instead of through Ktor (NativeWebSocket.kt): the default, as it ships, so a test that does not ask runs the path operators run. */
    val native: Boolean = true,
    /** permessage-deflate (RFC 7692) on the native websocket, for a client that offers it. */
    val compression: Boolean = true,
    /** The largest message read (MAX_FRAME_BYTES), null for [defaultMaxFrameBytes]; past the engine's length, under this, one is refused by id. */
    val maxFrameBytes: Int? = null,
    /** How long the native transport holds a message that has not finished arriving. */
    val openMessageDeadlineMs: Long = OPEN_MESSAGE_DEADLINE_MS,
    val keepalive: Keepalive = Keepalive(),
    /** What the native transport's connections together may hold of what clients sent, in bytes; null for [defaultInboundBudget]. */
    val inboundBudgetBytes: Long? = null,
    /** The threads Ktor's connections take their live events on; closed with the server. */
    val ktorFanout: KtorFanout = KtorFanout.perCore(),
)

/** The markup of each page the relay serves; one left null is not served. */
class RelayPages(
    val landing: String? = null,
    val observerStats: String? = null,
    val stats: String? = null,
    val trust: String? = null,
)

/** The JSON documents the relay answers about itself. */
class RelayReports(
    /** Null, or never yet published, makes GET /stats.json a 503. */
    val stats: StatsSnapshot? = null,
    val trust: (suspend () -> JsonObject)? = null,
    val trustExplain: (suspend (String) -> JsonObject)? = null,
    /** When set, GET /pressure serves the mean read latency the sync process throttles on. */
    val pressure: ServingPressure? = null,
)

/**
 * The whole relay on [port]: the websocket and NIP-11 on `/`, the [pages] and [reports], and when set the
 * ORE-05 backend [openRanking], the Events [mcp], the HTTP commands [httpRelay] and the NIP-86 rpc [admin] on `POST /`.
 * With [wait] (the default) this blocks until the server stops.
 */
fun serveRelay(
    relay: NostrRelayServer,
    port: Int,
    nip11: Nip11Info,
    limits: RelayLimits = defaultRelayLimits(),
    socket: WebSocketOptions = WebSocketOptions(),
    supportedNips: List<Int> = BASE_SUPPORTED_NIPS,
    pages: RelayPages = RelayPages(),
    reports: RelayReports = RelayReports(),
    admin: Nip86Admin? = null,
    // When set, POST /search/pubkeys: the ORE-05 backend Brainstorm's server proxies to.
    openRanking: OpenRanking? = null,
    // When set, the Relay MCP on /mcp: tools that read through this relay's own sessions.
    mcp: RelayMcp? = null,
    // When set, a POST to the relay's URL answers one command frame without a socket (NIP-FE).
    httpRelay: HttpRelay? = null,
    // Asked per response: the hidden service can come up after this server did.
    onionLocation: () -> String? = { null },
    // Fires when a NIP-86 RPC rewrites the served document, not for the initial one.
    onInfoChanged: (Nip11RelayInformation) -> Unit = {},
    // The icon this relay serves itself, compared against the doc's icon to tell "no override".
    selfIconUrl: String? = null,
    // Once the port is bound and connections are accepted (Ktor's ServerReady), not when this is called.
    onReady: () -> Unit = {},
    wait: Boolean = true,
): EmbeddedServer<NettyApplicationEngine, NettyApplicationEngine.Configuration> {
    val effectiveNips = if (admin != null) supportedNips + 86 else supportedNips

    // Re-themed when a NIP-86 rpc changes the icon.
    val themed = mutableListOf<IconedPage>()

    fun iconed(markup: String?): IconedPage? = markup?.let { IconedPage(it, iconOverride(nip11.icon, selfIconUrl)).also(themed::add) }
    val landing = iconed(pages.landing)
    val observerStats = iconed(pages.observerStats)
    val stats = iconed(pages.stats)
    val trust = iconed(pages.trust)

    // After the pages, so the change hook can repaint the markup that links the icon.
    val info =
        MutableRelayInfo(buildRelayInfo(nip11, limits, effectiveNips)) { doc ->
            themed.forEach { it.icon(iconOverride(doc.icon, selfIconUrl)) }
            onInfoChanged(doc)
        }

    val engine: NettyApplicationEngine.Configuration.() -> Unit = {
        connector { this.port = port }
        if (socket.native) {
            val frames = InboundLimits((socket.maxFrameBytes ?: defaultMaxFrameBytes(limits)).toLong(), limits.maxMessageLength?.let { it * 3L })
            val budget = ProcessBudget(socket.inboundBudgetBytes ?: defaultInboundBudget(limits))
            val inbound = NativeInbound(frames, limits.maxMessageLength, socket.openMessageDeadlineMs, socket.keepalive, budget)
            channelPipelineConfig = { installNativeWebSocket(relay, inbound, onionLocation, socket.compression) }
        }
    }
    return embeddedServer(Netty, configure = engine) {
        monitor.subscribe(ServerReady) { onReady() }
        monitor.subscribe(ApplicationStopped) { socket.ktorFanout.close() }
        installPageDefaults()

        // A response hook, not a route: clients record Onion-Location off any response,
        // including the websocket handshake. A request that arrived on the .onion gets none.
        install(
            createApplicationPlugin("OnionLocation") {
                onCall { call ->
                    if (call.request.host().endsWith(".onion", ignoreCase = true)) return@onCall
                    onionLocation()?.let { call.response.header(ONION_LOCATION, it) }
                }
            },
        )

        install(WebSockets) {
            // The route keeps the connection alive itself (nostrRelay): Ktor's pinger hears pongs only behind commands.
            pingPeriodMillis = 0
            // Ktor's reader allocates a frame's declared length from its header and cannot stream a message, so
            // past the engine's length it refuses (1009) instead of answering by id, as the native transport does.
            maxFrameSize = messageBytes(limits)
            // Ktor's default reads frames ahead without bound; this holds a socket's reads behind the route's.
            channels { incoming = bounded(KTOR_FRAMES_AHEAD, ChannelOverflow.SUSPEND) }
        }
        routing {
            nostrRelay(relay, socket.keepalive, socket.ktorFanout)
            get("/") {
                val accept = call.request.headers["Accept"] ?: ""
                if (accept.contains("application/nostr+json")) {
                    call.respondText(info.nip11Json(), NOSTR_JSON)
                } else {
                    landing?.let { call.respondPage(it.page) }
                        ?: call.respondText("${nip11.name} - a NIP-50 search relay; connect a WebSocket here.")
                }
            }
            webModules()
            // Asked per request: a NIP-86 rpc can change the icon while the server runs.
            favicon { iconOverride(info.get().icon, selfIconUrl) }
            // Shape only; the page decodes the identifier. Not a catch-all, so a typo stays a 404.
            landing?.let { page ->
                get("/{nip19}") {
                    if (NIP19_PATH.matches(call.parameters["nip19"] ?: "")) {
                        call.respondPage(page.page)
                    } else {
                        call.respond(HttpStatusCode.NotFound)
                    }
                }
            }
            // Public, like the stats pages. `samples` is capped at the gate it answers,
            // so polling it cannot yield the relay's queries per second.
            reports.pressure?.let { p ->
                get("/pressure") { call.respondText(pressureDocument(p, relay).toString(), ContentType.Application.Json) }
            }
            observerStats?.let { page ->
                get("/observer_stats.html") { call.respondPage(page.page) }
            }
            corpusStats(stats, reports.stats)
            trustHealth(trust, reports.trust, reports.trustExplain?.let(::ExplainGate))
            openRanking?.let { openRanking(it) }
            mcp?.let { relayMcp(it) }
            relayPosts(commands = httpRelay?.let { httpRelayAnswer(relay, it) }, rpc = admin?.let { nip86Answer(it, info) })
        }
    }.start(wait = wait)
}

/** `GET /pressure`: the mean read latency the sync throttles on, and the serving gates' counters. */
private fun pressureDocument(
    pressure: ServingPressure,
    relay: NostrRelayServer,
): JsonObject =
    buildJsonObject {
        put("meanMs", pressure.meanMs())
        put("samples", pressure.sampleCount().coerceAtMost(ServingPressure.MIN_SAMPLES.toLong()))
        putJsonObject("liveGate") {
            put("failed", relay.liveGateFailed)
            put("shed", relay.liveGateShed)
        }
        put("racedAccepts", relay.racedAccepts)
        putJsonObject("publishes") {
            put("held", relay.publishGate.held)
            put("waited", relay.publishGate.waited)
        }
        putJsonObject("replays") {
            put("running", relay.replayGate.running)
            put("waiting", relay.replayGate.waiting)
            put("waited", relay.replayGate.waited)
            put("refused", relay.replayGate.refused)
        }
    }

/**
 * Frames Ktor may queue in each of its two raw incoming channels. With the frame its reader is collecting (a
 * buffer of the largest declared length, kept for the connection), the one its forwarding coroutine holds and
 * the message the route is joining, a Ktor connection holds about five messages of up to the engine's length
 * in bytes, on top of its inbox.
 */
private const val KTOR_FRAMES_AHEAD = 1

/** Spelled as the Tor Project spells it; readers compare case-insensitively. */
private const val ONION_LOCATION = "Onion-Location"

private val NOSTR_JSON = ContentType.parse("application/nostr+json")

/**
 * `GET /stats.html` and `GET /stats.json`: the corpus statistics page and the document it charts.
 * Public: every field is a fact about stored events, and nothing about clients belongs in it.
 */
internal fun Route.corpusStats(
    page: IconedPage?,
    snapshot: StatsSnapshot?,
) {
    page?.let {
        get("/stats.html") { call.respondPage(it.page) }
        // The old per-kind count page is bookmarked and linked; its table moved here.
        get("/kind_stats.html") { call.respondRedirect("/stats.html", permanent = true) }
    }
    statsDocument(snapshot)
}

/**
 * `GET /trust.html`, `/trust.json` and `/trust/explain/{pubkey}`: whether ranked search works here,
 * and if not which part of the trust projection is incomplete. Public: every field is a count, a
 * phase or a query shape, and `explain` is about the projection, not the person (docs/decisions).
 */
internal fun Route.trustHealth(
    page: IconedPage?,
    document: (suspend () -> JsonObject)?,
    explain: ExplainGate?,
) {
    page?.let { get("/trust.html") { call.respondPage(it.page) } }
    document?.let { doc ->
        get("/trust.json") { call.respondText(doc().toString(), ContentType.Application.Json) }
    }
    explain?.let { gate ->
        get("/trust/explain/{pubkey}") {
            val answer = gate.answer(call.parameters["pubkey"].orEmpty())
            if (answer == null) {
                call.response.header(HttpHeaders.RetryAfter, "1")
                call.respondText("""{"ok":false,"error":"busy; retry"}""", ContentType.Application.Json, HttpStatusCode.ServiceUnavailable)
            } else {
                call.respondText(answer.toString(), ContentType.Application.Json)
            }
        }
    }
}

/**
 * `explain` for anonymous callers: one store read per pubkey per [ttlMillis], at most [maxInFlight]
 * at once; [answer] is null when every slot is taken. Only a well-formed key's `ok` answer is cached.
 */
internal class ExplainGate(
    private val ask: suspend (String) -> JsonObject,
    private val maxInFlight: Int = 4,
    private val ttlMillis: Long = 30_000,
    private val maxEntries: Int = 1_024,
    private val now: () -> Long = System::currentTimeMillis,
) {
    private class Cached(
        val answer: JsonObject,
        val at: Long,
    )

    private val slots = Semaphore(maxInFlight)

    // Access-ordered, so the bound evicts the least recently asked.
    private val cache = LinkedHashMap<String, Cached>(16, 0.75f, true)

    suspend fun answer(pubkey: String): JsonObject? {
        val key = pubkey.lowercase().takeIf { HEX64.matches(it) }
        key?.let { k -> synchronized(cache) { cache[k]?.takeIf { now() - it.at < ttlMillis } }?.let { return it.answer } }
        if (!slots.tryAcquire()) return null
        val answer =
            try {
                ask(key ?: pubkey)
            } finally {
                slots.release()
            }
        // A failure is the engine's state, not the pubkey's: the next ask reads again.
        if (answer["ok"]?.jsonPrimitive?.booleanOrNull == false) return answer
        key?.let { k ->
            synchronized(cache) {
                cache[k] = Cached(answer, now())
                while (cache.size > maxEntries) cache.remove(cache.keys.first())
            }
        }
        return answer
    }

    private companion object {
        val HEX64 = Regex("^[0-9a-f]{64}$")
    }
}

/**
 * A path segment shaped like a NIP-19 identifier: no length cap (relay hints exceed bech32's 90),
 * no checksum (the page verifies it), and case-insensitive because bech32 permits all-uppercase.
 */
private val NIP19_PATH = Regex("^(npub|nprofile|note|nevent|naddr)1[02-9ac-hj-np-z]+$", RegexOption.IGNORE_CASE)

/** The live NIP-11 document, rewritten by NIP-86 admin RPCs. */
internal class MutableRelayInfo(
    initial: Nip11RelayInformation,
    // Runs on the RPC's thread; a listener that publishes launches its work elsewhere.
    private val onChange: (Nip11RelayInformation) -> Unit = {},
) : com.vitorpamplona.quartz.nip86RelayManagement.server.Nip86Server.InfoHolder {
    @Volatile private var current: Nip11RelayInformation = initial

    // Serialized on change, not per request: every connecting client fetches this.
    @Volatile private var currentJson: String = initial.toJson()

    fun nip11Json(): String = currentJson

    override fun get(): Nip11RelayInformation = current

    override fun set(info: Nip11RelayInformation) {
        current = info
        currentJson = info.toJson()
        onChange(info)
    }
}
