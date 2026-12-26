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

import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.HeldDays
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.web.listenOn
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip98HttpAuth.Nip98AuthVerifier
import com.vitorpamplona.quartz.utils.Hex
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.netty.NettyApplicationEngine
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.response.header
import io.ktor.server.response.respondOutputStream
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.IOException

/** The port the ban ledger is served on, or null when it is not. Refuses one that could serve nothing. */
fun blockedIdsPortFromEnv(
    env: Map<String, String>,
    ledger: BlockedLedger?,
    relayKey: HexKey?,
): Int? {
    val port = (env.strictInt("BLOCKED_IDS_PORT", 0..65_535) ?: 0).takeIf { it > 0 } ?: return null
    if (ledger == null) error("BLOCKED_IDS_PORT=$port serves the ban ledger, and BLOCKED_IDS_DIR is unset: there is none.")
    if (relayKey == null) error("BLOCKED_IDS_PORT=$port answers only the relay's own key, and RELAY_NSEC is unset: nobody could read it.")
    return port
}

/**
 * The ban ledger for a sync that shares no disk with the relay: `GET /blocked` is the manifest, and
 * `POST /blocked/<author>/<ban>` answers a copy's lengths by day with what it lacks. Only [relayKey]
 * may read it, by NIP-98: the key the sync already writes with.
 */
internal fun Route.blockedIds(
    ledger: BlockedLedger,
    relayKey: HexKey,
    verifier: Nip98AuthVerifier = Nip98AuthVerifier(),
) {
    get("/blocked") {
        if (!call.isRelay(relayKey, verifier)) return@get
        val manifest =
            try {
                withContext(Dispatchers.IO) { ledger.manifest().toJson() }
            } catch (e: IOException) {
                return@get call.respondText("cannot read the ban ledger: ${e.javaClass.simpleName}: ${e.message}", status = HttpStatusCode.ServiceUnavailable)
            }
        call.respondText(manifest, ContentType.Application.Json)
    }
    post("/blocked/{author}/{ban}") {
        if (!call.isRelay(relayKey, verifier)) return@post
        val author = call.parameters["author"].orEmpty()
        val held = call.receiveBounded(MAX_HELD_BYTES)?.let(HeldDays::decode)
        if (!Hex.isHex64(author) || held == null) return@post call.respondText("not an author and the days held of it", status = HttpStatusCode.BadRequest)
        if (!withContext(Dispatchers.IO) { ledger.isUnder(author, call.parameters["ban"].orEmpty()) }) {
            return@post call.respondText("no longer blocked under that ban", status = HttpStatusCode.NotFound)
        }
        call.respondOutputStream(ContentType.Application.OctetStream) { withContext(Dispatchers.IO) { ledger.send(author, held, this@respondOutputStream) } }
    }
}

/** Answers the refusal itself when this is not the relay's key asking. */
private suspend fun ApplicationCall.isRelay(
    relayKey: HexKey,
    verifier: Nip98AuthVerifier,
): Boolean {
    response.header(HttpHeaders.CacheControl, "no-store")
    // The Host header names the url signed: inside a cluster only the caller knows the name it dialled.
    val url = "http://${request.headers[HttpHeaders.Host]}${request.path()}"
    val verdict = verifier.verify(request.headers[HttpHeaders.Authorization], request.httpMethod.value, url, null, acceptsAuthor = { it == relayKey })
    if (verdict is Nip98AuthVerifier.Result.Verified && verdict.pubkey == relayKey) return true
    response.header(HttpHeaders.WWWAuthenticate, "Nostr")
    respondText(
        when (verdict) {
            is Nip98AuthVerifier.Result.Malformed -> verdict.reason
            else -> "only the relay's own key may read this"
        },
        status = HttpStatusCode.Unauthorized,
    )
    return false
}

/** On its own [port], so an ingress that routes the relay's does not route this. */
fun serveBlockedIds(
    port: Int,
    ledger: BlockedLedger,
    relayKey: HexKey,
): EmbeddedServer<NettyApplicationEngine, NettyApplicationEngine.Configuration> = embeddedServer(Netty, configure = { listenOn(port) }) { routing { blockedIds(ledger, relayKey) } }.start(wait = false)

/** Every day since 1970 at 16 bytes each is a third of it. */
private const val MAX_HELD_BYTES = 1L shl 20
