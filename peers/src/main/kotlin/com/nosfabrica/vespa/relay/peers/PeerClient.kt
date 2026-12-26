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
package com.nosfabrica.vespa.relay.peers

import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.RelayLogger
import com.vitorpamplona.quartz.nip01Core.relay.client.auth.RelayAuthenticator
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.MessageDecoder
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BasicOkHttpWebSocket
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BoundedDns
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.SurgeDns
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.utils.Log
import com.vitorpamplona.quartz.utils.LogLevel
import com.vitorpamplona.quartz.utils.okhttp.publicAddressesOnly
import kotlinx.coroutines.CoroutineScope
import okhttp3.Dispatcher
import okhttp3.Dns
import okhttp3.OkHttpClient
import java.time.Duration
import java.util.concurrent.Executors

/**
 * How this process talks to other relays: one websocket client, one socket budget, one Tor
 * transport, one NIP-42 answer, shared by everything the process dials so [RelaySockets] has one
 * pool to count. The owner calls [connect] once everything is registered and [close] after its work stops.
 */
class PeerClient(
    private val scope: CoroutineScope,
    /**
     * Answers NIP-42 challenges from upstreams that gate reads behind AUTH. Null is the
     * anonymous deployment, where a gated relay looks exactly like an empty one.
     */
    signer: NostrSigner? = null,
    /** `SYNC_TOR_SOCKS`: the proxy `.onion` upstreams are dialled through. Null drops `.onion` urls at discovery. */
    torSettings: TorSettings? = null,
    /** `SYNC_WIRE_LOG`: "" (errors only) / "sent" / "full". */
    wireLogMode: String = "",
    /** How long a dial may take before it is a failure. */
    connectionTimeoutSec: Long = 10,
    /** How every upstream frame is read. */
    decoder: MessageDecoder = MessageDecoder.Default,
    /** The owning process's log prefix: `router` for the sync, `monitor` for the monitor. */
    private val logPrefix: String = "router",
    /** Which relays [signer] answers challenges on; null answers every one. */
    authGate: AuthGate? = null,
    /** Urls the operator named, dialled wherever they resolve. Any other is a stranger's, and reaches public addresses only. */
    private val configured: Set<NormalizedRelayUrl> = emptySet(),
    dns: Dns = relayDns(),
) : AutoCloseable {
    private val okhttp = relayHttpBuilder(connectionTimeoutSec, dns).build()

    // Not direct-only: that sets a proxy of its own, which would outrank the Tor client's selector.
    private val publicOnly = okhttp.newBuilder().publicAddressesOnly(false, null, dns).build()

    /**
     * Calls running against [MAX_CONCURRENT_SOCKETS] and calls queued behind it; `queued` above
     * zero is the one direct sign the dispatcher is the constraint. Clearnet only.
     */
    fun socketLoad() = SocketLoad(okhttp.dispatcher.runningCallsCount(), okhttp.dispatcher.queuedCallsCount())

    /** See [socketLoad]. */
    class SocketLoad(
        val running: Int,
        val queued: Int,
    )

    /** The Tor client, when there is one, and which urls it takes. */
    val tor = torSettings?.let { TorTransport(it, publicOnly) }

    /** The OkHttp client that can reach [url], for dials outside quartz's websocket path too. */
    fun httpFor(url: NormalizedRelayUrl): OkHttpClient =
        when {
            tor?.routes(url) == true -> tor.clientFor(url)
            url in configured -> okhttp
            else -> publicOnly
        }

    val client = NostrClient(BasicOkHttpWebSocket.Builder { url -> httpFor(url) }, scope, decoder)

    // NIP-42: an unanswered challenge looks exactly like an empty relay, unless [authGate] keeps it unanswered.
    private val responder = signer?.let { GatedResponder(client, scope, it, authGate) }
    private val authenticator: RelayAuthenticator? = responder?.authenticator

    /** Wire logging. Errors (NOTICE, CLOSED, failed sends) are always on; `sent`/`full` add more. */
    private val wireLog =
        when (wireLogMode) {
            "full", "sent" -> {
                // The sent/received lines are DEBUG; without lowering the floor the switch prints nothing.
                if (Log.minLevel > LogLevel.DEBUG) {
                    Log.minLevel = LogLevel.DEBUG
                    System.err.println(
                        "$logPrefix: SYNC_WIRE_LOG=$wireLogMode lowered the quartz log floor to DEBUG — this is verbose",
                    )
                }
                RelayLogger(client, debugSending = true, debugReceiving = wireLogMode == "full")
            }

            else -> {
                RelayLogger(client, debugSending = false, debugReceiving = false)
            }
        }

    fun connect() {
        client.connect()
    }

    /** Say at boot whether the configured Tor proxy is answering. */
    fun announceTor() {
        tor?.let {
            val reach = if (it.socksAnswers()) "answering" else "NOT answering — .onion relays will be skipped until it does"
            System.err.println(
                "$logPrefix: tor SOCKS ${it.settings.socksAddress} $reach" +
                    (if (it.settings.routeAll) "; SYNC_TOR_ALL is on — EVERY upstream goes through it" else " (.onion upstreams only)"),
            )
        }
    }

    /** Stop dialling. Called after the owner's own scopes are cancelled. */
    override fun close() {
        val _ = runCatching { authenticator?.destroy() }
        val _ = responder?.listener?.let { runCatching { client.removeConnectionListener(it) } }
        val _ = runCatching { client.close() }
        val _ =
            runCatching {
                okhttp.dispatcher.executorService.shutdown()
                okhttp.connectionPool.evictAll()
            }
    }

    companion object {
        /** Above every prime relay held live at once; each open socket is also one (virtual) reader thread. */
        const val MAX_CONCURRENT_SOCKETS = 4096
        const val MAX_CONCURRENT_SOCKETS_PER_HOST = 20

        /** A dead path is noticed between one and two intervals after it goes quiet. */
        const val PING_SECONDS = 30L

        /** Names resolved at once; a resolver handed the whole fleet in one burst drops a share of it. */
        const val MAX_CONCURRENT_LOOKUPS = 64

        /**
         * The clearnet client every upstream dial goes through. An open websocket holds a
         * dispatcher slot and a thread for its whole life, so the budget must exceed every socket
         * held live, and the threads are virtual: the dispatcher starts one inside each dial's
         * caller, and a platform thread's start serialized a fleet's dials behind it.
         */
        fun relayHttpBuilder(
            connectionTimeoutSec: Long,
            dns: Dns,
        ): OkHttpClient.Builder =
            OkHttpClient
                .Builder()
                .dispatcher(
                    Dispatcher(Executors.newVirtualThreadPerTaskExecutor()).apply {
                        maxRequests = MAX_CONCURRENT_SOCKETS
                        maxRequestsPerHost = MAX_CONCURRENT_SOCKETS_PER_HOST
                    },
                )
                // The ping surfaces half-open connections as a failed pong, which routes into quartz's reconnect.
                .pingInterval(Duration.ofSeconds(PING_SECONDS))
                .connectTimeout(connectWindow(connectionTimeoutSec))
                // A relay is dialled where its url says: a redirect may name any address, unchecked.
                .followRedirects(false)
                .followSslRedirects(false)
                // A SOCKS proxy is handed the name unresolved, so the Tor client inheriting this still resolves inside Tor.
                .dns(dns)

        /** [seconds] as OkHttp takes it: a timeout past what its millisecond counter holds is refused at the first build. */
        fun connectWindow(seconds: Long): Duration = Duration.ofSeconds(seconds.coerceAtMost(Int.MAX_VALUE / 1000L))

        /** Cached past the JVM's 30s so a reconnect storm resolves nothing, and bounded for the cold start. */
        fun relayDns(maxConcurrentLookups: Int = MAX_CONCURRENT_LOOKUPS): Dns = SurgeDns(BoundedDns(Dns.SYSTEM, maxConcurrentLookups))
    }
}
