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

import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import okhttp3.Dns
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.io.DataInputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.UnknownHostException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A url read out of an event reaches public addresses only; a url the operator wrote reaches wherever it resolves. */
class PeerClientReachTest {
    private val scope = CoroutineScope(SupervisorJob())
    private val names = HashMap<String, List<InetAddress>>()
    private val asked = ConcurrentLinkedQueue<String>()
    private val dns =
        Dns { host ->
            asked += host
            names[host] ?: throw UnknownHostException(host)
        }

    /** An internal service: whoever connects is counted, and answered with [reply]. */
    private inner class Internal(
        reply: String = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    ) : AutoCloseable {
        private val server = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        val port = server.localPort
        val hits = AtomicInteger()

        init {
            thread(isDaemon = true) {
                while (true) {
                    val socket = runCatching { server.accept() }.getOrNull() ?: return@thread
                    hits.incrementAndGet()
                    socket.use {
                        val lines = it.getInputStream().bufferedReader()
                        while (lines.readLine().orEmpty().isNotEmpty()) {}
                        it.getOutputStream().write(reply.toByteArray())
                    }
                }
            }
        }

        override fun close() = server.close()
    }

    private fun peers(
        configured: Set<NormalizedRelayUrl> = emptySet(),
        tor: TorSettings? = null,
    ) = PeerClient(scope, torSettings = tor, connectionTimeoutSec = 2, configured = configured, dns = dns)

    /** What a websocket dial of [url] failed on; every server here refuses the upgrade. */
    private fun dial(
        peers: PeerClient,
        url: NormalizedRelayUrl,
    ): Throwable {
        val failure = CompletableFuture<Throwable>()
        peers.httpFor(url).newWebSocket(
            Request.Builder().url(url.url).build(),
            object : WebSocketListener() {
                override fun onFailure(
                    webSocket: WebSocket,
                    t: Throwable,
                    response: Response?,
                ) {
                    failure.complete(t)
                }
            },
        )
        return failure.get(20, TimeUnit.SECONDS)
    }

    private fun address(vararg octets: Int) = InetAddress.getByAddress(ByteArray(octets.size) { octets[it].toByte() })

    @AfterTest
    fun stop() = scope.cancel()

    @Test
    fun `a stranger's name that resolves inside the deployment is refused before a connect`() {
        val inside =
            listOf("127.0.0.1", "10.1.2.3", "172.18.0.2", "192.168.1.1", "100.64.0.1", "169.254.169.254", "0.0.0.0", "::1", "fe80::1", "fc00::1", "fd12:3456::1", "::ffff:10.0.0.1", "::ffff:169.254.169.254")
        peers().use { peers ->
            for ((i, literal) in inside.withIndex()) {
                names["evil$i.example"] = listOf(InetAddress.getByName(literal))
                val failure = dial(peers, RelayUrlNormalizer.normalize("ws://evil$i.example"))
                assertTrue(failure is UnknownHostException && "evil$i.example" in failure.message.orEmpty(), "$literal: $failure")
            }
        }
    }

    @Test
    fun `an IPv4-mapped address given as sixteen bytes is no way round`() {
        // As a resolver may hand it over: getByAddress folds it to IPv4, and the check must hold either way.
        names["mapped.example"] = listOf(address(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 10, 0, 0, 1))
        peers().use { assertTrue(dial(it, RelayUrlNormalizer.normalize("ws://mapped.example")) is UnknownHostException) }
    }

    @Test
    fun `a name with one private address among public ones is refused whole`() {
        Internal().use { inside ->
            names["mixed.example"] = listOf(InetAddress.getByName("127.0.0.1"), address(93, 184, 215, 14))
            peers().use { peers ->
                assertTrue(dial(peers, RelayUrlNormalizer.normalize("ws://mixed.example:${inside.port}")) is UnknownHostException)
            }
            assertEquals(0, inside.hits.get())
        }
    }

    @Test
    fun `a literal private host is refused though no name is looked up`() {
        Internal().use { inside ->
            peers().use { peers ->
                assertTrue(dial(peers, NormalizedRelayUrl("ws://127.0.0.1:${inside.port}/")) is UnknownHostException)
                assertTrue(dial(peers, NormalizedRelayUrl("ws://[::ffff:127.0.0.1]:${inside.port}/")) is UnknownHostException)
            }
            assertEquals(0, inside.hits.get())
        }
    }

    @Test
    fun `a url the operator wrote is dialled wherever it resolves, and only that url`() {
        Internal().use { lan ->
            names["relay"] = listOf(InetAddress.getByName("127.0.0.1"))
            val written = RelayUrlNormalizer.normalize("ws://relay:${lan.port}")
            val literal = RelayUrlNormalizer.normalize("ws://127.0.0.1:${lan.port}")
            peers(setOf(written, literal)).use { peers ->
                dial(peers, written)
                dial(peers, literal)
                assertEquals(2, lan.hits.get())
                dial(peers, RelayUrlNormalizer.normalize("ws://relay:${lan.port}/other"))
                assertEquals(2, lan.hits.get(), "a stranger's url borrowed the operator's host")
            }
        }
    }

    @Test
    fun `no websocket dial follows a redirect`() {
        Internal().use { inside ->
            Internal("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:${inside.port}/internal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").use { relay ->
                val url = RelayUrlNormalizer.normalize("ws://127.0.0.1:${relay.port}")
                peers(setOf(url)).use { dial(it, url) }
                assertEquals(1, relay.hits.get())
                assertEquals(0, inside.hits.get(), "the redirect was followed to an address nothing checked")
            }
        }
    }

    @Test
    fun `over Tor the name goes to the proxy and is never looked up here`() {
        val name = CompletableFuture<String>()
        ServerSocket(0).use { socks ->
            thread(isDaemon = true) {
                val _ =
                    runCatching {
                        socks.accept().use {
                            val input = DataInputStream(it.getInputStream())
                            input.readUnsignedByte()
                            input.readFully(ByteArray(input.readUnsignedByte()))
                            it.getOutputStream().write(byteArrayOf(5, 0))
                            input.readFully(ByteArray(3))
                            val type = input.readUnsignedByte()
                            name.complete(if (type == 3) String(ByteArray(input.readUnsignedByte()).also(input::readFully)) else "address type $type")
                        }
                    }
            }
            val tor = TorSettings("127.0.0.1", socks.localPort, routeAll = true, connectTimeoutSec = 5, maxSockets = 4)
            names["relay.example"] = listOf(InetAddress.getByName("10.0.0.1"))
            peers(tor = tor).use { dial(it, RelayUrlNormalizer.normalize("ws://relay.example")) }
            assertEquals("relay.example", name.get(10, TimeUnit.SECONDS))
            assertTrue(asked.isEmpty(), "resolved outside Tor: $asked")
        }
    }
}
