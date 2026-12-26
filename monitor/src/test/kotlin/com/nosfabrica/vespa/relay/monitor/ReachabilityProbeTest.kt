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

import com.nosfabrica.vespa.relay.peers.TorSettings
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
import java.io.File
import java.io.IOException
import java.net.ConnectException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.security.KeyStore
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLServerSocket
import javax.net.ssl.TrustManagerFactory
import kotlin.concurrent.thread
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A host's answer is judged over every address it has, never by whichever address happened to come last. */
class ReachabilityProbeTest {
    private val url = RelayUrlNormalizer.normalize("wss://dual.example")
    private val v4 = InetAddress.getByAddress("dual.example", byteArrayOf(192.toByte(), 0, 2, 1))
    private val v6 =
        InetAddress.getByAddress(
            "dual.example",
            ByteArray(16).also {
                it[0] = 0x20
                it[1] = 0x01
                it[15] = 1
            },
        )

    private val refused = ConnectException("Connection refused")
    private val unreachableNet = ConnectException("Network is unreachable")
    private val timedOut = SocketTimeoutException("connect timed out")

    /** A probe whose resolver answers [addresses] and whose connects fail as [failures] says, per address. */
    private fun probe(
        addresses: List<InetAddress>,
        failures: Map<InetAddress, IOException?>,
        clock: () -> Long = System::currentTimeMillis,
        maxRemembered: Int = 50_000,
        onConnect: (InetSocketAddress, Int) -> Unit = { _, _ -> },
    ) = ReachabilityProbe(
        tor = null,
        resolve = { addresses.toTypedArray() },
        connect = { address, timeoutMs ->
            onConnect(address, timeoutMs)
            failures[address.address]?.let { throw it }
            Socket()
        },
        clock = clock,
        maxRemembered = maxRemembered,
    )

    private fun reach(
        addresses: List<InetAddress>,
        failures: Map<InetAddress, IOException?>,
    ) = runBlocking { probe(addresses, failures).reach(url) }

    @Test
    fun `a name that resolves inside the deployment is not connected to and earns no claim`() {
        ServerSocket(0).use { inside ->
            val probe = ReachabilityProbe(tor = null, resolve = ReachabilityProbe::publicAddresses, connect = { address, _ -> error("connected to $address") })
            assertEquals(Reach.UNEXPLAINED, runBlocking { probe.reach(NormalizedRelayUrl("ws://localhost:${inside.localPort}/")) })
        }
    }

    @Test
    fun `a url the operator named is reached inside the deployment, and its host's other urls are not`() {
        ServerSocket(0).use { inside ->
            val named = NormalizedRelayUrl("ws://localhost:${inside.localPort}/")
            val probe = ReachabilityProbe(tor = null, resolve = ReachabilityProbe::publicAddresses, anywhere = setOf(named))
            assertEquals(Reach.REACHABLE, runBlocking { probe.reach(named) })
            assertEquals(Reach.UNEXPLAINED, runBlocking { probe.reach(NormalizedRelayUrl("ws://localhost:${inside.localPort}/other")) })
        }
    }

    @Test
    fun `one address that connects makes the host reachable whatever the others said`() {
        assertEquals(Reach.REACHABLE, reach(listOf(v4, v6), mapOf(v4 to refused, v6 to null)))
        assertEquals(Reach.REACHABLE, reach(listOf(v4, v6), mapOf(v4 to unreachableNet, v6 to null)))
    }

    @Test
    fun `proof needs every address to have failed with proof`() {
        assertEquals(Reach.PROVED_UNREACHABLE, reach(listOf(v4, v6), mapOf(v4 to refused, v6 to refused)))
        // A timeout proves nothing, so it cannot be outvoted by a refusal on the other family.
        assertEquals(Reach.REACHABLE, reach(listOf(v4, v6), mapOf(v4 to timedOut, v6 to refused)))
        assertEquals(Reach.REACHABLE, reach(listOf(v6, v4), mapOf(v4 to timedOut, v6 to refused)))
    }

    @Test
    fun `our side needs every address to have failed on our side`() {
        assertEquals(Reach.TRANSPORT_DOWN, reach(listOf(v4, v6), mapOf(v4 to unreachableNet, v6 to unreachableNet)))
        // A host refusing on IPv4 and our IPv6 route missing is neither proof nor our outage, in either order.
        assertEquals(Reach.REACHABLE, reach(listOf(v4, v6), mapOf(v4 to refused, v6 to unreachableNet)))
        assertEquals(Reach.REACHABLE, reach(listOf(v6, v4), mapOf(v4 to refused, v6 to unreachableNet)))
    }

    @Test
    fun `a host no address answered within its whole window is unanswered and never proved gone`() {
        // Each connect spends the whole window it is handed, as a host that never answers makes it.
        var now = 0L
        val handed = mutableListOf<Int>()

        fun timing(addresses: List<InetAddress>) =
            runBlocking {
                handed.clear()
                probe(addresses, addresses.associateWith { timedOut }, clock = { now }) { _, timeoutMs ->
                    handed += timeoutMs
                    now += timeoutMs
                }.reach(url)
            }

        assertEquals(Reach.UNANSWERED, timing(listOf(v4)))
        // A second address could only be handed a shortened window, which is not the window the claim is about,
        // so it is not dialled for nothing: the host costs the one window it did before.
        assertEquals(Reach.REACHABLE, timing(listOf(v4, v6)))
        assertEquals(listOf(5_000), handed)
        // Beside a refusal or our own missing route, a timeout leaves the host to the dial.
        assertEquals(Reach.REACHABLE, reach(listOf(v6, v4), mapOf(v6 to unreachableNet, v4 to timedOut)))
    }

    @Test
    fun `a host is asked once a sweep for what no claim rests on, and afresh for proof`() {
        var connects = 0
        var now = 0L
        val reachable = probe(listOf(v4), mapOf(v4 to null), clock = { now }) { _, _ -> connects++ }
        runBlocking {
            reachable.reach(url)
            reachable.reach(RelayUrlNormalizer.normalize("wss://dual.example/another-path"))
        }
        assertEquals(1, connects, "every path of one host is the same socket")
        now += ReachabilityProbe.REUSE_MS
        runBlocking { reachable.reach(url) }
        assertEquals(2, connects, "a sweep later the host is asked again")

        connects = 0
        val refusing = probe(listOf(v4), mapOf(v4 to refused)) { _, _ -> connects++ }
        runBlocking { repeat(3) { assertEquals(Reach.PROVED_UNREACHABLE, refusing.reach(url)) } }
        assertEquals(3, connects, "`dead` is signed on proof, so proof is never reused")
    }

    @Test
    fun `a full cache forgets its oldest hosts, a tenth at a time, and keeps the rest`() {
        var now = 0L
        val hosts = (0..10).map { RelayUrlNormalizer.normalize("wss://h$it.example") }
        var connects = 0
        val counting = probe(listOf(v4), mapOf(v4 to null), clock = { now }, maxRemembered = 10) { _, _ -> connects++ }

        runBlocking {
            for (i in 0 until 10) {
                now++
                counting.reach(hosts[i])
            }
            // The eleventh fills it: the oldest one goes, the other nine are reused.
            now++
            counting.reach(hosts[10])
            connects = 0
            for (i in 1..10) counting.reach(hosts[i])
            assertEquals(0, connects, "a host still in the cache was asked again")
            counting.reach(hosts[0])
            assertEquals(1, connects, "the oldest host was not the one forgotten")
        }
    }

    @Test
    fun `a host with many slow addresses costs one deadline, and the untried ones prove nothing`() {
        // Each connect spends the whole timeout it is handed and is then refused.
        var now = 0L
        val handed = mutableListOf<Int>()
        val many = (1..8).map { InetAddress.getByAddress("many.example", byteArrayOf(192.toByte(), 0, 2, it.toByte())) }
        val reach =
            runBlocking {
                probe(many, many.associateWith { refused }, clock = { now }) { _, timeoutMs ->
                    handed += timeoutMs
                    now += timeoutMs
                }.reach(url)
            }
        assertTrue(handed.sum() <= ReachabilityProbe.TOTAL_TIMEOUT_MS, "the probe spent ${handed.sum()}ms across addresses")
        assertEquals(Reach.REACHABLE, reach, "addresses the deadline left untried must not be read as refusals")
    }

    @Test
    fun `a lookup failure with no reason left in it decides nothing`() {
        // The JVM answers a cached failed lookup with the bare hostname, whatever the first lookup said.
        fun lookup(e: UnknownHostException) = runBlocking { ReachabilityProbe(tor = null, resolve = { throw e }).reach(url) }

        assertEquals(Reach.UNEXPLAINED, lookup(UnknownHostException("dual.example")))
        assertEquals(Reach.PROVED_UNREACHABLE, lookup(UnknownHostException("dual.example: Name or service not known")))
        assertEquals(Reach.TRANSPORT_DOWN, lookup(UnknownHostException("dual.example: Temporary failure in name resolution")))
    }

    @Test
    fun `a lookup that outlives its clock ends within it and claims nothing`() {
        // Blocking DNS cannot be cancelled, so only a lookup bounded off the caller's thread returns on time.
        val stalled = CountDownLatch(1)
        val probe =
            ReachabilityProbe(
                tor = null,
                resolve = {
                    stalled.await(10, TimeUnit.SECONDS)
                    arrayOf(v4)
                },
                lookupMs = 100,
            )
        try {
            val startedMs = System.currentTimeMillis()
            assertEquals(Reach.UNEXPLAINED, runBlocking { probe.reach(url) }, "our resolver stalling is no proof about the relay")
            assertEquals(TlsAnswer.UNCHECKED, runBlocking { probe.tls(url) })
            assertTrue(System.currentTimeMillis() - startedMs < 5_000, "the probe waited out the resolver")
        } finally {
            stalled.countDown()
        }
    }

    private val dir =
        File.createTempFile("tls", "").also {
            it.delete()
            it.mkdirs()
        }

    @AfterTest
    fun cleanUp() {
        dir.deleteRecursively()
    }

    /** A self-signed certificate for localhost, made by the JDK's own keytool. */
    private fun keyStore(): KeyStore {
        val file = File(dir, "relay.p12")
        val keytool = File(System.getProperty("java.home"), "bin/keytool").path
        val made =
            ProcessBuilder(
                keytool,
                "-genkeypair",
                "-alias",
                "relay",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-validity",
                "2",
                "-dname",
                "CN=localhost",
                "-ext",
                "SAN=dns:localhost,ip:127.0.0.1",
                "-keystore",
                file.path,
                "-storetype",
                "PKCS12",
                "-storepass",
                PASS,
                "-keypass",
                PASS,
            ).redirectErrorStream(true).start()
        val said = made.inputStream.readAllBytes().decodeToString()
        check(made.waitFor() == 0) { "keytool failed: $said" }
        return KeyStore.getInstance("PKCS12").apply { file.inputStream().use { load(it, PASS.toCharArray()) } }
    }

    /** A TLS server presenting [store]'s certificate, handshaking every connection it takes. */
    private fun tlsServer(store: KeyStore): ServerSocket {
        val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()).apply { init(store, PASS.toCharArray()) }
        val context = SSLContext.getInstance("TLS").apply { init(keys.keyManagers, null, null) }
        val server = context.serverSocketFactory.createServerSocket(0) as SSLServerSocket
        serve(server) { (it as javax.net.ssl.SSLSocket).startHandshake() }
        return server
    }

    private fun serve(
        server: ServerSocket,
        handle: (Socket) -> Unit,
    ) {
        thread(isDaemon = true) {
            while (!server.isClosed) {
                val socket = runCatching { server.accept() }.getOrNull() ?: return@thread
                thread(isDaemon = true) { val _ = runCatching { socket.use(handle) } }
            }
        }
    }

    private fun trusting(store: KeyStore) =
        SSLContext
            .getInstance("TLS")
            .apply { init(null, TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(store) }.trustManagers, null) }
            .socketFactory

    @Test
    fun `a direct handshake tells our transport failing TLS from the server's certificate failing it`() {
        val store = keyStore()
        tlsServer(store).use { server ->
            val at = RelayUrlNormalizer.normalize("wss://localhost:${server.localPort}")
            // A certificate our trust accepts: a dial that failed TLS failed on our side.
            assertEquals(TlsAnswer.ACCEPTED, runBlocking { ReachabilityProbe(tor = null, tlsFactory = trusting(store)).tls(at) })
            // One our default trust does not: the server's own answer.
            assertEquals(TlsAnswer.REJECTED, runBlocking { ReachabilityProbe(tor = null).tls(at) })
        }
    }

    @Test
    fun `a handshake that never happened decides nothing`() {
        // A server that hangs up before any TLS is spoken is not a certificate failing.
        ServerSocket(0).use { server ->
            serve(server) { }
            val at = RelayUrlNormalizer.normalize("wss://localhost:${server.localPort}")
            assertEquals(TlsAnswer.UNCHECKED, runBlocking { ReachabilityProbe(tor = null).tls(at) })
        }
        val tor = TorTransport(TorSettings(socksHost = "127.0.0.1", socksPort = 1, routeAll = true, connectTimeoutSec = 5, maxSockets = 4), OkHttpClient())
        assertEquals(TlsAnswer.UNCHECKED, runBlocking { ReachabilityProbe(tor).tls(url) }, "a Tor-routed url cannot be checked on our direct route")
    }

    private companion object {
        const val PASS = "changeit"
    }
}
