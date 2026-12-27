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

import com.nosfabrica.vespa.relay.peers.Verdict
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Dispatcher
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.ServerSocket
import java.net.SocketTimeoutException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A NIP-11 document is a stranger's JSON: every field optional, every type a suggestion. */
class RelayDocumentTest {
    /** A loopback server that reads one request and answers with [reply] [afterMs] later, or never answers when it is null. */
    private fun serve(
        reply: String?,
        closed: CompletableFuture<Unit> = CompletableFuture(),
        afterMs: Long = 0,
    ): ServerSocket {
        val server = ServerSocket(0)
        thread(isDaemon = true) {
            server.accept().use { socket ->
                val input = socket.getInputStream().bufferedReader()
                while (input.readLine().orEmpty().isNotEmpty()) {}
                if (reply != null) {
                    Thread.sleep(afterMs)
                    socket.getOutputStream().write(reply.toByteArray())
                    socket.getOutputStream().flush()
                }
                // The client hanging up is the only way out of a read that is never answered.
                val _ = runCatching { while (socket.getInputStream().read() >= 0) {} }
                closed.complete(Unit)
            }
        }
        return server
    }

    @Test
    fun `a document fetched over the wire is read`() =
        runBlocking {
            val json = """{ "software": "strfry", "supported_nips": [1, 11] }"""
            serve("HTTP/1.1 200 OK\r\nContent-Type: application/nostr+json\r\nContent-Length: ${json.length}\r\nConnection: close\r\n\r\n$json").use { server ->
                val reading = RelayDocument({ OkHttpClient() }).read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}"))

                assertEquals("strfry", reading.doc?.software)
            }
        }

    @Test
    fun `a cancelled read lets go of its connection at once rather than at its own timeout`(): Unit =
        runBlocking {
            val closed = CompletableFuture<Unit>()
            serve(reply = null, closed = closed).use { server ->
                val document = RelayDocument({ OkHttpClient() }, timeoutSeconds = 60)
                val startedMs = System.currentTimeMillis()

                assertNull(withTimeoutOrNull(300) { document.read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}")) })

                assertTrue(System.currentTimeMillis() - startedMs < 10_000, "the read outlived the caller's deadline")
                closed.get(10, TimeUnit.SECONDS)
            }
        }

    @Test
    fun `a document is not queued behind the shared client's other calls`() =
        runBlocking {
            // The mirror's live tails share this client; here one call that never answers fills it.
            val shared = OkHttpClient.Builder().dispatcher(Dispatcher().apply { maxRequests = 1 }).build()
            val json = """{ "software": "strfry" }"""
            serve(reply = null).use { tail ->
                val stuck = shared.newCall(Request.Builder().url("http://127.0.0.1:${tail.localPort}/").build())
                stuck.enqueue(
                    object : Callback {
                        override fun onFailure(
                            call: Call,
                            e: IOException,
                        ) = Unit

                        override fun onResponse(
                            call: Call,
                            response: Response,
                        ) = response.close()
                    },
                )
                try {
                    serve("HTTP/1.1 200 OK\r\nContent-Length: ${json.length}\r\nConnection: close\r\n\r\n$json").use { server ->
                        val reading = withTimeout(10_000) { RelayDocument({ shared }).read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}")) }

                        assertEquals("strfry", reading.doc?.software, "the document waited on a call that was not its own")
                    }
                } finally {
                    stuck.cancel()
                }
            }
        }

    @Test
    fun `a document queued behind a slow one still gets its whole clock`(): Unit =
        runBlocking {
            val json = """{ "software": "strfry" }"""
            val silent = serve(reply = null)
            try {
                serve("HTTP/1.1 200 OK\r\nContent-Length: ${json.length}\r\nConnection: close\r\n\r\n$json", afterMs = 500).use { answering ->
                    // One slot, held for the silent relay's whole clock; the second relay answers well within a clock of its own.
                    val document = RelayDocument({ OkHttpClient() }, timeoutSeconds = 1, outerSeconds = 10, concurrency = 1)
                    val slow = async { document.read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${silent.localPort}")) }
                    delay(100)
                    val queued = document.read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${answering.localPort}"))
                    slow.await()

                    assertEquals("strfry", queued.doc?.software, "the queue's wait was charged to the document's own clock")
                }
            } finally {
                silent.close()
            }
        }

    /** Answers one request with a redirect to [location]. */
    private fun redirecting(location: String) = serve("HTTP/1.1 301 Moved Permanently\r\nLocation: $location\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")

    @Test
    fun `a redirect on the url's own host is followed, and rtt-open is the url's own connect`(): Unit =
        runBlocking {
            val json = """{ "software": "strfry" }"""
            serve("HTTP/1.1 200 OK\r\nContent-Length: ${json.length}\r\nConnection: close\r\n\r\n$json").use { target ->
                redirecting("http://127.0.0.1:${target.localPort}/").use { server ->
                    val reading = RelayDocument({ OkHttpClient() }).read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}"))

                    assertEquals("strfry", reading.doc?.software, "the same server's redirect lost its document")
                    assertTrue(reading.openMs != null, "the url's own connect was not timed")
                }
            }
        }

    @Test
    fun `a document another host serves is not this url's`(): Unit =
        runBlocking {
            val json = """{ "software": "someone-else" }"""
            serve("HTTP/1.1 200 OK\r\nContent-Length: ${json.length}\r\nConnection: close\r\n\r\n$json").use { target ->
                redirecting("http://localhost:${target.localPort}/").use { server ->
                    val reading = RelayDocument({ OkHttpClient() }).read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}"))

                    assertNull(reading.doc, "another host's document was read as this url's")
                }
            }
        }

    @Test
    fun `a redirect to another host is not requested at all`(): Unit =
        runBlocking {
            ServerSocket(0).use { inside ->
                redirecting("http://localhost:${inside.localPort}/internal").use { server ->
                    RelayDocument({ OkHttpClient() }).read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}"))

                    inside.soTimeout = 500
                    assertFailsWith<SocketTimeoutException>("a stranger's redirect chose an address for us to connect to") { inside.accept().close() }
                }
            }
        }

    @Test
    fun `a document still waiting for a slot ends within the outer bound`() =
        runBlocking {
            val servers = (0 until 3).map { serve(reply = null) }
            try {
                // One slot, three relays that never answer: the outer bound covers the wait for the slot.
                val document = RelayDocument({ OkHttpClient() }, timeoutSeconds = 2, outerSeconds = 2, concurrency = 1)
                val startedMs = System.currentTimeMillis()
                val readings =
                    servers
                        .map { server -> async { document.read(RelayUrlNormalizer.normalize("ws://127.0.0.1:${server.localPort}")) } }
                        .awaitAll()

                assertTrue(readings.all { it.doc == null })
                assertTrue(System.currentTimeMillis() - startedMs < 4_500, "a queued read waited out the reads ahead of it and then its own clock")
            } finally {
                servers.forEach { it.close() }
            }
        }

    @Test
    fun `the four fields with somewhere to go are read, in NIP-66's spelling`() {
        val doc =
            RelayDocument.parse(
                """
                {
                  "name": "the name", "description": "not published anywhere",
                  "software": "git+https://github.com/hoytech/strfry.git", "version": "1.0.3",
                  "supported_nips": [1, 11, 50],
                  "limitation": { "auth_required": false, "payment_required": true, "min_pow_difficulty": 0, "restricted_writes": true }
                }
                """.trimIndent(),
            )!!
        assertEquals("git+https://github.com/hoytech/strfry.git", doc.software)
        assertEquals("1.0.3", doc.version)
        assertEquals(listOf(1, 11, 50), doc.supportedNips)
        // The key names the restriction, not the permission: `restricted_writes: true` is `writes`.
        assertEquals(setOf("!auth", "payment", "!pow", "writes"), doc.requirements.toSet())
        assertEquals(
            listOf("!writes"),
            RelayDocument.parse("""{ "limitation": { "restricted_writes": false } }""")!!.requirements,
        )
    }

    @Test
    fun `a limitation the document does not mention produces no claim at all`() {
        // `!payment` asserts the relay is free; a silent document asserted nothing.
        val doc = RelayDocument.parse("""{ "software": "haven", "limitation": { "auth_required": true } }""")!!
        assertEquals(listOf("auth"), doc.requirements)
    }

    @Test
    fun `min_pow_difficulty is a number, and zero is a claim rather than a silence`() {
        assertEquals(listOf("pow"), RelayDocument.parse("""{ "limitation": { "min_pow_difficulty": 28 } }""")!!.requirements)
        assertEquals(listOf("!pow"), RelayDocument.parse("""{ "limitation": { "min_pow_difficulty": 0 } }""")!!.requirements)
    }

    @Test
    fun `one malformed field does not cost us the ones beside it`() {
        val doc = RelayDocument.parse("""{ "software": "strfry", "supported_nips": ["one", 11], "limitation": [] }""")!!
        assertEquals("strfry", doc.software)
        assertEquals(listOf(11), doc.supportedNips, "the readable entries survive the unreadable one")
        assertEquals(emptyList(), doc.requirements)
    }

    @Test
    fun `a document that is not a document reads as nothing rather than throwing`() {
        // Most relays answer this ask with a homepage, a 404 body or a redirect.
        assertNull(RelayDocument.parse("<!doctype html><title>hello</title>"))
        assertNull(RelayDocument.parse(""))
        assertNull(RelayDocument.parse("[1,2,3]"))
        assertNull(RelayDocument.parse("""{ "name": "a relay with nothing we publish" }"""), "parsed, but says none of the four")
        assertNull(RelayDocument.parse("""{ "software": "" }"""), "an empty string is not a software name")
    }

    @Test
    fun `nothing in the document can reach a verdict`() {
        val fields = RelayDocument.Doc::class.members.map { it.name }.toSet()
        for (verdict in Verdict.entries) {
            assertTrue(fields.none { it.equals(verdict.value, ignoreCase = true) }, "the document must not carry `${verdict.value}`")
        }
        assertEquals(setOf("software", "version", "supportedNips", "requirements"), fields.filter { it !in OBJECT_MEMBERS }.toSet())
    }

    companion object {
        /** What every data class carries, which is not part of the shape under test. */
        private val OBJECT_MEMBERS =
            setOf("equals", "hashCode", "toString", "copy") +
                (1..8).map { "component$it" }
    }

    @Test
    fun `rtt-open is timed from the start of the attempt that connected, not the last one begun`() {
        // OkHttp starts a second address while the first is still connecting; the first may win.
        var nowNs = 0L
        val timer = RelayDocument.ConnectTimer { nowNs }
        val call = OkHttpClient().newCall(Request.Builder().url("http://dual.example/").build())
        val v6 = InetSocketAddress(InetAddress.getByAddress("dual.example", ByteArray(16).also { it[15] = 1 }), 80)
        val v4 = InetSocketAddress(InetAddress.getByAddress("dual.example", byteArrayOf(192.toByte(), 0, 2, 1)), 80)

        timer.connectStart(call, v6, Proxy.NO_PROXY)
        nowNs = 250_000_000L
        timer.connectStart(call, v4, Proxy.NO_PROXY)
        nowNs = 300_000_000L
        timer.connectEnd(call, v6, Proxy.NO_PROXY, null)

        assertEquals(300L, timer.openMs)
    }

    @Test
    fun `a document of any size makes a record of a size`() {
        val nips = (0 until 30_000).joinToString(",")
        val doc = RelayDocument.parse("""{"software":"${"s".repeat(20_000)}","version":"${"v".repeat(20_000)}","supported_nips":[1,1,1,$nips]}""")
        assertEquals((0 until RelayDocument.MAX_NIPS).toSet(), doc?.supportedNips?.toSet())
        assertEquals(RelayDocument.MAX_NIPS, doc?.supportedNips?.size)
        assertEquals(RelayDocument.MAX_FACT_CHARS, doc?.software?.length)
        assertEquals(RelayDocument.MAX_FACT_CHARS, doc?.version?.length)
    }
}
