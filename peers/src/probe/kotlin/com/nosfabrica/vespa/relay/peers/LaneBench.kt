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

import com.nosfabrica.vespa.relay.identity.RelayIdentity
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.junit.jupiter.api.Assumptions.abort
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread
import kotlin.math.ceil
import kotlin.test.Test

/**
 * A bulk publisher beside a client load, on whichever lane the publisher's key gets it: one observer's `BENCH_BULK` score
 * cards (kind 30382, one provider key their kind 10040 names), then all of them re-signed, `BENCH_PASSES` times over `BENCH_BULK_SOCKETS` connections with `BENCH_BULK_INFLIGHT` unanswered on each, while
 * `BENCH_CLIENTS` connections each publish a note every `BENCH_CLIENT_EVERY_MS`, or when the last one is answered if that
 * is later: a paced load, so a lane that treats clients better is not charged for the notes it lets them write. `BENCH_PUBLISHER_NSEC` signs the
 * publisher in; unset, it does not. With no bulk the clients run for `BENCH_SECONDS`.
 * Asserts nothing; prints `LANE-BENCH` lines. Skipped unless `BENCH_RELAY_URL` is set.
 */
class LaneBench {
    private val env = System.getenv()
    private val http =
        OkHttpClient
            .Builder()
            .readTimeout(0, TimeUnit.MILLISECONDS)
            .build()

    @Test
    fun bench() {
        val url = env["BENCH_RELAY_URL"] ?: abort<Nothing>("set BENCH_RELAY_URL")
        val bulk = env["BENCH_BULK"]?.toInt() ?: 40_000
        val sockets = env["BENCH_BULK_SOCKETS"]?.toInt() ?: 4
        val inFlight = env["BENCH_BULK_INFLIGHT"]?.toInt() ?: 2_000
        val clients = env["BENCH_CLIENTS"]?.toInt() ?: 20
        val everyMs = env["BENCH_CLIENT_EVERY_MS"]?.toLong() ?: 500
        val seconds = env["BENCH_SECONDS"]?.toLong() ?: 30
        val key = env["BENCH_PUBLISHER_NSEC"]?.let { nsec -> RelayIdentity.fromEnv { if (it == "RELAY_NSEC") nsec else null } }?.let { NostrSignerSync(it.keyPair) }

        val passes = env["BENCH_PASSES"]?.toInt() ?: 2
        val provider = NostrSignerSync()
        val batches = List(if (bulk > 0) passes else 0) { cards(provider, bulk, it) }
        val publishers = List(if (bulk > 0) sockets else 0) { Connection(url, inFlight, key) }
        val notes = List(clients) { Connection(url, 1, null) }
        val done = CountDownLatch(1)
        val authors = List(clients) { NostrSignerSync() }
        val load =
            notes.mapIndexed { c, connection ->
                thread {
                    var n = 0
                    while (done.count > 0) {
                        val note = authors[c].sign<Event>(now(), 1, emptyArray(), "client $c note ${n++}")
                        connection.send(note.id, note.toJson())
                        if (done.await(everyMs, TimeUnit.MILLISECONDS)) break
                    }
                }
            }
        if (bulk > 0) publishers.first().let { it.publishList(provider) }
        for ((pass, cards) in batches.withIndex()) {
            (publishers + notes).forEach { it.reset() }
            val started = System.nanoTime()
            publishers
                .mapIndexed { p, connection ->
                    thread {
                        for (i in p until cards.size step sockets) connection.send(cards[i].first, cards[i].second)
                        connection.awaitAll()
                    }
                }.forEach { it.join() }
            val span = (System.nanoTime() - started) / 1e9
            println("LANE-BENCH pass ${pass + 1} bulk    ${report(publishers, span)}  signed_in=${key != null} longest_silence_ms=${publishers.maxOf { it.silenceMs.get() }}")
            println("LANE-BENCH pass ${pass + 1} clients ${report(notes, span)}")
        }
        if (bulk == 0) {
            Thread.sleep(seconds * 1_000)
            println("LANE-BENCH clients ${report(notes, seconds.toDouble())}")
        }
        done.countDown()
        load.forEach { it.join() }

        (publishers + notes).forEach { it.close() }
    }

    private fun now() = System.currentTimeMillis() / 1_000

    /** Every card of one run, each about its own subject, signed before the clock starts; a later [pass] replaces the earlier. */
    private fun cards(
        provider: NostrSignerSync,
        count: Int,
        pass: Int,
    ): List<Pair<String, String>> =
        (0 until count)
            .toList()
            .parallelStream()
            .map { i ->
                val subject = provider.pubKey.take(16) + "%048x".format(i)
                val card = provider.sign<Event>(now() + pass, 30382, arrayOf(arrayOf("d", subject), arrayOf("rank", "${(i + pass) % 100}")), "")
                card.id to card.toJson()
            }.toList()

    private fun report(
        connections: List<Connection>,
        seconds: Double,
    ): String {
        val ms = connections.flatMap { it.latencies }.sorted()
        val at = { q: Double -> if (ms.isEmpty()) 0 else ms[(ceil(q * ms.size).toInt() - 1).coerceIn(ms.indices)] }
        return "answered=${ms.size} refused=${connections.sumOf { it.refused.get() }} secs=${"%.1f".format(seconds)} ev_s=${"%.0f".format(ms.size / seconds)} " +
            "ok_p50_ms=${at(0.5)} ok_p99_ms=${at(0.99)} ok_max_ms=${at(1.0)}"
    }

    /** One websocket with at most [inFlight] publishes unanswered, signed in as [signer] before its first. */
    private inner class Connection(
        url: String,
        private val inFlight: Int,
        signer: NostrSignerSync?,
    ) : WebSocketListener() {
        val latencies = ConcurrentLinkedQueue<Long>()
        val refused = AtomicInteger()

        /** The longest stretch with events in flight and no OK: what a publisher's stall timeout counts. */
        val silenceMs = AtomicLong()

        private val relay = RelayUrlNormalizer.normalize(url)
        private val slots = Semaphore(inFlight)
        private val sentAt = ConcurrentHashMap<String, Long>()
        private val ready = CountDownLatch(1)

        @Volatile private var lastOk = 0L

        @Volatile private var authId: String? = null
        private val key = signer
        private val socket = http.newWebSocket(Request.Builder().url(url).build(), this)

        init {
            check(ready.await(20, TimeUnit.SECONDS)) { "the relay did not take the connection" }
        }

        fun send(
            id: String,
            json: String,
        ) {
            slots.acquire()
            val now = System.nanoTime()
            if (sentAt.isEmpty()) lastOk = now
            sentAt[id] = now
            check(socket.send("""["EVENT",$json]""")) { "the socket is closed or its send queue is full" }
        }

        fun awaitAll() {
            check(slots.tryAcquire(inFlight, 10, TimeUnit.MINUTES)) { "${sentAt.size} publish(es) never answered" }
            slots.release(inFlight)
        }

        /** The observer's kind 10040 naming [provider], stored before any card, as a new account's is. */
        fun publishList(provider: NostrSignerSync) {
            val list = NostrSignerSync().sign<Event>(now(), 10040, arrayOf(arrayOf("30382:rank", provider.pubKey, relay.url)), "")
            send(list.id, list.toJson())
            awaitAll()
        }

        fun reset() {
            latencies.clear()
            refused.set(0)
            silenceMs.set(0)
        }

        fun close() = socket.close(1_000, null)

        override fun onOpen(
            webSocket: WebSocket,
            response: Response,
        ) {
            if (key == null) ready.countDown()
        }

        override fun onMessage(
            webSocket: WebSocket,
            text: String,
        ) {
            if (text.startsWith("""["AUTH","""") && key != null) {
                val auth = key.sign(RelayAuthEvent.build(relay, text.substringAfter("""["AUTH","""").substringBefore('"')))
                authId = auth.id
                webSocket.send("""["AUTH",${auth.toJson()}]""")
                return
            }
            if (!text.startsWith("""["OK","""")) return
            val id = text.substring(7, 71)
            val accepted = text.startsWith(",true", 72)
            if (id == authId) {
                check(accepted) { "the sign-in was refused: $text" }
                ready.countDown()
                return
            }
            val now = System.nanoTime()
            val sent = sentAt.remove(id) ?: return
            silenceMs.accumulateAndGet((now - lastOk) / 1_000_000, ::maxOf)
            lastOk = now
            latencies += (now - sent) / 1_000_000
            if (!accepted) refused.incrementAndGet()
            slots.release()
        }

        override fun onFailure(
            webSocket: WebSocket,
            t: Throwable,
            response: Response?,
        ) = System.err.println("LANE-BENCH a connection failed: $t")
    }
}
