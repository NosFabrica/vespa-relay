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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.relay.config.IncludeSpam
import com.nosfabrica.vespa.relay.peers.AuthGate
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocket
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocketListener
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebsocketBuilder
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Relays whose NIP-77 never settles or never decodes: the reconcile ends as their failure. */
class StuckReconcileTest {
    private val asked = Filter(kinds = listOf(1), since = 1_577_836_800, until = 1_700_000_000)

    private val url = RelayUrlNormalizer.normalize("wss://stuck.example")

    /** A relay that hands each frame it gets to [answer], and its frames to the client in order. */
    private class Scripted(
        private val scope: CoroutineScope,
        private val answer: suspend (send: suspend (String) -> Unit, frame: String) -> Unit,
    ) : WebsocketBuilder {
        override fun build(
            url: NormalizedRelayUrl,
            out: WebSocketListener,
        ): WebSocket =
            object : WebSocket {
                override fun needsReconnect() = false

                override fun connect() {
                    scope.launch { out.onOpen(0, false) }
                }

                override fun disconnect() = out.onClosed(1000, "")

                override fun send(msg: String): Boolean {
                    scope.launch { answer({ out.onMessage(it) }, msg) }
                    return true
                }
            }
    }

    private fun against(
        answer: suspend (send: suspend (String) -> Unit, frame: String) -> Unit,
        body: suspend (NostrClient) -> Unit,
    ) = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            val client = NostrClient(Scripted(scope, answer), scope)
            client.connect()
            withTimeout(30_000) { body(client) }
        } finally {
            scope.cancel()
        }
    }

    private fun subOf(frame: String) = frame.split('"')[3]

    @Test
    fun `a reconcile that never settles is the relay's failure`() {
        var round = 0
        against({ send, frame ->
            // One fingerprint over everything, never ours and never the same.
            if (frame.startsWith("[\"NEG-")) send("""["NEG-MSG","${subOf(frame)}","61000001${"%032x".format(++round)}"]""")
        }) { client ->
            val failed =
                assertFailsWith<NegentropySyncException> {
                    client.boundedNegentropy(url, asked, maxRounds = 50) {
                        ClientRetractionReads(client).reconcileIds(url, asked, emptyList())
                    }
                }
            assertEquals(NegentropySyncException.Failure.NOT_CONVERGING, failed.failure)
        }
    }

    @Test
    fun `a NEG-MSG that does not decode is the relay's failure`() {
        for (bad in listOf("", "zz", "61ff", "61" + "ff".repeat(50), "6100", "000", "61000001", "6100000205", "610000ff", "60", "6100ff01")) {
            against({ send, frame ->
                if (frame.startsWith("[\"NEG-OPEN")) send("""["NEG-MSG","${subOf(frame)}","$bad"]""")
                // The rest of the session is a relay that hung up on it.
                if (frame.startsWith("[\"NEG-MSG")) send("""["NEG-ERR","${subOf(frame)}","closed: done"]""")
            }) { client ->
                val ended = runCatching { ClientRetractionReads(client).reconcileIds(url, asked, emptyList()) }.exceptionOrNull()
                assertTrue(ended is NegentropySyncException, "'$bad' ended as $ended")
            }
        }
    }

    @Test
    fun `a failure of ours inside the session stays ours`() =
        against({ _, _ -> }) { client ->
            val ended = runCatching { client.boundedNegentropy(url, asked) { error("store down") } }.exceptionOrNull()
            assertTrue(ended is IllegalStateException && ended.message == "store down", "ended as $ended")
        }

    private fun idOf(n: Int) = "%064x".format(n)

    private fun event(
        sub: String,
        n: Int,
    ) = """["EVENT","$sub",{"id":"${idOf(n)}","pubkey":"${"a".repeat(64)}","created_at":1699000000,"kind":1,"tags":[],"content":"","sig":"${"b".repeat(128)}"}]"""

    /** Names ids 1 and 2 to a reconcile, then answers the by-id REQ with 1 for as long as it is read. */
    private val repeatsItself: suspend (suspend (String) -> Unit, String) -> Unit = { send, frame ->
        if (frame.startsWith("[\"NEG-OPEN")) send("""["NEG-MSG","${subOf(frame)}","6100000202${idOf(1)}${idOf(2)}"]""")
        if (frame.startsWith("[\"REQ")) {
            while (true) {
                send(event(subOf(frame), 1))
                delay(5)
            }
        }
    }

    private suspend fun reconcile(
        client: NostrClient,
        window: Filter,
        waivers: LensWaivers = LensWaivers.none(),
    ) = ClientWindowSync(client, FilterWidths(), idleTimeoutMs = 5_000, waivers = waivers, quietMs = 500)
        .reconcile(url, window, NegentropyLocalIndex.of(emptyList<IdAndTime>()), 1_000, null, {}, {})

    @Test
    fun `a reconcile whose by-id answer only repeats itself is the relay's failure`() =
        against(repeatsItself) { client ->
            val failed = assertFailsWith<NegentropySyncException> { reconcile(client, asked) }
            assertEquals(NegentropySyncException.Failure.DOWNLOADS_FAILED, failed.failure)
        }

    /** Id 7 is never answered for, whatever else a REQ names. */
    @Test
    fun `the ids beside one the relay will not answer for are asked for again and delivered`() {
        val ids = (1..200).toList()
        against({ send, frame ->
            if (frame.startsWith("[\"NEG-OPEN")) send("""["NEG-MSG","${subOf(frame)}","61000002${"8148"}${ids.joinToString("") { idOf(it) }}"]""")
            if (frame.startsWith("[\"REQ") && idOf(7) !in frame) {
                ids.filter { idOf(it) in frame }.forEach { send(event(subOf(frame), it)) }
                send("""["EOSE","${subOf(frame)}"]""")
            }
        }) { client ->
            val got = mutableSetOf<String>()
            val failed =
                assertFailsWith<NegentropySyncException> {
                    ClientWindowSync(client, FilterWidths(), idleTimeoutMs = 500)
                        .reconcile(url, asked, NegentropyLocalIndex.of(emptyList<IdAndTime>()), 1_000, null, {}) { got += it.id }
                }
            assertEquals(NegentropySyncException.Failure.DOWNLOADS_FAILED, failed.failure)
            // Which batch id 7 falls in is a hash set's order; the other three come.
            assertEquals(150, got.size)
        }
    }

    @Test
    fun `so is one whose ids are fetched under the waiver`() =
        against(repeatsItself) { client ->
            val waivers = LensWaivers(overrides = mapOf(url to IncludeSpam.ALWAYS), log = {})
            waivers.heard(url, AuthGate.Refusal("auth-required: sign in", ofRead = true, asksAuth = true))
            val failed = assertFailsWith<NegentropySyncException> { reconcile(client, asked.copy(search = "words"), waivers) }
            assertEquals(NegentropySyncException.Failure.DOWNLOADS_FAILED, failed.failure)
        }

    @Test
    fun `an audit's by-id answer that only repeats itself is unanswered and hands on each id once`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ")) {
                while (true) {
                    send(event(subOf(frame), 1))
                    send(event(subOf(frame), 9))
                    delay(5)
                }
            }
        }) { client ->
            val got = mutableListOf<String>()
            val answered = ClientRetractionReads(client, quietMs = 500).fetchIds(url, listOf(idOf(1), idOf(2))) { got += it.id }
            assertFalse(answered)
            assertEquals(listOf(idOf(1)), got)
        }

    /** Each id is slower than the quiet bound allows strays, and the repeats between them are not a stall. */
    @Test
    fun `a by-id answer that keeps bringing new ids is read to its end, however slowly`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ")) {
                for (n in 1..5) {
                    send(event(subOf(frame), n))
                    send(event(subOf(frame), n))
                    delay(700)
                }
                send("""["EOSE","${subOf(frame)}"]""")
            }
        }) { client ->
            var got = 0
            assertTrue(ClientRetractionReads(client, quietMs = 500).fetchIds(url, (1..5).map(::idOf)) { got++ })
            assertEquals(5, got)
        }

    /** The hook runs on the socket, so a hold of ours stops the relay's frames too. */
    @Test
    fun `a by-id answer our own ingest holds up is not the relay's stall`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ")) {
                for (n in 1..3) {
                    send(event(subOf(frame), n))
                    send(event(subOf(frame), n))
                }
                send("""["EOSE","${subOf(frame)}"]""")
            }
        }) { client ->
            var got = 0
            val answered =
                ClientRetractionReads(client, quietMs = 300).fetchIds(url, (1..3).map(::idOf)) {
                    delay(900)
                    got++
                }
            assertTrue(answered)
            assertEquals(3, got)
        }
}
