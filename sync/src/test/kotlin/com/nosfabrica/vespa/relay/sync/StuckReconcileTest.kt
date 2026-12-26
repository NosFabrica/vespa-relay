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

import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocket
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocketListener
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebsocketBuilder
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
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
}
