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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.StoreGateState
import com.nosfabrica.vespa.eventstore.StoreHold
import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.runBlocking
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/** What a client hears while the store's gate is closed. Verified to fail with the policy left out of the stack. */
class StoreGatePolicyTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val signer = NostrSignerSync()
    private val inner = InMemoryEventIndex()

    private val held = StoreHold(EngineGate.Reason.NODES_MISSING, "5 of 6 nodes", 0)
    private val open = StoreGateState(100, 6, corpus = null, reads = null, writes = null)
    private val nodeDown = StoreGateState(83, 5, corpus = held, reads = null, writes = held)
    private val belowFloor = StoreGateState(16, 1, corpus = held, reads = held, writes = held)

    @Volatile private var state = open

    private fun note(
        content: String,
        kind: Int = 1,
    ): Event = signer.sign(System.currentTimeMillis() / 1000, kind, emptyArray(), content)

    private fun withClient(block: suspend (send: (String) -> Unit, out: List<String>) -> Unit) =
        runBlocking {
            val server = NostrRelayServer(NostrSemanticsStore(inner, relay = relayUrl), relayUrl, requireReadLens = false, storeGate = { state })
            val out = Collections.synchronizedList(mutableListOf<String>())
            val client = server.connect { out.add(it) }
            try {
                block({ runBlocking { client.receive(it) } }, out)
            } finally {
                client.close()
                server.close()
            }
        }

    @Test
    fun `an EVENT hears try-later while writes are held, stores nothing, and lands once they resume`() =
        withClient { send, out ->
            state = nodeDown
            val refused = note("held")
            send("""["EVENT",${refused.toJson()}]""")
            val ok = await(out) { it.startsWith("""["OK","${refused.id}"""") }
            assertTrue(IngestPipeline.STORE_REFUSING_WRITES.reason in ok && ",false," in ok, ok)
            assertEquals(0, inner.search(EventQuery()).size)

            state = open
            val taken = note("taken")
            send("""["EVENT",${taken.toJson()}]""")
            assertTrue(",true," in await(out) { it.startsWith("""["OK","${taken.id}"""") })
        }

    @Test
    fun `an ephemeral event passes a closed gate`() =
        withClient { send, out ->
            state = belowFloor
            val request = note("ciphertext", kind = 24133)
            send("""["EVENT",${request.toJson()}]""")
            assertTrue(",true," in await(out) { it.startsWith("""["OK","${request.id}"""") })
        }

    @Test
    fun `reads are answered with one node down, and told to come back below the floor`() =
        withClient { send, out ->
            state = nodeDown
            send("""["REQ","one-down",{"kinds":[1]}]""")
            await(out) { it.startsWith("""["EOSE","one-down"""") }

            state = belowFloor
            send("""["REQ","req",{"kinds":[1]}]""")
            assertTrue("rate-limited:" in await(out) { it.startsWith("""["CLOSED","req"""") })
            send("""["COUNT","count",{"kinds":[1]}]""")
            assertTrue("rate-limited:" in await(out) { it.startsWith("""["CLOSED","count"""") })
        }

    private fun await(
        out: List<String>,
        match: (String) -> Boolean,
    ): String {
        val deadline = System.currentTimeMillis() + 10_000
        while (System.currentTimeMillis() < deadline) {
            synchronized(out) { out.firstOrNull(match) }?.let { return it }
            Thread.sleep(10)
        }
        fail("timed out waiting for a relay message; got: $out")
    }
}
