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
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/** `RELAY_READ_ONLY`: a second relay over a store another one writes refuses every publish and answers every read. */
class ReadOnlyRelayTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val index = InMemoryEventIndex()
    private val writer = NostrRelayServer(NostrSemanticsStore(index, relay = relayUrl), relayUrl)
    private val reader = NostrRelayServer(NostrSemanticsStore(index, relay = relayUrl), relayUrl, readOnly = true)
    private val alice = NostrSignerSync()

    @AfterTest
    fun tearDown() {
        writer.close()
        reader.close()
    }

    private fun Collection<String>.has(prefix: String) = synchronized(this) { any { it.startsWith(prefix) } }

    private suspend fun answered(
        out: MutableList<String>,
        vararg prefixes: String,
    ) {
        val deadline = System.currentTimeMillis() + 10_000
        while (prefixes.any { !out.has(it) }) {
            if (System.currentTimeMillis() > deadline) fail("no answer: $out")
            delay(20)
        }
    }

    @Test
    fun `a read-only relay refuses every publish by id and still answers reads`(): Unit =
        runBlocking {
            val stored = alice.sign<Event>(1_764_000_000L, 1, emptyArray(), "stored by the writer")
            val written = Collections.synchronizedList(mutableListOf<String>())
            val writing = writer.connect { written.add(it) }
            try {
                writing.receive("""["EVENT",${stored.toJson()}]""")
                answered(written, """["OK"""")
            } finally {
                writing.close()
            }

            val out = Collections.synchronizedList(mutableListOf<String>())
            val session = reader.connect { out.add(it) }
            try {
                val refused = alice.sign<Event>(1_764_000_001L, 1, emptyArray(), "sent to the read-only relay")
                session.receive("""["EVENT",${refused.toJson()}]""")
                session.receive("""["REQ","r",{"ids":["${stored.id}"],"search":"include:spam"}]""")
                answered(out, """["OK"""", """["EOSE","r"""")
                val ok = synchronized(out) { out.first { it.startsWith("""["OK"""") } }
                assertEquals(JsonArray(listOf(JsonPrimitive("OK"), JsonPrimitive(refused.id), JsonPrimitive(false), JsonPrimitive(ReadOnlyPolicy.REFUSAL))), Json.parseToJsonElement(ok))
                assertEquals("blocked: read-only relay", ReadOnlyPolicy.REFUSAL)
                assertTrue(out.has("""["EVENT","r",""") && synchronized(out) { out.any { stored.id in it } }, "reads are answered: $out")
                assertTrue(index.get(refused.id) == null, "nothing reached the store")
            } finally {
                session.close()
            }
        }
}
