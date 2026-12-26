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
package com.nosfabrica.vespa.relay.store

import com.nosfabrica.vespa.eventstore.EngineTuning
import com.sun.net.httpserver.HttpServer
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.runBlocking
import java.net.InetSocketAddress
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse

/** The store the sync and the monitor open: the relay is the index's only writer, so this one must refuse to be. */
class ReadOnlyStoreTest {
    /** A Vespa that answers the boot's checks; nothing past them is served, so whatever is refused was refused here. */
    private val vespa =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { exchange ->
                exchange.sendResponseHeaders(200, 2)
                exchange.responseBody.use { it.write("{}".toByteArray()) }
            }
            start()
        }
    private val url = "http://127.0.0.1:${vespa.address.port}"

    @AfterTest
    fun stop() = vespa.stop(0)

    @Test
    fun `every write is refused as read-only, and a read is not`() {
        // Without the gate, which would have the read wait for a Vespa that is never whole here.
        ReadOnlyStore.open(mapOf("RELAY_WRITE_GATE" to "false"), url, RelayUrlNormalizer.normalize("wss://relay.example"), url, EngineTuning(), process = "test").use { store ->
            val event: Event = NostrSignerSync(KeyPair()).sign(1_700_000_000L, 1, emptyArray(), "hello")
            val byId = Filter(ids = listOf(event.id))
            val writes =
                mapOf<String, suspend () -> Unit>(
                    "insert" to { store.insert(event) },
                    "batchInsert" to { store.batchInsert(listOf(event)) },
                    "transaction" to { store.transaction { insert(event) } },
                    "delete by one filter" to { store.delete(byId) },
                    "delete by filters" to { store.delete(listOf(byId)) },
                    "deleteExpiredEvents" to { store.deleteExpiredEvents() },
                    "eraseAuthor" to { store.eraseAuthor(event.pubKey) { } },
                )
            runBlocking {
                for ((name, write) in writes) {
                    assertContains(assertFailsWith<Exception>(name) { write() }.message.orEmpty(), READ_ONLY, message = name)
                }
                val read = runCatching { store.query<Event>(byId) }.exceptionOrNull()
                assertFalse(READ_ONLY in read?.message.orEmpty(), "a read goes to Vespa: $read")
            }
        }
    }

    private companion object {
        const val READ_ONLY = "read-only"
    }
}
