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
import com.vitorpamplona.quartz.nip01Core.core.OptimizedJsonMapper
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.IngestQueue
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveEventStore
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.IRelayPolicy
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotSame
import kotlin.test.assertNull
import kotlin.test.assertSame

class SharedStringsTest {
    private val key = "ab".repeat(32)
    private val frame =
        """["REQ","s",{"ids":["$key"],"authors":["$key"],"kinds":[1,7],"#p":["$key"],"#t":["bitcoin"],"&t":["art"],"since":5,"until":9,"limit":3,"search":"include:spam"}]"""

    private fun parsed(json: String = frame): Filter = (OptimizedJsonMapper.fromJsonToCommand(json) as ReqCmd).filters.single()

    @Test
    fun `two parsed filters share one copy of each tag name, but not the high-cardinality fields`() {
        val a = parsed().sharingStrings()
        val b = parsed().sharingStrings()
        // The tag NAMES are interned: one copy serves every open subscription that names them.
        assertSame(a.tags!!.keys.first(), b.tags!!.keys.first())
        assertSame(a.tagsAll!!.keys.first(), b.tagsAll!!.keys.first())
        // Ids, authors and tag VALUES are left as parsed: interning unique hex saves no heap and bloats
        // the JVM's global string table, so sharingStrings no longer touches them.
        assertNotSame(a.ids!![0], b.ids!![0])
        assertNotSame(a.authors!![0], b.authors!![0])
        assertNotSame(a.tags!!.getValue("p")[0], b.tags!!.getValue("p")[0])
        assertNotSame(a.tags!!.getValue("t")[0], b.tags!!.getValue("t")[0])
    }

    @Test
    fun `the filter asks for exactly what it did`() {
        assertEquals(parsed().toJson(), parsed().sharingStrings().toJson())
        val bare = parsed("""["REQ","s",{"kinds":[1]}]""").sharingStrings()
        assertNull(bare.authors)
        assertNull(bare.ids)
        assertEquals("""{"kinds":[1]}""", bare.toJson())
        // An empty list matches nothing, where none at all matches everything.
        assertEquals(emptyList(), parsed("""["REQ","s",{"authors":[]}]""").sharingStrings().authors)
    }

    @Test
    fun `an open REQ keeps the shared strings, not the ones it was parsed into`(): Unit =
        runBlocking {
            val asked = mutableListOf<Filter>()
            val inner = NostrSemanticsStore(InMemoryEventIndex())
            val store =
                object : IEventStore by inner {
                    override suspend fun rawQuery(
                        filters: List<Filter>,
                        onEach: (RawEvent) -> Unit,
                    ) {
                        asked += filters
                        inner.rawQuery(filters, onEach)
                    }
                }
            val ingest = IngestQueue(store, SupervisorJob())
            val ctx =
                object : RequestContext {
                    override val connectionId = 1L
                    override val policy: IRelayPolicy = ReadTimeLimit()
                    override val authenticatedUsers = emptySet<String>()
                }
            try {
                val backend = ObserverBackend(LiveEventStore(store, ingest))
                repeat(2) {
                    val open = backend.openSubscription(ctx, listOf(parsed()), LiveListener { _, _ -> })
                    open.replayRaw({}, {})
                    open.cancel()
                }
                assertEquals(2, asked.size)
                // The open REQ kept sharingStrings' output: its tag names are the shared copy, while its
                // authors are left as each REQ parsed them.
                assertSame(asked[0].tags!!.keys.first(), asked[1].tags!!.keys.first())
                assertNotSame(asked[0].authors!![0], asked[1].authors!![0])
            } finally {
                ingest.close()
            }
        }
}
