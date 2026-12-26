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

import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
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
import kotlin.test.assertTrue

/** A page the relay does not end is held to a bound, however much it sends. */
class AliasProbeFloodTest {
    private val url = RelayUrlNormalizer.normalize("wss://flood.example")

    /** Answers every REQ with [events] events of [bytes] of content, ignoring the limit. */
    private class Flood(
        private val scope: CoroutineScope,
        private val events: Int,
        private val bytes: Int,
        private val createdAt: (Int) -> Long = { 1_700_000_000L },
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
                    if (!msg.startsWith("[\"REQ\"")) return true
                    val sub = msg.split('"')[3]
                    val content = "x".repeat(bytes)
                    scope.launch {
                        repeat(events) { n ->
                            out.onMessage(
                                """["EVENT","$sub",{"id":"${"%064x".format(n)}","pubkey":"${"a".repeat(64)}","created_at":${createdAt(n)},"kind":1,"tags":[],"content":"$content","sig":"${"b".repeat(128)}"}]""",
                            )
                        }
                        out.onMessage("""["EOSE","$sub"]""")
                    }
                    return true
                }
            }
    }

    @Test
    fun `a page past its limit is kept to a bound, without its contents, and still reads as past it`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            try {
                val client = NostrClient(Flood(scope, events = 5_000, bytes = 1_000), scope)
                client.connect()
                val pages = mutableListOf<AliasProbe.Page>()
                val probe = AliasProbe.over(client, target = 10, observe = { _, _, page -> pages += page }) { 5_000L }
                val window = withTimeout(30_000) { probe.window(url) }

                assertTrue(pages.all { it.events!!.size <= AliasProbe.MIN_PAGE * AliasProbe.MAX_PAGE_OVERRUN }, "kept ${pages.map { it.events?.size }}")
                assertTrue(pages.all { page -> page.events!!.all { it.content.isEmpty() } })
                assertTrue(window.compliance.overLimit > 0, "the limit ignored is still counted")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `of a page past its limit the newest events are kept, in whatever order they came`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            try {
                val client = NostrClient(Flood(scope, events = 500, bytes = 10) { 1_700_000_000L + it }, scope)
                client.connect()
                val pages = mutableListOf<AliasProbe.Page>()
                val probe = AliasProbe.over(client, target = 10, observe = { _, _, page -> pages += page }) { 5_000L }
                withTimeout(30_000) { probe.window(url) }

                val kept = pages.first().events!!.map { it.createdAt }
                assertEquals((499 downTo 500 - kept.size).map { 1_700_000_000L + it }, kept)
            } finally {
                scope.cancel()
            }
        }
}
