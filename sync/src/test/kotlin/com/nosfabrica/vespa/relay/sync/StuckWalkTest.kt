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
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocket
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocketListener
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebsocketBuilder
import kotlinx.coroutines.CompletableDeferred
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

/** Relays that keep answering and never finish: every ask of one still ends. */
class StuckWalkTest {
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

    private fun event(
        sub: String,
        n: Int,
        kind: Int,
        at: Long,
    ) = """["EVENT","$sub",{"id":"${"%064x".format(n)}","pubkey":"${"a".repeat(64)}","created_at":$at,"kind":$kind,"tags":[],"content":"","sig":"${"b".repeat(128)}"}]"""

    @Test
    fun `a relay that ignores the ask's since ends the walk`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ\"")) {
                repeat(10) { send(event(subOf(frame), it, 1, asked.since!! - it * 1_000_000L)) }
                send("""["EOSE","${subOf(frame)}"]""")
            }
        }) { client ->
            val walked = ClientRelayReads(client).page(url, asked.copy(until = null), 5_000) {}
            assertEquals(PagedFetchResult.End.UNPAGEABLE, walked.end)
            assertEquals(1, walked.downloaded)
        }

    @Test
    fun `a relay that ignores the filter keeps what matched and ends the walk`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ\"")) {
                repeat(10) { send(if (it < 3) event(subOf(frame), it, 1, 1_699_000_000L - it) else event(subOf(frame), it, 7, 1_600_000_000L - it)) }
                send("""["EOSE","${subOf(frame)}"]""")
            }
        }) { client ->
            var got = 0
            val walked = ClientRelayReads(client).page(url, asked, 5_000) { got++ }
            assertEquals(PagedFetchResult.End.UNPAGEABLE, walked.end)
            assertEquals(3, got)
            assertEquals(3, walked.downloaded)
        }

    /** A relay of [corpus] seconds, newest first, answering at most [cap] events an ask. */
    private suspend fun answerPaged(
        send: suspend (String) -> Unit,
        frame: String,
        corpus: List<Long>,
        cap: Int,
    ) {
        if (!frame.startsWith("[\"REQ\"")) return
        val until = Regex("\"until\":(\\d+)").find(frame)!!.groupValues[1].toLong()
        corpus
            .withIndex()
            .filter { it.value <= until }
            .take(cap)
            .forEach { send(event(subOf(frame), it.index, 1, it.value)) }
        send("""["EOSE","${subOf(frame)}"]""")
    }

    private fun denseSecondsOf(corpus: List<Long>): List<Pair<Long, Int>> {
        val dense = mutableListOf<Pair<Long, Int>>()
        against({ send, frame -> answerPaged(send, frame, corpus, cap = 150) }) { client ->
            client.fetchAllPagesOrGiveUp(url, asked, idleTimeoutMs = 5_000, onDenseSecond = { second, page -> dense += second to page }) {}
        }
        return dense
    }

    @Test
    fun `a second that fills a whole page is reported and an ordinary walk reports none`() {
        val second = 1_699_000_000L
        assertEquals(listOf(second to 150), denseSecondsOf(List(20) { second + 100 - it } + List(400) { second } + List(20) { second - 1 - it }))
        assertEquals(emptyList(), denseSecondsOf(List(400) { second - it }))
        assertEquals(emptyList(), denseSecondsOf(List(30) { second }))
    }

    @Test
    fun `a page that never ends is given up once it brings nothing new`() =
        against({ send, frame ->
            if (frame.startsWith("[\"REQ\"")) {
                while (true) {
                    send(event(subOf(frame), 1, 1, 1_699_000_000L))
                    delay(5)
                }
            }
        }) { client ->
            val walked = client.fetchAllPagesOrGiveUp(url, asked, idleTimeoutMs = 5_000, quietMs = 1_000) {}
            assertEquals(PagedFetchResult.End.IDLE, walked.end)
            assertEquals(1, walked.downloaded)
        }

    @Test
    fun `a closed hook waits for the call in flight and runs no other`() =
        runBlocking {
            val hook = ClosableHook()
            val started = CompletableDeferred<Unit>()
            var ran = 0
            val inFlight =
                launch(Dispatchers.Default) {
                    hook.run {
                        started.complete(Unit)
                        delay(200)
                        ran++
                    }
                }
            started.await()
            hook.close()
            assertEquals(1, ran, "closed before the call in flight was over")
            hook.run { ran++ }
            assertEquals(1, ran)
            inFlight.join()
        }
}
