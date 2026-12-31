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

import com.vitorpamplona.quartz.nip01Core.relay.client.single.IRelayClient
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EoseMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.runBlocking
import java.lang.reflect.Proxy
import kotlin.test.Test
import kotlin.test.assertEquals

/** What an EOSE says of the ids it left out. */
class OwedIdsTest {
    private val url = RelayUrlNormalizer.normalize("wss://peer.example")
    private val id = "a".repeat(64)
    private val relay =
        Proxy.newProxyInstance(javaClass.classLoader, arrayOf(IRelayClient::class.java)) { _, method, _ ->
            if (method.name.startsWith("getUrl")) url else error("unexpected ${method.name}")
        } as IRelayClient

    private fun leftAfter(hints: List<String>?): List<String> =
        runBlocking {
            val owed = OwedIds(url)
            owed.named(id)
            owed.onSent(relay, "", ReqCmd("sub", listOf(Filter(ids = listOf(id)))), true)
            owed.onIncomingMessage(relay, "", EoseMessage("sub", hints))
            owed.left()
        }

    @Test
    fun `an EOSE that brought nothing answers for its ids`() {
        assertEquals(emptyList(), leftAfter(null))
        assertEquals(emptyList(), leftAfter(listOf(EoseMessage.HINT_FINISH)))
    }

    @Test
    fun `an EOSE that hints at AUTH leaves its ids owed`() {
        assertEquals(listOf(id), leftAfter(listOf(EoseMessage.HINT_AUTH)))
        assertEquals(listOf(id), leftAfter(listOf(EoseMessage.HINT_AUTH, EoseMessage.HINT_FINISH)))
    }
}
