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

import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.listeners.RelayConnectionListener
import com.vitorpamplona.quartz.nip01Core.relay.client.single.IRelayClient
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EoseMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EventMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.CloseCmd
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.Command
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import java.util.concurrent.ConcurrentHashMap

/**
 * The ids a reconcile named at [url] that were neither delivered nor answered for: quartz drops a by-id
 * REQ that goes quiet, or is closed, without a word, and its sync still succeeds. An id is answered for
 * once a REQ naming it ends in an EOSE having brought nothing, as for an event deleted since; not by an
 * EOSE with NIP-67's `auth` hint, which says a signed-in reader may be served more.
 */
internal class OwedIds(
    private val url: NormalizedRelayUrl,
) : RelayConnectionListener {
    private val owed = ConcurrentHashMap.newKeySet<String>()
    private val asked = ConcurrentHashMap<String, Round>()

    private class Round(
        val ids: Set<String>,
    ) {
        @Volatile var brought = false
    }

    fun named(id: String) {
        owed += id
    }

    /** By delivery and not off the wire: what arrives once quartz closed the REQ reaches nobody. */
    fun delivered(id: String) {
        owed -= id
    }

    /** [local], settling what it holds: quartz's truncation probe names ids it then finds there. */
    fun settledBy(local: NegentropyLocalIndex): NegentropyLocalIndex =
        object : NegentropyLocalIndex by local {
            override suspend fun entriesFor(window: Filter): List<IdAndTime> =
                local.entriesFor(window).also { held ->
                    if (window.since != null && window.since == window.until) held.forEach { owed -= it.id }
                }
        }

    fun left(): List<String> = owed.toList()

    override fun onSent(
        relay: IRelayClient,
        cmdStr: String,
        cmd: Command,
        success: Boolean,
    ) {
        if (relay.url != url) return
        when (cmd) {
            is ReqCmd -> {
                val ids = cmd.filters.flatMapTo(HashSet()) { it.ids.orEmpty() }
                if (ids.isNotEmpty()) asked[cmd.subId] = Round(ids)
            }

            is CloseCmd -> {
                asked.remove(cmd.subId)
            }
        }
    }

    override suspend fun onIncomingMessage(
        relay: IRelayClient,
        msgStr: String,
        msg: Message,
    ) {
        if (relay.url != url) return
        when (msg) {
            is EventMessage -> {
                asked[msg.subId]?.let { if (msg.event.id in it.ids) it.brought = true }
            }

            // A round that brought some may be a relay capping every REQ: quartz asks again for the rest.
            is EoseMessage -> {
                asked[msg.subId]?.takeIf { !it.brought && !msg.needsAuth() }?.let { owed -= it.ids }
            }

            else -> {}
        }
    }
}
