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

import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.EventCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.SessionBackend
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import kotlinx.coroutines.CompletableDeferred

/**
 * Takes a protected replaceable from the mirror when [store] already holds a version of its address, so
 * what this relay serves does not go stale. Runs in place of quartz's own path for the event, so it asks
 * the connection's policies and hands the event to the same [backend], which checks the signature.
 */
class ProtectedUpdates(
    val relayPubkey: HexKey,
    private val store: IEventStore,
    private val backend: SessionBackend,
) {
    /** The store's answer to [event], or null when no version of its address is held. */
    internal suspend fun update(
        event: Event,
        ctx: RequestContext,
    ): OkMessage? {
        if (!holdsAddress(event)) return null
        val verdict = ctx.policy.accept(EventCmd(event))
        if (verdict is PolicyResult.Rejected) return OkMessage(event.id, false, verdict.reason)
        val outcome = CompletableDeferred<IEventStore.InsertOutcome>()
        backend.submit(event) { outcome.complete(it) }
        return when (val answer = outcome.await()) {
            is IEventStore.InsertOutcome.Accepted -> OkMessage(event.id, true, "")
            is IEventStore.InsertOutcome.Rejected -> OkMessage(event.id, false, answer.reason)
            is IEventStore.InsertOutcome.Failed -> OkMessage(event.id, false, answer.reason)
        }
    }

    private suspend fun holdsAddress(event: Event): Boolean {
        val address =
            Filter(
                kinds = listOf(event.kind),
                authors = listOf(event.pubKey),
                tags = if (event.kind.isAddressable()) mapOf("d" to listOf(event.tags.dTag())) else null,
                limit = 1,
            )
        return storeCall(StoreCalls.CALLER_PROTECTED_UPDATE, StoreCalls.OP_QUERY, StoreCalls.summarise(address)) { store.query<Event>(address) }.isNotEmpty()
    }
}
