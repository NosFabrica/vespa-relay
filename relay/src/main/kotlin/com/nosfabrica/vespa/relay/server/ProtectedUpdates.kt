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
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.EventCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.SessionBackend
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip59Giftwrap.wraps.GiftWrapEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import kotlinx.coroutines.CompletableDeferred

/**
 * Takes a protected event from the mirror when it changes what [store] already holds: a version of a held
 * address, a deletion of a held event, a vanish of an author held. Otherwise this relay would go on serving
 * what its author replaced or deleted. Runs in place of quartz's own path for the event, so it asks the
 * connection's policies and hands the event to the same [backend], which checks the signature.
 */
class ProtectedUpdates(
    val relayPubkey: HexKey,
    private val store: IEventStore,
    private val backend: SessionBackend,
    /** Every url a vanish request may name this relay by. */
    private val servedAt: () -> Set<NormalizedRelayUrl>,
) {
    /** The store's answer to [event], or null when nothing it would change is held. */
    internal suspend fun update(
        event: Event,
        ctx: RequestContext,
    ): OkMessage? {
        if (!changesWhatIsHeld(event)) return null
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

    private suspend fun changesWhatIsHeld(event: Event): Boolean =
        when (event) {
            is DeletionRequestEvent -> deletesHeld(event)
            is RequestToVanishEvent -> vanishesHeld(event)
            else -> holdsAddress(event.kind, event.pubKey, setOf(event.tags.dTag()))
        }

    /** What the store's own NIP-09 would erase: the author's events and gift wraps to them by id, their addresses up to its date. */
    private suspend fun deletesHeld(event: DeletionRequestEvent): Boolean {
        for (ids in event
            .deleteEventIds()
            .filter { it.length == 64 }
            .distinct()
            .chunked(TARGETS)) {
            if (anyHeld(Filter(ids = ids, authors = listOf(event.pubKey))) { it.kind != DeletionRequestEvent.KIND && it.kind != RequestToVanishEvent.KIND }) return true
            if (anyHeld(Filter(ids = ids, kinds = listOf(GiftWrapEvent.KIND), tags = mapOf("p" to listOf(event.pubKey))))) return true
        }
        val addresses = event.deleteAddresses().filter { it.pubKeyHex == event.pubKey && (it.kind.isAddressable() || it.kind.isReplaceable()) }
        return addresses.groupBy({ it.kind }, { it.dTag }).any { (kind, ds) -> holdsAddress(kind, event.pubKey, ds.toSet(), until = event.createdAt) }
    }

    /** What the store's own NIP-62 would erase: anything of the author's, or wrapped to them, dated before it. */
    private suspend fun vanishesHeld(event: RequestToVanishEvent): Boolean {
        if (servedAt().none { event.shouldVanishFrom(it) }) return false
        val before = event.createdAt - 1
        return anyHeld(Filter(authors = listOf(event.pubKey), until = before, limit = 1)) ||
            anyHeld(Filter(kinds = listOf(GiftWrapEvent.KIND), tags = mapOf("p" to listOf(event.pubKey)), until = before, limit = 1))
    }

    /** Whether a version of any of [author]'s addresses of [kind] is held, one per `d` in [ds] when it is addressable. */
    private suspend fun holdsAddress(
        kind: Int,
        author: HexKey,
        ds: Set<String>,
        until: Long? = null,
    ): Boolean {
        val versions = Filter(kinds = listOf(kind), authors = listOf(author), until = until)
        if (!kind.isAddressable()) return anyHeld(versions.copy(limit = 1))
        // An empty `d` is not in the store's tag index, so it is looked for among the author's newest.
        if ("" in ds && anyHeld(versions.copy(limit = TARGETS)) { it.tags.dTag().isEmpty() }) return true
        return ds.filter { it.isNotEmpty() }.chunked(TARGETS).any { anyHeld(versions.copy(tags = mapOf("d" to it), limit = 1)) }
    }

    private suspend fun anyHeld(
        filter: Filter,
        counts: (Event) -> Boolean = { true },
    ): Boolean = storeCall(StoreCalls.CALLER_PROTECTED_UPDATE, StoreCalls.OP_QUERY, StoreCalls.summarise(filter)) { store.query<Event>(filter) }.any(counts)

    private companion object {
        /** Ids or addresses one read asks for. */
        const val TARGETS = 100
    }
}
