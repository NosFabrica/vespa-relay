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

import com.nosfabrica.vespa.relay.ingest.AddressVersion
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
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import com.vitorpamplona.quartz.nip01Core.store.owner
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
    /**
     * The store's answer to [event], or null when nothing it would change is held. The connection reads nothing
     * else until it returns, so a version the store already beats is answered without a write.
     */
    internal suspend fun update(
        event: Event,
        ctx: RequestContext,
    ): OkMessage? {
        when (event) {
            is DeletionRequestEvent -> {
                if (!deletesHeld(event)) return null
            }

            is RequestToVanishEvent -> {
                if (!vanishesHeld(event)) return null
            }

            else -> {
                val held = newestAt(event.kind, event.pubKey, event.tags.dTag()) ?: return null
                if (held.id == event.id) return OkMessage(event.id, true, RejectionReason.DUPLICATE)
                if (AddressVersion(held.createdAt, held.id).beats(event)) return OkMessage(event.id, false, RejectionReason.REPLACED)
            }
        }
        val verdict = ctx.policy.accept(EventCmd(event))
        if (verdict is PolicyResult.Rejected) return OkMessage(event.id, false, verdict.reason, verdict.params)
        val outcome = CompletableDeferred<IEventStore.InsertOutcome>()
        backend.submit(event) { outcome.complete(it) }
        return when (val answer = outcome.await()) {
            is IEventStore.InsertOutcome.Accepted -> OkMessage(event.id, true, "")

            // NIP-01: a duplicate is OK true.
            is IEventStore.InsertOutcome.Rejected -> OkMessage(event.id, answer.reason.startsWith(RejectionReason.PREFIX_DUPLICATE), answer.reason)

            is IEventStore.InsertOutcome.Failed -> OkMessage(event.id, false, answer.reason)
        }
    }

    /** What the store's own NIP-09 would erase: what the author owns by id (their events, gift wraps to them), their addresses up to its date. */
    private suspend fun deletesHeld(event: DeletionRequestEvent): Boolean {
        for (ids in event
            .deleteEventIds()
            .filter { it.length == 64 }
            .distinct()
            .chunked(TARGETS)) {
            if (read(Filter(ids = ids)).any { it.owner() == event.pubKey && it.kind != DeletionRequestEvent.KIND && it.kind != RequestToVanishEvent.KIND }) return true
        }
        val addresses = event.deleteAddresses().filter { it.pubKeyHex == event.pubKey && (it.kind.isAddressable() || it.kind.isReplaceable()) }
        return addresses.groupBy({ it.kind }, { it.dTag }).any { (kind, ds) -> holdsAny(kind, event.pubKey, ds.toSet(), until = event.createdAt) }
    }

    /** What the store's own NIP-62 would erase: anything of the author's, or wrapped to them, dated before it. */
    private suspend fun vanishesHeld(event: RequestToVanishEvent): Boolean {
        if (servedAt().none { event.shouldVanishFrom(it) }) return false
        val before = event.createdAt - 1
        return read(Filter(authors = listOf(event.pubKey), until = before, limit = 1)).isNotEmpty() ||
            read(Filter(kinds = listOf(GiftWrapEvent.KIND), tags = mapOf("p" to listOf(event.pubKey)), until = before, limit = 1)).isNotEmpty()
    }

    /** The version of one address held, or null. */
    private suspend fun newestAt(
        kind: Int,
        author: HexKey,
        d: String,
    ): Event? {
        val versions = Filter(kinds = listOf(kind), authors = listOf(author))
        return when {
            !kind.isAddressable() -> read(versions.copy(limit = 1)).firstOrNull()

            d.isEmpty() -> withoutD(versions)

            // The tag index holds every `d` an event carries; its address is the first.
            else -> read(versions.copy(tags = mapOf("d" to listOf(d)), limit = TARGETS)).firstOrNull { it.tags.dTag() == d }
        }
    }

    /** Whether a version dated by [until] of any of [author]'s addresses of [kind] is held, one per `d` in [ds] when it is addressable. */
    private suspend fun holdsAny(
        kind: Int,
        author: HexKey,
        ds: Set<String>,
        until: Long,
    ): Boolean {
        val versions = Filter(kinds = listOf(kind), authors = listOf(author), until = until)
        if (!kind.isAddressable()) return read(versions.copy(limit = 1)).isNotEmpty()
        if ("" in ds && withoutD(versions) != null) return true
        return ds.filter { it.isNotEmpty() }.chunked(TARGETS).any { read(versions.copy(tags = mapOf("d" to it), limit = 1)).isNotEmpty() }
    }

    /** An empty `d` is not in the store's tag index, so it is looked for among the author's newest. */
    private suspend fun withoutD(versions: Filter): Event? = read(versions.copy(limit = TARGETS)).firstOrNull { it.tags.dTag().isEmpty() }

    private suspend fun read(filter: Filter): List<Event> = storeCall(StoreCalls.CALLER_PROTECTED_UPDATE, StoreCalls.OP_QUERY, StoreCalls.summarise(filter)) { store.query<Event>(filter) }

    private companion object {
        /** Ids or addresses one read asks for. */
        const val TARGETS = 100
    }
}
