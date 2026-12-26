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
package com.nosfabrica.vespa.relay.ingest

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import java.util.concurrent.ConcurrentHashMap

/**
 * Ids the store lately said it holds, so the next upstream's copy is answered `duplicate:` without a
 * place in the queue. A replaceable is held by its address, so only its newest known version answers
 * here and an older one still reaches the store's `replaced:`. Entries last at most [ttlMs].
 */
class SettledIds(
    /** Entries in one of the two generations; the older one is dropped whole when the newer fills. */
    private val capacity: Int = DEFAULT_CAPACITY,
    private val ttlMs: Long = DEFAULT_TTL_MS,
    private val nowMs: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    private class Generation(
        val bornMs: Long,
    ) {
        /** An id under itself, or a replaceable's id under its address. */
        val held = ConcurrentHashMap<String, String>()
    }

    @Volatile private var young = Generation(nowMs())

    @Volatile private var old = Generation(young.bornMs)

    /** Whether the store held this very event when last asked, within [ttlMs]. */
    fun holds(event: Event): Boolean {
        if (event.kind.isEphemeral()) return false
        val now = nowMs()
        val key = keyOf(event)
        for (generation in arrayOf(young, old)) {
            if (now - generation.bornMs >= ttlMs) continue
            // The newer generation's word on an address stands, whatever the older one held.
            generation.held[key]?.let { return it == event.id }
        }
        return false
    }

    /** Learns from the store's [outcome] on [event]; a deletion or a vanish forgets what it may have removed. */
    fun settle(
        event: Event,
        outcome: IEventStore.InsertOutcome,
    ) {
        if (event.kind.isEphemeral() || !outcome.saysHeld()) return
        when (event.kind) {
            RequestToVanishEvent.KIND -> forgetAll()
            DeletionRequestEvent.KIND -> event.tags.forEach { tag -> if (tag.size > 1 && (tag[0] == "e" || tag[0] == "a")) forget(tag[1]) }
        }
        generation().held[keyOf(event)] = event.id
    }

    /** For a delete made around the pipeline, whose events an upstream may offer again. */
    @Synchronized
    fun forgetAll() {
        young = Generation(nowMs())
        old = Generation(young.bornMs)
    }

    private fun forget(key: String) {
        young.held.remove(key)
        old.held.remove(key)
    }

    /** The generation taking entries, turned over when it is full or half the clock old. */
    private fun generation(): Generation {
        if (!spent(young)) return young
        return synchronized(this) {
            if (spent(young)) {
                old = young
                young = Generation(nowMs())
            }
            young
        }
    }

    private fun spent(generation: Generation): Boolean = generation.held.size >= capacity || nowMs() - generation.bornMs >= ttlMs / 2

    private fun IEventStore.InsertOutcome.saysHeld(): Boolean =
        this is IEventStore.InsertOutcome.Accepted ||
            (this is IEventStore.InsertOutcome.Rejected && reason.startsWith(RejectionReason.PREFIX_DUPLICATE))

    /** The form an `a` tag names an address in, so a deletion finds the entry. */
    private fun keyOf(event: Event): String =
        when {
            event.kind.isAddressable() -> "${event.kind}:${event.pubKey}:${event.tags.dTag()}"
            event.kind.isReplaceable() -> "${event.kind}:${event.pubKey}:"
            else -> event.id
        }

    private companion object {
        const val DEFAULT_CAPACITY = 200_000

        const val DEFAULT_TTL_MS = 600_000L
    }
}
