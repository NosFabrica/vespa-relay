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
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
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
    private class Held(
        val id: String,
        val createdAt: Long,
    )

    /** Written under the lock of [SettledIds], read without it. */
    private class Generation(
        val bornMs: Long,
    ) {
        /** An event under its id, or a replaceable under its address. */
        val held = ConcurrentHashMap<String, Held>()

        /** The address each replaceable in [held] is under, by its id, for a deletion that names the id. */
        val addressOf = HashMap<String, String>()

        fun put(
            key: String,
            event: Event,
        ) {
            held.put(key, Held(event.id, event.createdAt))?.let { addressOf.remove(it.id) }
            if (key != event.id) addressOf[event.id] = key
        }

        /** Drops what [name], an id or an address, stands for. */
        fun forget(name: String) {
            held.remove(name)?.let { addressOf.remove(it.id) }
            addressOf.remove(name)?.let { held.remove(it) }
        }
    }

    @Volatile private var young = Generation(nowMs())

    @Volatile private var old = Generation(young.bornMs)

    /** Whether the store held this very event when last asked, within [ttlMs]. */
    fun holds(event: Event): Boolean {
        if (event.kind.isEphemeral()) return false
        val now = nowMs()
        val key = keyOf(event) ?: return false
        for (generation in arrayOf(young, old)) {
            if (now - generation.bornMs >= ttlMs) continue
            // The newer generation's word on an address stands, whatever the older one held.
            generation.held[key]?.let { return it.id == event.id }
        }
        return false
    }

    /** Learns from the store's [outcome] on [event]; a deletion or a vanish forgets what it may have removed. */
    fun settle(
        event: Event,
        outcome: IEventStore.InsertOutcome,
    ) {
        if (event.kind.isEphemeral() || !outcome.saysHeld()) return
        val stored = outcome is IEventStore.InsertOutcome.Accepted
        // `duplicate:` speaks for the id alone, so only a hash that matches makes these tags the held deletion's.
        val deletes = event.kind == DeletionRequestEvent.KIND && (stored || runCatching { event.verifyId() }.getOrDefault(false))
        synchronized(this) {
            if (stored && event.kind == RequestToVanishEvent.KIND) forgetAll()
            if (deletes) event.tags.forEach { tag -> if (tag.size > 1 && (tag[0] == "e" || tag[0] == "a")) forget(tag[1]) }
            val key = keyOf(event) ?: return
            // Workers answer in any order, and the older version is the one the store calls `replaced:`.
            if (listOf(young, old).any { it.held[key]?.beats(event) == true }) return
            generation().put(key, event)
        }
    }

    /** For a delete made around the pipeline, whose events an upstream may offer again. */
    @Synchronized
    fun forgetAll() {
        young = Generation(nowMs())
        old = Generation(young.bornMs)
    }

    private fun forget(name: String) {
        young.forget(name)
        old.forget(name)
    }

    /** The generation taking entries, turned over when it is full or half the clock old. */
    private fun generation(): Generation {
        if (young.held.size >= capacity || nowMs() - young.bornMs >= ttlMs / 2) {
            old = young
            young = Generation(nowMs())
        }
        return young
    }

    /** NIP-01's order of two versions: the newer, or the lower id of one second. */
    private fun Held.beats(event: Event): Boolean = createdAt > event.createdAt || (createdAt == event.createdAt && id < event.id)

    private fun IEventStore.InsertOutcome.saysHeld(): Boolean =
        this is IEventStore.InsertOutcome.Accepted ||
            (this is IEventStore.InsertOutcome.Rejected && reason.startsWith(RejectionReason.PREFIX_DUPLICATE))

    /** The form an `a` tag names an address in, so a deletion finds the entry; null for one too long to keep. */
    private fun keyOf(event: Event): String? {
        if (!event.kind.isAddressable() && !event.kind.isReplaceable()) return event.id
        val d = if (event.kind.isAddressable()) event.tags.dTag() else ""
        // An upstream writes both, and a forged copy of a held id is remembered unchecked.
        if (event.pubKey.length + d.length > MAX_ADDRESS_CHARS) return null
        return "${event.kind}:${event.pubKey}:$d"
    }

    private companion object {
        const val DEFAULT_CAPACITY = 200_000

        const val DEFAULT_TTL_MS = 600_000L

        /** A pubkey and a `d` tag as long as most are; an address past it asks the store every time. */
        const val MAX_ADDRESS_CHARS = 256
    }
}
