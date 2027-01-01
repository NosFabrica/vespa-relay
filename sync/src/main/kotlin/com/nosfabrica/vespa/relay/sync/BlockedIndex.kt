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

import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import java.io.IOException
import java.util.concurrent.atomic.AtomicLong

/**
 * [inner] plus the remembered ids of blocked authors, so a reconcile reads them as held: the two sets
 * agree, no id is listed and nothing is fetched. For the download side only, since what it adds
 * cannot be pushed, and a retraction audit must not read it as ours.
 */
internal class BlockedIndex(
    private val inner: HeldIndex,
    private val ledger: BlockedLedger,
) : HeldIndex {
    override suspend fun count(window: Filter): Int? = inner.count(window)?.let { held -> (held.toLong() + ledger.count(window)).coerceAtMost(Int.MAX_VALUE.toLong()).toInt() }

    override suspend fun entriesFor(window: Filter): List<IdAndTime> {
        // The store first: an event is recorded before it is erased, so one gone from the store by now is in the
        // relay's ledger. A copy can be a poll behind it: what that misses is downloaded once, dropped and recorded.
        val held = inner.entriesFor(window)
        return withBlocked(held, ledger.entries(window))
    }

    override suspend fun heldAmong(
        window: Filter,
        ids: List<String>,
    ): List<IdAndTime> {
        val held = inner.heldAmong(window, ids)
        // Only those the store lacks: the ledger is read from end to end, whatever is asked of it.
        val ours = held.mapTo(HashSet(held.size * 2)) { it.id }
        return held + ledger.among(window, ids.filterNot { it in ours })
    }

    private fun withBlocked(
        held: List<IdAndTime>,
        blocked: List<IdAndTime>,
    ): List<IdAndTime> {
        if (blocked.isEmpty()) return held
        // Once each: a negentropy set refuses a repeated id.
        val seen = HashSet<String>((held.size + blocked.size) * 2)
        return ArrayList<IdAndTime>(held.size + blocked.size).apply {
            for (e in held) if (seen.add(e.id)) add(e)
            for (e in blocked) if (seen.add(e.id)) add(e)
        }
    }
}

/** Drops what a blocked author signed before it costs anything, remembering the ids the ledger had not seen. */
internal class BlockedDrops(
    private val ledger: BlockedLedger,
) {
    /** Events of blocked authors dropped since boot. */
    val dropped = AtomicLong()

    /** Ids recorded since boot: events this relay never held, offered by a peer. */
    val learned = AtomicLong()

    /** Ids that could not be recorded since boot. */
    private val failed = AtomicLong()

    fun drops(event: Event): Boolean {
        if (event.pubKey !in ledger.blocked()) return false
        dropped.incrementAndGet()
        try {
            ledger.recordIfNew(event.pubKey, BlockedId(event.id, event.createdAt, event.kind)) {
                runCatching { event.verify() }.getOrDefault(false).also { if (it) learned.incrementAndGet() }
            }
        } catch (e: IOException) {
            // Dropped all the same: thrown, it would end the visit that delivered the event, on every visit.
            if (failed.getAndIncrement() == 0L) System.err.println("router: cannot remember a blocked author's id (${e::class.simpleName}: ${e.message}); it will be downloaded again")
        }
        return true
    }

    /** For the health line; null when there is nothing to say. */
    fun summary(): String? {
        val authors = ledger.blocked().size
        val drops = "blocked $authors author(s), ${dropped.get()} event(s) dropped, ${learned.get()} new" + if (failed.get() > 0) ", ${failed.get()} NOT remembered" else ""
        return listOfNotNull(ledger.trouble(), drops.takeIf { authors > 0 }).joinToString("; ").ifEmpty { null }
    }
}
