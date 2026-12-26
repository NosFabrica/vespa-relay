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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.ErasedEvent
import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.util.fmtCount
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlin.coroutines.CoroutineContext

/**
 * Makes the store and the [ledger] match the ban list: a banned author's events are erased in the
 * background, each id recorded first so the sync never fetches it again, and an unbanned author is
 * forgotten. Every ban is swept again at boot, which finishes an erase a restart cut.
 */
class BanSweeper(
    private val banned: () -> Set<HexKey>,
    /** The store's `eraseAuthor`: everything one key signed, each batch announced before it goes. */
    private val erase: suspend (HexKey, suspend (List<ErasedEvent>) -> Unit) -> Long,
    /** Null keeps no ids: the events still go, and the sync downloads them again. */
    private val ledger: BlockedLedger?,
    private val pollMs: Long = POLL_MS,
    /** Between an author's passes: long enough for a write admitted before the ban to land. */
    private val settleMs: Long = SETTLE_MS,
    parentContext: CoroutineContext = SupervisorJob() + Dispatchers.IO,
) : AutoCloseable {
    private val scope = CoroutineScope(parentContext)
    private val sweeps = HashMap<HexKey, Job>()
    private val permits = Semaphore(ERASES_AT_ONCE)

    /** Failures already said, so one that stands is not repeated on every poll. */
    private val said = HashSet<String>()

    /** Polled, since quartz tells nobody of an unban. */
    fun start(): BanSweeper {
        scope.launch {
            while (isActive) {
                val _ = attempt("could not read the ban list or the ledger, so no ban or unban is acted on") { reconcile() }
                delay(pollMs)
            }
        }
        return this
    }

    /** Starts a sweep for each new ban and forgets each lifted one. Never waits for an erase. */
    @Synchronized
    fun reconcile() {
        // A hand-written state file may hold anything.
        val now = banned().map { it.lowercase() }.filter(Hex::isHex64).toSet()
        val remembered = ledger?.blocked().orEmpty()
        // Only a ban seen here can be seen lifted: a boot that lost its ban list must not lose the ids, which nothing can rebuild.
        for (author in sweeps.keys - now) {
            sweeps.getValue(author).cancel()
            val forgotten =
                attempt("could not forget ${author.take(12)}…") {
                    ledger?.unblock(author)
                    System.err.println("ban sweep: ${author.take(12)}… is no longer banned; its events may be stored and mirrored again")
                }
            if (forgotten) sweeps.remove(author)
        }
        for (author in remembered - now - sweeps.keys) {
            if (said.add("unlisted $author")) {
                System.err.println(
                    "ban sweep: ${author.take(12)}… is in BLOCKED_IDS_DIR and not in the ban list; its ids are kept and the sync still drops it. " +
                        "Ban it again, or ban and unban it to let it back",
                )
            }
        }
        for (author in now - sweeps.keys) {
            // Before the erase and not inside it: the sync stops forwarding this author while the erase runs.
            // Without its ledger the erase would lose the ids, so a failure here is tried again on the next poll.
            val blocked = attempt("could not open the ledger of ${author.take(12)}…, so nothing of it is erased yet") { ledger?.block(author) }
            if (blocked) sweeps[author] = scope.launch { sweep(author) }
        }
    }

    /**
     * What a NIP-86 ban erases: an author-only [filter] goes in the background, since there may be millions
     * and one delete would hold every writer until it ended. Any other goes to [delete].
     */
    suspend fun purge(
        filter: Filter,
        delete: suspend (Filter) -> Unit,
    ) {
        // By its JSON: quartz's Filter has no equals.
        val authors = filter.authors
        if (authors != null && filter.toJson() == Filter(authors = authors).toJson()) sweepAgain(authors) else delete(filter)
    }

    /** From the start, even where a sweep is done: an unban and a new ban between two polls let writes in unseen. */
    @Synchronized
    private fun sweepAgain(authors: List<HexKey>) {
        val now = banned().map { it.lowercase() }
        for (author in authors.map { it.lowercase() }) if (author in now) sweeps.remove(author)?.cancel()
        reconcile()
    }

    private suspend fun sweep(author: HexKey) {
        var total = 0L
        var reported = 0L
        var passes = 0
        while (true) {
            val erased =
                try {
                    permits.withPermit {
                        erase(author) { batch ->
                            ledger?.record(author, batch.map { BlockedId(it.id, it.createdAt, it.kind) })
                            if (total == 0L) System.err.println("ban sweep: erasing the events of ${author.take(12)}…" + if (ledger == null) " (BLOCKED_IDS_DIR unset: the sync will download them again)" else "")
                            total += batch.size
                            if (total - reported >= REPORT_EVERY) {
                                reported = total
                                System.err.println("ban sweep: ${fmtCount(total.toInt())} event(s) of ${author.take(12)}… so far")
                            }
                        }
                    }
                } catch (e: Exception) {
                    // An unban or shutdown rethrows here. A stray CancellationException is a failed pass: a sweep it
                    // ended would stay in [sweeps] as done, its events never erased.
                    currentCoroutineContext().ensureActive()
                    System.err.println("ban sweep: ${author.take(12)}… stopped (${e::class.simpleName}: ${e.message}); trying again in ${settleMs / 1000}s")
                    null
                }
            // Two passes at least: the second sees what was already admitted when the ban came.
            if (erased == 0L && passes++ > 0) break
            delay(settleMs)
        }
        if (total > 0) System.err.println("ban sweep: done, ${fmtCount(total.toInt())} event(s) of ${author.take(12)}… erased")
    }

    private inline fun attempt(
        failure: String,
        block: () -> Unit,
    ): Boolean =
        try {
            block()
            said.remove(failure)
            true
        } catch (e: Exception) {
            if (said.add(failure)) System.err.println("ban sweep: $failure (${e::class.simpleName}: ${e.message})")
            false
        }

    override fun close() {
        scope.cancel()
    }

    companion object {
        private const val POLL_MS = 5_000L
        private const val SETTLE_MS = 30_000L
        private const val ERASES_AT_ONCE = 2
        private const val REPORT_EVERY = 100_000L
    }
}
