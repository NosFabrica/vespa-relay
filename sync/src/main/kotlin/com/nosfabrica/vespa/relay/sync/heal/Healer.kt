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
package com.nosfabrica.vespa.relay.sync.heal

import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PublishResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.publishAndCollectResults
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import java.util.concurrent.atomic.AtomicLong

/**
 * Which of an author's vanish requests a relay may be handed: `ALL_RELAYS` and the relay's
 * own url, nothing else. The scope filter runs before the newest-wins pick, or a newer
 * relay-scoped request would mask an older `ALL_RELAYS` one.
 */
internal object VanishTargets {
    fun pushableTo(
        candidates: List<RequestToVanishEvent>,
        url: NormalizedRelayUrl,
    ): RequestToVanishEvent? = candidates.filter { it.shouldVanishFrom(url) }.maxByOrNull { it.createdAt }
}

/** How hard the healer is allowed to push. A pass runs inside a visit, so each bound also bounds the visit. */
data class HealSettings(
    val pacePerPushMs: Long = 40,
    val okTimeoutSeconds: Long = 15,
    /** Repairs one drain pass may attempt before leaving the rest for next time. */
    val maxPerPass: Int = 500,
    /** Unanswered pushes in a row that end the pass: a relay this quiet will not answer the next one. */
    val maxSilentInARow: Int = DEFAULT_MAX_SILENT_IN_A_ROW,
    /** Wall-clock a pass may spend before it leaves the rest queued. */
    val passBudgetMs: Long = DEFAULT_PASS_BUDGET_MS,
    /** Passes that may try one repair without a verdict on it before it is dropped, to be found again on the next stale offer. */
    val maxTries: Int = DEFAULT_MAX_TRIES,
) {
    companion object {
        const val DEFAULT_MAX_TRIES = 5
        const val DEFAULT_MAX_SILENT_IN_A_ROW = 3
        const val DEFAULT_PASS_BUDGET_MS = 2L * 60 * 1000
    }
}

/**
 * Hands upstreams the thing that supersedes the stale copy they served us. A repair can only
 * be queued because the relay served its own stale copy, so the push changes the version a
 * relay serves and never the distribution set.
 */
class Healer(
    private val client: INostrClient,
    private val store: IEventStore,
    private val queue: HealQueue,
    private val caps: WriteCapability,
    private val refused: RefusedIds,
    private val servingPressure: ServingPressure?,
    private val settings: HealSettings = HealSettings(),
    /** One push and its `OK`, or null for no answer; quartz's publish unless a test stands in. */
    private val push: suspend (Event, NormalizedRelayUrl, Long) -> PublishResult? = { event, url, timeoutSeconds ->
        client.publishAndCollectResults(event, setOf(url), timeoutSeconds)[url]
    },
) {
    val pushed = AtomicLong()
    val accepted = AtomicLong()
    val refusedByPolicy = AtomicLong()
    val skippedVanished = AtomicLong()
    private val passes = AtomicLong()

    /**
     * Pushes what is queued for [url], at the end of that relay's visit while its connection
     * is live. Usually the previous visit's discoveries: this visit's refusals land in the
     * queue after the drain has run, and the queue coalesces, so nothing is lost. However the
     * pass ends, a repair it did not settle goes back on the queue.
     */
    suspend fun drain(url: NormalizedRelayUrl) {
        if (caps.isClosed(url)) {
            // It has told us, and the closure has not lapsed: nothing to learn and nothing to gain.
            queue.discard(url)
            return
        }
        val work = queue.drain(url, settings.maxPerPass)
        if (work.isEmpty()) return

        val pass = passes.incrementAndGet()
        val vanishCache = HashMap<String, Boolean>()
        val entries = work.entries.toList()
        val startedMs = System.currentTimeMillis()
        var next = 0
        var attempted = 0
        var accepts = 0
        var silentInARow = 0
        // Why the pass stopped before its work ran out; the rest goes back on the queue.
        var cut: String? = null

        /** Queues entry [at] for a later pass, unless enough passes have tried it. */
        fun tryAgain(at: Int) {
            val (key, stale) = entries[at]
            if (stale.tries + 1 < settings.maxTries) queue.giveBack(url, key, stale.copy(tries = stale.tries + 1)) else queue.dropped.incrementAndGet()
        }

        while (next < entries.size) {
            if (caps.isClosed(url)) break
            if (System.currentTimeMillis() - startedMs >= settings.passBudgetMs) {
                cut = "its ${settings.passBudgetMs / 1000}s budget ran out"
                break
            }
            val at = next++
            val (key, stale) = entries[at]

            try {
                servingPressure?.backoffMs()?.takeIf { it > 0 }?.let { delay(it) }

                // Not consent: the author asked to leave this relay and it kept serving them.
                // The repair for that pair is the vanish request itself.
                if (key.mode == HealMode.CONTENT && vanishedFrom(key.pubkey, url, vanishCache)) {
                    skippedVanished.incrementAndGet()
                    continue
                }

                val event = resolve(key, url) ?: continue
                if (attempted++ > 0 && settings.pacePerPushMs > 0) delay(settings.pacePerPushMs)
                val result = push(event, url, settings.okTimeoutSeconds)
                pushed.incrementAndGet()

                // No answer at all is silence, the same as a timeout.
                val verdict = result?.let { OkClassifier.classify(it.accepted, it.message, it.isTransportFailure) } ?: PushVerdict.SILENT
                if (verdict == PushVerdict.SILENT) silentInARow++ else silentInARow = 0

                // Any answer refutes the doubt `strike` accumulates, which is about silence.
                // CLOSED is excluded because it is a verdict, not a sign of life.
                if (verdict != PushVerdict.SILENT && verdict != PushVerdict.CLOSED) caps.succeeded(url)

                when (verdict) {
                    PushVerdict.ACCEPTED -> {
                        accepted.incrementAndGet()
                        accepts++
                    }

                    PushVerdict.CLOSED -> {
                        caps.close(url, result?.message.orEmpty())
                        refusedByPolicy.incrementAndGet()
                        // It will refuse the next repair identically, so the served id is
                        // suppressed without waiting for a second refusal.
                        refused.suppressNow(stale.id, stale.createdAt)
                        break
                    }

                    PushVerdict.SILENT -> {
                        caps.strike(url, pass)
                        if (silentInARow >= settings.maxSilentInARow) {
                            cut = "$silentInARow push(es) in a row went unanswered"
                            // The entry that drew the cut goes back with the rest.
                            next = at
                            break
                        }
                        tryAgain(at)
                    }

                    PushVerdict.THROTTLED -> {
                        cut = "the relay is rate-limiting us"
                        next = at
                        break
                    }

                    PushVerdict.AUTH -> {
                        cut = "the relay asked us to authenticate first"
                        next = at
                        break
                    }

                    PushVerdict.RETRY -> {
                        tryAgain(at)
                    }

                    PushVerdict.IGNORE -> {
                        // Neither ends the push loop nor asks for another try.
                    }
                }
            } catch (e: CancellationException) {
                // The entry in hand may have been delivered; pushing it twice is harmless.
                for (i in at until entries.size) queue.giveBack(url, entries[i].key, entries[i].value)
                throw e
            } catch (e: Exception) {
                tryAgain(at)
                System.err.println("router: heal ${url.url} failed on ${key.mode} ${key.pubkey.take(8)}: ${e.message}")
            }
        }

        // A closed relay's queue is discarded on its next drain, so only a cut pass gives work back.
        if (cut != null && !caps.isClosed(url)) {
            for (i in next until entries.size) queue.giveBack(url, entries[i].key, entries[i].value)
        }
        if (attempted > 0 || cut != null) {
            System.err.println(
                "router: heal ${url.url} pushed $attempted repair(s), $accepts accepted" +
                    (cut?.let { " — stopped because $it; ${entries.size - next} left queued" } ?: ""),
            )
        }
    }

    /**
     * What to hand over, resolved now rather than when queued: a version superseded since
     * pushes the newest, and an event retracted since pushes the retraction instead. Never a protected
     * one (NIP-70): only its author may publish it, and the relay's refusal would close it to every repair.
     */
    private suspend fun resolve(
        key: HealKey,
        url: NormalizedRelayUrl,
    ): Event? =
        when (key.mode) {
            HealMode.CONTENT -> {
                // The index holds no empty `d`, so that address is told apart on what comes back.
                read(
                    Filter(
                        kinds = listOf(key.kind),
                        authors = listOf(key.pubkey),
                        tags = key.dTag?.takeIf { it.isNotEmpty() }?.let { mapOf("d" to listOf(it)) },
                    ),
                ).filter { key.dTag == null || it.dTag() == key.dTag }.maxByOrNull { it.createdAt }?.takeUnless { it.isProtected() }
            }

            HealMode.DELETION -> {
                read(
                    Filter(
                        kinds = listOf(5),
                        authors = listOf(key.pubkey),
                        tags = key.victimId?.let { mapOf("e" to listOf(it)) },
                    ),
                ).filterNot { it.isProtected() }.maxByOrNull { it.createdAt }
            }

            HealMode.VANISH -> {
                VanishTargets.pushableTo(
                    read(Filter(kinds = listOf(RequestToVanishEvent.KIND), authors = listOf(key.pubkey)))
                        .filterIsInstance<RequestToVanishEvent>()
                        .filterNot { it.isProtected() },
                    url,
                )
            }
        }

    /** One store read, booked as this subsystem's under [StoreCalls]. */
    private suspend fun read(filter: Filter): List<Event> =
        storeCall(StoreCalls.CALLER_HEAL_RESOLVE, StoreCalls.OP_QUERY, StoreCalls.summarise(filter)) {
            store.query<Event>(filter)
        }

    private suspend fun vanishedFrom(
        pubkey: String,
        url: NormalizedRelayUrl,
        cache: MutableMap<String, Boolean>,
    ): Boolean =
        cache.getOrPut(pubkey) {
            read(Filter(kinds = listOf(RequestToVanishEvent.KIND), authors = listOf(pubkey)))
                .filterIsInstance<RequestToVanishEvent>()
                .any { it.shouldVanishFrom(url) }
        }

    fun summary(): String =
        "heal ${pushed.get()} pushed, ${accepted.get()} accepted, ${refusedByPolicy.get()} refused, " +
            "${caps.closedCount()}/${caps.probedCount()} relay(s) write-closed, ${queue.size()} queued" +
            (if (queue.dropped.get() > 0) ", ${queue.dropped.get()} dropped" else "")
}
