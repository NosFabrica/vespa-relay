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

import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
import com.vitorpamplona.quartz.nip01Core.crypto.verifySignature
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Which of a batch's events are worth writing: the duplicate and superseded drops, their probes of
 * the store, and the signature check. Everything it drops is tallied and answered here.
 */
internal class BatchAdmission(
    private val probes: DropProbes,
    private val dedupChunk: Int,
    private val verifyThreads: Int,
    private val writer: StoreWriter,
    private val tally: IngestTally,
    private val logPrefix: String,
    private val nowSeconds: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    private val idGate = ProbeGate(minHitRate = 0.35)

    private val versionGate = ProbeGate(minHitRate = 0.20)

    /** Probes that threw. A failed probe teaches its gate nothing, so it is counted and backed off here instead. */
    private val idProbeTrouble = ProbeTrouble("id", logPrefix)

    private val versionProbeTrouble = ProbeTrouble("version", logPrefix)

    /**
     * The batch's events worth writing, in batch order: duplicates, superseded replaceables and
     * bad signatures dropped and tallied. Only a verified copy may shadow another, and only a copy
     * whose id matches its content may place its group, so no forgery costs the batch a genuine event.
     */
    suspend fun admit(
        batch: List<Inbound>,
        answers: Answers,
    ): List<Int> {
        val fresh = dropDuplicates(batch, answers)
        val hashStartedNs = System.nanoTime()
        val (placed, forged) = ledByContent(batch, fresh, answers)
        // Booked to `verify` without a call of its own, since it is the id half of the check below.
        IngestStats.add("verify", System.nanoTime() - hashStartedNs)
        tally.badSignatures(forged)
        val contests = dropSuperseded(batch, placed, answers)
        if (contests.isEmpty()) return emptyList()
        val winners = ArrayList<Int>(contests.size)
        // Each winner's beaten versions, answered once the winner's own write is judged.
        val superseded = ArrayList<Pair<Int, List<Int>>>()
        var badSigs = 0
        var duplicates = 0
        IngestStats.timed("verify") {
            val leads = verifyLeads(batch, contests)
            for (versions in contests) {
                // One version, one copy: nothing for a check to choose between. A writer whose far
                // side verifies (the relay) refuses a bad one itself, and nothing here is shadowed
                // by it. A contest still verifies, since only a verified candidate may beat another.
                val unchecked = writer.checksSignatures && versions.size == 1 && versions[0].size == 1
                var won = false
                var winner = -1
                for (copies in versions) {
                    if (won) {
                        superseded.add(winner to copies)
                        continue
                    }
                    for ((n, i) in copies.withIndex()) {
                        val msg = batch[i]
                        when {
                            won -> {
                                duplicates++
                                // Heard only once the copy that is written has its own verdict.
                                answers.follow(i, winner)
                            }

                            // The leader's id is already checked against its content; the rest are not.
                            msg.skipVerify || unchecked || (leads?.get(i) ?: verifies(msg.event, idChecked = n == 0)) -> {
                                winners.add(i)
                                won = true
                                winner = i
                            }

                            else -> {
                                badSigs++
                                tally.badSignatureOrigins.note(msg.event, msg.origin, BadSignatures.Check.SIGNATURE.takeIf { n == 0 })
                                answers.answer(i, BAD_SIGNATURE)
                            }
                        }
                    }
                }
            }
        }
        tally.badSignatures(badSigs)
        if (duplicates > 0) {
            tally.reject(RejectionReason.DUPLICATE.take(48), duplicates.toLong())
        }
        for ((winner, copies) in superseded) answers.supersede(winner, copies)
        winners.sort()
        return winners
    }

    /**
     * The signature check of each contest's first candidate, the copy [admit] always checks first, run across
     * [verifyThreads] when a batch has enough of them; null leaves every check to [admit]'s loop. Nothing else is
     * checked ahead, and [admit] still decides in batch order, so outcomes and the order they are answered in hold.
     */
    private suspend fun verifyLeads(
        batch: List<Inbound>,
        contests: List<List<List<Int>>>,
    ): Map<Int, Boolean>? {
        if (verifyThreads <= 1) return null
        val leads = ArrayList<Int>(contests.size)
        for (versions in contests) {
            if (writer.checksSignatures && versions.size == 1 && versions[0].size == 1) continue
            val lead = versions[0][0]
            if (!batch[lead].skipVerify) leads.add(lead)
        }
        if (leads.size < PARALLEL_VERIFY_MIN) return null
        val verified = BooleanArray(leads.size)
        val share = (leads.size + verifyThreads - 1) / verifyThreads
        coroutineScope {
            val parts = leads.indices.chunked(share)
            // The worker checks the first share itself rather than wait idle on the rest.
            val others = parts.drop(1).map { part -> async(Dispatchers.Default) { for (k in part) verified[k] = verifies(batch[leads[k]].event, idChecked = true) } }
            for (k in parts.first()) verified[k] = verifies(batch[leads[k]].event, idChecked = true)
            others.awaitAll()
        }
        return HashMap<Int, Boolean>(leads.size * 2).apply { leads.forEachIndexed { k, i -> put(i, verified[k]) } }
    }

    /** Whether [event]'s signature checks; [idChecked] when its id was already hashed against its content. */
    private fun verifies(
        event: Event,
        idChecked: Boolean,
    ): Boolean = runCatching { if (idChecked) event.verifySignature() else event.verify() }.getOrDefault(false)

    /**
     * The batch's copies of each event, as batch indices by arrival (ephemeral kinds each their
     * own), minus every id the store already holds via [DropProbes.knownIds] when the batch is wide enough
     * to pay for the round trip. Safe on an unverified id: a dropped event is never stored.
     */
    private suspend fun dropDuplicates(
        batch: List<Inbound>,
        answers: Answers,
    ): List<List<Int>> {
        val byId = HashMap<String, MutableList<Int>>(batch.size)
        val copies = ArrayList<MutableList<Int>>(batch.size)
        batch.forEachIndexed { i, msg ->
            if (msg.event.kind.isEphemeral()) {
                copies.add(mutableListOf(i))
            } else {
                byId.getOrPut(msg.event.id) { ArrayList<Int>(1).also { copies.add(it) } }.add(i)
            }
        }

        val probe = probes.knownIds
        // Trusted events skip verification, so they earn the probe nothing.
        val verifiable = copies.count { !batch[it[0]].skipVerify }
        val probed = probe != null && verifiable >= PROBE_MIN_VERIFIABLE && idProbeTrouble.ready() && idGate.worthIt()
        // Null where the probe did not run or failed; a failed probe costs time, never correctness.
        val stored =
            if (!probed) {
                null
            } else {
                probing(idProbeTrouble) {
                    // One store call round the whole probe: the worker is suspended in the fan-out.
                    storeCall(StoreCalls.CALLER_INGEST_DEDUP, StoreCalls.OP_EXISTING_IDS, StoreCalls.ids(copies.size)) {
                        bounded("id") {
                            IngestStats.timed("dedup.pre") {
                                copies
                                    .map { batch[it[0]].event.id }
                                    .chunked(dedupChunk)
                                    .mapBounded(QUERY_FANOUT) { probe(it) }
                                    .flatMapTo(HashSet()) { it }
                            }
                        }
                    }
                }
            }

        val fresh =
            if (stored.isNullOrEmpty()) {
                copies
            } else {
                copies.filter { c -> (batch[c[0]].event.id !in stored).also { new -> if (!new) c.forEach { answers.answer(it, DUPLICATE) } } }
            }
        // Only an answered probe teaches the gate.
        if (stored != null) idGate.record(copies.size, copies.size - fresh.size)
        val dropped = copies.sumOf { it.size } - fresh.sumOf { it.size }
        if (dropped > 0) {
            // The store's own word, so duplicates dropped here and there tally on one line.
            tally.reject(RejectionReason.DUPLICATE.take(48), dropped.toLong())
        }
        return fresh
    }

    /**
     * Each group of [copies] led by its first trusted copy or copy whose id hashes to its content,
     * the only copy whose kind, author and stamp may place the group. Copies ahead of it, and
     * groups with none, are forged; their count is returned beside the groups.
     */
    private fun ledByContent(
        batch: List<Inbound>,
        copies: List<List<Int>>,
        answers: Answers,
    ): Pair<List<List<Int>>, Int> {
        var forged = 0

        fun refuse(i: Int) {
            forged++
            tally.badSignatureOrigins.note(batch[i].event, batch[i].origin, BadSignatures.Check.ID)
            answers.answer(i, BAD_SIGNATURE)
        }
        val led = ArrayList<List<Int>>(copies.size)
        for (c in copies) {
            val lead = c.indexOfFirst { batch[it].skipVerify || runCatching { batch[it].event.verifyId() }.getOrDefault(false) }
            if (lead < 0) {
                c.forEach(::refuse)
                continue
            }
            for (k in 0 until lead) refuse(c[k])
            led.add(if (lead == 0) c else c.subList(lead, c.size))
        }
        return led to forged
    }

    /**
     * Each event's [copies] as one contest, except that every version of a plain replaceable's
     * address joins one contest, newest first, minus those the store already beats via
     * [DropProbes.newestVersions]. Addressables stay the store's business. Read before the writer lock, so not exact.
     * A version dated ahead of the clock or protected (NIP-70) beats nothing in the batch: the relay may refuse
     * it for its date or its publisher, and the current one must still be written. A protected one may still lose to the store's.
     */
    private suspend fun dropSuperseded(
        batch: List<Inbound>,
        copies: List<List<Int>>,
        answers: Answers,
    ): List<List<List<Int>>> {
        // A batch carrying a deletion or a vanish goes to the store whole: an event's fate there
        // depends on its position among the others. Keyed on the kind, not the type.
        val carriesRetraction =
            copies.any { batch[it[0]].event.kind.let { k -> k == DeletionRequestEvent.KIND || k == RequestToVanishEvent.KIND } }
        if (carriesRetraction) return copies.map { listOf(it) }

        val contests = ArrayList<MutableList<List<Int>>>(copies.size)
        val byAddress = HashMap<Pair<Int, String>, MutableList<List<Int>>>()
        val protectedVersions = ArrayList<Pair<Pair<Int, String>, MutableList<List<Int>>>>()
        val now = nowSeconds()
        for (c in copies) {
            val e = batch[c[0]].event
            if (!e.kind.isReplaceable() || e.kind.isAddressable() || e.createdAt > now) {
                contests.add(mutableListOf(c))
            } else if (e.isProtected()) {
                protectedVersions.add((e.kind to e.pubKey) to mutableListOf(c).also { contests.add(it) })
            } else {
                byAddress.getOrPut(e.kind to e.pubKey) { ArrayList<List<Int>>(1).also { contests.add(it) } }.add(c)
            }
        }
        if (byAddress.isEmpty() && protectedVersions.isEmpty()) return contests
        // NIP-01 newest-wins, tie to the lower id.
        val newestFirst = compareByDescending<List<Int>> { batch[it[0]].event.createdAt }.thenBy { batch[it[0]].event.id }
        for (versions in byAddress.values) versions.sortWith(newestFirst)

        val addressed = byAddress.toList() + protectedVersions
        val probe = probes.newestVersions
        if (probe == null || addressed.size < PROBE_MIN_VERIFIABLE || !versionProbeTrouble.ready() || !versionGate.worthIt()) return contests
        val stored = readNewestVersions(probe, addressed.mapTo(HashSet()) { it.first }) ?: return contests
        val beaten = ArrayList<List<Int>>()
        var beatenAddresses = 0
        for ((key, versions) in addressed) {
            val held = stored[key] ?: continue
            // Newest first, so whatever the stored version beats is a suffix.
            val cut = versions.indexOfFirst { held.beats(batch[it[0]].event) }
            if (cut < 0) continue
            val lost = versions.subList(cut, versions.size)
            beaten.addAll(lost)
            lost.clear()
            if (cut == 0) beatenAddresses++
        }
        versionGate.record(addressed.size, beatenAddresses)
        // The stored version is verified, so these lose before any signature is checked.
        if (beaten.isNotEmpty()) answers.reportSuperseded(beaten)
        return contests.filter { it.isNotEmpty() }
    }

    /** One query per kind per chunk of authors; null if the probe failed. */
    private suspend fun readNewestVersions(
        probe: suspend (Int, List<String>) -> Map<String, AddressVersion>,
        addresses: Set<Pair<Int, String>>,
    ): Map<Pair<Int, String>, AddressVersion>? =
        probing(versionProbeTrouble) {
            storeCall(
                StoreCalls.CALLER_INGEST_VERSIONS,
                StoreCalls.OP_NEWEST_VERSIONS,
                "${addresses.map { it.first }.distinct().size} kind(s), ${addresses.size} address(es)",
            ) {
                bounded("version") {
                    IngestStats.timed("versions.pre") {
                        addresses
                            .groupBy({ it.first }, { it.second })
                            .flatMap { (kind, authors) -> authors.chunked(CHECK_CHUNK).map { kind to it } }
                            .mapBounded(QUERY_FANOUT) { (kind, authors) -> probe(kind, authors).mapKeys { (author, _) -> kind to author } }
                            .fold(HashMap()) { all, part -> all.apply { putAll(part) } }
                    }
                }
            }
        }

    /**
     * [read] cut at [DropProbes.timeoutMs], the cut thrown as a [ProbeTimeoutException]: inside the store
     * call it books as `failed`, not as the `cancelled` of a shutdown, and [probing] counts and backs
     * it off like any failed probe. Cancelling the read cancels its HTTP call.
     */
    private suspend fun <T : Any> bounded(
        name: String,
        read: suspend () -> T,
    ): T = withTimeoutOrNull(probes.timeoutMs) { read() } ?: throw ProbeTimeoutException(name, probes.timeoutMs)

    /** [read]'s answer, or null when it threw: counted, logged and backed off in [trouble]. */
    private suspend fun <T> probing(
        trouble: ProbeTrouble,
        read: suspend () -> T,
    ): T? =
        try {
            read().also { trouble.succeeded() }
        } catch (e: Exception) {
            // Swallowed, a shutdown cancellation would write into a closing store.
            currentCoroutineContext().ensureActive()
            trouble.failed(e)
            null
        }

    /** What each drop-probe is currently doing, for the stats line. Empty until a gate has judged anything. */
    fun probeStatus(): String {
        val parts =
            listOfNotNull(
                describeGate("id", idGate, probes.knownIds != null, idProbeTrouble.failures()),
                describeGate("version", versionGate, probes.newestVersions != null, versionProbeTrouble.failures()),
            )
        return if (parts.isEmpty()) "" else "$logPrefix: ingest probes ${parts.joinToString(", ")}"
    }

    private fun describeGate(
        name: String,
        gate: ProbeGate,
        wired: Boolean,
        failures: Long,
    ): String? {
        if (!wired) return "$name off (not wired)"
        val rate = gate.hitRate()
        val judged =
            if (rate == 0.0 && !gate.hasJudged()) null else "${"%.0f".format(rate * 100)}% dropped${if (gate.paying()) "" else ", sampling only"}"
        val failed = if (failures > 0) "$failures failed" else null
        val parts = listOfNotNull(judged, failed)
        return if (parts.isEmpty()) null else "$name ${parts.joinToString(", ")}"
    }

    companion object {
        /** Signature checks a batch must have before [verifyLeads] spreads them over threads; under it, dispatch costs more than it saves. */
        private const val PARALLEL_VERIFY_MIN = 32

        /** Events a batch must expect to verify before the dedup probe is worth its round trip. */
        const val PROBE_MIN_VERIFIABLE = 128

        /** Authors per version query. */
        private const val CHECK_CHUNK = 500
    }
}
