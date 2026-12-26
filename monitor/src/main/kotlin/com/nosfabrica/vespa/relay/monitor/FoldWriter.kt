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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.fold.Fingerprint
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.fold.RelayAliases.Learned
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * One fold pass's writes, under one set of limits for the whole pass, so a store that stops answering
 * stops every host's. Each call returns only what the store took: the rest is as if never proved.
 */
internal class FoldWriter(
    private val record: RelayVerdictRecord,
    progress: Processors.Handle?,
    /** The wall clock on one verdict write. */
    deadlineMs: Long,
) {
    // The position counts hosts, not writes.
    private val writer = VerdictWriter(WriteLimits(deadlineMs = deadlineMs), progress, STAGE_PUBLISH, tick = false)

    /** Has the store stopped answering: then nothing a dial could still prove would be written. */
    val stopped: Boolean get() = writer.stoppedBy != null

    /** What [prints], taken through [kinds], proved against each other: a group's folds and its own relays. */
    suspend fun compared(
        proved: Learned,
        leader: NormalizedRelayUrl,
        prints: Map<NormalizedRelayUrl, Fingerprint>,
        kinds: List<Int>?,
    ): Learned =
        write(proved) { url ->
            val sampled = prints[url]?.size ?: 0
            val shared = proved.shared[url] ?: 0
            val canonical = proved.folded[url]
            val groupList = kinds == RelayAliases.GROUP_METADATA_KINDS
            when {
                canonical == null -> {
                    // A cleared url was held up against the leader and every other head; a set, since the leader is often among them.
                    val others = (proved.distinct + leader) - url
                    record.publishFold(url, url, FoldEvidence.distinct(sampled, "${others.size} compared endpoint(s) on this host", shared))
                }

                // Both flags can be set at once; the twin form wins because the pairing is the argument.
                url in proved.twins -> {
                    record.publishFold(url, canonical, FoldEvidence.secureTwin(canonical, sampled, groupList))
                }

                groupList -> {
                    record.publishFold(url, canonical, FoldEvidence.groupList(canonical, sampled, shared))
                }

                else -> {
                    record.publishFold(url, canonical, FoldEvidence.contained(canonical, sampled, shared))
                }
            } != null
        }

    /** [folds] onto [survivor], each of which served the same complete store of [events] event(s). */
    suspend fun wholeStore(
        folds: Learned,
        survivor: NormalizedRelayUrl,
        events: Int,
    ): Learned = write(folds) { record.publishFold(it, survivor, FoldEvidence.wholeStore(survivor, events)) != null }

    /** [folds] onto [survivor] on the shared name: all [urls] of the host answered and none would serve. */
    suspend fun unreadable(
        folds: Learned,
        survivor: NormalizedRelayUrl,
        urls: Int,
    ): Learned = write(folds) { record.publishFold(it, survivor, FoldEvidence.unreadable(urls)) != null }

    private suspend fun write(
        proved: Learned,
        publish: suspend (NormalizedRelayUrl) -> Boolean,
    ): Learned {
        val landed = writer.write((proved.folded.keys + proved.distinct).toList(), publish)
        return Learned(
            folded = proved.folded.filterKeys { it in landed },
            distinct = proved.distinct.filterTo(LinkedHashSet()) { it in landed },
            twins = proved.twins.filterTo(HashSet()) { it in landed },
        )
    }

    /** The writes the store did not take this pass; those hosts are measured again next pass. */
    fun reportUnwritten(label: String) {
        if (writer.unwritten == 0) return
        System.err.println(
            "monitor: $label fold — ${writer.unwritten} verdict(s) NOT written (${writer.wedged} hit the write deadline, " +
                "${writer.declined} failed outright, ${writer.refused} never started" +
                (writer.stoppedBy?.let { "; stopped because $it" }.orEmpty()) +
                "); those hosts are measured again next pass",
        )
    }
}

/** The evidence each kind of fold signs beside its `same-as`. The words are published: a change is a change to every record. */
internal object FoldEvidence {
    /** The alias's window found in the canonical's. */
    fun contained(
        canonical: NormalizedRelayUrl,
        sampled: Int,
        shared: Int,
    ): String = "$sampled newest events, $shared shared with ${canonical.url}"

    /** The one fold whose evidence is not a containment: a `ws://` url and the `wss://` url of the same endpoint, both answering. */
    fun secureTwin(
        canonical: NormalizedRelayUrl,
        sampled: Int,
        /** True when the pair's windows came through [RelayAliases.GROUP_METADATA_KINDS]. */
        groupList: Boolean,
    ): String =
        "same endpoint as ${canonical.url} over TLS, both answered; " +
            if (groupList) "$sampled group definitions here" else "$sampled newest events here"

    /** A fold decided on a relay's complete list of groups rather than a slice of its feed. */
    fun groupList(
        canonical: NormalizedRelayUrl,
        sampled: Int,
        shared: Int,
    ): String = "same group list as ${canonical.url}: $shared of $sampled group definitions shared"

    /** Both urls, and a path on their host no relay list names, served the same complete store: only a server ignoring the path does. */
    fun wholeStore(
        canonical: NormalizedRelayUrl,
        events: Int,
    ): String = "the same complete store of $events event(s) as ${canonical.url}, as a path no relay list names also serves"

    /** The weakest fold: these urls share a host, every one answered, none would serve anything. */
    fun unreadable(urls: Int): String = "nothing readable at any of $urls url(s) on this host; folded on the shared name, not on a measurement"

    /** Fingerprinted and matched nothing it was held up against, signed as `same-as` its own url; [comparedAgainst] names what that was. */
    fun distinct(
        sampled: Int,
        comparedAgainst: String,
        bestShared: Int,
    ): String = "$sampled newest events, best $bestShared shared with $comparedAgainst"
}
