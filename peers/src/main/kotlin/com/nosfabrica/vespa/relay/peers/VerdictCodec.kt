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
package com.nosfabrica.vespa.relay.peers

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer

/**
 * How a verdict is written on a kind 30166 record and read back: the tags, where each carries its
 * measured-at stamp and rules epoch, which of them each pass owns, and what still counts as current.
 */
object VerdictCodec {
    /** The url a record is about, its `d` tag as written. */
    fun subjectOf(event: Event): String? = event.tags.firstOrNull { it.size > 1 && it[0] == "d" }?.get(1)

    /**
     * [subjectOf] as a key to verdicts: any url quartz normalizes, `.onion` included, since a read
     * answers about urls its caller already holds. [RelayDiscovery] turns a subject into a url to dial instead.
     */
    internal fun subjectUrlOf(event: Event): NormalizedRelayUrl? = subjectOf(event)?.let(RelayUrlNormalizer::normalizeOrNull)

    /** The fitness pass's own tag: a NIP-32 label under [FITNESS_NAMESPACE], told apart by namespace since `l` is shared vocabulary. */
    fun isFitnessLabel(tag: Array<String>): Boolean = tag.size > LABEL_NAMESPACE_INDEX && tag[0] == LABEL_TAG && tag[LABEL_NAMESPACE_INDEX] == FITNESS_NAMESPACE

    /**
     * [event]'s fitness label if it is one we would still act on: under [FITNESS_EPOCH] and measured
     * since [floor] by its own stamp, never the record's `createdAt`, which every writer bumps.
     */
    fun currentFitnessLabel(
        event: Event,
        floor: Long,
    ): Array<String>? =
        event.tags.firstOrNull(::isFitnessLabel)?.takeIf {
            it.getOrNull(LABEL_EPOCH_INDEX) == FITNESS_EPOCH &&
                (it.getOrNull(LABEL_MEASURED_AT_INDEX)?.toLongOrNull() ?: Long.MIN_VALUE) >= floor
        }

    /** The fold's tag: `["same-as", <url>, <evidence>, <measured-at>, <epoch>]`, pointing at itself for a distinct url. */
    const val SAME_AS_TAG = "same-as"

    /** The stability verdict's tag, same shape; its value is "true"/"false", not the score. */
    const val SELF_CONSISTENT_TAG = "self-consistent"

    const val CONSISTENT_YES = "true"

    const val CONSISTENT_NO = "false"

    /** Where a verdict tag carries the unix second it was measured. Absent reads as stale. */
    private const val MEASURED_AT_INDEX = 3

    /** Where a verdict tag carries the rules it was measured under. */
    private const val EPOCH_INDEX = 4

    /**
     * The version of the fold's decision rules. Bump it in the same commit as any change to
     * what a fingerprint concludes; the cost is a full re-fingerprint of the store.
     */
    const val FOLD_EPOCH = "4"

    /** The same lever for the stability verdict, a separate measurement. */
    const val CONSISTENCY_EPOCH = "1"

    /** NIP-32's label, where the fitness grade lives: `["l", <grade>, <namespace>, <evidence>, <measured-at>, <epoch>]`. */
    const val LABEL_TAG = "l"

    /** NIP-32's namespace declaration, which every `l` on this record needs. */
    const val LABEL_NAMESPACE_TAG = "L"

    /** Whose vocabulary the grade is written in. Named for the judgement, not for us. */
    const val FITNESS_NAMESPACE = "relay.fitness"

    /**
     * The NIP-32 namespace for what the monitor measured about NIP-77, apart from the grade: NIP-01
     * ORs the values inside one `#l`, so "prime and speaks negentropy" is the grade on `relaySource`
     * and this on `gatedBy`, which intersects them.
     */
    const val NEGENTROPY_NAMESPACE = "relay.negentropy"

    /** Answered a NEG-OPEN when the fitness pass asked; never the relay's own NIP-11 claim. */
    const val SPEAKS_NEGENTROPY = "negentropy"

    /** Declined it. A relay with no measurement carries neither, which is not a "no". */
    const val REFUSES_NEGENTROPY = "no-negentropy"

    /** Every label namespace the fitness pass replaces on each write. */
    private val OWNED_NAMESPACES = setOf(FITNESS_NAMESPACE, NEGENTROPY_NAMESPACE)

    const val LABEL_NAMESPACE_INDEX = 2

    const val NAMESPACE_DECLARATION_INDEX = 1

    /** One place right of [MEASURED_AT_INDEX], because NIP-32 spent index 2 on the namespace. */
    const val LABEL_MEASURED_AT_INDEX = 4

    const val LABEL_EVIDENCE_INDEX = 3

    const val LABEL_EPOCH_INDEX = 5

    /** Where the grade used to live, now the software field; `FitnessRetirement.retireStale` looks for it. */
    const val LEGACY_STATUS_TAG = RelayFacts.SOFTWARE_TAG

    /** Measured: does the relay honour `until`, so a paged walk can terminate? */
    const val PAGEABLE_TAG = "pageable"

    /** Measured: did the events it served match the filter? A relay may page perfectly and serve the wrong kind. */
    const val COMPLIANT_TAG = "compliant"

    /** Measured: did it answer a NEG-OPEN? */
    const val NIP77_TAG = "nip77"

    /** The fitness verdict's rules version; `FitnessRetirement.retireStale` takes back older ones at boot. */
    const val FITNESS_EPOCH = "4"

    /**
     * Is this verdict one we would still act on: under the current rules and within its TTL?
     * Aged by the tag's own stamp, never the event's `createdAt`, which every writer bumps.
     */
    internal fun current(
        tag: Array<String>,
        epoch: String,
        floor: Long,
    ): Boolean {
        if (tag.getOrNull(EPOCH_INDEX) != epoch) return false
        val measuredAt = tag.getOrNull(MEASURED_AT_INDEX)?.toLongOrNull() ?: return false
        return measuredAt >= floor
    }

    /**
     * [event]'s `true`/`false` answer on its [name] tag, if current under [epoch]; null when absent, stale,
     * or unreadable, which is no verdict rather than a "no".
     */
    internal fun currentAnswer(
        event: Event,
        name: String,
        epoch: String,
        floor: Long,
    ): Boolean? =
        when (
            event.tags
                .firstOrNull { it.size > 1 && it[0] == name }
                ?.takeIf { current(it, epoch, floor) }
                ?.get(1)
        ) {
            "true" -> true
            "false" -> false
            else -> null
        }

    internal fun consistencyTag(
        consistent: Boolean,
        evidence: String,
        measuredAt: Long,
    ): Array<String> = arrayOf(SELF_CONSISTENT_TAG, if (consistent) CONSISTENT_YES else CONSISTENT_NO, evidence, measuredAt.toString(), CONSISTENCY_EPOCH)

    internal fun foldTag(
        sameAs: NormalizedRelayUrl,
        evidence: String,
        measuredAt: Long,
    ): Array<String> = arrayOf(SAME_AS_TAG, sameAs.url, evidence, measuredAt.toString(), FOLD_EPOCH)

    /**
     * The fitness pass's tags: the grade as a NIP-32 label under [FITNESS_NAMESPACE], the measured facts, and
     * what the pass learned on the way. NIP-32 fixes index 2 as the namespace, so the label carries
     * evidence, measured-at and epoch one place right of the other tags.
     */
    internal fun fitnessTags(
        status: String,
        evidence: String,
        pageable: Fact?,
        nip77: Fact?,
        compliant: Fact?,
        facts: RelayFacts,
        measuredAt: Long,
    ): List<Array<String>> {
        val at = measuredAt.toString()
        return buildList {
            add(arrayOf(LABEL_TAG, status, FITNESS_NAMESPACE, evidence, at, FITNESS_EPOCH))
            add(arrayOf(LABEL_NAMESPACE_TAG, FITNESS_NAMESPACE))
            pageable?.let { (yes, why) -> add(arrayOf(PAGEABLE_TAG, if (yes) "true" else "false", why, at, FITNESS_EPOCH)) }
            nip77?.let { (yes, why) ->
                add(arrayOf(NIP77_TAG, if (yes) "true" else "false", why, at, FITNESS_EPOCH))
                // The same fact as a NIP-32 label: NIP-01 indexes single-letter tags only, so a stream
                // can select on this and never on `nip77`; its own namespace keeps it apart from the grade.
                add(arrayOf(LABEL_TAG, if (yes) SPEAKS_NEGENTROPY else REFUSES_NEGENTROPY, NEGENTROPY_NAMESPACE, why, at, FITNESS_EPOCH))
                add(arrayOf(LABEL_NAMESPACE_TAG, NEGENTROPY_NAMESPACE))
            }
            compliant?.let { (yes, why) -> add(arrayOf(COMPLIANT_TAG, if (yes) "true" else "false", why, at, FITNESS_EPOCH)) }
            addAll(facts.tags())
        }
    }

    /**
     * Everything the fitness pass replaces on each write. `l` and `L` are shared vocabulary, so
     * only our own namespace inside them is owned; the facts are owned whole even on a pass
     * that learned none, or a changed verdict would carry the old rtt and software.
     */
    internal fun ownedByFitness(tag: Array<String>): Boolean =
        when (val name = tag.firstOrNull()) {
            null -> false
            LABEL_TAG -> tag.getOrNull(LABEL_NAMESPACE_INDEX).let { it == null || it in OWNED_NAMESPACES }
            LABEL_NAMESPACE_TAG -> tag.getOrNull(NAMESPACE_DECLARATION_INDEX).let { it == null || it in OWNED_NAMESPACES }
            PAGEABLE_TAG, NIP77_TAG, COMPLIANT_TAG -> true
            else -> name in RelayFacts.OWNED
        }

    /** [text] without the characters the store refuses an event for (`VespaText`), and the few other controls it takes. */
    internal fun storable(text: String): String {
        fun refused(cp: Int) = Character.isISOControl(cp) || cp in 0xD800..0xDFFF || cp in 0xFDD0..0xFDEF || cp and 0xFFFE == 0xFFFE
        if (text.codePoints().noneMatch(::refused)) return text
        return buildString { text.codePoints().forEach { if (!refused(it)) appendCodePoint(it) } }
    }

    /** [RecordEdits.edit]'s ordinary ownership: these tag names, whole. Wrong for the shared `l`/`L`. */
    internal fun owning(vararg names: String): (Array<String>) -> Boolean = { it.firstOrNull() in names }
}

/** The sets [RelayVerdictRecord.Verdicts] carries while a read fills them in: a verdict measured before [floor], or under older rules, is dropped. */
internal class VerdictBuilder(
    private val floor: Long,
) {
    private val aliases = HashMap<NormalizedRelayUrl, NormalizedRelayUrl>()
    private val distinct = HashSet<NormalizedRelayUrl>()
    private val consistent = HashSet<NormalizedRelayUrl>()
    private val inconsistent = HashSet<NormalizedRelayUrl>()
    private val speaksNegentropy = HashMap<NormalizedRelayUrl, Boolean>()
    private val measured = HashSet<NormalizedRelayUrl>()
    private val recorded = HashSet<NormalizedRelayUrl>()
    private val fitness = HashMap<NormalizedRelayUrl, RelayVerdictRecord.StandingGrade>()
    private val staleFolds = HashSet<NormalizedRelayUrl>()

    /** Newest wins: a store should hold one record per address, and "should" is not a guarantee. */
    private val fitnessFrom = HashMap<NormalizedRelayUrl, Long>()

    fun verdicts() = RelayVerdictRecord.Verdicts(aliases, distinct, consistent, inconsistent, speaksNegentropy, measured, recorded, fitness, staleFolds)

    /** A page of records, folded into the sets. */
    fun take(held: Collection<Event>) {
        for (event in held) take(event)
    }

    /** One record. The verdicts are read independently; a url may carry any subset. */
    fun take(event: Event) {
        val from = VerdictCodec.subjectUrlOf(event) ?: return
        // Before any currency check: the record existing is what says this url is in our corpus.
        recorded += from
        event.tags.firstOrNull { it.size > 1 && it[0] == VerdictCodec.SAME_AS_TAG }?.let { tag ->
            if (!VerdictCodec.current(tag, VerdictCodec.FOLD_EPOCH, floor)) {
                staleFolds += from
                return@let
            }
            RelayUrlNormalizer.normalizeOrNull(tag[1])?.let { to ->
                if (from == to) distinct += from else aliases[from] = to
                measured += from
            }
        }
        VerdictCodec.currentAnswer(event, VerdictCodec.SELF_CONSISTENT_TAG, VerdictCodec.CONSISTENCY_EPOCH, floor)?.let { yes ->
            if (yes) consistent += from else inconsistent += from
            measured += from
        }
        // The fitness label too: a relay graded `prime` is the most measured thing on the roster,
        // and it carries neither a fold answer nor a NIP-77 one.
        VerdictCodec
            .currentFitnessLabel(event, floor)
            ?.let { label ->
                measured += from
                if (event.createdAt >= (fitnessFrom[from] ?: Long.MIN_VALUE)) {
                    fitnessFrom[from] = event.createdAt
                    fitness[from] =
                        RelayVerdictRecord.StandingGrade(label[1], label.getOrNull(VerdictCodec.LABEL_EVIDENCE_INDEX), label.getOrNull(VerdictCodec.LABEL_MEASURED_AT_INDEX)?.toLongOrNull())
                }
            }
        VerdictCodec.currentAnswer(event, VerdictCodec.NIP77_TAG, VerdictCodec.FITNESS_EPOCH, floor)?.let { yes ->
            speaksNegentropy[from] = yes
            measured += from
        }
    }
}
