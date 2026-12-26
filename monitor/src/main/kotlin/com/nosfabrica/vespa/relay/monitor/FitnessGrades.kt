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

import com.nosfabrica.vespa.relay.peers.Fact
import com.nosfabrica.vespa.relay.peers.Refusal
import com.nosfabrica.vespa.relay.peers.Verdict

/** What a url's answers earn: every grade a dial can end in, its published evidence and its facts. Asks nothing itself. */
internal class FitnessGrades(
    /** The bars a relay's answer is held to. */
    private val compliance: RelayCompliance = RelayCompliance(),
) {
    /** Page two below where page one ended. */
    class SecondPage(
        val floor: Long,
        val window: AliasProbe.Compliance,
    )

    /** The `compliant` fact for one reading, or null where the bars do not support one. */
    private fun factOf(reading: AliasProbe.Compliance): Fact? =
        when (compliance.decide(reading)) {
            RelayCompliance.Verdict.UNMEASURABLE -> null
            RelayCompliance.Verdict.NONCOMPLIANT -> Fact(false, compliance.evidence(reading))
            RelayCompliance.Verdict.COMPLIANT -> Fact(true, compliance.evidence(reading))
        }

    /**
     * The rung a url is graded on: the one that served, or an empty answer where every shape was
     * answered, a refusal of policy included. Null where [unserved] has the grade.
     */
    fun answered(ladder: ShapeLadder): Rung? = ladder.served ?: ladder.rungs.firstOrNull { it.heard == Heard.EMPTY }?.takeIf { !ladder.authRefused && !ladder.putOff && !ladder.any(Heard.SILENT) }

    /** The grade page one supports on its own; `unpageable` is final, since page one already refutes the cursor. */
    fun onFirstPage(answered: Rung): FitnessOutcome {
        val window = answered.windows.single()
        return unpageableOnPageOne(window.compliance, window.firstPageMs) ?: graded(answered, window.compliance)
    }

    /** The grade both pages support, [second] null where there was none to read; [nip77] rides a `prime`. */
    fun onBothPages(
        answered: Rung,
        second: SecondPage?,
        nip77: Fact? = null,
    ): FitnessOutcome {
        val window = answered.windows.single()
        val checked = window.compliance + (second?.window ?: AliasProbe.Compliance())
        if (second != null && second.window.seen > 0 && second.window.offWindow == second.window.seen) {
            // The fault the mirror aborts on: the walk cannot advance.
            return FitnessOutcome(
                Verdict.UNPAGEABLE,
                "honoured the anchor and then ignored the cursor: page two came back entirely above it",
                pageable = Fact(false, "page one walked to ${second.floor}; page two asked below it and answered ${second.window.seen} events, all above it"),
                rttReadMs = window.firstPageMs,
                compliant = factOf(checked),
            )
        }
        return graded(answered, checked, second?.let(::pageableOf), nip77)
    }

    /** `noncompliant` where [checked] says so, else `prime`. */
    private fun graded(
        answered: Rung,
        checked: AliasProbe.Compliance,
        pageable: Fact? = null,
        nip77: Fact? = null,
    ): FitnessOutcome {
        val readMs = answered.windows.single().firstPageMs
        return if (compliance.decide(checked) == RelayCompliance.Verdict.NONCOMPLIANT) {
            FitnessOutcome(Verdict.NONCOMPLIANT, NONCOMPLIANT_EVIDENCE, pageable = pageable, rttReadMs = readMs, compliant = factOf(checked))
        } else {
            FitnessOutcome(Verdict.PRIME, evidenceOf(answered), pageable = pageable, nip77 = nip77, rttReadMs = readMs, compliant = factOf(checked))
        }
    }

    /** All-or-nothing: a relay that puts only some events above the cursor still advances it. */
    private fun unpageableOnPageOne(
        walked: AliasProbe.Compliance,
        readMs: Long?,
    ): FitnessOutcome? {
        if (walked.offWindow == 0 || walked.offWindow != walked.seen) return null
        return FitnessOutcome(
            Verdict.UNPAGEABLE,
            "every event answered above the `until` it was asked for",
            pageable = Fact(false, "${walked.offWindow} of ${walked.seen} events came back above the anchor — the cursor was ignored"),
            rttReadMs = readMs,
            // Asked of the judge, not asserted: one event above the anchor is below the compliance floors.
            compliant = factOf(walked),
        )
    }

    /** What a `prime` says the url answered. */
    private fun evidenceOf(answered: Rung): String {
        val seen =
            answered.windows
                .single()
                .compliance.seen
        return if (seen == 0) {
            "answered every shape it was asked empty, or refused it, at a settled anchor"
        } else {
            "answered $seen events at a settled anchor" + (answered.shape?.let { ", through ${AliasProbe.shapeOf(it)}" }.orEmpty())
        }
    }

    /** The `pageable` fact a second page that did not ignore the cursor earns. */
    private fun pageableOf(second: SecondPage): Fact =
        if (second.window.seen == 0) {
            // A drain is the strongest answer: a relay ignoring the cursor would have served its newest again.
            Fact(true, "page two below ${second.floor} drained — the walk terminates")
        } else {
            Fact(
                true,
                "walked two pages, cursor advanced past ${second.floor} " +
                    "(${second.window.seen - second.window.offWindow} of ${second.window.seen} event(s) below it)",
            )
        }

    /**
     * What a url that served nothing and is not empty earns: a grade off its refusals or its silence, or
     * a deferral where a shape is unproven. [tls] is our own handshake to it, made only to check a dial's TLS
     * failure. Null where nothing was said at all.
     */
    suspend fun unserved(
        ladder: ShapeLadder,
        tls: suspend () -> TlsAnswer,
    ): DialResult? =
        when {
            // Refused our key on a shape and served nothing anywhere: what it holds is behind the key.
            ladder.authRefused -> DialResult.Graded(FitnessOutcome(Verdict.AUTH_REFUSED, "asked for NIP-42 and rejected our key", authRequired = true))

            ladder.putOff -> DialResult.Deferred(Deferral.PUT_OFF)

            !ladder.spoke -> silenced(ladder.rungs.mapNotNull { it.windows.single().reason }.lastOrNull(), tls)

            // It spoke, so it is not silent, and the quiet shapes leave the rest unproven.
            ladder.any(Heard.SILENT) -> DialResult.Deferred(Deferral.PARTLY_SILENT)

            else -> DialResult.Graded(gradeRefusals(ladder.rungs.mapNotNull { it.refusal }))
        }

    /** The grade for a relay that heard every shape and turned each down: nothing we can generally send gets an answer. */
    private fun gradeRefusals(refusals: List<String>): FitnessOutcome {
        val words = refusals.first().take(REFUSAL_QUOTE)
        return if (refusals.all { Refusal.ofAsk(it) == Refusal.AUTH }) {
            // After our AUTH: a members-only relay that does not count us as one.
            FitnessOutcome(Verdict.AUTH_REFUSED, "refused every shape it was asked as auth-required: $words", authRequired = true)
        } else {
            FitnessOutcome(Verdict.RESTRICTED, "refused every shape it was asked (${AliasProbe.SHAPES.joinToString { AliasProbe.shapeOf(it) }}): $words")
        }
    }

    /**
     * What a url no shape heard from earns, read off the last transport word. Only a word that is
     * evidence earns `silent`; a rate limit, or words [Silence] does not know, earn nothing.
     */
    private suspend fun silenced(
        lastReason: String?,
        tls: suspend () -> TlsAnswer,
    ): DialResult? {
        val retryAfterMs = Silence.retryAfterSeconds(lastReason)?.let { it * 1000 }
        return when (val cause = Silence.of(lastReason)) {
            // Believed only when our own direct handshake fails on the server too: anything between us
            // and the relay can fail a dial's handshake, and that is not the relay's.
            Silence.TLS -> {
                when (tls()) {
                    TlsAnswer.REJECTED -> DialResult.Graded(FitnessOutcome(Verdict.DEAD, Silence.TLS.reason, tls = true))
                    TlsAnswer.ACCEPTED -> DialResult.Deferred(Deferral.OUR_TLS, retryAfterMs)
                    TlsAnswer.UNCHECKED -> DialResult.Deferred(Deferral.TLS_UNCHECKED, retryAfterMs)
                }
            }

            Silence.UPGRADE -> {
                upgradeRefused(lastReason)
            }

            // The pre-probe resolved this name moments ago, so a dial that could not is our resolver.
            Silence.NAME -> {
                DialResult.Unmeasured("the dial could not resolve a name the pre-probe had resolved")
            }

            // A server answered and asked us to come back later, which says nothing about the relay.
            Silence.RATE_LIMITED -> {
                DialResult.Deferred(Deferral.RATE_LIMITED, retryAfterMs)
            }

            // No words at all is our own socket layer as often as the relay, and is left unmeasured.
            Silence.UNKNOWN -> {
                lastReason?.let { DialResult.Deferred(Deferral.UNRECOGNISED, retryAfterMs) }
            }

            // A refusal or route word is text, not proof: the typed pre-probe owns `dead`, and it let this url through.
            Silence.REFUSED, Silence.NO_ROUTE, Silence.TIMEOUT -> {
                DialResult.Graded(FitnessOutcome(Verdict.SILENT, cause.reason, torReplied = Silence.torUnreachable(lastReason)))
            }
        }
    }

    /**
     * A refused websocket upgrade, graded by the status the server answered with: a server error
     * or a CDN's is a moment, not a claim; an auth or payment wall is a live relay that will not
     * serve us; anything else is no relay at that address.
     */
    fun upgradeRefused(raw: String?): DialResult {
        val status = Silence.upgradeStatus(raw)
        // Built on the reason: `FitnessPass.answeringServers` recognises a refusal by it.
        val said = status?.let { "${Silence.UPGRADE.reason} with HTTP $it" } ?: Silence.UPGRADE.reason
        return when (status) {
            in 500..599 -> DialResult.Deferred(Deferral.SERVER_ERROR, Silence.retryAfterSeconds(raw)?.let { it * 1000 })
            401, 402, 403 -> DialResult.Graded(FitnessOutcome(Verdict.RESTRICTED, said))
            else -> DialResult.Graded(FitnessOutcome(Verdict.DEAD, said))
        }
    }

    companion object {
        /** The `noncompliant` grade's evidence, one sentence whichever page decided it. */
        const val NONCOMPLIANT_EVIDENCE = "answered with events the filter did not ask for"

        /** How much of a relay's own refusal a verdict quotes. */
        const val REFUSAL_QUOTE = 120
    }
}
