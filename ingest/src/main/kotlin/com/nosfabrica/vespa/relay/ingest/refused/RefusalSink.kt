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
package com.nosfabrica.vespa.relay.ingest.refused

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent

/**
 * Which store refusals mean the event is unstorable here as a property of the event, not of
 * our health. A bad signature is excluded because the same id can arrive correctly signed
 * from another relay; a duplicate because a reconcile never asks for an id we hold.
 */
object PermanentRefusals {
    fun isPermanent(reason: String): Boolean =
        reason.startsWith(RejectionReason.PREFIX_REPLACED) ||
            reason == RejectionReason.DELETED ||
            reason == RejectionReason.VANISHED ||
            reason == RejectionReason.EXPIRED

    /**
     * The serving relay's refusal of an event the sync forwarded to it that
     * holds for that event: its size and tag limits, its bans, its allow and deny lists. Asking the
     * upstream for it again only draws the same refusal on every re-fetch and reconcile. Not
     * healable: nothing an upstream could be handed changes the relay's rules. Left out: a bad
     * signature (the same id can arrive correctly signed), a clock check (`created_at` too far
     * ahead today is not tomorrow), a protected event that would change nothing the relay holds (it may by
     * the next offer), text the engine cannot store (as for a local write), and the
     * pipeline's own suppression answer.
     */
    fun isRelayPolicy(reason: String): Boolean = RELAY_POLICY.any { reason.startsWith(it) } && NOT_FOR_GOOD.none { it in reason }

    /**
     * Whether an event of [kind] can replace or delete another, so that the relay takes a protected one
     * (NIP-70) from the mirror when it holds what it changes. Any other protected event it always refuses.
     */
    fun mayChangeWhatIsHeld(kind: Int): Boolean = kind.isReplaceable() || kind.isAddressable() || kind == DeletionRequestEvent.KIND || kind == RequestToVanishEvent.KIND

    /** In the relay's refusal of such an event when it holds nothing the event changes. */
    const val NOTHING_HELD = "nothing it would update or delete is held here"

    private val RELAY_POLICY = listOf("invalid:", "blocked:", "restricted:", "pow:")

    private val NOT_FOR_GOOD = listOf("bad signature", "created_at is too far", "seconds in the future", "cannot store", "refused twice before", NOTHING_HELD)

    /** The subset a repair could plausibly fix by handing the relay something newer. */
    fun isHealable(reason: String): Boolean =
        reason.startsWith(RejectionReason.PREFIX_REPLACED) ||
            reason == RejectionReason.DELETED ||
            reason == RejectionReason.VANISHED
}

/** Where a submitted event came from and what its stream may heal; the pipeline is shared. */
data class IngestOrigin(
    val url: NormalizedRelayUrl? = null,
    val healContent: Boolean = false,
    val healRetractions: Boolean = false,
) {
    companion object {
        /** A local or unattributed write: nothing to heal, nobody to heal it at. */
        val Local = IngestOrigin()
    }
}

/** Where the ingest pipeline reports a store refusal and asks whether an event is already suppressed. */
interface RefusalSink {
    /** Whether [onRefused] reads the [IngestOrigin] it is handed; false saves every batch the id map. */
    val tracksOrigins: Boolean

    /** True when this event has been twice refused, or its author is blocked, and it should not be stored. */
    fun isSuppressed(
        event: Event,
        origin: IngestOrigin = IngestOrigin.Local,
    ): Boolean

    /** The store refused [event], which arrived via [origin]. Called on an ingest worker. */
    fun onRefused(
        event: Event,
        origin: IngestOrigin,
        reason: String,
    )

    companion object {
        /** Suppression off: answers no to everything and records nothing. */
        val None: RefusalSink =
            object : RefusalSink {
                override val tracksOrigins = false

                override fun isSuppressed(
                    event: Event,
                    origin: IngestOrigin,
                ) = false

                override fun onRefused(
                    event: Event,
                    origin: IngestOrigin,
                    reason: String,
                ) = Unit
            }
    }
}
