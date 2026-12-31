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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.relay.ingest.refused.PermanentRefusals
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.MachineReadablePrefix.RESTRICTED
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.server.EventCommandHandler
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected

/**
 * NIP-70: quartz's session refuses a protected event (`["-"]`) from anyone but its author, always with
 * `auth-required:`. The mirror, signed in as this relay's key, reads that as "ask again" and never closes
 * its band, so a connection signed in as another key is told `restricted:` here, before quartz answers.
 * The one exception is [mirrored]: the mirror may bring a newer version of a replaceable this relay holds.
 * Every other event goes to [next]. Remove when quartz tells the two apart.
 */
class ProtectedEventAnswer(
    private val next: EventCommandHandler? = null,
    private val mirrored: ProtectedUpdates? = null,
) : EventCommandHandler {
    override suspend fun handle(
        event: Event,
        ctx: RequestContext,
    ): OkMessage? {
        val signedIn = ctx.authenticatedUsers
        if (!event.isProtected() || signedIn.isEmpty() || event.pubKey in signedIn) return next?.handle(event, ctx)
        if (mirrored == null || mirrored.relayPubkey !in signedIn || !(event.kind.isReplaceable() || event.kind.isAddressable())) return OkMessage(event.id, false, NOT_THE_AUTHOR)
        return mirrored.update(event, ctx) ?: OkMessage(event.id, false, NOTHING_TO_UPDATE)
    }

    companion object {
        /** NIP-42's `restricted:` (signed in, not allowed), which a mirror reads as final rather than retrying. */
        internal val NOT_THE_AUTHOR = RESTRICTED.format("this event may only be published by its author; sign in as its author to publish it")

        /** Final for the walk that brought it, but never remembered: an older version may arrive later. */
        internal val NOTHING_TO_UPDATE = RESTRICTED.format("this event may only be published by its author; ${PermanentRefusals.NO_VERSION_HELD}")
    }
}
