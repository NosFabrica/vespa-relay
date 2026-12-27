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

import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.MachineReadablePrefix.INVALID
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.EventCmd
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult

/**
 * NIP-01's ranges: a kind between 0 and 65535, and a `created_at` that is not negative. No later
 * retry can pass, so a mirror reads both as final. Remove when quartz's relay server enforces them.
 */
class EventRangePolicy : PassThroughPolicy() {
    override fun accept(cmd: EventCmd): PolicyResult<EventCmd> =
        when {
            cmd.event.kind !in KINDS -> PolicyResult.Rejected(INVALID.format("kind ${cmd.event.kind} is not between ${KINDS.first} and ${KINDS.last}"))
            cmd.event.createdAt < 0 -> PolicyResult.Rejected(NEGATIVE_DATE)
            else -> PolicyResult.Accepted(cmd)
        }

    companion object {
        private val KINDS = 0..65_535

        internal val NEGATIVE_DATE = INVALID.format("created_at is negative")
    }
}
