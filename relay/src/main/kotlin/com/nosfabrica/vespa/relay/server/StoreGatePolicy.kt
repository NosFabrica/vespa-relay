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

import com.nosfabrica.vespa.eventstore.StoreGateState
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.MirrorDelete
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.Command
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.CountCmd
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.EventCmd
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd

/**
 * Answers at the door what the store's gate would refuse: an EVENT while writes are held, in the words a blocked
 * feed is answered with, and any read while too little of the corpus is searchable. Ephemeral events store nothing
 * and pass, except the sync's delete request, which frees space and so waits only for the corpus.
 */
class StoreGatePolicy(
    private val state: () -> StoreGateState,
) : PassThroughPolicy() {
    override fun accept(cmd: EventCmd): PolicyResult<EventCmd> {
        val now = state()
        val held =
            when {
                cmd.event.kind == MirrorDelete.KIND -> now.corpus
                cmd.event.kind.isEphemeral() -> null
                else -> now.writes
            }
        return if (held == null) PolicyResult.Accepted(cmd) else PolicyResult.Rejected(IngestPipeline.STORE_REFUSING_WRITES.reason)
    }

    override fun accept(cmd: ReqCmd): PolicyResult<ReqCmd> = read(cmd)

    override fun accept(cmd: CountCmd): PolicyResult<CountCmd> = read(cmd)

    override fun accept(cmd: NegOpenCmd): PolicyResult<NegOpenCmd> = read(cmd)

    private fun <T : Command> read(cmd: T): PolicyResult<T> = if (state().reads == null) PolicyResult.Accepted(cmd) else PolicyResult.Rejected.rateLimited(RELOADING, RETRY_AFTER_MS)

    companion object {
        /** A node reload is minutes long; this is how soon a client may usefully look again. */
        const val RETRY_AFTER_MS = 30_000L

        internal const val RELOADING = "this relay's storage is reloading and cannot answer yet; try again in a minute"
    }
}
