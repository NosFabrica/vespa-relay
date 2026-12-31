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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.EventCmd
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.IRelayPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import java.util.concurrent.ConcurrentHashMap

/**
 * A write lane for connections signed in (NIP-42) as one of [pubkeys], whoever wrote the events they send.
 *
 * They pass the same policy stack as any client's, by design: the same bans, allowlists and limits. What
 * the lane changes is only WHERE an accepted event queues: in [ingest], a pipeline of its own, so filling
 * that queue never makes a client's publish wait for room. Every lane ends in the one store and the one
 * `LiveEventStore`, so what it writes is fanned out to live subscribers like any other event.
 *
 * Quartz hands the store an EVENT without its connection, so the lane is chosen by a tag: [policy]
 * runs per connection, after everything that refuses, and tags an accepted event when its connection
 * has signed in; [LanedIngest] claims the tag on the submit that follows, in the same coroutine. The
 * tag is the event instance ([Sent]), so another connection's copy of the id cannot claim it. A tag is
 * claimed exactly once, since `LiveEventStore` hands every event to its ingest. An EVENT sent before
 * the AUTH completes simply takes the client lane: same rules, another queue.
 */
sealed class SignedInLane(
    private val pubkeys: Set<HexKey>,
    /** The lane's own pipeline. */
    val ingest: EventIngest,
) {
    private val tagged: MutableSet<Sent> = ConcurrentHashMap.newKeySet()

    /** Tags waiting to be claimed. */
    internal val pending: Int get() = tagged.size

    /**
     * A fresh per-connection tagging policy; it must follow every policy that can refuse, so a tag means accepted.
     * [skip] names the events another lane takes, left untagged: a tag nobody claims is never dropped.
     */
    fun policy(skip: ((Event) -> Boolean)? = null): IRelayPolicy = Tagger(skip)

    /** True once per tagged event: whether [event] goes to [ingest]. */
    internal fun claim(event: Event): Boolean = tagged.remove(Sent(event))

    /** Whether [event] is tagged for [ingest], without claiming it. */
    internal fun carries(event: Event): Boolean = Sent(event) in tagged

    /** [ingest] for what this lane tagged, [clients] for everything else. */
    fun over(clients: EventIngest): EventIngest = LanedIngest(clients, this)

    private inner class Tagger(
        private val skip: ((Event) -> Boolean)?,
    ) : PassThroughPolicy() {
        @Volatile private var connection: RequestContext? = null

        override fun onConnect(
            scope: RequestContext,
            send: (Message) -> Unit,
        ) {
            connection = scope
        }

        override fun accept(cmd: EventCmd): PolicyResult<EventCmd> {
            // Read live: the AUTH may land after the connection opened.
            if (connection?.authenticatedUsers?.any { it in pubkeys } == true && skip?.invoke(cmd.event) != true) tagged.add(Sent(cmd.event))
            return PolicyResult.Accepted(cmd)
        }
    }
}

/** Routes a submit to the lane when [SignedInLane.policy] tagged it, else to [clients]. */
private class LanedIngest(
    private val clients: EventIngest,
    private val lane: SignedInLane,
) : EventIngest {
    override suspend fun submit(
        event: Event,
        skipVerify: Boolean,
        onComplete: (IEventStore.InsertOutcome) -> Unit,
    ) = (if (lane.claim(event)) lane.ingest else clients).submit(event, skipVerify, onComplete)

    override fun hasBacklog(): Boolean = clients.hasBacklog() || lane.ingest.hasBacklog()

    override fun close() {
        clients.close()
        lane.ingest.close()
    }
}
