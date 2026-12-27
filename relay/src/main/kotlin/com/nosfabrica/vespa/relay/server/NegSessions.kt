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

import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.quartz.nip01Core.core.OptimizedJsonMapper
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.NoticeMessage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.IRelayPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyStack
import com.vitorpamplona.quartz.nip77Negentropy.NegCloseCmd
import com.vitorpamplona.quartz.nip77Negentropy.NegErrMessage
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd
import com.vitorpamplona.quartz.nip77Negentropy.NegentropySettings
import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap

/**
 * What the open NIP-77 sessions of every connection hold together, against [budgetBytes]. Quartz keeps the sessions
 * and tells nobody when one ends, so each [Connection] follows its own from the commands and answers that end them.
 * A snapshot several sessions share counts once. Remove when quartz reports a session's end.
 */
class NegSessions(
    budgetBytes: Long,
    /** Snapshots built at once, relay-wide: one still being built is not in the budget yet. */
    buildsAtOnce: Int = MIN_BUILDS,
) {
    private val builds = Turns(buildsAtOnce)

    /** Guarded by this, as every [Connection]'s sessions are. */
    private val budget = ProcessBudget(budgetBytes)

    /** How many open sessions hold each snapshot. */
    private val holders = IdentityHashMap<IStorage, Int>()

    private val connections = ConcurrentHashMap<Long, Connection>()

    val heldBytes: Long get() = budget.held()

    /** Connections followed right now; one whose end was never heard would stay for good. */
    internal val following: Int get() = connections.size

    /** One connection's policy. Last in its stack: what it accepts, quartz opens, and what it reads, quartz runs. */
    fun policy(): IRelayPolicy = Connection()

    /** [listener], after the sessions of a connection that ended are given back. */
    fun watching(listener: RelayServerListener): RelayServerListener =
        object : RelayServerListener {
            override fun onConnect(connectionId: Long) = listener.onConnect(connectionId)

            override fun onDisconnect(connectionId: Long) {
                connections.remove(connectionId)?.end()
                listener.onDisconnect(connectionId)
            }
        }

    /** Runs [build], its snapshot counted by the time it returns, in [connection]'s turn. A cancel while waiting leaves nothing held. */
    internal suspend fun <T> building(
        connection: Long,
        build: suspend () -> T,
    ): T {
        builds.acquire(connection)
        try {
            return build()
        } finally {
            builds.release()
        }
    }

    /** False when [snapshot], held by no session yet, does not fit. */
    private fun take(snapshot: IStorage): Boolean {
        val sharing = holders[snapshot] ?: 0
        if (sharing == 0) {
            if (budget.exhausted(bytesOf(snapshot))) return false
            budget.add(bytesOf(snapshot))
        }
        holders[snapshot] = sharing + 1
        return true
    }

    private fun giveBack(snapshot: IStorage) {
        val sharing = holders.getValue(snapshot) - 1
        if (sharing > 0) {
            holders[snapshot] = sharing
        } else {
            holders.remove(snapshot)
            budget.add(-bytesOf(snapshot))
        }
    }

    /** A NEG-OPEN quartz was handed: [filter] is the instance its snapshot will be asked with. */
    private class Session(
        val subId: String,
        val filter: Filter,
    ) {
        /** Null until the snapshot is built. */
        var snapshot: IStorage? = null
    }

    inner class Connection internal constructor() : PassThroughPolicy() {
        internal val relayWide: NegSessions get() = this@NegSessions

        private val sessions = HashMap<String, Session>()
        private var lastOpened: Session? = null
        private var ended = false

        override fun onConnect(
            scope: RequestContext,
            send: (Message) -> Unit,
        ) {
            connections[scope.connectionId] = this
        }

        /** Quartz ends the session [cmd] replaces before it does anything else. The filter is copied so no two opens share one. */
        override fun accept(cmd: NegOpenCmd): PolicyResult<NegOpenCmd> =
            synchronized(this@NegSessions) {
                endSession(cmd.subId)
                val opened = Session(cmd.subId, cmd.filter.copy())
                if (!ended) sessions[cmd.subId] = opened
                lastOpened = opened
                PolicyResult.Accepted(NegOpenCmd(cmd.subId, opened.filter, cmd.initialMessage))
            }

        /** The one hook that sees a NEG-CLOSE. It refuses nothing. */
        override fun acceptMessage(message: String): String? {
            if (mayBeNegClose(message)) {
                val cmd = runCatching { OptimizedJsonMapper.fromJsonToCommand(message) }.getOrNull()
                if (cmd is NegCloseCmd) synchronized(this@NegSessions) { endSession(cmd.subId) }
            }
            return null
        }

        /**
         * Counts [snapshot] to the session [filter] opened; false when it does not fit, and the session is then over.
         * A session that ended while its snapshot was built holds nothing: quartz drops it unread.
         */
        internal fun hold(
            filter: Filter,
            snapshot: IStorage,
        ): Boolean =
            synchronized(this@NegSessions) {
                val session = sessions.values.firstOrNull { it.filter === filter } ?: return true
                if (!take(snapshot)) {
                    sessions.remove(session.subId)
                    return false
                }
                session.snapshot = snapshot
                true
            }

        /** The session [filter] opened got no snapshot, so quartz drops it. */
        internal fun unbuilt(filter: Filter) {
            synchronized(this@NegSessions) { sessions.values.removeIf { it.filter === filter } }
        }

        /** An answer quartz sends of its own accord as it ends a session. */
        internal fun sent(message: Message) {
            when (message) {
                is NegErrMessage -> {
                    if (message.reason != PROTOCOL_ERROR) return
                    synchronized(this@NegSessions) {
                        // Before its snapshot a session answers nothing, so the error is the one it replaced's.
                        if (sessions[message.subId]?.snapshot != null) endSession(message.subId)
                    }
                }

                is NoticeMessage -> {
                    if (message.message != TOO_MANY_SESSIONS) return
                    synchronized(this@NegSessions) { lastOpened?.let { sessions.remove(it.subId, it) } }
                }

                else -> {}
            }
        }

        internal fun end() =
            synchronized(this@NegSessions) {
                ended = true
                sessions.keys.toList().forEach(::endSession)
            }

        private fun endSession(subId: String) {
            sessions.remove(subId)?.snapshot?.let(::giveBack)
        }
    }

    companion object {
        /** So one long walk never holds up every other reconcile. */
        internal const val MIN_BUILDS = 2

        /** For [settings]: the sets being built may take what the open sessions may, so the two together come to twice the budget. */
        fun of(settings: NegentropySettings): NegSessions {
            val budget = defaultBudget(settings)
            return NegSessions(budget, buildsFor(budget, settings.maxSyncEvents))
        }

        internal fun buildsFor(
            budget: Long,
            maxSyncEvents: Int,
        ): Int = (budget / (maxSyncEvents.coerceAtLeast(1) * BYTES_PER_ID)).coerceIn(MIN_BUILDS.toLong(), Int.MAX_VALUE.toLong()).toInt()

        /** The connection's sessions in [policy]: itself, or a member of a [PolicyStack], nested too. */
        internal fun of(policy: IRelayPolicy): Connection? = policy as? Connection ?: (policy as? PolicyStack)?.policies?.firstNotNullOfOrNull(::of)

        /** An eighth of the heap, and room for one session of the largest size, so a small heap still serves it. */
        fun defaultBudget(settings: NegentropySettings): Long = maxOf(Runtime.getRuntime().maxMemory() / 8, settings.maxSyncEvents * BYTES_PER_ID)

        /** The store's `PackedNegentropyStorage`: a timestamp, an id and its share of the sums, with its arrays' slack. */
        private const val BYTES_PER_ID = 44L

        private fun bytesOf(snapshot: IStorage): Long = snapshot.size() * BYTES_PER_ID

        /** Said after quartz's `error: `. It must not read as a set too large ([NegErrMessage.isOverflow]), or a mirror halves its windows for it. */
        internal const val OVER_BUDGET = "this relay's open reconciles hold all the memory they may; try again later"

        /** Quartz's NEG-ERR for a message it cannot read, which ends the session. */
        private const val PROTOCOL_ERROR = "PROTOCOL-ERROR"

        /** Quartz's NOTICE for a NEG-OPEN past `NEG_MAX_SESSIONS_PER_CONNECTION`, sent before the command after it runs. */
        private const val TOO_MANY_SESSIONS = "too many concurrent NEG requests"

        /** Whether [message] is worth parsing for a NEG-CLOSE: any but one whose label is plainly another's. */
        private fun mayBeNegClose(message: String): Boolean {
            if (!message.startsWith("[\"")) return true
            for (i in 2 until message.length) {
                when (message[i]) {
                    '"' -> return message.regionMatches(2, NegCloseCmd.LABEL, 0, maxOf(i - 2, NegCloseCmd.LABEL.length))
                    '\\' -> return true
                }
            }
            return true
        }
    }
}
