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
package com.nosfabrica.vespa.relay.sync

import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.listeners.RelayConnectionListener
import com.vitorpamplona.quartz.nip01Core.relay.client.single.IRelayClient
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip77Negentropy.NegMsgMessage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.selects.select
import java.util.concurrent.ConcurrentHashMap

/** NEG-MSGs one session may take. An honest one settles ids in every frame, so it needs far fewer. */
internal const val MAX_NEG_ROUNDS = 10_000

/**
 * Runs a NIP-77 [session], failing it as the relay's own when a frame cannot be decoded, or when one
 * session passes [maxRounds]: quartz bounds a relay's silence, not its rounds. Remove when quartz does.
 */
internal suspend fun <T> INostrClient.boundedNegentropy(
    url: NormalizedRelayUrl,
    window: Filter,
    maxRounds: Int = MAX_NEG_ROUNDS,
    session: suspend () -> T,
): T {
    val spent = CompletableDeferred<Unit>()
    val rounds = ConcurrentHashMap<String, Int>()
    val listener =
        object : RelayConnectionListener {
            override suspend fun onIncomingMessage(
                relay: IRelayClient,
                msgStr: String,
                msg: Message,
            ) {
                if (msg is NegMsgMessage && relay.url == url && rounds.merge(msg.subId, 1, Int::plus)!! > maxRounds) spent.complete(Unit)
            }
        }
    addConnectionListener(listener)
    try {
        return coroutineScope {
            val work = async { session() }
            try {
                select {
                    work.onAwait { it }
                    spent.onAwait { throw unsettled(url, window, "not settled after $maxRounds NEG-MSG rounds", NegentropySyncException.Failure.NOT_CONVERGING) }
                }
            } finally {
                work.cancel()
            }
        }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        if (e is NegentropySyncException || !fromTheDecoder(e)) throw e
        throw unsettled(url, window, "the relay sent a NEG-MSG that does not decode (${e.message?.take(80)})", NegentropySyncException.Failure.REFUSED)
    } finally {
        removeConnectionListener(listener)
    }
}

/** Whether NIP-77's own code threw [e], rather than a store read or a hook of ours that the session ran. */
private fun fromTheDecoder(e: Throwable): Boolean =
    generateSequence(e) { it.cause }.take(8).any { thrown ->
        val origin = thrown.stackTrace.firstOrNull { frame -> LIBRARIES.none { frame.className.startsWith(it) } }
        origin != null && NIP77_CODE.any { origin.className.startsWith(it) }
    }

private val LIBRARIES = listOf("java.", "jdk.", "kotlin.", "kotlinx.", "com.vitorpamplona.quartz.utils.")
private val NIP77_CODE = listOf("com.vitorpamplona.negentropy.", "com.vitorpamplona.quartz.nip77Negentropy.")

private fun unsettled(
    url: NormalizedRelayUrl,
    window: Filter,
    detail: String,
    failure: NegentropySyncException.Failure,
) = NegentropySyncException(relay = url, window = window, reason = NegentropySyncException.Reason.UNAVAILABLE, detail = detail, failure = failure)
