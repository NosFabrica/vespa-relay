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
package com.nosfabrica.vespa.relay.mcp

import kotlinx.coroutines.CoroutineScope
import kotlin.time.Duration

/**
 * Whose allowance a call or export draws on: the address it came from as this server trusts it, and the npub of the
 * `/mcp/<npub>` URL it was made on. Hosted AI apps call from a few shared addresses, so their users would otherwise
 * share one allowance; the npub is unproven, and a client can name many, which [McpConfig.concurrency] still bounds.
 */
internal data class McpClient(
    val address: String,
    /** Hex; null for the bare `/mcp` URL, whose callers from one address share. */
    val npub: String? = null,
)

/** What a read's slots answered: it ran, or every slot of a kind was taken and why. */
internal sealed interface Slotted<out T> {
    class Ran<T>(
        val value: T,
    ) : Slotted<T>

    class Busy(
        val reason: String,
    ) : Slotted<Nothing>
}

/**
 * Who may run a call or export now: one of its client's own slots, one of the [McpConfig.concurrency], and one of the
 * exports' or of the deep reads' where it is one. Each is waited for up to [wait] and held until the reads left running
 * end ([lingerOn]), which [background] waits for.
 */
internal class CallSlots(
    private val config: McpConfig,
    private val wait: Duration,
    private val background: CoroutineScope,
) {
    private val slots = SharedPermits(config.concurrency)
    private val deepSlots = SharedPermits(config.deepConcurrency)
    private val exportSlots = SharedPermits(config.exportConcurrency)
    private val clients = ClientPermits(config.clientConcurrency)

    /**
     * Runs [block] holding one of [client]'s own slots, one of the [McpConfig.concurrency], and for an [export] one of
     * the exports'; each waits up to [wait]. Every slot is held until the reads [block] left running end ([lingerOn]).
     */
    suspend fun <T> inSlot(
        client: McpClient?,
        export: Boolean = false,
        block: suspend () -> T,
    ): Slotted<T> =
        clients.of(client?.let { "${it.address} ${it.npub.orEmpty()}" } ?: UNNAMED_CLIENT).holding(wait, background) {
            slots.holding(wait, background) {
                if (!export) {
                    Slotted.Ran(block())
                } else {
                    exportSlots.holding(wait, background) { Slotted.Ran(block()) }
                        ?: Slotted.Busy("busy: this server runs at most ${config.exportConcurrency} exports at once; retry in $RETRY_SECONDS s.")
                }
            } ?: Slotted.Busy("busy: this server is running its limit of ${config.concurrency} calls and exports; retry in $RETRY_SECONDS s.")
        } ?: Slotted.Busy(clientBusy(client))

    /** Runs [block], a read of [q], holding a deep slot too when [q] is deep. */
    suspend fun <T> inDeepSlot(
        q: AgentQuery,
        block: suspend () -> T,
    ): Slotted<T> = if (!q.deep) Slotted.Ran(block()) else deepSlots.holding(wait, background) { Slotted.Ran(block()) } ?: Slotted.Busy(deepBusy())

    /** What a client at its own limit reads: on the bare URL, how to get an allowance of its own. */
    private fun clientBusy(client: McpClient?): String =
        "busy: this client already runs ${config.clientConcurrency} calls or exports here, the most one may; retry when one has finished." +
            (
                if (client?.npub == null) {
                    " Everyone calling ${config.publicUrl} from the same address shares that allowance: use your own URL, " +
                        "${config.publicUrl}/<your npub>, for one of your own (it also ranks every search through you)."
                } else {
                    ""
                }
            )

    /** What an agent reads when every deep slot is taken. */
    private fun deepBusy(): String =
        "busy: this server runs at most ${config.deepConcurrency} ranked reads deeper than ${AgentQuery.RERANK_WINDOW} at once; " +
            "retry in $RETRY_SECONDS s, or ask for limit ${AgentQuery.RERANK_WINDOW} or less."

    companion object {
        const val RETRY_SECONDS = 5

        /** The key of clients whose address the transport did not give. */
        private const val UNNAMED_CLIENT = ""
    }
}
