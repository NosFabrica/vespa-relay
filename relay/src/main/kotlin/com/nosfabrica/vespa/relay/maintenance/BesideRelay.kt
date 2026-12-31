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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.SchemaDeploy
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.server.config.readOnlyFromEnv
import com.nosfabrica.vespa.relay.store.STORE_WRITERS
import com.nosfabrica.vespa.relay.store.storeGateFromEnv
import com.nosfabrica.vespa.relay.store.vespaEndpoints
import com.nosfabrica.vespa.relay.util.setting
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeoutOrNull

/** What a maintenance command run beside the relay, with its environment, knows of the store both share. */
internal class BesideRelay(
    private val env: Map<String, String>,
) {
    private val vespaUrl = env.setting("VESPA_URL") ?: "http://localhost:8080"
    val configUrl = env.setting("VESPA_CONFIG_URL") ?: VespaEventStore.deriveConfigUrl(vespaUrl)

    /** Whether the relay's own process holds nothing. */
    val gateOff = storeGateFromEnv(env) == null

    fun writable() = check(!readOnlyFromEnv(env)) { "RELAY_READ_ONLY=true: run it beside the relay that writes" }

    fun open(readOnly: Boolean): VespaEventStore {
        val endpoints = vespaEndpoints(env)
        return VespaEventStore.open(
            vespaUrl,
            schema = SchemaDeploy.NEVER,
            configUrl = configUrl,
            feedEndpoints = endpoints.feed,
            queryEndpoints = endpoints.query,
            // The relay drains and projects; a second process doing it would race it.
            deferTrustProjection = false,
            writers = STORE_WRITERS,
            readOnly = readOnly,
            // Always: opening for writing starts the store's own migrations, which must wait out a hold too.
            gate = checkNotNull(storeGateFromEnv(env - "RELAY_WRITE_GATE")),
        )
    }

    class HoldSeen(
        /** Null when the gate is held for something else, which hides whether the compaction marker is there. */
        val compaction: Boolean?,
        /** Why writes are held, whatever for; null when they are not. */
        val why: String?,
        val words: String,
    )

    /** What this process's own gate sees, once its first probes are in. */
    suspend fun holdOf(store: VespaEventStore): HoldSeen {
        val gate = checkNotNull(store.gate)
        val seen = withTimeoutOrNull(LOOK_MS) { gate.first { it.writes == null || it.writes?.reason?.name in SETTLED } }
        val writes = (seen ?: gate.value).writes
        return when (writes?.reason?.name) {
            null -> HoldSeen(false, null, "off")
            MEMORY -> HoldSeen(false, writes.detail, "off, but writes are held: ${writes.detail}")
            COMPACTING -> HoldSeen(true, "a compaction", "ON, writes are held for a compaction")
            else -> HoldSeen(null, writes.detail, "unknown, writes are held: ${writes.detail}")
        }
    }

    private companion object {
        /** The settle wait of a node that came back is longer; that is reported, not waited out. */
        const val LOOK_MS = 10_000L

        const val COMPACTING = "COMPACTING"
        const val MEMORY = "MEMORY"

        /** The holds that say the marker was looked for: a memory hold shows only while the corpus has none. */
        val SETTLED = setOf(COMPACTING, MEMORY)
    }
}
