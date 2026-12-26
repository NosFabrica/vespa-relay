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

import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.PartialServed
import com.nosfabrica.vespa.eventstore.TrustHealth
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.time.Instant
import kotlin.coroutines.cancellation.CancellationException

/**
 * What `/trust.html` charts: coverage, repairs in flight, and why reads come
 * back short.
 *
 * UNGATED, unlike the pulse. Every member is a count, a phase or a query
 * SHAPE — never a search term or an observer key, which is what the pulse's
 * admin gate exists for. These numbers being reachable only from inside the
 * process is why an incomplete projection stayed invisible for days.
 */
object TrustDocument {
    const val SCHEMA = 1

    fun reader(
        store: VespaEventStore,
        scope: String,
    ): suspend () -> JsonObject = { of(store.trustHealth(), store.telemetry().degraded, scope, providerPassAgeSecs = store.trustProviderAgeSecs()) }

    fun of(
        health: TrustHealth,
        degraded: List<DegradedReads.Reading>,
        scope: String,
        nowMillis: Long = System.currentTimeMillis(),
        /**
         * How old this process's kind-10040 pass is — the cache every observer
         * lens and Trusted List gate reads. It refreshes every
         * `TRUST_PROVIDER_REFRESH_SECONDS`; well above that means refreshes are
         * failing and lists the other process stored are not applying here.
         * Null (sent as JSON null) while no pass is cached.
         */
        providerPassAgeSecs: Long? = null,
    ): JsonObject =
        buildJsonObject {
            put("schema", SCHEMA)
            put("scope", scope)
            put("generatedAt", Instant.ofEpochMilli(nowMillis).toString())
            // Said rather than implied: an unmeasured coverage drawn as 0%
            // reads as an outage, and a reconcile that has not run is not one.
            put("measured", health.measured)
            put("measuredAtMs", health.measuredAtMs)
            put("servicesNamed", health.servicesNamed)
            put("servicesProjected", health.servicesProjected)
            put("lensesTotal", health.lensesTotal)
            put("lensesResolvable", health.lensesResolvable)
            put("providerPassAgeSecs", providerPassAgeSecs)
            putJsonArray("steps") {
                health.steps.forEach { s ->
                    add(
                        buildJsonObject {
                            put("op", s.op)
                            put("phase", s.phase)
                            put("done", s.done)
                            put("total", s.total)
                            put("elapsedSec", s.elapsedSec)
                            put("finished", s.finished)
                        },
                    )
                }
            }
            putJsonArray("degradedReads") {
                degraded.forEach { r ->
                    add(
                        buildJsonObject {
                            put("profile", r.profile)
                            put("shape", r.shape)
                            put("flags", r.flags)
                            put("count", r.count)
                            put("refused", r.refused)
                            put("lastCoverage", r.lastCoverage)
                            put("lastDocuments", r.lastDocuments)
                        },
                    )
                }
            }
        }

    /**
     * One pubkey's explanation, or the reason it could not be given.
     *
     * Read under [AcceptPartial]: while a content node is down the explanation is what an operator
     * asks for, and strict it refused for the whole outage. It decides nothing, so a partial answer
     * is safe to give, and `partial` says when it is one (a zero may be the node that is down).
     */
    suspend fun explain(
        store: VespaEventStore,
        pubkey: String,
    ): JsonObject =
        buildJsonObject {
            if (!HEX64.matches(pubkey)) {
                put("ok", false)
                put("error", "not a 64-hex pubkey")
                return@buildJsonObject
            }
            // The engine's own message can quote its answer, so it goes to the log and the page gets the class.
            try {
                val report = PartialServed()
                val line = withContext(AcceptPartial + report) { store.explainTrust(pubkey) }
                put("ok", true)
                put("partial", report.served)
                put("line", line)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                System.err.println("trust: explain $pubkey failed: ${e.message}")
                put("ok", false)
                put("error", "${e::class.simpleName ?: "failed"} (detail in the relay log)")
            }
        }

    private val HEX64 = Regex("^[0-9a-fA-F]{64}$")
}
