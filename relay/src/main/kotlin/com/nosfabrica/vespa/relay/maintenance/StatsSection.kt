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

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.time.Instant

/**
 * Run [body], collecting per-query failures, and wrap the result in the shared envelope: `ok`,
 * `partial` or `failed`. [note] is a caveat on what a section deliberately leaves out.
 */
internal suspend fun statsSection(
    note: String? = null,
    body: suspend (Attempts) -> JsonObject,
): JsonObject {
    val attempts = Attempts()
    val startedMs = System.currentTimeMillis()
    val data = body(attempts)
    return buildJsonObject {
        put("status", attempts.status())
        put("generatedAt", Instant.ofEpochMilli(startedMs).toString())
        put("tookMs", System.currentTimeMillis() - startedMs)
        note?.let { put("note", it) }
        put("data", data)
        // Published, not logged: it is what an operator re-tiers a query from. Failures are timed too.
        if (attempts.queryMs.isNotEmpty()) {
            putJsonObject("queryMs") { attempts.queryMs.forEach { (k, v) -> put(k, v) } }
        }
        if (attempts.errors.isNotEmpty()) {
            putJsonObject("errors") { attempts.errors.forEach { (k, v) -> put(k, v) } }
        }
    }
}

/**
 * What a section's queries did. The status counts successes rather than inspecting `data`,
 * which is never empty.
 */
internal class Attempts {
    val errors = LinkedHashMap<String, String>()

    /** What each attempt took, keyed as its errors would be. */
    val queryMs = LinkedHashMap<String, Long>()
    private var succeeded = 0

    fun status(): String =
        when {
            errors.isEmpty() -> "ok"
            succeeded == 0 -> "failed"
            else -> "partial"
        }

    /** A number read off what another section's queries answered: it fails as a query does, and has no time of its own. */
    fun <T> derive(
        key: String,
        from: () -> T,
    ): T? =
        try {
            from().also { succeeded++ }
        } catch (e: StatsQueryFailed) {
            errors[key] = publicReason(e)
            null
        }

    /**
     * Run one query, recording a failure under [key] instead of propagating it. A cancelled rollup
     * rethrows: it must not publish a document blaming the engine for shutdown.
     */
    suspend fun <T> attempt(
        key: String,
        query: suspend () -> T?,
    ): T? {
        val startedMs = System.currentTimeMillis()
        return try {
            query().also { succeeded++ }
        } catch (e: Exception) {
            // Shutdown rethrows here; a stray CancellationException while still active is one failed query.
            currentCoroutineContext().ensureActive()
            if (e !is StatsQueryFailed) System.err.println("stats: $key failed: $e")
            errors[key] = publicReason(e)
            null
        } finally {
            queryMs[key] = System.currentTimeMillis() - startedMs
        }
    }
}
