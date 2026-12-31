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
package com.nosfabrica.vespa.relay.server.config

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** `RELAY_READ_ONLY`: every default that writes is off, and one set to write stops the boot naming it. */
class ReadOnlySettingsTest {
    @Test
    fun `a read-only relay turns off every default that writes and keeps the rest`() {
        assertEquals(false, readOnlyFromEnv(emptyMap()))
        val env = readOnlyEnv(mapOf("RELAY_READ_ONLY" to "true", "MAX_LIMIT" to "20000"))
        assertEquals("false", env["AUTO_DEPLOY"])
        assertEquals("false", env["TRUST_RECONCILE_ON_START"])
        assertEquals("0", env["STATS_INTERVAL_SECONDS"])
        assertEquals("0", env["EXPIRATION_SWEEP_SECONDS"])
        assertEquals("20000", env["MAX_LIMIT"])
        assertEquals(0L, statsIntervalsFromEnv(env).chartsSeconds)
        assertEquals(0L, expirationSweepSecondsFromEnv(env))
        assertEquals(false, maintenanceSwitchesFromEnv(env).trustReconcile)
        // Set off explicitly is the same answer, and is accepted.
        readOnlyEnv(mapOf("AUTO_DEPLOY" to "false", "STATS_INTERVAL_SECONDS" to "0", "EXPIRATION_SWEEP_SECONDS" to "0"))
    }

    @Test
    fun `a read-only relay asked to write deploy or delete refuses to boot and names each setting`() {
        val writing =
            mapOf(
                "AUTO_DEPLOY" to "true",
                "TRUST_RECONCILE_ON_START" to "yes",
                "REINDEX_FTS_ON_START" to "true",
                "STATS_INTERVAL_SECONDS" to "900",
                "EXPIRATION_SWEEP_SECONDS" to "3600",
                "SWEEP_ORPHAN_SCORES_ON_START" to "dry",
                "VERIFY_TRUST_ON_START" to "check",
            )
        for ((key, value) in writing) {
            val refusal = assertFailsWith<IllegalStateException>(key) { readOnlyEnv(mapOf(key to value)) }
            assertContains(refusal.message!!, key)
        }
        assertContains(assertFailsWith<IllegalStateException> { readOnlyEnv(writing) }.message!!, "VERIFY_TRUST_ON_START")
    }

    @Test
    fun `the write path's settings are named as doing nothing on a read-only relay`() {
        val inert = readOnlyInertSettings(mapOf("RELAY_INGEST_BATCH" to "100", "RELAY_MIRROR_INGEST_CONCURRENCY" to "2", "RELAY_PUBLISHER_PUBKEYS" to "npub1…", "DENY_KINDS" to "4", "MAX_LIMIT" to "9"))
        assertEquals(listOf("DENY_KINDS", "RELAY_INGEST_BATCH", "RELAY_MIRROR_INGEST_CONCURRENCY", "RELAY_PUBLISHER_PUBKEYS"), inert)
    }
}
