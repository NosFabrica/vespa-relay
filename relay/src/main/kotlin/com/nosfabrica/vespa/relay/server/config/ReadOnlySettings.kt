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

import com.nosfabrica.vespa.relay.util.strictFlag
import com.nosfabrica.vespa.relay.util.strictLong

/** `RELAY_READ_ONLY`: a relay that serves reads over a store another relay writes. Off by default. */
fun readOnlyFromEnv(env: Map<String, String>): Boolean = env.strictFlag("RELAY_READ_ONLY") ?: false

/**
 * [env] as a read-only relay reads it: every setting whose default writes or deploys turned off where unset. One
 * set to write stops the boot, naming it, since quietly ignoring it would leave the operator believing it ran.
 */
fun readOnlyEnv(env: Map<String, String>): Map<String, String> {
    val asked =
        listOfNotNull(
            "AUTO_DEPLOY".takeIf { env.strictFlag(it) == true },
            "TRUST_RECONCILE_ON_START".takeIf { env.strictFlag(it) == true },
            "REINDEX_FTS_ON_START".takeIf { env.strictFlag(it) == true },
            "STATS_INTERVAL_SECONDS".takeIf { (env.strictLong(it) ?: 0L) > 0L },
            "EXPIRATION_SWEEP_SECONDS".takeIf { (env.strictLong(it) ?: 0L) > 0L },
            "SWEEP_ORPHAN_SCORES_ON_START".takeIf { env.setting(it) != null },
            "VERIFY_TRUST_ON_START".takeIf { env.setting(it) != null },
        )
    check(asked.isEmpty()) {
        "RELAY_READ_ONLY=true, and ${asked.joinToString()} ${if (asked.size == 1) "asks" else "ask"} this relay to deploy, write or delete, " +
            "which a read-only relay never does: the writing relay runs ${if (asked.size == 1) "it" else "them"}. Unset ${if (asked.size == 1) "it" else "them"} here, or turn RELAY_READ_ONLY off."
    }
    return env + READ_ONLY_DEFAULTS.filterKeys { env.setting(it) == null }
}

/** The write path's settings set on a read-only relay, where they configure nothing. */
fun readOnlyInertSettings(env: Map<String, String>): List<String> = (env.setUnder("RELAY_INGEST") + env.setUnder("RELAY_MIRROR_INGEST_") + WRITE_PATH_SETTINGS.filter { env.setting(it) != null }).distinct().sorted()

/** What a read-only relay runs in place of the defaults that write: no deploy, no reconcile, no rollup, no sweep. */
private val READ_ONLY_DEFAULTS =
    mapOf(
        "AUTO_DEPLOY" to "false",
        "TRUST_RECONCILE_ON_START" to "false",
        "STATS_INTERVAL_SECONDS" to "0",
        "EXPIRATION_SWEEP_SECONDS" to "0",
    )

private val WRITE_PATH_SETTINGS = listOf("PUBLISH_IN_FLIGHT_PER_CONNECTION", "REJECT_FUTURE_SECONDS", "ALLOW_PUBKEYS", "DENY_PUBKEYS", "ALLOW_KINDS", "DENY_KINDS", "BLOCKED_IDS_PORT")

private fun Map<String, String>.setting(key: String): String? = this[key]?.trim()?.takeIf { it.isNotEmpty() }
