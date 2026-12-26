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

import com.nosfabrica.vespa.eventstore.EngineTuning
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.config.RouterConfig
import com.nosfabrica.vespa.relay.config.RouterConfigLoader
import com.nosfabrica.vespa.relay.identity.RelayIdentity
import com.nosfabrica.vespa.relay.identity.adminPubkeysFromEnv
import com.nosfabrica.vespa.relay.peers.TorSettings
import com.nosfabrica.vespa.relay.peers.blockedIdsUrlFromEnv
import com.nosfabrica.vespa.relay.peers.ingestDialFromEnv
import com.nosfabrica.vespa.relay.peers.onionUpstreams
import com.nosfabrica.vespa.relay.pulse.pulseAdmins
import com.nosfabrica.vespa.relay.pulse.pulsePublic
import com.nosfabrica.vespa.relay.pulse.pulsePublicUrl
import com.nosfabrica.vespa.relay.pulse.pulseSlowReadMs
import com.nosfabrica.vespa.relay.store.providerRefreshSeconds
import com.nosfabrica.vespa.relay.store.vespaEndpoints
import com.nosfabrica.vespa.relay.util.MAX_SECONDS
import com.nosfabrica.vespa.relay.util.relayAliasesFromEnv
import com.nosfabrica.vespa.relay.util.strictFlag
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.util.strictLong
import com.nosfabrica.vespa.relay.web.Nip98AdminGate
import com.nosfabrica.vespa.relay.web.PulseGuard
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import okhttp3.HttpUrl

/** One past the relay's 7777, so the pair is guessable from either end. */
private const val DEFAULT_STATUS_PORT = 7778

/** Matched to the mirror's own progress tick. */
private const val DEFAULT_STATUS_INTERVAL_SECONDS = 30L

/** What the process reads from its environment before anything touches the network. */
internal class SyncSettings(
    val vespaUrl: String,
    val relayUrl: NormalizedRelayUrl,
    /** `RELAY_ALIASES`: other urls that reach the relay, never mirrored. */
    val relayAliases: Set<NormalizedRelayUrl>,
    val storeTuning: EngineTuning,
    val config: RouterConfig,
    val torSettings: TorSettings?,
    /** The relay's own key: its writer, and who answers upstream NIP-42 challenges. */
    val identity: NostrSignerInternal,
    /** The relay websocket every write goes to. */
    val dial: NormalizedRelayUrl,
    /** Where the relay's ban ledger is copied from; null when the directory is shared, or there is none. */
    val blockedIdsUrl: HttpUrl?,
    val statusPort: Int,
    val statusEverySeconds: Long,
    val icon: String?,
) {
    companion object {
        /** Reads and checks every one; a bad value stops the boot here. */
        fun fromEnv(env: Map<String, String>): SyncSettings {
            val vespaUrl = env["VESPA_URL"] ?: "http://localhost:8080"
            val relayUrlRaw = env["RELAY_URL"] ?: error("RELAY_URL is required — the served relay's own ws url; mirrored events are stored as its.")
            val relayUrl =
                RelayUrlNormalizer.normalizeOrNull(relayUrlRaw)
                    ?: error("RELAY_URL '$relayUrlRaw' is not a valid relay url.")
            // Other domains pointed at the relay: never dialled, since mirroring them is mirroring ourselves.
            val relayAliases = relayAliasesFromEnv(env)
            relayAliases.takeIf { it.isNotEmpty() }?.let { System.err.println("sync: also this relay, never mirrored: ${it.joinToString { a -> a.url }}") }

            // Strict, and every bad VESPA_* setting named in one refusal; the store would read them leniently.
            val storeTuning = EngineTuning.fromEnv(env)
            val config =
                RouterConfigLoader.fromEnv(env, storeTuning)
                    ?: error("SYNC_CONFIG or SYNC_CONFIG_FILE is required — this process only mirrors; without streams it has no job.")
            RouterConfigLoader.connectionTimeoutNote(config)?.let { System.err.println(it) }

            // Checked before anything slow: a `.onion` upstream with no transport looks like a
            // stream that mirrors nothing.
            val torSettings = TorSettings.fromEnv(env)
            val onion = onionUpstreams(config.streams)
            if (torSettings == null && onion.isNotEmpty()) {
                error(
                    "SYNC_TOR_SOCKS is unset, but ${onion.size} configured upstream(s) are hidden services " +
                        "(${onion.joinToString()}) — point it at a Tor SOCKS proxy (e.g. tor:9050) or remove them.",
                )
            }

            // Parsed before the schema deploy and its retries, so a bad value refuses the boot at once.
            providerRefreshSeconds(env)
            val vespa = vespaEndpoints(env)
            vespa.describe()?.let { System.err.println("sync: the store sends its $it") }

            // Every write goes to the relay, signed in as its key: without one this process cannot write at all.
            val identity =
                RelayIdentity.fromEnv { env[it] }
                    ?: error(
                        "RELAY_NSEC is required — the relay's own key. Every write this process makes goes to the relay, which takes a " +
                            "socket's writes as the mirror's only when it signs in as that key; it also answers upstream NIP-42 challenges.",
                    )
            System.err.println("sync identity: ${identity.pubKey.take(12)}… (NIP-42 auth, the relay's writer)")

            // Before the store opens, read-only: the relay is the index's only writer.
            val dial = ingestDialFromEnv(env, relayUrl)
            val blockedIdsUrl = blockedIdsUrlFromEnv(env)
            val statusPort = env.strictInt("SYNC_STATUS_PORT", 0..65_535) ?: DEFAULT_STATUS_PORT
            val statusEverySeconds = env.strictLong("SYNC_STATUS_INTERVAL_SECONDS", 1L..MAX_SECONDS) ?: DEFAULT_STATUS_INTERVAL_SECONDS
            val icon = env["RELAY_ICON"]?.trim()?.takeIf { it.isNotEmpty() }
            return SyncSettings(
                vespaUrl = vespaUrl,
                relayUrl = relayUrl,
                relayAliases = relayAliases,
                storeTuning = storeTuning,
                config = config,
                torSettings = torSettings,
                identity = identity,
                dial = dial,
                blockedIdsUrl = blockedIdsUrl,
                statusPort = statusPort,
                statusEverySeconds = statusEverySeconds,
                icon = icon,
            )
        }
    }
}

/** The pulse page's settings, and what they make the store keep. Read before the store opens: the slow-read ring is a constructor setting. */
internal class PulsePageSettings(
    val port: Int,
    /** Whether the document names lenses and quotes slow queries. */
    val clientDetail: Boolean,
    /** Whether anyone may read it, or administrators alone. */
    val public: Boolean,
    /** Null serves no page. */
    val guard: PulseGuard?,
    val slowReadMillis: Long?,
) {
    companion object {
        fun fromEnv(env: Map<String, String>): PulsePageSettings {
            val pulseClientDetail = env.strictFlag("SYNC_PULSE_CLIENT_DETAIL") ?: false
            // Off by default, unlike the two status pages: with SYNC_PULSE_CLIENT_DETAIL on this
            // document quotes slow queries and is not public.
            val pulsePort = env.strictInt("SYNC_PULSE_PORT", 0..65_535) ?: 0
            // Refuses the pair: a public pulse must be the operational half only.
            val pulseIsPublic = pulsePublic(env, pulseClientDetail, "SYNC_PULSE_PUBLIC", "SYNC_PULSE_CLIENT_DETAIL")
            // Resolved here so a port set with no administrator named refuses before the store opens.
            val pulseGuard =
                if (pulsePort <= 0) {
                    null
                } else {
                    PulseGuard(
                        Nip98AdminGate(
                            pulseAdmins(adminPubkeysFromEnv(env), "SYNC_PULSE_PORT", public = pulseIsPublic),
                            pulsePublicUrl(env, "SYNC_PULSE_PUBLIC_URL", pulsePort),
                        ),
                    )
                }
            return PulsePageSettings(
                port = pulsePort,
                clientDetail = pulseClientDetail,
                public = pulseIsPublic,
                guard = pulseGuard,
                slowReadMillis = pulseSlowReadMs(env, "SYNC_PULSE_SLOW_READ_MS", pulseClientDetail, "SYNC_PULSE_CLIENT_DETAIL"),
            )
        }
    }
}

/** `BLOCKED_IDS_DIR`, or null when unset. [copy] is set when the ledger is kept over http, which must not land in the relay's own. */
internal fun blockedLedgerFromEnv(
    env: Map<String, String>,
    copy: LedgerCopy?,
): BlockedLedger? {
    val blockedIds = BlockedLedger.fromEnv(env, "sync", copy)
    if (blockedIds == null) {
        System.err.println("router: BLOCKED_IDS_DIR unset — an author the relay bans is downloaded again on every reconcile, and refused there")
    } else {
        blockedIds.blocked().takeIf { it.isNotEmpty() }?.let { System.err.println("router: ${it.size} blocked author(s): their events are dropped, and their erased ids count as held") }
    }

    if (copy != null && blockedIds!!.relayWritesHere()) {
        error("SYNC_BLOCKED_IDS_URL is set and BLOCKED_IDS_DIR is the relay's own directory. Give this process one of its own, or unset the url to share it.")
    }
    return blockedIds
}
