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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.pipelineOver
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocket
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebSocketListener
import com.vitorpamplona.quartz.nip01Core.relay.sockets.WebsocketBuilder
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip77Negentropy.NegentropyServerSession
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.random.Random

/** How one relay of an [AuditFleet] answers a NEG-OPEN. */
internal enum class PeerKind {
    HONEST,

    /** Never answers one, as a relay that does not know the verb. */
    SILENT,

    /** Says it will not. */
    REFUSES,

    /** Reconciles its newest [AuditFleet.TRUNCATES_AT] matches and does not say so. */
    TRUNCATES,

    /** Refuses a set past [AuditFleet.CAP], stating the number. */
    CAPPED,

    /** Closes the socket on its second NEG-OPEN, once. */
    DROPS_ONCE,

    /** Never answers its first by-id REQ, and every one after. */
    SWALLOWS_A_BATCH,

    /** Never answers a by-id REQ that names its newest event we lack, and pages it. */
    IGNORES_ONE_ID,

    /** Closes every by-id REQ, and pages. */
    REFUSES_IDS,
}

internal class FleetPeer(
    val url: NormalizedRelayUrl,
    val kind: PeerKind,
    val corpus: List<Event>,
    /** The part of [corpus] the mirror lacks. */
    val missingHere: Set<String>,
) {
    val opens = AtomicInteger()
    val byIds = AtomicInteger()

    /** Events sent in answer to by-id REQs. */
    val servedById = AtomicInteger()

    /** The newest event we lack. */
    val unserved = corpus.lastOrNull { it.id in missingHere }?.id ?: "none"
}

/**
 * Relays of every size and temper behind quartz's socket seam, and a local corpus whose reads cost what a
 * store's do: the audits of a whole roster run over them through the real [AuditRunner], pager and client.
 */
internal class AuditFleet(
    oursCount: Int,
    peers: List<Pair<PeerKind, Int>>,
    private val cost: StoreCost,
    private val slots: Int = 8,
    seed: Int = 7,
    /** What every event carries. */
    private val tags: Array<Array<String>> = emptyArray(),
) {
    /** What one local read costs, in the units the store pays them: a page of ids, a count, a lookup. */
    class StoreCost(
        val pageMs: Long,
        val countMs: Long,
        val pageIds: Int = 20_000,
    )

    private val now = System.currentTimeMillis() / 1000
    private val band = SyncTier(maxAgeSeconds = 30 * 86_400L, everySeconds = 604_800)
    val filter = Filter(kinds = listOf(1))

    val ours: List<IdAndTime>
    val fleet: List<FleetPeer>

    init {
        val random = Random(seed)
        val newest = now - 3_600
        val span = 29 * 86_400L
        ours = List(oursCount) { IdAndTime(newest - random.nextLong(span), hex(random)) }.sortedBy { it.createdAt }
        fleet =
            peers.mapIndexed { n, (kind, size) ->
                // One in ten of what a relay holds is news to us.
                val held = HashMap<String, Event>()
                val missing = HashSet<String>()
                repeat(size) {
                    if (random.nextInt(10) == 0) {
                        val id = hex(random)
                        missing += id
                        held[id] = event(id, newest - random.nextLong(span))
                    } else {
                        val shared = ours[random.nextInt(ours.size)]
                        held[shared.id] = event(shared.id, shared.createdAt)
                    }
                }
                FleetPeer(RelayUrlNormalizer.normalize("wss://r$n.example"), kind, held.values.sortedBy { it.createdAt }, missing)
            }
    }

    private fun hex(random: Random) = random.nextBytes(32).joinToString("") { "%02x".format(it) }

    private fun event(
        id: String,
        createdAt: Long,
    ) = Event(id = id, pubKey = "a1".repeat(32), createdAt = createdAt, kind = 1, tags = tags, content = "", sig = "b2".repeat(32))

    /** [ours] as the pager's local side, charging every read. */
    inner class Local : HeldIndex {
        private val inner = NegentropyLocalIndex.of(ours)
        val idsRead = AtomicLong()
        val snapshots = AtomicInteger()
        val busyMs = AtomicLong()

        private suspend fun charge(ms: Long) {
            busyMs.addAndGet(ms)
            delay(ms)
        }

        override suspend fun count(window: Filter): Int? {
            charge(cost.countMs)
            return inner.count(window)
        }

        override suspend fun entriesFor(window: Filter): List<IdAndTime> {
            val found = inner.entriesFor(window)
            snapshots.incrementAndGet()
            idsRead.addAndGet(found.size.toLong())
            charge(cost.pageMs * (1 + found.size / cost.pageIds))
            return found
        }

        override suspend fun heldAmong(
            window: Filter,
            ids: List<String>,
        ): List<IdAndTime> {
            val asked = ids.toHashSet()
            idsRead.addAndGet(ids.size.toLong())
            charge(cost.countMs * (1 + ids.size / 500))
            return inner.entriesFor(window).filter { it.id in asked }
        }
    }

    class Report(
        val verified: Int,
        val cannot: Int,
        val outstanding: List<FleetPeer>,
        val wallMs: Long,
        val local: Local,
        /** Events a verified relay held and we lacked that never arrived, by relay. */
        val lost: Map<FleetPeer, Int>,
        val downloaded: Int,
    ) {
        override fun toString() =
            "verified=$verified cannot=$cannot outstanding=${outstanding.size} wall=${wallMs}ms idsRead=${local.idsRead.get()} " +
                "snapshots=${local.snapshots.get()} storeBusy=${local.busyMs.get()}ms downloaded=$downloaded lost=${lost.size}"
    }

    /** Visits every relay again and again, an audit slot permitting, until each settled or [limitMs] went by. */
    fun run(
        limitMs: Long,
        idleMs: Long = 1_000,
        tuning: NegPageTuning = NegPageTuning(target = 20_000),
    ): Report =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
            try {
                val client = client(scope)
                client.connect()
                val local = Local()
                val bands = SyncBands(null)
                val got = ConcurrentHashMap.newKeySet<String>()
                val store = NostrSemanticsStore(InMemoryEventIndex())
                val ingest = pipelineOver(store, IngestTuning(concurrency = 2, batch = 512), scope)
                ingest.start()
                val counters = PoolCounters()
                val timing = VisitTiming()
                val streams = fleet.associateWith { PoolFixture.stream("s", it.url, filter).copy(trusted = true, negentropyTiers = listOf(band)) }
                val limits = PoolLimits(mapOf(("s" to VisitPool.POOL_NEGENTROPY) to slots))
                val runner =
                    AuditRunner(
                        AuditSchedule(streams.values.toList(), bands, null),
                        bands,
                        NegentropyPager(local, ClientWindowSync(client, FilterWidths(), idleTimeoutMs = idleMs), SweepState(null), tuning),
                        null,
                        limits,
                        VisitIntake(ingest, counters, timing, credit = {}),
                        counters,
                        timing,
                    )
                val started = System.currentTimeMillis()

                fun verified(p: FleetPeer) = bands.asks.verifiedAt("s", p.url, filter, band.id) != null
                fleet
                    .map { peer ->
                        scope.launch {
                            val ask = RosterBuilder.Ask(streams.getValue(peer), filter)
                            while (!verified(peer) && peer.kind !in SETTLES_WITHOUT && System.currentTimeMillis() - started < limitMs) {
                                runner.runIfDue(ask, peer.url, OngoingVisit(timing.nowMs()), emptySet(), null)
                                delay(REVISIT_MS)
                            }
                            // One attempt is all the attempt spacing lets a refusing relay have here.
                            if (peer.kind in SETTLES_WITHOUT) runner.runIfDue(ask, peer.url, OngoingVisit(timing.nowMs()), emptySet(), null)
                        }
                    }.joinAll()
                val wall = System.currentTimeMillis() - started
                for (e in store.query<Event>(filter)) got += e.id
                val done = fleet.filter(::verified)
                Report(
                    verified = done.size,
                    cannot = fleet.count { bands.asks.cannotReconcile("s", it.url, filter, band.id) },
                    outstanding = fleet.filterNot(::verified),
                    wallMs = wall,
                    local = local,
                    lost = done.associateWith { p -> p.missingHere.count { it !in got } }.filterValues { it > 0 },
                    downloaded = got.size,
                )
            } finally {
                scope.cancel()
            }
        }

    fun client(scope: CoroutineScope) = NostrClient(Sockets(scope), scope)

    private inner class Sockets(
        private val scope: CoroutineScope,
    ) : WebsocketBuilder {
        private val byUrl = fleet.associateBy { it.url }

        override fun build(
            url: NormalizedRelayUrl,
            out: WebSocketListener,
        ): WebSocket = Connection(byUrl.getValue(url), out)

        private inner class Connection(
            private val peer: FleetPeer,
            private val out: WebSocketListener,
        ) : WebSocket {
            @Volatile private var open = false
            private val sessions = ConcurrentHashMap<String, NegentropyServerSession>()
            private val outbox = Channel<suspend () -> Unit>(Channel.UNLIMITED)

            init {
                scope.launch { for (deliver in outbox) deliver() }
            }

            private fun reply(frame: String) {
                outbox.trySend { out.onMessage(frame) }
            }

            override fun needsReconnect() = false

            override fun connect() {
                open = true
                outbox.trySend { out.onOpen(0, false) }
            }

            override fun disconnect() {
                if (!open) return
                open = false
                out.onClosed(1000, "")
            }

            override fun send(msg: String): Boolean {
                if (!open) return false
                val frame = Json.parseToJsonElement(msg).jsonArray
                val sub = frame[1].jsonPrimitive.takeIf { it.isString }?.content ?: return true
                when (frame[0].jsonPrimitive.content) {
                    "REQ" -> {
                        if ("ids" in frame[2].jsonObject && asksForItsOwn(frame[2].jsonObject)) {
                            if (peer.kind == PeerKind.SWALLOWS_A_BATCH && peer.byIds.incrementAndGet() == 1) return true
                            if (peer.kind == PeerKind.IGNORES_ONE_ID && peer.unserved in msg) return true
                            if (peer.kind == PeerKind.REFUSES_IDS) {
                                reply("""["CLOSED","$sub","error: too many ids"]""")
                                return true
                            }
                        }
                        frame.drop(2).map { it.jsonObject }.forEach { f ->
                            val answer = served(f)
                            if ("ids" in f) peer.servedById.addAndGet(answer.size)
                            answer.forEach { reply("""["EVENT","$sub",${it.toJson()}]""") }
                        }
                        reply("""["EOSE","$sub"]""")
                    }

                    "NEG-OPEN" -> {
                        negOpen(sub, frame[2].jsonObject, frame[3].jsonPrimitive.content)
                    }

                    "NEG-MSG" -> {
                        sessions[sub]?.processMessage(frame[2].jsonPrimitive.content)?.let { reply("""["NEG-MSG","$sub","${it.message}"]""") }
                    }

                    "NEG-CLOSE" -> {
                        sessions.remove(sub)
                    }
                }
                return true
            }

            /** Whether a REQ names events of this relay, unlike quartz's keep-alive. */
            private fun asksForItsOwn(filter: JsonObject) = peer.corpus.any { GatedPeer.matches(filter, it) }

            private fun negOpen(
                sub: String,
                filter: JsonObject,
                message: String,
            ) {
                val nth = peer.opens.incrementAndGet()
                val set = peer.corpus.filter { GatedPeer.matches(filter, it) }
                when {
                    peer.kind == PeerKind.SILENT -> {
                        return
                    }

                    peer.kind == PeerKind.REFUSES -> {
                        return reply("""["NOTICE","ERROR: bad msg: negentropy disabled"]""")
                    }

                    peer.kind == PeerKind.CAPPED && set.size > CAP -> {
                        return reply("""["NEG-ERR","$sub","blocked: too many query results","$CAP"]""")
                    }

                    peer.kind == PeerKind.DROPS_ONCE && nth == 2 -> {
                        open = false
                        return out.onClosed(1006, "")
                    }
                }
                val reconciled = if (peer.kind == PeerKind.TRUNCATES) set.takeLast(TRUNCATES_AT) else set
                val session = NegentropyServerSession(sub, reconciled.map { IdAndTime(it.createdAt, it.id) })
                sessions[sub] = session
                session.processMessage(message)?.let { reply("""["NEG-MSG","$sub","${it.message}"]""") }
            }

            /** A REQ's answer, newest first and within its limit. */
            private fun served(filter: JsonObject): List<Event> =
                peer.corpus
                    .asReversed()
                    .filter { GatedPeer.matches(filter, it) }
                    .take(filter["limit"]?.jsonPrimitive?.longOrNull?.toInt() ?: 5_000)
        }
    }

    companion object {
        const val TRUNCATES_AT = 500
        const val CAP = 1_000

        private const val REVISIT_MS = 200L

        /** Relays no audit can verify. */
        val SETTLES_WITHOUT = setOf(PeerKind.SILENT, PeerKind.REFUSES)
    }
}
