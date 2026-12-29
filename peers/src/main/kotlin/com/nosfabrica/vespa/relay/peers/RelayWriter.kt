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
package com.nosfabrica.vespa.relay.peers

import com.nosfabrica.vespa.relay.ingest.MirrorDelete
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.repeatEvery
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.DEFAULT_STREAM_IN_FLIGHT_BYTES
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PublishResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.publishStream
import com.vitorpamplona.quartz.nip01Core.relay.client.auth.RelayAuthSnapshot
import com.vitorpamplona.quartz.nip01Core.relay.client.auth.RelayAuthenticator
import com.vitorpamplona.quartz.nip01Core.relay.client.listeners.RelayConnectionListener
import com.vitorpamplona.quartz.nip01Core.relay.client.single.IRelayClient
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BasicOkHttpWebSocket
import com.vitorpamplona.quartz.nip01Core.signers.EventTemplate
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.Dns
import okhttp3.OkHttpClient
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * The sync's writes, forwarded to the serving relay as plain NIP-01 EVENTs on one socket signed in
 * (NIP-42) as the relay's own key, so the relay is the only process that writes the index. The
 * relay puts what that connection publishes on its mirror lane (`MirrorLane`): the same policies,
 * the same verification and the same live fan-out as any client's publish, through an ingest
 * pipeline of its own. The OKs come back as the store's own outcomes ([outcomeOf]), so the
 * pipeline, the refusal filter and the band gate read them exactly as they read a local write.
 *
 * [dial] is where the socket goes (on compose, `ws://relay:7777`); [relay] is the address the
 * relay knows itself by (`RELAY_URL`), the one its NIP-42 check reads in the AUTH's `relay` tag.
 * The AUTH is signed for [relay] whatever [dial] says, so an internal address needs no change on
 * the relay side.
 *
 * The socket is held with `keepConnected`: Quartz drops a relay from its pool as soon as nothing
 * wants it, and every redial is a fresh challenge whose first events could land before the AUTH
 * does. Those still get written, through the publishers' lane under the same rules, so a redial
 * costs lane accounting and not correctness; [unsignedBatches] counts it. On the open socket each
 * batch's window opens at once (`publishStream` sends no lone first event there).
 *
 * While the relay is down the socket is redialled every [redialMs], past the client's back-off
 * ([redial]): that back-off is written for relays on the internet, and this one is ours.
 */
class RelayWriter(
    private val dial: NormalizedRelayUrl,
    private val relay: NormalizedRelayUrl,
    private val signer: NostrSigner,
    scope: CoroutineScope,
    /** How long a batch waits for the sign-in before it goes out on the publishers' lane anyway. */
    private val authWaitMs: Long = AUTH_WAIT_MS,
    /** How long the relay may stay silent with events outstanding before they are failed. */
    private val idleTimeoutMs: Long = IDLE_TIMEOUT_MS,
    /** EVENTs a batch keeps unanswered at once; see [IN_FLIGHT]. */
    private val maxInFlight: Int = IN_FLIGHT,
    /** How often a relay that is down is dialled again; see [redial]. */
    private val redialMs: Long = REDIAL_MS,
    /** How [dial]'s host is resolved; a test stands in for compose's, which forgets a stopped container. */
    dns: Dns = Dns.SYSTEM,
    /** The log and boot-line prefix: the process writing, `sync` or `monitor`. */
    private val process: String = "sync",
    /** How many [batchInsert]s may run at once: they share the socket's send queue, so its byte budget too. */
    concurrentBatches: Int = 1,
) : StoreWriter {
    /** Each batch's share of [SOCKET_IN_FLIGHT_BYTES]. Past OkHttp's queue it closes the socket, and the redial re-sends every unanswered event at once. */
    private val inFlightBytes = SOCKET_IN_FLIGHT_BYTES / concurrentBatches.coerceAtLeast(1)

    // Local and long-lived: no Tor, no dispatcher budget to share with the upstream sockets.
    private val okhttp =
        OkHttpClient
            .Builder()
            .pingInterval(Duration.ofSeconds(30))
            .connectTimeout(Duration.ofSeconds(10))
            .dns(dns)
            .build()

    private val client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp }, scope)

    private val authenticator =
        RelayAuthenticator(client, scope) { _, template, _ -> listOf(signer.sign(template.signedFor(relay))) }

    /**
     * Ids on the socket awaiting the relay's verdict. A copy in a concurrent batch waits for it rather
     * than sending again: Quartz's outbox counts every unanswered send of an id as a retry and gives
     * the event up on the fourth, which a slow relay and the same event from several upstreams reach.
     */
    private val inFlight = ConcurrentHashMap<String, Sent>()

    /** One id on the socket: the signature that went out, since a copy may carry another, and the relay's verdict. */
    private class Sent(
        val sig: String,
        val verdict: CompletableDeferred<IEventStore.InsertOutcome> = CompletableDeferred(),
    )

    /** Batches written before the socket was signed in, and so through the relay's publishers' lane. */
    val unsignedBatches = AtomicLong()

    override val description = "to the relay at ${dial.url}, signed in as ${signer.pubKey.take(12)}…"

    // The relay's ingest verifies every EVENT a connection sends, on either lane, and answers a
    // bad one `invalid: bad signature or id`: a second check here would only repeat it.
    override val checksSignatures = true

    init {
        // The two moments the sync can first write: the socket, then the mirror lane (BootClock).
        client.addConnectionListener(
            object : RelayConnectionListener {
                override fun onConnected(
                    relay: IRelayClient,
                    pingMillis: Int,
                    compressed: Boolean,
                ) {
                    if (relay.url == dial) BootClock.once("$process: relay writer connected")
                }

                override suspend fun onIncomingMessage(
                    relay: IRelayClient,
                    msgStr: String,
                    msg: Message,
                ) {
                    if (msg is OkMessage && relay.url == dial && signedIn()) BootClock.once("$process: relay writer signed in (mirror lane)")
                }
            },
        )
        client.keepConnected(dial)
        client.connect()
    }

    private val redialing = scope.launch { redial() }

    /**
     * The relay's `max_message_length`, while its NIP-11 document states one. A larger EVENT is
     * answered here in the relay's own words: past three times it, the relay drops the socket
     * instead, and the redial re-sends it with every other unanswered event until all are given up.
     */
    @Volatile
    private var messageLimit: Int? = null

    /** The relay's stated `max_message_length` as last read; null until its NIP-11 document has answered with one. */
    fun statedMessageLimit(): Int? = messageLimit

    private val limitWatch = scope.launch { watchMessageLimit() }

    private suspend fun watchMessageLimit() {
        while (true) {
            withContext(Dispatchers.IO) { relayMaxMessageLength(dial) }?.let { messageLimit = it }
            delay(if (messageLimit == null) LIMIT_RETRY_MS else LIMIT_REFRESH_MS)
        }
    }

    /**
     * The relay's refusal for [event], when its EVENT frame is over [limit] characters (the relay's own
     * `max_message_length`) or over [OKHTTP_SEND_QUEUE_BYTES] bytes; null when it fits both. The byte bound
     * is the upstream socket's, not the relay's: [limit] counts UTF-16 characters, but OkHttp measures the
     * frame in bytes, and a message past its 16 MiB send queue drops the socket every unanswered event
     * shares — so a multi-byte event within the character limit is refused here rather than left to crash it.
     */
    private fun tooLarge(
        event: Event,
        limit: Int?,
    ): IEventStore.InsertOutcome? {
        if (limit == null) return null
        // JSON escapes a character into at most six bytes, all ASCII, so 6 x strings bounds both the frame's
        // character length and its UTF-8 byte length: most events need no serialization to clear either cap.
        val strings = event.id.length + event.pubKey.length + event.sig.length + event.content.length + event.tags.sumOf { tag -> tag.sumOf { it.length } }
        val bound = FRAME_OVERHEAD + FIXED_FIELDS + 6L * strings + event.tags.sumOf { tag -> 3L * tag.size + 3 }
        if (bound <= limit && bound <= OKHTTP_SEND_QUEUE_BYTES) return null
        val json = event.toJson()
        if (FRAME_OVERHEAD + json.length > limit) return IEventStore.InsertOutcome.Rejected("invalid: message too large (max $limit)")
        if (FRAME_OVERHEAD + utf8Length(json) > OKHTTP_SEND_QUEUE_BYTES) {
            return IEventStore.InsertOutcome.Rejected("invalid: message too large for the upstream relay's ${OKHTTP_SEND_QUEUE_BYTES}-byte send queue")
        }
        return null
    }

    /**
     * Dials the relay again every [redialMs] while it is down, past the client's back-off, which a name
     * that stops resolving (the relay's container down, on compose) sends straight to five minutes.
     * A dial already in flight is left to finish.
     */
    private suspend fun redial() =
        repeatEvery(redialMs, "redialling the relay at ${dial.url}", process) {
            val socket = client.getOrCreateRelay(dial)
            if (!socket.isConnected()) {
                // So the client's own redial after the next failure starts from a second, too.
                socket.resetBackoff()
                socket.connectAndSyncFiltersIfDisconnected(ignoreRetryDelays = true)
            }
        }

    /**
     * Events still waiting on an answer from the relay. Between batches it should be zero: an OK,
     * true or false, takes an event out (Quartz 98089642eb), so only what a dropped socket lost
     * stays, to be re-sent on reconnect.
     */
    fun pendingInOutbox(): Int = client.activeOutboxCache(dial).size

    /** Whether the socket is signed in right now. */
    fun signedIn(): Boolean = authenticator.authSnapshot(dial).phase == RelayAuthSnapshot.Phase.AUTHENTICATED

    /** Polled rather than collected: the state flow's map type is a dependency this module does not carry. */
    private suspend fun awaitSignedIn(): Boolean {
        val deadline = System.nanoTime() + authWaitMs * 1_000_000
        while (!signedIn()) {
            if (System.nanoTime() - deadline >= 0) return false
            delay(AUTH_POLL_MS)
        }
        return true
    }

    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
        if (events.isEmpty()) return emptyList()
        // Unsigned only on an open socket: with the relay down nothing goes out on either lane, and
        // the batch fails (and withholds its band) on its own.
        if (!awaitSignedIn() && client.getOrCreateRelay(dial).isConnected()) unsigned()
        // Copies of one id share the relay's one verdict, so each id keeps the slots it fills.
        val slots = HashMap<String, MutableList<Int>>(events.size)
        val owned = HashMap<String, Sent>(events.size)
        val joined = ArrayList<Pair<Int, Sent>>()
        val toSend = ArrayList<Event>(events.size)
        val outcomes = arrayOfNulls<IEventStore.InsertOutcome>(events.size)
        val limit = messageLimit
        // First, apart: a throw here must not strand ids already registered as in flight.
        events.forEachIndexed { i, e -> outcomes[i] = tooLarge(e, limit) }
        events.forEachIndexed { i, e ->
            if (outcomes[i] != null) return@forEachIndexed
            slots[e.id]?.let {
                it.add(i)
                return@forEachIndexed
            }
            val mine = Sent(e.sig)
            val theirs = inFlight.putIfAbsent(e.id, mine)
            if (theirs != null) {
                joined += i to theirs
            } else {
                owned[e.id] = mine
                slots[e.id] = mutableListOf(i)
                toSend += e
            }
        }
        try {
            if (toSend.isNotEmpty()) {
                client.publishStream(dial, toSend.asFlow(), maxInFlight = maxInFlight, idleTimeoutMs = idleTimeoutMs, maxInFlightBytes = inFlightBytes) { event, result ->
                    val outcome = outcomeOf(result)
                    synchronized(outcomes) { slots[event.id]?.forEach { outcomes[it] = outcome } }
                    owned[event.id]?.let { settle(event.id, it, outcome) }
                }
            }
        } finally {
            // A stalled stream stops reading its input, so the events it never sent have no verdict.
            for ((id, waiting) in owned) settle(id, waiting, NOT_SENT)
        }
        // A copy that waited hears what the relay answers a second send of a stored event, a duplicate.
        // Any other verdict holds only for the same bytes: a forged copy's refusal is not the genuine one's.
        val ownSend = ArrayList<Int>()
        for ((i, theirs) in joined) {
            val verdict = theirs.verdict.await()
            when {
                verdict == IEventStore.InsertOutcome.Accepted -> outcomes[i] = DUPLICATE
                events[i].sig == theirs.sig || verdict.isDuplicate() -> outcomes[i] = verdict
                else -> ownSend += i
            }
        }
        if (ownSend.isNotEmpty()) batchInsert(ownSend.map { events[it] }).forEachIndexed { k, outcome -> outcomes[ownSend[k]] = outcome }
        return outcomes.map { it ?: NOT_SENT }
    }

    private fun IEventStore.InsertOutcome.isDuplicate() = this is IEventStore.InsertOutcome.Rejected && reason.startsWith(RejectionReason.PREFIX_DUPLICATE)

    /** Ends one id's wait for every batch holding a copy; the first verdict stands. */
    private fun settle(
        id: String,
        sent: Sent,
        outcome: IEventStore.InsertOutcome,
    ) {
        inFlight.remove(id, sent)
        sent.verdict.complete(outcome)
    }

    /** When the last unsigned batch was logged; a stuck sign-in would otherwise log every batch. */
    private val unsignedLoggedAt = AtomicLong()

    private fun unsigned() {
        val count = unsignedBatches.incrementAndGet()
        val now = System.currentTimeMillis()
        val last = unsignedLoggedAt.get()
        if (now - last < UNSIGNED_LOG_MS || !unsignedLoggedAt.compareAndSet(last, now)) return
        System.err.println(
            "$process: not signed in to the relay at ${dial.url} after ${authWaitMs}ms (NIP-42 ${authenticator.authSnapshot(dial).phase}); " +
                "$count batch(es) so far went through its publishers' lane instead of the mirror lane. Stored all the same, " +
                "but check that this process's RELAY_NSEC is the relay's own",
        )
    }

    override suspend fun insert(event: Event) {
        when (val outcome = batchInsert(listOf(event)).single()) {
            IEventStore.InsertOutcome.Accepted -> Unit
            is IEventStore.InsertOutcome.Rejected -> throw IllegalStateException("the relay refused ${event.id}: ${outcome.reason}")
            is IEventStore.InsertOutcome.Failed -> throw IllegalStateException("the relay could not store ${event.id}: ${outcome.reason}")
        }
    }

    /**
     * Sent as signed [MirrorDelete] requests, at most [MirrorDelete.MAX_IDS] ids each; throws unless
     * every one is answered with the hook's own `OK` ([MirrorDelete.ANSWER_PREFIX]).
     */
    override suspend fun delete(filter: Filter) {
        val ids = filter.ids
        require(!ids.isNullOrEmpty()) { "the relay deletes only by id" }
        for (chunk in ids.chunked(MirrorDelete.MAX_IDS)) {
            val request = signer.sign(MirrorDelete.template(filter.copy(ids = chunk)))
            var answer: PublishResult? = null
            client.publishStream(dial, listOf(request).asFlow(), idleTimeoutMs = idleTimeoutMs) { _, result -> answer = result }
            val result = answer
            check(result != null && result.accepted) { "the relay did not delete ${chunk.size} id(s): ${result?.message ?: "no answer"}" }
            // An OK true without the hook's answer is a relay that stored nothing and deleted nothing.
            check(result.message.startsWith(MirrorDelete.ANSWER_PREFIX)) {
                "the relay at ${dial.url} took the delete request for an ordinary event and deleted nothing: it runs no " +
                    "MirrorDelete hook (RELAY_NSEC unset there, or a relay build that predates it)"
            }
        }
    }

    override fun close() {
        redialing.cancel()
        limitWatch.cancel()
        val _ = runCatching { client.releaseConnection(dial) }
        val _ = runCatching { authenticator.destroy() }
        val _ = runCatching { client.close() }
        val _ =
            runCatching {
                okhttp.dispatcher.executorService.shutdown()
                okhttp.connectionPool.evictAll()
            }
    }

    companion object {
        const val AUTH_WAIT_MS = 10_000L

        private const val AUTH_POLL_MS = 50L

        private const val UNSIGNED_LOG_MS = 60_000L

        /** A dial every two seconds while the relay is down; see [redial]. */
        const val REDIAL_MS = 2_000L

        /** Past a pipeline batch's own write time on a loaded relay, so a slow commit is not a lost one. */
        const val IDLE_TIMEOUT_MS = 120_000L

        /**
         * EVENTs one [batchInsert] keeps unanswered: at the sync's default batch, the whole batch at once,
         * so the relay's lane writes batches as large as a local write would. Kept under the lane's queue,
         * so the relay keeps reading the socket.
         */
        const val IN_FLIGHT = 2_000

        /** `["EVENT",` and `]` around the event's JSON, as the relay measures a message. */
        private const val FRAME_OVERHEAD = 10

        /** The JSON an event spends beyond its strings and tag punctuation: keys, stamp and kind, with room to spare. */
        private const val FIXED_FIELDS = 256

        /** How often the relay's NIP-11 limit is read again, and how soon after a read that failed. */
        private const val LIMIT_REFRESH_MS = 600_000L
        private const val LIMIT_RETRY_MS = 2_000L

        /** Unanswered EVENT bytes on the socket across every batch: Quartz's half of OkHttp's 16 MiB send queue. */
        const val SOCKET_IN_FLIGHT_BYTES = DEFAULT_STREAM_IN_FLIGHT_BYTES

        /**
         * OkHttp's `RealWebSocket` send queue (`MAX_QUEUE_SIZE`): a frame whose bytes, on top of what is already
         * queued, pass it is not queued — the socket is closed with 1001. Sent alone (Quartz waits for byte room
         * only once bytes are in flight), a frame up to this fits, so [tooLarge] refuses one whose bytes exceed it.
         */
        const val OKHTTP_SEND_QUEUE_BYTES = 16L * 1024 * 1024

        /** The UTF-8 byte length of [s], without encoding it: a surrogate pair is one 4-byte code point. */
        private fun utf8Length(s: String): Long {
            var n = 0L
            var i = 0
            while (i < s.length) {
                val c = s[i].code
                n +=
                    when {
                        c < 0x80 -> {
                            1
                        }

                        c < 0x800 -> {
                            2
                        }

                        c in 0xD800..0xDBFF && i + 1 < s.length && s[i + 1].code in 0xDC00..0xDFFF -> {
                            i++
                            4
                        }

                        else -> {
                            3
                        }
                    }
                i++
            }
            return n
        }

        private val NOT_SENT = IEventStore.InsertOutcome.Failed("error: the relay went silent before this event was sent")

        private val DUPLICATE = IEventStore.InsertOutcome.Rejected(RejectionReason.DUPLICATE)

        private val NOT_NOW = setOf(Refusal.TRANSIENT, Refusal.AUTH)

        /**
         * The relay's OK read back as the store outcome it was made from. The relay answers a
         * store rejection in the store's own words, and NIP-01 has it answer a duplicate `OK
         * true` with the `duplicate:` prefix, which is the store's rejection again. A transport
         * failure, `error:`, or a back-off the stream already waited out is [Failed][IEventStore.InsertOutcome.Failed]:
         * the event may well be storable, so the band gate withholds and the refusal filter
         * does not learn the id. Every other refusal is final, as it would be from the store.
         */
        fun outcomeOf(result: PublishResult): IEventStore.InsertOutcome =
            when {
                result.accepted && result.message.startsWith(RejectionReason.PREFIX_DUPLICATE) -> IEventStore.InsertOutcome.Rejected(result.message)

                result.accepted -> IEventStore.InsertOutcome.Accepted

                result.isTransportFailure -> IEventStore.InsertOutcome.Failed("error: ${result.message}")

                // "Not now" rather than "never": the write is retried, not suppressed.
                Refusal.ofWrite(result.message) in NOT_NOW -> IEventStore.InsertOutcome.Failed(result.message)

                else -> IEventStore.InsertOutcome.Rejected(result.message)
            }

        /** [this] AUTH template with its `relay` tag naming [relay], the address the relay checks against. */
        internal fun EventTemplate<RelayAuthEvent>.signedFor(relay: NormalizedRelayUrl): EventTemplate<RelayAuthEvent> = EventTemplate(createdAt, kind, tags.map { if (it.firstOrNull() == "relay") arrayOf("relay", relay.url) else it }.toTypedArray(), content)
    }
}
