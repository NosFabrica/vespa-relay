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
import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.SyncDirection
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.SettledIds
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.ingest.pipelineOver
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyIdDiff
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import java.io.File
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What the retraction audit may claim: a band is verified only by a comparison it saw through to the end. */
class RetractionAuditTest {
    private val relay = RelayUrlNormalizer.normalize("wss://provider.example")
    private val author = "a".repeat(64)

    private val stream =
        SyncStream(
            name = "scores",
            dir = SyncDirection.DOWN,
            filter = Filter(kinds = listOf(30382)),
            urls = emptyList(),
            trusted = false,
            negentropySyncThePastSeconds = 86_400,
            deleteMissing = DeleteMissing.DRY_RUN,
            ownedKinds = setOf(30382),
        )
    private val ask = Filter(kinds = listOf(30382), authors = listOf(author))

    /** A relay that reconciles cleanly and owes us one id; how it answers the by-id ask is the variable. */
    private class Relay(
        private val answersInFull: Boolean,
    ) : RetractionReads {
        var asked = 0

        override suspend fun reconcileIds(
            url: NormalizedRelayUrl,
            filter: Filter,
            local: List<IdAndTime>,
        ) = NegentropyIdDiff(needIds = listOf("b".repeat(64)), haveIds = emptyList(), windows = 1)

        override suspend fun fetchIds(
            url: NormalizedRelayUrl,
            ids: List<String>,
            onEvent: suspend (Event) -> Unit,
        ): Boolean {
            asked++
            return answersInFull
        }
    }

    private val period = stream.negentropySyncThePastSeconds!!
    private val spacing = AskLedger.attemptSpacingSeconds(period)

    /** One audit of [ask] against [reads], recorded into [bands]; returns the owned ask the clock is kept on. */
    private fun audit(
        reads: Relay,
        bands: SyncBands,
    ): Filter {
        val scope = CoroutineScope(SupervisorJob())
        try {
            val store = NostrSemanticsStore(InMemoryEventIndex())
            val audit =
                RetractionAudit(
                    reads = reads,
                    store = store,
                    bands = bands,
                    ingest = pipelineOver(store, IngestTuning(concurrency = 1, batch = 1), scope),
                    refusedIds = RefusedIds.disabled(),
                )
            val before = reads.asked
            runBlocking { audit.reconcileAndDelete(stream, relay, ask, sharedAuthors = emptySet()) }
            assertEquals(before + 1, reads.asked, "the premise: the diff owed an id, so a by-id ask went out")
            return assertNotNull(audit.ownedAskOf(stream, ask))
        } finally {
            scope.cancel()
        }
    }

    private fun verifiedAfter(reads: Relay): Long? {
        val bands = SyncBands(null)
        return bands.asks.verifiedAt(stream.name, relay, audit(reads, bands))
    }

    @Test
    fun `an audit that keeps ending short backs off and never waits past its own period`() {
        val bands = SyncBands(null)
        val short = Relay(answersInFull = false)
        val owned = audit(short, bands)
        val t = nowSeconds()
        assertFalse(bands.asks.claimAudit(stream.name, relay, owned, period, now = t + spacing + 60), "one short audit already waits past the plain spacing")

        repeat(4) { audit(short, bands) }
        val after = nowSeconds()
        assertFalse(bands.asks.claimAudit(stream.name, relay, owned, period, now = t + period - 120), "five in a row wait longer still")
        assertTrue(bands.asks.claimAudit(stream.name, relay, owned, period, now = after + period + 60), "but never longer than the audit's own period")
    }

    @Test
    fun `a restart does not re-run an audit its backoff is holding off`() {
        val f = File.createTempFile("sync-bands", ".json").also { it.delete() }
        try {
            val owned = SyncBands(f).use { audit(Relay(answersInFull = false), it) }
            val rebooted = SyncBands(f)
            assertFalse(rebooted.asks.claimAudit(stream.name, relay, owned, period, now = nowSeconds() + 60), "the backoff is on disk, not only in memory")
            assertNull(rebooted.asks.verifiedAt(stream.name, relay, owned), "and it claims no coverage the download never earned")
        } finally {
            f.delete()
        }
    }

    @Test
    fun `a verified audit starts the backoff over`() {
        val bands = SyncBands(null)
        val owned = audit(Relay(answersInFull = false), bands)
        audit(Relay(answersInFull = true), bands)
        assertEquals(1, bands.asks.noteIncompleteAudit(stream.name, relay, owned), "the next short audit is the first in a row again")
    }

    @Test
    fun `a by-id fetch that stalls or is refused leaves the band unverified`() {
        assertNull(verifiedAfter(Relay(answersInFull = false)), "an id never answered for is not a mirrored one")
    }

    /** Each may take minutes, and the visit holds its permits throughout. */
    @Test
    fun `an audit stops asking by id once three asks in a row go unanswered`() {
        fun asksOf(answers: (Int) -> Boolean): Int {
            var asked = 0
            val reads =
                object : RetractionReads {
                    override suspend fun reconcileIds(
                        url: NormalizedRelayUrl,
                        filter: Filter,
                        local: List<IdAndTime>,
                    ) = NegentropyIdDiff(needIds = List(5_000) { "%064x".format(it) }, haveIds = emptyList(), windows = 1)

                    override suspend fun fetchIds(
                        url: NormalizedRelayUrl,
                        ids: List<String>,
                        onEvent: suspend (Event) -> Unit,
                    ): Boolean = answers(asked++)
                }
            val scope = CoroutineScope(SupervisorJob())
            try {
                val store = NostrSemanticsStore(InMemoryEventIndex())
                val pipeline = pipelineOver(store, IngestTuning(concurrency = 1, batch = 1), scope)
                val audit = RetractionAudit(reads = reads, store = store, bands = SyncBands(null), ingest = pipeline, refusedIds = RefusedIds.disabled())
                runBlocking { audit.reconcileAndDelete(stream, relay, ask, sharedAuthors = emptySet()) }
            } finally {
                scope.cancel()
            }
            return asked
        }
        assertEquals(3, asksOf { false })
        assertEquals(10, asksOf { it % 3 == 2 }, "an id it never serves does not hide the ids behind it")
    }

    /** A relay that no longer serves one of our ids, and sends back [recovered] for the one it owes us. */
    private class Retracting(
        private val recovered: Event?,
    ) : RetractionReads {
        override suspend fun reconcileIds(
            url: NormalizedRelayUrl,
            filter: Filter,
            local: List<IdAndTime>,
        ) = NegentropyIdDiff(needIds = listOf("b".repeat(64)), haveIds = listOf("c".repeat(64)), windows = 1)

        override suspend fun fetchIds(
            url: NormalizedRelayUrl,
            ids: List<String>,
            onEvent: suspend (Event) -> Unit,
        ): Boolean {
            recovered?.let { onEvent(it) }
            return true
        }
    }

    /** Records [reads] deleted in one enforcing audit, through an ingest that is never started. */
    private fun deletedBy(reads: Retracting): Long {
        val scope = CoroutineScope(SupervisorJob())
        try {
            val store = NostrSemanticsStore(InMemoryEventIndex())
            val audit =
                RetractionAudit(
                    reads = reads,
                    store = store,
                    bands = SyncBands(null),
                    ingest = pipelineOver(store, IngestTuning(concurrency = 1, batch = 1), scope),
                    refusedIds = RefusedIds.disabled(),
                )
            val enforcing = stream.copy(deleteMissing = DeleteMissing.ON)
            runBlocking { audit.reconcileAndDelete(enforcing, relay, ask, sharedAuthors = emptySet(), verdictWaitMs = 200) }
            return audit.deleted.get()
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `an audit whose recovered events the store never answers deletes nothing`() {
        val recovered = Event("b".repeat(64), author, nowSeconds(), 30382, emptyArray(), "", "d".repeat(128))
        assertEquals(0L, deletedBy(Retracting(recovered)), "a store that has not taken what we recovered is not one to delete from")
        assertEquals(1L, deletedBy(Retracting(recovered = null)), "the premise: with every verdict in, the same audit deletes")
    }

    /** The provider whose scores the store holds, and what each guarded audit is asked to judge. */
    private val provider = NostrSignerSync(KeyPair())
    private val scoresAsk = Filter(kinds = listOf(30382), authors = listOf(provider.pubKey))

    /** What one audit left: the subjects of the scores still stored, and the clock and band it recorded. */
    private class Left(
        val subjects: Set<String>,
        val withheld: Long,
        val verifiedAt: Long?,
        val band: SyncCoverage.Band?,
        val dueWithinTheHour: Boolean,
        val stillKnown: Int,
    )

    /** Audits a store of [SCORES] scores against a relay that serves the first [served] of them. */
    private fun scoresLeftBy(
        served: Int,
        enforce: DeleteMissing = DeleteMissing.ON,
        ask: Filter = scoresAsk,
        sharedAuthors: Set<String> = emptySet(),
        windows: Int = 1,
        /** The delete is made and its answer never comes. */
        answerLost: Boolean = false,
    ): Left {
        val scope = CoroutineScope(SupervisorJob())
        try {
            return runBlocking {
                val store = NostrSemanticsStore(InMemoryEventIndex())
                val scores = List(SCORES) { provider.sign<Event>(1_700_000_000L + it, 30382, arrayOf(arrayOf("d", "subject$it")), "") }
                val settled = SettledIds()
                scores.forEach {
                    store.insert(it)
                    settled.settle(it, IEventStore.InsertOutcome.Accepted)
                }
                val reads =
                    object : RetractionReads {
                        override suspend fun reconcileIds(
                            url: NormalizedRelayUrl,
                            filter: Filter,
                            local: List<IdAndTime>,
                        ) = NegentropyIdDiff(needIds = emptyList(), haveIds = scores.drop(served).map { it.id }, windows = windows)

                        override suspend fun fetchIds(
                            url: NormalizedRelayUrl,
                            ids: List<String>,
                            onEvent: suspend (Event) -> Unit,
                        ) = error("the relay owes nothing")
                    }
                val bands = SyncBands(null)
                val audit =
                    RetractionAudit(
                        reads = reads,
                        store = store,
                        bands = bands,
                        ingest = pipelineOver(store, IngestTuning(concurrency = 1, batch = 1), scope, settled = settled),
                        refusedIds = RefusedIds.disabled(),
                        writer = if (answerLost) UnansweredDeletes(StoreWriter.local(store)) else StoreWriter.local(store),
                    )
                val audited = runCatching { audit.reconcileAndDelete(stream.copy(deleteMissing = enforce), relay, ask, sharedAuthors) }
                if (!answerLost) audited.getOrThrow()
                Left(
                    subjects = store.query<Event>(Filter(kinds = listOf(30382))).mapTo(HashSet()) { it.dTag() },
                    withheld = audit.withheld.get(),
                    verifiedAt = bands.asks.verifiedAt(stream.name, relay, ask),
                    band = bands.band(stream.name, relay, ask),
                    dueWithinTheHour = bands.asks.claimAudit(stream.name, relay, ask, period, now = nowSeconds() + 3_600),
                    stillKnown = scores.count(settled::holds),
                )
            }
        } finally {
            scope.cancel()
        }
    }

    private class UnansweredDeletes(
        private val inner: StoreWriter,
    ) : StoreWriter by inner {
        override suspend fun delete(filter: Filter) {
            inner.delete(filter)
            error("no answer")
        }
    }

    @Test
    fun `a delete whose answer is lost still leaves nothing known as held`() {
        val left = scoresLeftBy(served = 7, answerLost = true)
        assertEquals(7, left.subjects.size)
        assertEquals(0, left.stillKnown)
    }

    private val everySubject = (0 until SCORES).mapTo(HashSet()) { "subject$it" }

    @Test
    fun `an enforcing audit deletes exactly what the relay stopped serving`() {
        val left = scoresLeftBy(served = 7)
        assertEquals((0 until 7).mapTo(HashSet()) { "subject$it" }, left.subjects)
        assertNotNull(left.verifiedAt, "and the comparison it acted on is on the clock")
        assertEquals(0, left.stillKnown, "another relay may offer a deleted score, and must not hear it is held")
    }

    @Test
    fun `an ask that binds no author deletes nothing`() {
        assertEquals(everySubject, scoresLeftBy(served = 7, ask = Filter(kinds = listOf(30382))).subjects)
        assertEquals(everySubject, scoresLeftBy(served = 7, ask = Filter(kinds = listOf(30382), authors = emptyList())).subjects)
    }

    @Test
    fun `an author found at more than one relay loses nothing to one of them`() {
        assertEquals(everySubject, scoresLeftBy(served = 7, sharedAuthors = setOf(provider.pubKey)).subjects)
    }

    @Test
    fun `a reconcile that compared no window deletes nothing`() {
        val left = scoresLeftBy(served = 7, windows = 0)
        assertEquals(everySubject, left.subjects)
        assertNull(left.verifiedAt)
    }

    @Test
    fun `a dry run deletes nothing`() {
        assertEquals(everySubject, scoresLeftBy(served = 7, enforce = DeleteMissing.DRY_RUN).subjects)
    }

    @Test
    fun `an answer too small to believe deletes nothing and verifies nothing`() {
        val left = scoresLeftBy(served = 0)
        assertEquals(everySubject, left.subjects)
        assertEquals(1L, left.withheld)
        assertNull(left.verifiedAt, "an answer not acted on is not a verified history")
        assertNull(left.band, "nor coverage the catch-up may skip")
        assertFalse(left.dueWithinTheHour, "and the next audit waits rather than following at once")
    }

    @Test
    fun `a by-id fetch answered in full verifies the band`() {
        assertNotNull(verifiedAfter(Relay(answersInFull = true)), "a clean comparison and a full answer earn the claim")
    }

    @Test
    fun `an audit asks for no id the relay erased of a blocked author`() {
        val root = Files.createTempDirectory("blocked-audit").toFile()
        val scope = CoroutineScope(SupervisorJob())
        try {
            val ledger = BlockedLedger(root, "relay", refreshMs = 0)
            ledger.block(author)
            val reads = Relay(answersInFull = true)
            val store = NostrSemanticsStore(InMemoryEventIndex())
            val audit =
                RetractionAudit(
                    reads = reads,
                    store = store,
                    bands = SyncBands(null),
                    ingest = pipelineOver(store, IngestTuning(concurrency = 1, batch = 1), scope),
                    refusedIds = RefusedIds.disabled(),
                    blockedIds = ledger,
                )
            runBlocking { audit.reconcileAndDelete(stream, relay, ask, sharedAuthors = emptySet()) }
            assertEquals(1, reads.asked, "the premise: an id the ledger lacks is fetched")
            ledger.record(author, listOf(BlockedId("b".repeat(64), nowSeconds() - 60, 30382)))
            runBlocking { audit.reconcileAndDelete(stream, relay, ask, sharedAuthors = emptySet()) }
            assertEquals(1, reads.asked)
        } finally {
            scope.cancel()
            root.deleteRecursively()
        }
    }

    private companion object {
        /** At least [ShrinkGuard.FLOOR], so a tenth of it means something. */
        const val SCORES = 10
    }
}
