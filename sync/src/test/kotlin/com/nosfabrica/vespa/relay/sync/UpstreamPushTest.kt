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
import com.nosfabrica.vespa.relay.config.SyncUpstream
import com.nosfabrica.vespa.relay.peers.AuthGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyStoreSync
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.ClosedMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BasicOkHttpWebSocket
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The snapshot gate bounds building an id set, never a slow push; a stream keeps one id set alive, not one per url. */
class UpstreamPushTest {
    private val up = SyncUpstream("out", RelayUrlNormalizer.normalize("wss://up.example"), Filter(kinds = listOf(1)), trusted = false)

    private fun pushed(
        target: SyncUpstream,
        uploaded: Int,
        error: String? = null,
        left: Int = 0,
    ) = NegentropyStoreSync.GroupResult(target.url, target.filter, need = 0, have = uploaded + left, downloaded = 0, uploaded = uploaded, deletionsSentUp = 0, deletionsAppliedDown = 0, pagedFallback = error != null, error = error, uploadsLeft = left)

    private fun note(
        n: Int,
        kind: Int,
    ) = Event("%064x".format(n), "a1".repeat(32), 1_700_000_000L + n, kind, emptyArray(), "", "b2".repeat(64))

    @Test
    fun `a slow push does not hold the snapshot gate`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val gate = Semaphore(1)
                val reconciling = CompletableDeferred<Unit>()
                val release = CompletableDeferred<Unit>()
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = NostrSemanticsStore(InMemoryEventIndex()),
                        intervalSec = 60,
                        streamGate = gate,
                        scope = scope,
                        peerHeld = { _, local -> local.size },
                        pushGroup = { target, _ ->
                            reconciling.complete(Unit)
                            release.await()
                            pushed(target, uploaded = 3)
                        },
                    )
                val pass = scope.async { push.pass(listOf(up)) }
                withTimeout(5_000) { reconciling.await() }

                assertEquals(1, gate.availablePermits, "a round in flight must leave the gate free for the next stream's snapshot")

                release.complete(Unit)
                assertEquals(3, withTimeout(5_000) { pass.await() }.getValue(up).uploaded, "and the pass still finishes its push")
                assertEquals(3L, push.pushed.get(), "what the upstream accepted is what the stream reports")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a stream holds one snapshot however many urls it pushes to`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val urls = listOf("wss://a.example", "wss://b.example", "wss://c.example").map { up.copy(url = RelayUrlNormalizer.normalize(it)) }
                val seen = mutableListOf<List<IdAndTime>>()
                val inFlight = AtomicInteger()
                var mostAtOnce = 0
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = NostrSemanticsStore(InMemoryEventIndex()),
                        intervalSec = 60,
                        streamGate = Semaphore(1),
                        scope = scope,
                        peerHeld = { _, local -> local.size },
                        pushGroup = { target, local ->
                            mostAtOnce = maxOf(mostAtOnce, inFlight.incrementAndGet())
                            seen += local
                            yield()
                            inFlight.decrementAndGet()
                            if (target == urls.first()) error("refused")
                            pushed(target, uploaded = 0)
                        },
                    )
                val outcomes = withTimeout(5_000) { push.pass(urls) }

                assertEquals(3, seen.size, "every url gets its turn, even after one fails")
                assertTrue(seen.all { it === seen.first() }, "and every url reconciles against the one snapshot")
                assertEquals(1, mostAtOnce, "the urls are pushed in turn, never with copies alive side by side")
                assertEquals(urls.drop(1), outcomes.keys.toList())
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a url whose reconcile failed is reported as failed and leaves the rest their turn`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val urls = listOf("wss://a.example", "wss://b.example").map { up.copy(url = RelayUrlNormalizer.normalize(it)) }
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = NostrSemanticsStore(InMemoryEventIndex()),
                        intervalSec = 60,
                        streamGate = Semaphore(1),
                        scope = scope,
                        peerHeld = { _, local -> local.size },
                        pushGroup = { target, _ -> if (target == urls.first()) pushed(target, 0, error = "no NIP-77") else pushed(target, 2, left = 5) },
                    )
                val outcomes = withTimeout(5_000) { push.pass(urls) }
                assertEquals(listOf(urls[1]), outcomes.keys.toList())
                assertEquals(5, outcomes.getValue(urls[1]).uploadsLeft, "what the budget cut is the next pass's")
                assertEquals(2L, push.pushed.get())
            } finally {
                scope.cancel()
            }
        }

    /** One [UpstreamPush] runs every up stream, so a baseline one stream set must not judge another's answer. */
    @Test
    fun `two up streams to one url keep their own baselines`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val store = NostrSemanticsStore(InMemoryEventIndex())
                (1..200).forEach { store.insert(note(it, kind = 1)) }
                (201..205).forEach { store.insert(note(it, kind = 0)) }
                val notes = up.copy(streamName = "notes", filter = Filter(kinds = listOf(1)))
                val profiles = up.copy(streamName = "profiles", filter = Filter(kinds = listOf(0)))
                val pushedFor = mutableListOf<String>()
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = store,
                        intervalSec = 60,
                        streamGate = Semaphore(1),
                        scope = scope,
                        // The upstream holds every note of ours, and four of our five profiles.
                        peerHeld = { target, local -> if (target.streamName == "notes") local.size else local.size - 1 },
                        pushGroup = { target, _ ->
                            pushedFor += target.streamName
                            pushed(target, uploaded = 1)
                        },
                    )
                push.pass(listOf(notes))
                push.pass(listOf(profiles))
                assertEquals(listOf("notes", "profiles"), pushedFor, "a 5-profile set is not a collapsed 200-note one")
                assertEquals(0L, push.withheld.get())
            } finally {
                scope.cancel()
            }
        }

    /**
     * An upstream that wants NIP-42 to take events signs us in on the push's first EVENT, a pass in;
     * after that its answers are believed as before, so a backfill the budget spreads over passes goes on.
     */
    @Test
    fun `an upstream that asked us to sign in to write still gets its backfill`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val store = NostrSemanticsStore(InMemoryEventIndex())
                (1..200).forEach { store.insert(note(it, kind = 1)) }
                val waivers = LensWaivers(log = {})
                val writeRefusal = AuthGate.refusalIn(OkMessage("a".repeat(64), false, "auth-required: this relay takes events from its members only"))!!
                var held = 0
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = store,
                        intervalSec = 60,
                        streamGate = Semaphore(1),
                        scope = scope,
                        waivers = waivers,
                        peerHeld = { _, _ -> held },
                        // Each pass's budget takes 5 events up; the relay asks for AUTH on the first EVENT.
                        pushGroup = { target, _ ->
                            waivers.heard(target.url, writeRefusal)
                            held += 5
                            pushed(target, uploaded = 5)
                        },
                    )
                repeat(5) { push.pass(listOf(up)) }
                assertEquals(25, held, "every pass pushed")
                assertEquals(0L, push.withheld.get())
            } finally {
                scope.cancel()
            }
        }

    private fun pushOver(
        scope: CoroutineScope,
        store: NostrSemanticsStore,
        waivers: LensWaivers,
        sized: AtomicInteger,
        heldBySizing: Int,
        group: (SyncUpstream) -> NegentropyStoreSync.GroupResult,
    ) = UpstreamPush(
        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
        store = store,
        intervalSec = 60,
        streamGate = Semaphore(1),
        scope = scope,
        waivers = waivers,
        peerHeld = { _, _ ->
            sized.incrementAndGet()
            heldBySizing
        },
        pushGroup = { target, _ -> group(target) },
    )

    private suspend fun holdingNotes(n: Int) = NostrSemanticsStore(InMemoryEventIndex()).also { s -> (1..n).forEach { s.insert(note(it, kind = 1)) } }

    /** The group's reconcile already says what the upstream holds, so a second one per pass only to size it is waste. */
    @Test
    fun `an upstream is sized by a reconcile of its own only on the first pass`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sized = AtomicInteger()
                val groups = AtomicInteger()
                val push =
                    pushOver(scope, holdingNotes(20), LensWaivers(log = {}), sized, heldBySizing = 20) { target ->
                        groups.incrementAndGet()
                        pushed(target, uploaded = 0)
                    }
                repeat(3) { push.pass(listOf(up)) }
                assertEquals(3, groups.get(), "every pass pushed")
                assertEquals(1, sized.get(), "one reconcile per pass after the first")
            } finally {
                scope.cancel()
            }
        }

    /** Read off the pass before, a collapse is held back one pass late, and the next pass sizes it afresh. */
    @Test
    fun `a collapse the group's own reconcile shows withholds the next pass`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sized = AtomicInteger()
                var collapsed = false
                val push =
                    pushOver(scope, holdingNotes(200), LensWaivers(log = {}), sized, heldBySizing = 200) { target ->
                        // The upstream answers as if it held none of our 200, and the budget let none up.
                        if (collapsed) pushed(target, uploaded = 0, left = 200) else pushed(target, uploaded = 0)
                    }
                push.pass(listOf(up))
                collapsed = true
                push.pass(listOf(up))
                assertEquals(0L, push.withheld.get(), "the collapse is first seen in this pass's own reconcile")
                assertTrue(push.pass(listOf(up)).isEmpty(), "and the pass after it pushes nothing")
                assertEquals(1L, push.withheld.get())
                assertEquals(1, sized.get())
                push.pass(listOf(up))
                assertEquals(2, sized.get(), "a withheld pass leaves nothing to read off, so the next is sized")
            } finally {
                scope.cancel()
            }
        }

    /** A lens answers empty and takes every event with an `OK`, so what it took must not count as what it shows. */
    @Test
    fun `a collapsed upstream that takes everything is pushed into once`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sized = AtomicInteger()
                val groups = AtomicInteger()
                var collapsed = false
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = holdingNotes(200),
                        intervalSec = 60,
                        streamGate = Semaphore(1),
                        scope = scope,
                        peerHeld = { _, _ ->
                            sized.incrementAndGet()
                            if (collapsed) 0 else 200
                        },
                        pushGroup = { target, _ ->
                            groups.incrementAndGet()
                            pushed(target, uploaded = if (collapsed) 200 else 0)
                        },
                    )
                push.pass(listOf(up))
                collapsed = true
                repeat(4) { push.pass(listOf(up)) }
                assertEquals(2, groups.get(), "only the pass that first saw the collapse pushed into it")
                assertEquals(3L, push.withheld.get())

                collapsed = false
                push.pass(listOf(up))
                assertEquals(3, groups.get(), "a believable answer again resumes the push")
            } finally {
                scope.cancel()
            }
        }

    /** An answer stands for the next pass only while the gate reads the upstream as it did. */
    @Test
    fun `an upstream the gate reads differently since is sized again`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sized = AtomicInteger()
                val waivers = LensWaivers(log = {})
                val push = pushOver(scope, holdingNotes(20), waivers, sized, heldBySizing = 20) { target -> pushed(target, uploaded = 0) }
                push.pass(listOf(up))
                waivers.heard(up.url, AuthGate.refusalIn(ClosedMessage("sub", "auth-required: members only"))!!)
                push.pass(listOf(up))
                assertEquals(2, sized.get(), "signed in since: its next answer is measured, not assumed")
                push.pass(listOf(up))
                assertEquals(2, sized.get())
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `the push is up only, under a per-url budget, and never writes our store`() {
        val config = UpstreamPush.upOnly(intervalSec = 300)
        assertTrue(config.up && !config.down, "an up stream pulls nothing")
        assertTrue(!config.syncDeletions, "the deletion settle's applyDown would write a relay's kind 5 into a read-only store")
        assertTrue(!config.pageFallback)
        assertEquals(300_000L, config.uploadDeadlineMs, "one slow upstream may hold its siblings back by one interval at most")
        assertTrue(config.uploadWindow > 0, "a relay that stops answering stalls the push once, not once per event")
    }

    @Test
    fun `a stray cancellation costs one url its turn, never the loop`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val urls = listOf("wss://a.example", "wss://b.example").map { up.copy(url = RelayUrlNormalizer.normalize(it)) }
                val second = CompletableDeferred<Unit>()
                val tried = CopyOnWriteArrayList<SyncUpstream>()
                val push =
                    UpstreamPush(
                        client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope),
                        store = NostrSemanticsStore(InMemoryEventIndex()),
                        intervalSec = 1,
                        streamGate = Semaphore(1),
                        scope = scope,
                        peerHeld = { _, local -> local.size },
                        pushGroup = { target, _ ->
                            tried += target
                            if (tried.size == 1) throw CancellationException("the client's own")
                            if (target == urls.last()) second.complete(Unit)
                            pushed(target, uploaded = 1)
                        },
                    )
                val loop = scope.launch { push.loop(urls) }
                withTimeout(5_000) { second.await() }
                assertEquals(urls, tried.take(2), "the url behind it is pushed in the same pass")
                withTimeout(10_000) { while (push.pushed.get() < 3) delay(20) }
                assertTrue(loop.isActive, "the next pass pushed both")
            } finally {
                scope.cancel()
            }
        }
}
