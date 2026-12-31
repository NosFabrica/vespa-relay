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
package com.nosfabrica.vespa.relay.sync.heal

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PublishResult
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BasicOkHttpWebSocket
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** A heal pass runs inside a visit, so however the relay answers, the pass ends soon and gives back what it did not try. */
class HealerTest {
    private val url = RelayUrlNormalizer.normalize("wss://heal.example")

    private class Setup(
        val healer: Healer,
        val queue: HealQueue,
        val caps: WriteCapability,
        val refused: RefusedIds,
        val pushes: AtomicInteger,
        val stale: List<StaleRef>,
        val store: NostrSemanticsStore,
    )

    /** [n] authors with a profile in the store, each queued as a repair for [url]. */
    private suspend fun setup(
        scope: CoroutineScope,
        n: Int,
        settings: HealSettings,
        answer: suspend (Event) -> PublishResult?,
    ): Setup {
        val store = NostrSemanticsStore(InMemoryEventIndex())
        val queue = HealQueue()
        val stale = ArrayList<StaleRef>()
        repeat(n) {
            val profile: Event = NostrSignerSync().sign(1_700_000_000L + it, 0, emptyArray(), "{}")
            store.insert(profile)
            val ref = StaleRef("%064x".format(it), 1_699_000_000L)
            stale += ref
            queue.offer(url, HealKey.content(0, profile.pubKey, null), ref)
        }
        val caps = WriteCapability()
        val refused = RefusedIds(Files.createTempDirectory("heal-refused").toFile())
        val pushes = AtomicInteger()
        val client = NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope)
        val healer =
            Healer(client, store, queue, caps, refused, null, settings) { event, _: NormalizedRelayUrl, _ ->
                pushes.incrementAndGet()
                answer(event)
            }
        return Setup(healer, queue, caps, refused, pushes, stale, store)
    }

    private val quick = HealSettings(pacePerPushMs = 0)

    @Test
    fun `a relay that never answers ends the pass after a few silences and keeps the rest queued`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val s = setup(scope, 20, quick) { PublishResult(false, PublishResult.NO_RESPONSE) }
                s.healer.drain(url)
                assertEquals(quick.maxSilentInARow, s.pushes.get(), "silence in a row ends the pass")
                assertEquals(quick.maxSilentInARow, s.caps.state(url).strikes, "and every timeout is a strike")
                assertEquals(
                    20,
                    s.queue.sizeFor(url),
                    "silence settles nothing, so every repair waits for the next pass",
                )
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a push that comes back with no answer at all is a strike`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val s = setup(scope, 1, quick) { null }
                s.healer.drain(url)
                assertEquals(1, s.caps.state(url).strikes)
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a slow but answering relay is held to the pass's budget`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val budgeted = quick.copy(passBudgetMs = 150)
                val s =
                    setup(scope, 40, budgeted) {
                        delay(50)
                        PublishResult(false, "duplicate: have it")
                    }
                val startedMs = System.currentTimeMillis()
                s.healer.drain(url)
                assertTrue(System.currentTimeMillis() - startedMs < 40 * 50, "the pass stopped long before its work ran out")
                assertTrue(s.pushes.get() < 40)
                assertEquals(40 - s.pushes.get(), s.queue.sizeFor(url), "and handed the rest back")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `auth-required neither closes the relay nor suppresses the stale id`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                var authed = false
                val s = setup(scope, 5, quick) { if (authed) PublishResult(true, "") else PublishResult(false, "auth-required: sign in") }
                s.healer.drain(url)
                assertFalse(s.caps.isClosed(url), "a login prompt is not a policy")
                assertTrue(s.stale.none { s.refused.suppressed(it.id, it.createdAt) }, "and the served copies stay repairable")
                assertEquals(5, s.queue.sizeFor(url), "the pass ends at the prompt and keeps every repair it did not deliver")

                authed = true
                s.healer.drain(url)
                assertEquals(5L, s.healer.accepted.get(), "once authenticated, the next pass delivers")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a relay that stays auth-gated loses no repair however many visits ask`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                var authed = false
                val s = setup(scope, 3, quick) { if (authed) PublishResult(true, "") else PublishResult(false, "auth-required: sign in") }
                repeat(5) { s.healer.drain(url) }
                assertEquals(3, s.queue.sizeFor(url), "every prompted visit hands its whole queue back")

                authed = true
                s.healer.drain(url)
                assertEquals(3L, s.healer.accepted.get(), "and the first authenticated visit delivers all of it")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a relay that rate-limits us ends the pass and loses no repair`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                var busy = true
                val s = setup(scope, 5, quick) { if (busy) PublishResult(false, "rate-limited: slow down") else PublishResult(true, "") }
                repeat(quick.maxTries + 1) { s.healer.drain(url) }
                assertEquals(quick.maxTries + 1, s.pushes.get(), "one push a pass: the first answer says to stop")
                assertEquals(5, s.queue.sizeFor(url))

                busy = false
                s.healer.drain(url)
                assertEquals(5L, s.healer.accepted.get(), "and once it lets us, every repair is delivered")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a repair the relay errors on is tried again, a bounded number of times`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val s = setup(scope, 2, quick) { PublishResult(false, "error: could not connect to the database") }
                s.healer.drain(url)
                assertEquals(2, s.queue.sizeFor(url), "a transient refusal keeps the repair")
                repeat(quick.maxTries) { s.healer.drain(url) }
                assertEquals(0, s.queue.sizeFor(url), "but not for ever")
                assertEquals(2 * quick.maxTries, s.pushes.get())
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a push that throws keeps its repair queued`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val s = setup(scope, 3, quick) { error("the socket went away") }
                s.healer.drain(url)
                assertEquals(3, s.pushes.get(), "one failure does not end the pass")
                assertEquals(3, s.queue.sizeFor(url))
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a pass cancelled part way hands back what it had not settled`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val pushing = CompletableDeferred<Unit>()
                var first = true
                val s =
                    setup(scope, 4, quick) {
                        if (first) {
                            first = false
                            PublishResult(true, "")
                        } else {
                            pushing.complete(Unit)
                            awaitCancellation()
                        }
                    }
                val pass = launch { s.healer.drain(url) }
                pushing.await()
                pass.cancelAndJoin()
                assertEquals(3, s.queue.sizeFor(url))
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a stale copy found during the pass is not overwritten by the one handed back`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val newer = StaleRef("f".repeat(64), 1_699_500_000L)
                lateinit var s: Setup
                s =
                    setup(scope, 1, quick) { event ->
                        s.queue.offer(url, HealKey.content(0, event.pubKey, null), newer)
                        PublishResult(false, "error: try later")
                    }
                s.healer.drain(url)
                assertEquals(
                    listOf(newer),
                    s.queue
                        .drain(url)
                        .values
                        .toList(),
                )
            } finally {
                scope.cancel()
            }
        }

    /** An empty `d` is an address of its own: the author's other addresses of the kind are not versions of it. */
    @Test
    fun `an empty d is repaired with that address's event, not the author's newest`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sent = ArrayList<Event>()
                val s =
                    setup(scope, 0, quick) {
                        sent += it
                        PublishResult(true, "")
                    }
                val author = NostrSignerSync()
                val unnamed: Event = author.sign(1_700_000_000L, 30023, arrayOf(arrayOf("d", "")), "the empty address")
                s.store.insert(unnamed)
                s.store.insert(author.sign<Event>(1_700_000_500L, 30023, arrayOf(arrayOf("d", "other")), "another article"))
                s.queue.offer(url, HealKey.content(30023, author.pubKey, ""), StaleRef("e".repeat(64), 1_699_000_000L))

                s.healer.drain(url)
                assertEquals(listOf(unnamed.id), sent.map { it.id })
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a protected event is not handed to a relay, so its refusal closes nothing`(): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val sent = ArrayList<Event>()
                val s =
                    setup(scope, 1, quick) {
                        sent += it
                        if (it.isProtected()) PublishResult(false, "blocked: event marked as protected") else PublishResult(true, "")
                    }
                val author = NostrSignerSync()
                val protect = arrayOf("-")
                val victim = "%064x".format(77)
                s.store.insert(author.sign<Event>(1_700_000_000L, 0, arrayOf(protect), "{}"))
                s.store.insert(author.sign<Event>(1_700_000_001L, 5, arrayOf(arrayOf("e", victim)), ""))
                s.store.insert(author.sign<Event>(1_700_000_002L, 5, arrayOf(arrayOf("e", victim), protect), ""))
                s.queue.offer(url, HealKey.content(0, author.pubKey, null), StaleRef("%064x".format(78), 1_699_000_000L))
                s.queue.offer(url, HealKey.deletion(author.pubKey, victim), StaleRef(victim, 1_699_000_000L))
                s.healer.drain(url)

                assertFalse(s.caps.isClosed(url), "or one author's tag would end every other repair here")
                assertEquals(setOf(0, 5), sent.map { it.kind }.toSet())
                assertTrue(sent.none { it.isProtected() }, "the open deletion is sent in the protected one's place")
                assertEquals(0, s.queue.sizeFor(url))
            } finally {
                scope.cancel()
            }
        }
}
