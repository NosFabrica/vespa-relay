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

import com.nosfabrica.vespa.relay.config.IncludeSpam
import com.nosfabrica.vespa.relay.peers.AuthGate
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.ClosedMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EoseMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.NoticeMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip50Search.SearchQuery
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** Which relays are read with `include:spam` or signed in to, and what the token does to a stream's own search. */
class LensWaiversTest {
    private val gated = RelayUrlNormalizer.normalize("wss://search.example")
    private val paid = RelayUrlNormalizer.normalize("wss://paid.example")
    private val strfry = RelayUrlNormalizer.normalize("wss://strfry.example")
    private val hex = "c".repeat(64)
    private val lensRefusal = "auth-required: this relay answers through a web of trust. Sign in, or ask with `include:spam`."

    private fun parsed(filter: Filter) = SearchQuery.parse(filter.search)

    /** [said] as a REQ's `CLOSED` brings it to the gate. */
    private fun closed(said: String) = assertNotNull(AuthGate.refusalIn(ClosedMessage("sub", said)))

    @Test
    fun `a relay is asked verbatim until a refusal names the waiver`() {
        val waivers = LensWaivers(log = {})
        val ask = Filter(kinds = listOf(1), since = 10)
        assertSame(ask, waivers.onWire(strfry, ask), "a relay without NIP-50 refuses any filter carrying search")
        waivers.heard(gated, closed(lensRefusal))
        assertEquals("include:spam", waivers.onWire(gated, ask).search)
        assertSame(ask, waivers.onWire(strfry, ask))
        assertEquals(1, waivers.waived)
    }

    @Test
    fun `only a refusal that names no waiver signs us in`() {
        val waivers = LensWaivers(log = {})
        assertFalse(waivers.mayAuthenticate(gated), "anonymous until asked")
        waivers.heard(gated, closed(lensRefusal))
        assertFalse(waivers.mayAuthenticate(gated), "the waiver is the way in, not our key")
        waivers.heard(paid, closed("auth-required: members only"))
        assertTrue(waivers.mayAuthenticate(paid))
        waivers.heard(strfry, closed("restricted: not on the whitelist"))
        assertFalse(waivers.mayAuthenticate(strfry), "restricted asks for no AUTH")
    }

    @Test
    fun `a relay that asks for a login in its own words is signed in to`() {
        for (said in listOf("please authenticate first", "restricted: authentication required", "ERROR: you must be logged in")) {
            val waivers = LensWaivers(log = {})
            waivers.heard(paid, closed(said))
            assertTrue(waivers.mayAuthenticate(paid), said)
        }
        for (said in listOf("blocked: you are not authorized", "error: authors required", "rate-limited: slow down")) {
            assertEquals(null, AuthGate.refusalIn(ClosedMessage("sub", said)), said)
        }
        val waivers = LensWaivers(log = {})
        waivers.heard(gated, closed("please sign in, or ask with `include:spam`"))
        assertTrue(waivers.waives(gated), "the waiver first, as from a refusal with the prefix")
        assertFalse(waivers.mayAuthenticate(gated))
    }

    @Test
    fun `a signed-in relay with no waiver may be answering through a lens`() {
        val waivers = LensWaivers(log = {})
        waivers.heard(paid, closed("auth-required: members only"))
        assertTrue(waivers.mayBeLensed(paid))
        waivers.heard(paid, closed(lensRefusal))
        assertFalse(waivers.mayBeLensed(paid), "once its reads carry the waiver")
        assertFalse(waivers.mayBeLensed(strfry), "never signed in")
    }

    @Test
    fun `a sign-in a write refusal asked for does not make reads possibly lensed`() {
        val waivers = LensWaivers(log = {})
        waivers.heard(paid, AuthGate.refusalIn(OkMessage("a".repeat(64), false, "auth-required: members only"))!!)
        assertTrue(waivers.mayAuthenticate(paid), "signed in to write")
        assertFalse(waivers.mayBeLensed(paid), "a write refusal says nothing of how the relay reads us")
        waivers.heard(paid, AuthGate.refusalIn(ClosedMessage("sub", "auth-required: members only"))!!)
        assertTrue(waivers.mayBeLensed(paid), "a read refused for want of AUTH does")
    }

    @Test
    fun `a greeting that asks for a login signs in and does not make reads possibly lensed`() {
        val waivers = LensWaivers(log = {})
        waivers.heard(paid, AuthGate.refusalIn(NoticeMessage("please authenticate to publish"))!!)
        assertTrue(waivers.mayAuthenticate(paid))
        assertFalse(waivers.mayBeLensed(paid), "no read was refused")
        waivers.heard(paid, closed("please authenticate first"))
        assertTrue(waivers.mayBeLensed(paid), "one was")
    }

    @Test
    fun `an EOSE auth hint asks for AUTH on a read and names no waiver`() {
        val waivers = LensWaivers(log = {})
        val hint = assertNotNull(AuthGate.refusalIn(EoseMessage("sub", listOf(EoseMessage.HINT_AUTH))), "the hint is a refusal the gate reads")
        waivers.heard(paid, hint)
        assertTrue(waivers.mayAuthenticate(paid))
        assertTrue(waivers.mayBeLensed(paid), "a read held back for want of AUTH")
        assertFalse(waivers.waives(paid))
        assertEquals(null, AuthGate.refusalIn(EoseMessage("sub", listOf(EoseMessage.HINT_FINISH))), "only the auth hint")
    }

    @Test
    fun `the waiver joins whatever the stream already searches for`() {
        for (search in listOf("bitcoin", "\"exact phrase\" -spam", "pizza sort:rank filter:rank:gte:50")) {
            val before = SearchQuery.parse(search)
            val after = parsed(LensWaivers.waived(Filter(kinds = listOf(1), search = search)))
            assertTrue(after.includeSpam, search)
            assertEquals(before.terms, after.terms, search)
            assertEquals(before.phrases, after.phrases, search)
            assertEquals(before.notTerms, after.notTerms, search)
            assertEquals(before.extensions, after.extensions - SearchQuery.INCLUDE, search)
        }
        assertEquals("bitcoin include:spam", LensWaivers.waived(Filter(search = "bitcoin")).search, "appended as written")
    }

    /** A stream that names whose trust reads it chose that floor; the gate never refused it, and the waiver would drop it. */
    @Test
    fun `a filter that names its own lens is never waived`() {
        val waivers = LensWaivers(log = {}).also { it.learn(gated, lensRefusal) }
        for (search in listOf("observer:$hex", "observer:${hex.uppercase()}", "bitcoin observer:$hex", "observer:$hex sort:rank")) {
            val own = Filter(kinds = listOf(1), search = search)
            assertSame(own, waivers.onWire(gated, own), search)
            assertSame(own, waivers.onWire(gated, listOf(own)).single(), search)
        }
        val npub = Filter(kinds = listOf(1), search = "observer:npub1notalens")
        assertTrue(parsed(waivers.onWire(gated, npub)).includeSpam, "a token the store does not read as a lens declares none")
    }

    @Test
    fun `include holds one value, so a stream's own include gives way to the waiver`() {
        val waived = parsed(LensWaivers.waived(Filter(search = "pizza include:nsfw")))
        assertEquals(SearchQuery.SPAM, waived.extensions[SearchQuery.INCLUDE], "quartz keeps the last of a key")
        assertEquals("pizza", waived.terms)
        assertTrue(waived.includeSpam)
    }

    @Test
    fun `an unclosed quote is rebuilt rather than swallowing the waiver`() {
        val q = parsed(LensWaivers.waived(Filter(search = "\"bitcoin core")))
        assertTrue(q.includeSpam)
        assertEquals(listOf("bitcoin core"), q.phrases)
    }

    @Test
    fun `a filter that already waives is left alone`() {
        val f = Filter(kinds = listOf(1), search = "include:spam observer:$hex")
        assertSame(f, LensWaivers.waived(f))
    }

    @Test
    fun `a learned waiver is forgotten only when the relay refuses the search field`() {
        val waivers = LensWaivers(log = {})
        assertTrue(waivers.learn(gated, lensRefusal))
        assertFalse(waivers.unlearn(gated, "auth-required: members only"), "not about the field")
        assertFalse(waivers.unlearn(gated, "blocked: rate limited"))
        assertTrue(waivers.unlearn(gated, "error: unrecognised filter item: search"))
        assertFalse(waivers.waives(gated))
    }

    /** Only a refusal of the field itself unlearns; a complaint about what a stream's own search says does not. */
    @Test
    fun `a complaint about the search's content is not a refusal of the field`() {
        val ofTheField =
            listOf(
                "error: unrecognised filter item: search",
                "error: bad req: unrecognized filter item: search",
                "invalid: unsupported filter field 'search'",
                "unknown filter key: search",
                "error: search not supported",
                "NIP-50 search is not supported here",
            )
        val ofTheContent =
            listOf(
                "invalid: unsupported search extension",
                "invalid: unknown search extension sort:hot",
                "error: invalid search query",
                "unsupported search term",
                "invalid: search extension not supported",
            )
        for (said in ofTheField) {
            val waivers = LensWaivers(log = {}).also { it.learn(gated, lensRefusal) }
            assertTrue(waivers.unlearn(gated, said), said)
        }
        for (said in ofTheContent) {
            val waivers = LensWaivers(log = {}).also { it.learn(gated, lensRefusal) }
            assertFalse(waivers.unlearn(gated, said), said)
        }
    }

    @Test
    fun `retain keeps the roster and the declared relays`() {
        val declared = RelayUrlNormalizer.normalize("wss://declared.example")
        val waivers = LensWaivers(pinned = setOf(declared), log = {})
        listOf(gated, declared, strfry).forEach { waivers.learn(it, lensRefusal) }
        waivers.retain(setOf(gated))
        assertTrue(waivers.waives(gated))
        assertTrue(waivers.waives(declared), "pinned")
        assertFalse(waivers.waives(strfry), "off the roster")
    }

    /**
     * A socket we signed in on can outlive the relay's roster entry, and it is read through our key's
     * lens, unrefused: forget its sign-in or its waiver and nothing would teach either again.
     */
    @Test
    fun `retain keeps what a relay we signed in on taught us`() {
        val waivers = LensWaivers(log = {})
        waivers.heard(paid, closed("auth-required: members only"))
        waivers.learn(paid, lensRefusal)
        waivers.learn(gated, lensRefusal)
        waivers.retain(emptySet())
        assertTrue(waivers.mayAuthenticate(paid), "still answering its challenge")
        assertTrue(waivers.waives(paid), "and still waiving its reads")
        assertFalse(waivers.waives(gated), "an anonymous relay's waiver is relearned from its refusal")
    }

    @Test
    fun `none is a registry of its own each time`() {
        val one = LensWaivers.none()
        one.learn(gated, lensRefusal)
        assertFalse(LensWaivers.none().waives(gated), "what one learns no other default sees")
    }

    @Test
    fun `a relay peers sets to always is waived from boot and never unlearns`() {
        val waivers = LensWaivers(overrides = mapOf(strfry to IncludeSpam.ALWAYS), log = {})
        val ask = Filter(kinds = listOf(1))
        assertTrue(waivers.waives(strfry), "no refusal needed")
        assertEquals("include:spam", waivers.onWire(strfry, ask).search)
        assertFalse(waivers.unlearn(strfry, "error: unrecognised filter item: search"), "the operator's word outranks the relay's")
        assertTrue(waivers.waives(strfry))
        val own = Filter(kinds = listOf(1), search = "observer:$hex")
        assertSame(own, waivers.onWire(strfry, own), "a filter naming its own lens is still sent as it is")
        assertEquals("always", waivers.shown(strfry))
        assertEquals(0, waivers.waived, "nothing was learned")
        assertEquals(1, waivers.forced(IncludeSpam.ALWAYS))
    }

    @Test
    fun `a relay peers sets to never learns nothing and signs in on the refusal that would have taught it`() {
        val waivers = LensWaivers(overrides = mapOf(gated to IncludeSpam.NEVER), log = {})
        assertFalse(waivers.learn(gated, lensRefusal), "no re-ask with a waiver it never sends")
        waivers.heard(gated, closed(lensRefusal))
        assertFalse(waivers.waives(gated))
        val ask = Filter(kinds = listOf(1))
        assertSame(ask, waivers.onWire(gated, ask))
        assertTrue(waivers.mayAuthenticate(gated), "the refusal asked for AUTH, and the waiver is not the way in here")
        assertTrue(waivers.mayBeLensed(gated), "so its answers are read through our key's lens")
        assertEquals("never", waivers.shown(gated))
        assertEquals(0, waivers.waived)
    }

    @Test
    fun `auto is the learned stance as before`() {
        val waivers = LensWaivers(overrides = mapOf(gated to IncludeSpam.AUTO), log = {})
        assertEquals(null, waivers.shown(gated), "read verbatim until taught")
        assertTrue(waivers.learn(gated, lensRefusal))
        assertEquals("learned", waivers.shown(gated))
        assertTrue(waivers.unlearn(gated, "error: unrecognised filter item: search"))
        assertEquals(null, waivers.shown(gated))
    }
}
