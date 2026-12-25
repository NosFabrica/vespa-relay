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
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.eventstore.ReadShape
import com.vitorpamplona.quartz.nip19Bech32.entities.NNote
import com.vitorpamplona.quartz.nip19Bech32.entities.NProfile
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** How an agent's query becomes what the relay is sent: whose trust ranks it, which kinds, how many. */
class AgentQueryTest {
    private val named = "c".repeat(64)
    private val path = "a".repeat(64)
    private val noLens = AgentQuery.noLens("https://search.example/mcp", "https://mcp.example")

    private fun compile(
        query: String,
        kinds: List<Int>? = null,
        limit: Int? = null,
        since: String? = null,
        until: String? = null,
        pathObserver: String? = path,
    ) = AgentQuery.compile(query, kinds, limit, since, until, pathObserver, noLens = noLens, defaultLimit = 500, maxLimit = 5_000)

    private fun JsonObject.search(): String? = this["search"]?.jsonPrimitive?.content

    @Test
    fun `an observer the query names wins over the URL's`() {
        val q = compile("coffee observer:$named", pathObserver = path)
        assertEquals(Lens.Named(named), q.lens)
        assertEquals(named, ReadShape.of(q.filters.single().search()).observer, "the store reads the query's own observer")
        assertTrue(
            q.filters
                .single()
                .search()!!
                .split(' ')
                .none { it == "observer:$path" },
            "no second observer is added",
        )
    }

    @Test
    fun `an npub observer reaches the store as the hex it reads`() {
        val q = compile("coffee observer:${NPub.create(named)}")
        assertEquals(Lens.Named(named), q.lens)
        assertEquals(named, ReadShape.of(q.filters.single().search()).observer)
        assertFailsWith<AgentQuery.Refused> { compile("coffee observer:${NPub.create(named).dropLast(1)}q") }
    }

    @Test
    fun `the URL's npub ranks a query that names nobody`() {
        val viaPath = compile("coffee", pathObserver = path)
        assertEquals(Lens.Path(path), viaPath.lens)
        assertEquals(path, ReadShape.of(viaPath.filters.single().search()).observer)
    }

    @Test
    fun `a query that names no lens on a URL that names nobody is refused with the three ways to name one`() {
        for (query in listOf("coffee", "", "#bitcoin kind:1", "sort:recent")) {
            val refused = assertFailsWith<AgentQuery.Refused>(query) { compile(query, pathObserver = null) }
            assertContains(refused.message!!, "no default")
            assertContains(refused.message!!, "https://search.example/mcp/<npub>")
            assertContains(refused.message!!, "https://mcp.example")
            assertContains(refused.message!!, "observer:<npub>")
            assertContains(refused.message!!, "include:spam")
        }
        assertEquals(Lens.Named(named), compile("coffee observer:$named", pathObserver = null).lens)
        assertEquals(Lens.Unranked, compile("coffee include:spam", pathObserver = null).lens)
    }

    @Test
    fun `include spam with no observer reads unranked and no observer is added`() {
        val q = compile("coffee include:spam", pathObserver = path)
        assertEquals(Lens.Unranked, q.lens)
        val shape = ReadShape.of(q.filters.single().search())
        assertNull(shape.observer)
        assertTrue(shape.includeSpam)
    }

    @Test
    fun `an added observer survives an unclosed quote in the words`() {
        val q = compile("\"never closed", pathObserver = path)
        assertEquals(path, ReadShape.of(q.filters.single().search()).observer)
    }

    @Test
    fun `every filter of a union carries the lens`() {
        val q = compile("#bitcoin", pathObserver = path)
        assertTrue(q.filters.size > 1)
        assertTrue(q.filters.all { ReadShape.of(it.search()).observer == path }, "an unlensed filter of the union would be refused")
    }

    @Test
    fun `kind tokens narrow the kinds argument and leave the words`() {
        val q = compile("kind:30023 kind:1 long reads", kinds = listOf(1, 7))
        assertEquals(listOf(1), q.kinds)
        assertEquals(listOf("long", "reads"), q.words)
        assertEquals(JsonArray(listOf(kotlinx.serialization.json.JsonPrimitive(1))), q.filters.single()["kinds"])
        assertEquals(listOf(30023), compile("kind:30023 reads").kinds)
        assertFailsWith<AgentQuery.Empty> { compile("kind:30023", kinds = listOf(1)) }
        assertFailsWith<AgentQuery.Refused> { compile("kind:70000") }
    }

    @Test
    fun `a kind or an observer inside quotes is part of the phrase, as the store reads it`() {
        val phrase = compile("\"magic of kind:1 cards\" lora")
        assertNull(phrase.kinds, "nothing was lifted")
        assertContains(phrase.filters.single().search()!!, "\"magic of kind:1 cards\"")
        assertNull(compile("lora \"unclosed kind:1").kinds, "an unclosed quote runs to the end")
        assertEquals(listOf(7), compile("\"kind:1\" kind:7").kinds, "outside the quotes it is still lifted")
        val npub = NPub.create(named)
        val quoted = compile("\"observer:$npub\" coffee")
        assertEquals(Lens.Path(path), quoted.lens, "a quoted observer names nobody")
        assertContains(quoted.filters.single().search()!!, npub, message = "and stays the phrase typed")
    }

    @Test
    fun `since and until arguments bound every filter in UTC and a bad day is refused`() {
        val q = compile("#nostr", since = "2026-01-01", until = "2026-01-31")
        assertTrue(q.filters.all { it["since"]?.jsonPrimitive?.content == "1767225600" && it["until"]?.jsonPrimitive?.content == "1769903999" })
        assertFailsWith<AgentQuery.Refused> { compile("x", since = "2026-02-31") }
        assertFailsWith<AgentQuery.Refused> { compile("x", until = "yesterday") }
    }

    @Test
    fun `a limit above the relay's most is cut to it and the answer says so`() {
        val q = compile("coffee", limit = 9_000)
        assertEquals(5_000, q.limit)
        assertEquals(
            5_000,
            q.filters
                .single()["limit"]!!
                .jsonPrimitive.int,
        )
        assertContains(q.notes.single(), "5000")
        assertTrue(compile("coffee", limit = 20).notes.isEmpty())
        assertEquals(500, compile("coffee").limit, "no limit is the relay's default page")
    }

    @Test
    fun `a count asks every filter whole`() {
        assertTrue(compile("#bitcoin").countFilters.none { "limit" in it })
    }

    @Test
    fun `ranking tokens are not words and words are`() {
        assertTrue(compile("sort:rank filter:rank:gte:10 include:spam observer:$named").words.isEmpty())
        assertEquals(listOf("coffee"), compile("from:${NPub.create(path)} coffee sort:recent").words)
        assertTrue(compile("coffee").byRelevance)
        assertTrue(!compile("").byRelevance, "a termless read is recency, not relevance")
    }

    @Test
    fun `sort recent is chronological, so it is never a deep ranked read, and the last sort outside quotes is the one`() {
        assertTrue(!compile("bitcoin sort:recent include:spam", limit = 2_000).deep)
        assertTrue(!compile("include:spam sort:recent", limit = 2_000).deep)
        assertTrue(compile("bitcoin sort:recent sort:rank", limit = 2_000).deep, "the last sort: wins")
        assertTrue(!compile("bitcoin sort:rank sort:recent", limit = 2_000).deep)
        assertTrue(compile("bitcoin \"sort:recent\"", limit = 2_000).deep, "a quoted sort: is a phrase")
        assertTrue(compile("bitcoin", limit = 2_000).deep)
        assertTrue(compile("include:spam sort:recent").pageable, "termless and chronological")
        assertTrue(compile("include:spam -spam sort:recent").pageable, "an exclusion alone is no text")
        assertTrue(!compile("bitcoin sort:recent").pageable, "words expand on every page")
        assertTrue(!compile("include:spam sort:rank").pageable, "a reputation order no cursor resumes")
    }

    @Test
    fun `a query past its length cap is refused`() {
        assertFailsWith<AgentQuery.Refused> { compile("x".repeat(AgentQuery.MAX_QUERY_CHARS + 1)) }
    }

    @Test
    fun `a prefix that cannot be read is refused with how to write it, and a quoted one is a phrase`() {
        val npub = NPub.create(named)
        val fixes =
            mapOf(
                "from:jack bitcoin" to "people_find",
                "FROM:jack" to "people_find",
                "author:jack" to "from:npub1",
                "from:${npub.dropLast(1)}q" to "names nobody",
                "to:jack" to "people_find",
                "to:$named" to npub,
                "-from:$npub" to "from:",
                "bitcoin kind:1,30023" to "kind:1 kind:30023",
                "kinds:1" to "kind:1",
                "since:yesterday" to "YYYY-MM-DD",
                "observer:jack coffee" to "64-character hex",
                "sort:newest coffee" to "recent",
                "filter:rank:5 coffee" to "filter:rank:gte:N",
                "include:all coffee" to "include:spam",
                "id:$named" to "events_get",
                "nostr:${NNote.create(named)}" to "events_get",
                NNote.create(named) to "events_get",
            )
        for ((query, fix) in fixes) assertContains(assertFailsWith<AgentQuery.Refused>(query) { compile(query) }.message!!, fix, message = query)
        for (fine in listOf("\"from:jack\" bitcoin", "sort:rank:asc x", "sort:links x", "sort:links:2 x", "filter:rank:gte:5 x", "language:pt x", "to:$npub", "observer:$named x", "meet at 12:30", "photo by: jack")) {
            assertTrue(compile(fine).notes.isEmpty(), "$fine: ${compile(fine).notes}")
        }
    }

    @Test
    fun `a prefix that meant no filter is searched on without it and the answer names it`() {
        val q = compile("bitcoin flavor:sweet")
        assertContains(q.notes.single(), "flavor:sweet")
        assertContains(q.notes.single(), "in quotes")
        assertContains(compile(named).notes.single(), "events_get", message = "a bare id is only a word here")
    }

    @Test
    fun `a person given as hex or as an nprofile is the npub from and to read`() {
        val nprofile = NProfile.create(named, emptyList())
        for (query in listOf("from:$named", "from:$nprofile")) assertEquals(JsonArray(listOf(JsonPrimitive(named))), compile(query).filters.single()["authors"], query)
        assertEquals(JsonArray(listOf(JsonPrimitive(named))), compile("to:$nprofile").filters.single()["#p"])
    }

    @Test
    fun `a bound takes a time of day, in the query or as an argument, and the narrower bound wins`() {
        fun AgentQuery.bounds() = filters.map { f -> listOf("since", "until").map { f[it]?.jsonPrimitive?.content?.toLong() } }.distinct().single()
        val ten = 1_767_261_600L // 2026-01-01T10:00:00Z
        assertEquals(listOf(ten, ten + 60), compile("#nostr", since = "2026-01-01T10:00Z", until = "2026-01-01T10:01:00Z").bounds())
        assertEquals(listOf(ten, null), compile("since:2026-01-01T12:00+02:00 #nostr").bounds())
        assertEquals(listOf(ten, null), compile("since:2026-01-01T10:00 x").bounds(), "no offset is UTC")
        assertTrue(compile("since:2026-01-01T10:00Z").words.isEmpty(), "and it is no word")
        assertEquals(listOf(ten, null), compile("since:2026-01-01T10:00Z", since = "2026-01-01").bounds())
        assertEquals(listOf(ten, null), compile("since:2026-01-01", since = "2026-01-01T10:00Z").bounds())
        assertEquals(listOf(null, ten), compile("until:2026-01-01", until = "2026-01-01T10:00Z").bounds())
        for (bad in listOf("2026-01-01T25:00Z", "2026-02-31T10:00Z", "2026-01-01 10:00")) assertContains(assertFailsWith<AgentQuery.Refused>(bad) { compile("x", since = bad) }.message!!, "YYYY-MM-DDThh:mmZ")
        assertContains(compile("\"since:2026-01-01T10:00Z\"").filters.single().search()!!, "since:2026-01-01T10:00Z", message = "quoted, it is a phrase")
    }

    @Test
    fun `a prefix cannot be excluded and is refused rather than asked for`() {
        for (query in listOf("kind:7 -kind:1", "x -from:${NPub.create(named)}", "x -label:spam")) {
            assertContains(assertFailsWith<AgentQuery.Refused>(query) { compile(query) }.message!!, "excludes nothing", message = query)
        }
        assertEquals(listOf("bitcoin", "Bitcoin", "BITCOIN"), (compile("#bitcoin -#nostr").filters.first()["#t"] as JsonArray).map { it.jsonPrimitive.content })
        assertTrue(compile("bitcoin -nostr -\"to the moon\"").notes.isEmpty())
        assertTrue(compile("\"a -#tag\"").notes.isEmpty(), "quoted, it is a phrase")
    }

    @Test
    fun `a word that only starts like a pointer is a word`() {
        for (query in listOf("samsung note10 review", "note12 pro")) assertEquals(query.split(" "), compile(query).words)
        for (person in listOf(NPub.create(named), "nostr:${NPub.create(named)}")) {
            assertContains(assertFailsWith<AgentQuery.Refused> { compile(person) }.message!!, "from:<npub>")
        }
    }

    @Test
    fun `a ranking token is read in any case, and a person with the nostr scheme`() {
        assertEquals(Lens.Unranked, compile("INCLUDE:SPAM lora").lens)
        assertFalse(compile("Sort:Recent lora").byRelevance)
        assertEquals(named, compile("observer:${named.uppercase()} lora").lens.observer)
        assertEquals(compile("from:${NPub.create(named)}").filters, compile("from:nostr:${NPub.create(named)}").filters)
    }

    @Test
    fun `bounds that cross are refused, since nothing can match them`() {
        for (query in listOf("since:2026-05-01 until:2026-01-01 x", "since:2026-05-01T10:01Z until:2026-05-01T10:00Z x")) {
            assertContains(assertFailsWith<AgentQuery.Refused>(query) { compile(query) }.message!!, "since is after until")
        }
        compile("since:2026-05-01 until:2026-05-01 x")
    }
}
