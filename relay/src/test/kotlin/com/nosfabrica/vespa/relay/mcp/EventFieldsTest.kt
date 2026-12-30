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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What a row says of each kind's tags. */
class EventFieldsTest {
    private val alice = NostrSignerSync()
    private val place = "39999:${"c".repeat(64)}:cafe"
    private val listAt = "39998:${"d".repeat(64)}:writers"

    private fun event(
        kind: Int,
        vararg tags: List<String>,
    ) = alice.sign<Event>(1_764_000_000L, kind, tags.map { it.toTypedArray() }.toTypedArray(), "")

    private fun fields(
        event: Event,
        headers: Map<String, ListHeader> = emptyMap(),
    ): RowFields = assertNotNull(EventFields.of(event, headers))

    private fun shown(
        kind: Int,
        vararg tags: List<String>,
    ): String = fields(event(kind, *tags)).values.toString()

    private fun key(n: Int) = n.toString(16).padStart(64, '0')

    private fun JsonObject.texts(key: String) = this[key]!!.jsonArray.map { it.jsonPrimitive.content }

    @Test
    fun `a Trusted List shows its title, its observer and its members by the tag its kind keeps them in`() {
        val observer = NPub.create(key(9))
        assertEquals(
            """{"title":"Writers","observer":"$observer","members":["${NPub.create(key(1))}","${NPub.create(key(2))}"]}""",
            shown(30392, listOf("d", "x"), listOf("title", "Writers"), listOf("observer", key(9)), listOf("p", key(1)), listOf("p", key(2), "", "80"), listOf("p", key(1))),
        )
        assertEquals("""{"members":["${key(3)}"]}""", shown(30393, listOf("d", "x"), listOf("e", key(3)), listOf("p", key(1)), listOf("a", place)))
        assertEquals("""{"members":["$place"]}""", shown(30394, listOf("d", "x"), listOf("a", place), listOf("p", key(1))))
        assertEquals("""{"members":["isbn:9780765382030"]}""", shown(30395, listOf("d", "x"), listOf("i", "isbn:9780765382030")))
    }

    @Test
    fun `a Trusted List past a hundred members shows the first hundred and says how many there are`() {
        val people = fields(event(30392, listOf("d", "x"), listOf("title", "T".repeat(300)), listOf("observer", key(900)), *(1..250).map { listOf("p", key(it)) }.toTypedArray()))
        assertEquals((1..100).map { NPub.create(key(it)) }, people.values.texts("members"))
        assertEquals("250", people.values["members_total"].toString())
        assertTrue(people.cut)
        val hundred = fields(event(30392, listOf("d", "x"), *(1..100).map { listOf("p", key(it)) }.toTypedArray()))
        assertNull(hundred.values["members_total"])
        assertFalse(hundred.cut)
    }

    @Test
    fun `a review shows what it is of, from its a tag or else its d, with and without the mark in front`() {
        assertEquals("""{"rates":"$place","mark":"book","stars":5}""", shown(34259, listOf("d", "book:$place"), listOf("a", place), listOf("m", "book"), listOf("rating", "1.000"), listOf("s", "5")))
        assertEquals("""{"rates":"$place","mark":"book"}""", shown(34259, listOf("d", "book:$place"), listOf("m", "book")))
        assertEquals("""{"rates":"$place"}""", shown(34259, listOf("d", place)))
        assertEquals("""{"mark":"comic","stars":4.5}""", shown(34259, listOf("d", "comic:https://a.example/1"), listOf("m", "comic"), listOf("rating", "0.9")))
    }

    @Test
    fun `stars are the s tag, else the rating read as a fraction up to 1 and as stars up to 5`() {
        fun stars(vararg tags: List<String>) = fields(event(34259, listOf("d", "x"), *tags)).values["stars"]?.toString()
        assertEquals("4", stars(listOf("s", "4"), listOf("rating", "0.2")))
        assertEquals("3", stars(listOf("s", "9"), listOf("rating", "0.6")), "an s outside 1 to 5 is not the stars")
        assertEquals("5", stars(listOf("rating", "1")))
        assertEquals("1.5", stars(listOf("rating", "1.5")))
        assertEquals("3.33", stars(listOf("rating", "0.6667")))
        assertEquals("4", stars(listOf("rating", "0.2", "service"), listOf("rating", "0.8")), "the overall rating, wherever it stands")
        assertEquals("1", stars(listOf("rating", "0.2", "service"), listOf("rating", "0.8", "food")), "the first, when all name an aspect")
        for (none in listOf("0", "8", "-1", "good", "")) assertNull(stars(listOf("rating", none)), "rating $none")
        assertNull(stars())
    }

    @Test
    fun `a calendar event shows when and where, and an RSVP to what and how`() {
        assertEquals(
            """{"title":"Meetup","start":"2026-12-30","end":"2026-12-31","location":"Lisbon"}""",
            shown(31922, listOf("d", "x"), listOf("title", "Meetup"), listOf("start", "2026-12-30"), listOf("end", "2026-12-31"), listOf("location", "Lisbon")),
        )
        assertEquals(
            """{"title":"Call","start":"2025-11-24T16:00:00Z","end":"2025-11-24T17:00:00Z","start_tzid":"Europe/London"}""",
            shown(31923, listOf("d", "x"), listOf("title", "Call"), listOf("start", "1764000000"), listOf("end", "1764003600"), listOf("start_tzid", "Europe/London"), listOf("location", "")),
        )
        val at = "31923:${key(1)}:call"
        assertEquals("""{"event":"$at","status":"accepted"}""", shown(31925, listOf("d", "x"), listOf("a", at), listOf("status", "accepted")))
    }

    @Test
    fun `a list item shows the tags its header names and what the header calls the list`() {
        val header =
            event(39998, listOf("d", "writers"), listOf("names", "Writer", "Writers"), listOf("required", "name"), listOf("recommended", "p"), listOf("optional", "t"), listOf("allowed", "beat"), listOf("disallowed", "spam"))
        val headers = mapOf(listAt to ListHeader.of(header))
        for (kind in listOf(39999, 9999)) {
            val item = event(kind, listOf("d", "x"), listOf("z", listAt), listOf("name", "Ann"), listOf("p", key(1)), listOf("t", "a"), listOf("t", "b"), listOf("spam", "no"), listOf("other", "no"))
            assertEquals("""{"list":"Writers","name":"Ann","p":"${NPub.create(key(1))}","t":["a","b"]}""", fields(item, headers).values.toString())
        }
    }

    @Test
    fun `a list item with no header held here, or one that names no tags, shows every tag that says something of it`() {
        val item = event(39999, listOf("d", "x"), listOf("z", listAt), listOf("client", "c"), listOf("alt", "a"), listOf("t", "a"), listOf("name", "Ann"), listOf("beat", "news"), listOf("empty", ""), listOf("bare"))
        assertEquals("""{"name":"Ann","beat":"news"}""", fields(item).values.toString())
        val silent = ListHeader.of(event(39998, listOf("d", "writers"), listOf("names", "Writer", "Writers")))
        assertEquals("""{"list":"Writers","name":"Ann","beat":"news"}""", fields(item, mapOf(listAt to silent)).values.toString())
    }

    @Test
    fun `a value is cut, a field has twenty of them, and an address goes whole or not at all`() {
        val long = fields(event(39999, listOf("d", "x"), listOf("about", "x".repeat(500)), *(1..30).map { listOf("n", "$it") }.toTypedArray()))
        assertEquals(
            200,
            long.values["about"]!!
                .jsonPrimitive.content.length,
        )
        assertEquals((1..20).map { "$it" }, long.values.texts("n"))
        assertTrue(long.cut)
        val at = "39999:${key(1)}:"
        val addresses = fields(event(39999, listOf("d", "x"), listOf("near", at + "y".repeat(200)), listOf("far", at + "y".repeat(2_000))))
        assertEquals(at + "y".repeat(200), addresses.values["near"]!!.jsonPrimitive.content)
        assertNull(addresses.values["far"], "an address cut would be another event's")
        assertTrue(addresses.cut)
    }

    @Test
    fun `one event's fields keep to a row's room whatever its tags`() {
        val hostile = "\u0001\"".repeat(100)
        val events =
            listOf(
                event(39999, listOf("d", "x"), *(1..2_000).map { listOf("tag$it", hostile + it) }.toTypedArray()),
                event(39999, listOf("d", "x"), *(1..2_000).map { listOf("tag\u0001$it", "v") }.toTypedArray()),
                event(30395, listOf("d", "x"), *(1..2_000).map { listOf("i", hostile + it) }.toTypedArray()),
                event(30394, listOf("d", "x"), *(1..2_000).map { listOf("a", "30023:${key(it)}:" + "y".repeat(400)) }.toTypedArray()),
            )
        for (event in events) {
            for (room in listOf(EventFields.ROW_CHARS, 750)) {
                val fields = assertNotNull(EventFields.of(event, room = room))
                assertTrue(fields.values.toString().length <= room + 30, "kind ${event.kind}: ${fields.values.toString().length} characters in $room")
                assertTrue(fields.cut)
                if (room == EventFields.ROW_CHARS) assertTrue(fields.values.isNotEmpty(), "what fits is shown")
            }
        }
    }

    @Test
    fun `a tag that repeats leaves room for the header's tags after it`() {
        val headers = mapOf(listAt to ListHeader.of(event(39998, listOf("d", "writers"), listOf("names", "Writer", "Writers"), listOf("required", "name"))))
        val item = event(39999, listOf("d", "x"), listOf("z", listAt), *(1..500).map { listOf("p", key(it)) }.toTypedArray(), listOf("name", "Ann"))
        val fields = fields(item, headers)
        assertEquals("""{"list":"Writers","name":"Ann"}""", fields.values.toString())
        assertFalse(fields.cut, "the tag cut short is none of the fields")
    }

    @Test
    fun `fields are called cut only for a tag that would be one of them`() {
        val far = "39999:${key(1)}:" + "y".repeat(2_000)
        assertFalse(fields(event(39999, listOf("d", "x"), listOf("z", far), listOf("alt", far), listOf("name", "Ann"))).cut)
        assertTrue(fields(event(39999, listOf("d", "x"), listOf("near", far), listOf("name", "Ann"))).cut)
        assertTrue(fields(event(39999, listOf("d", "x"), listOf("n".repeat(101), "v"), listOf("name", "Ann"))).cut)
    }

    @Test
    fun `a tag given more than once is an array even where one value fits`() {
        val item = event(39999, listOf("d", "x"), listOf("n", "a".repeat(150)), listOf("n", "b".repeat(150)))
        val fields = assertNotNull(EventFields.of(item, room = 200))
        assertEquals(listOf("a".repeat(150)), fields.values.texts("n"))
        assertTrue(fields.cut)
    }

    @Test
    fun `an item asks only for headers a REQ can name`() {
        val id = key(5)
        val item = event(39999, listOf("d", "x"), listOf("z", listAt), listOf("z", id), listOf("z", "dogs"), listOf("z", "39998:NOTHEX:x"), listOf("z", "0:${key(1)}:"), listOf("z", "39998:${key(1)}:" + "y".repeat(600)))
        assertEquals(listOf(listAt, id), assertNotNull(ListItem.of(item)).parents)
    }

    @Test
    fun `a kind that keeps nothing in tags has no fields, nor has a row`() {
        val note = event(1, listOf("title", "x"))
        assertNull(EventFields.of(note))
        val row = EventRows.row(note, "", emptyMap(), full = false, fields = EventFields.of(note))
        assertFalse("fields" in row || "fields_cut" in row)
        val bare = event(31925, listOf("d", "x"))
        assertFalse("fields" in EventRows.row(bare, "", emptyMap(), full = false, fields = EventFields.of(bare)), "no value, no fields")
    }
}
