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
package com.nosfabrica.vespa.relay.util

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import kotlin.test.Test
import kotlin.test.assertEquals

/** The counted size against the JSON itself, over every character class the count treats apart. */
class EventJsonBytesTest {
    private val texts = listOf("", "plain", "q\"b\\n\nr\rt\tb\bf\u000C", "\u0001\u001f", "é ß", "日本語 €", "😀🧑‍🚀", "a/b\u007f")

    @Test
    fun `the count is the JSON's own size`() {
        for (content in texts) {
            for (tags in listOf(emptyArray(), arrayOf(emptyArray()), arrayOf(arrayOf("e", content), arrayOf("p", "x", content)))) {
                val event = Event("a".repeat(64), "b".repeat(64), 1_700_000_000, 30_023, tags, content, "c".repeat(128))
                val json = StringBuilder()
                val tagsJson =
                    tags.joinToString(",", "[", "]") { tag ->
                        tag.joinToString(",", "[", "]") {
                            kotlinx.serialization.json
                                .JsonPrimitive(it)
                                .toString()
                        }
                    }
                val raw = RawEvent(event.id, event.pubKey, event.createdAt, event.kind, tagsJson, event.content, event.sig)
                raw.appendJsonObjectTo(json)
                val size =
                    json
                        .toString()
                        .toByteArray()
                        .size
                        .toLong()
                assertEquals(size, raw.jsonBytes(), "raw: $json")
                assertEquals(size, event.jsonBytes(), "event: $json")
            }
        }
    }
}
