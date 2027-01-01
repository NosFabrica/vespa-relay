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

/** The UTF-8 size of this event's compact JSON, counted without building it. */
fun Event.jsonBytes(): Long {
    var tagBytes = 2L + (tags.size - 1).coerceAtLeast(0)
    for (tag in tags) {
        tagBytes += 2 + (tag.size - 1).coerceAtLeast(0)
        for (value in tag) tagBytes += 2 + escapedBytes(value)
    }
    return envelope(createdAt, kind) + id.length + pubKey.length + sig.length + tagBytes + escapedBytes(content)
}

/** [Event.jsonBytes] for a stored row, whose tags are JSON already. */
fun RawEvent.jsonBytes(): Long = envelope(createdAt, kind) + id.length + pubKey.length + sig.length + utf8Bytes(jsonTags) + escapedBytes(content)

private const val KEYS = """{"id":"","pubkey":"","created_at":,"kind":,"tags":,"content":"","sig":""}"""

private fun envelope(
    createdAt: Long,
    kind: Int,
): Long = KEYS.length.toLong() + createdAt.toString().length + kind.toString().length

private fun utf8Bytes(text: String): Long {
    var bytes = text.length.toLong()
    for (c in text) bytes += wideBytes(c)
    return bytes
}

private fun escapedBytes(text: String): Long {
    var bytes = text.length.toLong()
    for (c in text) {
        bytes +=
            when {
                c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t' || c == '\b' || c == '\u000C' -> 1

                // \u00XX
                c < ' ' -> 5

                else -> wideBytes(c)
            }
    }
    return bytes
}

/** What UTF-8 spends on [c] past one byte; a surrogate pair is four bytes, two to each half. */
private fun wideBytes(c: Char): Int =
    when {
        c < '\u0080' -> 0
        c < '\u0800' || c.isSurrogate() -> 1
        else -> 2
    }
