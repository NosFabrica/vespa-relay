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
package com.nosfabrica.vespa.relay.server

import io.netty.buffer.ByteBuf

/**
 * Reads, a byte at a time, the event id quartz's `eventIdOfFrame` would read off the whole message:
 * the top-level `"id"` of the event in an `["EVENT",{…}]` or `["AUTH",{…}]`, wherever it comes, and
 * keeps the first [headBytes] bytes for the rest of quartz's refusal (a sub id, or a NOTICE).
 * Remove when quartz refuses an oversized frame from a stream (RelaySession takes only a String).
 */
internal class FrameIdScanner(
    headBytes: Int,
) {
    private val head = ByteArray(headBytes)
    private var headLength = 0
    private var state = PRE_ARRAY
    private var label = ""
    private var labelAt = 0
    private var depth = 0
    private var expectKey = false
    private var escaped = false
    private var keyLength = 0
    private var keyIsId = false
    private val id = StringBuilder(64)
    private var found: String? = null

    private val wantsBytes get() = state != DONE || headLength < head.size

    /** Bytes copied out of the buffer and unmasked in bulk, then read from an array. */
    private val scratch = ByteArray(SCRATCH_BYTES)
    private val maskBytes = IntArray(4)

    /** [length] bytes of [buf] from [index], unmasked with [mask] from payload byte [offset] mod 4. */
    fun feed(
        buf: ByteBuf,
        index: Int,
        length: Int,
        mask: Int,
        offset: Int,
    ) {
        for (j in 0..3) maskBytes[j] = (mask ushr (24 - 8 * j)) and 0xFF
        var k = 0
        while (k < length && wantsBytes) {
            val n = minOf(scratch.size, length - k)
            buf.getBytes(index + k, scratch, 0, n)
            if (mask != 0) {
                val at = offset + k
                for (i in 0 until n) scratch[i] = (scratch[i].toInt() xor maskBytes[(at + i) and 3]).toByte()
            }
            consume(n)
            k += n
        }
    }

    /** [length] bytes of [bytes] from [from], already plain. */
    fun feed(
        bytes: ByteArray,
        from: Int,
        length: Int,
    ) {
        var k = 0
        while (k < length && wantsBytes) {
            val n = minOf(scratch.size, length - k)
            System.arraycopy(bytes, from + k, scratch, 0, n)
            consume(n)
            k += n
        }
    }

    private fun consume(n: Int) {
        if (headLength < head.size) {
            val c = minOf(n, head.size - headLength)
            System.arraycopy(scratch, 0, head, headLength, c)
            headLength += c
        }
        var i = 0
        while (i < n && state != DONE) {
            // Inside a string only a quote or a backslash means anything: skip to the next one.
            if (state == STRING && !escaped) {
                while (i < n && scratch[i] != QUOTE && scratch[i] != BACKSLASH) i++
                if (i == n) return
            }
            step(scratch[i].toInt() and 0xFF)
            i++
        }
    }

    /** What quartz is handed: the id found, in the frame's own label, else the message's first bytes. */
    fun head(): String = found?.let { """["$label",{"id":"$it"}]""" } ?: String(head, 0, headLength, Charsets.UTF_8)

    private fun step(b: Int) {
        val space = b == ' '.code || b == '\n'.code || b == '\r'.code || b == '\t'.code
        when (state) {
            PRE_ARRAY -> {
                if (!space) {
                    if (b == '['.code) {
                        state = PRE_LABEL
                    } else {
                        done(null)
                    }
                }
            }

            PRE_LABEL -> {
                if (!space) {
                    if (b == '"'.code) {
                        state = LABEL
                    } else {
                        done(null)
                    }
                }
            }

            LABEL -> {
                stepLabel(b)
            }

            POST_LABEL -> {
                if (!space) {
                    if (b == ','.code) {
                        state = PRE_OBJECT
                    } else {
                        done(null)
                    }
                }
            }

            PRE_OBJECT -> {
                if (!space) {
                    if (b == '{'.code) {
                        state = MEMBERS
                        depth = 1
                        expectKey = true
                    } else {
                        done(null)
                    }
                }
            }

            MEMBERS -> {
                stepMember(b)
            }

            STRING -> {
                when {
                    escaped -> {
                        escaped = false
                    }

                    b == '\\'.code -> {
                        escaped = true
                    }

                    b == '"'.code -> {
                        expectKey = false
                        state = MEMBERS
                    }
                }
            }

            KEY -> {
                stepKey(b)
            }

            ID_COLON -> {
                if (!space) {
                    if (b == ':'.code) {
                        state = ID_QUOTE
                    } else {
                        done(null)
                    }
                }
            }

            ID_QUOTE -> {
                if (!space) {
                    if (b == '"'.code) {
                        state = ID_VALUE
                    } else {
                        done(null)
                    }
                }
            }

            ID_VALUE -> {
                stepId(b)
            }
        }
    }

    /** `"EVENT"` or `"AUTH"`, matched exactly, closing quote included. */
    private fun stepLabel(b: Int) {
        if (labelAt == 0) {
            label =
                when (b) {
                    'E'.code -> "EVENT"
                    'A'.code -> "AUTH"
                    else -> return done(null)
                }
        }
        val expected = if (labelAt < label.length) label[labelAt].code else '"'.code
        if (b != expected) return done(null)
        labelAt++
        if (labelAt > label.length) state = POST_LABEL
    }

    private fun stepMember(b: Int) {
        when (b) {
            '"'.code -> {
                if (depth == 1 && expectKey) {
                    state = KEY
                    keyLength = 0
                    keyIsId = true
                } else {
                    state = STRING
                }
                escaped = false
            }

            '{'.code, '['.code -> {
                depth++
            }

            '}'.code, ']'.code -> {
                depth--
                if (depth == 0) done(null)
            }

            ','.code -> {
                if (depth == 1) expectKey = true
            }

            ':'.code -> {
                if (depth == 1) expectKey = false
            }
        }
    }

    /** A key at the event's top level: only the raw two characters `id` name the id, as in quartz. */
    private fun stepKey(b: Int) {
        when {
            escaped -> {
                escaped = false
                keyLength++
            }

            b == '\\'.code -> {
                escaped = true
                keyIsId = false
                keyLength++
            }

            b == '"'.code -> {
                if (keyIsId && keyLength == 2) {
                    state = ID_COLON
                } else {
                    expectKey = false
                    state = MEMBERS
                }
            }

            else -> {
                keyIsId = keyIsId && ((keyLength == 0 && b == 'i'.code) || (keyLength == 1 && b == 'd'.code))
                keyLength++
            }
        }
    }

    /** The id's raw characters: 64 of lowercase hex, or no id at all. */
    private fun stepId(b: Int) {
        when {
            escaped -> {
                escaped = false
                id.append(b.toChar())
            }

            b == '\\'.code -> {
                escaped = true
                id.append(b.toChar())
            }

            b == '"'.code -> {
                return done(id.toString().takeIf { v -> v.length == 64 && v.all { it in '0'..'9' || it in 'a'..'f' } })
            }

            else -> {
                id.append(b.toChar())
            }
        }
        if (id.length > 64) done(null)
    }

    private fun done(value: String?) {
        found = value
        state = DONE
    }

    private companion object {
        const val PRE_ARRAY = 0
        const val PRE_LABEL = 1
        const val LABEL = 2
        const val POST_LABEL = 3
        const val PRE_OBJECT = 4
        const val MEMBERS = 5
        const val STRING = 6
        const val KEY = 7
        const val ID_COLON = 8
        const val ID_QUOTE = 9
        const val ID_VALUE = 10
        const val DONE = 11
        const val SCRATCH_BYTES = 8_192
        const val QUOTE = '"'.code.toByte()
        const val BACKSLASH = '\\'.code.toByte()
    }
}
