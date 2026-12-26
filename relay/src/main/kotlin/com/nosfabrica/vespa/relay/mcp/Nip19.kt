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

import com.vitorpamplona.quartz.nip19Bech32.bech32.Bech32
import com.vitorpamplona.quartz.utils.Hex

/** The people and events a string names, decoded strictly: a bad checksum, a wrong length or a cut entry names nothing. */
internal object Nip19 {
    /** What a note, nevent or naddr points at, as the tag that cites it: `e` and an id, or `a` and a `kind:pubkey:d`; null for anything else. */
    fun pointer(raw: String): Pair<String, String>? {
        val (hrp, bytes) = bech32(raw.lowercase()) ?: return null
        return when (hrp) {
            "note" -> {
                bytes.takeIf { it.size == 32 }?.let { "e" to Hex.encode(it) }
            }

            "nevent" -> {
                tlv(bytes)
                    ?.firstOrNull { it.first == 0 }
                    ?.second
                    ?.takeIf { it.size == 32 }
                    ?.let { "e" to Hex.encode(it) }
            }

            "naddr" -> {
                val entries = tlv(bytes) ?: return null
                val author = entries.firstOrNull { it.first == 2 }?.second?.takeIf { it.size == 32 } ?: return null
                val kind = entries.firstOrNull { it.first == 3 }?.second?.takeIf { it.size == 4 } ?: return null
                val d = entries.firstOrNull { it.first == 0 }?.second ?: ByteArray(0)
                "a" to "${kind.uint32()}:${Hex.encode(author)}:${d.decodeToString()}"
            }

            else -> {
                null
            }
        }
    }

    /** An npub's key as hex, or null when its checksum or length is wrong. */
    fun npubHex(raw: String): String? = bech32(raw.lowercase())?.takeIf { (hrp, bytes) -> hrp == "npub" && bytes.size == 32 }?.second?.let(Hex::encode)

    /** A person given as an npub or as a hex key, as hex; null when it is neither. */
    fun observerHex(raw: String): String? = raw.lowercase().takeIf(Hex::isHexKey) ?: npubHex(raw)

    /** An nprofile's key as hex, or null when it does not decode to one. */
    fun nprofileHex(raw: String): String? {
        val (hrp, bytes) = bech32(raw.lowercase()) ?: return null
        if (hrp != "nprofile") return null
        return tlv(bytes)
            ?.firstOrNull { it.first == 0 }
            ?.second
            ?.takeIf { it.size == 32 }
            ?.let(Hex::encode)
    }

    /** A checksummed bech32 string's prefix and bytes; null for anything malformed. */
    private fun bech32(text: String): Pair<String, ByteArray>? {
        val decoded = runCatching { Bech32.decodeBytes(text, false) }.getOrNull() ?: return null
        if (decoded.third != Bech32.Encoding.Bech32) return null
        return decoded.first to decoded.second
    }

    /** Type-length-value entries, or null when an entry runs past the end. */
    private fun tlv(bytes: ByteArray): List<Pair<Int, ByteArray>>? {
        val out = mutableListOf<Pair<Int, ByteArray>>()
        var i = 0
        while (i < bytes.size) {
            if (i + 1 >= bytes.size) return null
            val type = bytes[i].toInt() and 0xff
            val length = bytes[i + 1].toInt() and 0xff
            if (i + 2 + length > bytes.size) return null
            out += type to bytes.copyOfRange(i + 2, i + 2 + length)
            i += 2 + length
        }
        return out
    }

    private fun ByteArray.uint32(): Long = fold(0L) { acc, b -> (acc shl 8) or (b.toLong() and 0xff) }
}
