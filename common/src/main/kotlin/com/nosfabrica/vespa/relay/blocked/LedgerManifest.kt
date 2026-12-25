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
package com.nosfabrica.vespa.relay.blocked

import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.io.IOException
import java.nio.ByteBuffer

/** One author the relay blocks: the id of that ban, and how many bytes of ids it holds. */
class BlockedAuthor(
    val author: HexKey,
    val ban: String,
    val bytes: Long,
)

/** Every author the relay blocks, and the id of the ledger that says so. */
class LedgerManifest(
    val ledger: String,
    val authors: List<BlockedAuthor>,
) {
    fun toJson(): String =
        buildJsonObject {
            put("ledger", ledger)
            putJsonArray("blocked") {
                for (a in authors) {
                    add(
                        buildJsonObject {
                            put("author", a.author)
                            put("ban", a.ban)
                            put("bytes", a.bytes)
                        },
                    )
                }
            }
        }.toString()

    companion object {
        internal const val ID_BYTES = 16

        /** Checked wherever one is read: a ban's id becomes part of a file name. */
        internal fun isId(id: String): Boolean = id.length == ID_BYTES * 2 && id.all { it in '0'..'9' || it in 'a'..'f' }

        /** Throws [IOException] on anything but a whole manifest: a part of one would unblock the rest. */
        fun parse(json: String): LedgerManifest =
            try {
                val document = Json.parseToJsonElement(json).jsonObject
                LedgerManifest(
                    document
                        .getValue("ledger")
                        .jsonPrimitive.content
                        .also { require(isId(it)) },
                    document.getValue("blocked").jsonArray.map { entry ->
                        val a = entry.jsonObject
                        BlockedAuthor(
                            a
                                .getValue("author")
                                .jsonPrimitive.content
                                .also { require(Hex.isHex64(it)) },
                            a
                                .getValue("ban")
                                .jsonPrimitive.content
                                .also { require(isId(it)) },
                            a.getValue("bytes").jsonPrimitive.long,
                        )
                    },
                )
            } catch (e: IllegalArgumentException) {
                throw IOException("not a ban ledger's manifest", e)
            } catch (e: NoSuchElementException) {
                throw IOException("not a ban ledger's manifest", e)
            }
    }
}

/** How far a sync's copy of the relay's ledger has got; written by what fetches it. */
class LedgerCopy {
    /** Every id the relay held was here at least once since boot. */
    @Volatile var whole = false

    /** For the health line: why the copy may be behind the relay, or null. */
    @Volatile var trouble: String? = "the relay's ban ledger is not copied yet, so no reconcile runs"
}

/** What a copy holds of one author, bytes by day, as it goes over the wire. */
object HeldDays {
    private const val PAIR_BYTES = 2 * Long.SIZE_BYTES

    fun encode(held: Map<Long, Long>): ByteArray =
        ByteBuffer
            .allocate(held.size * PAIR_BYTES)
            .apply { for ((day, bytes) in held) putLong(day).putLong(bytes) }
            .array()

    /** Null when [body] is not what [encode] writes. */
    fun decode(body: ByteArray): Map<Long, Long>? {
        if (body.size % PAIR_BYTES != 0) return null
        val pairs = ByteBuffer.wrap(body)
        val held = HashMap<Long, Long>()
        while (pairs.hasRemaining()) held[pairs.getLong()] = pairs.getLong()
        return held.takeIf { it.all { (day, bytes) -> day >= 0 && bytes >= 0 } }
    }
}
