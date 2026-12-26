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

import io.ktor.http.Parameters
import kotlinx.serialization.json.JsonObject
import java.net.URLEncoder

/** The export link that streams what [args] asked: the query as typed, and the observer it was ranked through; null when too long to follow. */
internal fun RelayMcp.exportUrl(
    args: JsonObject,
    q: AgentQuery,
): String? {
    val params =
        listOfNotNull(
            "q" to q.text,
            (q.lens as? Lens.Path)?.hex?.let { "observer" to it },
            q.kinds?.let { k -> "kinds" to k.joinToString(",") },
            "limit" to q.limit.toString(),
            args.string("since")?.let { "since" to it },
            args.string("until")?.let { "until" to it },
        )
    return ("${config.publicUrl}/search?" + params.joinToString("&") { (k, v) -> "$k=${URLEncoder.encode(v, Charsets.UTF_8)}" }).takeIf { it.length <= MAX_LINK_CHARS }
}

/** Under the 4,096-byte request line the server and most proxies take, with room for the method and the version. */
internal const val MAX_LINK_CHARS = 3_500

/** The query an export link carries, compiled as the call that made the link compiled it. */
internal fun exportQuery(
    mcp: RelayMcp,
    p: Parameters,
): AgentQuery {
    val text = p["q"] ?: throw AgentQuery.Refused("q is required: the search, as events_search took it.")
    val observer = p["observer"]?.let { raw -> Nip19.observerHex(raw) ?: throw AgentQuery.Refused("observer is a 64-character hex key or an npub.") }
    val kinds =
        p["kinds"]?.takeIf { it.isNotBlank() }?.split(',')?.map { k ->
            k.trim().toIntOrNull()?.takeIf { it >= 0 } ?: throw AgentQuery.Refused("kinds is a comma-separated list of kind numbers.")
        }
    val limit = p["limit"]?.let { l -> l.toIntOrNull()?.takeIf { it >= 1 } ?: throw AgentQuery.Refused("limit is a whole number, 1 or more.") }
    return AgentQuery.compile(text, kinds, limit, p["since"], p["until"], pathObserver = observer, noLens = mcp.noLens, defaultLimit = mcp.defaultLimit, maxLimit = mcp.maxLimit)
}
