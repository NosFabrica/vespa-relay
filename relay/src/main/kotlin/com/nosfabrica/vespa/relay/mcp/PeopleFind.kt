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

import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.PartialServed
import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.ScoredSearch
import com.nosfabrica.vespa.eventstore.isStoreNotReady
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray

private const val PEOPLE = 10
private const val MAX_PEOPLE = 50
private const val MAX_NAME_CHARS = 200
private const val NIP05_CHARS = 100
private const val ABOUT_CHARS = 160

internal const val OBSERVER_HELP =
    "Whose web of trust ranks them: an npub or a 64-character hex key; the npub in this server's URL (/mcp/<npub>) when not given."

/** `people_find`: a name to the people it may be, over the store's own profile search; null where there is no such search. */
internal fun peopleFind(mcp: RelayMcp): McpTool? {
    val search = mcp.profiles ?: return null
    return McpTool(
        name = "people_find",
        title = "Find people by name",
        description =
            "Finds people on nostr by name, nostr address or what their profile says, the best match first, ranked through an npub's web of trust: the way from a name to the " +
                "npub that from:, to: and observer: take. Many people share a name, and anyone can take one: the first is the match this web of trust stands behind most, so check " +
                "nip05 and about before you treat a person as the one meant. Someone the web of trust doesn't rank is not listed. It reads only.",
        input =
            ToolInput(
                mapOf(
                    "query" to ArgSchema.Text("The name, or part of it: jack, fiatjaf, vitor pamplona."),
                    "limit" to ArgSchema.Whole("How many people, at most $MAX_PEOPLE; $PEOPLE when not given.", minimum = 1, maximum = MAX_PEOPLE.toLong()),
                    "observer" to ArgSchema.Text(OBSERVER_HELP),
                ),
                required = listOf("query"),
            ),
        output = ToolOutputs.people,
    ) { args, ctx -> mcp.findPeople(search, args, ctx) }
}

/** The lens an `observer` argument names, else the URL's; null when neither does. */
internal fun observerArg(
    args: JsonObject,
    ctx: CallContext,
): Lens? {
    val given = args.string("observer")?.trim() ?: return ctx.pathObserver?.let { Lens.Path(it) }
    val hex = Nip19.observerHex(given) ?: throw AgentQuery.Refused("observer is an npub or a 64-character hex key, not '${EventRows.cut(given, 60)}'.")
    return Lens.Named(hex)
}

private suspend fun RelayMcp.findPeople(
    search: suspend (String, String, Int) -> ScoredSearch,
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val query = args.string("query").orEmpty()
    val name = query.trim().removePrefix("@")
    if (name.isEmpty()) return ToolResult.text("people_find needs a name to look for.", isError = true)
    if (name.length > MAX_NAME_CHARS) return ToolResult.text("query is ${name.length} characters; a name is at most $MAX_NAME_CHARS.", isError = true)
    val key = name.removePrefix("nostr:")
    (Nip19.observerHex(key) ?: Nip19.nprofileHex(key))?.let {
        return ToolResult.text("That is a person's key already, ${NPub.create(it)}: events_get reads their profile.", isError = true)
    }
    val lens =
        try {
            observerArg(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        }
    val observer =
        lens?.observer
            ?: return ToolResult.text(
                "people_find ranks people through someone's web of trust, and this server has no default: use the ${config.publicUrl}/<npub> URL you were given, or pass observer.",
                isError = true,
            )
    val limit = args["limit"]?.let { ToolInput.whole(it) }?.toInt() ?: PEOPLE
    val time = ctx.left()
    val engine = time + RelayMcp.ENGINE_SLACK
    val partly = PartialServed()
    val found =
        try {
            answerWithin(time, minOf(lingerMax, engine + RelayMcp.LINGER_MARGIN), background) {
                withContext(ReadDeadline(engine) + AcceptPartial + partly) { counted { search(name, observer, limit) } }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log("mcp: a people search failed (${e::class.simpleName})")
            val why = if (e.isStoreNotReady()) "This relay's storage is reloading; try again in a minute." else "The search for people failed on the store's side; try again."
            return ToolResult.text(why, isError = true)
        } ?: return ToolResult.text(refusal(ReadEnd.Deadline), isError = true)
    val hits = found.hits.take(limit)
    if (hits.isEmpty() && partly.served) return ToolResult.text(refusal(ReadEnd.Partial), isError = true)
    val (profiles, named) = authors.profilesOf(hits.map { it.pubkey }, ctx.left())
    val notes =
        if (partly.served || named == ReadEnd.Partial) {
            listOf("Part of the relay's index did not answer, so a better match, or a person's name, may be missing here; try again later.")
        } else if (hits.isEmpty()) {
            listOf(trustGap.note(lens, ctx.left()) ?: "Nobody this web of trust ranks matches. Try part of the name, another observer, or events_search with kinds [0] and include:spam for every profile, unranked.")
        } else {
            emptyList()
        }
    return ToolResult.answer(
        buildJsonObject {
            put("query", query)
            put("ranked_through", lens.describe())
            put("returned", hits.size)
            put("took_ms", ctx.took().inWholeMilliseconds)
            putJsonArray("people") {
                hits.forEach { hit ->
                    addJsonObject {
                        put("npub", NPub.create(hit.pubkey))
                        profiles[hit.pubkey]?.let { p -> person(p).forEach { (k, v) -> put(k, v) } }
                    }
                }
            }
            putNotes(notes)
        },
    )
}

/** What a profile says of its owner that tells two of one name apart. */
private fun person(profile: Event): Map<String, String> {
    val meta = runCatching { Json.parseToJsonElement(profile.content) as? JsonObject }.getOrNull() ?: return emptyMap()

    fun field(
        key: String,
        max: Int,
    ): String? =
        meta
            .string(key)
            ?.replace(SPACES, " ")
            ?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?.let { EventRows.cut(it, max) }
    val name = EventRows.nameOf(profile)
    return listOfNotNull(
        name?.let { "name" to it },
        field("name", EventRows.NAME_CHARS)?.takeIf { it != name }?.let { "username" to it },
        field("nip05", NIP05_CHARS)?.let { "nip05" to it },
        field("about", ABOUT_CHARS)?.let { "about" to it },
    ).toMap()
}

private val SPACES = Regex("\\s+")
