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

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.security.MessageDigest

/**
 * What the Relay MCP says about itself, from one place: `server.json` at the repository root, its MCP Registry entry,
 * which the build copies into the jar. `serverInfo` and the server card read their identity from it, so none can drift.
 */
internal object McpMetadata {
    /** The registry entry as the jar holds it; a build without it is broken, so its absence stops the boot. */
    val entry: JsonObject =
        McpMetadata::class.java
            .getResourceAsStream(RESOURCE)
            ?.use { Json.parseToJsonElement(it.readBytes().decodeToString()).jsonObject }
            ?: error("$RESOURCE is missing from the relay's jar: the build copies it from server.json at the repository root.")

    val title: String = entry.text("title")
    val version: String = entry.text("version")

    /** The first version whose `Implementation` has `description`, `websiteUrl` and `icons`. */
    const val DESCRIBED_SINCE = "2025-11-25"

    /** `serverInfo` as [protocolVersion]'s schema has it; the title rides every version, as it always has. */
    fun serverInfo(protocolVersion: String): JsonObject =
        buildJsonObject {
            put("name", RelayMcp.SERVER_NAME)
            put("title", title)
            put("version", version)
            if (protocolVersion >= DESCRIBED_SINCE) {
                for (key in listOf("description", "websiteUrl", "icons")) entry[key]?.let { put(key, it) }
            }
        }

    /**
     * The server card (SEP-2127) of the deployment at [publicUrl]: the registry entry's identity, and its remotes moved
     * from the registry's URL to [publicUrl], each speaking [versions]. No tools: a card lists none.
     */
    fun card(
        publicUrl: String,
        versions: List<String>,
    ): JsonObject {
        val remotes = entry["remotes"]!!.jsonArray.map { it.jsonObject }
        val base = remotes.map { it.text("url") }.filter { '{' !in it }.minBy { it.length }
        return buildJsonObject {
            put("\$schema", CARD_SCHEMA)
            for (key in listOf("name", "version", "description", "title", "websiteUrl", "repository", "icons")) entry[key]?.let { put(key, it) }
            put(
                "remotes",
                JsonArray(
                    remotes.map { remote ->
                        JsonObject(
                            remote + ("url" to JsonPrimitive(publicUrl + remote.text("url").removePrefix(base))) +
                                ("supportedProtocolVersions" to JsonArray(versions.map { JsonPrimitive(it) })),
                        )
                    },
                ),
            )
        }
    }

    private fun JsonObject.text(key: String): String = this[key]!!.jsonPrimitive.content

    const val RESOURCE = "/mcp/server.json"
    const val CARD_SCHEMA = "https://static.modelcontextprotocol.io/schemas/v1/server-card.schema.json"
    const val CARD_MEDIA_TYPE = "application/mcp-server-card+json"
}

/** A document served whole, built once: its bytes and the strong entity tag a client revalidates it by. */
internal class StaticDocument(
    json: JsonObject,
) {
    val bytes: ByteArray = json.toString().encodeToByteArray()
    val etag: String =
        "\"" +
            MessageDigest
                .getInstance("SHA-256")
                .digest(bytes)
                .joinToString("") { "%02x".format(it) }
                .take(32) + "\""

    /** Whether an `If-None-Match` names this document's tag (weak or strong, or `*`). */
    fun matches(ifNoneMatch: String?): Boolean = ifNoneMatch?.split(',')?.map { it.trim().removePrefix("W/") }?.any { it == "*" || it == etag } == true
}
