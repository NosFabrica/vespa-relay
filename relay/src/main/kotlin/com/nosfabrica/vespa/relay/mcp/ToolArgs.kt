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

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray

/** The part of JSON Schema a tool's input uses; [json] is what `tools/list` shows, and [problem] checks a call against it. */
internal sealed class ArgSchema(
    val description: String,
) {
    class Text(
        description: String,
        val choices: List<String>? = null,
    ) : ArgSchema(description)

    class TextList(
        description: String,
        val maxItems: Int,
    ) : ArgSchema(description)

    class Whole(
        description: String,
        val minimum: Long? = null,
        val maximum: Long? = null,
    ) : ArgSchema(description)

    class WholeList(
        description: String,
        val minimum: Long? = null,
        val maximum: Long? = null,
        val maxItems: Int? = null,
    ) : ArgSchema(description)

    fun json(): JsonObject =
        buildJsonObject {
            when (this@ArgSchema) {
                is Text -> {
                    put("type", "string")
                    choices?.let { c -> putJsonArray("enum") { c.forEach { add(JsonPrimitive(it)) } } }
                }

                is TextList -> {
                    put("type", "array")
                    put("items", buildJsonObject { put("type", "string") })
                    put("minItems", 1)
                    put("maxItems", maxItems)
                }

                is Whole -> {
                    put("type", "integer")
                    minimum?.let { put("minimum", it) }
                    maximum?.let { put("maximum", it) }
                }

                is WholeList -> {
                    put("type", "array")
                    put(
                        "items",
                        buildJsonObject {
                            put("type", "integer")
                            minimum?.let { put("minimum", it) }
                            maximum?.let { put("maximum", it) }
                        },
                    )
                    maxItems?.let { put("maxItems", it) }
                }
            }
            put("description", description)
        }
}

/** A tool's arguments by name, which of them it needs, and the schema `tools/list` shows for them. */
internal class ToolInput(
    val properties: Map<String, ArgSchema>,
    val required: List<String>,
) {
    fun json(): JsonObject =
        buildJsonObject {
            put("type", "object")
            put("additionalProperties", false)
            put("properties", JsonObject(properties.mapValues { it.value.json() }))
            putJsonArray("required") { required.forEach { add(JsonPrimitive(it)) } }
        }

    /**
     * Why [args] do not fit, said so an agent can fix the call, or null when they fit. A name the schema does
     * not take is refused with the ones it does; an argument sent as null counts as not given.
     */
    fun problem(
        tool: String,
        args: JsonElement?,
    ): String? {
        val names = properties.keys.toList()
        val takes = if (names.isEmpty()) "It takes no arguments." else "It takes ${list(names)}."
        val obj =
            when (args) {
                null, JsonNull -> JsonObject(emptyMap())
                is JsonObject -> args
                else -> return "$tool's arguments are an object of named values. $takes"
            }
        val given = obj.filterValues { it != JsonNull }
        val unknown = given.keys.filter { it !in properties }
        if (unknown.isNotEmpty()) return "$tool doesn't take ${list(unknown)}. $takes"
        val missing = required.filter { it !in given }
        if (missing.isNotEmpty()) return "$tool needs ${list(missing)}. $takes"
        for ((name, value) in given) {
            valueProblem(name, properties.getValue(name), value)?.let { return "$tool: $it." }
        }
        return null
    }

    private fun valueProblem(
        name: String,
        schema: ArgSchema,
        value: JsonElement,
    ): String? =
        when (schema) {
            is ArgSchema.Text -> {
                val text = (value as? JsonPrimitive)?.takeIf { it.isString }?.content ?: return "$name is text"
                schema.choices?.takeIf { text !in it }?.let { "$name is one of ${list(it)}" }
            }

            is ArgSchema.TextList -> {
                val items = value as? JsonArray ?: return "$name is a list of texts"
                when {
                    items.isEmpty() -> "$name holds at least one"
                    items.size > schema.maxItems -> "$name holds at most ${schema.maxItems} values"
                    else -> items.indexOfFirst { (it as? JsonPrimitive)?.isString != true }.takeIf { it >= 0 }?.let { "$name[$it] is text" }
                }
            }

            is ArgSchema.Whole -> {
                val n = whole(value) ?: return "$name is a whole number"
                bounds(name, n, schema.minimum, schema.maximum)
            }

            is ArgSchema.WholeList -> {
                val items = value as? JsonArray ?: return "$name is a list of whole numbers"
                if (schema.maxItems != null && items.size > schema.maxItems) return "$name holds at most ${schema.maxItems} values"
                items.withIndex().firstNotNullOfOrNull { (i, item) ->
                    val n = whole(item) ?: return@firstNotNullOfOrNull "$name[$i] is a whole number"
                    bounds("$name[$i]", n, schema.minimum, schema.maximum)
                }
            }
        }

    private fun bounds(
        name: String,
        n: Long,
        minimum: Long?,
        maximum: Long?,
    ): String? =
        when {
            minimum != null && n < minimum -> "$name is $minimum or more"
            maximum != null && n > maximum -> "$name is at most $maximum"
            else -> null
        }

    companion object {
        /** A JSON number with no fraction (`3` or `3.0`, as JSON-RPC clients send either), or null. */
        fun whole(value: JsonElement): Long? {
            val p = value as? JsonPrimitive ?: return null
            if (p.isString || p.booleanOrNull != null) return null
            p.longOrNull?.let { return it }
            val d = p.doubleOrNull ?: return null
            return d.takeIf { it == Math.rint(it) && it >= Long.MIN_VALUE && it <= Long.MAX_VALUE }?.toLong()
        }

        /** "a", "a and b", "a, b and c". */
        fun list(names: List<String>): String = if (names.size < 2) names.joinToString("") else names.dropLast(1).joinToString(", ") + " and " + names.last()
    }
}

internal fun JsonObject.string(key: String): String? = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content
