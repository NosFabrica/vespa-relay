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
package com.nosfabrica.vespa.relay.progress

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.SerializationException
import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.encoding.CompositeDecoder
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/** One glossary file, `resources/glossary/<name>.json`: an object of name to definition, in the order it is served. */
internal object Glossary {
    fun read(name: String): JsonObject {
        val path = "/glossary/$name.json"
        val text =
            checkNotNull(Glossary::class.java.getResourceAsStream(path)) { "the glossary $path is not on the classpath" }
                .use { it.readBytes().decodeToString() }
        return parse(path, text)
    }

    /** [path] only names the file in a refusal. */
    fun parse(
        path: String,
        text: String,
    ): JsonObject =
        try {
            JsonObject(Json.decodeFromString(Terms, text))
        } catch (e: SerializationException) {
            throw IllegalStateException("the glossary $path is malformed: ${e.message}", e)
        }

    /** Reads entry by entry: a JSON tree keeps the last of two definitions of one name and says nothing. */
    private object Terms : DeserializationStrategy<Map<String, JsonPrimitive>> {
        override val descriptor = MapSerializer(String.serializer(), String.serializer()).descriptor

        override fun deserialize(decoder: Decoder): Map<String, JsonPrimitive> {
            val terms = LinkedHashMap<String, JsonPrimitive>()
            val entries = decoder.beginStructure(descriptor)
            while (true) {
                val at = entries.decodeElementIndex(descriptor)
                if (at == CompositeDecoder.DECODE_DONE) break
                val name = entries.decodeStringElement(descriptor, at)
                val definition = entries.decodeStringElement(descriptor, entries.decodeElementIndex(descriptor))
                if (definition.isBlank()) throw SerializationException("`$name` has no definition")
                if (terms.put(name, JsonPrimitive(definition)) != null) {
                    throw SerializationException("`$name` is defined twice; one entry must cover every place it is published")
                }
            }
            entries.endStructure(descriptor)
            return terms
        }
    }
}
