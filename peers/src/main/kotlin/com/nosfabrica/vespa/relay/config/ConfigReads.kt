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
package com.nosfabrica.vespa.relay.config

import com.nosfabrica.vespa.relay.util.MAX_SECONDS
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import com.typesafe.config.ConfigParseOptions
import com.typesafe.config.ConfigSyntax
import java.io.File

/**
 * One config document. Parsed from [origin] where the text came from a file, so an `include`
 * resolves against that file's own directory; `parseString` resolves it against the process's
 * working directory instead and skips one it cannot find, without saying so.
 */
internal fun document(
    hocon: String?,
    origin: File?,
): Config {
    require((hocon == null) != (origin == null)) {
        "router: a config document is text or a file, not both and not neither — this is a caller bug"
    }
    return if (origin != null) {
        // Syntax forced: `parseFile` would otherwise take it from the extension, and a config
        // an operator named `.json` holding HOCON would stop parsing on its first comment.
        ConfigFactory.parseFile(origin, ConfigParseOptions.defaults().setSyntax(ConfigSyntax.CONF))
    } else {
        ConfigFactory.parseString(hocon)
    }
}

/**
 * Refuses every [retired] key present at this level, each with the one sentence that says what replaced it:
 * a dropped key leaves its setting at a default nobody chose.
 */
internal fun refuseRetired(
    cfg: Config,
    where: String,
    retired: Map<String, String>,
) {
    for ((key, why) in retired) {
        require(!cfg.hasPath(key)) { "router: $where sets `$key` — $why" }
    }
}

/**
 * Refuses a key nothing at this level reads: misspelt, it leaves its setting at the default
 * while the config reads as if it were set. Runs after the retired-name refusals, which say more.
 */
internal fun refuseUnknownKeys(
    cfg: Config,
    where: String,
    known: Set<String>,
    alsoKnown: (String) -> Boolean = { false },
) {
    val unknown =
        cfg
            .root()
            .keys
            .filterNot { it in known || alsoKnown(it) }
            .sorted()
    require(unknown.isEmpty()) {
        "router: $where sets ${unknown.joinToString { "`$it`" }}, which nothing reads — check the spelling. " +
            "Known here: ${known.sorted().joinToString { "`$it`" }}"
    }
}

/** [path] if set, refused below [min]: an out-of-range value stops the boot rather than reading as the bound. */
internal fun Config.longAtLeast(
    where: String,
    path: String,
    min: Long,
): Long? {
    if (!hasPath(path)) return null
    val value = getLong(path)
    require(value >= min) { "router: $where has `$path = $value` — it must be at least $min" }
    return notPastMax(where, path, value)
}

/** Refuses a [value] that overflows as milliseconds or once added to a clock, which reads as due at once. */
internal fun notPastMax(
    where: String,
    path: String,
    value: Long,
): Long = value.also { require(it <= MAX_SECONDS) { "router: $where has `$path = $it` — it must be at most $MAX_SECONDS" } }

internal fun Config.intAtLeast(
    where: String,
    path: String,
    min: Int,
): Int? = longAtLeast(where, path, min.toLong())?.let { getInt(path) }

/** HOCON path segments with dots or hashes must be quoted for get*(). */
internal fun quote(key: String): String = "\"" + key.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
