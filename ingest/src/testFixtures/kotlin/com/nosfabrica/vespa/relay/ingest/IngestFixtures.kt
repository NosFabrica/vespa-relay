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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope

/** The [n]th of this key's kind-1 notes, a second apart. */
fun NostrSignerSync.note(n: Int): Event = sign(1_700_000_000L + n, 1, emptyArray(), "note $n")

/**
 * An unstarted pipeline over [store] with no parse audit and no serving pressure, for the cases that
 * turn on neither; one that turns on anything not named here constructs its own.
 */
fun pipelineOver(
    store: IEventStore,
    tuning: IngestTuning,
    scope: CoroutineScope,
    refusals: RefusalSink = RefusalSink.None,
    settled: SettledIds? = null,
): IngestPipeline = IngestPipeline(store, tuning, audit = null, servingPressure = null, scope = scope, logPrefix = "test", refusals = refusals, settled = settled)
