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
package com.nosfabrica.vespa.relay.sync

import com.sun.management.GarbageCollectorMXBean
import java.lang.management.ManagementFactory
import java.lang.management.MemoryType

/**
 * What the collector did since the last reading, and what its last collection left. Heap in use is
 * mostly garbage waiting for the next one, so it cannot say how much memory this process needs;
 * what is left after a collection can (an upper bound: a young one leaves old garbage in place).
 */
internal class HeapCollections {
    data class Reading(
        val count: Long,
        val pausedMs: Long,
        /** Null before the first collection, or on a JVM that does not say. */
        val afterGcMb: Long?,
    )

    private val beans = ManagementFactory.getGarbageCollectorMXBeans()
    private val heapPools = ManagementFactory.getMemoryPoolMXBeans().filter { it.type == MemoryType.HEAP }.mapTo(HashSet()) { it.name }
    private var lastCount = 0L
    private var lastMs = 0L

    fun next(): Reading {
        // -1 is a collector that does not keep the figure.
        val count = beans.sumOf { it.collectionCount.coerceAtLeast(0) }
        val ms = beans.sumOf { it.collectionTime.coerceAtLeast(0) }
        val last = beans.mapNotNull { (it as? GarbageCollectorMXBean)?.lastGcInfo }.maxByOrNull { it.endTime }
        val after = last?.memoryUsageAfterGc?.entries?.sumOf { (pool, usage) -> if (pool in heapPools) usage.used else 0L }
        return Reading(count - lastCount, ms - lastMs, after?.div(1_048_576)).also {
            lastCount = count
            lastMs = ms
        }
    }
}
