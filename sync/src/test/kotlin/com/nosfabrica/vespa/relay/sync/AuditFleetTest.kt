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

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A whole roster's audits against a corpus far larger than any relay's, through the real runner, pager and client. */
class AuditFleetTest {
    private fun fleetOf(vararg kinds: Triple<PeerKind, Int, Int>) = AuditFleet(OURS, kinds.flatMap { (kind, size, count) -> List(count) { kind to size } }, AuditFleet.StoreCost(pageMs = 3, countMs = 1))

    private fun assertAllVerified(
        fleet: AuditFleet,
        report: AuditFleet.Report,
    ) {
        assertEquals(emptyList(), report.outstanding.filter { it.kind !in AuditFleet.SETTLES_WITHOUT }.map { it.kind to it.corpus.size }, "$report")
        assertEquals(emptyList(), report.lost.map { it.key.kind to it.value }, "a verified relay held events that never came: $report")
        assertEquals(fleet.fleet.count { it.kind !in AuditFleet.SETTLES_WITHOUT }, report.verified, "$report")
    }

    @Test
    fun `every relay that reconciles is verified in its first round, whatever its temper, and loses nothing`() {
        val fleet =
            fleetOf(
                Triple(PeerKind.HONEST, 0, 6),
                Triple(PeerKind.HONEST, 5, 6),
                Triple(PeerKind.HONEST, 300, 6),
                Triple(PeerKind.HONEST, 2_500, 6),
                Triple(PeerKind.HONEST, 40_000, 2),
                Triple(PeerKind.SILENT, 200, 2),
                Triple(PeerKind.REFUSES, 200, 2),
                Triple(PeerKind.TRUNCATES, 3_000, 2),
                Triple(PeerKind.CAPPED, 4_000, 2),
                Triple(PeerKind.DROPS_ONCE, 800, 2),
            )
        assertAllVerified(fleet, fleet.run(limitMs = 60_000))
    }

    @Test
    fun `what a small relay's audit reads of ours follows its size, not ours`() {
        val relays = 20
        val fleet = fleetOf(Triple(PeerKind.HONEST, 300, relays))
        val report = fleet.run(limitMs = 60_000)

        assertAllVerified(fleet, report)
        assertTrue(report.local.idsRead.get() < relays * 1_000L, "$report")
    }

    @Test
    fun `a by-id batch the relay leaves unanswered is asked for again, not dropped`() {
        val fleet = fleetOf(Triple(PeerKind.SWALLOWS_A_BATCH, 20, 2), Triple(PeerKind.SWALLOWS_A_BATCH, 9_000, 2))
        assertAllVerified(fleet, fleet.run(limitMs = 60_000))
    }

    @Test
    fun `an id a relay names and never sends costs its window a page, not the audit`() {
        val fleet = fleetOf(Triple(PeerKind.IGNORES_ONE_ID, 300, 2), Triple(PeerKind.IGNORES_ONE_ID, 20_000, 2))
        assertAllVerified(fleet, fleet.run(limitMs = 60_000))
    }

    @Test
    fun `a relay that closes every by-id REQ is not verified short of its events`() {
        val fleet = fleetOf(Triple(PeerKind.REFUSES_IDS, 400, 6))
        val report = fleet.run(limitMs = 5_000)
        assertEquals(emptyList(), report.lost.map { it.key.kind to it.value }, "$report")
    }

    private companion object {
        const val OURS = 200_000
    }
}
