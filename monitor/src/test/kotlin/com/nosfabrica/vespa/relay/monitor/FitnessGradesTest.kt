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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.peers.Verdict
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull

class FitnessGradesTest {
    private val grades = FitnessGrades()

    private val serves: (List<AliasProbe.Window>) -> Boolean = { windows -> windows.any { !it.ids.isNullOrEmpty() } }

    private fun silent(reason: String?) = ShapeLadder(listOf(Rung(null, listOf(AliasProbe.Window(ids = null, reason = reason)), serves)))

    private fun served(page: AliasProbe.Compliance) = Rung(null, listOf(AliasProbe.Window(ids = setOf("a"), compliance = page)), serves)

    private fun unserved(
        reason: String?,
        tls: () -> TlsAnswer = { error("a handshake nothing asked for") },
    ) = runBlocking { grades.unserved(silent(reason)) { tls() } }

    @Test
    fun `our own handshake decides a TLS failure and nothing else asks for one`() {
        val failed = "cannot: javax.net.ssl.SSLHandshakeException: PKIX path building failed"
        assertEquals(Verdict.DEAD, assertIs<DialResult.Graded>(unserved(failed) { TlsAnswer.REJECTED }).outcome.verdict)
        assertEquals(Deferral.OUR_TLS, assertIs<DialResult.Deferred>(unserved(failed) { TlsAnswer.ACCEPTED }).why)
        assertEquals(Deferral.TLS_UNCHECKED, assertIs<DialResult.Deferred>(unserved(failed) { TlsAnswer.UNCHECKED }).why)
        assertEquals(Verdict.SILENT, assertIs<DialResult.Graded>(unserved("cannot: timeout")).outcome.verdict)
        assertNull(unserved(null), "no words at all is no grade")
    }

    @Test
    fun `a refused upgrade is graded by its status and a server error is only a moment`() {
        fun refused(status: Int) = grades.upgradeRefused("cannot:Server Misconfigured. Response: $status X. Exception: Expected HTTP 101 response but was '$status X'")
        assertEquals(Verdict.DEAD, assertIs<DialResult.Graded>(refused(404)).outcome.verdict)
        assertEquals(Verdict.RESTRICTED, assertIs<DialResult.Graded>(refused(403)).outcome.verdict)
        assertEquals(Deferral.SERVER_ERROR, assertIs<DialResult.Deferred>(refused(503)).why)
    }

    @Test
    fun `page one alone refutes a cursor it ignored and page two can refute one page one obeyed`() {
        val above = AliasProbe.Compliance(seen = 4, offWindow = 4, offFilter = 4)
        val below = AliasProbe.Compliance(seen = 4)
        assertEquals(Verdict.UNPAGEABLE, grades.onFirstPage(served(above)).verdict)

        val answered = served(below)
        assertEquals(Verdict.PRIME, grades.onFirstPage(answered).verdict)
        assertEquals(Verdict.UNPAGEABLE, grades.onBothPages(answered, FitnessGrades.SecondPage(floor = 10, above)).verdict)
        assertEquals(true, grades.onBothPages(answered, FitnessGrades.SecondPage(floor = 10, below)).pageable?.holds)
        assertNull(grades.onBothPages(answered, second = null).pageable, "a page never read claims nothing")
    }
}
