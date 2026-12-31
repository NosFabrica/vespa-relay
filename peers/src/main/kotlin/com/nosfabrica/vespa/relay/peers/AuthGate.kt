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
package com.nosfabrica.vespa.relay.peers

import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.auth.RelayAuthenticator
import com.vitorpamplona.quartz.nip01Core.relay.client.listeners.RelayConnectionListener
import com.vitorpamplona.quartz.nip01Core.relay.client.single.IRelayClient
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.ClosedMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EoseMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.MachineReadablePrefix
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.NoticeMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip77Negentropy.NegErrMessage
import kotlinx.coroutines.CoroutineScope

/**
 * Which relays a [PeerClient] answers NIP-42 challenges on, decided from what each relay said when
 * it refused us. Without one the client answers every challenge, as the monitor's does.
 */
interface AuthGate {
    /** A refusal the gate reads: the relay's sentence, whether it asks for NIP-42, and whether it refused a read or an EVENT. */
    class Refusal(
        /** The relay's words; null for a NIP-67 EOSE `auth` hint, which has none. */
        val said: String?,
        /** A REQ, COUNT or NEG-OPEN was refused, or a NOTICE said `auth-required:`. False for an EVENT's `OK`, and for a NOTICE in the relay's own words: a greeting refuses no read. */
        val ofRead: Boolean,
        /** An `auth-required:` sentence or the same in the relay's own words, or an EOSE `auth` hint: more is served to a signed-in reader. */
        val asksAuth: Boolean,
    )

    /** An `auth-required:` or `restricted:` refusal, one that [asksForLogin], or an EOSE `auth` hint, from [url], heard before the responder acts on it. */
    fun heard(
        url: NormalizedRelayUrl,
        refusal: Refusal,
    )

    /** Whether to sign [url]'s challenge. */
    fun mayAuthenticate(url: NormalizedRelayUrl): Boolean

    companion object {
        /** The refusal a message carries, when it is one an [AuthGate] reads. */
        fun refusalIn(msg: Message): Refusal? {
            if (msg is EoseMessage) return if (msg.needsAuth()) Refusal(null, ofRead = true, asksAuth = true) else null
            val said =
                when (msg) {
                    is ClosedMessage -> msg.message
                    is NegErrMessage -> msg.reason
                    is OkMessage -> msg.message.takeUnless { msg.success }
                    is NoticeMessage -> msg.message
                    else -> null
                } ?: return null
            val prefix = MachineReadablePrefix.parse(said)
            val asksAuth = asksForLogin(said)
            if (!asksAuth && prefix != MachineReadablePrefix.RESTRICTED) return null
            return Refusal(said, ofRead = msg !is OkMessage && (msg !is NoticeMessage || prefix != null), asksAuth = asksAuth)
        }

        /**
         * Whether [said] asks us to sign in: `auth-required:`, or the same in words, as relays that do
         * not use the prefix say it (`please authenticate first`). Quartz's own reading of a refusal.
         * Remove when quartz makes `MachineReadablePrefix.asksForLogin` public.
         */
        fun asksForLogin(said: String): Boolean = MachineReadablePrefix.parse(said) == MachineReadablePrefix.AUTH_REQUIRED || ASKS_FOR_LOGIN.any { it.containsMatchIn(said) }

        private val ASKS_FOR_LOGIN =
            listOf(
                Regex("\\bauth(entication)?[\\s_-]+(is\\s+)?(required|needed)\\b", RegexOption.IGNORE_CASE),
                Regex("\\b(requires?|needs?)\\s+(nip-?42\\s+)?auth(entication)?\\b", RegexOption.IGNORE_CASE),
                Regex("\\b(please|must|need\\s+to|have\\s+to)\\s+(first\\s+)?(be\\s+)?(auth|authenticated?|log(ged)?[\\s-]?in|sign(ed)?[\\s-]?in)\\b", RegexOption.IGNORE_CASE),
            )
    }
}

/**
 * Hands [gate] every refusal, and signs in at once where one opened the gate on a refusal quartz's
 * responder does not re-authenticate on by itself (it does on an `auth-required:` CLOSED and on an
 * EOSE `auth` hint; twice for one challenge signs once).
 * Registered on the client before the responder, so the gate has decided by the time the responder asks it.
 */
internal class AuthGateListener(
    private val gate: AuthGate,
    private val reauthenticate: (NormalizedRelayUrl) -> Unit,
) : RelayConnectionListener {
    override suspend fun onIncomingMessage(
        relay: IRelayClient,
        msgStr: String,
        msg: Message,
    ) {
        val refusal = AuthGate.refusalIn(msg) ?: return
        val before = gate.mayAuthenticate(relay.url)
        gate.heard(relay.url, refusal)
        val answeredByQuartz = msg is EoseMessage || (msg is ClosedMessage && MachineReadablePrefix.parse(msg.message) == MachineReadablePrefix.AUTH_REQUIRED)
        if (!before && !answeredByQuartz && gate.mayAuthenticate(relay.url)) reauthenticate(relay.url)
    }
}

/** [client]'s NIP-42 responder for [signer], answering only where [gate] lets it, and the listener feeding [gate]. */
class GatedResponder(
    client: INostrClient,
    scope: CoroutineScope,
    signer: NostrSigner,
    gate: AuthGate?,
) {
    // Registered before the responder, which reads the gate on the same refusal.
    val listener: RelayConnectionListener? = gate?.let { g -> AuthGateListener(g) { url -> authenticator.reauthenticate(url) }.also(client::addConnectionListener) }

    val authenticator: RelayAuthenticator =
        RelayAuthenticator(client, scope) { url, template, _ -> if (gate?.mayAuthenticate(url) == false) emptyList() else listOf(signer.sign(template)) }
}
