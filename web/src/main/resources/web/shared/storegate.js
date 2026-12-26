// What a document's `storeGate` says is being held off Vespa, in the words both pages print.

import { ago } from "./page.js";

/**
 * One line per hold, writes first, then whether anything still watches the memory; empty when nothing is held or the service has no gate.
 * `overdue` is the relay's own verdict that a hold has outlasted `RELAY_WRITE_GATE_ALARM_MINUTES`.
 */
export function gateNotes(gate) {
  if (!gate) return [];
  const line = (hold, said) =>
    hold && hold.held
      ? [{ overdue: !!hold.overdue, text: `${hold.overdue ? "ALARM: " : ""}${said} (began ${ago(hold.heldSince)}): ${hold.detail}.` }]
      : [];
  const unread = gate.memoryUnread ? [{ overdue: true, text: "Vespa gives no recent memory reading, so writes are not held for memory." }] : [];
  return [...line(gate.writes, "writes are held"), ...line(gate.reads, "reads are refused"), ...unread].map((n) => ({
    ...n,
    text: n.text.replace(/^[a-z]/, (c) => c.toUpperCase()),
  }));
}
