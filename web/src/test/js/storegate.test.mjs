// What the stats and pulse pages print of the store's gate: silence would read as a healthy relay.
import assert from "node:assert/strict";
import { gateNotes } from "../../main/resources/web/shared/storegate.js";

const ok = (name) => console.log(`  ✓ ${name}`);

const since = Math.floor(Date.now() / 1000) - 600;
const held = (over = {}) => ({ held: true, reason: "memory", detail: "node c3 is at 91% of its memory", heldSince: since, overdue: false, ...over });

assert.deepEqual(gateNotes(undefined), [], "a service with no gate prints nothing");
assert.deepEqual(gateNotes({ writes: { held: false }, reads: { held: false } }), []);
ok("an open gate is silent");

assert.match(gateNotes({ writes: { held: false }, reads: { held: false }, memoryUnread: true })[0].text, /no recent memory reading/);
ok("memory nobody reads is said");

{
  const [note, ...more] = gateNotes({ writes: held(), reads: { held: false } });
  assert.equal(more.length, 0);
  assert.match(note.text, /^Writes are held .*node c3/);
  const both = gateNotes({ writes: held({ overdue: true }), reads: held() });
  assert.match(both[0].text, /^ALARM: writes are held/);
  assert.equal(both.length, 2);
  ok("a hold names its node, and an overdue one is an alarm");
}

console.log("storegate.test.mjs — all assertions passed");
