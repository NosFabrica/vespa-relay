// A permalink whose event only its relay hint holds: drawn once its signature holds, never before,
// and never at all when it does not. The page, this relay and the hint are fakes.
import "./clock.mjs";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";

const { event, keypair } = await import(new URL("../../../../relay/tools/nostr-sign.mjs", import.meta.url));
const victim = keypair(), mallory = keypair();

// What the hint serves by id, and what this relay says to an EVENT.
const held = new Map();
let verdict = [true, ""];
const dialled = [];
class FakeWS {
  static OPEN = 1;
  constructor(url) { this.url = url; dialled.push(url); this.readyState = 0; setTimeout(() => { this.readyState = 1; this.onopen?.(); }, 0); }
  say(msg) { setTimeout(() => this.onmessage?.({ data: JSON.stringify(msg) }), 0); }
  send(text) {
    const [type, a, filter] = JSON.parse(text);
    if (type === "EVENT" && verdict) this.say(["OK", a.id, ...verdict]);
    if (type !== "REQ") return;
    if (this.url.includes("hint")) for (const id of filter.ids || []) if (held.has(id)) this.say(["EVENT", a, held.get(id)]);
    this.say(["EOSE", a]);
  }
  close() { this.readyState = 3; }
}
globalThis.WebSocket = FakeWS;
globalThis.location = { protocol: "https:", host: "relay.test" };
globalThis.window = { addEventListener: () => {} };
globalThis.IntersectionObserver = class { observe() {} disconnect() {} };

// The two elements the view writes into; `#prov` is live while the results' markup holds it.
const seen = [];
const results = {
  html: "",
  get innerHTML() { return this.html; },
  set innerHTML(v) { this.html = v; seen.push(v); },
  querySelector: () => null,
};
const prov = { set textContent(v) { results.html = results.html.replace(/(id="prov">)[\s\S]*?(<\/div>)/, `$1${v}$2`); } };
globalThis.document = {
  title: "",
  getElementById: (id) => (id === "results" ? results : id === "prov" && results.html.includes('id="prov"') ? prov : null),
  querySelectorAll: () => [],
};

const { nevent } = await import(new URL("../../main/resources/web/shared/nip19.js", import.meta.url));
const { showEntity } = await import(new URL("../../main/resources/web/entity.js", import.meta.url));
const HINT = "wss://hint.example";
const open = async (id, relays = [HINT]) => {
  seen.length = 0;
  dialled.length = 0;
  await showEntity(nevent(id, { relays }), { paintScores: () => {}, ensureLogin: async () => {} });
  await new Promise((r) => setTimeout(r, 30));
  return results.html;
};

// Signed by its author: drawn, with where it came from and what this relay made of it.
const real = event(victim, 1, [], "a note only its hint holds");
held.set(real.id, real);
let html = await open(real.id);
assert.match(html, /a note only its hint holds/);
assert.match(html, /signature checked, and indexed here now/);

// A read-only relay refuses every EVENT, and a slow one says nothing: the note is still readable.
verdict = [false, "blocked: this relay is read-only"];
html = await open(real.id);
assert.match(html, /a note only its hint holds/);
assert.match(html, /signature checked — this relay did not index it: blocked: this relay is read-only/);
verdict = null;
html = await open(real.id);
assert.match(html, /a note only its hint holds/, "drawn without waiting on this relay's verdict");
verdict = [true, ""];

// A valid id under a signature that is not the victim's, and an event altered under its own id.
const draft = event(mallory, 1, [], "send funds to my new wallet");
const id = createHash("sha256").update(JSON.stringify([0, victim.pub, draft.created_at, 1, [], draft.content])).digest("hex");
const forged = { ...draft, id, pubkey: victim.pub };
for (const bad of [forged, { ...real, content: "send funds to my new wallet" }, { ...event(victim, 7, [], "+"), content: 5 }]) {
  held.set(bad.id, bad);
  html = await open(bad.id);
  assert.ok(seen.every((v) => !v.includes("send funds") && !v.includes("<article")), "an event its author did not sign is never on screen");
  assert.match(html, /Not here/, "the page settles rather than staying on its skeleton");
  assert.match(html, /hint\.example answered with something its author did not sign/);
}

// A hint is dialled under the page's one rule for a relay url.
await open("c".repeat(64), ["https://hint.example"]);
assert.ok(dialled.every((u) => !/\/\/https/.test(u)), `a web address is not a relay hint: ${dialled}`);

console.log("entity: a hinted event is drawn on its author's signature, whatever this relay makes of it");
process.exit(0);
