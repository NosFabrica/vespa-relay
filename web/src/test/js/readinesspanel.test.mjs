// The readiness panel's one slot, written by the background check and by "read my lists": whoever
// started last owns it, and a sign-out owns it over both. The panel, the relay and the sync are fakes.
import "./clock.mjs";
import assert from "node:assert/strict";

const ME = "a".repeat(64);
/** An element the panel's markup names: enough of one to be clicked and read. */
class El {
  value = ""; dataset = {}; on = {}; hidden = false;
  addEventListener(type, f) { this.on[type] = f; }
  setAttribute() {}
}
const panel = {
  hidden: true, html: "", els: {},
  get innerHTML() { return this.html; },
  set innerHTML(v) { this.html = v; this.els = {}; },
  querySelector(sel) {
    if (!this.html.includes(`class="${sel.slice(1)}`)) return null;
    const el = (this.els[sel] ??= new El());
    el.querySelector = (s) => this.querySelector(s);
    el.querySelectorAll = () => (this.html.includes('data-act="fetch"')
      ? [Object.assign((this.els.fetch ??= new El()), { dataset: { act: "fetch" } })] : []);
    return el;
  },
};
let holding = null;   // the named relay's answers wait here until let go
class FakeWS {
  static OPEN = 1;
  constructor(url) { this.url = url; this.readyState = 0; setTimeout(() => { this.readyState = 1; this.onopen?.(); }, 0); }
  say(msg) { this.onmessage?.({ data: JSON.stringify(msg) }); }
  send(text) {
    const [type, id] = JSON.parse(text);
    if (type !== "REQ") return;
    const end = () => this.say(["EOSE", id]);
    if (this.url.includes("named")) holding = end;
    else setTimeout(end, 0);
  }
  close() { this.readyState = 3; }
}
globalThis.WebSocket = FakeWS;
globalThis.location = { protocol: "https:", host: "relay.test" };
globalThis.window = { addEventListener: () => {} };
globalThis.document = { cookie: "", getElementById: (id) => (id === "readiness" ? panel : null) };
globalThis.localStorage = { getItem: () => null, setItem: () => {} };

const R = await import(new URL("../../main/resources/web/readiness.js", import.meta.url));
const wait = (ms = 40) => new Promise((r) => setTimeout(r, ms));
const startFetch = async () => {
  R.checkReadiness(ME, { force: true });
  await wait();
  assert.match(panel.html, /never seen your relay list/);
  panel.querySelector(".rdy");
  panel.querySelector(".rdy-field").value = "wss://named.example";
  panel.querySelector(".rdy").querySelectorAll()[0].on.click();
  await wait();
  assert.match(panel.html, /Connecting to|named\.example/);
};

// Signed out while the named relay was being read.
await startFetch();
R.clearReadiness();
assert.equal(panel.hidden, true);
holding();
await wait();
assert.equal(panel.hidden, true, "a read that finishes after sign-out does not bring the panel back");
assert.equal(panel.html, "");

// Put away by hand.
await startFetch();
panel.querySelector(".rdy-x").on.click();
holding();
await wait();
assert.equal(panel.hidden, true, "nor does one the reader dismissed");

// Left alone, it says what it found.
await startFetch();
holding();
await wait();
assert.match(panel.html, /Nothing of yours on named\.example/);

console.log("readinesspanel: a read nobody is waiting on paints nothing");
process.exit(0);
