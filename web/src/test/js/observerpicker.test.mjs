// "Ranking as": the observer list, which must be whole before it is kept, and the keyboard's way
// through it. The five elements are fakes that hold what a listbox needs.
import "./clock.mjs";
import assert from "node:assert/strict";

globalThis.location = { protocol: "https:", host: "relay.test" };
globalThis.window = { addEventListener: () => {} };
const { ObserverPicker } = await import(new URL("../../main/resources/web/observerpicker.js", import.meta.url));
const { profiles } = await import(new URL("../../main/resources/web/shared/profiles.js", import.meta.url));
const { popupRow } = await import(new URL("../../main/resources/web/cards.js", import.meta.url));

class El {
  attrs = {}; on = {}; value = ""; textContent = ""; rows = []; html = "";
  classes = new Set();
  classList = { toggle: (c, on) => (on ? this.classes.add(c) : this.classes.delete(c)) };
  addEventListener(type, f) { this.on[type] = f; }
  fire(type, e = {}) { const ev = { prevented: false, preventDefault() { this.prevented = true; }, ...e }; this.on[type]?.(ev); return ev; }
  setAttribute(k, v) { this.attrs[k] = v; }
  removeAttribute(k) { delete this.attrs[k]; }
  get innerHTML() { return this.html; }
  set innerHTML(v) {
    this.html = v;
    this.rows = [...v.matchAll(/<li id="([^"]+)" data-i="(\d+)" role="option"[^>]*>([^<]*)</g)].map((m) => {
      const row = new El();
      Object.assign(row, { id: m[1], dataset: { i: m[2] }, textContent: m[3], scrolled: 0, scrollIntoView() { this.scrolled++; } });
      return row;
    });
  }
  querySelectorAll() { return this.rows; }
}
const ALICE = "a".repeat(64), BOB = "b".repeat(64);
const answer = (evs, complete = true) => Object.assign([...evs], { complete });
const lists = [ALICE, BOB].map((pubkey, i) => ({ id: String(i).repeat(64), kind: 10040, pubkey, tags: [], content: "", created_at: 1 }));
const faces = [[ALICE, "alice"], [BOB, "bob <b>"]].map(([pubkey, name], i) => (
  { id: String(i + 4).repeat(64), kind: 0, pubkey, tags: [], content: JSON.stringify({ name }), created_at: 1 }));

function rig(req) {
  const els = Object.fromEntries(["box", "current", "input", "list", "reset"].map((k) => [k, new El()]));
  const t = { ...els, asks: 0, picked: 0 };
  t.picker = new ObserverPicker(els, {
    connect: async () => ({ req: async (f) => { if (f.kinds[0] === 10040) t.asks++; return req(f, t.asks); } }),
    reader: () => null, changed: () => {}, picked: () => { t.picked++; },
  });
  t.press = (key) => t.input.fire("keydown", { key });
  return t;
}
const settle = () => new Promise((r) => setTimeout(r, 5));
const whole = (f) => answer(f.kinds[0] === 10040 ? lists : faces);

// A list of observers cut short is retried, from the field or from the note that says to; a finished one is kept.
for (const press of [(t) => t.input.fire("click"), (t) => t.list.fire("click", { target: { closest: () => null } })]) {
  const t = rig((f, n) => (n === 1 && f.kinds[0] === 10040 ? answer([], false) : whole(f)));
  t.input.fire("focus");
  await settle();
  assert.match(t.list.innerHTML, /did not answer in time/, "a partial answer is not \"no observer matches\"");
  press(t);
  assert.match(t.list.innerHTML, /loading/, "a press retries");
  await settle();
  assert.deepEqual(t.list.rows.map((r) => r.textContent), ["alice", "bob &lt;b&gt;"]);
  t.picker.close();
  t.input.fire("focus");
  await settle();
  assert.equal(t.asks, 2, "a list that loaded whole is not asked for again");
}

// A name read cut short hides nobody: the observer is listed by key, and the next opening asks again.
{
  const t = rig((f, n) => (n === 1 && f.kinds[0] === 0 ? answer(faces.slice(0, 1), false) : whole(f)));
  profiles.clear();
  t.input.fire("focus");
  await settle();
  assert.equal(t.list.rows.length, 2);
  assert.equal(t.list.rows[0].textContent, "alice");
  assert.match(t.list.rows[1].textContent, /^npub1/);
  t.input.fire("input");
  await settle();
  assert.equal(t.asks, 1, "typing does not ask again");
  t.picker.close();
  t.input.fire("focus");
  await settle();
  assert.deepEqual(t.list.rows.map((r) => r.textContent), ["alice", "bob &lt;b&gt;"]);
  assert.equal(t.asks, 2);
}

// The keyboard alone picks, and says where it is as it goes.
{
  const t = rig(whole);
  t.input.fire("focus");
  await settle();
  assert.equal(t.input.attrs["aria-expanded"], "true");
  assert.equal(t.press("ArrowDown").prevented, true);
  assert.equal(t.input.attrs["aria-activedescendant"], t.list.rows[0].id);
  assert.equal(t.list.rows[0].attrs["aria-selected"], "true");
  assert.ok(t.list.rows[0].classes.has("active") && t.list.rows[0].scrolled);
  t.press("ArrowUp");
  assert.equal(t.input.attrs["aria-activedescendant"], t.list.rows[1].id, "up from the first wraps to the last");
  assert.equal(t.list.rows[0].attrs["aria-selected"], "false");
  t.press("Enter");
  assert.equal(t.picker.viewingAs, BOB);
  assert.equal(t.current.textContent, "bob <b>");
  assert.equal(t.picked, 1);
  assert.equal(t.input.attrs["aria-expanded"], "false");
  assert.equal(t.input.attrs["aria-activedescendant"], undefined);
  assert.equal(t.press("Enter").prevented, false, "Enter with nothing picked is not this list's");
  t.press("ArrowDown");
  assert.equal(t.picker.open, true, "an arrow reopens the list");
  t.input.value = "ali";
  t.input.fire("input");
  assert.deepEqual(t.list.rows.map((r) => r.textContent), ["alice"]);
  assert.equal(t.picker.close(), true);
  assert.equal(t.picker.close(), false, "Escape after the list is shut is the panel's");
  t.reset.fire("click");
  assert.equal(t.picker.viewingAs, null);
}

// A list that lands after the reader moved on stays put away.
{
  const t = rig(whole);
  t.input.fire("focus");
  t.input.fire("blur");
  await settle();
  assert.equal(t.list.innerHTML, "");
}

// The type-ahead's rows are pointed at the same way, so each carries an id of its own.
const note = { id: "1".repeat(64), kind: 1, pubkey: ALICE, tags: [], content: "x", created_at: 1 };
assert.match(popupRow(note, 3), /id="popup-opt-3"[^>]*role="option"[^>]*aria-selected="false"/);

console.log("observerpicker: kept only when whole, and the keyboard can pick");
process.exit(0);
