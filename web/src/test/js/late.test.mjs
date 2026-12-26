// What lands after a list is drawn: a rank read is not asked again while it is out, and the
// lookups that land together repaint the list once.
import assert from "assert";

globalThis.location = { protocol: "http:", host: "localhost:7787" };
globalThis.window = { addEventListener: () => {} };
const { paintLate, repaintWith } = await import(new URL("../../main/resources/web/answers.js", import.meta.url));
const { TrustScores } = await import(new URL("../../main/resources/web/scores.js", import.meta.url));

const pk = (c) => c.repeat(64);
let chips = [];
globalThis.document = { querySelectorAll: () => chips, querySelector: () => null };
const asked = [];
const answers = [];
const cards = (filter, rank) =>
  Object.assign(filter["#d"].map((d) => ({ pubkey: filter.authors[0], tags: [["d", d], ["rank", rank]] })), { complete: true });
const { paint: paintScores } = new TrustScores({
  lens: () => pk("f"), borrowed: () => false,
  providers: async () => new Map([["30382:rank", [pk("s")]]]),
  connect: async () => ({
    req: (filter) => {
      asked.push(...filter["#d"]);
      return new Promise((resolve) => answers.push(() => resolve(cards(filter, "7"))));
    },
  }),
});

const chip = (p) => ({ dataset: { pk: p }, textContent: "", classList: { add() {}, remove() {} }, removeAttribute() {} });
const flush = () => new Promise((r) => setTimeout(r, 0));

// Every paintList calls paintScores; three in a row while the first read is out ask once.
chips = [chip(pk("a")), chip(pk("b"))];
const first = paintScores();
await flush();
chips = [chip(pk("a")), chip(pk("b"))];   // the list re-rendered under the read
const second = paintScores(), third = paintScores();
await flush();
assert.deepStrictEqual(asked.sort(), [pk("a"), pk("b")], "a pubkey whose rank is being read is not asked again");
answers.splice(0).forEach((f) => f());
await Promise.all([first, second, third]);
assert.deepStrictEqual(chips.map((c) => c.textContent), [7, 7], "the chips drawn while the read was out are the ones painted");
asked.length = 0;
chips = [chip(pk("a")), chip(pk("c"))];
const fourth = paintScores();
await flush();
assert.deepStrictEqual(asked, [pk("c")], "a landed read is not in flight any more, and a known score is not re-read");
answers.splice(0).forEach((f) => f());
await fourth;

// The lookups that land in one frame are one repaint.
const frames = [];
globalThis.requestAnimationFrame = (f) => frames.push(f);
let beside = 0;
repaintWith(() => beside++);
const st = { requestId: 1 };
let renders = 0;
const draw = () => renders++;
paintLate(st, 1, [Promise.resolve(2), Promise.resolve(1), Promise.resolve(0), Promise.resolve(5)], draw);
await flush();
assert.strictEqual(frames.length, 1, "one repaint is queued for the frame");
frames.splice(0).forEach((f) => f());
assert.strictEqual(renders, 1);
assert.strictEqual(beside, 1, "the search field is named from the same caches");

// A newer answer drops the old one's repaint, and its own landing still paints.
paintLate(st, 1, [Promise.resolve(1)], draw);
await flush();
st.requestId = 2;
paintLate(st, 2, [Promise.resolve(1)], draw);
await flush();
frames.splice(0).forEach((f) => f());
assert.strictEqual(renders, 2, "the landing for the current answer is drawn");

// A lens switched while the first call was still reading its services must not leave the second
// call believing the first is reading for it.
{
  const services = new Map();
  const asks = [];
  let lens = pk("1");
  const { paint } = new TrustScores({
    lens: () => lens, borrowed: () => true,
    providers: (observer) => new Promise((resolve) => services.set(observer, (keys) => resolve(new Map([["30382:rank", keys]])))),
    connect: async () => ({ req: async (filter) => { asks.push(...filter["#d"]); return cards(filter, "9"); } }),
  });
  chips = [chip(pk("a"))];
  const old = paint();
  await flush();
  lens = pk("2");
  const current = paint();
  await flush();
  services.get(pk("1"))([pk("s")]);
  await flush();
  services.get(pk("2"))([pk("t")]);
  await Promise.all([old, current]);
  assert.deepStrictEqual(asks, [pk("a")], "the new lens asked nothing: the old call claimed its pubkey");
  assert.strictEqual(chips[0].textContent, 9, "the chip under the new lens stayed blank");
}

console.log("late: one rank read per pubkey in flight, and one repaint per frame of landings");
