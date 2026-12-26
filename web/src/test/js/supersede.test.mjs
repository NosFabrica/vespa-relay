// A dropped answer must leave its view's state consistent: run() superseded from outside
// clears `loading`, and a widening begun before a reset writes nothing.
import assert from "assert";

const paging = await import(new URL("../../main/resources/web/paging.js", import.meta.url));
const { noAnswer, run } = await import(new URL("../../main/resources/web/answers.js", import.meta.url));
const { noPages, Pager } = await import(new URL("../../main/resources/web/pager.js", import.meta.url));

globalThis.document = { querySelector: () => null };
globalThis.history = { replaceState: () => {} };
const s = { ...noAnswer(), ...noPages() };
let renders = 0;
const pager = new Pager(s, { render: () => renders++, repaint: () => {}, url: () => "/" });

function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}
const answer = (n) => ({ events: Array.from({ length: n }, (_, i) => ({ id: String(i).padStart(64, "0") })), complete: true });
const tick = () => new Promise((r) => setTimeout(r, 0));

// A view change bumps the popup's requestId without starting a run of its own.
const pop = noAnswer();
let d = deferred();
let p = run(pop, () => d.promise, true, () => {});
assert.strictEqual(pop.loading, true);
pop.requestId++;
d.resolve(answer(3));
assert.strictEqual(await p, false, "a superseded run is not live");
assert.strictEqual(pop.loading, false, "…and does not leave the popup loading forever");
assert.deepStrictEqual(pop.hits, [], "…nor paint its answer");

// Superseded by a newer run: that run owns `loading` until it lands.
const first = deferred(), second = deferred();
const p1 = run(pop, () => first.promise, true, () => {});
const p2 = run(pop, () => second.promise, true, () => {});
first.resolve(answer(1));
assert.strictEqual(await p1, false);
assert.strictEqual(pop.loading, true, "the newer run is still in flight");
second.resolve(answer(2));
assert.strictEqual(await p2, true);
assert.strictEqual(pop.loading, false);
assert.strictEqual(pop.hits.length, 2, "the newer answer is the one drawn");

// The same for a run that fails after it was superseded.
d = deferred();
p = run(pop, () => d.promise.then(() => { throw new Error("closed"); }), true, () => {});
pop.requestId++;
d.resolve();
assert.strictEqual(await p, false);
assert.strictEqual(pop.loading, false);
assert.strictEqual(pop.error, null, "a superseded failure is not this view's error");

// A widening in flight across a reset: the old one lands short and must not mark the new view's
// list exhausted, shrink `asked`, or free the flag the new widening holds.
function viewOnPage1(ask) {
  pager.reset();
  s.more = ask; s.page = 1; s.asked = paging.askLimit(0); s.hits = answer(paging.askLimit(0)).events; s.error = null;
}
const old = deferred(), cur = deferred();
viewOnPage1(() => old.promise);
const oldRun = pager.preload();
assert.strictEqual(s.preloading, true);
viewOnPage1(() => cur.promise);
const curRun = pager.preload();
assert.strictEqual(s.preloading, true, "the new view widens");
old.resolve(answer(0));
await oldRun; await tick();
assert.strictEqual(s.exhausted, false, "a stale short answer must not end the new list");
assert.strictEqual(s.asked, paging.askLimit(0), "…nor move its pager");
assert.strictEqual(s.preloading, true, "…nor free the flag the new widening holds");
cur.resolve(answer(paging.askLimit(1)));
await curRun; await tick();
assert.strictEqual(s.asked, paging.askLimit(1), "the current widening lands");
assert.strictEqual(s.preloading, false);

// A reader past the buffer is shown the page when it lands, without a new search: requestId is what
// every in-flight lookup checks itself against, and bumping it would drop their answers.
{
  viewOnPage1(async (want) => answer(want));
  s.page = paging.pageCount(s.hits);
  const { requestId } = s;
  renders = 0;
  await pager.preload();
  assert.strictEqual(s.requestId, requestId, "a widening must not invalidate the answer it extends");
  assert.ok(renders >= 1, "the page they were waiting on is drawn");
  assert.strictEqual(s.exhausted, false);
}

// Exhaustion is the relay's count, not what survived the page's own de-duplication.
{
  viewOnPage1(async (want) => ({ ...answer(want - 5), got: want }));
  await pager.preload();
  assert.strictEqual(s.exhausted, false, "a full answer that de-duplicated short is not the end");
  await run(s, async () => ({ ...answer(30), got: 40, asked: 40 }), false, () => {});
  assert.strictEqual(s.exhausted, false, "…nor is a full first answer");
  await run(s, async () => ({ ...answer(30), got: 30, asked: 40 }), false, () => {});
  assert.strictEqual(s.exhausted, true);
}

// Turning clamps to what there is, says whether it moved, and a page that stopped existing is left.
{
  pager.reset();
  Object.assign(s, { hits: answer(paging.PAGE_SIZE + 3).events, exhausted: true, error: null });
  assert.strictEqual(pager.turn(NaN), false, "a disabled button carries no page");
  assert.strictEqual(pager.turn(9), true);
  assert.strictEqual(s.page, 1);
  assert.strictEqual(pager.turn(1), false);
  assert.strictEqual(pager.range(s.hits.slice(paging.PAGE_SIZE)), `${paging.PAGE_SIZE + 1}–${paging.PAGE_SIZE + 3} of ${paging.PAGE_SIZE + 3}`);
  assert.match(pager.html(), /aria-current="page"[^>]*>2</);
  s.page = 7;
  assert.strictEqual(pager.settle(), true);
  assert.strictEqual(s.page, 1, "a page past the end lands on the last one there is");
  assert.strictEqual(pager.settle(), false);
}

console.log("supersede: a dropped run clears its loading, and a widening from an older view writes nothing");
