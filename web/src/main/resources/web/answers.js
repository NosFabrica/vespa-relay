// One ask and the list it draws, for each view that has one: the results, the type-ahead, the feed
// and its preview. Each owns a state object from noAnswer(); an answer whose `requestId` has moved
// on paints nothing.

import { drained } from "./paging.js";

/**
 * A view's answer before anything has been asked. `hitsFor` is the text `hits` answers; the box may
 * say something else by now.
 */
export const noAnswer = () => ({
  requestId: 0, hits: [], hitsFor: null, lastMs: null, loading: false, error: null, complete: true,
});

/** Forget an answer without drawing anything: a view that is being left. */
export function forget(st) {
  st.requestId++;
  st.hits = []; st.hitsFor = null; st.error = null; st.loading = false;
}

/** Whether the list already on screen survives the wait for the next answer. */
export const REPLACE = false, KEEP = true;

/**
 * One ask, rendered. `st` is the state it drives; `fetch` is a thunk. The stale-answer guard,
 * the timing, the skeleton and the late repaints are the same for every caller. Whether this
 * answer is the one on screen: a superseded search must not page.
 */
export async function run(st, fetch, keep, render) {
  const myId = ++st.requestId;
  st.running = myId;
  st.loading = true; st.error = null;
  if (!keep) { st.hits = []; st.hitsFor = null; }
  render();
  const t0 = performance.now();
  let late = [];
  try {
    const found = await fetch();
    if (myId !== st.requestId) return superseded(st, myId);
    // The feed's `hitsFor` is null, so focus can never reopen the popup on it.
    st.hits = found.events; st.hitsFor = found.text ?? null;
    // What the pager needs: how far this ask reached, and whether the relay ran out first (EOSE,
    // not our own timeout). Only an ask that named its limit gets the second half.
    st.complete = found.complete !== false;
    if (found.asked != null) {
      st.asked = found.asked;
      st.exhausted = drained({ complete: st.complete, got: found.got ?? found.events.length, asked: found.asked, added: found.events.length });
    }
    // After the guard: the row seed replaces rather than adds. See rowSeed.
    late = [found.names, found.groups, ...(found.row ? found.row() : []), found.parents].filter(Boolean);
  } catch (e) {
    if (myId !== st.requestId) return superseded(st, myId);
    st.error = e.message || String(e); st.hits = []; st.hitsFor = null;
  }
  st.lastMs = Math.round(performance.now() - t0); st.loading = false;
  render();
  paintLate(st, myId, late, render);
  return myId === st.requestId;
}

/**
 * A run whose answer was dropped. A bump from outside run() starts no ask, so the last run to
 * start still owns `loading` and clears it; otherwise the popup queues behind it forever.
 */
function superseded(st, myId) {
  if (st.running === myId) st.loading = false;
  return false;
}

/**
 * The lookups that land after the list, each painting when it arrives and only if it learned
 * something. Skipped while a raw event is expanded, since a re-render would collapse it.
 */
export function paintLate(st, myId, late, render) {
  for (const lookup of late) {
    lookup.then((learned) => {
      if (learned && myId === st.requestId) repaintSoon(st, myId, render);
    }).catch(() => {});
  }
}

let beside = () => {};
/** What else is named from the same caches, repainted with every late landing: the search field's chips. */
export function repaintWith(f) { beside = f; }

// render -> the answer it last landed for; lookups that land within a frame share one repaint.
const lateRepaints = new Map();
function repaintSoon(st, myId, render) {
  const queued = lateRepaints.has(render);
  lateRepaints.set(render, { st, myId });
  if (queued) return;
  requestAnimationFrame(() => {
    const last = lateRepaints.get(render);
    lateRepaints.delete(render);
    if (last.myId !== last.st.requestId) return;
    beside();
    if (document.querySelector(".raw-body:not([hidden])")) return;
    render();
  });
}
