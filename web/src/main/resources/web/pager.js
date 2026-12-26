// The results view's pages: which slice of the answer is on screen, the buttons under it, and the
// pages fetched ahead of the reader. The arithmetic is paging.js's; app.js draws the cards.

import { paintLate } from "./answers.js";
import { MAX_ASK, PAGE_SIZE, askLimit, canGrow, covered, drained, lastPage, mergePages, pageCount, pageOf } from "./paging.js";

/** The pager's facts, beside the answer they are about. */
export const noPages = () => ({
  page: 0,           // the slice of it on screen, 0-based
  asked: 0,          // the prefix the last ask named; what canGrow() measures against
  exhausted: false,  // the relay proved there is nothing past what we hold (paging.js's drained)
  more: null,        // this view's query, re-askable at a longer limit; null on a view that cannot page
  preloading: false, // one widening ask at a time
  pages: 0,          // bumped by reset(); a widening begun before it writes nothing
});

export class Pager {
  /** Over the view state [s]: [render] draws the page and [repaint] the buttons alone; [url] names where it is. */
  constructor(s, { render, repaint, url }) {
    this.s = s;
    this.render = render;
    this.repaint = repaint;
    this.url = url;
  }

  /** Where the page on screen sits in the answer. The denominator appears only once `exhausted` says so. */
  range(shown) {
    const s = this.s;
    const total = s.hits.length;
    // The reader outran the preload; the page they asked for is in flight.
    if (!shown.length) return `page ${s.page + 1}`;
    // A plain count beside a live Next button would claim to hold the whole answer.
    if (!lastPage(s.hits, s)) return `${total} result${total === 1 ? "" : "s"}`;
    const from = s.page * PAGE_SIZE + 1;
    return `${from}–${from + shown.length - 1}${s.exhausted ? ` of ${total}` : ""}`;
  }

  /**
   * Back, the pages held, and forward. Numbers rather than infinite scroll so Back can return to
   * a place (`?page=`). The page past the buffer is "…", one we can ask for but do not hold.
   */
  html() {
    const s = this.s;
    const loaded = pageCount(s.hits);
    const last = lastPage(s.hits, s);
    const btn = (page, label, cls, on, extra = "") =>
      `<button type="button" class="pg${cls}"${on ? ` data-page="${page}"` : " disabled"}${extra}>${label}</button>`;
    const note = !s.exhausted && !canGrow(s.asked)
      ? `<div class="pg-note">${MAX_ASK} results deep is as far as this page follows a ranking. ` +
        `Narrow the search — a word, a <code>from:</code>, a date — to see past it.</div>`
      : "";
    // One page and nothing behind it is furniture; the note cannot be up yet.
    if (last <= 0) return "";
    const cells = [];
    for (let i = 0; i <= last; i++) {
      const here = i === s.page;
      cells.push(btn(i, i < loaded ? String(i + 1) : "…", here ? " on" : "",
                     true, here ? ' aria-current="page"' : ""));
    }
    return `<nav class="pager" aria-label="Result pages">` +
      btn(s.page - 1, "‹ Prev", " pg-nav", s.page > 0) +
      `<div class="pg-nums">${cells.join("")}</div>` +
      btn(s.page + 1, "Next ›", " pg-nav", s.page < last) +
      `</nav>` + note;
  }

  /** Move to page [n], clamped to what there is. Whether it moved: a disabled button carries no page. */
  turn(n) {
    if (!Number.isInteger(n)) return false;
    const want = Math.max(0, Math.min(n, lastPage(this.s.hits, this.s)));
    if (want === this.s.page) return false;
    this.s.page = want;
    return true;
  }

  /**
   * Land the reader on the last page there is when the one they asked for stopped existing.
   * Returns whether it moved, because moving is a repaint the caller owes. replaceState:
   * pushing would leave a phantom entry at the same page.
   */
  settle() {
    const s = this.s;
    const end = lastPage(s.hits, s);
    if (s.page <= end) return false;
    s.page = end;
    history.replaceState(null, "", this.url());
    return true;
  }

  /**
   * The three pages ahead of the one on screen, fetched before anybody asks: the ask that reaches
   * page four is the one that reached page one, only longer. It does not bump requestId: the
   * first ask's late lookups must still land.
   */
  async preload() {
    const s = this.s;
    if (!s.more || s.preloading || s.exhausted || s.error) return;
    if (covered(s.hits, s.page) || !canGrow(s.asked)) return;
    const want = askLimit(s.page);
    if (want <= s.asked) return;
    const myId = s.requestId;
    const gen = s.pages;
    const ask = s.more;
    // Only the success path asks again; an error that re-kicked would loop.
    let again = false;
    s.preloading = true;
    try {
      const found = await ask(want);
      if (myId !== s.requestId || gen !== s.pages) return;
      const grown = mergePages(s.hits, found.events);
      // Did the reader outrun us? Asked of the old buffer.
      const waiting = !pageOf(s.hits, s.page).length;
      // What the reader is looking at before the fold; a part page can fill up.
      const wasOnScreen = pageOf(s.hits, s.page).map((e) => e.id).join();
      let moved = false;
      s.exhausted = drained({
        complete: found.complete, got: found.got ?? found.events.length, asked: want, added: grown.length - s.hits.length,
      });
      s.asked = want;
      s.hits = grown;
      moved = this.settle();
      // A preload lands under the reader, so an open json panel is kept unless the page on screen changed.
      const sameCards = wasOnScreen === pageOf(s.hits, s.page).map((e) => e.id).join();
      if (moved || waiting || !sameCards) {
        if (moved || waiting || !document.querySelector(".raw-body:not([hidden])")) this.render();
        else this.repaint();
      } else this.repaint();
      paintLate(s, myId, [found.names, found.groups, ...(found.row ? found.row() : []), found.parents].filter(Boolean), this.render);
      again = true;
    } catch (e) {
      // A failed widening is not a failed search; nothing is marked exhausted, so Next tries again.
    } finally {
      // After a reset the flag belongs to the newer view's widening, if one started.
      if (gen === s.pages) s.preloading = false;
    }
    // Once more, in case the reader moved during the round trip; each pass asks for strictly more, so
    // this terminates.
    if (again && myId === s.requestId && gen === s.pages) this.preload();
  }

  /** The pager, back to a view that has no pages: the hero, the feed, an entity. */
  reset() {
    const s = this.s;
    s.page = 0; s.asked = 0; s.exhausted = false; s.more = null; s.preloading = false; s.pages++;
  }
}
