// Trust scores, as the active lens sees them. The chip on a face reads through the same key that
// ranks the results. Read anonymously: a score is a fact about a subject, and the authenticated
// socket is gated.

import { refConn } from "./shared/conn.js";
import { providersFor } from "./shared/providers.js";

export class TrustScores {
  known = new Map();     // pubkey -> number | null (null = no score)
  readFor = null;        // whose lens `known` was built for
  reading = new Set();   // pubkeys whose rank read is in flight under that lens

  /**
   * [lens] is whose web of trust is in force now, or null, and [borrowed] whether that is somebody
   * the reader picked. [connect] and [providers] are the page's own unless a test says otherwise.
   */
  constructor({ lens, borrowed, connect = refConn, providers = providersFor }) {
    this.lens = lens;
    this.borrowed = borrowed;
    this.connect = connect;
    this.providers = providers;
  }

  /** The score for [pk]: a number, null for none, undefined for not read. */
  of(pk) { return this.known.get(pk); }

  /** Drop every score, so the next paint reads them again. */
  forget() { this.known.clear(); this.readFor = null; }

  /**
   * Fill in any score chips currently on the page. The provenance row makes the same kind 30382
   * read; docs/decisions/web-app.md says why the two stay apart. Every exit paints, even with
   * nothing to say: the search field's chips outlive every search.
   */
  paint = async () => {
    const lens = this.lens();
    if (this.readFor !== lens) { this.known.clear(); this.reading = new Set(); this.readFor = lens; }
    const chips = [.../** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll(".score-chip[data-pk]"))];
    if (!chips.length) return;
    // Every rank service the observer trusts, in their order; a `followers` service cannot rank.
    const svc = lens ? (await this.providers(lens)).get("30382:rank") || [] : [];
    // A lens change while the services were read belongs to the newer call, which paints the chips.
    if (this.readFor !== lens) return;
    // Nobody to rank by, or a lens that ranks nothing: answered, with no number.
    if (!svc.length) { this.draw(chips); return; }
    // A pubkey another call is already reading is painted when that read lands.
    const pending = this.reading;
    const need = [...new Set(chips.map(c => c.dataset.pk))].filter(pk => !this.known.has(pk) && !pending.has(pk));
    for (const pk of need) pending.add(pk);
    try { await this.read(lens, svc, need); } finally { for (const pk of need) pending.delete(pk); }
    if (this.readFor !== lens) return;
    // The chips on the page now, which a re-render while the read was out has replaced.
    this.draw([...document.querySelectorAll(".score-chip[data-pk]")]);
  };

  /** Read the rank cards for [need] under [lens] into `known`. */
  async read(lens, svc, need) {
    const batches = [];
    for (let i = 0; i < need.length; i += 100) batches.push(need.slice(i, i + 100));
    const conn = batches.length ? await this.connect().catch(() => null) : null;
    const reads = await Promise.all(batches.map((batch) =>
      // A failed read leaves this batch unknown: an empty array is not complete.
      (conn ? conn.req({ kinds: [30382], authors: svc, "#d": batch, limit: batch.length * svc.length }) : Promise.resolve([]))
        .catch(() => [])));
    // The lens changed while these were in flight; filing them under the new lens would be permanent.
    if (this.readFor !== lens) return;
    // By service priority, not arrival: `authors` is an OR, so two services' cards interleave.
    const priority = new Map(svc.map((pk, i) => [pk, i]));
    for (let i = 0; i < batches.length; i++) {
      const batch = batches[i], evs = reads[i];
      const seen = new Set();
      const from = new Map();                       // d -> the rank of the service that supplied it
      for (const ev of evs) {
        const d = (ev.tags || []).find(t => t?.[0] === "d")?.[1];
        const rank = (ev.tags || []).find(t => t?.[0] === "rank")?.[1];
        if (!d) continue;
        seen.add(d);
        const pri = priority.has(ev.pubkey) ? priority.get(ev.pubkey) : Number.MAX_SAFE_INTEGER;
        if (from.has(d) && from.get(d) <= pri) continue;
        from.set(d, pri);
        this.known.set(d, rank == null ? null : Number(rank));
      }
      // "No card for this pubkey" is a fact only after EOSE; a null cached here is permanent for the lens.
      if (evs.complete === true) for (const pk of batch) if (!seen.has(pk)) this.known.set(pk, null);
    }
  }

  /** The chips themselves, from whatever is known now. */
  draw(chips) {
    for (const c of chips) {
      const v = this.known.get(c.dataset.pk);
      if (v == null || Number.isNaN(v)) { c.textContent = ""; c.classList.remove("on"); c.removeAttribute("title"); continue; }
      c.textContent = v;
      c.classList.add("on");
      c.title = `trust ${v} — as ${this.borrowed() ? "the observer you are viewing as" : "you"} rank them`;
    }
  }
}
