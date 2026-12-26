// "Ranking as": whose web of trust the page reads the index through, and the filterable list that
// picks them. Only a pubkey with a kind 10040 can rank anything; the set is small, so it is
// fetched whole on first use and filtered by name here.

import { esc } from "./shared/format.js";
import { markActive, wrapIndex } from "./shared/listbox.js";
import { npub, shortNpub } from "./shared/nip19.js";
import { displayName, enrichProfiles, profiles, seedProfiles } from "./shared/profiles.js";

/** The rows one list draws; past this the reader types. */
const MAX_ROWS = 50;

export class ObserverPicker {
  /** The observer picked, hex, or null for the reader's own lens. */
  viewingAs = null;
  known = null;     // [{pubkey, name, nip05}] once every kind 10040 was read
  named = false;    // every name was read too; opening the list asks again until then
  loading = null;   // the load under way, shared by every focus that waits on it
  failed = false;   // the last load did not finish; opening the list again retries
  open = false;
  rows = [];
  active = null;

  /**
   * The five elements, then the page's side: [connect] opens an anonymous connection, since the
   * lenses on offer must not be personalised; [reader] is whoever is signed in, or null;
   * [changed] hears any change of lens and [picked] one the reader made here.
   */
  constructor({ box, current, input, list, reset }, { connect, reader, changed, picked }) {
    this.box = box;
    this.current = current;
    this.input = input;
    this.list = list;
    this.connect = connect;
    this.reader = reader;
    this.changed = changed;
    this.picked = picked;
    input.addEventListener("focus", () => this.show());
    // A press on the field already focused reopens the list, or retries a load that failed.
    input.addEventListener("click", () => { if (!this.open || this.failed) this.show(); });
    input.addEventListener("input", () => this.show());
    input.addEventListener("keydown", (e) => this.key(e));
    input.addEventListener("blur", () => this.close());
    // Focus stays in the field through a press on a row, or the blur would take the row away first.
    list.addEventListener("mousedown", (e) => e.preventDefault());
    list.addEventListener("click", (e) => {
      const row = e.target.closest('[role="option"]');
      if (row) this.pick(this.rows[Number(row.dataset.i)]);
      else if (this.failed) this.show();
    });
    reset.addEventListener("click", () => this.pick(null));
  }

  /** Who the lens is, as the widget names them. */
  get label() { return this.current.textContent; }

  /** The lens and its widget, with no search behind it; a history restore runs its own. */
  apply(pubkey, name) {
    this.viewingAs = pubkey;
    this.box.classList.toggle("active", !!pubkey);
    // "me" only when there is a me; signed out with nobody picked says "nobody".
    this.current.textContent = pubkey ? (name || shortNpub(pubkey)) : this.reader() ? "me" : "nobody";
    this.input.value = "";
    this.close();
    this.changed();
  }

  /** The widget again under the same lens, for when who the reader is has changed. */
  refresh() { this.apply(this.viewingAs, this.label); }

  /** apply(), with the name filled in after the fact so a restore never waits on it. */
  restore(pubkey) {
    this.apply(pubkey, null);
    if (!pubkey) return;
    enrichProfiles([pubkey]).then(() => {
      const name = displayName(profiles.get(pubkey));
      if (name && this.viewingAs === pubkey) { this.current.textContent = name; this.changed(); }
    }).catch(() => {});
  }

  /** The reader's own choice: [row] of the list, or null for back to themselves. */
  pick(row) {
    this.apply(row ? row.pubkey : null, row ? this.nameOf(row) : null);
    this.picked();
  }

  /** Put the list away. Whether it was up, so one Escape closes one thing. */
  close() {
    const was = this.open;
    this.open = false;
    this.active = null;
    this.rows = [];
    this.list.innerHTML = "";
    this.input.setAttribute("aria-expanded", "false");
    this.input.removeAttribute("aria-activedescendant");
    return was;
  }

  show() {
    const opening = !this.open;
    this.open = true;
    this.active = null;
    if (!this.known || (opening && !this.named)) this.load().then(() => { if (this.open) this.render(); });
    this.render();
  }

  /**
   * Every observer and their names. Nothing is kept of a list of observers cut short: it would
   * otherwise be the whole list until a reload. A name not read costs only itself.
   */
  load() {
    this.loading ??= (async () => {
      this.failed = false;
      const conn = await this.connect();
      const lists = await conn.req({ kinds: [10040], limit: 2000 });
      if (lists.complete !== true) throw new Error("the relay did not finish answering");
      const keys = [...new Set(lists.map((e) => e.pubkey))];
      // The chunks are one question, so they go out together.
      const chunks = [];
      for (let i = 0; i < keys.length; i += 200) chunks.push(keys.slice(i, i + 200));
      const answers = await Promise.all(chunks.map((c) => conn.req({ kinds: [0], authors: c, limit: c.length })));
      seedProfiles(answers.flat());
      this.named = answers.every((a) => a.complete === true);
      this.known = keys.map((pubkey) => {
        const p = profiles.get(pubkey);
        return { pubkey, name: displayName(p), nip05: (p?.nip05 || "").trim() };
      }).sort((a, b) => (a.name || "\uffff").localeCompare(b.name || "\uffff"));
    })().catch(() => { this.failed = true; }).finally(() => { this.loading = null; });
    return this.loading;
  }

  /** Name, else nip05, else a short npub. Never the hex. */
  nameOf(o) { return o.name || o.nip05 || shortNpub(o.pubkey); }

  render() {
    const q = this.input.value.trim().toLowerCase();
    const on = this.active == null ? null : this.rows[this.active]?.pubkey;
    this.rows = (this.known || []).filter((o) =>
      !q || o.name.toLowerCase().includes(q) || o.nip05.toLowerCase().includes(q) ||
      npub(o.pubkey).startsWith(q) || o.pubkey.startsWith(q)).slice(0, MAX_ROWS);
    // A list redrawn with the names that were missing is sorted anew; the highlight stays on its row.
    if (on) { const at = this.rows.findIndex((o) => o.pubkey === on); this.active = at < 0 ? null : at; }
    const note = this.known ? "no observer matches"
      : this.failed ? "the relay did not answer in time — click to retry"
      : "loading observers…";
    this.list.innerHTML = this.rows.length
      ? this.rows.map((o, i) =>
        `<li id="obs-opt-${i}" data-i="${i}" role="option" aria-selected="false" title="${esc(npub(o.pubkey))}">${esc(this.nameOf(o))}</li>`).join("")
      : `<li class="muted" role="presentation">${note}</li>`;
    this.input.setAttribute("aria-expanded", "true");
    markActive(this.list, this.input, this.active);
  }

  key(e) {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      if (!this.open) { this.show(); return; }
      this.active = wrapIndex(this.active, this.rows.length, e.key === "ArrowDown" ? 1 : -1);
      markActive(this.list, this.input, this.active, { scroll: true });
    } else if (e.key === "Enter" && this.open && this.active != null) {
      e.preventDefault();
      this.pick(this.rows[this.active]);
    }
  }
}
