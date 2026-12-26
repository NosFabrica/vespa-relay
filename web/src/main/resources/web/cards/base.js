// The substrate every renderer stands on: the registry, the byline, badges, props tables, the
// json toggle, and the two rendering modes. Family modules import from here and call
// register(); dispatch lives in cards.js so registration stays cycle-free. Every renderer is
// (ev, opts) -> HTML string; opts.full is the permalink depth, else a clipped preview.

import { esc, clip, fullDate, when, HEX64 } from "../shared/format.js";
import { avatarHtml } from "../shared/avatar.js";
import { kindLabel, kindTone } from "../shared/kinds.js";
import { npub, noteId, naddr, addrOf, nevent, shortAddr, shortNote, shortNpub, tinyNpub } from "../shared/nip19.js";
import { authorOf, displayName, profiles } from "../shared/profiles.js";
import { replyTarget, replyAddr, replyAuthor } from "../shared/parents.js";
import { groupTokenizes, labelTokenizes } from "../shared/query.js";
// Re-exported for the family modules, which take their helpers from here.
export { relayAddress } from "../shared/relayurl.js";
import { postedTo } from "../shared/groups.js";
import { groupName } from "../shared/groupnames.js";
import { provenance, attribution, PILL_BUDGET } from "../provenance.js";

// ---- the registry ---------------------------------------------------------
export const renderers = new Map(); // kind -> (ev, opts) -> html
export function register(kinds, fn) { for (const k of kinds) renderers.set(k, fn); }

/**
 * The type-ahead registry: kind -> (ev) -> `{name, sub, pic, self}`, a card's knowledge at one
 * line. cards.js fills an empty `name` with the author and an empty `sub` with who posted it;
 * `pic` is set only by kinds whose card draws its own face; `self` marks an event about its author.
 */
export const rows = new Map(); // kind -> (ev) -> {name, sub, pic, self}
export function registerRow(kinds, fn) { for (const k of kinds) rows.set(k, fn); }

/** A stranger's value as one line of text, or ""; non-strings become "". */
export const oneLine = (v) =>
  (typeof v === "string" || typeof v === "number" ? String(v).replace(/\s+/g, " ").trim() : "");

/** "1 relay" / "2,431 people". */
export const plural = (n, one, many = `${one}s`) => `${n.toLocaleString()} ${n === 1 ? one : many}`;

/** A NIP-57 amount as sats, or null. The protocol counts millisats. */
export const satsOf = (msats) => {
  const n = Number(msats);
  return Number.isFinite(n) && n > 0 ? Math.round(n / 1000).toLocaleString() : null;
};

// ---- links ----------------------------------------------------------------
// Internal first: this app renders NIP-19 pages itself; njump is the entity page's escape hatch.
export const keyHref = (hex) => `/${esc(npub(hex))}`;
export const noteHref = (hex) => `/${esc(noteId(hex))}`;
export const njumpFor = (bech) => `https://njump.me/${esc(bech)}`;
/** An `a` tag as a link to its entity page — null when it cannot be encoded. */
export const addrHref = (a) => { const n = naddr(a); return n ? `/${esc(n)}` : null; };

/**
 * An event page. With a relay or author hint this mints an nevent, which entity.js falls back
 * to when this relay's index misses the event.
 */
export const eventHref = (id, hints = {}) => {
  const n = hints.relay || hints.author
    ? nevent(id, { relays: hints.relay ? [hints.relay] : [], author: hints.author, kind: hints.kind })
    : "";
  return n ? `/${esc(n)}` : noteHref(id);
};

/**
 * The card's own page: a profile's npub, an addressable event's naddr (an id names one
 * revision), else the event id. Null when the event carries no usable identifier.
 */
export const selfHref = (ev) => {
  if (ev && ev.kind === 0 && HEX64.test(ev.pubkey || "")) return keyHref(ev.pubkey);
  // Addressable is not the same as encodable: a `d` over 255 bytes has no naddr, but an id remains.
  const addr = addrOf(ev);
  const byAddr = addr ? addrHref(addr) : null;
  if (byAddr) return byAddr;
  return ev && HEX64.test(ev.id || "") ? noteHref(ev.id) : null;
};

/** An event as a link under its short note id; [hints] as eventHref takes them. */
export const noteLink = (id, hints) => `<a class="mono" href="${eventHref(id, hints)}">${esc(shortNote(id))}</a>`;

/** An addressable event as a link under [label], or that label in mono where it cannot be encoded. */
export const addrLink = (addr, label = shortAddr(addr), max = 60) => {
  const href = addrHref(addr);
  return href ? `<a href="${href}">${esc(clip(label, max))}</a>` : monoText(label, max);
};

/** A value with no page of its own, such as a hash or a url, cut at [max]; null for none. */
export const monoText = (v, max) => (v ? `<span class="mono">${esc(clip(String(v), max))}</span>` : null);

// ---- tag access -----------------------------------------------------------
// `Array.isArray` on every entry: a renderer is total over any event, a malformed one included.
export const tagsOf = (ev, name) => ((ev && ev.tags) || []).filter((t) => Array.isArray(t) && t[0] === name);
/** Every value of every tag with this name; `["clone", <url>, <url>]` and repeats alike. */
export const multiTag = (ev, name) => tagsOf(ev, name).flatMap((t) => t.slice(1)).filter((v) => typeof v === "string" && v);
export const tagOf = (ev, ...names) => {
  for (const name of names) {
    for (const t of (ev && ev.tags) || []) if (Array.isArray(t) && t[0] === name && t[1]) return t[1];
  }
  return null;
};

/** Tags matched by a predicate on the name: a 10040's `30382:rank`, a 30618's `refs/heads/…`. */
export const tagsWhere = (ev, pred) =>
  ((ev && ev.tags) || []).filter((t) => Array.isArray(t) && pred(String(t[0] ?? ""), t));

/**
 * Every NIP-92/94 imeta on the event, parsed to `{url, dim, ...}`, one entry per tag. A
 * null-prototype object because the keys are a stranger's; first key wins.
 */
export const imetas = (ev) => tagsOf(ev, "imeta").map((t) => {
  const m = Object.create(null);
  for (const part of t.slice(1)) {
    if (typeof part !== "string") continue;
    const sp = part.indexOf(" ");
    if (sp > 0 && !(part.slice(0, sp) in m)) m[part.slice(0, sp)] = part.slice(sp + 1);
  }
  return m;
});

/**
 * A count of sats with the separators every amount on this page reads with, or null when the
 * value is not a count. Not `satsOf`, which divides: this is for the tags already denominated
 * in sats.
 */
export const satCount = (v) => {
  const n = Number(oneLine(v));
  return Number.isFinite(n) && n > 0 ? n.toLocaleString() : null;
};

/** Seconds as 0:42, or null when the value is not a count of them. */
export const fmtDuration = (secs) => {
  const n = Math.round(Number(secs));
  if (!Number.isFinite(n) || n <= 0) return null;
  const two = (x) => String(x).padStart(2, "0");
  return n >= 3600
    ? `${Math.floor(n / 3600)}:${two(Math.floor(n / 60) % 60)}:${two(n % 60)}`
    : `${Math.floor(n / 60)}:${two(n % 60)}`;
};

/**
 * A player for one video url. `data-src`, never `src`: app.js promotes it when the card comes
 * within a screen, and a url this page would not follow gets no player rather than a dead frame.
 */
export const videoEmbed = (url) => {
  const safe = safeUrl(url);
  return safe
    ? `<div class="embed"><video controls playsinline preload="none" data-src="${esc(safe)}" data-broken="frame"></video></div>`
    : "";
};

/** A player for one audio file. A url this page would not follow gets none rather than a dead control. */
export const audioEmbed = (url) => {
  const safe = safeUrl(url);
  return safe ? `<div class="embed"><audio controls preload="metadata" src="${esc(safe)}"></audio></div>` : "";
};

/**
 * A byte count as a size a reader takes in at a glance, or null when the value is not a number —
 * `size` is published as a string, and a publisher who put something else there has not said how
 * big the file is.
 */
export const fmtBytes = (n) => {
  n = Number(n);
  if (!Number.isFinite(n) || n <= 0) return null;
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
};

/** The event's topics as `#` chips, each once, case-insensitively — `t` tags carry them unhashed. */
export function topicsOf(ev) {
  const seen = new Set(), out = [];
  for (const t of tagsOf(ev, "t")) {
    const v = oneLine(t[1]).replace(/^#+/, "");
    if (!v || seen.has(v.toLowerCase())) continue;
    seen.add(v.toLowerCase());
    out.push(`#${v}`);
  }
  return out;
}


/** Unix seconds as a local date; a non-number comes back verbatim, so escape the result. */
export const fmtTs = (secs) => {
  const n = Number(secs);
  return Number.isFinite(n) && n > 0
    ? new Date(n * 1000).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" })
    : String(secs || "");
};

/** Guarded JSON content, `{}` when it does not parse. */
export function jsonContent(ev) {
  try { return JSON.parse(ev.content) || {}; } catch (e) { return {}; }
}

// ---- the two depths -------------------------------------------------------
export const clipIf = (opts, s, n) => (opts && opts.full ? String(s || "").trim() : clip(s, n));
export const clampCls = (opts) => (opts && opts.full ? "" : " clamp");

// ---- shared chrome --------------------------------------------------------
export const badgeHtml = (ev) => `<span class="kind-badge" data-tone="${kindTone(ev.kind)}">${esc(badgeLabel(ev))}</span>`;

/**
 * A badge decided by the event rather than the kind, for a kind number that unrelated apps
 * share (38000 is a mint recommendation, a prediction market or a ballot, told apart by tags).
 * The family that registers the renderer registers the namer; a kind without one, or a namer
 * with nothing to say, falls back to the kind's own label.
 */
const BADGES = new Map(); // kind -> (ev) -> label | ""
export const registerBadge = (kinds, fn) => { for (const k of kinds) BADGES.set(k, fn); };
export const badgeLabel = (ev) => ((BADGES.get(ev.kind) || (() => ""))(ev)) || kindLabel(ev.kind);

/** The provenance pills, or "" for a card that is here because the search matched it. */
export function provHtml(ev, opts) {
  const pills = provenance.get((ev && ev.id) || "");
  if (!pills || !pills.length) return "";
  const cap = opts && opts.full ? PILL_BUDGET.full : PILL_BUDGET.preview;
  const shown = pills.slice(0, cap);
  const rest = pills.slice(cap);
  return `<div class="prov pills">` +
    shown.map((p) => pillHtml(p, ev)).join("") +
    (rest.length
      ? `<button type="button" class="prov-more" aria-expanded="false" data-label="+${rest.length.toLocaleString()} more">+${rest.length.toLocaleString()} more</button>` +
        rest.map((p) => pillHtml(p, ev, true)).join("")
      : "") +
    `</div>`;
}

/** One pill. `overflow` pills sit hidden in the DOM behind the count, so expanding is no re-render. */
function pillHtml(p, ev, overflow = false) {
  const href = pillHref(p, ev);
  const tone = p.gated ? "vouched" : "open";
  const body =
    facesFor(p) +
    esc(p.text) +
    (p.count > 1 ? ` <span class="n">${p.count.toLocaleString()}</span>` : "");
  const attrs = `class="prov-pill ${tone}${overflow ? " extra" : ""}" title="${esc(pillTitle(p))}"${overflow ? " hidden" : ""}`;
  // A pill with nowhere to go is text, not a dead link.
  return href ? `<a ${attrs} href="${href}">${body}</a>` : `<span ${attrs}>${body}</span>`;
}

/**
 * A pill's destination: a list or assertion opens its entity page, a label opens the labels
 * themselves, a topic opens its screen.
 */
function pillHref(p, ev) {
  if (p.to === "addr") return addrHref(p.value);
  if (p.to === "topic") return hashtagHref(p.value);
  if (p.to === "label") return labelHref(p, ev);
  return searchHref(p.value);
}

/**
 * The `to:` token that names [ev] the way the label named it, so the query asks the tag the
 * pill was built from; "" when it cannot be written.
 */
function citeToken(ev, via) {
  if (!ev) return "";
  if (via === "p") return HEX64.test(ev.pubkey || "") ? npub(ev.pubkey) : "";
  if (via === "a") { const a = addrOf(ev); return (a && naddr(a)) || ""; }
  return HEX64.test(ev.id || "") ? noteId(ev.id) : "";
}

/**
 * The records a label pill counted: the NIP-32 labels carrying that mark and naming this event,
 * not a search for the word. Null when the mark or the target has no token, and the pill is text.
 */
function labelHref(p, ev) {
  const cite = citeToken(ev, p.via);
  return cite && labelTokenizes(p.value) ? searchHref(`label:${p.value} to:${cite}`) : null;
}

/** What the hover says: the count, and who is behind it. */
function pillTitle(p) {
  const who = p.authors.map((pk) => displayName(profiles.get(pk)) || shortNpub(pk)).join(", ");
  const n = p.count === 1 ? "1 record" : `${p.count.toLocaleString()} records`;
  return p.gated
    ? `${n} from ${who} — a publisher your provider list names`
    : `${n} from ${who} — a NIP-32 label, which anyone may publish`;
}

/**
 * The author's face where it disambiguates: always on an ungated pill, and on a gated one only
 * when the page holds more than one delegated publisher.
 */
function facesFor(p) {
  if (p.gated && !attribution.faces) return "";
  const shown = p.authors.slice(0, 3);
  const faces = shown.map((pk) => avatarHtml(authorOf({ pubkey: pk }).picture, pk, "xs")).join("");
  return shown.length > 1 ? `<span class="prov-pile">${faces}</span>` : faces;
}

/** The raw event, one click away on every result; on the permalink it is the complete event. */
export const jsonHtml = (ev) =>
  `<div class="raw"><button type="button" class="raw-toggle" data-id="${esc(ev.id)}">json</button>` +
  `<pre class="raw-body" hidden></pre></div>`;

/**
 * The shared author line: avatar, name, date, badge. The date is the card's permalink and a
 * real anchor, so the whole card can be clickable without losing middle-click or Tab.
 */
export function bylineHtml(ev, opts) {
  const a = authorOf(ev);
  const href = opts && opts.full ? null : selfHref(ev);
  const date = esc(opts && opts.full ? fullDate(ev) : when(ev));
  return `
    <div class="byline">
      ${avatarHtml(a.picture, ev.pubkey, "sm")}
      <a class="by-name" href="${keyHref(ev.pubkey)}">${esc(a.name)}</a>
      <span class="dot">·</span>
      ${href
        ? `<a class="by-date" href="${href}" title="${esc(fullDate(ev))}">${date}</a>`
        : `<span class="by-date" title="${esc(fullDate(ev))}">${date}</span>`}
      <span class="spacer"></span>
      ${groupPillHtml(ev)}
      ${badgeHtml(ev)}
    </div>`;
}

/**
 * The NIP-29 room a chat line was posted to, as a pill linking to that group's search. An `h`
 * names no host, so the name is groupnames.js's "what this id is called where the sources agree".
 */
export function groupPillHtml(ev) {
  const id = postedTo(ev);
  if (!id) return "";
  const name = groupName(id);
  const said = `the NIP-29 group this was posted to, id ${id}`;
  const title = name ? `“${name}” — ${said}` : said;
  const label = esc(clip(name || id, 28));
  // An id the search language cannot carry keeps its label and loses its link.
  const href = groupHref(id);
  return href
    ? `<a class="group-pill" href="${href}" title="${esc(title)}">${label}</a>`
    : `<span class="group-pill" title="${esc(title)}">${label}</span>`;
}

/**
 * A props table, skipping empty values. Values go in as raw HTML so a row can be a link, so
 * every value derived from an event must arrive already escaped.
 */
export const propsHtml = (props) => {
  const rows = props.filter(([, v]) => v != null && v !== "");
  return rows.length ? `<dl class="props">${rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${v}</dd>`).join("")}</dl>` : "";
};

/**
 * The card frame most kinds share: byline, body, props, json. `data-href` is where the card
 * goes when clicked, an attribute because anchors cannot nest; preview depth only.
 */
export function shell(ev, opts, inner, props = []) {
  const href = opts && opts.full ? null : selfHref(ev);
  return `
    <article class="result${opts && opts.full ? " full" : ""}" data-id="${esc(ev.id)}"${href ? ` data-href="${href}"` : ""}>
      ${bylineHtml(ev, opts)}
      ${provHtml(ev, opts)}
      ${inner}
      ${propsHtml(props)}
      ${jsonHtml(ev)}
    </article>`;
}

/** Plain text body under the house rules: escaped, pre-wrap, clamped unless full. */
export const bodyHtml = (opts, text, n = 400, muted = false) => {
  const s = clipIf(opts, text, n);
  return s ? `<div class="result-body${clampCls(opts)}${muted ? " muted" : ""}">${esc(s)}</div>` : "";
};

/** NIP-04 or NIP-44 ciphertext: one unbroken base64 run, with NIP-04's `?iv=` tail if any. */
const CIPHERTEXT = /^[A-Za-z0-9+/]{32,}={0,2}(?:\?iv=[A-Za-z0-9+/]+={0,2})?$/;

/**
 * An event another app wrote on a kind number a card is written for (Shopstr's carts on 30405,
 * a planner's encrypted tasks on 30301, Paygress on 38385): said for what it is not, with a
 * ciphertext body left undrawn. The kind's own badge gives way to "kind N" (`registerBadge`).
 */
export function notOursCard(ev, opts, noun) {
  const text = String(ev.content || "").trim();
  const inner =
    `<div class="result-body muted">a kind ${esc(ev.kind)} event that is not ${esc(noun)}</div>` +
    (CIPHERTEXT.test(text) ? `<div class="muted-note">its content is encrypted</div>` : bodyHtml(opts, text, 200, true));
  return shell(ev, opts, inner);
}

/**
 * A person, linked: their name when the store knows one, else a short npub, the full npub in the
 * hover. Never hex.
 */
export const personLink = (pk) => {
  const nm = displayName(profiles.get(pk));
  return `<a${nm ? "" : ' class="mono"'} href="${keyHref(pk)}" title="${esc(npub(pk))}">${esc(nm || shortNpub(pk))}</a>`;
};

/**
 * "↩ in reply to <person>", or "" when the event is not a reply. The link is the parent event,
 * carrying the `e` tag's relay hint so a parent this relay never mirrored still opens.
 */
export function replyLine(ev) {
  const t = replyTarget(ev);
  if (t) {
    const pk = replyAuthor(ev);
    return replyRow(eventHref(t.id, { relay: t.relay, author: pk }), pk, shortNote(t.id), noteId(t.id));
  }
  // A NIP-22 comment on something addressable has no `e`; its `a` carries the author.
  const a = replyAddr(ev);
  const href = a && addrHref(a.addr);
  return href ? replyRow(href, a.author, shortAddr(a.addr), a.addr) : "";
}

const replyRow = (href, pk, fallbackLabel, fallbackTitle) => {
  const nm = pk ? displayName(profiles.get(pk)) : "";
  const label = nm || (pk ? shortNpub(pk) : fallbackLabel);
  const title = pk ? npub(pk) : fallbackTitle;
  return `<div class="reply-line">↩ in reply to <a${nm ? "" : ' class="mono"'} href="${href}" title="${esc(title)}">${esc(label)}</a></div>`;
};

/**
 * A heading at either depth. `href` goes in raw: pass keyHref/noteHref/addrHref, never a url off an
 * event.
 */
export const titleHtml = (opts, text, n = 140, href = null) => {
  const t = text ? clipIf(opts, text, n) : "";
  if (!t) return "";
  return `<h2 class="result-title">${href ? `<a href="${href}">${esc(t)}</a>` : esc(t)}</h2>`;
};

/**
 * A url off an event, reduced to one this page will put in an `href`, or null. Absolute
 * http/https only: `esc()` says nothing about `javascript:` being followed.
 */
export const safeUrl = (u) => {
  const s = String(u || "").trim();
  if (!s) return null;
  try {
    const p = new URL(s).protocol;   // throws on anything not absolute
    return p === "http:" || p === "https:" ? s : null;
  } catch (e) { return null; }
};

/** A cover, at the depth it belongs to: a banner on the permalink, a thumb beside the text in the list. */
export const coverBanner = (img) => (img
  ? `<div class="embed"><img src="${esc(img)}" alt="" loading="lazy" referrerpolicy="no-referrer" data-broken="frame" /></div>`
  : "");
export const coverThumb = (img) => (img
  ? `<img class="thumb cover" src="${esc(img)}" alt="" loading="lazy" referrerpolicy="no-referrer" data-broken="self" />`
  : "");

/** The one external link. An unlinkable url renders as its own text rather than disappearing. */
export const extLink = (url, label) => {
  if (!url) return null;
  const safe = safeUrl(url);
  return safe
    ? `<a href="${esc(safe)}" target="_blank" rel="noopener noreferrer">${esc(label || safe)}</a>`
    : monoText(url, 120);
};

/** A list of relay rows; full mode shows all, preview the first few. */
export function relayRows(rows, opts) {
  const shown = opts && opts.full ? rows : rows.slice(0, 6);
  const more = rows.length - shown.length;
  return `<ul class="relay-list">${shown.map((r) => `<li><span class="mono">${esc(r.url)}</span>${r.note ? ` <span class="muted-note">${esc(r.note)}</span>` : ""}</li>`).join("")}${more > 0 ? `<li class="muted-note">…and ${more} more</li>` : ""}</ul>`;
}

/**
 * A search this page can run, as a url: the root with `q` set as the search field would have
 * tokenized it.
 */
export const searchHref = (q) => `/?${new URLSearchParams({ q })}`;
/** A topic, however it was written: `t` tags carry `scotland`, cards show `#scotland`. */
export const hashtagHref = (t) => searchHref(String(t).startsWith("#") ? t : `#${t}`);
/**
 * A NIP-29 group as the search that finds what was posted in it, or null when the id would not
 * read back as itself in the token language.
 */
export const groupHref = (id) => (groupTokenizes(id) ? searchHref(`group:${id}`) : null);

/** A NIP-32 mark as the search that opens every label carrying it; null when it has no token. */
export const markHref = (mark) => (labelTokenizes(mark) ? searchHref(`label:${mark}`) : null);

/** Short values that read as chips, not rows. `hrefOf` makes them links; the rest stay spans. */
export function chipRow(values, opts, hrefOf = null) {
  const shown = opts && opts.full ? values : values.slice(0, 12);
  const more = values.length - shown.length;
  if (!shown.length) return "";
  const chip = (v) => {
    const href = hrefOf && hrefOf(v);
    return href
      ? `<a class="tag-chip" href="${href}">${esc(clip(v, 40))}</a>`
      : `<span class="tag-chip">${esc(clip(v, 40))}</span>`;
  };
  return `<div class="chip-row">${shown.map(chip).join("")}${more > 0 ? `<span class="tag-chip more">+${more}</span>` : ""}</div>`;
}

/** The emoji themselves — shared by the 30030 set and the 10030 user list. */
export function emojiGrid(pairs, opts) {
  const shown = opts && opts.full ? pairs : pairs.slice(0, 16);
  if (!shown.length) return "";
  return `<div class="emoji-grid">${shown.map(([name, url]) => `<img src="${esc(url)}" alt=":${esc(name)}:" title=":${esc(name)}:" loading="lazy" referrerpolicy="no-referrer" data-broken="self" />`).join("")}</div>`;
}

/**
 * What a list points at, as links: `e` tags to /note1…, `a` tags to /naddr1…. A ref may carry
 * a `label` — the title a table of contents wrote beside the entry — which reads in place of the
 * identifier, so a book's chapters have names before a single section event has been fetched.
 */
export function refRows(refs, opts) {
  const shown = opts && opts.full ? refs : refs.slice(0, 8);
  const more = refs.length - shown.length;
  if (!shown.length) return "";
  const row = (r) => {
    const named = oneLine(r.label);
    if (r.kind === "e") {
      if (!HEX64.test(r.value)) return monoText(r.value, 40);
      return named
        ? `<a href="${noteHref(r.value)}">${esc(clip(named, 60))}</a>`
        : noteLink(r.value);
    }
    return addrLink(r.value, named || undefined);
  };
  // A ref's `level` indents it under the one above: the class, never a style attribute, because
  // the number is a stranger's. The parser clamps it, so only these classes can be asked for.
  const li = (r) => `<li${r.level > 1 ? ` class="lv${Math.min(6, Math.round(r.level))}"` : ""}>${row(r)}</li>`;
  return `<ul class="ref-list">${shown.map(li).join("")}${more > 0 ? `<li class="muted-note">…and ${more} more</li>` : ""}</ul>`;
}

/** A strip of faces where people are a card's context — a poll's winners, a community's moderators. */
export function faceStrip(pubkeys, max = 12) {
  const shown = pubkeys.slice(0, max);
  if (!shown.length) return "";
  const more = pubkeys.length - shown.length;
  return `<div class="face-strip">${shown.map((pk) => `<a href="${keyHref(pk)}">${avatarHtml(authorOf({ pubkey: pk }).picture, pk, "md")}</a>`).join("")}${more > 0 ? `<span class="face-more">+${more}</span>` : ""}</div>`;
}

/**
 * How many cells a people grid gets, per depth. Both must stay divisible by every column count
 * `.people-grid` uses, or the `+N more` cell ends up alone on a ragged row.
 */
export const PEOPLE_GRID = { preview: 6, full: 24 };

/** A list's `p` values as people: hex-shaped, and each of them once (kind-3 lists repeat entries). */
export const uniquePubkeys = (values) =>
  [...new Set((values || []).filter((pk) => HEX64.test(pk || "")))];

/** The distinct people a list holds — its `p` tags, deduped, hex only. */
export const peopleOf = (ev) => uniquePubkeys(tagsOf(ev, "p").map((t) => t[1]));

/** The one person an event's first hex `p` names — a bidder, an opponent, a job's counterpart — or null. */
export const firstPerson = (ev) => peopleOf(ev)[0] || null;

/** Who a grid draws and how many it leaves out; when the list overruns, the last cell is the count. */
export function gridCells(pubkeys, opts) {
  const cap = opts && opts.full ? PEOPLE_GRID.full : PEOPLE_GRID.preview;
  const shown = pubkeys.length > cap ? pubkeys.slice(0, cap - 1) : pubkeys;
  return { shown, more: pubkeys.length - shown.length };
}

/**
 * The people a list holds, as a grid of face + name. The npub always sits in the title, which
 * is how the tests find every person a card names.
 */
export function peopleGrid(pubkeys, opts) {
  const full = !!(opts && opts.full);
  const { shown, more } = gridCells(uniquePubkeys(pubkeys), opts);
  if (!shown.length) return "";
  const size = full ? "xxl" : "xl";
  const cell = (pk) => {
    const p = profiles.get(pk);
    const nm = displayName(p);
    return `<a class="person-cell" href="${keyHref(pk)}" title="${esc(npub(pk))}">` +
      avatarHtml((p && p.picture) || "", pk, size) +
      `<span class="person-name${nm ? "" : " mono"}">${esc(nm || tinyNpub(pk))}</span></a>`;
  };
  const moreCell = `<div class="person-cell more"><span class="av-wrap av-${size}">` +
    `<span class="avatar more-face">+${esc(compactCount(more))}</span></span>` +
    `<span class="person-name">more</span></div>`;
  return `<div class="people-grid${full ? " full" : ""}">${shown.map(cell).join("")}${more > 0 ? moreCell : ""}</div>`;
}

/** `+8.4k` rather than `+8,432`: it has to read inside a small circle. */
const compactCount = (n) =>
  n < 1000 ? String(n) : n < 10000 ? `${(n / 1000).toFixed(1)}k` : `${Math.round(n / 1000)}k`;

/**
 * Which kinds draw that grid, declared by the family that registers the renderer, so cards.js
 * loads those profiles before rendering.
 */
export const PEOPLE_GRID_KINDS = new Set();
export const registerPeopleGrid = (kinds) => { for (const k of kinds) PEOPLE_GRID_KINDS.add(k); };

/** The pubkeys [ev]'s grid draws at this depth; the results list only ever renders previews. */
export const gridPeople = (ev, opts) =>
  PEOPLE_GRID_KINDS.has(ev.kind) ? gridCells(peopleOf(ev), opts).shown : [];

/**
 * The same declaration for a card that names people no scan of `p` tags reaches, such as a
 * repository's maintainers; a renderer registers the very function it draws with.
 */
export const NAMED_PEOPLE = new Map(); // kind -> (ev, opts) -> pubkeys
export const registerNamedPeople = (kinds, fn) => { for (const k of kinds) NAMED_PEOPLE.set(k, fn); };
export const namedPeople = (ev, opts) => (NAMED_PEOPLE.get(ev.kind) || NOBODY)(ev, opts);
const NOBODY = () => [];
