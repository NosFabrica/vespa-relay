// The SearchOverTrust page itself: the search views (hero, type-ahead popup, full results), the
// "ranking as" lens, and the wiring between them. Sign-in is signin.js, the reader's own group
// list owngroups.js, and the url urlstate.js, each owning its state; the shared/ modules
// underneath are the stateless client, codec and caches.

import { RELAY_URL, relay, refConn } from "./shared/conn.js";
import { npub, noteId, shortNpub, pubkeyParam } from "./shared/nip19.js";
import { esc } from "./shared/format.js";
import { avatarHtml } from "./shared/avatar.js";
import { watchBrokenMedia } from "./shared/broken.js";
import { profiles, displayName, seedProfiles, enrichProfiles } from "./shared/profiles.js";
import { watchNip05 } from "./shared/nip05.js";
import { parseQuery, buildFilters as filtersFor, effectiveSort } from "./shared/query.js";
import { SPAM_TOKEN } from "./shared/lens.js";
import { metaGroup, postedTo, rank as rankGroups } from "./shared/groups.js";
import { seedGroupNames, seedGroupEvents, enrichGroupNames, forgetPrivateGroupNames } from "./shared/groupnames.js";
import { markActive, wrapIndex } from "./shared/listbox.js";
import { isTyping, navKey, stepIndex } from "./shared/keynav.js";
import { replyPerson, seedParentAuthors, unknownParents, loadParentAuthors } from "./shared/parents.js";
import { selfHref } from "./cards/base.js";
import { seedProvenance, forgetProvenance, provenance, provenanceEpoch } from "./provenance.js";
import { fetchPointers, trustedSigners } from "./shared/pointers.js";
import { providersFor, knownProviders } from "./shared/providers.js";
import { forget, KEEP, noAnswer, repaintWith, REPLACE, run } from "./answers.js";
import { card, popupRow, namedPubkeys } from "./cards.js";
import { showEntity, cancelEntity } from "./entity.js";
import { feedKinds, PREVIEW_CARDS, PAGE_CARDS, askFor, pickFeed } from "./feed.js";
import { PAGE_SIZE, firstAsk, askLimit, pageOf, pageCount } from "./paging.js";
import { mountSearchField, softKeyboard } from "./searchfield.js";
import { AskCache } from "./shared/asks.js";
import { checkReadiness, clearReadiness } from "./readiness.js";
import { assumeRememberedFace, claimed, ensureLogin, faceOf, forgetConnection, loginSettled, me, onSignIn, rememberedFace, signIn, signInFailed, signOut, wantsSignIn } from "./signin.js";
import { ObserverPicker } from "./observerpicker.js";
import { OwnGroups } from "./owngroups.js";
import { noPages, Pager } from "./pager.js";
import { TrustScores } from "./scores.js";
import { entitySegOf, feedUrl, goTo, linkTarget, pushUrl, readSearch, searchUrl, whileRestoring } from "./urlstate.js";

// Before anything renders: a picture that fails while no one listens keeps its broken box.
watchBrokenMedia();

// Rows the popup draws; the ask itself is one results page wide, so Enter can reuse it.
const POPUP_LIMIT = 8;
// A keystroke gap long enough to count as a pause.
const DEBOUNCE_MS = 250;

// ---- the filter chips are literal NIP-01 `kinds` filters ----------------
// `slug` names the tab in the URL, so the kinds can change without breaking bookmarks. A tab's
// kinds must be the ones the matching family in shared/kinds.js renders.
const KIND_TABS = [
  { label: "Everything", slug: "all", kinds: null },
  { label: "People", slug: "people", kinds: [0] },
  { label: "Notes", slug: "notes", kinds: [1, 11, 1111] },
  { label: "Articles", slug: "articles", kinds: [30023, 30024, 30818, 30040, 30041, 30045, 30142] },
  { label: "Media", slug: "media", kinds: [20, 21, 22, 54, 1063, 1986, 1222, 30054, 31337, 34235, 34236, 36787] },
  { label: "Code & git", slug: "code", kinds: [1337, 1617, 1618, 1621, 30617] },
  { label: "Live", slug: "live", kinds: [30311, 30312, 30313, 31922, 31923, 31924] },
  { label: "Lists", slug: "lists", kinds: [10003, 10015, 30001, 30003, 30015, 30267, 39701] },
];

// ---- sign-in is signin.js; the page reacts --------------------------------
onSignIn({
  changed: () => renderWhoami(),
  face: () => renderMe(),
  // The picker stays live: it is a signed-out reader's only way to a ranked answer.
  unproved: (e) => {
    observers.refresh();
    if (e) $whoami.innerHTML = `<span class="err">${esc(e.message || String(e))} — showing the whole corpus, unranked</span>`;
    else renderWhoami();
  },
  settled: (pk) => (pk ? checkReadiness(pk) : clearReadiness()),
});

// A dropped socket loses the AUTH, not the identity: the next request re-authenticates.
relay.onclose = () => { renderWhoami(); };

// The restore half of the back/forward cache: the socket is closed and nothing is authenticated.
window.addEventListener("pageshow", (ev) => {
  // A normal load connects on its own path.
  if (!ev.persisted) return;
  forgetConnection();
  scores.forget();
  renderWhoami();
  ensureLogin().then(scores.paint).catch(() => {});
});

// ---- search over NIP-50 ---------------------------------------------------
let tab = KIND_TABS[0];

/**
 * Whether this page has a web of trust to read through at all. `me`, not `claimed`: an unproved
 * pubkey is not a lens.
 */
const lensless = () => !me() && !observers.viewingAs;

/** Whether this read waives a lens: the reader's switch, or having none. */
const spamOn = () => $spam.checked || lensless();

/**
 * The NIP-50 string a one-off ask needs: the words, plus this page's lens where the connection
 * does not already carry one. Separate from [searchString]: no sort menu, no spam switch.
 */
function askString(words) {
  if (me()) return words || "";
  const parts = words ? [words] : [];
  parts.push(observers.viewingAs ? "observer:" + observers.viewingAs : SPAM_TOKEN);
  return parts.join(" ");
}

function searchString(text) {
  const sort = $sort.value;
  const parts = text ? [text] : [];
  if (sort) parts.push("sort:" + sort);
  // Whose web of trust ranks this. Sent signed out too: the store resolves `observer:` anonymously.
  if (observers.viewingAs) parts.push("observer:" + observers.viewingAs);
  // Last, so the exported string reads lens then waiver. Never both.
  if (spamOn()) parts.push("include:spam");
  return parts.join(" ");
}

/**
 * The filters this page's REQ carries: shared/query.js's construction plus the page state.
 * Shared with exportText() so the filters shown are the filters sent.
 */
function buildFilters(text, limit) {
  return filtersFor(text, { kinds: tab.kinds, limit, searchString });
}

/**
 * The feed's ask: the same builder with nothing to say but its kinds. The sort menu and the
 * spam switch do not ride along, since either would put an order under a heading that says "latest".
 */
const feedFilters = (limit) =>
  filtersFor("", { kinds: feedKinds(tab.kinds), limit, searchString: feedSearchString });

/**
 * The feed's whole NIP-50 string: a lens declaration or nothing; a lensless read has to say so or
 * the relay refuses it.
 */
const feedSearchString = () => askString("");

/** One event, one card, however many filters it answered; arrival order is kept. */
function uniqueById(events) {
  const seen = new Set();
  const out = [];
  for (const e of events) {
    if (!e || seen.has(e.id)) continue;
    seen.add(e.id);
    out.push(e);
  }
  return out;
}

/**
 * [deep] is the full results view: it fetches reply lines and the provenance row, which the
 * type-ahead does not pay for per keystroke.
 */
async function search(text, limit, deep, signal) {
  await ensureLogin();
  const filters = buildFilters(text, limit);
  // Through the cache, so Enter reuses the popup's answer. [signal] is the popup's, so an
  // overtaken type-ahead is closed at the relay.
  const answer = await asks.take(filters, () => relay.req(filters, undefined, { signal }), relay.authed ? me() : null);
  // `complete` is EOSE, not the timeout. shared/relay.js marks the array and uniqueById
  // returns a new one, so read it first.
  return {
    ...hydrate(uniqueById(answer), deep, { row: deep ? "own" : "keep" }),
    text,
    complete: answer.complete !== false,
    asked: limit,
    // The raw count: a relay that repeats an event would otherwise end the pager early.
    got: answer.length,
  };
}

/**
 * The newest content, for the hero's preview and the feed page. The ask is over-sized and cut
 * back because NIP-01 cannot say "not a reply"; feed.js owns that arithmetic.
 */
async function fetchFeed(want) {
  await ensureLogin();
  // pickFeed dedupes by id itself.
  return hydrate(pickFeed(await relay.req(feedFilters(askFor(want))), want), false, { row: "clear" });
}

/** The lookups a list of events needs once it has arrived, shared by the search and the feed. */
function hydrate(events, deep, { row = "own" } = {}) {
  seedProfiles(events);
  // The provenance row is handed back as [row], not seeded here: seedProvenance replaces, and
  // a superseded read must not overwrite the row of the view that won.
  if (seedGroupEvents(events)) field.repaint();
  // Authors plus everyone the cards will name, not awaited. One argument on purpose:
  // namedPubkeys takes the render depth as its second, and flatMap would pass the index.
  const mentioned = events.flatMap((e) => namedPubkeys(e));
  const names = enrichProfiles([...events.filter(e => e.kind !== 0).map(e => e.pubkey), ...mentioned]);
  // The rooms those events were said in, on the same terms as the names.
  const groups = enrichGroupNames(events.map(postedTo).filter(Boolean));
  // A thread carries its own parents, and an event is ground truth about who wrote it.
  seedParentAuthors(events);
  return { events, names, groups, row: rowSeed(events, row), parents: deep ? replyParents(events) : null };
}

/**
 * The reply lines' own lookups, as a separate promise from the names so the author names do
 * not wait two more round trips.
 */
async function replyParents(events) {
  const learned = await loadParentAuthors(unknownParents(events));
  return learned + await enrichProfiles(events.map(replyPerson).filter(Boolean));
}

// ---- viewing as somebody else is observerpicker.js ----------------------
const observers = new ObserverPicker({
  box: document.getElementById("obsbox"),
  current: document.getElementById("obscurrent"),
  input: document.getElementById("obsfilter"),
  list: document.getElementById("obslist"),
  reset: document.getElementById("obsreset"),
}, {
  connect: refConn,
  reader: () => me() || claimed(),
  changed: () => renderAdvCount(),
  picked: () => rerun(),
});

const scores = new TrustScores({ lens: () => observers.viewingAs || me(), borrowed: () => !!observers.viewingAs });

// ---- the provenance row's own lookup ------------------------------------
// A search for `kinds:[0]` is answered with kind 0 and nothing else, so the lists, labels and
// assertions a profile was found through have to be asked for: paint what is known, ask
// anonymously, repaint when it lands, never block a card.

/**
 * Whose word this lens took, from the Map already in hand. Synchronous: the first seed runs before
 * the render.
 */
const trustedNow = () => {
  const lens = observers.viewingAs || me();
  return trustedSigners(knownProviders(lens), lens);
};

/** What the row currently says, as one string; the second seed can remove a pill as well as add one. */
function pillPrint() {
  const out = [];
  for (const [id, pills] of provenance) out.push(id, ...pills.map((p) => `${p.key}:${p.count}`));
  return out.join("|");
}

/**
 * Who owns the provenance row, per view, as a thunk [run] fires once the answer is on screen:
 * `own` is the results list, `clear` the feed and the hero's preview (a plain NIP-01 read has
 * no row), `keep` the popup, which cannot draw a pill and floats over the results list.
 */
function rowSeed(events, mode) {
  if (mode === "keep") return null;
  if (mode === "clear") return () => { forgetProvenance(); return []; };
  return () => {
    seedProvenance(events, trustedNow());
    return enrichProvenance(events);
  };
}

/**
 * Fetch the pointers this page was not sent and fold them into the row; returns how many pills
 * the page gained. Seeded from `[...events, ...pointers]`, since a spliced pointer still counts.
 */
function enrichProvenance(events) {
  const lens = observers.viewingAs || me();
  // The epoch this row owns, moved by each half's own write so the second folds on top of the first.
  let mine = provenanceEpoch();
  const carried = [];   // every pointer folded so far, both halves

  const fold = async (opts) => {
    const got = await fetchPointers(events, lens, opts).catch(() => []);
    // Both awaits before the guard, or the await reopens the window it closes.
    const trusted = trustedSigners(await providersFor(lens).catch(() => new Map()), lens);
    if (mine !== provenanceEpoch()) return 0;
    const before = pillPrint();
    carried.push(...got);
    // Re-seeded from everything: the Map may have landed on this read.
    seedProvenance([...events, ...carried], trusted);
    mine = provenanceEpoch();
    return pillPrint() === before ? 0 : 1;
  };

  // Two asks, two repaints: the open half is far larger than the gated one.
  return [fold({ labels: false }), fold({ declarations: false })];
}

/**
 * The whole search, written out so somebody else can argue with the order. Text rather than
 * JSON, because the reader is a person or a model.
 */
function exportText() {
  const lens = observers.viewingAs || me();
  const nameOf = (k) => displayName(profiles.get(k)) || "";
  const L = [];
  L.push("SEARCH-OVER-TRUST EXPORT");
  L.push(`taken           ${new Date().toISOString()}`);
  L.push(`relay           ${RELAY_URL}`);
  L.push("");
  const typed = $q.value.trim();
  const q = parseQuery(typed);
  const full = buildFilters(typed, s.asked || PAGE_SIZE);
  // The order the store applies, which is not always the menu's: a typed `sort:` rides through untouched.
  const sort = effectiveSort(full[0].search ?? "");
  const people = (keys) => keys.map((k) => `${npub(k)}${nameOf(k) ? `  (${nameOf(k)})` : ""}`).join(", ");
  L.push("QUERY AS CONFIGURED");
  L.push(`  typed         ${JSON.stringify(typed)}`);
  L.push(`  terms         ${JSON.stringify(q.terms)}`);
  if (q.authors.length) L.push(`  from          ${people(q.authors)}`);
  if (q.mentions.length) L.push(`  to            ${people(q.mentions)}`);
  // The other half of `to:`: an event by id, an addressable one by its coordinate.
  const cited = [...q.cites.map((id) => noteId(id)), ...q.addrs];
  if (cited.length) L.push(`  cites         ${cited.join(", ")}`);
  // A hashtag search is a union of three claims: a `t` tag, a NIP-22 comment, a NIP-32 label.
  if (q.hashtags.length) L.push(`  hashtags      ${q.hashtags.map((t) => `#${t}`).join(", ")}`);
  // The labels themselves, at their own kind: this line is not about what they name.
  if (q.labels.length) L.push(`  labels        ${q.labels.map((l) => `label:${l}`).join(", ")}  (the kind 1985 records carrying the mark)`);
  // As typed; the ids the filter carries are in the full filter lines below.
  if (q.scopes.length) L.push(`  scopes        ${q.scopes.map((s) => `${s.field}:${s.value}`).join(", ")}`);
  // An `h` tag holds only the id, so the host is not recoverable from the events.
  if (q.groups.length) L.push(`  groups        ${q.groups.map((g) => `group:${g}`).join(", ")}  (matched by id alone — any host's group with this id)`);
  const when = (at) => `${at}  (${new Date(at * 1000).toISOString()})`;
  if (q.since != null) L.push(`  since         ${when(q.since)}`);
  if (q.until != null) L.push(`  until         ${when(q.until)}`);
  L.push(`  tab           ${tab.label}${tab.kinds ? ` (kinds ${tab.kinds.join(", ")})` : " (all kinds)"}`);
  L.push(`  sort          ${sort || "(relevance — NIP-50 default)"}${sort && sort !== $sort.value ? "  (from the search box, not the Filters menu)" : ""}`);
  L.push(
    `  include spam  ${
      $spam.checked
        ? "yes — unranked authors included"
        : lensless()
          ? "yes — nothing signed in and nobody picked, so this read waives a lens (the relay answers no other kind)"
          : "no — trust floor applied"
    }`,
  );
  L.push(`  signed in as  ${me() ? `${nameOf(me()) || "(no name)"}  ${npub(me())}` : "(anonymous — no web of trust applied)"}`);
  L.push(`  ranking as    ${lens ? `${nameOf(lens) || "(no name)"}  ${npub(lens)}` : "(nobody)"}`);
  L.push(`  search string ${full[0].search == null ? "(none — no words and no sort/spam/lens to carry, so this is a plain NIP-01 read)" : JSON.stringify(full[0].search)}`);
  // Every filter of the REQ, one per line; the label stays singular for one.
  L.push(`  full filter${full.length > 1 ? "s " : "  "} ${JSON.stringify(full[0])}`);
  for (const f of full.slice(1)) L.push(`                ${JSON.stringify(f)}`);
  L.push("");
  // Scores listed once, and kept out of the events, which stay verbatim.
  const authors = [...new Set(s.hits.map((e) => e.pubkey))];
  if (lens) {
    L.push("AUTHOR SCORES UNDER THIS LENS");
    for (const a of authors) {
      const sc = scores.of(a);
      L.push(`  ${npub(a)}  ${sc == null ? "(no score)" : sc}  ${nameOf(a) || ""}`.trimEnd());
    }
    L.push("");
  }
  // Every page fetched, not the page on screen: an order is judged whole.
  L.push(`RESULTS  ${s.hits.length} event(s) over ${Math.max(1, pageCount(s.hits))} page(s) of ${PAGE_SIZE}, in the order the relay returned them.`);
  L.push(`On screen: page ${s.page + 1}.  ${s.exhausted ? "This is the whole answer — the relay had nothing past it." : "There may be more behind it; the pager had not reached the end."}`);
  L.push(`The first ${Math.min(PAGE_SIZE, s.hits.length)} came back in ${s.lastMs ?? "?"} ms; the pages after them were fetched separately.`);
  L.push("Verbatim, unmodified — these are the events the page is drawing from.");
  L.push("");
  L.push(JSON.stringify(s.hits, null, 2));
  L.push("");
  L.push("QUESTION FOR THE READER");
  // Under `sort:recent` the lens decides membership but not order, so the question changes.
  if (sort === "recent") {
    L.push("  This order is not a ranking: `sort:recent` asked for the search's");
    L.push("  own match set in time order, newest first, so a weak match sitting");
    L.push("  above a strong one is the answer working. What is worth challenging");
    L.push("  is MEMBERSHIP. The lens and the trust floor named above still decide");
    L.push("  who is IN this list — they have only stopped ordering it — and");
    L.push("  nothing on this page can show you who was dropped. Ask whether a");
    L.push("  timestamp is out of sequence, and whether somebody who belongs in a");
    L.push("  chronological list of these words is missing from it.");
  } else {
    L.push("  Is this order defensible? The relay ranks under the lens named above,");
    L.push("  by the author scores listed above — not by recency or text relevance");
    L.push("  alone. A result placed above another whose author scores higher, or a");
    L.push("  low-scoring author near the top, is worth challenging.");
  }
  L.push("  The events are verbatim: nothing has been trimmed or annotated.");
  return L.join("\n");
}

// ---- page state + wiring ---------------------------------------------------
const $q = /** @type {SearchField} */ (document.getElementById("q"));
const $clear = document.getElementById("clear");
const $popup = document.getElementById("popup");
const $mentions = document.getElementById("mentions");
const $results = document.getElementById("results");
const $feedPreview = document.getElementById("feed-preview");
const $chips = document.getElementById("chips");
const $sort = /** @type {HTMLSelectElement} */ (document.getElementById("sort"));
const $spam = /** @type {HTMLInputElement} */ (document.getElementById("spam"));
const $whoami = document.getElementById("whoami");
const $me = document.getElementById("me");
// By class: `.hero` is what `body.searching .hero` makes a sticky toolbar.
const $hero = document.querySelector(".hero");

/** The avatar in the field: your picture signed in, a neutral mark signed out. */
function renderMe() {
  // `me` is proven; `claimed` is only what the extension named, drawn faded.
  const who = me() || claimed();
  // The remembered face stands in until the relay has answered (`has`).
  const { picture: pic, name: nm } = faceOf(who, {
    known: !!who && profiles.has(who), profile: who ? profiles.get(who) : null, remembered: rememberedFace(),
  });
  $me.classList.toggle("in", !!me());
  $me.classList.toggle("pending", !!who && !me());
  if (who && pic) {
    // Rewritten only when the url changed: replacing an identical <img> blinks.
    const img = $me.querySelector("img.avatar");
    if (!img || img.getAttribute("src") !== pic) $me.innerHTML = avatarHtml(pic, who, "fill");
  } else if (who && nm) {
    $me.textContent = nm.slice(0, 2).toUpperCase();
  } else if (who) {
    // Signed in, profile not (yet) known; initials off an npub would spell "NP".
    $me.innerHTML =
      `<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor"` +
      ` stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">` +
      `<circle cx="12" cy="12" r="9"/><path d="M12 8v4M12 16h.01"/></svg>`;
  } else {
    // "No account" is an empty seat, not something still loading.
    $me.innerHTML =
      `<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor"` +
      ` stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">` +
      `<path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>`;
  }
  $me.title = me()
    ? `Signed in as ${nm || shortNpub(me())} — click to sign out (reconnects)`
    : who
      ? `Signing in as ${nm || shortNpub(who)}…`
      : loginSettled()
        ? "Signed out — click to sign in with your Nostr extension"
        : "Signing in…";
  $me.setAttribute("aria-label", me() ? "Sign out" : "Sign in");
}

// NIP-42 auth belongs to the socket, so signing out is a reconnect, not a flag.
$me.addEventListener("click", async () => {
  $me.classList.add("busy");
  try {
    if (me()) {
      signOut();
      // A private group's label must not stay on a pill for whoever uses this tab next.
      forgetPrivateGroupNames();
      // The field's pills repaint only on a lookup that learned something, so repaint by hand.
      field.repaint();
      // The render-only half; the finally below reruns the search once.
      observers.apply(null, null);
      if (relay.ws) relay.ws.close();
      await relay.connect();
    } else {
      await signIn();
    }
  } catch (e) {
    signInFailed();
    $whoami.innerHTML = `<span class="err">${esc(e.message || String(e))}</span>`;
  } finally {
    $me.classList.remove("busy");
    renderMe();
    renderWhoami();
    // The readiness panel is about one account's trust chain.
    me() ? checkReadiness(me()) : clearReadiness();
    rerun();
    // The hero's feed is a different list per reader, and none signed out.
    showFeedPreview();
  }
});

// ---- the advanced filters -------------------------------------------------
// The <details> element owns the disclosure; this file owns the badge, the one thing that
// admits a filter is on while the panel is shut.
const $adv = /** @type {HTMLDetailsElement} */ (document.getElementById("adv"));
const $advBtn = document.getElementById("advbtn");
const $advCount = document.getElementById("advcount");
// The idle tooltip, read off the markup rather than repeated here.
const advIdleTitle = $advBtn.title;

/** What is on, on the button: a count while shut, and the list as its title. */
function renderAdvCount() {
  const on = [];
  if ($sort.value) on.push("Sort: " + $sort.options[$sort.selectedIndex].text);
  if (observers.viewingAs) on.push("Ranking as: " + observers.label);
  // The reader's own switch only; a waiver forced by having no lens is not a filter they set.
  if ($spam.checked) on.push("Spam included");
  $advCount.textContent = String(on.length);
  $advCount.hidden = !on.length;
  $advBtn.title = on.length ? on.join(" · ") : advIdleTitle;
}

// Dismissed like the popups beside it. The path, because picking an observer removes the row clicked.
document.addEventListener("click", (e) => {
  if ($adv.open && !e.composedPath().includes($adv)) $adv.open = false;
});

// One Escape handler for the things stacked here, innermost first.
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape") return;
  // The <dialog> closes itself on this press (after dispatch, so `open` still reads true here).
  if ($help.open) return;
  // The list is drawn inside the panel; one key closes one thing.
  if (observers.close()) return;
  if (!$adv.open) return;
  // Escape also closes the search popup, and must not yank the caret from the field.
  const inside = $adv.contains(document.activeElement);
  $adv.open = false;
  if (inside) $advBtn.focus();
});

// ---- the syntax sheet -----------------------------------------------------
// A modal <dialog> already closes on Escape, traps Tab and returns focus; what is left is the
// close button, the backdrop click and the shortcut in.
const $help = /** @type {HTMLDialogElement} */ (document.getElementById("help"));
const $helpBtn = document.getElementById("helpbtn");

/** Open it, or shut it if it is already up: the `?` press is a toggle. */
function toggleHelp() {
  if ($help.open) $help.close();
  else $help.showModal();
}

$helpBtn.addEventListener("click", () => $help.showModal());
document.getElementById("helpclose").addEventListener("click", () => $help.close());
// A backdrop click is dispatched at the <dialog> itself; one on the sheet hits a child.
$help.addEventListener("click", (e) => { if (e.target === $help) $help.close(); });

// Back closes it, with no history entry of its own; close() on a shut dialog is a no-op.
window.addEventListener("popstate", () => $help.close());

// `?` opens it, guarded like `/`. Shift is how the key is reached, so it is not refused.
document.addEventListener("keydown", (e) => {
  if (e.key !== "?" || e.metaKey || e.ctrlKey || e.altKey) return;
  const el = document.activeElement;
  if (isTyping(el)) return;
  e.preventDefault();
  toggleHelp();
});

// ---- the field renders its own contents ----------------------------------
// `$q` becomes a field that draws the people in it as faces (searchfield.js); everything below
// still reads and writes `$q.value`. Mounted before applyUrl() assigns `$q.value`.

/**
 * Who the picker offers for a half-typed `from:`/`to:`: a NIP-50 profile search on the
 * authenticated socket, ranked by the reader. A pasted hex key resolves to itself.
 */
async function lookupAuthors(partial, signal) {
  const direct = pubkeyParam(partial);
  if (direct) { await enrichProfiles([direct]).catch(() => {}); return [direct]; }
  await ensureLogin();
  // [signal] is the picker retiring this lookup; an aborted REQ is never sent, or is CLOSEd.
  const events = await relay.req({ kinds: [0], search: askString(partial), limit: 12 }, undefined, { signal });
  seedProfiles(events);
  return [...new Set(events.map((e) => e.pubkey))];
}

// The reader's own kind 10009 and its private half; the picker drew before a decrypt landed,
// and `field` is declared below, so the catch covers the TDZ.
const ownList = new OwnGroups({
  who: me,
  read: (filter) => relay.req(filter),
  unlocked: () => { try { field.refreshGroups(); } catch (e) { /* nothing mounted, so nothing is showing */ } },
});

/**
 * Which groups the picker offers for a half-typed `group:`: the reader's own kind 10009 and a
 * NIP-50 search over kind 39000, never folded into one row (shared/groups.js). The decrypt
 * prompt is raised here, on first use of `group:`, not on page load.
 */
async function lookupGroups(partial, signal) {
  await ensureLogin().catch(() => {});
  const own = await ownList.candidates().catch(() => []);
  // Started, not awaited: the public rows return now, and the picker re-asks when the dialog is answered.
  if (ownList.shouldAsk()) ownList.unlock();
  const secret = ownList.opened();
  let found = [];
  try {
    // `group:` alone is "show me my groups", not a match-all over every 39000.
    if (partial) found = await relay.req({ kinds: [39000], search: askString(partial), limit: 12 }, undefined, { signal });
  } catch (e) { found = []; }
  const meta = found.map(metaGroup).filter(Boolean);
  const hosts = [...new Set(meta.map((g) => g.host).filter(Boolean))];
  if (hosts.length) await enrichProfiles(hosts).catch(() => {});
  const rows = rankGroups(partial, { own: [...own, ...secret], meta });
  // Rows go in as candidates, so groupnames.js still tells a list name from a corpus name.
  seedGroupNames(rows);
  return { rows, lock: ownList.lockState() };
}

/** Every human edit of the field, whatever made it — typing, paste, a pick. */
function onQueryEdit() {
  const text = $q.value.trim();
  document.body.classList.toggle("has-query", text.length > 0);
  clearTimeout(debounceTimer);
  // The pickers and the preview share one square of screen and the arrow keys.
  if (!text || field.picking) { closePopup(); return; }
  armPopup(text);
}

// The painter goes in because which lens fills a chip is app state.
const field = mountSearchField($q, $mentions, {
  lookup: lookupAuthors, lookupGroup: lookupGroups, unlockGroups: () => ownList.retry(),
  onEdit: onQueryEdit, onSubmit: submitField, paintScores: scores.paint,
});
repaintWith(() => field.repaint());

// The last ranked ask, so Enter after a type-ahead is one search, not two.
const asks = new AskCache();

const s = {
  ...noAnswer(),
  ...noPages(),
};

/**
 * The type-ahead's answers, kept apart from the results view's, so a keystroke over a page of
 * results does not replace `hits` under the pager.
 */
const pop = {
  ...noAnswer(),
  // ---- the ask in flight, which the results view may take over or close ----
  inFlightFor: null, // the text the in-flight ask is for; null when none is
  abort: null,       // its AbortController — see runFull()
};

let debounceTimer = null;
let activeKey = null;

/** The text waiting for the popup while an ask is in flight, latest only; one type-ahead ask at a time. */
let popupQueued = null;

/**
 * Only what the avatar and the "ranking as" control cannot show: an error, or being signed out by
 * choice.
 */
function renderWhoami() {
  renderMe();
  $whoami.textContent =
    loginSettled() && !me() && !wantsSignIn()
      ? observers.viewingAs
        ? "signed out — ranked through the observer you picked"
        : "signed out — the whole corpus, unranked (include:spam)"
      : "";
}

function renderChips() {
  $chips.innerHTML = KIND_TABS.map((t, i) =>
    `<button class="chip${t === tab ? " on" : ""}" data-tab="${i}" role="tab" aria-selected="${t === tab}">${esc(t.label)}</button>`
  ).join("");
}

const skelCards = (n) => Array.from({ length: n }, () =>
  `<div class="skel-card">
     <div class="skel-line" style="width:34%"></div>
     <div class="skel-line" style="width:92%"></div>
     <div class="skel-line" style="width:66%"></div>
   </div>`).join("");

const skelRows = (n) => Array.from({ length: n }, () =>
  `<div class="skel-row">
     <div class="skel-dot"></div>
     <div style="flex:1">
       <div class="skel-line" style="width:42%"></div>
       <div class="skel-line" style="width:74%;margin-top:8px"></div>
     </div>
   </div>`).join("");

/** "Nothing matched" against "nothing could match": an `until` before `since` excludes everything. */
function emptyWindow(text) {
  const q = parseQuery(text || "");
  return q.since != null && q.until != null && q.since > q.until;
}

// `empty` is what a view that was asked no question says; the feed has none.
function statusBody(st, placeholder, empty) {
  if (st.error) return `<div class="error">${esc(st.error)}</div>`;
  if (st.loading && !st.hits.length) return placeholder;
  if (!st.hits.length) {
    if (empty) return empty;
    const why = emptyWindow(st.hitsFor)
      ? "The window is empty — until: is before since:, so nothing can fall inside it."
      : "Try a different term, or widen the filter above.";
    return `<div class="empty"><b>No results</b>${esc(why)}</div>`;
  }
  return null;
}

function renderPopup() {
  const busy = pop.loading || pop.error;
  const meta = busy ? "" : [`${pop.hits.length}`, pop.lastMs != null ? `${pop.lastMs} ms` : ""].filter(Boolean).join(" · ");
  const head = `<div class="popup-head"><span>Results</span><span class="timing">${meta}</span></div>`;
  const body = statusBody(pop, skelRows(3)) ?? pop.hits.slice(0, POPUP_LIMIT).map(popupRow).join("");
  $popup.innerHTML = head + body;
  markActive($popup, $q, activeKey); // names land after the rows, and repaint them
  scores.paint();
}

/**
 * Which corpus this feed is, in one line; the title answers why the "ranking as" lens does not
 * apply here.
 */
const lensNote = () =>
  `<div class="prov" title="The feed is a plain NIP-01 read, so the &quot;ranking as&quot; lens — a NIP-50 observer: extension — applies to searches, not here.">` +
  (me()
    ? "newest first, through your own web of trust — the relay drops authors below your trust floor"
    : "newest first, the whole corpus — sign in (the avatar in the field) to read it through your web of trust") +
  `</div>`;

/** "Latest", and what it was narrowed to: the lit chip can be off screen on a phone. */
const feedTitle = () => (tab.kinds ? `Latest &middot; ${esc(tab.label)}` : "Latest");

/** The list heading every card list wears: a name, and whatever goes right. */
const listHead = (title, right) =>
  `<div class="list-head"><div class="list-title">${title}</div><div class="list-right">${right}</div></div>`;

/** The cards, and the repaints that must follow them: score chips, the cursor and nip05 marks. */
function paintList($el, html) {
  $el.innerHTML = html;
  scores.paint();
  paintCursor();
  watchNip05();
}

/** The feed page: the same cards as a search, over a list nobody searched for. */
function renderFeed() {
  const stats = s.error ? "" : `${s.hits.length} event${s.hits.length === 1 ? "" : "s"} · ${s.lastMs ?? "?"} ms`;
  // An empty feed is about the index or the trust floor, never a query.
  const empty = `<div class="empty"><b>Nothing here yet</b>` +
    (me()
      ? "This relay holds no recent posts from anyone your web of trust reaches."
      : "This relay's index holds no recent posts of these kinds.") +
    (tab.kinds ? ` The ${esc(tab.label)} filter is on — pick Everything for the whole feed.` : "") +
    `</div>`;
  // No Export button: a time-ordered list has no ranking to defend.
  const body = statusBody(s, skelCards(4), empty) ?? s.hits.map((ev) => card(ev)).join("");
  paintList($results, listHead(feedTitle(), `<span class="list-stats">${stats}</span>`) + lensNote() + body);
}

// ---- the same feed, three cards, under the hero ---------------------------
// Only for a signed-in reader: signed out the same read is the firehose, which the hero does
// not stand behind. Its own state of the same shape as `s`, driven by the same run().
const feedPreview = { ...noAnswer(), reader: null, tab: null };

function hideFeedPreview() {
  feedPreview.requestId++;   // whatever is in flight must not reveal this again
  $feedPreview.hidden = true;
  $feedPreview.innerHTML = "";
  document.body.classList.remove("has-feed-preview");
}

function renderFeedPreview() {
  // Nothing and nothing coming, including the error path: the hero stays the hero.
  if (!feedPreview.loading && !feedPreview.hits.length) { hideFeedPreview(); return; }
  const body = feedPreview.hits.length
    ? feedPreview.hits.map((ev) => card(ev)).join("")
    : skelCards(PREVIEW_CARDS);
  // The link carries the chip: "see more" of these three.
  paintList($feedPreview, listHead(feedTitle(), `<a class="feed-more" href="${feedUrl(tab)}">See more &rarr;</a>`) + body);
}

/**
 * Draw the preview if this is the hero and there is a reader. It keeps the cards through the
 * wait, except across a change of reader or of chip.
 */
async function showFeedPreview() {
  const my = feedPreview.requestId;
  try { await ensureLogin(); } catch (e) {}
  // Anything that left the hero, and any second call, moved the counter on.
  if (my !== feedPreview.requestId) return;
  if (!me() || !$results.hidden) { hideFeedPreview(); return; }
  if (feedPreview.reader !== me() || feedPreview.tab !== tab) {
    feedPreview.hits = [];
    feedPreview.reader = me();
    feedPreview.tab = tab;
  }
  $feedPreview.hidden = false;
  document.body.classList.add("has-feed-preview");
  run(feedPreview, () => fetchFeed(PREVIEW_CARDS), KEEP, renderFeedPreview);
}

/**
 * The pager, redrawn without touching the cards: an innerHTML rewrite of the list re-arms the
 * lazy-media observers and takes any selection with it.
 */
function repaintPager() {
  const foot = $results.querySelector(".pager-foot");
  if (!foot) { renderResults(); return; }
  foot.innerHTML = pager.html();
}

/**
 * One page of the results and the pager; the cut happens here because a NIP-01 filter has a `limit`
 * and no offset.
 */
function renderResults() {
  const shown = pageOf(s.hits, s.page);
  const stats = s.error ? "" : `${pager.range(shown)} · ${s.lastMs ?? "?"} ms`;
  const right = `<span class="list-stats">${stats}</span>` +
    `<button type="button" id="export" class="export" title="Download this search and its results as text">Export</button>`;
  // Not `.map(card)`: map would hand the index as card's opts argument. A page with no cards
  // under a buffer that has some is the reader having outrun the preload.
  const body = statusBody(s, skelCards(4)) ??
    (shown.length ? shown.map((ev) => card(ev)).join("") : skelCards(3)) +
    `<div class="pager-foot">${pager.html()}</div>`;
  paintList($results, listHead(esc(tab.label), right) + body);
}

/** Turn to page [n], from the pager's clicks; a URL restore comes in through runFull(). */
function goPage(n) {
  if (!pager.turn(n)) return;
  // A page turn is a place: Back undoes it. Pushed here rather than through syncUrl(), which reads the box.
  goTo(pageUrl());
  renderResults();
  // Back to the top of the list, clear of the sticky toolbar.
  $results.style.scrollMarginTop = Math.ceil($hero.getBoundingClientRect().height) + 12 + "px";
  $results.scrollIntoView({ block: "start" });
  pager.preload();
}

/**
 * The url of this page of these results, named from `hitsFor` and never from the search box,
 * which may hold the next query half-typed.
 */
const pageUrl = () => currentUrl(s.hitsFor || $q.value.trim(), true, s.page);

const pager = new Pager(s, { render: renderResults, repaint: repaintPager, url: pageUrl });

function openPopup() {
  $popup.classList.add("open");
  $q.setAttribute("aria-expanded", "true");
  $q.setAttribute("aria-controls", "popup");
}
function closePopup() {
  popupQueued = null; // a text that queued for the popup is not run into a popup that closed
  $popup.classList.remove("open");
  // Two listboxes hang off one combobox; when the picker is up these describe it.
  if (!field.pickerOpen) {
    $q.setAttribute("aria-expanded", "false");
    $q.removeAttribute("aria-activedescendant");
  }
  activeKey = null;
}
/** Move the popup's highlight by [delta]. Counted on screen: a skeleton keeps the last answer's hits behind it. */
function movePopup(delta) {
  activeKey = wrapIndex(activeKey, $popup.querySelectorAll('[role="option"]').length, delta);
  markActive($popup, $q, activeKey, { scroll: true });
}

// Never over the people picker: a debounced type-ahead can land after the `from:` was started.
function runPopup(text) {
  if (field.picking) return;
  if (pop.loading) { popupQueued = text; return; }
  popupQueued = null;
  activeKey = null; // a row picked in the last answer is not that row of this one
  openPopup();
  const abort = new AbortController();
  pop.inFlightFor = text;
  pop.abort = abort;
  // askLimit(0), the results view's first ask, so Enter reuses this answer.
  run(pop, () => search(text, askLimit(0), false, abort.signal), KEEP, renderPopup).then((live) => {
    if (pop.abort === abort) { pop.inFlightFor = null; pop.abort = null; }
    const next = popupQueued;
    popupQueued = null;
    // Only while the popup is still the view and the box still says the text, and through the
    // debounce again.
    if (live && next != null && next !== text && $q.value.trim() === next) armPopup(next);
  });
}

/** Run the popup for [text] once the box has held it for a debounce. */
function armPopup(text) {
  clearTimeout(debounceTimer);
  debounceTimer = setTimeout(() => { if ($q.value.trim() === text) runPopup(text); }, DEBOUNCE_MS);
}

/**
 * The full results view, opening on [page]: 0 for every way in but a restore. The first ask is
 * firstAsk(page) so a deep-linked `?page=4` is drawable the moment the answer lands.
 */
function runFull(text, page = 0) {
  clearTimeout(debounceTimer); // a type-ahead in flight would re-open the popup over the results
  pop.requestId++;             // and its answer must not repaint a popup this view has closed
  // A type-ahead for this text is this view's answer (shared/asks.js). One for any other text
  // holds the connection's ranked-read lane at the relay, so it is closed and the submit takes it.
  if (pop.abort && pop.inFlightFor !== text) pop.abort.abort();
  cancelEntity(); // a search launched from an entity page must not be painted over by its fetch
  hideFeedPreview();   // the hero's preview is not part of a results page
  document.title = "SearchOverTrust";
  closePopup();
  field.close(); // Enter with nothing highlighted searches; the picker is done
  // j/k are letters while a caret is in a text field; on a phone this also puts the keyboard away.
  $q.blur();
  $results.hidden = false;
  document.body.classList.add("searching");
  document.body.classList.remove("feed"); // searching from the feed leaves it
  // A new answer, so the pager starts over. Before syncUrl(), which writes the page number.
  pager.reset();
  s.page = page;
  const ask = firstAsk(page);
  // The pager's handle on this view. A thunk, so every control change re-runs from page one.
  s.more = (limit) => search(text, limit, true);
  // Every way into the full view converges here, so this is where the URL learns about it.
  syncUrl();
  run(s, () => search(text, ask, true), REPLACE, renderResults).then((live) => {
    if (!live || s.error) return;
    // If the page run() drew does not exist, draw the one that does.
    if (pager.settle()) renderResults();
    pager.preload();
  });
}

/** The feed page: the newest [PAGE_CARDS] content events, full cards. */
function runFeed() {
  clearTimeout(debounceTimer);
  pop.requestId++;
  // No pager: the feed's only cursor would be `until`, a different mechanism.
  pager.reset();
  cancelEntity();
  hideFeedPreview();   // the preview and the page are the same feed; one at a time
  document.title = `SearchOverTrust — latest${tab.kinds ? ` ${tab.label.toLowerCase()}` : ""}`;
  closePopup();
  field.close();
  $q.blur();   // a full-page list takes the keyboard, exactly as a search does
  $results.hidden = false;
  // `feed` hides the Filters half of the bar, whose extensions this view does not send, and keeps
  // the chips.
  document.body.classList.add("searching", "feed");
  syncUrl();
  run(s, () => fetchFeed(PAGE_CARDS), REPLACE, renderFeed);
}

/**
 * A picked popup result opens as its own page, through the same pushState + applyUrl() pair as any
 * internal link.
 */
function openPicked(ev) {
  // selfHref, not a second spelling of the same rule; it also guards a missing id.
  const href = ev && selfHref(ev);
  if (href) navigate(href);
}
/** Is the feed page the view on screen? One spelling, three readers. */
const onFeed = () => document.body.classList.contains("feed");

function rerun() {
  // The entity view gates on the reader's web of trust, and `$q` is empty on it.
  const seg = entitySeg();
  if (seg) { openEntity(seg); return; }
  // The feed's answer changes with who is asking and which chip is on.
  if (onFeed()) { runFeed(); return; }
  const text = $q.value.trim();
  // The hero's preview is the same feed, so it answers the same chip. Nothing goes to the URL.
  if (!text) { if ($results.hidden) showFeedPreview(); return; }
  if (!$results.hidden) runFull(text);
  else if ($popup.classList.contains("open")) runPopup(text);
}

/** Back to the landing hero. The view change only; history restore uses this too, and must not push. */
function showHero() {
  clearTimeout(debounceTimer);
  cancelEntity(); // same for "← Search" out of an entity page mid-fetch
  document.title = "SearchOverTrust";
  forget(s); forget(pop);
  s.lastMs = null;
  pager.reset();
  $q.value = "";
  $results.hidden = true;
  $results.innerHTML = "";
  document.body.classList.remove("searching", "has-query", "feed");
  closePopup();
  // Every route to the hero goes through here, so the preview is drawn here.
  showFeedPreview();
}

/** The hero as a navigation (clear button, brand click), pushed so Back returns to the search. */
function reset() {
  showHero();
  syncUrl();
  $q.focus();
}

/**
 * Enter in the search box, however it arrived; searchfield.js also calls this off `beforeinput` for
 * a phone's action key.
 */
function submitField() {
  // An arrowed-to row is a selection; a plain Enter is the full search.
  if ($popup.classList.contains("open") && activeKey != null) { openPicked(pop.hits[activeKey]); return; }
  const text = $q.value.trim();
  if (text) runFull(text);
}

$q.addEventListener("keydown", (e) => {
  // The picker gets first refusal while open.
  if (field.handleKey(e)) return;
  if (e.key === "Enter") {
    e.preventDefault();
    submitField();
  } else if (e.key === "ArrowDown") {
    if ($popup.classList.contains("open")) { e.preventDefault(); movePopup(1); }
  } else if (e.key === "ArrowUp") {
    if ($popup.classList.contains("open")) { e.preventDefault(); movePopup(-1); }
  } else if (e.key === "Escape") {
    closePopup();
  }
});

$clear.addEventListener("click", reset);

// "/" focuses the search box, except while typing and while the syntax sheet is up: a
// document-level keydown still arrives under a modal <dialog>.
document.addEventListener("keydown", (e) => {
  if (e.key !== "/" || e.metaKey || e.ctrlKey || e.altKey) return;
  const el = document.activeElement;
  if (!el || isTyping(el) || $help.open) return;
  e.preventDefault();
  $q.focus();
  $q.select();
});

// ---- j and k walk the results --------------------------------------------
// The cursor is an event id, not a row number: names and reply parents repaint the list after
// the cards land.
let cursorId = null;

// Only cards that open something: a permalink card carries no `data-href`.
const cursorCards = () => [.../** @type {NodeListOf<HTMLElement>} */ ($results.querySelectorAll(".result[data-href]"))];
const cursorAt = (cards) => cards.findIndex((el) => el.dataset.id === cursorId);

/**
 * Draw the cursor after every render. An id the list no longer holds is dropped, but only
 * against a list that has cards: every search paints a skeleton first.
 */
function paintCursor() {
  const cards = cursorCards();
  const at = cursorAt(cards);
  if (at < 0 && cards.length) cursorId = null;
  cards.forEach((el, i) => el.classList.toggle("cursor", i === at));
}

function moveCursor(cards, delta) {
  const el = cards[stepIndex(cursorAt(cards), cards.length, delta)];
  cursorId = el.dataset.id;
  paintCursor();
  // `nearest` knows nothing about the sticky toolbar.
  el.style.scrollMarginTop = Math.ceil($hero.getBoundingClientRect().height) + 12 + "px";
  el.style.scrollMarginBottom = "12px";
  el.scrollIntoView({ block: "nearest" });
}

document.addEventListener("keydown", (e) => {
  const move = navKey(e, document.activeElement);
  if (!move || $results.hidden || $help.open) return;
  const cards = cursorCards();
  // Nothing to walk, so the key is not ours; decided before preventDefault().
  if (!cards.length) return;
  if (move === "open") {
    // Enter is ours only while the cursor is on something.
    const el = cards[cursorAt(cards)];
    if (!el) return;
    e.preventDefault();
    navigate(el.dataset.href);
    return;
  }
  e.preventDefault();
  // A type-ahead preview left open over the list is furniture now.
  closePopup();
  moveCursor(cards, move === "next" ? 1 : -1);
});

$popup.addEventListener("mousedown", (e) => {
  const item = e.target.closest(".popup-item");
  if (!item) return;
  e.preventDefault();
  openPicked(pop.hits[Number(item.dataset.idx)]);
});

document.addEventListener("click", (e) => { if (!e.target.closest(".search-wrap")) closePopup(); });
$q.addEventListener("focus", () => {
  // Never over a half-written `from:`/`to:`; the picker owns that box.
  if (field.picking) return;
  const text = $q.value.trim();
  if (pop.hits.length && pop.hitsFor === text && text && $results.hidden) openPopup();
});

// Clicks inside a list of cards, for the results view and the hero's preview.
// `hitsOf` is a thunk because each answer replaces the preview's array.
const cardClicks = (hitsOf) => (e) => {
  // The pager's buttons are delegated here, before the `button` bail-out below.
  const pg = e.target.closest(".pg");
  if (pg) { goPage(Number(pg.dataset.page)); return; }
  if (e.target.closest("#export")) {
    const blob = new Blob([exportText()], { type: "text/plain;charset=utf-8" });
    const a = document.createElement("a");
    const slug = ($q.value.trim().replace(/[^a-z0-9]+/gi, "-").replace(/^-|-$/g, "") || "search").slice(0, 40);
    a.href = URL.createObjectURL(blob);
    a.download = `sot-${slug}-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "")}.txt`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 10000);
    return;
  }
  // The provenance row's overflow: the pills are already in the DOM behind `hidden`.
  const more = e.target.closest(".prov-more");
  if (more) {
    const open = more.getAttribute("aria-expanded") === "true";
    for (const pill of more.parentElement.querySelectorAll(".prov-pill.extra")) pill.hidden = open;
    more.setAttribute("aria-expanded", String(!open));
    more.textContent = open ? more.dataset.label : "show fewer";
    return;
  }
  const btn = e.target.closest(".raw-toggle");
  if (btn) {
    const box = btn.parentElement.querySelector(".raw-body");
    if (!box.hidden) { box.hidden = true; btn.textContent = "json"; return; }
    const ev = hitsOf().find((h) => h.id === btn.dataset.id);
    // Serialised only when asked for, and only once.
    if (!box.textContent) box.textContent = ev ? JSON.stringify(ev, null, 2) : "(no longer in the current results)";
    box.hidden = false;
    btn.textContent = "hide json";
    return;
  }
  // The card itself opens its own page. Not over a real control, a text selection, or the json
  // block a reader just opened.
  if (e.target.closest("a, button, input, textarea, select, label, audio, video, summary, .raw")) return;
  // `getSelection()` may return null, and String(null) is truthy.
  const sel = window.getSelection && window.getSelection();
  if (sel && String(sel).trim()) return;
  const art = e.target.closest(".result[data-href]");
  if (art) { e.preventDefault(); navigate(art.dataset.href); }
};
$results.addEventListener("click", cardClicks(() => s.hits));
$feedPreview.addEventListener("click", cardClicks(() => feedPreview.hits));

$chips.addEventListener("click", (e) => {
  const chip = e.target.closest(".chip");
  if (!chip) return;
  tab = KIND_TABS[Number(chip.dataset.tab)];
  renderChips();
  rerun();
});

$sort.addEventListener("change", () => { renderAdvCount(); rerun(); });
$spam.addEventListener("change", () => { renderAdvCount(); rerun(); });

// ---- the URL is the search ------------------------------------------------
// Both directions are urlstate.js; this half reads and writes the controls.

/**
 * The url for the page as it stands, optionally with a different query, which is what a
 * hashtag chip navigates to. Knows nothing about the feed; "where am I now" is syncUrl's question.
 */
function currentUrl(text = $q.value.trim(), showing = !$results.hidden, page = s.page) {
  return searchUrl({ text, showing, page, tab, tabs: KIND_TABS, sort: $sort.value, spam: $spam.checked, viewingAs: observers.viewingAs });
}

function syncUrl() {
  // The feed url is the flag and the chip, since the view reads nothing else.
  pushUrl(onFeed() ? feedUrl(tab) : $results.hidden ? "/" : currentUrl());
}

/** The identifier this page is showing, or null when it is showing anything else. */
const entitySeg = () => entitySegOf(location.pathname);

/** Draw the entity view for [seg]: the one call, so the router and [rerun] cannot open it two ways. */
function openEntity(seg) {
  // seedRow is the same thunk the results list runs, so a permalink and a card agree on who vouched.
  return showEntity(seg, {
    paintScores: scores.paint,
    ensureLogin,
    setHits: (evs) => { s.hits = evs; },
    seedRow: (events) => rowSeed(events, "own")(),
  });
}

/**
 * URL to page, the single restore path: initial load, Back and Forward. Returns whether it
 * started a search, so boot knows whether sign-in is already being driven.
 */
function applyUrl() {
  return whileRestoring(() => {
    const want = readSearch(location.search, KIND_TABS);
    const seg = entitySeg();
    if (seg) {
      clearTimeout(debounceTimer);
      forget(s); forget(pop); // cancel any in-flight search or type-ahead render
      pager.reset();
      // The lens is part of a permalink only when the URL carries one: a click keeps the session's
      // observer.
      if (want.as) observers.restore(want.as);
      $q.value = "";
      hideFeedPreview();
      document.body.classList.remove("has-query", "feed");
      document.body.classList.add("searching");
      closePopup();
      $results.hidden = false;
      openEntity(seg);
      return false; // no search running; boot still signs in eagerly
    }
    cancelEntity(); // leaving the entity view invalidates its in-flight fetch
    document.title = "SearchOverTrust";
    tab = want.tab;
    renderChips();
    // The feed takes no q and none of the bar's extensions, so those go back to their defaults;
    // the tab is read, not cleared.
    if (want.feed) {
      // A url naming two views, or an unknown tab, is corrected to what is on screen; replaceState,
      // the same place spelled properly.
      if (location.search !== feedUrl(tab).slice(1)) history.replaceState(null, "", feedUrl(tab));
      $sort.value = "";
      $spam.checked = false;
      observers.apply(null, null); // last: it recounts the badge, and the two
                                  // above fire no `change` of their own
      $q.value = "";
      document.body.classList.remove("has-query");
      runFeed();
      return true;
    }
    $sort.value = want.sort;
    if ($sort.selectedIndex < 0) $sort.value = ""; // an unknown sort is no sort
    $spam.checked = want.spam;
    observers.restore(want.as); // recounts the badge for all three: setting the
                               // two above fires no `change` of its own
    $q.value = want.text;
    document.body.classList.toggle("has-query", !!want.text);
    if (want.text) runFull(want.text, want.page); else showHero();
    return !!want.text;
  });
}

window.addEventListener("popstate", applyUrl);

// Internal navigation: every link stays a real <a>, but a plain left click becomes a pushState
// render instead of a reload that would tear down the socket and its NIP-42 auth.
document.addEventListener("click", (e) => {
  if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
  const a = e.target.closest("a[href^='/']");
  if (!a) return;
  const href = a.getAttribute("href");
  const to = linkTarget(href);
  if (!to) return;
  e.preventDefault();
  if (to.view === "home") reset();
  // A hashtag chip is a search, rebuilt through currentUrl() so the filters it does not name are
  // kept, and on page one: a hashtag clicked on page four is a different search.
  else if (to.view === "search") navigate(currentUrl(to.text, true, 0));
  else navigate(href);
});

// ---- media that loads when it is nearly on screen -------------------------
// A video's url waits in `data-src` until the card is a screen away. Armed from a
// MutationObserver because cards are inserted from more than one place.
const loadMedia = (v) => { v.src = v.dataset.src; delete v.dataset.src; };
const nearViewport = "IntersectionObserver" in window
  ? new IntersectionObserver((entries, obs) => {
      for (const e of entries) if (e.isIntersecting) { loadMedia(e.target); obs.unobserve(e.target); }
    }, { rootMargin: "500px 0px" })
  : null;
function armMedia(root) {
  if (!root || root.nodeType !== 1) return;
  const vids = [...root.querySelectorAll("video[data-src]")];
  if (root.matches("video[data-src]")) vids.push(root);
  // No IntersectionObserver is no lazy loading, not a page of dead players.
  for (const v of vids) nearViewport ? nearViewport.observe(v) : loadMedia(v);
}
new MutationObserver((records) => {
  for (const r of records) for (const n of r.addedNodes) armMedia(n);
}).observe(document.body, { childList: true, subtree: true });

/** An internal path as a pushState render: the one place a href becomes a view. */
function navigate(href) {
  goTo(href);
  applyUrl();
}

// The face from the last load, drawn on the first paint as an assumption sign-in corrects.
// Chips render here too: the entity branch of applyUrl() returns before drawing them.
assumeRememberedFace();
renderChips();
renderWhoami();
// The anonymous reference socket, warmed at boot.
refConn().catch(() => {});
// A restored search drives sign-in itself; an idle load signs in eagerly.
if (!applyUrl()) ensureLogin().then(renderWhoami).catch(() => renderWhoami());
// Focus the box when the page is the box, and never on a phone, where a scripted focus()
// cannot raise the keyboard (softKeyboard() is that distinction).
if ($results.hidden && !softKeyboard()) $q.focus();
