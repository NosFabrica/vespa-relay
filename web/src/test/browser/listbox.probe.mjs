// The two listboxes under app.js in a real Chromium: the type-ahead under the search box and the
// observer picker, driven by the keyboard, with what assistive tech is told at each step. Serves
// web/src/main/resources on :7797 with a fake WebSocket. Exits 1 on the first thing that is off.
//
//     node web/src/test/browser/listbox.probe.mjs
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import assert from "node:assert/strict";
import { execSync } from "node:child_process";

const ROOT = new URL("../../main/resources/", import.meta.url).pathname;
const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml" };
const server = http.createServer((req, res) => {
  const f = new URL(req.url, "http://x").pathname;
  const p = path.join(ROOT, f.startsWith("/web/") ? f : "/index.html");
  if (!fs.existsSync(p)) { res.writeHead(404); res.end(); return; }
  res.writeHead(200, { "content-type": TYPES[path.extname(p)] || "application/octet-stream" });
  res.end(fs.readFileSync(p));
});
await new Promise((r) => server.listen(7797, r));

const { chromium } = await import(`${execSync("npm root -g", { encoding: "utf8" }).trim()}/playwright/index.mjs`);
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1000, height: 700 } });
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
await page.addInitScript(() => {
  const event = (n, kind, content) => ({ id: String(n).repeat(64), kind, pubkey: String(n).repeat(64), tags: [], created_at: 1700000000, content, sig: "0".repeat(128) });
  window.WebSocket = class {
    static OPEN = 1;
    constructor() { this.readyState = 0; setTimeout(() => { this.readyState = 1; this.onopen?.(); }, 1); }
    say(m) { setTimeout(() => this.onmessage?.({ data: JSON.stringify(m) }), 2); }
    send(text) {
      const [type, id, f] = JSON.parse(text);
      if (type !== "REQ") return;
      if (f.kinds?.[0] === 10040 && !f.authors) for (const n of [1, 2]) this.say(["EVENT", id, event(n, 10040, "")]);
      if (f.kinds?.[0] === 0 && f.authors) for (const a of f.authors) this.say(["EVENT", id, event(a[0], 0, `{"name":"person ${a[0]}"}`)]);
      if (f.search?.startsWith("foo")) for (const n of [3, 4, 5]) this.say(["EVENT", id, event(n, 1, `${f.search} ${n}`)]);
      this.say(["EOSE", id]);
    }
    close() { this.readyState = 3; }
  };
});
await page.goto("http://localhost:7797/");

const pointedAt = (field) => page.evaluate((sel) => {
  const row = document.getElementById(document.querySelector(sel).getAttribute("aria-activedescendant") || "");
  return row && { selected: row.getAttribute("aria-selected"), active: row.classList.contains("active"), i: row.dataset.idx ?? row.dataset.i };
}, field);

await page.click("#q");
await page.keyboard.type("foo");
await page.waitForSelector("#popup .popup-item");
await page.keyboard.press("ArrowDown");
await page.keyboard.press("ArrowDown");
assert.deepEqual(await pointedAt("#q"), { selected: "true", active: true, i: "1" }, "the type-ahead says which row it is on");
await page.keyboard.type("d");
await page.waitForFunction(() => /food/.test(document.querySelector("#popup .row-main")?.parentElement.parentElement.textContent || ""));
assert.equal(await pointedAt("#q"), null, "a new answer starts with nothing picked");
await page.keyboard.press("Enter");
await page.waitForFunction(() => location.search.includes("q=food"), null, { timeout: 3000 });
assert.equal(new URL(page.url()).pathname, "/", "…so Enter is the full search, not the old row's number");

await page.click("#advbtn");
await page.focus("#obsfilter");
await page.waitForSelector("#obslist [role=option]");
await page.keyboard.press("ArrowDown");
assert.deepEqual(await pointedAt("#obsfilter"), { selected: "true", active: true, i: "0" });
if (process.argv[2]) await page.screenshot({ path: process.argv[2] });
await page.keyboard.press("Enter");
assert.equal(await page.innerText("#obscurrent"), "person 1", "the keyboard picks an observer");
await page.keyboard.press("ArrowDown");
await page.click("#obslist [role=option] >> nth=1");
assert.equal(await page.innerText("#obscurrent"), "person 2", "and so does the mouse, through the field's blur");
await page.keyboard.press("ArrowDown");
await page.keyboard.press("Escape");
assert.deepEqual(await page.evaluate(() => [document.getElementById("obslist").childElementCount, document.getElementById("adv").open]), [0, true], "one Escape closes one thing");
await page.keyboard.press("Escape");
assert.equal(await page.evaluate(() => document.getElementById("adv").open), false);
assert.deepEqual(errors, []);

console.log("listbox probe: both lists are walked, announced and picked from the keyboard");
await browser.close();
server.close();
