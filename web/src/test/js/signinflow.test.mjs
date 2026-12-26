// Sign-in as it unfolds: sockets that drop, prompts left open, readers who refuse or leave. The
// relay is a fake that challenges on open and accepts every AUTH; the extension answers when told.
import "./clock.mjs";
import assert from "node:assert/strict";

const A = "a".repeat(64), B = "b".repeat(64);
let challenges = 0, reachable = true, challenging = true;
class FakeRelay {
  static OPEN = 1;
  constructor() {
    this.readyState = 0;
    setTimeout(() => {
      if (!reachable) { this.readyState = 3; this.onerror?.(); this.onclose?.(); return; }
      this.readyState = 1;
      this.onopen?.();
      if (challenging) this.say(["AUTH", `challenge-${++challenges}`]);
    }, 1);
  }
  say(msg) { this.onmessage?.({ data: JSON.stringify(msg) }); }
  send(text) {
    const [type, arg] = JSON.parse(text);
    if (type === "AUTH") setTimeout(() => this.say(["OK", arg.id, true, ""]), 1);
    if (type === "REQ") setTimeout(() => this.say(["EOSE", arg]), 1);
  }
  close() { this.readyState = 2; setTimeout(() => { this.readyState = 3; this.onclose?.(); }, 3); }
}
globalThis.WebSocket = FakeRelay;
globalThis.location = { protocol: "https:", host: "relay.test" };
globalThis.document = { cookie: "" };
globalThis.localStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };

// The extension: `open` holds the prompts nobody has answered yet.
let account = A, open = [], prompts = 0, ids = 0;
let answer = "yes";
const sign = (event) => ({ ...event, id: `id-${++ids}`, pubkey: account });
globalThis.window = {
  addEventListener: () => {},
  nostr: {
    getPublicKey: async () => account,
    signEvent: (event) => {
      prompts++;
      if (answer === "yes") return Promise.resolve(sign(event));
      if (answer === "no") return Promise.reject(new Error("user rejected"));
      return new Promise((resolve, reject) => open.push({ yes: () => resolve(sign(event)), no: () => reject(new Error("user rejected")) }));
    },
  },
};

const S = await import(new URL("../../main/resources/web/signin.js", import.meta.url));
const { relay } = await import(new URL("../../main/resources/web/shared/conn.js", import.meta.url));
const ok = (name) => console.log(`  ✓ ${name}`);
const wait = (ms = 15) => new Promise((r) => setTimeout(r, ms));
const drop = async () => { relay.ws?.close(); await wait(); };
const heard = [];
S.onSignIn({ unproved: (e) => heard.push(e ? e.message : null) });
/** What the avatar's click does with the socket when the reader signs out. */
const signOut = async () => { S.signOut(); relay.ws?.close(); await relay.connect(); await wait(); };
const reset = () => { open = []; prompts = 0; heard.length = 0; };

// A press while the page's own attempt is still waiting on the extension.
{
  answer = "later";
  const boot = S.ensureLogin();
  await wait();
  const press = S.signIn();
  await wait();
  assert.equal(prompts, 1, "the press joins the prompt already open");
  open[0].yes();
  await Promise.all([boot, press]);
  assert.equal(S.me(), A);
  assert.equal(relay.authed, true);
  ok("a press during the page's own attempt is one prompt");
}

// The socket drops, and everything on the page reads at once.
{
  await drop();
  reset();
  answer = "later";
  const reads = Array.from({ length: 5 }, () => S.ensureLogin());
  await wait();
  assert.equal(prompts, 1, "five reads after a dropped socket are one prompt");
  open[0].yes();
  await Promise.all(reads);
  assert.equal(S.me(), A);
  assert.equal(relay.authed, true);
  ok("a dropped socket is renewed with one prompt, however many reads wait on it");
}

// A network failure is not a refusal: the reader stays who they were and the next read tries again.
{
  await drop();
  reset();
  answer = "yes";
  reachable = false;
  await assert.rejects(S.ensureLogin());
  assert.equal(S.me(), A, "an unreachable relay signs nobody out");
  assert.deepEqual(heard, []);
  reachable = true;
  await S.ensureLogin();
  assert.equal(relay.authed, true, "…and the next read renews the socket");
  ok("a relay that cannot be reached is retried, not a sign-out");

  await drop();
  reset();
  challenging = false;
  await assert.rejects(S.ensureLogin(), /no NIP-42 challenge/);
  assert.equal(S.me(), A, "nor does one slow to send its challenge");
  assert.equal(prompts, 0);
  relay.ws.close();
  await wait();
  challenging = true;
  await S.ensureLogin();
  assert.equal(relay.authed, true);
  ok("a relay that sent no challenge refused nobody");
}

// Sign out with the renewal's prompt still on screen, then answer it.
for (const reply of ["yes", "no"]) {
  await drop();
  reset();
  answer = "later";
  const read = S.ensureLogin();
  await wait();
  assert.equal(open.length, 1);
  await signOut();
  answer = "yes";
  open[0][reply]();
  await read;
  await wait();
  assert.equal(S.me(), null, `signed out stays signed out when the old prompt is answered "${reply}"`);
  assert.equal(S.claimed(), null);
  assert.equal(relay.authed, false, "nothing authenticates the new socket");
  assert.equal(prompts, 1, "…and nobody is asked to sign for it");
  assert.deepEqual(heard, [], "the answer to a prompt nobody is waiting on is not an error to show");
  await S.signIn();
  assert.equal(S.me(), A, "signing in again starts afresh");
}
ok("a prompt answered after sign-out signs nobody in");

// The old prompt outlives the account it was for.
{
  await drop();
  reset();
  answer = "later";
  const read = S.ensureLogin();
  await wait();
  await signOut();
  account = B;
  answer = "yes";
  await S.signIn();
  account = A;
  open[0].yes();
  await read;
  await wait();
  assert.equal(S.me(), B, "the account signed in since is the one that stays");
  assert.equal(relay.authed, true);
  account = B;
  ok("an old account's prompt does not replace the new one");
}

// A refusal is a decision, as it is on the first attempt.
{
  await drop();
  reset();
  answer = "no";
  await Promise.all([S.ensureLogin(), S.ensureLogin()]);
  assert.equal(S.me(), null, "nobody is proved");
  assert.deepEqual(heard, ["user rejected"], "said once");
  await S.ensureLogin();
  await S.ensureLogin();
  assert.equal(prompts, 1, "no later read asks again");
  answer = "yes";
  await S.signIn();
  assert.equal(S.me(), B, "the avatar still signs in");
  ok("a refused renewal downgrades once and is not asked again");
}

console.log("signinflow: one prompt at a time, a refusal is final, and a sign-out outlives every open prompt");
process.exit(0);
