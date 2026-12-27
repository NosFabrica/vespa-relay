// A fleet of make-believe relays on one loopback port, for `MonitorStressProbe`. What a relay does
// is the first word of the name it is dialled under (`prime-12.stress`), so the probe and
// the fleet share nothing but the vocabulary below. No dependencies; prints `ready` once it listens.
//
//   node relay/tools/relay-fleet.mjs [port] [answer delay ms] [drip period ms]
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { createInterface } from "node:readline";

const PORT = Number(process.argv[2] ?? 7447);
const DELAY_MS = Number(process.argv[3] ?? 40);
const DRIP_MS = Number(process.argv[4] ?? 1200);
const STORE = 600;
const NEWEST = Math.floor(Date.now() / 1000) - 9 * 86400;

// A line on stdin naming a phase moves the fleet to it: a `turncoat-*` relay is honest until the first one. The line
// is answered with what each behaviour's hosts were dialled since the last.
let turned = false;
const dialled = {};
createInterface({ input: process.stdin }).on("line", () => {
  turned = true;
  console.log(JSON.stringify(dialled));
  for (const role of Object.keys(dialled)) delete dialled[role];
});

const sha = (s) => createHash("sha256").update(s).digest("hex");
const stores = new Map();
/** The events behind [key], newest first. */
const storeOf = (key) => {
  let s = stores.get(key);
  if (!s) {
    s = Array.from({ length: STORE }, (_, i) => ({ id: sha(`${key}/${i}`), created_at: NEWEST - i * 600 }));
    stores.set(key, s);
  }
  return s;
};
const eventOf = (e, content = "x".repeat(200)) => ({ id: e.id, pubkey: "ab".repeat(32), created_at: e.created_at, kind: 1, tags: [], content, sig: "cd".repeat(64) });

const frame = (text, opcode = 1) => {
  const body = Buffer.from(text);
  const n = body.length;
  const head = n < 126 ? Buffer.from([0x80 | opcode, n]) : n < 65536 ? Buffer.from([0x80 | opcode, 126, n >> 8, n & 255]) : Buffer.alloc(10);
  if (n >= 65536) { head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, body]);
};

/** Whole client frames off [socket], unmasked. */
const readFrames = (socket, onText) => {
  let held = Buffer.alloc(0);
  socket.on("data", (d) => {
    held = Buffer.concat([held, d]);
    for (;;) {
      if (held.length < 6) return;
      let n = held[1] & 127, at = 2;
      if (n === 126) { n = held.readUInt16BE(2); at = 4; } else if (n === 127) { n = Number(held.readBigUInt64BE(2)); at = 10; }
      if (held.length < at + 4 + n) return;
      const mask = held.subarray(at, at + 4), body = Buffer.from(held.subarray(at + 4, at + 4 + n));
      for (let i = 0; i < n; i++) body[i] ^= mask[i & 3];
      const op = held[0] & 15;
      held = held.subarray(at + 4 + n);
      if (op === 8) return socket.end(frame("", 8));
      if (op === 9) socket.write(frame(body, 10));
      if (op === 1) onText(body.toString());
    }
  });
};

/** An honest answer to [filter] from the store under [key]. */
const answer = (send, sub, filter, key) => {
  const kinds = filter.kinds;
  if (!kinds || kinds.includes(1)) {
    let left = filter.limit ?? 500;
    for (const e of storeOf(key)) {
      if (left === 0) break;
      if (filter.until !== undefined && e.created_at > filter.until) continue;
      if (filter.since !== undefined && e.created_at < filter.since) break;
      send(["EVENT", sub, eventOf(e)]);
      left--;
    }
  }
  send(["EOSE", sub]);
};

const server = createServer((req, res) => {
  const role = (req.headers.host ?? "").split("-")[0];
  if (role === "mute" || role === "slowdoc") return;
  res.setHeader("content-type", "application/nostr+json");
  // Documents no record can carry: more nips than a relay takes tags, and text no store takes.
  if (turned && role === "turncoatnips") return res.end(JSON.stringify({ name: role, software: "relay-fleet", supported_nips: Array.from({ length: 30000 }, (_, i) => i % 10) }));
  if (turned && role === "turncoattext") return res.end(JSON.stringify({ name: role, software: "relay\u0000fleet\ud800", supported_nips: [1] }));
  res.end(JSON.stringify({ name: role, software: "relay-fleet", supported_nips: [1, 11] }));
});
server.keepAliveTimeout = 2000;

server.on("upgrade", (req, socket) => {
  const host = (req.headers.host ?? "").split(":")[0];
  const role = host.split("-")[0];
  dialled[role] = (dialled[role] ?? 0) + 1;
  const timers = [];
  socket.on("close", () => timers.forEach(clearInterval));
  socket.on("error", () => {});
  // http hands over a half-open socket: a client that hung up is gone.
  socket.on("end", () => socket.destroy());
  if (role === "mute") return;
  if (role === "http404") return socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
  if (role === "http503") return socket.end("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
  // A header line at a time, never the blank one that ends them.
  if (role === "slowupgrade") { socket.write("HTTP/1.1 101 Switching Protocols\r\n"); timers.push(setInterval(() => socket.write("X-Wait: 1\r\n"), DRIP_MS)); return; }
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
      createHash("sha1").update(req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64") + "\r\n\r\n",
  );
  const send = (m) => { if (socket.writable) socket.write(frame(JSON.stringify(m))); };
  if (role === "churn") return socket.destroySoon();
  if (role === "auth") send(["AUTH", sha(host).slice(0, 16)]);
  if (role === "notices") timers.push(setInterval(() => send(["NOTICE", "please wait"]), DRIP_MS));
  let dripped = 0;
  readFrames(socket, (text) => {
    const [verb, sub, filter] = JSON.parse(text);
    if (verb === "AUTH") return send(["OK", sub.id, false, "restricted: not a member"]);
    if (verb === "NEG-OPEN") return setTimeout(() => send(["NOTICE", "ERROR: bad msg: negentropy disabled"]), DELAY_MS);
    if (verb !== "REQ") return;
    setTimeout(() => {
      switch (role) {
        case "silent": case "silentfuture": case "notices": return;
        case "turncoatnips": case "turncoattext": case "turncoatwords": case "turncoat":
          if (!turned) return answer(send, sub, filter, host);
          return send(["CLOSED", sub, role === "turncoatwords" ? "restricted: members\u0000only" : "restricted: members only"]);
        case "auth": return send(["CLOSED", sub, "auth-required: members only"]);
        case "restricted": return send(["CLOSED", sub, "restricted: members only"]);
        // An event per tick, inside any idle window, and never an EOSE.
        case "drip": timers.push(setInterval(() => send(["EVENT", sub, eventOf(storeOf(host)[dripped++ % STORE])]), DRIP_MS)); return;
        // An honest answer whose every event takes a tick.
        case "slow": {
          const page = [];
          answer((m) => page.push(m), sub, filter, host);
          timers.push(setInterval(() => { const m = page.shift(); if (m) send(m); }, DRIP_MS));
          return;
        }
        // Events for as long as the client takes them, and never an EOSE.
        case "flood": {
          const pump = () => {
            while (socket.writable) if (!socket.write(frame(JSON.stringify(["EVENT", sub, eventOf({ id: sha(`${host}/f${dripped}`), created_at: NEWEST - dripped++ }, "y".repeat(2000))])))) return socket.once("drain", pump);
          };
          return pump();
        }
        case "huge": return answer((m) => { if (m[2]?.content) m[2].content = "z".repeat(1 << 20); send(m); }, sub, { ...filter, limit: Math.min(filter.limit ?? 20, 20) }, host);
        case "pathed": return answer(send, sub, filter, host + req.url);
        default: return answer(send, sub, filter, host);
      }
    }, DELAY_MS);
  });
});
server.listen(PORT, "127.0.0.1", 4096, () => console.log("ready"));
