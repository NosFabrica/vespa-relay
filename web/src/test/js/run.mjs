// The web UI's test suite: plain node, no framework, like the pages under test. Every
// `*.test.mjs` beside this file runs in its own process, several at once, and prints whole.
// `./gradlew :web:jsTest` runs it as part of `check`.
import { spawn } from "node:child_process";
import { readdirSync } from "node:fs";
import { availableParallelism } from "node:os";
import { fileURLToPath } from "node:url";

const DIR = fileURLToPath(new URL("./", import.meta.url));
/** A suite that waits for something that never comes fails by name, not by hanging the build. */
const DEADLINE_MS = 60_000;

const queue = readdirSync(DIR).filter((f) => f.endsWith(".test.mjs")).sort();
if (!queue.length) throw new Error(`no suites in ${DIR}`);
const total = queue.length;
const failed = [];

/** One suite; settles when it exits, its output printed in one piece. */
const suite = (file) => new Promise((done) => {
  const child = spawn(process.execPath, [DIR + file], { stdio: ["ignore", "pipe", "pipe"], timeout: DEADLINE_MS });
  const out = [];
  child.stdout.on("data", (b) => out.push(b));
  child.stderr.on("data", (b) => out.push(b));
  child.on("close", (code, signal) => {
    process.stdout.write(Buffer.concat(out));
    if (code !== 0) {
      failed.push(file);
      console.log(`✗ ${file} ${signal ? `was stopped (${signal}) after ${DEADLINE_MS / 1000}s` : `exited ${code}`}`);
    }
    done();
  });
});
const worker = async () => { while (queue.length) await suite(queue.shift()); };
await Promise.all(Array.from({ length: Math.max(2, availableParallelism()) }, worker));

console.log(failed.length ? `FAILED ${failed.length} of ${total}: ${failed.join(", ")}` : `${total} suites passed`);
process.exit(failed.length ? 1 : 0);
