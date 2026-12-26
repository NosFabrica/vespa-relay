// The web UI's test suite: plain node, no framework, like the pages under
// test. `./gradlew :web:jsTest` runs it as part of `build`.
import { spawnSync } from "child_process";
import { fileURLToPath } from "url";

let failed = 0;
for (const t of ["nip19.test.mjs", "query.test.mjs", "groups.test.mjs", "groupnames.test.mjs", "calendar.test.mjs", "feed.test.mjs", "paging.test.mjs", "asks.test.mjs", "cards.test.mjs", "provenance.test.mjs", "providers.test.mjs", "pointers.test.mjs", "related.test.mjs", "relay.test.mjs", "lens.test.mjs", "profiles.test.mjs", "parents.test.mjs", "preload.test.mjs", "filters.test.mjs", "help.test.mjs", "keynav.test.mjs", "avatar.test.mjs", "coverage.test.mjs", "readiness.test.mjs", "verdicts.test.mjs", "sync.test.mjs", "processors.test.mjs", "paths.test.mjs", "source.test.mjs", "pulse.test.mjs", "supersede.test.mjs", "late.test.mjs", "statspage.test.mjs", "storegate.test.mjs", "live.test.mjs", "broken.test.mjs", "urlstate.test.mjs", "owngroups.test.mjs", "signin.test.mjs", "queryparity.test.mjs"]) {
  const r = spawnSync(process.execPath, [fileURLToPath(new URL(t, import.meta.url))], { stdio: "inherit" });
  if (r.status !== 0) failed++;
}
process.exit(failed ? 1 : 0);
