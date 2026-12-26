# Build decisions

The history behind the Gradle files.

**Every module forces the quartz pin.** When quartz and vespa-eventstore were both
JitPack commit hashes, Gradle resolved a version conflict by picking the
lexicographically higher string. Pinning quartz to 6d518adddb while the store
carried 79f198c729 silently resolved to the store's, because '7' > '6', and
the build compiled against a quartz without the method being added. Nothing
warned.

**The JavaScript suite is a Gradle task on `check`.** It was a README command
and ran nowhere automatically for as long as that was true: twenty suites over
about 14,000 lines of browser code, executed when somebody remembered. Five
wrong denominators once shipped behind a single card. It fails rather than
skips when node is absent, because a suite that stands down silently lets the
build go green over code it never ran.

**The checkout-reading guards have their own task.** `ModuleBoundariesTest` and
the two beside it declare every build file and every source tree as inputs, or
Gradle calls them up to date after exactly the change they exist to catch.
Attached to `:common:test`, that made this module's whole suite re-run whenever
any module's browser code changed. `archTest` carries the inputs; `test`
excludes the package and turns on this module's own sources alone.

**Probe switches are forwarded by hand and the list is tested.** A system
property on the Gradle command line reaches the daemon, not the forked test
JVM. A probe whose switch is not forwarded skips itself, which
reads exactly like a probe nobody asked for; that happened on the first run of
`RelayListLiveProbe`. `ProbeSwitchesAreForwardedTest` holds the list, in
`:common` with the other guards that read the checkout rather than run it; the
module graph and the package map are `docs/decisions/module-boundaries.md`.

**The probes are a source set, not tests that skip.** They sat in `src/test`, where
each printed a line, returned and counted as a passed case: some fifty of them on
every run, so neither a report nor a test count said what had been checked. In
`src/probe` the `test` task never loads them, `check` still compiles them, and one
run without its switch aborts through a JUnit assumption, so the report says
skipped. A tag on the `test` task would have kept them in its inputs. The `probe`
task tracks no state: what it measures is outside the build, and "up to date" was
the first run's numbers read as the second's.

**Module conventions live in `build-logic/`.** The Kotlin plugin, the toolchain, JUnit,
`kotlin("test")`, the `-PtestHeap` opt-in and the quartz force were copied into
six build files, and the trap list's "a new module must add its own force" was
enforced by copy-paste alone. One precompiled plugin, `vespa-relay.kotlin-module`,
now carries them, and `forwardProbeSwitches(...)` replaced roughly sixty
hand-written `System.getProperty(x)?.let { systemProperty(x, it) }` lines;
`ProbeSwitchesAreForwardedTest` reads that call's argument list.

**The catalog holds pins, not their history.** About 1,190 of the 1,253 lines
in `libs.versions.toml` were notes on past bumps, which made every bump a large
diff. The catalog keeps one line on each pin that a bump must not forget, and
`dependency-pins.md` holds the bump's steps and one entry per current pin; what
each past bump moved is in its commit.

**Hooks are installed 0755, where git reads them, and never under CI.** They
were installed world-writable, into a linked worktree's private gitdir (which
git never reads hooks from), and on every compile in CI and image builds.
pre-push runs `check`, so `archTest`, `jsTest`, `jsLint` and `jsTypes` gate a push the way CI does.

**The pages have npm tools and still no npm.** ESLint and `tsc --checkJs` read the browser code
because nothing else did: a name used without its import is a page error only on the path that
reaches it. They are dev tools at exact versions behind `web/package-lock.json`, installed by
`:web:jsTools` for `check` alone; the pages ship as written, the plain-node suite imports nothing
from `node_modules`, and the image build never runs them. `tsc` is not strict: strict asks for
about 2,900 annotations and unstrict already catches the misspelt field and the dropped argument.

**The image runs JDK 27; the build does not.** Bytecode for an older release runs unchanged on a newer JVM, so only the
Dockerfile's runtime stage moved. 27 turns compact object headers on by default, and with them a live feed's
heap fell from 7.65 to 6.97 KB per idle connection. CPU per frame and delivery latency on 21, 25 and 27,
with headers on and off, were within each other's noise (docs/live-feeds.md). 27 had published only moving
tags, so the image is pinned by digest. `--enable-native-access=ALL-UNNAMED` is in both start scripts and in
the CDS dump: Netty loads its own native libraries, which JDK 24+ warns about at every boot without it, and
the archive is dumped under the module options it runs with.

**Every start script carries `-XX:+ExitOnOutOfMemoryError`.** An
`OutOfMemoryError` kills only the thread it lands on, and an ingest worker that
dies so leaves a process that serves reads and answers no publish. Exiting at
the throw hands the restart to compose (`restart: unless-stopped`, the
monitor's `on-failure`; the JVM exits 3). It is in the start scripts, not
`JAVA_TOOL_OPTIONS`, so an operator's override of those cannot drop it.

**The build moved to the JDK 25 toolchain.** Every module compiles and tests on 25, the LTS after 21, and
emits 25 bytecode; the image's build stage is Temurin 25 and its runtime stays 27, which runs 25 bytecode
unchanged. vespa-eventstore moves to 25 in step, after this: a 21 toolchain cannot read a store compiled for
25, while a 25 one reads the 21 store this pins today. Quartz stays on 21, which every newer toolchain reads.

**Only JitPack's artifacts carry checksums.** `gradle/verification-metadata.xml` verifies the groups
under `com.github.nosfabrica.`, which JitPack serves, and trusts the rest, Central's own `com.github.*` included. The store jar is the one dependency built on request from a commit and signed by
nobody. Listing the whole graph would add hundreds of sums that every routine bump has to regenerate, and a file
regenerated unread verifies nothing.

**Compose fixes the state directory's owner itself.** Docker creates a missing bind mount as root and the JVMs run as
uid 10001, so a fresh Linux quickstart lost every ban, cursor and band at its first restart, with a line on stderr.
A one-shot `state-init` container was chosen over a named volume, which would have left every existing `./.audit`
behind, and over a root entrypoint that drops privileges, which would put root and a capability into the long-lived
containers. It touches only what root owns, so a directory an operator gave to another user stays theirs.

**The JVM containers and the client Tor hold no capability.** None binds a low port or changes user. The onion Tor
starts as root to own its key directory and Vespa's entrypoint does the same, so those two keep Docker's defaults.

**A store setting reaches every process through one compose block.** `x-store-tuning` maps every name in the store's
`EngineTuning.VARIABLES` into all three services; hand-kept copies had dropped different ones from each.
`EnvReadsAreDocumentedTest` compares the block with that list, and compose and `configuration.md` with what the code
reads, in both directions: a variable compose passed for months after its reader was deleted is what the second
direction is for.

**One test run per commit.** `docker.yml` runs on every push and calls `build.yml`, so `build.yml` has no trigger of
its own; a pull request from a branch here shows its push's checks, and one from a fork runs the tests and no image.
That tests the branch's head, not its merge with main; the push the merge makes tests that.
`contract.yml` boots the built image over a real Vespa for `RelayContractIT`: nightly, on main, and on a pull request
that touches a pin, compose or the Dockerfile, because it takes far longer than the unit suite.
