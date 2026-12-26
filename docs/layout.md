# Layout

Where code lives and which rule puts it there. The package map with one line per
package is in [AGENTS.md](../AGENTS.md), "Layout". For a single file, read its
KDoc; for why it is the way it is, the `docs/decisions/` file named below.

## The modules

`settings.gradle.kts` includes the modules in the order `common, web, ingest,
peers, monitor, relay, sync`, and a dependency may only point backwards along it.

| Module | Holds | Never |
| --- | --- | --- |
| `:common` | what every process needs: identity, the store topology, the pulse document, small utilities | quartz's relay client, Ktor |
| `:web` | every `.html`, `.js` and `.css`, and the Ktor scaffolding that serves them | anything of ours |
| `:ingest` | the write path every process shares: the pipeline and what only it needs | a relay client, Tor, HOCON |
| `:peers` | talking to other relays: the client, the config loader, the relay writer, the verdict record | a process's own policy |
| `:monitor` | the measuring process | the mirror |
| `:relay` | the serving process | the mirror, the monitor or `:peers` |
| `:sync` | the mirroring process | the monitor |

`:monitor`, `:relay` and `:sync` are processes, so nothing compiles against them.

## The rules, and what enforces them

`ModuleBoundariesTest` runs in `:common:archTest` and fails the build when one is
broken.

- A package belongs to exactly one module, so its name says where the file is.
- The root package holds the entrypoints (`RelayMain`, `SyncMain`, `MonitorMain`)
  and nothing else.
- A project dependency points backwards along the include order and is imported.
- `:relay`'s main sources never reach `:peers`: the serving process dials nobody.
- Ktor and the store do not cross the `/stats.json` seam: engines produce
  documents and `:web` renders them.
- The list of files that import the store's `engine` package only shrinks.

The other guards beside it keep browser files in `:web`, forward every probe
switch to the test JVM, and hold the environment variables, compose and
`docs/configuration.md` to each other. They read the checkout, so `archTest`
declares the whole tree as an input.

## Where the reasoning is

| Code | Decisions |
| --- | --- |
| the module graph, the build, the pins | [module-boundaries](decisions/module-boundaries.md), [build](decisions/build.md), [dependency-pins](decisions/dependency-pins.md) |
| `relay/boot`, `relay/server`, `common/pulse` | [relay-server](decisions/relay-server.md), [monitor-engine](decisions/monitor-engine.md) for the pulse and status site |
| `relay/mcp` | [mcp](decisions/mcp.md) |
| `relay/maintenance` | [relay-maintenance](decisions/relay-maintenance.md) |
| `peers/peers`, `peers/config` | [peers](decisions/peers.md), [router-config](decisions/router-config.md) |
| `ingest/ingest` | [ingest](decisions/ingest.md) |
| `peers/progress`, `sync/status` | [progress-document](decisions/progress-document.md), [sync-status](decisions/sync-status.md) |
| `sync/sync` | [sync-engine](decisions/sync-engine.md), [visit-pool](decisions/visit-pool.md), [sync-support](decisions/sync-support.md) |
| `peers/fold`, `monitor` | [aliases](decisions/aliases.md), [fitness](decisions/fitness.md), [monitor-engine](decisions/monitor-engine.md) |
| `web/web/app.js` and its parts | [web-app](decisions/web-app.md), [web-search](decisions/web-search.md), [web-cards](decisions/web-cards.md) |
| `web/web/shared` | [web-shared-helpers](decisions/web-shared-helpers.md), [web-shared-sync](decisions/web-shared-sync.md) |
| the status pages | [web-pages](decisions/web-pages.md), [web-status-cards](decisions/web-status-cards.md) |
| what the tests hold | the `tests-*.md` files |
