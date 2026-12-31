# Changelog

[English](./CHANGELOG.md) | [中文](./CHANGELOG.zh-CN.md)

This file records notable public changes. Unreleased work stays under `Unreleased`. Versions follow Semantic Versioning.

## Unreleased

- `src/workflows/job.ts`: write Windows detached-job `workload.ps1` with a UTF-8 BOM (`System.Text.UTF8Encoding($true)`) so Windows PowerShell 5.1 (`powershell.exe -File`) parses multi-byte UTF-8 characters (such as `—` or CJK text) as UTF-8 instead of ANSI/Windows-1252, while keeping `job_result.json` and `bundle_push.py` BOM-free UTF-8.

## 0.12.1 - 2026-12-27

- `actions/burst`: throttle concurrent execution of large (`>= 64 MiB`) Slot-0 local Rust test binaries in `cargo_burst.py` to prevent multi-engine CPU and dirty-page writeback starvation during cold builds, automatically verify parallel local failures via a single isolated uncontended retry before failing `prepare-cmd`, and persist passing targets' EWMA timings into `$CURSOR_BURST_SLOT_CACHE/cargo-burst-ledger.json` even when another target fails.

## 0.12.0 - 2026-12-27

- `actions/burst`: add greedy warm-pool concurrency utilization (`warm-utilization: greedy | sla`, default `greedy`) so `sharding: auto` eagerly utilizes already-running `HOT_IDLE` VMs up to real parallel batch demand without artificially lowering `target-duration-sec`, while keeping `target-duration-sec` strictly governing cold-boot expansion (`wave2Count`); ship a universal runtime- & binary-size-aware Auto-ROI Cargo test builder and dynamic sharder (`actions/burst/cargo_burst.py`, staged outside the workspace as `$CURSOR_BURST_CARGO_HELPER` alongside `$CURSOR_BURST_DYNAMIC_SHARDS_FILE` and `$CURSOR_BURST_PRIOR_TIMINGS_FILE`) that persists per-target `(ewmaSlotCostSec, rawBytes, strippedBytes, testCount)` across CI runs and VM rotations, simulates Slot-0 LPT multi-core makespan against `strip --strip-unneeded` + `zstd` archive transfer cost, keeps high-bytes/sec mid-duration binaries local on Slot-0, and dynamically partitions net-positive heavy binaries into `1..N` `--exact` modulo `rust-test:*` shards across peer VMs with zero project-specific crate whitelists.

## 0.11.5 - 2026-12-27

- `src/modules/pool/service.ts` & `actions/burst`: prevent passive Tailscale peer discovery from drafting bespoke user-named interactive VMs (`vm up --name <custom>` without `pool-*` prefix) into `pool_slots` and automatically evict any legacy unleased non-`pool-*` entries during `reapInline`; add a poison-worker fast-fail circuit breaker in `actions/burst` so a misconfigured or broken peer VM that fails its initial shard in `<2s` with zero prior passes is immediately quarantined (`keepWarm: "0s"`) and its shard re-queued onto healthy peers rather than draining the shared work-stealing queue.

## 0.11.4 - 2026-12-27

- `actions/burst`: expose a persistent `0700` out-of-workspace `CURSOR_BURST_SLOT_CACHE` directory (`/tmp/<slug>-build-slot-<uid>/cache`) during `canonical-build-slot` `prepare-cmd` runs so incremental build caches (`CARGO_TARGET_DIR`, `.fingerprint`, `build.rs` outputs) survive across CI runs without bloating the broadcast workspace archive; auto-negotiate multi-threaded `zstd -1 -T0` compression (with magic-byte `zstd`/`gzip` detection and transparent `gzip` fallback) when pulling and distributing `prepare-cmd` workspaces; pre-warm Stage-2 peer SSH `ControlMaster` mux connections in parallel with the Slot-0 archive pull; and stream Wave-1 worker launch with zero peer barrier on multi-batch queues so Slot-0 begins executing shard #1 immediately while each peer joins work-stealing upon finishing extraction.

## 0.11.3 - 2026-12-27

- `src/modules/pool/service.ts` & `src/modules/vm/service.ts`: eliminate the 15m–31m post-`vmLeaseExpiresAtMs` Firecracker freeze cliff on `HOT_IDLE` / `IDLE_WARM` slots by detecting expired or missing `/tmp/cursor-use-lease.expires` holds (`POOL_HOLD_SAFETY_MARGIN_MS = 15s` + remote `HOLD_EXTENDED` / `HOLD_EXPIRED` / `HOLD_ABSENT` verification), re-locking unheld reachable VMs via `vmUp` (`verifyAgent: true`, `waitForUnleasedWindDown: true`) instead of handing out unlocked SSH probes, persisting confirmed `keep-warm` hold timestamps (`vmLeaseExpiresAtMs`) on `pool release`, scoring actively held warm slots above expired-hold cliff slots, and reaping expired leases before live peer discovery in `pool status` / `pool ls`.

## 0.11.2 - 2026-12-27

- `src/modules/pool/service.ts`: wake and verify claimed `FROZEN` / warm slots concurrently (`concurrency: 6`), isolate and auto-archive dead `FROZEN` slots without aborting partial (`--min < --max`) acquisitions, prefer most-recently-probed `FROZEN` slots over alphabetical `slotId` ties, and auto-archive unleased slots inactive beyond 24 hours in `reapInline`.

## 0.11.1 - 2026-12-27

- `actions/burst`: handle `UNKNOWN_FIELD` responses when falling back from `affinity` against older UDS pool brokers during rolling upgrades.

## 0.11.0 - 2026-12-27

- Warm-pool zombie cooling, archived-row retention, quarantine demotion, and soft slot affinity (`src/modules/pool/`): `reapInline` automatically cools unleased `HOT_IDLE` / `IDLE_WARM` slots idle beyond 30 minutes without probe renewal to `FROZEN` and prunes `ARCHIVED` / `DEAD` rows older than 72 hours; `pool release --keep-warm 0s --allow-dirty` safely demotes SSH-disconnected VMs to `FROZEN` (`reason = "quarantined"`); `pool acquire --affinity <key>` softly boosts warm (`+45`) and frozen slots matching prior repository disk caches without blocking fallback.
- Ship `actions/burst` (`yoyooyooo/cursor-use/actions/burst@v0.11`) zero-key adaptive multi-VM CI sharding with two-stage lazy peer acquisition after `prepare-cmd`, out-of-workspace persistent EWMA `timings.json` caching across `actions/checkout` `clean: true` runs, `exclude-git` archive slimming with forwarded `GITHUB_SHA`/`GITHUB_REF_NAME`, built-in `canonical-build-slot` + `sccache-webdav-port` (`ssh-reverse-forwards` loopback `127.0.0.1` multilevel `disk,webdav` cache), SSH-255 `keepWarm: "0s"` quarantine demotion, and bottom-of-log + `$GITHUB_STEP_SUMMARY` failure digest replay.

## 0.10.0 - 2026-12-21

- Zero raw wall-clock & timer convergence (`effect@4.2.1`): eliminate all remaining raw `setTimeout` / `clearTimeout` / `socket.setTimeout` / `Bun.sleepSync` timers across `src/modules/bridge/delegation.ts`, `test/pool-delegation.test.ts`, and `verify-cursor-use` in favor of `Effect.callback` + `Effect.timeoutOrElse`, `Effect.sleep`, and `FiberMap`-supervised idle-socket lifetimes, centralize all 45 `Date.now()` and 18 zero-arg `new Date()` reads in `src/` onto Effect `Clock` (`src/kernel/clock.ts`), and enforce a permanent zero-raw-timer / zero-raw-wall-clock static gate in `test/architecture-dag.test.ts`.
- Declarative environment configuration, type-level `Redacted` secret isolation, `Effect.fn` tracing spans, and `TestClock` deterministic virtual-time tests (`effect@4.2.1`): centralize `CURSOR_API_KEY`, `CURSOR_USE_POOL_TOKEN`, and `CURSOR_USE_*` parsing/bounds in `src/platform/env-config.ts` (`Config` + `ConfigProvider`), wrap API keys, delegation tokens, and ephemeral `mk_ephem_*` caller keys in `Redacted.Redacted<string>` with immediate post-install `Redacted.wipeUnsafe` memory erasure, instrument primary workflow/module/platform entrypoints with hierarchical `Effect.fn("module.operation")` tracing spans, and migrate polling/backoff sleep suites onto `effect/testing` `TestClock`.
- Native state, SQLite resource gating, and warm-pool structured concurrency (`effect@4.2.1`): unify `bun:sqlite` WAL/PRAGMA/migration/transaction lifecycle in `StateDb` (`src/platform/sqlite.ts`) with pure `:memory:` and scoped file `makeRuntimeTestLayer` DI (`src/host/layers.ts`, `IdGen`, `TraceStore`, `PoolDelegationStore`, `PoolBridgeRegistry`), enforce `Semaphore`-bounded `vm reconcile` and `Effect.uninterruptibleMask` rollover/`cascade_reap` convergence, deterministically roll back `SynchronizedRef`-tracked warm leases and `tier_preempted_by_high` preemption flags on Fiber interruption, and supervise reverse-bridge watchdog and RPC fibers via `Scope` + `Latch` + `FiberMap.makeRuntime`.
- Migrate HTTP transport, SSE/NDJSON streaming, and child-process execution onto native `effect@4.2.1` primitives (`effect/http` `HttpClient.withScope` + `FetchHttpClient` + declarative `Schedule` retry preserving zero paid-POST retries, `effect/encoding` `Sse` / `Ndjson` stream pipelines, and `effect/process` `ChildProcess` + `ChildProcessSpawner` scoped lifecycle with automatic Fiber-interruption cleanup).
- Refactor `src/host/cli` onto declarative `effect/cli` 4.2.1 combinators (`Flag.Literals`, bounded integer/duration/file/JSON flag combinators, `Flag.withAlias` & `Command.withAlias("ls")`, `Flag.withFallbackConfig` for `CURSOR_USE_COMPACT` / `CURSOR_USE_HOST` / `CURSOR_USE_POOL_ENDPOINT`, `GlobalFlag.Setting` + `--completions <shell>`, `CommandSpec` skill-drift contract verification, and fast in-process `Command.runWith` + `Stdio.layerTest` unit coverage).
- Reorganize `src/` into a strict five-layer unidirectional DAG (`host -> workflows -> modules -> platform -> kernel`), breaking the `operations <-> pool <-> vm <-> run-task` circular dependency cluster and adding `test/architecture-dag.test.ts` CI enforcement.
- Upgrade `effect`, `@effect/platform-bun`, and `@effect/platform-node-shared` to stable `4.2.1` (`effect/cli` with `CliOutput.Presenter`, `effect/encoding` `Sse`, `Schema.StructWithRest` forward-compatible response decoding, and updated zero-dependency core `THIRD_PARTY_NOTICES.md`).
- Statically import `poolComplete` into delegated cascade reap so a `bun build --compile` binary unpins the parent, releases child leases, and records `cascade_reap` instead of failing to load `pool.ts` from `/$bunfs`.
- Statically import `cascadeRevokeDelegationsForParent` on `vm down`, `job` finish/cancel, and `run --delegate-pool` so a compiled binary revokes parent delegations without a runtime relative import of `pool.ts` or `vm.ts`.
- Clear `$HOME/.cursor-use/lock` on released warm child VMs during `pool complete` and delegation-revoke fallback, so the next `pool acquire` is not rejected by a still-valid fenced lock.
- Raise the live E2E-B bridge-heal budget to 75s and match E2E-E disk hits to real credential values, skipping read-only skill documentation.

## 0.9.4 - 2026-12-20

- Re-check `rollover-in-progress` immediately before the delegated pool heartbeat replaces `/tmp/cursor-use-lease.expires`, so a 60-90s compressed rollover cannot race an in-flight heartbeat tick.
- Expand the repo-local `verify-cursor-use` harness to the six-section Pstack skill, five user-facing feature maps, 11 offline Wire-Twins, and an opt-in live E2E driver with no hardcoded hub hostname.

## 0.9.3 - 2026-12-20

- Invoke `/bin/sh` explicitly when spawning the in-VM delegated pool heartbeat daemon (`["/bin/sh", "$HB_SCRIPT", "$ENV_FILE"]`) and export user CLI binary paths inside `pool-heartbeat.sh` so delegation injection succeeds on `noexec`-mounted `/dev/shm` tmpfs inside Linux Firecracker containers.
- Keep stdin piped on reverse SSH `-R` bridge tunnels (`cat >/dev/null`) and close stdin on bridge teardown so remote Tailscale SSH bridge sessions exit immediately upon revocation instead of lingering in a sleep loop.
- Add a bounded post-`FINISHED` S3 artifact-indexing grace retry (`1.5s`, `2.5s`, `4s`) in `job submit --wait` and `job resume --wait` before declaring missing `job_result.json`.

## 0.9.2 - 2026-12-20

- Detach the in-VM delegated pool heartbeat daemon with `close_fds=True, start_new_session=True` (and `3>&-..9>&-` POSIX fallback) plus `ControlMaster=no` on SSH `-R` bridge tunnels so Tailscale SSH sessions return immediately without holding inherited session descriptors open.
- Avoid assigning to PowerShell 5.1's read-only automatic `$HOME` variable inside Windows `job submit` workloads (`if (-not $env:HOME) { $env:HOME = ... }`).

## 0.9.1 - 2026-12-20

- Add zero-key SSH `-R` reverse loopback RPC bridging (`--delegate-endpoint reverse`, automatic default for `vm up --delegate-pool` and `pool acquire --delegate-pool`, speaking `cursor-use.pool.rpc.v1` over `tcp://127.0.0.1:<port>`) with automatic daemon teardown on `revokeForParent` so delegated parent VMs operate without inbound SSH access to the control-plane hub.
- Add native Windows PowerShell 5.1 single-turn entrypoint generation and `C:/opt/cursor/artifacts` default artifact path on `job submit` and `job resume` for Windows Cloud Agent environments (`platform: "windows"`), avoiding MSYS2 `bash.exe` container faults and opaque Base64 wrappers.

## 0.9.0 - 2026-12-19

- Add remote control-plane forwarding (`--host ssh://[user@]host[:port]`, `--local`, `CURSOR_USE_HOST`, `config.host`) with `--prompt-file` stdin streaming, automatic relay staging for `job submit --push` and `job pull --out`, and guaranteed relay cleanup.
- Add `cursor-use pool serve` JSON-RPC over stdio and parent-bound `--delegate-pool <N>` (`--delegate-envs`, `--delegate-endpoint`) so delegated cloud jobs acquire/release bounded child VMs via `CURSOR_USE_POOL_TOKEN` + `CURSOR_USE_POOL_ENDPOINT` with zero raw `cupd_` tokens in SQLite, sliding auto-renewal, cross-tenant isolation (`POOL_DELEGATION_FORBIDDEN` / `POOL_DELEGATION_QUOTA_EXCEEDED`), and parent-release cascade revocation.
- Add dirty-worktree and remote-less unpushed-commit protection on `vm down --archive` (`VM_DIRTY_WORKTREE`) with `--save-bundle <dir>` exporting a clonable `.bundle` plus uncommitted tarball and patch, and persistent `$HOME/.cursor-use-jobs/$JOB_ID/stage` zero-data-loss job staging.
- Add 3-OS Windows environment support (`parsedConfiguration.platform: "windows"`, `inboundSsh: false`) with deterministic `UNSUPPORTED` + `nextCommand` fast-fail on SSH/pool commands (`pool acquire`, `vm ssh/exec/push`, `job submit --push`), plus bounded transient `GET` `NETWORK_ERROR` retries (`2` retries, `0` on `POST`).
- Add compound human duration parsing (`30m`, `2h`, `23h30m`, `3d`), custom `config.json` `quota.pools` classification with circuit-breaker checks on `followUp`/`steer`/`jobResume`, and token-slimmed progressive `cursor-use skill --section <vm-pool|jobs-artifacts|envs-models|recovery|all>` (`SKILL.md <= 8000` bytes).
- Add repo-local offline Pstack Wire-Twin verification harness (`.agents/skills/verify-cursor-use`, `test/verify-skill.test.ts`) proving 8 end-to-end scenarios against local HTTP, S3, SQLite, git, and fake-SSH twins.

## 0.8.0 - 2026-12-19

- Add `cursor-use quota` (`--reset`, `--bar bar1|bar2|all`, `--trip`, `--cooldown`), dual low-cost quota-bar SQLite circuit breakers (`bar1` proprietary `composer-*` vs. `bar2` non-proprietary low-cost `haiku`/`luna`/`flash`/`mini`), `--tier cheap|tiny|auto` strict non-escalation guard (never falling back to high-cost `@worker` coding models; emits `QUOTA_EXHAUSTED`), and a cross-process shared SQLite sliding-window Cloud API token bucket (`240 req/min`, `4,800 req/hr`).
- Add cross-platform `cursor-use artifacts bundle push` and `cursor-use artifacts bundle pull` for uncompressed `90 MiB` POSIX USTAR/PAX `.tar.partNN` artifact sharding (zero temporary double-disk copy, automatic macOS `._*` / `.DS_Store` exclusion, atomic Write-Ahead `<name>.bundle.json` manifest, `512 MiB` / `900s` bounded-parallel part pull with transient retries, whole-archive + per-part `SHA-256` verification, and guaranteed `.dl-*` staging cleanup).
- Upgrade CLI error responses on `stderr` to a unified `schema: "v1"` machine-readable recovery envelope (`error.retryable`, `hints[]`, `nextCommand`, `pollAfterSec`).

## 0.7.0 - 2026-12-19

- Add Linux (`ubuntu`) + macOS (`lume`) dual-platform Cloud VM support across `cursor-use vm`:
  - Support `vm.sshUsers` in `~/.cursor-use/config.json` (default candidate fallback `["ubuntu", "lume"]`), adopt the live `user` reported by `CURSOR_USE_VM_READY` and SSH discovery probes when `--ssh-user` is not explicitly forced, and persist `sshUser` across SQLite receipts and `vm_pins` so mixed Linux/macOS VM fleets work seamlessly without manual `--ssh-user` flags.
  - Make remote lease initialization, sliding renewal, and `vm exec` platform-agnostic across Linux and macOS (`PATH` auto-includes `/opt/homebrew/bin` and `/usr/local/bin`, non-fatal `/opt/cursor/artifacts` setup, dual `/run/cursor-tailscale` + `/tmp/cursor-tailscale` socket probing, `$HOME/agent/repos/*` checkout discovery, and Darwin `profiles/macos/start.sh` self-healing on post-sleep wake without GNU `timeout` assumptions).
- Tear down stale OpenSSH `ControlPersist` mux sockets (`disableMux: true`) on `vm push` / `vm pull` transient `rsync` retries, raise `vm up --timeout` default to `360s` with `mayStillBecomeReady` diagnostics on `WAIT_TIMEOUT`, and widen `Retry-After` auto-backoff on `GET` & bodyless lifecycle `POST`s up to `30s`.

## 0.6.6 - 2026-12-19

- Prefer lowest-cost `modelRoles` tiers (`@cheap` -> `@tiny` -> `@flash`) for pure-compute `vm up` / `vm cluster up` lease holders, and widen `modelRoles` quota fallback triggers across `usage_limit_exceeded`, `quota_exceeded`, `resource_exhausted`, and HTTP `402`.
- Add bounded exponential backoff (up to 4 retries) on HTTP `429 RATE_LIMITED` for `GET` reads and idempotent lifecycle calls (`archive`, `unarchive`, `cancel`) when `Retry-After` is absent or `<= 15s`, and avoid treating transient `rate_limit_exceeded` bursts as permanent account concurrency ceilings in `vm cluster up`.
- Harden `vm push` / `vm pull` (`--partial` delta-resume, up to 3 attempts on transient `rsync`/`scp` disconnects via `--retries`, and idempotent directory operand normalization so `vm push ./dir /remote/dir` never nests `/remote/dir/dir` across retries).
- Add `vm exec --detach [--log-file <remote-path>]` (plus `ssh -n` when stdin is unused) so detached remote background jobs close SSH file descriptors and return `remotePid` immediately without local timeouts.
- Raise `vm up` default cold-thaw handshake timeout to `300s` (configurable up to `900s`) and widen streaming `artifacts download --max-bytes` ceiling to `2 GiB` (`2147483648`).

## 0.6.5 - 2026-12-16

- Add full Cloud Agent Environment lifecycle management under `cursor-use envs`:
  - `envs create` (`POST /v1/environments`) with `--name`, `--owner personal|team`, `--repo` / `--repos-file` / `--no-repos`, `--config` / `--config-file` / `--empty-config`, and offline `--dry-run`.
  - `envs update` (`PATCH /v1/environments/{id}`) supporting `--rename`, `--config` / `--config-file`, multi-repo `--repo` / `--repos-file` (carrying forward existing `environmentJson` when omitted), and `buildSettings` (`--pull-latest-code`, `--staleness-hours`, `--install-timeout-minutes`, sequenced automatically as a separate `PATCH` when combined with config edits), plus offline `--dry-run`.
  - `envs delete --confirm`, `envs history`, and `envs builds`.
- Add zero-argv environment secret management (`cursor-use envs secrets list`, `envs secrets set --value-stdin | --from-env`, `envs secrets delete --confirm`) with reserved secret name guards and automatic secret-value error redaction.

## 0.6.4 - 2026-12-16

- Tear down poisoned OpenSSH `ControlPersist` mux sockets (`ssh -O exit`) and retry idempotent SSH lease/discovery probes (`probePeerOverSsh`, `stampVmLeaseOverSsh`, `bumpSlidingLeaseOverSsh`) once with `-o ControlMaster=no -o ControlPath=none` (`disableMux: true`), eliminating false `dead-ssh-active-run` relocks across long-haul Tailscale path shifts.
- Add live-lease secondary protection in `vm up` and `vm reconcile`: when `forceRelock` is triggered by `dead-ssh-active-run` and the fresh no-mux SSH probe recovers an active leased VM, preserve `.expires` and take the 0-token SSH hot-extension path (`action: "extended"`) instead of cancelling a healthy foreground lease run.
- Add `--stdin` and `--stdin-file <path>` (up to 16 MiB) on `cursor-use vm exec` and `cursor-use vm cluster exec` to pipe standard input (or broadcast a payload across all cluster shards) over SSH without writing temporary remote files or exposing payloads in CLI arguments.

## 0.6.3 - 2026-12-16

- Fix post-hibernation Tailscale readiness false-positive in `buildVmLeasePrompt`: query `tailscale status --peers=false --json` (`BackendState == "Running"` and `Self.Online == true`) so online tailnet peers never mask a GC-deleted ephemeral VM node, and automatically invoke `ops/hosts/cursor-cloud/start/tailscale.sh` (including stale `tailscaled.state` wipe + fresh OAuth ephemeral re-join at `t+12s`) when `Self.Online` stays false after Firecracker thaw.
- Add dead-SSH active-run self-healing in `vm reconcile` and `vm up` (`reason: "dead-ssh-active-run"`): when a previously SSH-pinned VM (`pin.host` recorded) is unreachable over Tailscale SSH while its active Cloud Run has exceeded the 120-second boot grace window, cancel the wedged lease run and re-lock via `follow-up` to mint a fresh Tailscale IP and update `vm_pins.host`.

## 0.6.1 - 2026-12-15

- Unify `buildVmLeasePrompt` initialization and lease holding into a single foreground `run_terminal_cmd` script (`is_background: false`, `timeout: 84600000` = 23.5h, explicitly forbidding `is_background: true` and premature final replies while `/tmp/cursor-use-lease.expires` exists) to eliminate stochastic 15-minute Firecracker freezes caused by `@flash` backgrounding a second shell command.
- Add control-plane phantom-lease detection and hot-window self-healing in `vm reconcile` and `vm up` (`--verify-agent`, automatically active during the initial 30-minute run window): when disk `.expires` is active over SSH yet `GET /v1/agents/:id` shows `IDLE` / `ARCHIVED`, clean up `.expires` and re-lock via `follow-up` (`reason: "phantom-lease-idle"`) before the 15-minute Firecracker freeze fires.

## 0.6.0 - 2026-12-15

- Add native multi-VM cluster orchestration (`cursor-use vm cluster up`, `vm cluster exec`, `vm cluster down`):
  - `vm cluster up --prefix <p> --count <N>` launches or hot-extends `<p>-01 .. <p>-NN` with automatic `cluster=<p>,shard=<NN>` labels, bounded `--concurrency`, single-sweep duplicate-name checking, `--allow-partial` quota-ceiling discovery with immediate short-circuit of unstarted shards on capacity faults, and optional `--pin`.
  - `vm cluster exec --prefix <p>` performs zero-key single-sweep discovery and bounded-parallel SSH command fan-out across all cluster shards with sliding-lease renewal and automatic `CURSOR_VM_CLUSTER_SIZE`, `CURSOR_VM_SHARD_INDEX`, `CURSOR_VM_SHARD_NUMBER`, `CURSOR_VM_NAME`, `CURSOR_VM_HOST`, `CURSOR_VM_PEERS`, and `CURSOR_VM_PEER_MAP` environment injection.
  - `vm cluster down --prefix <p> [--archive]` tears down, unpins, and soft-archives all matched online and offline cluster shards in parallel.
- Eliminate $O(N^2)$ cold-boot SSH probe storms in `waitForVmReady` via foreign-host memoization, newly-online peer prioritization, and bounded-parallel candidate probing, and raise `vm list` default concurrency to 12 (`--concurrency 1..32`).
- Add deterministic per-agent rollover jitter (`--rollover-jitter`, default `2700s` spreading `23.5h` rollovers across `22h45m..23h30m`) in `vm pin` and bounded concurrency (`--concurrency`, default `5`) in `vm reconcile` to prevent 23.5h fleet thundering herds and keep 20-VM keeper ticks well inside 5-minute schedules.

## 0.5.1 - 2026-12-15

- Add `cursor-use skill` (`--path`, `--install`, `--uninstall`, `--dest`, `--force`, `--json`) embedding `skills/cursor-use/SKILL.md` at compile time into both `dist/main.js` and standalone `bun build --compile` binaries, with marker-based protection (`SKILL_DEST_EXISTS` / `SKILL_NOT_MANAGED`) for unmanaged directories and external skill-manager symlinks.
- Upgrade `skills/cursor-use/SKILL.md` to separate control-plane commands (`CURSOR_API_KEY` required) from zero-key stateless Tailnet data-plane hosts (`vm list/exec/push/pull/ssh`), document multi-VM concurrent cluster & inter-VM SSH/rsync mesh workflows, and remove private host/service identifiers from public docs.

## 0.5.0 - 2026-12-15

- Add persistent VM naming and metadata (`--name`, `--label key=val`) written atomically to `~/.cursor-use-vm.json` (`0600`) across all 10 `vm` subcommands (`DUPLICATE_VM_NAME` / `AMBIGUOUS_VM_NAME` fail-closed guards), plus zero-extra-turn 24h lease holding via `WAITING_FOR_BACKGROUND_WORK`.
- Add deterministic 4-tier freeze confidence (`LOCKED`, `LEASE_EXPIRING`, `HOT_IDLE`, `FREEZE_IMMINENT`) in `vm list` and autonomous keeper commands (`vm pin`, `vm unpin`, `vm reconcile`) with 0-pin zero-network short-circuit and seamless 23.5h (`84600s`) Epoch Rollover.

## 0.4.0 - 2026-12-14

- Add `cursor-use vm` command group (`up`, `list`, `exec`, `push`, `pull`, `ssh`, `down`) for lease-locked warm Cloud VMs:
  - `vm up` launches (defaulting to `@flash` when configured), wakes/thaws idle or archived VMs, or 0-token hot-extends active leases over SSH, automatically probing SSH/`rsync` reachability and degrading gracefully to `control-plane-only` when Tailscale is absent.
  - `vm list` performs stateless cross-machine VM discovery via `vm.tailscaleTag` (`tailscale status --json`) and parallel SSH lease probes, reporting live `remainingSeconds`, `agentId`, and `requestId` across machines.
  - `vm exec`, `vm push`, `vm pull`, `vm ssh`, and `vm down` auto-select the sole online tagged VM when `--agent-id`/`--request-id` is omitted (failing closed with `AMBIGUOUS_VM` when multiple VMs are online) and renew a sliding lease (`max(current, now + 600)`) every 120s during active commands or interactive SSH sessions.
- Add `agents delete --agent-id <id> --confirm`, cross-run `agents stream --agent-id <id>`, and `agents usage --agent-id <id> [--run-id <id>]`.
- Add `--limit`, `--state`, and `--operation` filters to `receipts list`, plus `--cursor` as an alias for `--after-event` on `runs stream` and `agents stream`.

## 0.3.0 - 2026-12-14

- Add `cursor-use run` one-shot lifecycle: idempotent launch/resume, `runs wait`, automatic `--pull-artifacts` verification, `EMPTY_RESULT` gate, and `--archive-on-finish`.
- Support `WAITING_FOR_BACKGROUND_WORK` as an active run status across `runs wait` and `agents follow-up`, and fix `--scratch` validation when `agent.repos` is omitted.
- Add role-based `version: 2` `modelRoles` in `~/.cursor-use/config.json` with `@role` pointers, ordered fallback arrays, `defaultThinkingLevel`, and `:<level>[:fast|slow]` automatic variant matching.
- Add `--pr` pull-request targeting, mainline-guarded `--push-to-ref` (`workOnCurrentBranch`), `--skip-reviewer-request`, `agents steer`, and `agents archive` / `unarchive`.
- Replace local-only environment guesses with authoritative `/v1/environments` (`envs list`, `envs show --name|--id` with `activeBuild`, and `envs rebuild --wait`).
- Record run token and cost telemetry (`rawCostCents`, `chargedCents`) in SQLite receipts and add `cursor-use stats [--remote]`.

## 0.2.3 - 2026-09-21

- Busy follow-up is never queued: `agents follow-up --wait` waits until idle, then POSTs once. `409 agent_busy` JSON includes `activeRunId` and `nextStep=wait-then-new-request-id`.
- Add `envs show --name`. `--observed` and `envs list` can show last-seen snapshot `repos[]`. Public v1 has no environment catalog, and `--env` still does not combine with `--repo`/`--ref`.
- `--env` dry-run emits `git` constraints: prompt text does not replace snapshot repos; launch / `agents show` `repos` is the git the cloud used.
- `agents result` adds `emptyResult`. `FINISHED` with missing result text is not treated as accepted work.
- Split the changelog into English `CHANGELOG.md` and Chinese `CHANGELOG.zh-CN.md`, matching the README.

## 0.2.2 - 2026-09-20

- Publish by packing a Bun tarball, then handing that tarball to npm, so `catalog:` never reaches the registry.
- Later versions publish through GitHub Actions Trusted Publishing.
- Ship a bilingual user README and an English skill.

## 0.2.1 - 2026-09-20

- Add user-level config at `~/.cursor-use/config.json`.
- Support model, wait, and SSE stream defaults, and strictly reject damaged or unknown fields.
- Keep explicit command-line flags ahead of user config.
- Cover config-related tests and CLI dry-run validation.

## 0.2.0 - 2026-09-19

- Add SSE streaming, bounded reconnects, event resume, and expired-history snapshots.
- Add safe artifact downloads with size limits, a host allowlist, and SHA-256 checks.
- Add bounded pagination, scratch, plan, multiple repositories, explicit refs, and model parameters.
- Add result summaries, run attribution, and recovery protection for unknown outcomes.

## 0.1.0 - 2026-09-19

- Establish the official Cursor Cloud Agents v1 REST CLI.
- Add SQLite receipts and Agent/Run query, follow-up, wait, cancel, and usage commands.
- Add an external Agent skill and a basic live cloud acceptance pass.
