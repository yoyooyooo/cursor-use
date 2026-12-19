---
name: cursor-use
description: >-
  Dispatch, follow, steer, archive, or operate lease-locked warm Cursor Cloud
  Agents and multi-VM Tailscale clusters with the cursor-use CLI. Triggers:
  cursor-use skill, cursor-use vm (up, list, exec, push, pull, ssh, down, pin,
  unpin, reconcile, cluster up/exec/down), zero-key stateless VM discovery/exec, multi-VM mesh
  orchestration, one-shot batch cloud run, Cloud Agent launch, follow-up,
  in-flight steer, agent/run streaming, uncertain-submit reconcile, environment
  rebuild, artifact download, or cost/usage stats.
---

# cursor-use

Operate Cloud Agents through `cursor-use` only. Business commands return JSON (`--json` is optional). Help, version, and `cursor-use skill` (unless `--json` or `--install`/`--uninstall` is passed) output plain text.

The CLI binary embeds its own version-locked copy of this skill (including standalone `bun build --compile` binaries):

```sh
cursor-use skill
cursor-use skill --path
cursor-use skill --install --dest ~/.agents/skills --json
```

## Before a remote call

1. Run `cursor-use capabilities --json`. Continue after reading `implemented`, `deferred`, and `outOfScope`.
2. Separate **Control-Plane** vs. **Zero-Key Data-Plane** hosts before requiring `CURSOR_API_KEY`:
   - **Control-Plane commands (require `CURSOR_API_KEY`)**: `doctor`, `models`, `repos`, `envs *`, `run`, `agents *`, `runs *`, `artifacts *`, `usage`, `stats --remote`, `vm up` / `vm cluster up` (cold launch or wake), `vm down --archive` / `vm cluster down --archive`, `vm pin`, and `vm reconcile` (when waking or rolling over active pins). Run `cursor-use doctor --json` first; if `AUTH_REQUIRED` is returned, ask the user to set `CURSOR_API_KEY` in the calling environment (never write it to config files or prompts).
   - **Zero-Key Stateless Data-Plane & local commands (no `CURSOR_API_KEY` needed)**: `skill`, `capabilities`, `receipts *`, `stats` (local), `--dry-run` (including `vm cluster up --dry-run`), `vm unpin`, `vm reconcile` (when `activePinCount === 0`), and — on any Tailnet host configured with `vm.tailscaleTag` in `~/.cursor-use/config.json` — `vm list`, `vm exec`, `vm cluster exec`, `vm push`, `vm pull` (over SSH), and `vm ssh` against already-leased (`leased: true`) warm Cloud VMs. On a zero-key data-plane host, skip `doctor` and run `cursor-use vm list --json` or `cursor-use vm cluster exec` directly.
3. On control-plane tasks, call `models`, `repos`, and `envs show --name <env> --json` (or `envs list --json`) once if the task needs them. Call `repos` at most once per task.

If the binary is missing, install from this repository's README.

## Choose a target

Pick exactly one: `--env`, `--repo`, `--repos-file`, `--pr`, or `--scratch`.

- `--scratch`: launches a no-repo agent on Cursor's `universal_image`. Note: user-level global Secrets (`repos: []`) still reach `--scratch` VMs; bind sensitive intranet secrets to named environments instead.
- `--env`: launches from an authoritative saved environment snapshot (`envs list` / `envs show --name <env>`). `--env` does not combine with `--repo`, `--ref`, or `--pr`. Prompt clone URLs do not replace the environment snapshot's git; after launch, `agent.repos` is authoritative.
- `--pr`: targets an existing GitHub pull request HTTPS URL (`https://github.com/<owner>/<repo>/pull/<n>`). Cursor resolves the PR head and base directly from `--pr`, so `--ref` is not combined with `--pr`. Combine with `--push-to-ref` only when authorized to push commits directly onto the PR branch (`--push-to-ref` refuses protected mainline branches such as `main` and `master`).
- `--repos-file`: 1-20 GitHub HTTPS URLs, optional `startingRef` or `prUrl`, primary repo first, no duplicates.
- `projects list` returns `UNSUPPORTED`. Repositories and env groups are not Projects.
- Same piece of work: reuse the Agent (`agents follow-up` or `agents steer`).

## One-shot batch run (`cursor-use run`)

For unattended workflow steps, CI helpers, or ephemeral sandbox jobs that should launch, wait, pull artifacts, and soft-archive in one command:

```sh
cursor-use run \
  --env <env-name> \
  --model @worker \
  --prompt-file <task-file> \
  --request-id <request-id> \
  --pull-artifacts <local-dir> \
  --archive-on-finish \
  --timeout 900 \
  --json
```

- Re-invoking `cursor-use run` with the same `--request-id` after a local timeout replays the recorded `agentId`/`runId` without another `POST /v1/agents` and resumes waiting.
- Instruct the Cloud Agent to write downloadable artifacts under `/opt/cursor/artifacts/<filename>` inside the Cloud VM (exposed by the v1 API as `artifacts/<filename>`). Files written only inside the git checkout are not indexed by `artifacts list`.
- Empty terminal replies (`emptyResult: true`) fail with `EMPTY_RESULT` and skip `--archive-on-finish` so forensics remain inspectable.

## Warm Cloud VM mode & Autonomous Keeper (`cursor-use vm`)

Cursor Hosted Linux Firecracker VMs freeze RAM + Disk 15 minutes (`900s`) after a Run ends (while macOS Cloud VMs sleep keeping disk only and terminating running processes once unleased), single Runs have a 24h (`86400s`) hard timeout, and out-of-band SSH alone does not reset the idle timer. Use `cursor-use vm` for lease-locked Linux and macOS warm Cloud VMs, persistent `--name` / `--label` identity, multi-VM Tailscale clusters, 4-tier freeze confidence, and autonomous multi-day keep-alive at **0 LLM tokens** over Tailscale SSH (with graceful fallback to `control-plane-only` / S3 artifacts if Tailscale is absent):

```sh
cursor-use vm up --env <env-name> --name builder --label role=ci,cluster=build --ttl 3600 --request-id <req-id> --json
cursor-use vm list --name builder --label role=ci --json
cursor-use vm push --name builder ./local-dir/ '$HOME/work/project' --json
cursor-use vm exec --name builder --cwd '$HOME/work/project' -- bun test
cursor-use vm exec --name builder --stdin-file ./patch.diff --cwd '$HOME/work/project' -- git apply --3way
cursor-use vm exec --name builder --detach --log-file '$HOME/work/worker.log' --command 'python3 -u worker.py' --json
cursor-use vm pull --name builder '$HOME/work/project/report.json' ./report.json --json
cursor-use vm pin --name builder --ttl 3600 --max-hours 72 --rollover-after 84600 --json
cursor-use vm reconcile --json
cursor-use vm unpin --name builder --json
cursor-use vm ssh --name builder --print --json
cursor-use vm down --name builder --pull-artifacts ./out --archive --json

# Multi-VM fleet orchestration (15-20+ VMs):
cursor-use vm cluster up --env <env-name> --prefix swarm --count 20 --concurrency 5 --allow-partial --pin --ttl 3600 --request-id swarm-batch --json
cursor-use vm cluster exec --prefix swarm --concurrency 10 --command 'echo "$CURSOR_VM_SHARD_INDEX/$CURSOR_VM_CLUSTER_SIZE $CURSOR_VM_NAME -> $CURSOR_VM_PEERS"' --json
cursor-use vm cluster down --prefix swarm --archive --concurrency 6 --json
```

- **Dual-Platform SSH User Discovery (`ubuntu` / `lume` & `vm.sshUsers`)**: Linux Cloud VMs default to `ubuntu` while macOS Cloud VMs run as `lume`. Unless `--ssh-user` is explicitly forced on the CLI, `cursor-use` automatically probes candidate logins (`vm.sshUsers` in `~/.cursor-use/config.json`, defaulting to `["ubuntu", "lume"]`), adopts the live `user` reported by `CURSOR_USE_VM_READY`, and persists `sshUser` in SQLite receipts and `vm_pins` so subsequent `vm exec`, `vm push`, `vm pull`, `vm ssh`, `vm down`, and `vm reconcile` calls connect directly as the right OS user without manual `--ssh-user` overrides.
- **Detached Daemons (`vm exec --detach [--log-file <path>]`) & Cold-Wake Timeout (`vm up --timeout`)**: Pass `--detach` (and optional `--log-file`) on `vm exec` to daemonize long-running background workers with closed file descriptors and return immediately with `detached: true` and `remotePid`. `vm up --timeout` defaults to `360s` (up to `900s`) to accommodate cold snapshot builds, macOS boot/sleep wakes, and ephemeral Tailscale OAuth handshakes, and surfaces `agentId`, `runId`, and `mayStillBecomeReady` on timeout.
- **Resilient `rsync` Transfers (`vm push` / `vm pull`)**: `rsync` runs with `--partial` and `--retries` (default 2 retries = 3 attempts, tearing down stale SSH mux sockets on retry) across transient network/SSH exit codes, while automatically normalizing directory push operands so retries never nest `<remote>/<dir>/<dir>`.
- **Persistent Identity (`~/.cursor-use-vm.json`)**: `--name` (`[a-z0-9._-]`, 1-63 chars) and `--label key=val` persist inside `$HOME/.cursor-use-vm.json` (`0600`, symlink-guarded atomic writes) alongside `/tmp/cursor-use-lease.json`, surviving `/tmp` wipes, Firecracker thaws, and Tailscale IP changes. Duplicate live names fail closed with `DUPLICATE_VM_NAME` / `AMBIGUOUS_VM_NAME`.
- **Zero-Extra-Turn 24h Foreground Hold & Dual-Track Discipline (`WAITING_FOR_BACKGROUND_WORK`)**: `vm up` automatically selects the lowest-cost configured lease tier (`@cheap` -> `@tiny` -> `@flash` in `modelRoles`, defaulting to a 300s handshake/cold-thaw deadline and supporting `--timeout` up to 900s) using a single unified foreground `run_terminal_cmd` (`is_background: false`, `timeout: 84600000` = 23.5h, strictly forbidding `is_background: true`) so initialization and lease holding stay in one continuous foreground execution up to 23.5h (`RUNNING` / `WAITING_FOR_BACKGROUND_WORK`) with zero extra LLM turns. While leased, **do not converse with the internal lease-holder session** — drive all compilation, distributed jobs, and external coding agents over Tailscale SSH / `rsync` (pass `--detach [--log-file <path>]` on `vm exec` when launching background daemons so SSH file descriptors close immediately without blocking, and rely on `vm push`/`vm pull` automatic directory normalization and bounded `--partial` retries). If you later want a Cursor coding model to take over the same Agent, run `cursor-use vm down --name <vm-name> --json` (without `--archive`) to release the lock in seconds, then send `cursor-use agents follow-up`.
- **Multi-VM Clusters & Inter-VM Mesh (`vm cluster up / exec / down`)**:
  - `vm cluster up --prefix <p> --count <N>` provisions `<p>-01 .. <p>-NN` with automatic `cluster=<p>,shard=<NN>` labels and bounded `--concurrency` (default 5), eliminating $O(N^2)$ cold-boot probe storms via single-sweep duplicate detection and foreign-host exclusion. Pass `--allow-partial` to accept available capacity (`readyCount >= 1`) and short-circuit remaining unstarted shards cleanly when the account concurrency/quota ceiling is reached.
  - `vm cluster exec --prefix <p>` works **zero-key** on any Tailnet data-plane host, performing a single discovery sweep and injecting `CURSOR_VM_CLUSTER_SIZE`, `CURSOR_VM_SHARD_INDEX` (`0..K-1`), `CURSOR_VM_SHARD_NUMBER` (`1..K`), `CURSOR_VM_NAME`, `CURSOR_VM_HOST`, `CURSOR_VM_PEERS` (comma-separated Tailscale IPs), and `CURSOR_VM_PEER_MAP` (`name=ip,...`) into every shard's shell alongside 120s sliding-lease renewal. Both `vm exec` and `vm cluster exec` accept `--stdin` or `--stdin-file <path>` (up to 16 MiB) to pipe patches, payloads, or ephemeral credentials over SSH standard input without writing files or exposing arguments.
  - `vm cluster down --prefix <p> --archive` tears down, unpins, and soft-archives all matched online/offline shards in parallel so zero orphan Cloud VMs persist.
  - When the environment snapshot configures Tailscale SSH (`ProxyCommand tailscale nc %h %p`) and Tailnet ACLs allow peer traffic on the cloud tag, leased VMs can `ssh` and `rsync` directly between each other by Tailscale IP or MagicDNS name and route outbound model/API traffic through a regional Tailscale Service gateway via local SOCKS5.
- **4-Tier Freeze Confidence (`vm list`)**: Every discovered VM reports `runAgeSeconds`, `pinned`, `estimatedFreezeAt`, `estimatedFreezeInSeconds`, and deterministic `freezeStage` / `freezeConfidence`: `LOCKED` (`low`, >10m effective lock left), `LEASE_EXPIRING` (`medium`, <=10m left on TTL or 24h hard cap), `HOT_IDLE` (`high`, >5m left in 15m post-run hot-idle window), and `FREEZE_IMMINENT` (`critical`, <=5m before freeze or offline).
- **Autonomous Keeper (`vm pin / unpin / reconcile`)**:
  - `vm pin` records an active `vm_pins` entry in SQLite (`--ttl 3600`, `--max-hours 72`, `--rollover-after 84600`, `--rollover-jitter 2700`), computing a deterministic per-agent `effectiveRolloverAfterSeconds` across `22h45m..23h30m` to prevent 23.5h thundering herds across 15–20 VM clusters, and immediately 0-token hot-extends over SSH if the VM is `LEASE_EXPIRING` (`<600s` left).
  - `vm reconcile` short-circuits immediately with **0 network / 0 Tailscale / 0 Cursor API calls** when `activePinCount === 0`, making 5-minute cron/scheduler ticks completely free when idle.
  - For active pins, `vm reconcile` reconciles shards with bounded `--concurrency` (default 5): expiring pins past `--max-hours` (`expired-max-hours`), detecting and hot-relocking **phantom leases** (`reason: "phantom-lease-idle"` when disk `.expires` is active during the initial 30m window or with `--verify-agent`, yet `GET /v1/agents/:id` shows `IDLE` / `ARCHIVED`), performing 0-token SSH hot-extensions (`extended`), re-locking `HOT_IDLE` or waking offline/frozen VMs (`woken`), and executing **jittered 23.5h Seamless Epoch Rollover** (`rolled-over` when `runAgeSeconds >= effectiveRolloverAfterSeconds`: removes `.expires` + stamps `idleSinceEpoch` over SSH, waits for the old `@flash` run to exit inside the 15m hot window, dispatches 1 fresh `@flash` `follow-up`, and stamps a fresh `startedAtEpoch` without losing the live VM or IP).
  - `vm down --archive` and `agents delete --confirm` automatically unpin the VM so the keeper never re-wakes an intentionally archived or deleted VM.

## Data-plane routing & swarm topologies

- **East-West vs. North-South Data Plane**:
  - **East-West (inter-VM shards, intermediate caches, ephemeral inputs)**: Stream over regional Tailscale SSH (`vm exec --stdin`, `ssh`, `rsync`) into `/tmp` or `/dev/shm` (`tmpfs`). Regional peer SSH avoids `CURSOR_API_KEY`, eliminates S3 indexing lag while `@flash` lease holds remain `RUNNING`, and leaves zero persisted S3 artifact history.
  - **North-South (final deliverables, high-latency WAN transfers, async post-freeze pickup)**: Write final outputs to `/opt/cursor/artifacts/<filename>`. Cursor persists indexed artifacts to S3 independently of post-run VM freeze/sleep, enabling zero-thaw, zero-token HTTPS downloads via `artifacts download`, `run --pull-artifacts` (including same-`--request-id` replay), `vm down --pull-artifacts`, or `vm pull` automatic S3 fallback (`driver: "artifacts"`) even after freeze or soft `archive` (`64 MiB` default / `2 GiB` max per file via `--max-bytes 2147483648`). Reserve `rsync` (`vm pull`) from a warm or woken VM for multi-thousand-file trees or outputs above `2 GiB`.
- **External Controller vs. Autonomous Cloud Master**:
  - **External Controller**: Drive `vm cluster up / exec / down` directly from a local control-plane host (or `vm list / cluster exec` zero-key from a regional Tailnet host against already-leased VMs).
  - **Autonomous Cloud Master + Pure-Compute Peer Swarm**: When an environment snapshot preinstalls `cursor-use` and `CURSOR_API_KEY`, launch 1 primary Cloud Agent (`@worker`, synchronous `run` or fire-and-forget `agents launch`) to perform cognitive steps and autonomously lease `1..N` `@flash` pure-compute peer VMs (`vm cluster up --prefix <job-prefix> --allow-partial`), fan out shards over regional SSH, write aggregated deliverables to `/opt/cursor/artifacts/`, and tear down only `--prefix <job-prefix> --archive` on exit — detaching the caller completely during execution.

## Granular launch & modelRoles

Confirm the user authorized a paid cloud run. The prompt must include goal, scope, limits, and acceptance. The cloud cannot see uncommitted local files or this chat.

```sh
cursor-use agents launch --env <env-name> --model @worker --prompt-file <task-file> --request-id <request-id> --json
```

- `~/.cursor-use/config.json` (version 2) supports role-based `modelRoles` (`@worker`, `@planner`, `@reviewer`, `@flash`, `@default`, etc.), ordered fallback arrays, and `:<level>[:fast|slow]` modifiers (`none|minimal|low|medium|high|xhigh|max`) automatically matched against `GET /v1/models` variants.
- Role candidate arrays fall back automatically across both catalog availability and synchronous pre-creation `usage_limit_exceeded` quota rejections.
- `--dry-run` checks local input and `modelRoles` offline (`remoteValidated=false`).
- Default: `autoCreatePR=false`, `workOnCurrentBranch=false`.

## Follow, steer, and archive

Active run states are `CREATING`, `RUNNING`, and `WAITING_FOR_BACKGROUND_WORK`.

```sh
cursor-use receipts list --limit 10 --state submitted --json
cursor-use receipts show --request-id <request-id> --json
cursor-use runs wait --agent-id <bc-id> --run-id <run-id> --timeout 900 --interval 5 --json
cursor-use agents result --agent-id <bc-id> --run-id <run-id> --json
cursor-use agents usage --agent-id <bc-id> --json
cursor-use agents follow-up --agent-id <bc-id> --prompt-file <task-file> --request-id <id> --wait --json
cursor-use agents steer --agent-id <bc-id> --prompt "Adjust scope while running" --request-id <steer-id> --json
cursor-use agents archive --agent-id <bc-id> --json
cursor-use agents delete --agent-id <bc-id> --confirm --json
```

Follow-up returns a new `runId`. Follow-up while busy is never queued (`409` `providerCode=agent_busy`, `nextStep=wait-then-new-request-id`). Prefer `--wait` (wait until idle, then POST once). Do not retry a `rejected` request ID; wait, then use a new `--request-id`. Use `agents steer` only when injecting guidance into an active turn (`delivery=steer`).

## Environments, artifacts, and cost stats

```sh
cursor-use envs list --json
cursor-use envs show --name <env-name> --json
cursor-use envs create --name <env-name> --repo https://github.com/org/repo --config-file ./env.json --json
cursor-use envs update --name <env-name> --config-file ./env.json --install-timeout-minutes 120 --json
cursor-use envs history --name <env-name> --json
cursor-use envs builds --name <env-name> --json
cursor-use envs rebuild --name <env-name> --wait --json
cursor-use envs delete --name <env-name> --confirm --json
cursor-use envs secrets list --name <env-name> --json
printf '%s' "$SECRET_VAL" | cursor-use envs secrets set --name <env-name> --secret-name MY_KEY --value-stdin --json
cursor-use envs secrets set --name <env-name> --secret-name MY_KEY --from-env MY_KEY --json
cursor-use envs secrets delete --name <env-name> --secret-name MY_KEY --confirm --json
cursor-use artifacts download --agent-id <bc-id> --path <artifact-path> --output <new-file> --json
cursor-use artifacts bundle push --src <dir-or-file> --dest /opt/cursor/artifacts --name <bundle-name> --chunk-mb 90 --json
cursor-use artifacts bundle pull --agent-id <bc-id> --name <bundle-name> --dest <local-dir> --concurrency 3 --json
cursor-use quota --json
cursor-use quota --reset --bar all --json
cursor-use job submit --env <env-name> --tier cheap --cmd "<deterministic-cmd>" --chunk-mb 90 --drain-after 40m --json
cursor-use job status <job-id> --json
cursor-use job resume <job-id> --max-epochs 2 --json
cursor-use job pull <job-id> --out <local-dir> --archive --json
cursor-use pool acquire --env <env-name> --min 1 --max 4 --owner-id <owner> --keep-warm 15m --tier cheap --json
cursor-use pool acquire --env <env-name> --min 1 --max 1 --owner-id <owner> --export-descriptor --json
cursor-use pool status --json
cursor-use pool release --owner-id <owner> --keep-warm 15m --json
cursor-use stats --days 30 --remote --json
```

- **Dual Quota-Bar Non-Escalation Guard (`--tier cheap | tiny` & `cursor-use quota`)**:
  - `cursor-use quota` tracks two independent low-cost quota bars in SQLite (`bar1`: proprietary `composer-*` pool; `bar2`: non-proprietary low-cost `haiku`/`luna`/`flash`/`mini` pool) alongside a cross-process sliding-window API token bucket (`240 req/min`, `4,800 req/hr`, reserving a 20% buffer below `300/min`, `6,000/hr` platform ceilings).
  - Passing `--tier cheap` (or `--model @cheap`) allows `bar1 -> bar2` fallback on `402` / `quota_exceeded` / `usage_limit_exceeded` / `resource_exhausted` while tripping the exhausted bar's cooldown circuit breaker; `--tier tiny` (or `--model @tiny`) restricts execution strictly to `bar2`. Both **strictly forbid escalating to high-cost `@worker` coding models**, failing fast with `QUOTA_EXHAUSTED` (`schema: "v1"`, `allowEscalationToWorker: false`) when eligible low-cost bars are exhausted.
- **Cross-Platform Uncompressed Artifact Sharding (`artifacts bundle push | pull`)**:
  - Inside Linux or macOS Cloud VMs, `cursor-use artifacts bundle push --src <dir-or-file> --dest /opt/cursor/artifacts --name <name> [--chunk-mb 90]` streams files directly into uncompressed POSIX USTAR `.tar.part00/.part01...` shards (avoiding wasteful double compression on media/archives and stripping macOS `._*` / `.DS_Store` noise) and atomically commits `<name>.bundle.json` (whole-stream `tarSha256` + per-part `sha256` and `bytes`) last.
  - On the client, `cursor-use artifacts bundle pull --agent-id <bc-id> --name <name> --dest <local-dir>` downloads parts concurrently (`512 MiB` / `900s` default per part, transient retry with exponential backoff), verifies per-part and whole-archive `SHA-256`, extracts safely with path-traversal/symlink guards, and unconditionally cleans `.dl-*` staging directories.
- **Detached Single-Turn Exit-0 Batch Jobs (`cursor-use job submit | status | resume | pull | ls | cancel`)**:
  - `cursor-use job submit --env <env> [--tier cheap] [--push <dir>] --cmd "<cmd>" [--drain-after 40m]` wraps deterministic workloads in a POSIX / Bash `3.2.57` safe single-turn `exit 0` entrypoint (`unset CURSOR_API_KEY`, zero autonomous cloud self-chaining, automatic ephemeral `0700` `tmpfs` hydration, automatic `>90 MiB` `.tar.partNN` bundling, and atomic `job_result.json` recording the true `exitCode`).
  - Long workloads drain cleanly at `--drain-after` into `paused_epoch`; supervisors explicitly continue on the same `agentId` via `cursor-use job resume <job-id> [--max-epochs N]` (re-hydrating `0700` `tmpfs` on macOS disk-only wake) and retrieve verified outputs via `cursor-use job pull <job-id> --out <dir> [--archive]`.
- **Multi-Platform Warm VM Pools & Zero-Key Slot Descriptors (`cursor-use pool acquire | release | status | ls`)**:
  - `cursor-use pool acquire --env <my-linux-env|my-macos-env|my-windows-env> --min <n> --max <m> [--owner-id <owner>] [--keep-warm 15m] [--tier cheap] [--include-self]` claims `HOT_IDLE`/`IDLE_WARM` (and wakes `FROZEN`) slots atomically in SQLite before cold-booting new instances, differentiates Linux `ram_and_disk` vs. macOS `disk_only` wake self-healing (`0700` `tmpfs` and Tailscale IP rotation re-resolution), and returns verified `cursor-use.pool.descriptor.v1` zero-key slot descriptors in `data.slots` (`--export-descriptor` also exposes singular `data.descriptor` when `slots.length === 1`).
  - Control-plane credentials (`CURSOR_API_KEY`) are required when `pool acquire` cold-launches or provider-wakes a VM and when `pool release --archive` archives an Agent; consuming exported `cursor-use.pool.descriptor.v1` descriptors on a zero-key worker host or inspecting the local ledger via `pool status --no-sync` requires zero API credentials.
  - Passing `--include-self` inside a Cloud VM registers the current sandbox as `slot-0` (`selfCompute: true`), preventing self-lock contention and protecting the calling sandbox from `pool release --archive`.
- Multiple named environments can share the same repository (`--repo`) while storing distinct declarative `environmentJson` configurations (`--config-file`).
- `envs create` and `envs update` support `--dry-run` for offline schema and payload validation without reading `CURSOR_API_KEY`.
- `envs secrets set` accepts secret values strictly via `--value-stdin` or `--from-env <ENV_VAR>` (never inline CLI flags) and supports `runtime_secret` (default) or `environment_variable`. Secret values are write-only and never returned by `secrets list` or echoed in errors.
- `FINISHED` means this run ended. `emptyResult: true` means result text is missing; do not treat `ok:true` + `FINISHED` as accepted work.
- `stats` summarizes recorded receipt token/cost telemetry (`rawCostCents`, `chargedCents`, `overageDetected`) and optional `--remote` account sampling.

## Stream & uncertain outcome

- `runs stream` and cross-run `agents stream` write JSONL (`type=event`), ending with `{ok:true,data:...}`. Handle `assistant` / `tool_call` or `interaction_update`, not both. Resume across processes with `--after-event` (or `--cursor`).
- All CLI error responses on `stderr` emit a unified `schema: "v1"` recovery envelope (`{ schema: "v1", ok: false, error: { code, message, retryable, ... }, hints, nextCommand, pollAfterSec }`). Never auto-retry when `error.uncertain === true` (`retryable: false`).
- On `OUTCOME_UNKNOWN`, `RECEIPT_UPDATE_FAILED`, or a killed process: keep the original request ID and run `cursor-use agents reconcile --request-id <request-id> --json` (never POSTs again). For unknown follow-up/steer, inspect `runs list` against `baselineRunId` and use `receipts bind-run --request-id <id> --run-id <id> --confirm` only after verification.
