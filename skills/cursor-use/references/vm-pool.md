# VM Leases, Warm Pools & Multi-VM Clusters

Use this reference for lease-locked warm Cloud VMs, multi-platform warm pools, Tailscale SSH data-plane sync, and multi-VM clusters.

## Warm VM Lifecycle

- **Canonical 3-step pooled workflow (recommended for 1..K VMs)**:
  1. `cursor-use pool acquire --env <env>` (zero-flag auto-inference of Git `--affinity <owner/repo>`, `--purpose <repo@branch>`, `--owner-id <host:user:pid>`, and isolated `workDir: $HOME/work/<slug>`; skips warm slots within `ttl + 10m` of the 24h run epoch ceiling).
  2. `cursor-use vm exec --lease-id <lease-id> --cmd '<command>'` (as well as `cursor-use vm push --lease-id <lease-id> <local> <remote>`, `cursor-use vm pull --lease-id <lease-id> <remote> <local>`, and `cursor-use vm ssh --lease-id <lease-id> --print`): enforces local active-lease fencing so expired leases cannot touch a re-allocated VM, and defaults `vm exec` remote `cwd` to `workDir`.
  3. **1-bit teardown self-judgment**:
     - Pure user-space work (code, builds, tests, background test servers, or pausing while awaiting review): run `cursor-use pool release <lease-id>`. Warm release automatically reaps orphan task processes under `$HOME/work/` and `/tmp/cursor-burst`, preserves named `$HOME/work/<project>` directories for instant `--affinity` continuation, checks disk/`/dev/shm` free-space gates, and keeps Cursor `RUNNING` (`IDLE_WARM`, `<100ms` cross-project pickup).
     - System/root or credential taint (`sudo`, `/etc`, kernel/driver changes, broken global toolchains, or uncleaned secrets): touch `/tmp/.cursor-use-tainted` before running privileged mutations (auto-archives on any subsequent warm release), and run `cursor-use pool release <lease-id> --archive` to permanently retire the VM in one flag without `--allow-dirty`.
- `cursor-use vm up --env <env> --name <vm-name> --ttl 30m` launches, wakes, or 0-token hot-extends a warm Cloud VM.
- `cursor-use vm list` discovers online Tailscale-tagged peers and remaining TTLs.
- `cursor-use vm exec --name <vm-name> --cmd '<command>'` executes via `bash -lc` at 0 LLM tokens with sliding-lease renewal. If SSH is already up and `vm reconcile` has removed the lease file for rollover, a concurrent `409 agent_busy` does not fail the exec and does not send a second wake follow-up.
- `cursor-use vm exec --name <vm-name> --cmd '<command>' --detach --log-file /tmp/run.log` starts a detached background session and closes SSH FDs immediately.
- `cursor-use vm push <local> <remote>` and `cursor-use vm pull <remote> <local>` sync via `rsync` with `scp` fallback (and S3 artifact fallback on pull).
- `cursor-use vm down --name <vm-name> --out <dir> --archive` waits for clean terminal run status, pulls `/opt/cursor/artifacts/*`, and optionally archives; `cursor-use vm down --name <vm-name> --keep-warm 15m` hands off a clean interactive `RUNNING` VM directly into `IDLE_WARM` for cross-project reuse.

## Autonomous Keep-Alive & Pinning

- `cursor-use vm pin --name <vm-name> --ttl 1h --rollover-after 23h30m --max-hours 72` keeps a VM warm across epochs with staggered rollover jitter.
- `cursor-use vm reconcile` runs an idempotent keeper tick: 0-pin short-circuit, 0-token SSH hot-extension, 23.5h epoch rollover, and thaw recovery.
- `cursor-use vm unpin --name <vm-name>` removes local keeper pins without requiring Tailscale or API access.
- Lease metadata is persisted at `~/.cursor-use-vm.json` so wake hooks and reconciliation can recover after thaw.

## Multi-VM Clusters & Inter-VM Mesh

- `cursor-use vm cluster up --prefix <name> --count 4 --env <env> --ttl 1h` provisions `<prefix>-01..NN` with bounded concurrency and optional `--allow-partial`.
- `cursor-use vm cluster exec --prefix <name> --cmd '<command>'` fans out commands across all shards with `CURSOR_VM_SHARD_*` and `CURSOR_VM_PEERS` injected.
- `cursor-use vm cluster down --prefix <name> --save-bundle ./bundles --archive` releases leases, unpins, and optionally archives all shards.
- Keep `East-West vs. North-South Data Plane` traffic separated: transfer large payloads peer-to-peer over Tailscale mesh (East-West) instead of round-tripping through the caller (North-South).
- For `Autonomous Cloud Master + Pure-Compute Peer Swarm`, designate one Cloud VM as coordinator and attach worker peers via SSH mesh.

## Warm VM Pools

- `cursor-use pool acquire --env <env> --min 1 --max 4 --keep-warm 15m --ttl 30m` acquires warm or elastic slots and emits zero-key descriptors.
- Pass `--affinity <key>` and `--purpose <label>` on `cursor-use pool acquire --env <env> --affinity <repo> --purpose <phase>` when orchestrating outside a local Git checkout; otherwise both are inferred automatically and surfaced in `cursor-use pool status`.
- Pass `--verbose` on `pool acquire` to include full lifecycle `events[]` in JSON output; by default only `eventCount` is returned.
- Pass `--include-self` inside a Cloud VM to register the current sandbox as Slot 0 (protected from self-lock and `--archive`).
- Pass `--delegate-pool <N> [--delegate-envs a,b]` on `vm up` or `pool acquire` to inject a parent-bound zero-key pool capability into the parent VM over an automatic loopback reverse bridge (`tcp://127.0.0.1:<port>`), or pass `--delegate-endpoint ssh://[user@]host[:port]` when direct inbound SSH to the hub is enabled.
- `cursor-use pool release --slot-id <id> --keep-warm 15m` (or `cursor-use pool release --lease-id <lease-id> --keep-warm 15m` for ABA-fenced teardown) runs mandatory user-space hygiene and returns healthy slots to `IDLE_WARM` / `HOT_IDLE` (auto-archiving slots that fail disk/`/tmp/.cursor-use-tainted` checks), or add `--archive` to retire tainted non-Slot-0 VMs directly.
- `cursor-use pool renew --lease-id <lease-id> --purpose <phase>` extends an active lease without LLM tokens and optionally updates its visible phase. `rolloverRecommended` becomes true at 22h run age (override with `--recommend-rollover-after`).
- `cursor-use pool status --no-sync` inspects local SQLite pool state without probing live Tailscale peers.
- `cursor-use trace <selector> --json` reads the redacted lifecycle flight recorder. `vm reconcile` self-heals a dead reverse bridge and rotates caller keys while the master stays pinned.

## Multi-VM Adversarial & 0-LLM Judge Topologies

- Lease role-isolated slots up front with `cursor-use pool acquire --env <env> --min 3 --max 3 --keep-warm 15m --ttl 30m --owner-id <run-id>`, extend active leases during multi-round runs before expiry via `cursor-use pool renew --lease-id <lease-id> --ttl 30m` (halting work if renewal fails), and release every acquired descriptor `leaseId` unconditionally on teardown with `cursor-use pool release --lease-id <lease-id> --keep-warm 15m` so late cleanup cannot clobber a re-acquired slot.
- **Dual-Blind Red/Blue + 0-LLM Judge (`3` slots)**:
  - **Red slot** modifies only reproduction paths (`repro/**`) and never touches production source (`src/**`).
  - **0-LLM Judge slot** runs deterministic shell checks via `cursor-use vm exec --name <judge-vm> --cmd '<command>'` (or direct Tailscale SSH) with zero API/LLM credentials: it verifies Red's reproduction fails on the unpatched baseline with a real assertion or failure signature while rejecting false-positive `exit 0` runs and setup or missing-executable errors (`exit 126`/`127`).
  - **Blue slot** receives only the target invariants, locked read-only reproduction files, and sanitized Judge failure output (never Red's prompt or reasoning), modifies only production scope (`src/**`), and passes only when the clean Judge slot confirms `repro == 0`, all prior rounds' sealed reproductions stay `0`, and the full verification suite exits `0`.
- **N-Contender Parallel Tournament (`N + 1` slots)**: Run `N` independent candidate implementations against the same base commit on separate contender slots, then evaluate each patch sequentially on one dedicated `0-LLM Judge` slot—resetting the Judge working tree and untracked artifacts cleanly back to the base commit before applying each candidate—for noise-free test and benchmark ranking.
- **0-LLM Cross-Platform Chaos Matrix (`K` slots)**: Sync a fixed commit across `K` leased slots (such as Linux + macOS warm pools) and execute sharded fault-injection or concurrency soak suites at zero LLM token cost.

## Data-Plane Routing & Remote Host Forwarding

- Use `--host ssh://[user@]host[:port]` (or `CURSOR_USE_HOST` / `config.json` `"host"`) to forward control-plane commands from a client machine to a hub host holding `CURSOR_API_KEY`.
- Pass `--local` to force local execution and prevent forwarding recursion.
- `sshUsers` in `config.json` configures ordered candidate SSH usernames for probing VMs.
- Example project path: `$HOME/work/<project>`.
