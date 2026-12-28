---
name: cursor-use
description: Operate Cursor Cloud Agents, lease-locked warm Cloud VMs, multi-VM clusters, warm pools, detached batch jobs, and sharded artifacts safely via the cursor-use CLI with idempotent receipts and zero-key data-plane execution.
---

# cursor-use CLI Skill

`cursor-use` is the JSON-first CLI for Cursor Cloud Agents, warm Tailscale-SSH Cloud VMs, multi-VM clusters, warm pools, detached batch jobs, and sharded S3 artifacts. Load the bundled skill or targeted sections offline:

```bash
cursor-use skill
cursor-use skill --section vm-pool        # vm-pool | jobs-artifacts | envs-models | recovery | all
cursor-use skill --install                # installs SKILL.md + references/*.md
cursor-use skill --path --json
```

## Core Safety Rules

1. **Idempotent receipts & ambiguous launches**: Every paid launch/follow-up/steer saves a receipt before submitting. Never blindly retry a timeout; run `cursor-use agents reconcile --request-id <id>`.
2. **Busy agents are never queued**: Prefer `cursor-use agents follow-up --agent-id <bc-...> --prompt '...' --wait`. On `409 agent_busy`, use `wait-then-new-request-id` (wait until terminal, then pass a new `--request-id`).
3. **Completion verification**: `FINISHED` is not acceptance. Inspect `agents result --agent-id <bc-...>` and check `emptyResult` before archiving.
4. **Environment repository truth**: Prompt clone URLs do not replace a saved environment's configured `agent.repos` snapshot; verify with `cursor-use envs show --name <env>` first.
5. **Foreground VM hold**: On Cloud VMs, keep lease-holder runs foregrounded (`WAITING_FOR_BACKGROUND_WORK`); backgrounding freezes the VM. Lease metadata lives in `~/.cursor-use-vm.json`.
6. **Quota protection**: Respect `cursor-use quota` circuit breakers; on `QUOTA_EXHAUSTED`, switch tiers or wait for cooldown instead of tight-retrying.
7. **Zero-Key Stateless Data-Plane**: Descriptors never carry `CURSOR_API_KEY` or secrets; SSH data-plane runs keyless.
8. **Dirty worktree vs. OS taint decoupling**: `vm down` and `vm cluster down` block on dirty/unpushed git repos unless `--allow-dirty`, `--save-bundle`, or `--save-patch` is passed. Pooled sandboxes decouple OS taint: `cursor-use pool release <lease-id> --archive` retires tainted VMs in one flag (touch `/tmp/.cursor-use-tainted` before `sudo`/`/etc` mutations so even a normal `pool release` auto-archives).

## Default 3-Step Compute Loop (1 Entry, 1 Handle, 1-Bit Taint)

```bash
# 1. Borrow (defaults to 1 VM; auto-infers Git --affinity, --purpose, --owner-id, and isolated workDir)
cursor-use pool acquire --env <env>
# 2. Execute / Sync (locally fenced by active --lease-id; defaults remote cwd to lease workDir)
cursor-use vm exec --lease-id <lease-id> --cmd '...'
# 3. Return: 0-flag default resets orphan processes/tmp & keeps RUNNING warm; add --archive ONLY if OS/secrets tainted
cursor-use pool release <lease-id>
```

## Remote Control-Plane Forwarding (`--host`)

Forward control-plane commands to a hub holding `CURSOR_API_KEY` (precedence: `--local` > `--host ssh://[user@]host[:port]` > `CURSOR_USE_HOST` > `~/.cursor-use/config.json` `"host"`). Local inputs (`--prompt-file`, `--config-file`, `--stdin-file`, `job submit --push`) stream or stage via `/var/tmp/cursor-use-relay/<uuid>`; local outputs (`--out`, `--dest`, `--pull-artifacts`, `--save-bundle`, `--save-patch`) materialize locally and clean staging in `finally`.

## Normalized Flags & Human Durations

Duration flags (`--ttl`, `--rollover-after`, `--wait-timeout`, `--keep-warm`, `--drain-after`, `--timeout`) accept `30m`, `15m`, `23h30m`, `45s`, `3d`, or integer seconds. Aliases: `--out <path>` (`run`, `job pull`, `artifacts download`, `artifacts bundle pull`, `vm down`), `--cmd <str>` (`vm exec`, `vm cluster exec`, `job submit`), `--compact` (`CURSOR_USE_COMPACT=1`), and `pool acquire --verbose` (includes `events[]`).

## Command Decision Matrix

| Task | Command |
| --- | --- |
| One-shot launch, wait, pull artifacts, archive | `cursor-use run --env <env> --prompt-file <file> --out ./out --archive-on-finish` |
| Paid launch / follow-up / steer | `cursor-use agents launch ...` / `agents follow-up --wait` / `agents steer` |
| Inspect result / usage / reconcile | `agents result --agent-id <bc-...>` / `agents usage` / `agents reconcile --request-id <id>` |
| Default warm compute (1..K VMs) | `cursor-use pool acquire --env <env>`, `cursor-use vm exec --lease-id <id> --cmd '...' [--detach]`, `cursor-use pool release <id> [--archive]` |
| Named pet VM lifecycle | `cursor-use vm up --env <env> --name <vm> --ttl 30m`, `vm exec --name <vm> --cmd '...'`, `vm down --name <vm> [--keep-warm 15m] [--out ./out]` |
| Autonomous multi-day keep-alive | `cursor-use vm pin --name <vm> --ttl 1h --rollover-after 23h30m`, `vm reconcile`, `vm unpin --name <vm>` |
| Multi-VM clusters & inter-VM mesh | `cursor-use vm cluster up --prefix <p> --count 4 --env <env>`, `vm cluster exec --prefix <p> --cmd '...'`, `vm cluster down --prefix <p>` |
| Warm VM pool & delegated sessions | `cursor-use pool acquire --env <env> --min 1 --max 4 --keep-warm 15m [--delegate-pool 4]`, `pool release`, `pool status`, `pool serve` |
| Detached batch jobs | `cursor-use job submit --env <env> --cmd '...' --push $HOME/work/<project> --drain-after 40m`, `job status`, `job resume`, `job pull --out ./out` |
| Sharded artifacts (up to 2 GiB/part) | `cursor-use artifacts bundle push --src <dir> --name <b>`, `artifacts bundle pull --agent-id <bc-...> --name <b> --out ./out` |
| Environments, secrets & quota | `cursor-use envs show --name <env>`, `envs create/update/rebuild`, `envs secrets set`, `cursor-use quota` |

## Multi-VM Clusters & Inter-VM Mesh

- **Data-plane routing & swarm topologies**: `vm cluster exec` injects `CURSOR_VM_SHARD_*` and `CURSOR_VM_PEERS` across all shards at 0 LLM tokens.
- **East-West vs. North-South Data Plane**: Transfer large datasets directly peer-to-peer over Tailscale mesh (East-West) instead of round-tripping through the caller (North-South).
- **Autonomous Cloud Master + Pure-Compute Peer Swarm**: Use one Cloud VM as coordinator and attach compute peers over SSH mesh. Configure ordered `sshUsers` in `config.json` and use `modelRoles` for `@role` model aliases.

## Zero-Ceremony Delegated Pool Sessions (`--delegate-pool` & `pool serve`)

Grant a Linux master VM bounded authority to lease up to `K` workers with zero `CURSOR_API_KEY`:

- `--delegate-pool <K>` on `vm up` or `pool acquire` auto-pins the master (`--max-hours` default 48, `--no-auto-pin` to skip). Nested delegation and macOS/Windows masters are rejected.
- `pool-delegation.env` is mode `0600`, starts with `unset CURSOR_API_KEY`, and is re-read on every `pool` command so a healed bridge port applies with no restart.
- `cursor-use pool renew` extends a child lease at 0 LLM tokens and sets `rolloverRecommended` once run age reaches 22h.
- `cursor-use pool heartbeat` / `pool complete --pid <n>` bind liveness to a workload PID. Completion cascade-reaps child leases and unpins the master.
- `cursor-use vm reconcile` rolls the master near 23.5h, renews delegations, restarts a dead reverse bridge, and rotates caller keys with a 120s grace. While that rollover has SSH up but the lease file removed, `vm exec` rides the existing session instead of colliding with the rollover follow-up.
- `cursor-use trace <selector>` prints the redacted `lifecycle_events` timeline (`--host ssh://...` forwards like other control-plane commands).

## Deep-Dive References

Read only the section you need (or run `cursor-use skill --section <name>`):

- [VM Leases, Warm Pools & Multi-VM Clusters](./references/vm-pool.md)
- [Detached Batch Jobs & Sharded Artifacts](./references/jobs-artifacts.md)
- [Environments, Secrets, Models & Quota](./references/envs-models.md)
- [Recovery, Follow-Ups, Dirty Worktrees & Troubleshooting](./references/recovery.md)
