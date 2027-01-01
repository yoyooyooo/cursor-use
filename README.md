# cursor-use

[English](./README.md) | [中文](./README.zh-CN.md)

[![CI](https://github.com/yoyooyooo/cursor-use/actions/workflows/check.yml/badge.svg)](https://github.com/yoyooyooo/cursor-use/actions/workflows/check.yml)

A CLI and Agent skill for Cursor Cloud Agents. You can run it from a terminal. Another coding agent can run it too. It launches a cloud task, keeps a receipt you can recover, follows the run, and reads usage or artifacts through Cursor's v1 API.

```sh
cursor-use agents launch \
  --scratch \
  --prompt "Return a short readiness summary." \
  --request-id example-dry-run \
  --dry-run \
  --json
```

This dry-run stays on your machine. No API key, and no cloud call.

## The problem

Cursor Cloud Agents already run in the cloud. A terminal still needs a way to:

- pick a real target
- submit once, under a request ID you can recover
- leave and return to the same Agent and Run
- tell a successful CLI call apart from a finished, accepted task

`cursor-use` does that. Desktop Cursor and `cursor-agent` are out of scope; see Limits.

## What you get

- One-shot batch `run` (launch, wait, pull artifacts, and archive-on-finish) plus granular launch, follow-up, steer, archive, wait, cancel, and result inspection
- Lease-locked warm Cloud VMs and multi-VM clusters (`cursor-use vm up/list/exec/push/pull/ssh/down/pin/unpin/reconcile` and `cursor-use vm cluster up/exec/down`):
  - Dual-platform Linux (`ubuntu`) and macOS (`lume`) SSH discovery (`vm.sshUsers`) with per-VM `sshUser` persistence across receipts and keeper pins
  - Persistent `--name` and `--label key=val` identity written atomically to `~/.cursor-use-vm.json` so stateless cross-machine discovery survives Firecracker thaws, `/tmp` wipes, and Tailscale IP rotations
  - Zero-extra-turn 24h foreground lease hold via a single unified `is_background: false` (`timeout: 84600000`) script plus automatic control-plane `IDLE` phantom-lease self-healing inside the 15m hot window
  - Deterministic 4-tier freeze confidence in `vm list` (`LOCKED`, `LEASE_EXPIRING`, `HOT_IDLE`, `FREEZE_IMMINENT`) combining remaining lease TTL, the 24h single-run hard cap, and the 15-minute post-run Firecracker hot-idle window
  - Autonomous keeper (`vm pin`, `vm unpin`, `vm reconcile --concurrency`) with 0-token/0-network fast short-circuit when 0 VMs are pinned, 0-token SSH hot-extension, automatic thaw/wake, and deterministic per-agent jittered 23.5h (`22h45m..23h30m`) Epoch Rollover to prevent fleet thundering herds across multi-day `--max-hours` lifecycles
  - Native multi-VM cluster primitives (`vm cluster up --prefix --count --allow-partial --pin`, zero-key `vm cluster exec` injecting `CURSOR_VM_SHARD_*` and `CURSOR_VM_PEERS`, and parallel zero-orphan `vm cluster down --archive`) with $O(N)$ linear SSH discovery
  - 0-token `vm exec` (including `--detach` background daemons and `--stdin`/`--stdin-file`) and resilient `rsync --partial` transfers with transient retry and sliding-lease renewal, plus graceful fallback to control-plane/S3 artifacts (up to `2 GiB` per file) when Tailscale is absent
- Local SQLite receipts and `vm_pins`, including recovery when the submit result is unknown
- Full Cloud Environment & secret lifecycle (`envs list/show/create/update/delete/history/builds/rebuild` and zero-argv `envs secrets list/set/delete`), PR targeting (`--pr`, mainline-guarded `--push-to-ref`), and role-based `modelRoles` (`@worker`, `@reviewer`, `@flash`, `:high`)
- Per-run (`runs stream`) and cross-run (`agents stream`) SSE event streaming with bounded reconnects and `--after-event` / `--cursor` resume
- Usage, cost `stats`, artifact listing, and artifact downloads that check size and SHA-256
- Remote control-plane forwarding (`--host ssh://[user@]host[:port]`, `--local`, `CURSOR_USE_HOST`, `config.host`) with `--prompt-file` stdin streaming and auto-cleaned relay staging for `job submit --push` and `job pull --out`
- Delegated warm-pool RPC (`cursor-use pool serve` + parent-bound `--delegate-pool <N>`) issuing scoped `CURSOR_USE_POOL_TOKEN` leases (zero raw tokens in SQLite, sliding auto-renewal, quota/tenant isolation, and cascade revocation on parent release)
- Dirty-worktree & remote-less commit safety gate (`VM_DIRTY_WORKTREE` + `--save-bundle <dir>`), 3-OS Windows fast-fail (`UNSUPPORTED` + `nextCommand`), human durations (`30m`, `2h`, `23h30m`, `3d`), and custom `config.json` `quota.pools` circuit breakers
- A built-in CLI skill (`cursor-use skill` / `cursor-use skill --section <vm-pool|jobs-artifacts|envs-models|recovery|all>` / `cursor-use skill --install`) locked to the installed binary version

## How it works

1. Give the CLI a prompt and exactly one target: `--env`, `--repo`, `--repos-file`, `--pr`, or `--scratch`.
2. On a paid submit, the CLI writes a local receipt, then calls `https://api.cursor.com`.
3. You can show, reconcile, or replay that request ID. A lost response is not sent again as a new task.
4. Later commands use the saved `agentId`, `runId`, or persistent VM `--name`. Local wait or stream does not cancel the cloud run.

The CLI reads the API key from the calling process. It does not write the key into the config file, receipt database, prompts, or logs.

## Install

Requires [Bun](https://bun.sh) `1.4.2` or newer.

```sh
bun install -g cursor-use
cursor-use --version
cursor-use capabilities --json
```

Use `0.6.2` or later (`0.2.1` contains workspace `catalog:` dependency references and will not install).

From source:

```sh
git clone https://github.com/yoyooyooo/cursor-use.git
cd cursor-use
bun install --frozen-lockfile
bun run build
bun link
cursor-use --version
```

Verified on macOS and Ubuntu with Bun `>=1.4.2`. CI covers Ubuntu and macOS. Windows is not a verified platform.

## Quick start

After the dry-run above, remote commands need a Cursor API key in the same process:

```sh
export CURSOR_API_KEY="..."
cursor-use doctor --json
cursor-use models --json
```

Creating an Agent can incur Cursor usage charges. Use one request ID per logical submit. If the result is unclear, inspect the receipt and reconcile. Do not create a new ID and send the task again.

```sh
cursor-use agents launch \
  --scratch \
  --prompt "Return a short readiness summary." \
  --request-id my-task-001 \
  --json
cursor-use receipts show --request-id my-task-001 --json
```

Save `agentId` and `runId` from the receipt, then wait, stream, or continue:

```sh
cursor-use runs wait --agent-id <bc-id> --run-id <run-id> --json
cursor-use agents result --agent-id <bc-id> --run-id <run-id> --json
cursor-use agents follow-up --agent-id <bc-id> --prompt "Add the missing edge case." --request-id my-task-002 --wait --json
```

For persistent named warm Cloud VMs and multi-day keeper lifecycles:

```sh
cursor-use vm up --env <env-name> --name builder --label role=ci,region=us-east --ttl 3600 --request-id vm-builder-01 --json
cursor-use vm list --label role=ci --json
cursor-use vm exec --name builder -- bun test
cursor-use vm pin --name builder --ttl 3600 --max-hours 72 --json
cursor-use vm reconcile --json
cursor-use vm unpin --name builder --json
cursor-use vm down --name builder --archive --json

# Or orchestrate an elastic multi-VM cluster (<prefix>-01..NN):
cursor-use vm cluster up --env <env-name> --prefix swarm --count 20 --concurrency 5 --allow-partial --pin --json
cursor-use vm cluster exec --prefix swarm --command 'echo "$CURSOR_VM_SHARD_INDEX/$CURSOR_VM_CLUSTER_SIZE: $CURSOR_VM_HOST"' --json
cursor-use vm cluster down --prefix swarm --archive --json
```

`FINISHED` means the run ended. It is not task acceptance. Check `emptyResult`, the result text, git snapshot, artifacts, and your own criteria. Follow-up while a run is busy is never queued; prefer `--wait`, or wait and use a new `--request-id` after a rejected receipt.

Named `--env` does not combine with `--repo`, `--ref`, or `--pr`. Prompt clone URLs do not replace snapshot git. Inspect `envs show --name <env> --json` and the launch/`agents show` `repos` field.

## Configuration

Optional defaults live in `~/.cursor-use/config.json`. The file stores model, wait/stream, and Tailscale `vm` discovery preferences only. It does not store the API key, environment, repository, request ID, or state directory.

Command-line flags override the config file. Switching `--model` does not keep the previous model's parameters. Schema and errors are in the [CLI contract](docs/protocols/cli.md#用户级配置).

Local receipts and `vm_pins` default to `~/.local/state/cursor-use/state.sqlite`. Set `CURSOR_USE_STATE_DIR` to change the directory.

## Agent skill

`cursor-use` embeds [skills/cursor-use/SKILL.md](skills/cursor-use/SKILL.md) directly inside the built CLI and standalone compiled binaries so agents always read instructions matching the exact installed CLI version:

```sh
cursor-use skill
cursor-use skill --path
cursor-use skill --install --dest ~/.agents/skills --json
```

`--install` refuses to overwrite an unmanaged directory or external skill-manager symlink unless `--force` is passed.

## Safety

- Do not paste `CURSOR_API_KEY` into chat, commits, or prompt files.
- The CLI does not read Cursor desktop login state.
- Artifact downloads do not forward the API key and do not overwrite existing files.
- Cancel is an explicit command. A local timeout leaves the cloud run running.

## Limits

- No native Projects management
- No `envVars` beta
- No desktop CDP, `cursor-agent`, or terminal-to-desktop control
- No automatic merge
- Provider git metadata is an Agent-level snapshot, not proof of a specific run's commits

## Documentation

- [CLI contract](docs/protocols/cli.md)
- [Request recovery](docs/runbook/request-recovery.md)
- [Documentation map](docs/README.md)
- [GitHub Action (`actions/burst`)](actions/burst/README.md)
- [Wire-Twin verification harness](.agents/skills/verify-cursor-use/SKILL.md)
- [Formal rotation verification harness](.agents/skills/verify-rotation-formal/SKILL.md)
- [Changelog](CHANGELOG.md) | [中文变更记录](CHANGELOG.zh-CN.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [License](LICENSE)

## License

MIT. Cursor accounts, cloud execution, and third-party repositories have their own terms.
