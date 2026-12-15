# Changelog

[English](./CHANGELOG.md) | [中文](./CHANGELOG.zh-CN.md)

This file records notable public changes. Unreleased work stays under `Unreleased`. Versions follow Semantic Versioning.

## Unreleased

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
- Add OMP-compatible `version: 2` `modelRoles` in `~/.cursor-use/config.json` with `@role` pointers, ordered fallback arrays, `defaultThinkingLevel`, and `:<level>[:fast|slow]` automatic variant matching.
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
