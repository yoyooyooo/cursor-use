---
name: cursor-use
description: >-
  Dispatch, follow, steer, archive, or operate lease-locked warm Cursor Cloud
  Agents and VMs with the cursor-use CLI. Triggers: cursor-use vm (up, list,
  exec, push, pull, ssh, down), one-shot batch cloud run, Cloud Agent launch,
  follow-up, in-flight steer, agent/run streaming, uncertain-submit reconcile,
  environment rebuild, artifact download, or cost/usage stats.
---

# cursor-use

Operate Cloud Agents through `cursor-use` only. Business commands return JSON (`--json` is optional). Help and version stay text.

## Before a remote call

1. Run `cursor-use capabilities --json`. Continue after reading `implemented`, `deferred`, and `outOfScope`.
2. Run `cursor-use doctor --json` before any remote command. Continue only when identity checks out. If it fails, ask the user to set `CURSOR_API_KEY` in the process that runs the CLI. Keep the key in the environment. Receipts, `stats` (local), and `--dry-run` do not need a key.
3. Call `models`, `repos`, and `envs show --name <env> --json` (or `envs list --json`) once if the task needs them. Call `repos` at most once per task.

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

For unattended Dagu steps, CI helpers, or ephemeral sandbox jobs that should launch, wait, pull artifacts, and soft-archive in one command:

```sh
cursor-use run \
  --env common \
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

## Warm Cloud VM mode (`cursor-use vm`)

Cursor Hosted Firecracker VMs freeze RAM + Disk strictly 15 minutes (`900s`) after a Run ends, and out-of-band SSH alone does not reset that timer. Use `cursor-use vm` when you want a lease-locked warm Cloud VM for multi-step compilation, testing, or file sync at **0 LLM tokens** over Tailscale SSH (with automatic control-plane/S3 fallback if Tailscale is absent):

```sh
cursor-use vm up --env common --ttl 1800 --request-id <req-id> --json
cursor-use vm list --json
cursor-use vm push ./local-dir /tmp/remote-dir --json
cursor-use vm exec --cwd /tmp/remote-dir -- bun test
cursor-use vm pull /tmp/remote-dir/report.json ./report.json --json
cursor-use vm up --ttl 3600 --json
cursor-use vm ssh --print --json
cursor-use vm down --pull-artifacts ./out --archive --json
```

- Configure `"vm": { "tailscaleTag": "tag:cursor-cloud", "defaultTtlSeconds": 1800, "sshUser": "ubuntu" }` in `~/.cursor-use/config.json` to enable stateless cross-machine discovery: when exactly 1 tagged VM is online, `vm exec`, `vm push`, `vm pull`, `vm ssh`, `vm up` (hot-extend), and `vm down` auto-select it without `--agent-id` or `--request-id` (and fail closed with `AMBIGUOUS_VM` when `>= 2` VMs are online).
- `vm up` defaults to `@flash` when `modelRoles.flash` is configured, extends `/tmp/cursor-use-lease.expires` over SSH in ~0.2s at 0 tokens when already leased, and automatically unarchives + sends 1 `follow-up` to thaw/re-lock an idle or frozen VM.
- `vm exec` runs a companion sliding-lease fiber renewing `.expires` (`max(current, now + 600)`) every 120s while your command runs, preventing mid-build freezes without leaking 24h zombie VMs.
- `vm down` removes `/tmp/cursor-use-lease.expires` over SSH so the hold Run finishes cleanly within 5s, records token/cost telemetry, optionally pulls `/opt/cursor/artifacts/*`, and archives when `--archive` is passed.

## Granular launch & modelRoles

Confirm the user authorized a paid cloud run. The prompt must include goal, scope, limits, and acceptance. The cloud cannot see uncommitted local files or this chat.

```sh
cursor-use agents launch --env <env-name> --model @worker --prompt-file <task-file> --request-id <request-id> --json
```

- `~/.cursor-use/config.json` (version 2) supports OMP-style `modelRoles` (`@worker`, `@planner`, `@reviewer`, `@flash`, `@default`, etc.), ordered fallback arrays, and `:<level>[:fast|slow]` modifiers (`none|minimal|low|medium|high|xhigh|max`) automatically matched against `GET /v1/models` variants.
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
cursor-use envs show --name common --json
cursor-use envs rebuild --name common --wait --json
cursor-use artifacts download --agent-id <bc-id> --path <artifact-path> --output <new-file> --json
cursor-use stats --days 30 --remote --json
```

- `FINISHED` means this run ended. `emptyResult: true` means result text is missing; do not treat `ok:true` + `FINISHED` as accepted work.
- `stats` summarizes recorded receipt token/cost telemetry (`rawCostCents`, `chargedCents`, `overageDetected`) and optional `--remote` account sampling.

## Stream & uncertain outcome

- `runs stream` and cross-run `agents stream` write JSONL (`type=event`), ending with `{ok:true,data:...}`. Handle `assistant` / `tool_call` or `interaction_update`, not both. Resume across processes with `--after-event` (or `--cursor`).
- On `OUTCOME_UNKNOWN`, `RECEIPT_UPDATE_FAILED`, or a killed process: keep the original request ID and run `cursor-use agents reconcile --request-id <request-id> --json` (never POSTs again). For unknown follow-up/steer, inspect `runs list` against `baselineRunId` and use `receipts bind-run --request-id <id> --run-id <id> --confirm` only after verification.
