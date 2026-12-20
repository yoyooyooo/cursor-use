# Recovery, Follow-Ups, Dirty Worktrees & Troubleshooting

Use this reference for recovering ambiguous launches, handling busy agents, verifying completion, and protecting uncommitted VM state.

## Idempotent Receipts & Ambiguous Launches

- Every paid `agents launch`, `run`, `agents follow-up`, and `agents steer` writes a local receipt before submitting the cloud request.
- `cursor-use receipts list --state submitted` inspects local receipts.
- `cursor-use receipts show --request-id <req-id>` shows the full receipt record.
- `cursor-use agents reconcile --request-id <req-id>` reconciles ambiguous outcomes after a network drop or timeout.
- `cursor-use receipts bind-run --request-id <req-id> --run-id <run-id> --confirm` binds an orphaned run ID to an existing receipt.

## Busy Agents & Follow-Ups

- Cloud Agents are never queued while busy.
- Prefer `cursor-use agents follow-up --agent-id <bc-...> --prompt '...' --wait --timeout 10m`.
- If a call returns `409 agent_busy`, follow `wait-then-new-request-id`: wait for the active run to reach a terminal state, then issue a follow-up with a fresh `--request-id`.
- Use `cursor-use agents steer --agent-id <bc-...> --prompt '...'` to steer an active turn in-flight.

## Completion Verification

- `FINISHED` is not task acceptance.
- Always run `cursor-use agents result --agent-id <bc-...>` and check `emptyResult`: when `emptyResult` is `true`, result text is missing and must be investigated before archiving.
- Wait with `cursor-use runs wait --agent-id <bc-...> --run-id <run-id> --timeout 15m` or stream SSE events with `cursor-use runs stream`.
- Use `cursor-use agents archive --agent-id <bc-...>` only after results and artifacts are verified.

## Dirty Worktree Protection & Teardown

- `vm down`, `vm cluster down`, and `pool release --archive` refuse teardown if dirty or unpushed git worktrees are detected unless `--allow-dirty` is passed.
- Preserve local copies before teardown with `--save-bundle ./bundles` (git bundle + uncommitted tarball) or `--save-patch ./patches` (git diff + uncommitted tarball).
- Always keep `WAITING_FOR_BACKGROUND_WORK` runs foreground-held on Cloud VMs; backgrounding the lease-holder command terminates the run and freezes the VM.

## Flight Recorder

- `cursor-use trace <selector> [--limit N] [--event-type <type>]` matches `agent_id`, `vm_name`, `job_id`, `delegation_id`, `request_id`, `slot_id`, or `lease_id` and prints events oldest-first.
- Secrets shaped like API keys, delegation tokens, and bearer headers are stored as `[REDACTED]`. Rows older than 30 days are pruned on write.
- `pool renew`, `pool heartbeat`, and `pool complete` forward over `--host ssh://...` the same way as other control-plane commands.

## Human Durations & Normalized Flags

- All duration flags accept human durations (`30m`, `15m`, `2h`, `23h30m`, `45s`, `3d`) or integer seconds (`1800`).
- Normalized aliases: `--out` (output path), `--cmd` (command string), `--compact` (single-line JSON, default).
