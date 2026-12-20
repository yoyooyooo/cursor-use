---
name: verify-cursor-use
description: Repo-local Pstack Wire-Twin verification harness for cursor-use. Executes 8 offline end-to-end falsifiable scenarios against local HTTP, S3 presigned URL, SQLite, git, and fake-SSH twins with zero paid API calls and writes machine-verifiable JSON evidence.
---

# verify-cursor-use

Run the offline Wire-Twin verification suite to prove zero-data-loss, open-source purity, 3-OS Windows fast-fail, SSH control/data-plane forwarding, delegated pool isolation, and quota circuit-breakers before releasing `cursor-use`.

## Run

```sh
bun .agents/skills/verify-cursor-use/scripts/run-wire-twins.ts --evidence-dir <dir>
```

Or through the Bun test suite:

```sh
bun test test/verify-skill.test.ts
```

## Falsifiable Verification Contract

- Runs strictly offline (`0` real paid Cursor Cloud API calls) in isolated temporary `$HOME` and `$CURSOR_USE_STATE_DIR` directories.
- Uses a real local `Bun.serve({ port: 0 })` HTTP Wire-Twin server (mocking Cursor Cloud API `v0`/`v1` and S3 presigned URL endpoints), real `git`, real SQLite (`bun:sqlite`), and a real executable fake-SSH wrapper.
- Completes all 8 twins in under `15s` wall time and exits non-zero if any assertion fails.
- Writes machine-verifiable JSON evidence to `<evidence-dir>/wire-twin-report.json` plus per-twin receipts under `<evidence-dir>/twins/<id>.json`.

## Wire-Twin Matrix

| Twin ID | Falsifiable Proof |
| --- | --- |
| `twin-01-open-source-purity-and-skill-budget` | Scans `src/`, `skills/`, `README*`, `docs/`, `.agents/` for forbidden private-infra leaks, asserts `skills/cursor-use/SKILL.md <= 8000` bytes, and verifies `cursor-use skill --section vm-pool` and `--section all`. |
| `twin-02-job-persistent-staging-zero-data-loss` | Runs generated single-turn `job.ts` entrypoint with a `>1 MiB` artifact under simulated bundler fault (quotes/backslashes/tabs in stderr), proving `JOB_STAGE_DIR` uses `$HOME/.cursor-use-jobs/$JOB_ID/stage`, SHA-256 of source artifact survives intact, and `job_result.json` parses cleanly with `hasBundle: false` and `bundleError`. |
| `twin-03-dirty-worktree-gate-and-save-bundle` | Tests dirty worktree and remote-less `git init` repo with 1 unpushed commit; proves `runDirtyWorktreeGate` blocks with `VM_DIRTY_WORKTREE`, exports a clonable `.bundle` with `--save-bundle`, and verifies `git clone` commit SHA and uncommitted tar contents match 100%. |
| `twin-04-pool-pin-cluster-slot0-interlock` | Registers an active `vm pin` in `HOT_IDLE` window plus a `[cursor-use-cluster:...]` VM; proves `poolAcquire` never steals either VM and `vmClusterDown` with `excludeSelfAgentId` skips archiving Slot-0 (`skippedSelfAgentId`). |
| `twin-05-three-os-windows-and-get-retry` | Verifies Windows (`inboundSsh: false`) fast-fails `poolAcquire`, `vmSsh`, `vmExec`, `vmSync` (`push`), and `jobSubmit --push` with `UNSUPPORTED` + `nextCommand`, and verifies `makeCursorApi` retries transient `GET` `NETWORK_ERROR` twice while doing `0` retries on `POST`. |
| `twin-06-remote-host-ssh-control-and-data-plane` | Runs `cursor-use --host ssh://hub@remote ...` via an executable fake-SSH wrapper invoking `--local` in a separate `REMOTE_HOME`; proves `--local` override, `--prompt-file` stdin streaming, `job submit --push`, `job pull --out`, and `0` residual relay directories. |
| `twin-07-delegated-pool-sliding-renewal-and-cascade-reap` | Mints parent-bound `--delegate-pool 2`, verifies SQLite `pool_delegations` stores zero raw `cupd_` tokens, acquires 2 child VMs via `pool serve`, proves 3rd VM fails with `POOL_DELEGATION_QUOTA_EXCEEDED`, cross-tenant release fails with `POOL_DELEGATION_FORBIDDEN`, sliding renewal extends `expiresAtMs`, and parent release cascade-revokes token and returns both child VMs to warm pool. |
| `twin-08-quota-circuit-breaker-and-custom-pools` | Verifies `config.json` `quota.pools` classification and `QuotaStore` circuit-breaker blocking `followUp`, `steer`, and `jobResume` with `QUOTA_EXHAUSTED` when bars are tripped. |
