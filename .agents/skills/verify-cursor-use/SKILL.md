---
name: verify-cursor-use
description: Drive cursor-use 0.9.4 the way an operator does. Offline, run 11 Wire-Twins against local HTTP, git, SQLite, and fake SSH. Live, run five physical E2Es against a configured hub with no hardcoded hostname.
---

# verify-cursor-use

Prove cursor-use life-support, pool renew, trace redaction, zero-data-loss, and 3-OS job behavior. The offline suite makes zero paid Cloud API calls. The live suite does not, and it is not part of `bun run package:check`.

## Launch

From the repository root, with a clean checkout:

```sh
bun install --frozen-lockfile
bun run build
bun dist/main.js --version
```

Ready means stdout is exactly `0.9.4` and the exit code is 0. This CLI has no server to keep up. Build once, then start each drive in its own process. A missing `node_modules` is a failed launch, not a skipped one.

## Doctor

Offline, before trusting a drive:

```sh
bun dist/main.js --version
test -f .agents/skills/verify-cursor-use/scripts/run-wire-twins.ts
test -f .agents/skills/verify-cursor-use/scripts/run-live-e2e.ts
```

Worth driving offline when the version is `0.9.4` and both helpers exist. `doctor` below is not required for the Wire-Twins.

Live, when `CURSOR_API_KEY` is set on this machine or a hub is configured (`--hub-host`, `CURSOR_USE_HOST`, or `~/.cursor-use/config.json` `host`):

```sh
bun dist/main.js doctor
bun dist/main.js --host "$CURSOR_USE_HOST" doctor
```

`doctor` is read-only (`whoami` plus the built version). It does not launch a VM. If it fails, do not start `run-live-e2e.ts`.

## Drive

Offline, all 11 twins, in order:

```sh
bun .agents/skills/verify-cursor-use/scripts/run-wire-twins.ts --evidence-dir <dir>
```

The same suite is what `bun test test/verify-skill.test.ts` runs. Exit non-zero if any twin fails. Wall clock must stay under 20 seconds.

Live, five physical cases against the operator hub. The script refuses to invent a hostname. `--env` defaults to `env-tts`. `--caller-key-helper` is optional. A probe URL, when you want the caller-key HTTP check, is `CURSOR_USE_CALLER_KEY_PROBE_URL` and is never baked into the script.

```sh
bun .agents/skills/verify-cursor-use/scripts/run-live-e2e.ts --evidence-dir <dir> \
  --hub-host ssh://user@hub.example --env env-tts --caller-key-helper /path/to/helper
```

Drive one mapped feature from the [feature map](features/README.md) rather than an unlisted internal setter. The map is the source of which command proves which behavior. Feature files name the twin and the live case that cover them.

Stable handles are CLI flags and JSON fields, not prompt coordinates: `--name`, `--delegate-pool`, `--rollover-after`, `pool renew`, `pool complete --pid`, `trace <selector>`, `vm exec --detach`, and error code `POOL_DELEGATION_FORBIDDEN`.

## Evidence

Write proof outside the sandbox the drive deletes.

| Drive | Files |
| --- | --- |
| Wire-Twins | `<dir>/wire-twin-report.json` and `<dir>/twins/<id>.json` |
| Live E2E | `<dir>/live-e2e-report.json` |

Each twin receipt has `id`, `ok`, `durationMs`, and `assertions`. The live report has the same shape for `E2E-A` through `E2E-E`. A passing receipt shows the action and the resulting state (lease epoch advanced, rollover flag blocked the `mv`, trace row redacted, `activeLeaseCount` recorded as `leasedCount`), not only a final exit code.

Offline twins are the stand-in. They do not spend 5% of a 30-hour canary (90 minutes of wall clock). They use a virtual `nowMs`, a local HTTP twin, and a fake SSH transport. Live E2E compresses master rollover to 90 seconds. Neither substitutes for a real 30-hour canary. See each feature's `Gotchas` for what the stand-in set up that a real target will not.

## Cleanup

Wire-Twin scratch (`$HOME`, SQLite state, fake `PATH`) is removed inside each twin. `--evidence-dir` is not.

Live cleanup runs only for the VM name, detached PID, and bridge PIDs this process created:

- `vm unpin --name <name>`
- `vm down --name <name> --allow-dirty`
- `SIGKILL` of the detached sleep PID it started
- `SIGKILL` of `bridgePid` and `sshPid` read from that delegation's bridge metadata file

It does not kill by process name, and it does not delete `--evidence-dir`. After a failed live attempt, run the same script only after `doctor` is healthy again; do not leave the named VM pinned.

## Helpers

Both helpers are executable and safe to import. They run only under `import.meta.main`.

```sh
bun .agents/skills/verify-cursor-use/scripts/run-wire-twins.ts --evidence-dir <dir>
bun .agents/skills/verify-cursor-use/scripts/run-live-e2e.ts --evidence-dir <dir> [--hub-host ssh://user@host] [--env env-tts] [--caller-key-helper <path>]
```

`run-wire-twins.ts` prints the JSON report and exits non-zero when `ok` is false. `run-live-e2e.ts` always writes `live-e2e-report.json` before teardown, including when a case fails. Keep the map honest with `/maintain-verification-skill` as the product changes.
