# Delegated master life support

A Linux master VM holds a pool delegation with no `CURSOR_API_KEY`, a 4-line `pool-delegation.env`, a reverse bridge, and a foreground lease. `vm reconcile` rolls the Cloud run near the rollover threshold without killing an unrelated detached PID, and it rewrites the bridge endpoint out of band when the bridge dies.

## Sub-features

- Inject `unset CURSOR_API_KEY` plus token, endpoint, and env-file path (four lines, mode `0600`).
- Heartbeat stamps `/tmp/cursor-use-lease.expires` only when `rollover-in-progress` is absent at the `mv`.
- Compressed rollover (`--rollover-after 90s`) keeps detached `PID_0` alive across `run_1` to `run_2`.
- `kill -9` of the reverse bridge is healed by `vm reconcile` in under 35 seconds.
- `PID_0` exit, watched via `workload.pid`, cascade-reaps child leases (`activeLeaseCount` recorded as `leasedCount === 0`).

## How to get to it (user POV)

1. `cursor-use vm up --env <env> --name <vm> --ttl 30m --delegate-pool 2 --rollover-after 90s --max-hours 2`
2. Optional caller key: add `--caller-key-label <label> --caller-key-ttl 1h --caller-key-helper <path>`.
3. `cursor-use vm exec --name <vm> --detach --cmd 'sleep 3600'` and note `remotePid`.
4. Write that PID to `$EPHEM/workload.pid` on the VM (`dirname` of `CURSOR_USE_POOL_ENV_FILE`).
5. After the run is at least 90 seconds old, `cursor-use vm reconcile --name <vm>`.
6. `cursor-use trace <agent-id>`.

## Driving it with cursor-use

Offline: `twin-10-out-of-band-4line-rollover-and-bridge-heal` builds the inject and heal scripts, executes the heal, and runs the heartbeat twice against sandbox lease files (never the real `/tmp/cursor-use-lease.expires`). The race tick must leave expiry `100`. The open tick must advance it. A dead bridge metadata record must not look healthy. Trace rows for `rollover_start`, `bridge_heal`, and `rollover_done` must not contain the raw token.

Live: `run-live-e2e.ts` cases `E2E-A`, `E2E-B`, and `E2E-D` perform the same steps on a real VM. `E2E-A` also renews a child lease and, when a helper is passed, checks a non-empty `*.key` file. HTTP status is checked only if `CURSOR_USE_CALLER_KEY_PROBE_URL` is set in the operator environment.

## Gotchas

The offline twin does the steps a real target will not: it rewrites `/tmp/cursor-use-lease.*` to sandbox paths, stubs `cursor-use` on `PATH`, and never starts Firecracker, Tailscale, or a paid follow-up. The 4-line env file and the `mv` guard are the real scripts. A full rollover follow-up is not.

Live rollover is compressed to 90 seconds. That is not 5% of a 30-hour canary (90 minutes of wall clock), and it is not the 23.5 hour jitter window. `PID_0` survival is checked only for a detached `sleep`, not for an arbitrary workload. Bridge heal is measured across `vm reconcile`, which is the healer; there is no separate always-on healer in this process. `E2E-D` unpins the master, so later SSH can fail. The script runs the zero-key probe before that teardown and still reports cases in A-E order.
