# Delegated master life support

A Linux master VM holds a pool delegation with no `CURSOR_API_KEY`, a 4-line `pool-delegation.env`, a reverse bridge, and a foreground lease. `vm reconcile` rolls the Cloud run near the rollover threshold without killing an unrelated detached PID, and it rewrites the bridge endpoint out of band when the bridge dies.

## Sub-features

- Inject `unset CURSOR_API_KEY` plus token, endpoint, and env-file path (four lines, mode `0600`).
- Heartbeat stamps `/tmp/cursor-use-lease.expires` only when `rollover-in-progress` is absent at the `mv`.
- Compressed rollover (`--rollover-after 90s`, `--delegate-hard-ttl 90s`) keeps detached `PID_0` and its in-memory token alive across `run_1` to `run_2`.
- `kill -9` of the reverse bridge is healed by the hub reconcile timer within 75s. The client does not call `vm reconcile`.
- `SIGTERM` of `PID_0`, watched via `workload.pid`, lets the hub timer cascade-reap the pin, the bridge, and child leases.

## How to get to it (user POV)

1. `cursor-use vm up --env <env> --name <vm> --ttl 30m --delegate-pool 1 --rollover-after 90s --delegate-hard-ttl 90s --max-hours 2`
2. Optional caller key: add `--caller-key-label <label> --caller-key-ttl 90s --caller-key-helper <path>`. The key file exists before the first reconcile tick.
3. Detach a shell that holds a random token in memory, writes `workload.pid`, and exits 0 on `SIGTERM`.
4. Lease one child from inside the master, then watch `cursor-use trace <agent-id>` until `rollover_done`.
5. The hub timer `cursor-use-hub-reconcile.timer` performs rollover, bridge heal, and cascade reap. The client does not call `vm reconcile`.

## Driving it with cursor-use

Offline: `twin-10-out-of-band-4line-rollover-and-bridge-heal` builds the inject and heal scripts, executes the heal, and runs the heartbeat twice against sandbox lease files (never the real `/tmp/cursor-use-lease.expires`). The race tick must leave expiry `100`. The open tick must advance it. A dead bridge metadata record must not look healthy. Trace rows for `rollover_start`, `bridge_heal`, and `rollover_done` must not contain the raw token.

Live: `run-live-e2e.ts` cases `E2E-A`, `E2E-B`, and `E2E-D` perform the same steps on a real VM and wait for the hub timer. `E2E-A` checks the caller key at launch and again after rollover when a helper is passed. The probe URL comes from `--caller-key-probe-url` or the VM proxy env, and uses the VM loopback HTTP proxy when it is listening.

## Gotchas

The offline twin does the steps a real target will not: it rewrites `/tmp/cursor-use-lease.*` to sandbox paths, stubs `cursor-use` on `PATH`, and never starts Firecracker, Tailscale, or a paid follow-up. The 4-line env file and the `mv` guard are the real scripts. A full rollover follow-up is not.

Live rollover is compressed to 90 seconds. That is not 5% of a 30-hour canary (90 minutes of wall clock), and it is not the 23.5 hour jitter window. `PID_0` survival is checked for the detached shell this case starts. Bridge heal and cascade reap are measured from the hub timer, whose period is 30 seconds. `E2E-D` unpins the master, so its post-reap caller-key `401` probe can trigger a fresh `vmUp` re-lease (240s budget with bounded retry). The script runs the zero-key probe before `E2E-D` teardown and still reports cases in A-E order.
