# Remote hub and trace forensics

Control-plane commands can run on a hub that holds `CURSOR_API_KEY` via `--host ssh://[user@]host[:port]`, `CURSOR_USE_HOST`, or `config.json` `host`. `--local` stops forwarding. `cursor-use trace <selector>` reads the redacted `lifecycle_events` ledger. Data-plane descriptors must not carry API keys.

## Sub-features

- `--host` forwards `job submit --push` and `job pull --out`, then deletes the relay directory.
- `--local` overrides a configured hub for one invocation.
- Trace matches agent, VM, job, delegation, request, slot, or lease id and returns oldest-first.
- `crsr_`, `cupd_`, `mk_ephem_`, `key_`, and bearer values are stored as `[REDACTED]`. Rows older than 30 days are pruned on write.
- A descriptor with a key-shaped field is rejected with `DESCRIPTOR_SECRET_LEAK`.
- Inside a delegated VM, `CURSOR_API_KEY` is unset, nested `--delegate-pool` returns `POOL_DELEGATION_FORBIDDEN` (`depth=1`), and that rejected call does not change `chargedCents`.

## How to get to it (user POV)

```sh
cursor-use --host ssh://user@hub.example vm up --env <env> --name <vm> --ttl 30m
cursor-use --host ssh://user@hub.example trace <agent-id>
cursor-use --local doctor
```

On the VM:

```sh
cursor-use --local pool acquire --env <env> --min 1 --delegate-pool 1
cursor-use usage --agent-id <agent-id>
```

## Driving it with cursor-use

Offline: `twin-06-remote-host-ssh-control-and-data-plane` uses an executable fake SSH. `twin-11-trace-flight-recorder-and-zero-key-scrub` writes a 31-day-old row plus fresh rows that contain token-shaped text, then calls `assertZeroKeyDescriptor` on a clean descriptor and a `crsr_`-shaped host.

Live: `run-live-e2e.ts` forwards every control-plane command with `--host` when a hub was passed or configured. It never embeds a hostname. `E2E-A` walks the returned chronological `trace` for `bridge_spawn`, then `lease_acquire`, `rollover_start`, `rollover_done`, and `lease_renew`. It does not require raw `eventId` monotonicity: a cold-boot `pool acquire` stamps `lease_acquire` with the request start time, so that row can sort before a rollover whose `eventId` is lower. `E2E-E` asserts `KEY=ABSENT`, `POOL_DELEGATION_FORBIDDEN`, `depth=1`, and `chargedCents` unchanged across the nested attempt. Its disk walk skips hermetic `*.test.*` and `*.spec.*` fixtures, matching that suffix on the raw path before directory markers append a trailing slash. It still scans `env.fleet.sh`, `*.env`, `~/.config`, `/tmp`, `/dev/shm`, and `/etc/environment`. `vm exec` on an already-awake VM must report `tokensBurned` of 0 when that field is present.

## Gotchas

Twin-06's SSH is a local wrapper. It does not open a real TCP session, and it does not prove host-key checking. Twin-11 does not call the Cloud usage API, so `chargedCents === 0` is a live assertion only.

The live script's default hub is `--hub-host`, then `CURSOR_USE_HOST`, then `config.json` `host`. An empty result means local execution. `doctor` must succeed before a live drive. Usage is a read. The nested acquire is expected to fail locally and must not be retried with a new request id.

Offline twins finish in the 20 second suite. They do not occupy 5% of a 30-hour canary, and they do not forward through the operator's real hub. A live trace that includes a paid rollover follow-up can show a non-zero `chargedCents` for that follow-up. `E2E-E` compares usage immediately before and after the rejected nested call only.
