# Pool renew and preemption

`cursor-use pool renew` extends a child lease with zero LLM tokens and sets `rolloverRecommended` once run age reaches 22 hours (`79200` seconds, overridable with `--recommend-rollover-after`). An unrenewed lease is reaped. A high-priority acquire marks the oldest `eco` lease `preempted` when it would exceed `--max-active-vms`.

## Sub-features

- Renew before the 90 second TTL and still be active at a virtual 130 second mark.
- `rolloverRecommended: true` at run age `>= 79200`, `false` below it.
- Remote expiry stamp via the lease stamp script.
- `eco` lease moves to `DRAINING` (`preemptedLeaseCount >= 1`) under high-priority pressure.
- `lease_renew` is appended to the flight recorder.

## How to get to it (user POV)

On a delegated master (token already in the environment):

```sh
cursor-use --local pool acquire --env <env> --min 1 --priority eco --ttl 90s
cursor-use --local pool renew --slot-id <slot> --ttl 180s
cursor-use pool status --owner-id <owner> --no-sync
```

From the hub, when a higher-priority caller needs capacity:

```sh
cursor-use pool acquire --env <env> --min 1 --max 2 --priority high --max-active-vms <current-active-plus-1>
```

## Driving it with cursor-use

Offline: `twin-09-pool-renew-and-22h-rollover-hint` claims four warm slots in a private SQLite directory, renews the aged and fresh leases at `nowMs + 60s`, reaps at `nowMs + 130s`, and claims high priority with `maxActiveVms` equal to the surviving active count. No wall clock sleep.

Live: `E2E-A` renews one child after the hub timer rolls the master and checks `hardExpiresAt`. `E2E-C` acquires `--priority eco --ttl 90s`, renews before 90 seconds, checks the lease is still active and not preempted after 95 seconds, then issues the high-priority acquire. `preempted` is true for that eco lease.

## Gotchas

Twin-09's clock is `nowMs`. A real target will not get a pre-seeded warm slot or a fake SSH stamp. If the live pool has no warm VM, `pool acquire` cold-launches and spends quota. That cost is not simulated offline.

`E2E-C` reads global `activeLeaseCount` and stops before any acquire when an eco lease belongs to another owner. `E2E-C` runs after `E2E-D` reclaims the delegated session, sets `--max-active-vms` to `activeLeaseCount + 1` with `--min 1 --max <ownedEco + 1>`, so `active + needed > maxActiveVms` marks this run's eco lease(s) `preempted` while `active < maxActiveVms` grants 1 warm slot immediately without exhausting capacity. `finally` calls `pool release` for every eco slot and high slot this case leased, then checks both owners have `activeLeaseCount` 0.

The 22 hour hint is not exercised by the 90 second live rollover. Proving it on a real VM would take more than 22 hours, which is far more than 5% of a 30-hour canary. Twin-09 is the proof of the hint. The live case only proves a 90 second TTL survives a renew across 130 seconds of wall clock.
