---
name: verify-rotation-formal
description: Exhaustively model-check the cross-slot generation rotation statechart, PostgreSQL 15 dedicated-UID kill(-1) self-fencing, four-boundary cold adoption, reentrant archive, and dual-lane quota conservation in TLA+ with 6/6 destructive mutation kills.
---

# verify-rotation-formal

Verify the formal safety and temporal liveness guarantees of make-before-break Cloud VM rotation, dual-lane host quota conservation (`standard` orthogonal to `storage` with `LEASE_ID` self-exclusion), remote `.lock.guard` concurrency, and phase-staggered dual-leg PostgreSQL 15 failover before shipping control-plane or harness changes.

## Models & Statechart Scope

The formal specification under `.agents/skills/verify-rotation-formal/models/` splits into two exhaustive TLA+ statecharts checked via `tlc2.TLC -coverage 1` breadth-first exploration (`-dump dot` statechart export inside ephemeral scratch directories), requiring `0` zero-coverage actions and `0` zero-coverage sub-expressions across both baseline models:

1. **`StorageCutoverFencing.tla` (`StorageCutoverFencing.cfg`)** — Phase-staggered dual-leg PostgreSQL 15 cutover, bounded semi-synchronous degradation, dedicated `postgres` UID `kill(-1, SIGKILL)` self-fencing, and clean-signal `mv -T` cold bootstrap:
   - **`NoSplitBrainAndZeroCommittedLoss`**:
     - Planned step-down clears `synchronous_standby_names` via standalone autocommit and reloads `default_transaction_read_only = on` (modeling both async replication reconnect lag and pre-existing `BEGIN READ WRITE` `setsid()` commits finishing before drain), then executes `SET LOCAL transaction_read_only = off; SET LOCAL synchronous_commit = local; ALTER ROLE app_rw NOLOGIN` and drains all `client backend` sessions before sampling `finalLsn`; promotion strictly blocks until `ShadowCatchupToFinalLsn` advances `Shadow.appliedLsn >= OldPrimary.finalLsn` and increments `epoch`.
     - Bounded semi-sync degrades to async via standalone single-statement clear of `synchronous_standby_names` after standby disconnect exceeds `T_sync_degrade`.
     - Unplanned failover is forbidden while keyless and requires both `archiveAgent` confirmation and crossing `T_fence + clock_skew` past the local `CLOCK_BOOTTIME` watchdog switching `ruid/euid/suid` to the dedicated `postgres` UID to execute `kill(-1, SIGKILL)` across all `postgres` processes (including `setsid()`-detached active write backends), guaranteeing `CommittedDataLoss = 0` and `SplitBrainWrite = 0`.
   - **`TwoPhaseCutoverSafety` & `TwoPhaseCutoverAndBootstrapWritable`**:
     - Keyless forward promotion from `CUTOVER_INTENT` when the shadow leg is healthy.
     - Deadlock-free rollback when the shadow leg dies before promotion: standalone clear of `synchronous_standby_names` plus reset of `default_transaction_read_only` and reload, followed by `SET LOCAL transaction_read_only = off; SET LOCAL synchronous_commit = local; ALTER ROLE app_rw LOGIN` (preventing both `SyncRepWaitForLSN` hangs and read-only transaction aborts).
     - Tier-3 cold bootstrap scrubs `{standby,recovery}.signal` and residual `postgresql.auto.conf` replication/read-only settings prior to atomic `mv -T`, satisfying `Always (~WritablePrimaryExists => <>WritablePrimaryExists)` and `<>WritablePrimaryExists`.

2. **`PoolRotationQuota.tla` (`PoolRotationQuota.cfg`)** — Four-boundary crash adoption, pre-key reentrant archive, dual-lane quota conservation, and `.lock.guard` concurrency:
   - **`NoLeaseIdTombstoneAndReentrantArchive`**:
     - Four-boundary cold-pull crash recovery with `registeredAttempts` tombstone tracking: `404` (`dispatching/unknown`) records the consumed `attempt`, cleans reservations, and increments `attempt + 1`; premature non-lock-holding terminal runs archive first and tombstones `attempt` before advancing `attempt + 1`; active lock-holding runs adopt via `waitForVmReady`; deterministic `sys-rot:*` leases write remote `.lock` before inserting `pool_leases` (transitioning to `ARCHIVE_PENDING` and retrying on `attempt + 1` after archive rather than entering unlocked `HOT_IDLE` on remote lock failure).
     - `poolRelease --archive` synchronously prechecks API key availability before deleting remote `.lock`, `reapInline` exempts `ARCHIVING` slots from `ttl-expired`, passive discovery protects all one-way draining states (`ARCHIVING | ARCHIVE_PENDING | EVICTING`) from resurrecting to `HOT_IDLE`, and interrupted teardown re-enters idempotently until `ARCHIVED` (`OrphanVms = 0`, zero fake-green `archivedCount = 0`).
   - **`NoCrossGroupCausalDeadlock` & `DualLaneQuotaConservation` & `BothGroupsEventuallyRotate`**:
     - Dynamically models multi-caller lock ownership (`outerFlockOwner -> innerSqliteOwner -> immediate release`) so zero lock is held across `SPAWNING_NEXT`, `WARMING_UP`, `CUTOVER_INTENT`, or `DRAINING_OLD`.
     - Orthogonal `standard` and `storage` lane accounting at a single deduction point with `LEASE_ID` self-exclusion (`standard <= 18 - B_other, storage <= 3` for regular pools; `standard <= 5, storage <= 3` for isolated verification leases; Fail-Closed `0` active VMs once `LEASE_ID` expires; online warm claims `Delta = 0`; `FROZEN` wake `Delta = +1` blocked at cap and unblocked once `B_other` releases).
     - Proves `ActiveCloudVms <= 21` and deadlock-free dual-group `<>Rotated` under worst-case `evictableIdle = 0` with concurrent `B_verify = 8`.
   - **`NoActiveLeaseOrExpiresRollback`**:
     - Multi-step remote `$HOME/.cursor-use/.lock.guard` contention (`DetectStaleGuardTimeout -> BreakStaleGuardClearDir -> AcquireGuardMkdirWin / AcquireGuardMkdirFail -> ExitTrapAfterFailedMkdir` strictly gated by `_CU_GUARD_HELD` so `mkdir rc != 0` losers never `rmdir` the winner's live guard), dual-branch `renew` (`LEASED` refreshes `.lock + .expires`; unleased `Sprint Anchor` extends only `.expires`), and post-cleanup `release` re-acquiring `.lock.guard` to re-verify absence of `.lock` before monotonically updating `.expires`, plus `slotState = ARCHIVED => cloudArchived = TRUE`.

## Prerequisites

The runner automatically locates a working `java` runtime (`JAVA_BIN`, `JAVA_HOME/bin/java`, `PATH`, `~/.local/bin/java`, or standard OpenJDK paths), catching `EACCES`, `EISDIR`, and `ENOENT` probe errors so unexecutable or directory entries fall through cleanly to subsequent candidates. When `TLA2TOOLS_JAR` is unset, auto-discovery inspects the active XDG user cache (`$XDG_CACHE_HOME/tla2tools/tla2tools-v1.8.0.jar` when `XDG_CACHE_HOME` is set, otherwise `~/.cache/tla2tools/tla2tools-v1.8.0.jar`) and `/usr/local/share/tla2tools/tla2tools-v1.8.0.jar` (plus legacy unversioned `tla2tools.jar` entries in those roots) and verifies the pinned `v1.8.0` SHA-256 digest (`31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c`) on every cache hit; any missing, corrupted, or version-drifted cache entry is rejected and self-healed by downloading the pinned official release (`v1.8.0`) over HTTPS into a UUID-uniquified sibling staging file, verifying SHA-256 both before and after atomic `rename` into `<cache>/tla2tools/tla2tools-v1.8.0.jar`, and failing closed on network or checksum mismatch. Setting `TLA2TOOLS_JAR` explicitly acts as an intentional caller-managed JAR override (for offline environments or custom TLC builds) that bypasses the `v1.8.0` SHA-256 pin and auto-download while still failing closed if the file is missing, non-regular, or not a readable JAR archive. All TLC `-metadir` scratch directories and Graphviz `.dot` statecharts are materialized strictly under `/tmp/verify-rotation-formal-<pid>-*` and cleaned up on exit so the Git worktree stays clean.

## Drive

Run baseline exhaustive model checking plus statechart `.dot` verification:

```sh
bun .agents/skills/verify-rotation-formal/scripts/run-formal-verify.ts
```

Run baseline verification plus the mandatory 6/6 destructive mutation kill suite (and optionally persist JSON + Graphviz `.dot` proof outside the repository):

```sh
bun .agents/skills/verify-rotation-formal/scripts/run-formal-verify.ts \
  --selftest-mutations \
  --evidence-dir /tmp/rotation-formal-proof
```

Run the unified 4-in-1 automated gate (TLA+ baseline + 6/6 mutation kills, `Effect TestClock` `0ms` multi-generation fault injection, `< 3s` `local-real` `127.0.0.1` `SO_LINGER(1, 0)` `RST` loopback bridge cutover, and `twin-01` negative/positive purity verification):

```sh
bun test test/verify-rotation-formal.test.ts
```

## Destructive Mutation Matrix (`6/6` Required Kills)

| ID | Injected Fault Constant | Expected TLC Violation |
| --- | --- | --- |
| `M1` | `MutMergeLanesDoubleDeduct = TRUE` | `BothGroupsEventuallyRotate` (`DualLaneQuotaConservation`) |
| `M2` | `MutWatchdogMissSetsid = TRUE` | `NoSplitBrainAndZeroCommittedLoss` |
| `M3` | `MutRollbackSkipClearOrSetLocal = TRUE` | `TwoPhaseCutoverSafety` (`TwoPhaseCutoverAndBootstrapWritable`) |
| `M4` | `MutReapArchivingTtlExpired = TRUE` | `NoLeaseIdTombstoneAndReentrantArchive` |
| `M5` | `MutPassiveResurrectDraining = TRUE` | `NoLeaseIdTombstoneAndReentrantArchive` |
| `M6` | `MutReleaseExpiresOutsideGuard = TRUE` | `NoActiveLeaseOrExpiresRollback` |
