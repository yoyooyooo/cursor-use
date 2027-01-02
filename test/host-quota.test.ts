import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Option } from "effect";
import { resolveSubcommandPath, specAcceptsFlag } from "../src/host/cli.ts";
import { DEFAULT_POOL_MAX_ACTIVE_VMS, makePoolStore } from "../src/modules/pool/service.ts";
import {
  countActiveHostQuotaVms,
  evaluateHostQuotaAdmission,
  HOST_QUOTA_DEFAULT_STANDARD_CAP,
  parseHostQuotaLeases,
  readHostQuotaEnv,
  resolveEffectiveMaxActiveVms,
  withHostQuotaLock,
} from "../src/platform/host-quota.ts";

describe("AH-1968 dual-lane host quota single deduction point & SQLite WAL concurrency", () => {
  test("dual-lane host quota conservation enforces 10 + 3 + 8 = 21 production admission and cross-table agent_id deduplication", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-host-quota-prod-"));
    try {
      const nowMs = 1_800_000_000_000;
      const nowEpoch = Math.floor(nowMs / 1000);
      const lockPath = join(sandbox, "quota", "host-quota.lock");
      const leasesPath = join(sandbox, "quota", "host-quota-leases.json");
      withHostQuotaLock(
        {
          CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
          CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        },
        () => undefined,
      );
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: [
            {
              leaseId: "gate-verify-active",
              slots: 8,
              standardCap: 5,
              storageCap: 3,
              expiresAtMs: nowMs + 600_000,
            },
            {
              leaseId: "gate-verify-expired",
              slots: 6,
              standardCap: 4,
              storageCap: 2,
              expiresAtMs: nowMs - 1,
            },
          ],
        }),
      );

      const prodEnv = {
        CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
        CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        CURSOR_USE_HOST_QUOTA_LEASE_ID: "",
      };

      // 1. Verify 2-column stub `pool_reservations(request_id, vm_name)` compatibility
      const stubDb = new Database(":memory:");
      stubDb.exec(`
        CREATE TABLE pool_reservations (request_id TEXT PRIMARY KEY, vm_name TEXT NOT NULL);
        INSERT INTO pool_reservations (request_id, vm_name) VALUES ('req-stub-1', 'pool-linux-stub1');
      `);
      const stubCounts = countActiveHostQuotaVms(stubDb, nowMs);
      expect(stubCounts.activeStandard).toBe(1);
      expect(stubCounts.activeStorage).toBe(0);
      stubDb.close();

      // 2. Full production ledger with 10 deduplicated standard VMs + 2 storage VMs + B_other = 8
      const dbPath = join(sandbox, "state.sqlite");
      const store = makePoolStore(sandbox);
      Effect.runSync(store.listSlots({ nowMs }));

      const db = new Database(dbPath);
      try {
        db.exec(`
          CREATE TABLE IF NOT EXISTS jobs (job_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, state TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS vm_pins (agent_id TEXT PRIMARY KEY, status TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS receipts (request_id TEXT PRIMARY KEY, state TEXT NOT NULL, data TEXT NOT NULL);
        `);

        const insSlot = db.query(`
          INSERT INTO pool_slots (
            slot_id, agent_id, vm_name, env_name, platform, hibernate_semantics, state,
            host, ssh_user, ephemeral_root, repos_root, sync_driver, quota_lane, updated_at
          ) VALUES (?, ?, ?, 'env-linux', 'linux', 'ram_and_disk', ?, '100.64.1.1', 'ubuntu', '/dev/shm/slot', '/workspace', 'rsync', ?, '2027-01-01T00:00:00.000Z')
        `);

        // 7 active standard slots across LEASED, HOT_IDLE, IDLE_WARM, ARCHIVING, ARCHIVE_PENDING, EVICTING
        const stdStates = ["LEASED", "HOT_IDLE", "IDLE_WARM", "ARCHIVING", "ARCHIVE_PENDING", "EVICTING", "LEASED"] as const;
        for (let i = 0; i < 7; i += 1) {
          insSlot.run(`slot-std-${i}`, `bc-std0000${i}-1111-2222-3333-444444444444`, `pool-std-${i}`, stdStates[i]!, "standard");
        }
        // Sleeping $0 FROZEN and terminal ARCHIVED/DEAD slots must NOT count toward active quota
        insSlot.run("slot-frozen-1", "bc-frozen01-1111-2222-3333-444444444444", "pool-frozen-1", "FROZEN", "standard");
        insSlot.run("slot-frozen-stg", "bc-frozen02-1111-2222-3333-444444444444", "pool-frozen-stg", "FROZEN", "storage");
        insSlot.run("slot-arch-1", "bc-arch0001-1111-2222-3333-444444444444", "pool-arch-1", "ARCHIVED", "standard");

        // 2 active storage slots
        insSlot.run("slot-stg-0", "bc-stg00000-1111-2222-3333-444444444444", "pool-stg-0", "LEASED", "storage");
        insSlot.run("slot-stg-1", "bc-stg00001-1111-2222-3333-444444444444", "pool-stg-1", "HOT_IDLE", "storage");

        // Duplicate agent_id in jobs & vm_pins (bc-std00000...) must deduplicate, plus 1 distinct job + 1 distinct pin + 1 active cb-* receipt = 10 standard total
        db.query("INSERT INTO jobs (job_id, agent_id, state) VALUES (?, ?, ?)").run(
          "job-dup",
          "bc-std00000-1111-2222-3333-444444444444",
          "running",
        );
        db.query("INSERT INTO jobs (job_id, agent_id, state) VALUES (?, ?, ?)").run(
          "job-8",
          "bc-std00007-1111-2222-3333-444444444444",
          "running",
        );
        db.query("INSERT INTO jobs (job_id, agent_id, state) VALUES (?, ?, ?)").run(
          "job-done",
          "bc-jobdone1-1111-2222-3333-444444444444",
          "completed",
        );
        db.query("INSERT INTO vm_pins (agent_id, status) VALUES (?, ?)").run(
          "bc-std00001-1111-2222-3333-444444444444",
          "active",
        );
        db.query("INSERT INTO vm_pins (agent_id, status) VALUES (?, ?)").run(
          "bc-std00008-1111-2222-3333-444444444444",
          "active",
        );
        // 10th active standard VM: running cb-* receipt; terminal/archived cb-* receipts excluded
        db.query("INSERT INTO receipts (request_id, state, data) VALUES (?, 'submitted', ?)").run(
          "cb-live-session",
          JSON.stringify({
            agentId: "bc-std00009-1111-2222-3333-444444444444",
            vm: { vmName: "cb-worker-live", expiresAtEpoch: nowEpoch + 900 },
          }),
        );
        db.query("INSERT INTO receipts (request_id, state, data) VALUES (?, 'completed', ?)").run(
          "cb-finished-session",
          JSON.stringify({
            agentId: "bc-cbfin001-1111-2222-3333-444444444444",
            terminalStatus: "FINISHED",
            vm: { vmName: "cb-worker-done", expiresAtEpoch: nowEpoch + 900 },
          }),
        );

        const counts = countActiveHostQuotaVms(db, nowMs);
        expect(counts.activeStandard).toBe(10);
        expect(counts.activeStorage).toBe(2);
        expect(counts.activeTotal).toBe(12);

        // 3rd storage VM is ADMITTED (10 standard + 3 storage + 8 Gate-V = 21 <= 21, storage 3 <= 3)!
        const storageDecision = withHostQuotaLock(prodEnv, () =>
          evaluateHostQuotaAdmission(db, nowMs, {
            quotaLane: "storage",
            maxActiveVms: 18,
            envVars: prodEnv,
          }),
        );
        expect(storageDecision.mode).toBe("host-production");
        expect(storageDecision.otherReservedSlots).toBe(8);
        expect(storageDecision.effectiveLaneCap).toBe(3);
        expect(storageDecision.effectiveTotalCap).toBe(13);
        expect(storageDecision.admitted).toBe(true);
        expect(existsSync(lockPath)).toBe(true);

        // 11th standard VM is BLOCKED (effectiveStandardCap = min(18, 18 - 8) = 10)!
        const standardDecision = withHostQuotaLock(prodEnv, () =>
          evaluateHostQuotaAdmission(db, nowMs, {
            quotaLane: "standard",
            maxActiveVms: 18,
            envVars: prodEnv,
          }),
        );
        expect(standardDecision.effectiveLaneCap).toBe(10);
        expect(standardDecision.admitted).toBe(false);

        // Reserve the 3rd storage VM via PoolStore -> 4th storage VM is BLOCKED (10 + 3 + 8 = 21)
        const res3rdStorage = Effect.runSync(
          store.reserveColdLaunch({
            requestId: "req-stg-3rd",
            ownerId: "storage-rotator",
            envName: "env-linux",
            quotaLane: "storage",
            hostQuotaEnv: prodEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        expect(res3rdStorage.status).toBe("reserved");

        const res4thStorage = Effect.runSync(
          store.reserveColdLaunch({
            requestId: "req-stg-4th",
            ownerId: "storage-rotator",
            envName: "env-linux",
            quotaLane: "storage",
            hostQuotaEnv: prodEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        expect(res4thStorage.status).toBe("exhausted");

        const res11thStandard = Effect.runSync(
          store.reserveColdLaunch({
            requestId: "req-std-11th",
            ownerId: "standard-caller",
            envName: "env-linux",
            quotaLane: "standard",
            hostQuotaEnv: prodEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        expect(res11thStandard.status).toBe("exhausted");
      } finally {
        db.close();
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("CURSOR_USE_HOST_QUOTA_LEASE_ID self-excludes own pre-lease, enforces isolated 5+3=8 caps, fails closed on missing/expired/corrupt leases, and rejects symlink lockfile", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-host-quota-iso-"));
    try {
      const nowMs = 1_800_000_000_000;
      const lockPath = join(sandbox, "nested-dir", "quota.lock");
      const leasesPath = join(sandbox, "nested-dir", "leases.json");

      // Production mode (LEASE_ID == "") treats missing ENOENT leases file as empty (B_other = 0)
      const prodMissing = parseHostQuotaLeases(
        readHostQuotaEnv({
          CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
          CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        }),
        nowMs,
      );
      expect(prodMissing.otherReservedSlots).toBe(0);

      // Isolated mode (LEASE_ID != "") fails closed when LEASES is unset or ENOENT
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1" }),
          nowMs,
        ),
      ).toThrow(/fail-closed/);
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({
            CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
            CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1",
          }),
          nowMs,
        ),
      ).toThrow(/fail-closed/);

      // Empty and malformed JSON fail closed
      writeFileSync(leasesPath, "   ");
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({
            CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
            CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1",
          }),
          nowMs,
        ),
      ).toThrow(/fail-closed/);

      writeFileSync(leasesPath, "{not-valid-json");
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({
            CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
            CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1",
          }),
          nowMs,
        ),
      ).toThrow(/fail-closed/);

      // Expired pre-lease fails closed
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: {
            "verify-run-1": { slots: 8, standardCap: 5, storageCap: 3, expiresAtMs: nowMs },
          },
        }),
      );
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({
            CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
            CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1",
          }),
          nowMs,
        ),
      ).toThrow(/missing or expired/);

      // Valid isolated pre-lease self-excludes own 8 slots from otherReservedSlots and enforces 5 standard + 3 storage = 8
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: {
            "verify-run-1": { expiresAtMs: nowMs + 300_000 },
            "other-ci-shard": { slots: 2, standardCap: 2, storageCap: 0, expiresAtMs: nowMs + 300_000 },
          },
        }),
      );
      const isoEnv = {
        CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
        CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        CURSOR_USE_HOST_QUOTA_LEASE_ID: "verify-run-1",
      };
      const parsed = parseHostQuotaLeases(readHostQuotaEnv(isoEnv), nowMs);
      expect(parsed.myLease).toMatchObject({
        leaseId: "verify-run-1",
        slots: 8,
        standardCap: 5,
        storageCap: 3,
      });
      expect(parsed.otherReservedSlots).toBe(2);

      const isoStateDir = join(sandbox, "iso-state");
      const isoStore = makePoolStore(isoStateDir);
      for (let i = 0; i < 5; i += 1) {
        const r = Effect.runSync(
          isoStore.reserveColdLaunch({
            requestId: `iso-std-${i}`,
            ownerId: "harness",
            envName: "env-linux",
            quotaLane: "standard",
            hostQuotaEnv: isoEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        expect(r.status).toBe("reserved");
      }
      // 6th standard rejected in isolated harness
      expect(
        Effect.runSync(
          isoStore.reserveColdLaunch({
            requestId: "iso-std-overflow",
            ownerId: "harness",
            envName: "env-linux",
            quotaLane: "standard",
            hostQuotaEnv: isoEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        ).status,
      ).toBe("exhausted");

      // All 3 storage slots still admitted orthogonally (5 + 3 = 8)!
      for (let i = 0; i < 3; i += 1) {
        const r = Effect.runSync(
          isoStore.reserveColdLaunch({
            requestId: `iso-stg-${i}`,
            ownerId: "harness",
            envName: "env-linux",
            quotaLane: "storage",
            hostQuotaEnv: isoEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        expect(r.status).toBe("reserved");
      }
      expect(
        Effect.runSync(
          isoStore.reserveColdLaunch({
            requestId: "iso-stg-overflow",
            ownerId: "harness",
            envName: "env-linux",
            quotaLane: "storage",
            hostQuotaEnv: isoEnv,
            maxActiveVms: 18,
            nowMs,
          }),
        ).status,
      ).toBe("exhausted");

      // Symlink lockfile is refused fail-closed
      const symlinkLock = join(sandbox, "symlink.lock");
      symlinkSync(lockPath, symlinkLock);
      expect(() =>
        withHostQuotaLock({ CURSOR_USE_HOST_QUOTA_LOCK: symlinkLock }, () => "never"),
      ).toThrow(/symlink/);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("--max-active-vms is optional on CLI and defaults to 18 under host-quota env and 24 standalone", () => {
    expect(HOST_QUOTA_DEFAULT_STANDARD_CAP).toBe(18);
    expect(DEFAULT_POOL_MAX_ACTIVE_VMS).toBe(24);

    expect(resolveEffectiveMaxActiveVms(undefined, DEFAULT_POOL_MAX_ACTIVE_VMS, {})).toBe(24);
    expect(
      resolveEffectiveMaxActiveVms(undefined, DEFAULT_POOL_MAX_ACTIVE_VMS, {
        CURSOR_USE_HOST_QUOTA_LEASES: "/tmp/cu-leases.json",
      }),
    ).toBe(18);
    expect(
      resolveEffectiveMaxActiveVms(undefined, DEFAULT_POOL_MAX_ACTIVE_VMS, {
        CURSOR_USE_HOST_QUOTA_LOCK: "/tmp/cu-quota.lock",
      }),
    ).toBe(18);
    expect(
      resolveEffectiveMaxActiveVms(12, DEFAULT_POOL_MAX_ACTIVE_VMS, {
        CURSOR_USE_HOST_QUOTA_LEASES: "/tmp/cu-leases.json",
      }),
    ).toBe(12);

    const acquireSpec = Option.getOrThrow(resolveSubcommandPath(["pool", "acquire"]));
    expect(specAcceptsFlag(acquireSpec, "--max-active-vms")).toBe(true);
    expect(specAcceptsFlag(acquireSpec, "--quota-lane")).toBe(true);
    expect(specAcceptsFlag(acquireSpec, "--warm-only")).toBe(true);
    expect(specAcceptsFlag(acquireSpec, "--fresh-cold")).toBe(true);

    const releaseSpec = Option.getOrThrow(resolveSubcommandPath(["pool", "release"]));
    expect(specAcceptsFlag(releaseSpec, "--wait-artifacts-timeout")).toBe(true);
    expect(specAcceptsFlag(releaseSpec, "--wait-timeout")).toBe(true);
    expect(specAcceptsFlag(releaseSpec, "--require-finished-artifacts")).toBe(true);

    const reconcileSpec = Option.getOrThrow(resolveSubcommandPath(["pool", "reconcile"]));
    expect(specAcceptsFlag(reconcileSpec, "--keyless-only")).toBe(true);
    expect(specAcceptsFlag(reconcileSpec, "--rotate-after")).toBe(true);
  });

  test("claimWarmSlots decouples Stage-A warm pickup (Delta=0) from Stage-B frozen wake (Delta=+1), honors --warm-only and --fresh-cold, and keeps eco preemption lane-orthogonal", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-stage-ab-"));
    try {
      const nowMs = 1_800_000_000_000;
      const lockPath = join(sandbox, "host-quota.lock");
      const leasesPath = join(sandbox, "host-quota-leases.json");
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: [{ leaseId: "gate-v", slots: 8, standardCap: 5, storageCap: 3, expiresAtMs: nowMs + 600_000 }],
        }),
      );
      const prodEnv = {
        CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
        CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        CURSOR_USE_HOST_QUOTA_LEASE_ID: "",
      };

      const stateDir = join(sandbox, "state");
      const poolStore = makePoolStore(stateDir);

      // Seed 9 LEASED standard slots (eco priority) + 1 IDLE_WARM standard slot + 1 FROZEN standard slot + 1 HOT_IDLE storage slot
      // Active running standard VMs = 9 LEASED + 1 IDLE_WARM = 10 == (18 - 8) ceiling!
      for (let i = 0; i < 9; i += 1) {
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: `slot-warm-${i}`,
            agentId: `bc-warm000${i}-1111-2222-3333-444444444444`,
            vmName: `pool-env-warm-${i}`,
            envName: "env-linux",
            quotaLane: "standard",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: `100.64.2.${10 + i}`,
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            vmLeaseExpiresAtMs: nowMs + 900_000,
            lastProbedAtMs: nowMs,
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
      }
      const initialClaim = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 9,
          requestIdPrefix: "init-eco",
          ownerId: "eco-worker",
          priority: "eco",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(initialClaim.claimed).toHaveLength(9);

      await Effect.runPromise(
        poolStore.upsertSlot({
          slotId: "slot-idlewarm-10",
          agentId: "bc-idle0010-1111-2222-3333-444444444444",
          vmName: "pool-env-idle-10",
          envName: "env-linux",
          quotaLane: "standard",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "IDLE_WARM",
          host: "100.64.2.99",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          vmLeaseExpiresAtMs: nowMs + 900_000,
          lastProbedAtMs: nowMs,
          updatedAt: new Date(nowMs).toISOString(),
        }),
      );
      await Effect.runPromise(
        poolStore.upsertSlot({
          slotId: "slot-frozen-11",
          agentId: "bc-froz0011-1111-2222-3333-444444444444",
          vmName: "pool-env-frozen-11",
          envName: "env-linux",
          quotaLane: "standard",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "FROZEN",
          host: "100.64.2.100",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          updatedAt: new Date(nowMs).toISOString(),
        }),
      );
      await Effect.runPromise(
        poolStore.upsertSlot({
          slotId: "slot-storage-1",
          agentId: "bc-stor0001-1111-2222-3333-444444444444",
          vmName: "pool-env-storage-1",
          envName: "env-linux",
          quotaLane: "storage",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "HOT_IDLE",
          host: "100.64.3.10",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          vmLeaseExpiresAtMs: nowMs + 900_000,
          lastProbedAtMs: nowMs,
          updatedAt: new Date(nowMs).toISOString(),
        }),
      );

      // --fresh-cold skips warm and frozen slots completely
      const freshSkip = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          freshColdOnly: true,
          count: 1,
          requestIdPrefix: "fresh-only",
          ownerId: "rotator",
          priority: "high",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(freshSkip.claimed).toHaveLength(0);
      expect(freshSkip.unfilledRequestIds).toEqual(["fresh-only"]);

      // Stage-A (Delta = 0): claiming already-warm IDLE_WARM slot SUCCEEDS even though activeStandard == 10 == (18 - 8)!
      const stageAClaim = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 1,
          requestIdPrefix: "stage-a-hit",
          ownerId: "worker-a",
          priority: "normal",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(stageAClaim.claimed).toHaveLength(1);
      expect(stageAClaim.claimed[0]?.slot.slotId).toBe("slot-idlewarm-10");
      expect(stageAClaim.claimed[0]?.previousState).toBe("IDLE_WARM");

      // Stage-B (Delta = +1): waking FROZEN slot is BLOCKED when activeStandard == 10 == (18 - 8)
      const stageBBlocked = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 1,
          requestIdPrefix: "stage-b-blocked",
          ownerId: "worker-b",
          priority: "normal",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(stageBBlocked.claimed).toHaveLength(0);

      // High-priority `storage` claim does NOT preempt `standard` eco leases (standard ⊥ storage orthogonality)
      const storageHighClaim = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "storage",
          count: 2,
          requestIdPrefix: "stg-high",
          ownerId: "storage-master",
          priority: "high",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(storageHighClaim.claimed).toHaveLength(1);
      expect(storageHighClaim.claimed[0]?.slot.slotId).toBe("slot-storage-1");
      expect(storageHighClaim.preemptedLeaseIds).toEqual([]);

      // Archive 1 standard slot so activeStandard drops to 9 < 10:
      // --warm-only still skips FROZEN, whereas default claimWarmSlots wakes FROZEN (Stage-B Delta=+1 admitted!)
      await Effect.runPromise(
        poolStore.finalizeLeaseRelease({
          leaseId: stageAClaim.claimed[0]!.lease.leaseId,
          nextSlotState: "ARCHIVED",
          reason: "archived",
          nowMs,
        }),
      );

      const warmOnlySkipFrozen = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          warmOnly: true,
          count: 1,
          requestIdPrefix: "warm-only-skip",
          ownerId: "worker-c",
          priority: "normal",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(warmOnlySkipFrozen.claimed).toHaveLength(0);

      const stageBAdmitted = await Effect.runPromise(
        poolStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 1,
          requestIdPrefix: "stage-b-wake",
          ownerId: "worker-d",
          priority: "normal",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(stageBAdmitted.claimed).toHaveLength(1);
      expect(stageBAdmitted.claimed[0]?.slot.slotId).toBe("slot-frozen-11");
      expect(stageBAdmitted.claimed[0]?.previousState).toBe("FROZEN");
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test(
    "SQLite WAL multi-process and multi-fiber lock contention preserves single-winner slot claims and dual-lane host quota ceiling with zero SQLITE_BUSY faults",
    async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-wal-contention-"));
    try {
      const nowMs = 1_800_000_000_000;
      const stateDir = join(sandbox, "state");
      const lockPath = join(sandbox, "host-quota.lock");
      const leasesPath = join(sandbox, "host-quota-leases.json");
      // B_other = 14 -> effective standard ceiling = 18 - 14 = 4
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: [{ leaseId: "external-hold", slots: 14, standardCap: 11, storageCap: 3, expiresAtMs: nowMs + 600_000 }],
        }),
      );

      const poolStore = makePoolStore(stateDir);
      // Seed 2 HOT_IDLE slots (so 2 claims succeed via Stage-A and at most 2 more cold reservations can succeed -> total 4)
      for (let i = 0; i < 2; i += 1) {
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: `slot-wal-${i}`,
            agentId: `bc-wal0000${i}-1111-2222-3333-444444444444`,
            vmName: `pool-wal-${i}`,
            envName: "env-linux",
            quotaLane: "standard",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: `100.64.5.${10 + i}`,
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            vmLeaseExpiresAtMs: nowMs + 900_000,
            lastProbedAtMs: nowMs,
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
      }

      const dbCheck = new Database(join(stateDir, "state.sqlite"), { readonly: true });
      const journalMode = dbCheck.query<{ journal_mode: string }, []>("PRAGMA journal_mode").get()?.journal_mode;
      dbCheck.close();
      expect(journalMode?.toLowerCase()).toBe("wal");

      const servicePath = new URL("../src/modules/pool/service.ts", import.meta.url).pathname;
      const workerScriptPath = join(sandbox, "wal-worker.ts");
      writeFileSync(
        workerScriptPath,
        [
          `import { Effect } from "effect";`,
          `import { makePoolStore } from ${JSON.stringify(servicePath)};`,
          `const [stateDir, workerId, lockPath, leasesPath, nowStr] = process.argv.slice(2);`,
          `const nowMs = Number(nowStr);`,
          `const hostQuotaEnv = { CURSOR_USE_HOST_QUOTA_LOCK: lockPath, CURSOR_USE_HOST_QUOTA_LEASES: leasesPath, CURSOR_USE_HOST_QUOTA_LEASE_ID: "" };`,
          `const store = makePoolStore(stateDir!);`,
          `const claim = await Effect.runPromise(store.claimWarmSlots({`,
          `  envName: "env-linux", quotaLane: "standard", count: 1,`,
          `  requestIdPrefix: \`claim-\${workerId}\`, ownerId: \`owner-\${workerId}\`,`,
          `  priority: "normal", ttlSeconds: 600, keepWarmSeconds: 900, maxActiveVms: 18, hostQuotaEnv, nowMs,`,
          `}));`,
          `let reserved = false;`,
          `if (claim.claimed.length === 0) {`,
          `  const res = await Effect.runPromise(store.reserveColdLaunch({`,
          `    requestId: \`cold-\${workerId}\`, ownerId: \`owner-\${workerId}\`, envName: "env-linux",`,
          `    quotaLane: "standard", hostQuotaEnv, maxActiveVms: 18, nowMs,`,
          `  }));`,
          `  reserved = res.status === "reserved";`,
          `}`,
          `const slots = await Effect.runPromise(store.listSlots({ nowMs }));`,
          `console.log(JSON.stringify({ workerId, claimedSlotIds: claim.claimed.map((c) => c.slot.slotId), reserved, observedSlots: slots.length }));`,
        ].join("\n"),
      );

      // Spawn 6 real OS processes + concurrent in-process WAL readers racing simultaneously
      const procs = Array.from({ length: 6 }, (_, idx) =>
        Bun.spawn(
          [process.execPath, workerScriptPath, stateDir, `w${idx}`, lockPath, leasesPath, String(nowMs)],
          { stdin: "ignore", stdout: "pipe", stderr: "pipe" },
        ),
      );
      const inProcessReads = Promise.all(
        Array.from({ length: 12 }, () =>
          Promise.all([
            Effect.runPromise(poolStore.listSlots({ nowMs })),
            Effect.runPromise(poolStore.listActiveLeases(undefined, nowMs)),
          ]),
        ),
      );

      const [workerOutputs] = await Promise.all([
        Promise.all(
          procs.map(async (p) => {
            const [exitCode, stdout, stderr] = await Promise.all([
              p.exited,
              new Response(p.stdout).text(),
              new Response(p.stderr).text(),
            ]);
            return { exitCode, stdout: stdout.trim(), stderr: stderr.trim() };
          }),
        ),
        inProcessReads,
      ]);

      const claimedSlots: string[] = [];
      let coldReservedWinners = 0;
      for (const out of workerOutputs) {
        expect(out.exitCode).toBe(0);
        expect(out.stderr).toBe("");
        const parsed = JSON.parse(out.stdout) as {
          workerId: string;
          claimedSlotIds: string[];
          reserved: boolean;
          observedSlots: number;
        };
        expect(parsed.observedSlots).toBe(2);
        claimedSlots.push(...parsed.claimedSlotIds);
        if (parsed.reserved) coldReservedWinners += 1;
      }

      // Both warm slots claimed by exactly 1 distinct process each (zero split-brain),
      // and at most 2 cold reservations admitted so total active standard == 4 == (18 - 14)!
      expect(claimedSlots.sort()).toEqual(["slot-wal-0", "slot-wal-1"]);
      expect(coldReservedWinners).toBe(2);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
    },
    20_000,
  );

  test("AH-1967 R1 regressions: [P0-2] cross-language lease JSON formats/release flags/invalidExpiry, [P1-2] O_NOFOLLOW/regular-file/size guards, [P2-2] B_other eco preemption, and [P2-3] 0o600 lockfile mode", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-ah1967-r1-hq-"));
    try {
      const nowMs = 1_800_000_000_000;
      const quotaDir = join(sandbox, "quota");
      mkdirSync(quotaDir, { recursive: true });
      const lockPath = join(quotaDir, "host-quota.lock");
      const leasesPath = join(quotaDir, "host-quota-leases.json");

      // [P2-3]: Lockfile created with mode 0o600, and pre-existing 0o644 lockfile tightened to 0o600
      withHostQuotaLock({ CURSOR_USE_HOST_QUOTA_LOCK: lockPath }, () => undefined);
      expect(statSync(lockPath).mode & 0o777).toBe(0o600);
      chmodSync(lockPath, 0o644);
      expect(statSync(lockPath).mode & 0o777).toBe(0o644);
      withHostQuotaLock({ CURSOR_USE_HOST_QUOTA_LOCK: lockPath }, () => undefined);
      expect(statSync(lockPath).mode & 0o777).toBe(0o600);

      // [P0-2] (1): Root `{"items": [...]}` format recognized in both production and isolated modes
      writeFileSync(
        leasesPath,
        JSON.stringify({
          items: [
            { id: "gate-items-1", slots: 8, standardCap: 5, storageCap: 3, expiresAtMs: nowMs + 600_000 },
          ],
        }),
      );
      const parsedItemsProd = parseHostQuotaLeases(
        readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: leasesPath }),
        nowMs,
      );
      expect(parsedItemsProd.otherReservedSlots).toBe(8);
      const parsedItemsIso = parseHostQuotaLeases(
        readHostQuotaEnv({
          CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
          CURSOR_USE_HOST_QUOTA_LEASE_ID: "gate-items-1",
        }),
        nowMs,
      );
      expect(parsedItemsIso.myLease?.slots).toBe(8);
      expect(parsedItemsIso.otherReservedSlots).toBe(0);

      // [P0-2] (1b): Single-lease root object with `id` or anonymous `slots`
      writeFileSync(
        leasesPath,
        JSON.stringify({ id: "single-root-id", slots: 7, standardCap: 4, storageCap: 3, expiresAtMs: nowMs + 600_000 }),
      );
      expect(
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: leasesPath }), nowMs).otherReservedSlots,
      ).toBe(7);
      writeFileSync(
        leasesPath,
        JSON.stringify({ slots: 6, expiresAtMs: nowMs + 600_000 }),
      );
      expect(
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: leasesPath }), nowMs).otherReservedSlots,
      ).toBe(6);

      // [P0-2] (2): `released / revoked / releasedAtMs / released_at_ms` excluded from B_other and fail-closed if matching LEASE_ID
      writeFileSync(
        leasesPath,
        JSON.stringify({
          items: [
            { id: "rel-bool", slots: 4, released: true, expiresAtMs: nowMs + 600_000 },
            { id: "rev-bool", slots: 4, revoked: true, expiresAtMs: nowMs + 600_000 },
            { id: "rel-camel", slots: 4, releasedAtMs: nowMs - 10, expiresAtMs: nowMs + 600_000 },
            { id: "rel-snake", slots: 4, released_at_ms: nowMs - 10 },
            { id: "still-live", slots: 3, released: false, revoked: false, releasedAtMs: null, expiresAtMs: nowMs + 600_000 },
          ],
        }),
      );
      expect(
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: leasesPath }), nowMs).otherReservedSlots,
      ).toBe(3);
      for (const releasedId of ["rel-bool", "rev-bool", "rel-camel", "rel-snake"]) {
        expect(() =>
          parseHostQuotaLeases(
            readHostQuotaEnv({
              CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
              CURSOR_USE_HOST_QUOTA_LEASE_ID: releasedId,
            }),
            nowMs,
          ),
        ).toThrow(/released or revoked/);
      }

      // [P0-2] (3): Production mode (`leaseId === ""`) fails closed on `invalidExpiry` instead of skipping B_other
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: [{ leaseId: "corrupt-exp", slots: 8, expiresAt: "not-a-timestamp" }],
        }),
      );
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: leasesPath, CURSOR_USE_HOST_QUOTA_LEASE_ID: "" }),
          nowMs,
        ),
      ).toThrow(/invalid expiry timestamp/i);

      // [P1-2]: Symlink file, symlink parent directory, non-regular directory, and >= 262144-byte file all fail closed
      writeFileSync(leasesPath, JSON.stringify({ leases: [] }));
      const symFile = join(sandbox, "sym-leases.json");
      symlinkSync(leasesPath, symFile);
      expect(() =>
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: symFile }), nowMs),
      ).toThrow(/symlink|fail-closed/i);

      const symParent = join(sandbox, "sym-parent");
      symlinkSync(quotaDir, symParent);
      expect(() =>
        parseHostQuotaLeases(
          readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: join(symParent, "host-quota-leases.json") }),
          nowMs,
        ),
      ).toThrow(/symlink/);

      const dirAsLeases = join(sandbox, "dir-leases.json");
      mkdirSync(dirAsLeases, { recursive: true });
      expect(() =>
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: dirAsLeases }), nowMs),
      ).toThrow(/regular file|fail-closed/i);

      const oversizedPath = join(quotaDir, "oversized-leases.json");
      writeFileSync(oversizedPath, `{"pad":"${"x".repeat(262_200)}"}`);
      expect(() =>
        parseHostQuotaLeases(readHostQuotaEnv({ CURSOR_USE_HOST_QUOTA_LEASES: oversizedPath }), nowMs),
      ).toThrow(/exceeds|262144|fail-closed/i);

      // [P2-2]: Production mode (`LEASE_ID === ""`, `B_other = 8`) with 10 active `eco` standard leases and 0 idle warm slots
      // -> high-priority `claimWarmSlots` deducts `B_other` (effective cap 18 - 8 = 10 -> laneDeficit = 1) and marks oldest eco lease `preempted = 1`!
      writeFileSync(
        leasesPath,
        JSON.stringify({
          items: [{ id: "gate-hold-8", slots: 8, standardCap: 5, storageCap: 3, expiresAtMs: nowMs + 600_000 }],
        }),
      );
      const prodEnv = {
        CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
        CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        CURSOR_USE_HOST_QUOTA_LEASE_ID: "",
      };
      const preemptStore = makePoolStore(join(sandbox, "preempt-state"));
      for (let i = 0; i < 10; i += 1) {
        await Effect.runPromise(
          preemptStore.upsertSlot({
            slotId: `slot-eco-${i}`,
            agentId: `bc-eco0000${i}-1111-2222-3333-444444444444`,
            vmName: `pool-eco-${i}`,
            envName: "env-linux",
            quotaLane: "standard",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: `100.64.9.${10 + i}`,
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            vmLeaseExpiresAtMs: nowMs + 900_000,
            lastProbedAtMs: nowMs,
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
      }
      const ecoClaim = await Effect.runPromise(
        preemptStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 10,
          requestIdPrefix: "eco-fill",
          ownerId: "eco-batch",
          priority: "eco",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs,
        }),
      );
      expect(ecoClaim.claimed).toHaveLength(10);

      const highPreempt = await Effect.runPromise(
        preemptStore.claimWarmSlots({
          envName: "env-linux",
          quotaLane: "standard",
          count: 1,
          requestIdPrefix: "high-urgent",
          ownerId: "high-caller",
          priority: "high",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 18,
          hostQuotaEnv: prodEnv,
          nowMs: nowMs + 1_000,
        }),
      );
      expect(highPreempt.claimed).toHaveLength(0);
      expect(highPreempt.preemptedLeaseIds).toHaveLength(1);
      const oldestPreempted = await Effect.runPromise(
        preemptStore.findLeaseById(highPreempt.preemptedLeaseIds[0]!),
      );
      expect(oldestPreempted?.preempted).toBe(true);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
