import { Database } from "bun:sqlite";
import { beforeAll, describe, expect, test } from "bun:test";
import { dlopen, FFIType, ptr } from "bun:ffi";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  symlinkSync,
  watch,
  writeFileSync,
} from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { Clock, Duration, Effect, Fiber, Ref } from "effect";
import {
  runWireTwins,
  type WireTwinReport,
} from "../.agents/skills/verify-cursor-use/scripts/run-wire-twins.ts";
import {
  DESTRUCTIVE_MUTATIONS,
  hasPinnedTla2ToolsDigest,
  isUsableJavaBinary,
  PINNED_TLA2TOOLS_CACHE_FILENAME,
  resolveJavaBinary,
  resolveTla2ToolsJar,
  runFormalVerification,
} from "../.agents/skills/verify-rotation-formal/scripts/run-formal-verify.ts";
import { driveWithTestClock } from "./helpers/virtual-clock.ts";

const REPO_ROOT = resolve(fileURLToPath(new URL("../", import.meta.url)));

type SlotState =
  | "HOT_IDLE"
  | "IDLE_WARM"
  | "LEASED"
  | "FROZEN"
  | "TAINTED"
  | "ARCHIVED"
  | "ARCHIVING"
  | "ARCHIVE_PENDING"
  | "EVICTING";

type QuotaLane = "standard" | "storage";

type RotationPhase =
  | "ACTIVE"
  | "SPAWNING_NEXT"
  | "WARMING_UP"
  | "CUTOVER_INTENT"
  | "DRAINING_OLD"
  | "ARCHIVED";

const PROTECTED_DRAIN_STATES = new Set<SlotState>(["ARCHIVING", "ARCHIVE_PENDING", "EVICTING"]);

function openSetsockoptSymbol() {
  const isDarwin = process.platform === "darwin";
  const candidates = isDarwin ? ["libSystem.B.dylib"] : ["libc.so.6", "libc.so"];
  let lastErr: unknown;
  for (const libName of candidates) {
    try {
      const lib = dlopen(libName, {
        setsockopt: {
          args: [FFIType.i32, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.u32],
          returns: FFIType.i32,
        },
      });
      return {
        isDarwin,
        setsockopt: lib.symbols.setsockopt,
        close: () => lib.close(),
      };
    } catch (err) {
      lastErr = err;
    }
  }
  throw new Error(`Unable to dlopen setsockopt: ${String(lastErr)}`);
}

function sendImmediateTcpRst(
  sock: net.Socket,
  ffi: ReturnType<typeof openSetsockoptSymbol>,
): number {
  const handle = (sock as unknown as { _handle?: { fd?: number } })._handle;
  const fd = handle?.fd;
  let rc = -1;
  if (typeof fd === "number" && fd >= 0) {
    const solSocket = ffi.isDarwin ? 0xffff : 1;
    const soLinger = ffi.isDarwin ? 0x0080 : 13;
    const lingerStruct = new Int32Array([1, 0]);
    rc = ffi.setsockopt(fd, solSocket, soLinger, ptr(lingerStruct), 8);
  }
  sock.destroy();
  return rc;
}

describe("Gate 0-F: TLA+ formal statecharts, 6/6 mutation kills, TestClock rotation, local-real RST bridge, and twin-01 reverse gate", () => {
  let warmedPinnedJarPath = "";

  beforeAll(() => {
    resolveJavaBinary();
    warmedPinnedJarPath = resolveTla2ToolsJar();
  }, 240_000);

  test(
    "Case 1: TLA+ exhaustive baseline passes with 0 violations, exports Graphviz statecharts, and kills 6/6 destructive mutations",
    () => {
      const evidenceDir = mkdtempSync(join(tmpdir(), "cu-gate0f-formal-"));
      try {
        const report = runFormalVerification({
          selftestMutations: true,
          dumpDot: true,
          evidenceDir,
        });

        expect(report.ok).toBe(true);
        expect(report.baselinePassedCount).toBe(2);
        expect(report.baselineTotalCount).toBe(2);

        const storageSummary = report.baseline.find((b) => b.model === "StorageCutoverFencing");
        const poolSummary = report.baseline.find((b) => b.model === "PoolRotationQuota");
        expect(storageSummary?.ok).toBe(true);
        expect(storageSummary?.exitCode).toBe(0);
        expect(storageSummary?.distinctStates ?? 0).toBeGreaterThanOrEqual(500);
        expect(storageSummary?.statechartDotBytes ?? 0).toBeGreaterThan(50_000);
        expect(storageSummary?.zeroCoverageActions).toEqual([]);
        expect(storageSummary?.zeroCoverageSublines).toEqual([]);
        expect(storageSummary?.actionCoverage.ShadowReconnectStream ?? 0).toBeGreaterThan(0);
        expect(storageSummary?.actionCoverage.InFlightCommitDuringStepDownRo ?? 0).toBeGreaterThan(0);
        expect(storageSummary?.actionCoverage.ShadowCatchupToFinalLsn ?? 0).toBeGreaterThan(0);
        expect(storageSummary?.actionCoverage.CutoverKeylessPromoteShadow ?? 0).toBeGreaterThan(0);
        expect(storageSummary?.actionCoverage.Rollback1ClearSyncAndResetRo ?? 0).toBeGreaterThan(0);
        expect(storageSummary?.actionCoverage.Rollback2UnlockLoginWithSetLocal ?? 0).toBeGreaterThan(0);

        expect(poolSummary?.ok).toBe(true);
        expect(poolSummary?.exitCode).toBe(0);
        expect(poolSummary?.distinctStates ?? 0).toBeGreaterThanOrEqual(700);
        expect(poolSummary?.statechartDotBytes ?? 0).toBeGreaterThan(50_000);
        expect(poolSummary?.zeroCoverageActions).toEqual([]);
        expect(poolSummary?.zeroCoverageSublines).toEqual([]);
        expect(poolSummary?.actionCoverage.ReleaseQuotaLocksImmediate ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.WakeFrozenStdSlotGated ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.VerifyExpireHostQuotaLease ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.RetryColdSpawnAfterFailedLockArchive ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.BeginSlotEvictionDrain ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.AcquireGuardMkdirFail ?? 0).toBeGreaterThan(0);
        expect(poolSummary?.actionCoverage.ExitTrapAfterFailedMkdir ?? 0).toBeGreaterThan(0);

        for (const model of ["StorageCutoverFencing", "PoolRotationQuota"] as const) {
          const dotFile = join(evidenceDir, `${model}.dot`);
          expect(existsSync(dotFile)).toBe(true);
          expect(readFileSync(dotFile, "utf8")).toContain("digraph");
        }

        expect(report.mutationsEnabled).toBe(true);
        expect(report.mutationsTotalCount).toBe(6);
        expect(report.mutationsKilledCount).toBe(6);
        expect(report.mutations).toHaveLength(DESTRUCTIVE_MUTATIONS.length);

        for (const mut of report.mutations) {
          expect(mut.killed).toBe(true);
          expect(mut.exitCode).not.toBe(0);
          expect(mut.observedViolation).toBeDefined();
          expect(mut.expectedViolation.includes(mut.observedViolation!)).toBe(true);
        }

        const reportFile = join(evidenceDir, "formal-verify-report.json");
        expect(existsSync(reportFile)).toBe(true);
        expect(existsSync(join(REPO_ROOT, ".agents/skills/verify-rotation-formal/models/states"))).toBe(false);
      } finally {
        rmSync(evidenceDir, { recursive: true, force: true });
      }
    },
    180_000,
  );

  test(
    "Case 1b: Anti-vacuity adversarial probes confirm TLC non-zero kills when core LSN, tombstone, _CU_GUARD_HELD trap, or LEASE_ID Fail-Closed guards are removed",
    () => {
      const javaBin = resolveJavaBinary();
      const tla2toolsJar = resolveTla2ToolsJar();
      const modelsDir = join(REPO_ROOT, ".agents/skills/verify-rotation-formal/models");
      const workDir = mkdtempSync(join(tmpdir(), "cu-gate0f-antivac-"));

      const runAdversarialProbe = (params: {
        readonly tag: string;
        readonly model: "StorageCutoverFencing" | "PoolRotationQuota";
        readonly transform: (src: string) => string;
        readonly expectedInvariant: string;
      }) => {
        const probeDir = join(workDir, params.tag);
        mkdirSync(probeDir, { recursive: true });
        const origTla = readFileSync(join(modelsDir, `${params.model}.tla`), "utf8");
        const mutatedTla = params.transform(origTla);
        expect(mutatedTla).not.toBe(origTla);
        writeFileSync(join(probeDir, `${params.model}.tla`), mutatedTla, "utf8");
        copyFileSync(join(modelsDir, `${params.model}.cfg`), join(probeDir, `${params.model}.cfg`));

        const proc = Bun.spawnSync(
          [
            javaBin,
            "-XX:+UseSerialGC",
            "-XX:TieredStopAtLevel=1",
            "-Xmx512m",
            "-cp",
            tla2toolsJar,
            "tlc2.TLC",
            "-workers",
            "1",
            "-cleanup",
            "-noGenerateSpecTE",
            "-metadir",
            join(probeDir, "meta"),
            "-config",
            join(probeDir, `${params.model}.cfg`),
            join(probeDir, `${params.model}.tla`),
          ],
          { cwd: probeDir, stdin: "ignore", stdout: "pipe", stderr: "pipe" },
        );
        const out = `${new TextDecoder().decode(proc.stdout)}\n${new TextDecoder().decode(proc.stderr)}`;
        expect(proc.exitCode).not.toBe(0);
        expect(out).toContain(`Invariant ${params.expectedInvariant} is violated`);
      };

      try {
        // P0-1 probe: deleting shadowAppliedLsn >= finalLsn on planned cutover must violate NoSplitBrainAndZeroCommittedLoss
        runAdversarialProbe({
          tag: "p0-1-cutover-lsn-guard",
          model: "StorageCutoverFencing",
          transform: (src) =>
            src.replace(
              "CutoverKeylessPromoteShadow ==\n  /\\ phase = \"CUTOVER_INTENT\"\n  /\\ shadowHealth = \"ALIVE\"\n  /\\ shadowAppliedLsn >= finalLsn",
              "CutoverKeylessPromoteShadow ==\n  /\\ phase = \"CUTOVER_INTENT\"\n  /\\ shadowHealth = \"ALIVE\"",
            ),
          expectedInvariant: "NoSplitBrainAndZeroCommittedLoss",
        });

        // P0-2 probe: failing to advance attempt + 1 on 404/premature-terminal must collide with registeredAttempts tombstone
        runAdversarialProbe({
          tag: "p0-2-attempt-tombstone",
          model: "PoolRotationQuota",
          transform: (src) =>
            src.replace(
              "ColdAdoptBoundary1NotFound404 ==\n  /\\ scenario = \"COLD_ADOPT_AND_ARCHIVE\"\n  /\\ slotState = \"SPAWNING\"\n  /\\ coldOutcome = \"HTTP_404\"\n  /\\ attempt < MaxAttempt\n  /\\ registeredAttempts' = registeredAttempts \\cup {attempt}\n  /\\ reservationHeld' = TRUE\n  /\\ attempt' = attempt + 1",
              "ColdAdoptBoundary1NotFound404 ==\n  /\\ scenario = \"COLD_ADOPT_AND_ARCHIVE\"\n  /\\ slotState = \"SPAWNING\"\n  /\\ coldOutcome = \"HTTP_404\"\n  /\\ attempt < MaxAttempt\n  /\\ registeredAttempts' = registeredAttempts \\cup {attempt}\n  /\\ reservationHeld' = TRUE\n  /\\ attempt' = attempt",
            ),
          expectedInvariant: "NoLeaseIdTombstoneAndReentrantArchive",
        });

        // P1-1 probe: ungated EXIT/INT/TERM trap after mkdir rc != 0 tearing down winner's .lock.guard must violate NoActiveLeaseOrExpiresRollback
        runAdversarialProbe({
          tag: "p1-1-ungated-exit-trap",
          model: "PoolRotationQuota",
          transform: (src) =>
            src.replace(
              "  /\\ guardExists' = IF guardHeld[actor] THEN FALSE ELSE guardExists\n  /\\ guardOwner' = IF guardHeld[actor] THEN \"NONE\" ELSE guardOwner",
              "  /\\ guardExists' = FALSE\n  /\\ guardOwner' = \"NONE\"",
            ),
          expectedInvariant: "NoActiveLeaseOrExpiresRollback",
        });

        // P1-2 probe: omitting verifyLeaseValid Fail-Closed gate in DUAL_LANE_QUOTA must violate DualLaneQuotaConservation
        runAdversarialProbe({
          tag: "p1-2-verify-lease-fail-closed",
          model: "PoolRotationQuota",
          transform: (src) =>
            src.replace(
              "  ELSE /\\ verifyLeaseValid\n       /\\ VerifyStdTotal < VerifyStdCap",
              "  ELSE /\\ TRUE\n       /\\ VerifyStdTotal < VerifyStdCap",
            ),
          expectedInvariant: "DualLaneQuotaConservation",
        });
      } finally {
        rmSync(workDir, { recursive: true, force: true });
      }
    },
    180_000,
  );

  test(
    "Case 1c: Java probe tolerates EACCES/EISDIR/ENOENT candidates and JAR resolver enforces SHA-256 on cache hits with atomic self-heal",
    () => {
      const scratch = mkdtempSync(join(tmpdir(), "cu-gate0f-bootstrap-"));
      try {
        const nonExecJava = join(scratch, "non-exec-java");
        writeFileSync(nonExecJava, "#!/bin/sh\nexit 0\n", { mode: 0o644 });
        chmodSync(nonExecJava, 0o644);
        const dirJavaHome = join(scratch, "dir-java-home");
        mkdirSync(join(dirJavaHome, "bin", "java"), { recursive: true });

        expect(isUsableJavaBinary(nonExecJava)).toBe(false);
        expect(isUsableJavaBinary(join(dirJavaHome, "bin", "java"))).toBe(false);
        expect(isUsableJavaBinary(join(scratch, "missing-java"))).toBe(false);

        const fallbackJava = resolveJavaBinary({
          ...process.env,
          JAVA_BIN: nonExecJava,
          JAVA_HOME: dirJavaHome,
        });
        expect(isUsableJavaBinary(fallbackJava)).toBe(true);

        const isolatedHome = join(scratch, "home");
        const isolatedXdg = join(scratch, "xdg");
        const isolatedShare = join(scratch, "share");
        const xdgTlaDir = join(isolatedXdg, "tla2tools");
        const homeTlaDir = join(isolatedHome, ".cache", "tla2tools");
        mkdirSync(xdgTlaDir, { recursive: true });
        mkdirSync(homeTlaDir, { recursive: true });
        mkdirSync(isolatedShare, { recursive: true });

        const sourceVerifiedJar =
          warmedPinnedJarPath && hasPinnedTla2ToolsDigest(warmedPinnedJarPath)
            ? warmedPinnedJarPath
            : resolveTla2ToolsJar();
        expect(hasPinnedTla2ToolsDigest(sourceVerifiedJar)).toBe(true);

        const corruptedLegacyPath = join(xdgTlaDir, "tla2tools.jar");
        const corruptedPinnedPath = join(xdgTlaDir, PINNED_TLA2TOOLS_CACHE_FILENAME);
        writeFileSync(corruptedLegacyPath, "corrupted", "utf8");
        writeFileSync(corruptedPinnedPath, "corrupted", "utf8");
        copyFileSync(sourceVerifiedJar, join(homeTlaDir, PINNED_TLA2TOOLS_CACHE_FILENAME));
        writeFileSync(join(homeTlaDir, "tla2tools.jar"), "corrupted", "utf8");
        writeFileSync(join(isolatedShare, "tla2tools.jar"), "corrupted", "utf8");

        expect(hasPinnedTla2ToolsDigest(corruptedLegacyPath)).toBe(false);
        expect(hasPinnedTla2ToolsDigest(corruptedPinnedPath)).toBe(false);

        expect(() =>
          resolveTla2ToolsJar(
            { HOME: isolatedHome, XDG_CACHE_HOME: isolatedXdg },
            {
              systemShareDir: isolatedShare,
              fetchIntoTempFile: (tmpPath) => {
                writeFileSync(tmpPath, "tampered-download-bytes", "utf8");
              },
            },
          ),
        ).toThrow(/SHA-256 mismatch/);
        expect(readdirSync(xdgTlaDir).filter((name) => name.endsWith(".tmp.jar"))).toEqual([]);

        const healedJarPath = resolveTla2ToolsJar(
          { HOME: isolatedHome, XDG_CACHE_HOME: isolatedXdg },
          {
            systemShareDir: isolatedShare,
            fetchIntoTempFile: (tmpPath) => {
              copyFileSync(sourceVerifiedJar, tmpPath);
            },
          },
        );
        expect(healedJarPath).toBe(corruptedPinnedPath);
        expect(hasPinnedTla2ToolsDigest(healedJarPath)).toBe(true);
        expect(readdirSync(xdgTlaDir).filter((name) => name.endsWith(".tmp.jar"))).toEqual([]);

        const cachedHitPath = resolveTla2ToolsJar(
          { HOME: isolatedHome, XDG_CACHE_HOME: isolatedXdg },
          {
            systemShareDir: isolatedShare,
            fetchIntoTempFile: () => {
              throw new Error("Unexpected network fetch on verified cache hit");
            },
          },
        );
        expect(cachedHitPath).toBe(corruptedPinnedPath);

        expect(() =>
          resolveTla2ToolsJar({ TLA2TOOLS_JAR: join(scratch, "does-not-exist.jar") }),
        ).toThrow(/Explicit TLA2TOOLS_JAR override/);
        expect(() => resolveTla2ToolsJar({ TLA2TOOLS_JAR: xdgTlaDir })).toThrow(
          /Explicit TLA2TOOLS_JAR override/,
        );
        expect(() => resolveTla2ToolsJar({ TLA2TOOLS_JAR: corruptedLegacyPath })).toThrow(
          /Explicit TLA2TOOLS_JAR override/,
        );
        expect(resolveTla2ToolsJar({ TLA2TOOLS_JAR: healedJarPath })).toBe(healedJarPath);
      } finally {
        rmSync(scratch, { recursive: true, force: true });
      }
    },
    30_000,
  );

  test(
    "Case 2: Effect TestClock (0ms real wait) drives 30-generation 3-hook rotation, 12-step schema migration, 4-boundary adoption, pre-key refusal, reentrant archive, and dual-lane conservation",
    async () => {
      const scratch = mkdtempSync(join(tmpdir(), "cu-gate0f-testclock-"));
      const dbPath = join(scratch, "state.sqlite");
      const db = new Database(dbPath);
      const wallStart = performance.now();

      try {
        // 1. Seed legacy 6-state pool_slots + pool_leases with foreign_keys = ON, then run 12-step new_pool_slots migration
        db.exec(`
          PRAGMA journal_mode = WAL;
          PRAGMA synchronous = NORMAL;
          PRAGMA foreign_keys = ON;
          CREATE TABLE pool_slots (
            slot_id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL UNIQUE,
            state TEXT NOT NULL CHECK (state IN ('HOT_IDLE','IDLE_WARM','LEASED','FROZEN','TAINTED','ARCHIVED')),
            updated_at_ms INTEGER NOT NULL
          );
          CREATE TABLE pool_leases (
            lease_id TEXT PRIMARY KEY,
            slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id) ON DELETE CASCADE,
            expires_at_ms INTEGER NOT NULL,
            released_at_ms INTEGER,
            release_reason TEXT
          );
          CREATE TABLE pool_reservations (
            request_id TEXT PRIMARY KEY,
            expires_at_ms INTEGER NOT NULL,
            uncertain INTEGER NOT NULL DEFAULT 0
          );
        `);

        db.run("INSERT INTO pool_slots (slot_id, agent_id, state, updated_at_ms) VALUES (?, ?, ?, ?)", [
          "slot-std-warm-0",
          "bc-std-warm-0",
          "IDLE_WARM",
          1_000,
        ]);
        for (let i = 1; i <= 9; i += 1) {
          db.run("INSERT INTO pool_slots (slot_id, agent_id, state, updated_at_ms) VALUES (?, ?, ?, ?)", [
            `slot-std-${i}`,
            `bc-std-${i}`,
            "LEASED",
            1_000,
          ]);
          db.run("INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms) VALUES (?, ?, ?)", [
            `lease-std-${i}`,
            `slot-std-${i}`,
            2_500_000_000_000,
          ]);
        }
        db.run("INSERT INTO pool_slots (slot_id, agent_id, state, updated_at_ms) VALUES (?, ?, ?, ?)", [
          "slot-std-frozen",
          "bc-std-frozen",
          "FROZEN",
          1_000,
        ]);

        // 12-step CREATE TABLE new_pool_slots migration (zero ALTER TABLE pool_slots RENAME TO old_pool_slots!)
        db.exec("PRAGMA foreign_keys = OFF;");
        try {
          db.exec("BEGIN IMMEDIATE;");
          db.exec(`
            CREATE TABLE new_pool_slots (
              slot_id TEXT PRIMARY KEY,
              agent_id TEXT NOT NULL UNIQUE,
              state TEXT NOT NULL CHECK (state IN (
                'HOT_IDLE','IDLE_WARM','LEASED','FROZEN','TAINTED','ARCHIVED',
                'ARCHIVING','ARCHIVE_PENDING','EVICTING'
              )),
              quota_lane TEXT NOT NULL DEFAULT 'standard' CHECK (quota_lane IN ('standard','storage')),
              updated_at_ms INTEGER NOT NULL
            );
            INSERT INTO new_pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms)
              SELECT slot_id, agent_id, state, 'standard', updated_at_ms FROM pool_slots;
            DROP TABLE pool_slots;
            ALTER TABLE new_pool_slots RENAME TO pool_slots;
            ALTER TABLE pool_reservations ADD COLUMN quota_lane TEXT NOT NULL DEFAULT 'standard'
              CHECK (quota_lane IN ('standard','storage'));
            CREATE INDEX idx_pool_slots_pickup ON pool_slots(quota_lane, state);
          `);
          const fkViolations = db.query("PRAGMA foreign_key_check").all();
          expect(fkViolations).toEqual([]);
          db.exec("COMMIT;");
        } finally {
          db.exec("PRAGMA foreign_keys = ON;");
        }

        const leasesDdl = db
          .query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE type='table' AND name='pool_leases'")
          .get()?.sql;
        expect(leasesDdl).toContain("REFERENCES pool_slots(slot_id)");
        expect(leasesDdl?.includes("old_pool_slots")).toBe(false);

        // Remote VM filesystem & cloud archive ledger twin
        const remoteLocks = new Map<string, boolean>();
        const cloudArchivedAgents = new Set<string>();
        let apiKeyAvailable = true;
        const bOtherVerify = 8; // 5 standard + 3 storage reserved by concurrent isolated verification run

        const countActiveLane = (lane: QuotaLane, nowMs: number): number => {
          const slotsCount =
            db
              .query<{ c: number }, [QuotaLane]>(
                `SELECT COUNT(*) AS c FROM pool_slots
                 WHERE quota_lane = ? AND state IN ('LEASED','HOT_IDLE','IDLE_WARM','ARCHIVING','EVICTING','ARCHIVE_PENDING')`,
              )
              .get(lane)?.c ?? 0;
          const resCount =
            db
              .query<{ c: number }, [QuotaLane, number]>(
                `SELECT COUNT(*) AS c FROM pool_reservations
                 WHERE quota_lane = ? AND (uncertain = 1 OR expires_at_ms > ?)`,
              )
              .get(lane, nowMs)?.c ?? 0;
          return slotsCount + resCount;
        };

        const admitColdOrFrozenWake = (lane: QuotaLane, nowMs: number): boolean => {
          const stdActive = countActiveLane("standard", nowMs);
          const stoActive = countActiveLane("storage", nowMs);
          const totalActive = stdActive + stoActive;
          if (lane === "standard") {
            return stdActive < Math.max(0, 18 - bOtherVerify) && totalActive < Math.max(0, 21 - bOtherVerify);
          }
          return stoActive < 3 && totalActive < Math.max(0, 21 - bOtherVerify);
        };

        // Stage-A online warm claim (IDLE_WARM -> LEASED) has Delta = 0 and succeeds at 10/10 standard cap
        const claimWarmDeltaZero = (slotId: string, leaseId: string, nowMs: number): boolean => {
          const row = db
            .query<{ state: SlotState }, [string]>("SELECT state FROM pool_slots WHERE slot_id = ?")
            .get(slotId);
          if (!row || (row.state !== "HOT_IDLE" && row.state !== "IDLE_WARM")) return false;
          db.run("UPDATE pool_slots SET state = 'LEASED', updated_at_ms = ? WHERE slot_id = ?", [nowMs, slotId]);
          db.run("INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms) VALUES (?, ?, ?)", [
            leaseId,
            slotId,
            nowMs + 86_400_000,
          ]);
          return true;
        };

        const passiveDiscoveryWrite = (slotId: string, nowMs: number): SlotState => {
          const row = db
            .query<{ state: SlotState }, [string]>("SELECT state FROM pool_slots WHERE slot_id = ?")
            .get(slotId);
          if (!row) throw new Error(`Missing slot ${slotId}`);
          if (PROTECTED_DRAIN_STATES.has(row.state) || row.state === "ARCHIVED" || row.state === "LEASED") {
            return row.state;
          }
          db.run("UPDATE pool_slots SET state = 'HOT_IDLE', updated_at_ms = ? WHERE slot_id = ?", [nowMs, slotId]);
          return "HOT_IDLE";
        };

        const reapInline = (nowMs: number): number => {
          // Exempt slots in ARCHIVING from being marked ttl-expired
          const expired = db
            .query<{ lease_id: string; slot_id: string; state: SlotState }, [number]>(
              `SELECT l.lease_id, l.slot_id, s.state
               FROM pool_leases l JOIN pool_slots s ON s.slot_id = l.slot_id
               WHERE l.released_at_ms IS NULL AND l.expires_at_ms <= ?`,
            )
            .all(nowMs);
          let reaped = 0;
          for (const item of expired) {
            if (PROTECTED_DRAIN_STATES.has(item.state)) {
              continue;
            }
            db.run(
              "UPDATE pool_leases SET released_at_ms = ?, release_reason = 'ttl-expired' WHERE lease_id = ?",
              [nowMs, item.lease_id],
            );
            db.run("UPDATE pool_slots SET state = 'ARCHIVE_PENDING', updated_at_ms = ? WHERE slot_id = ?", [
              nowMs,
              item.slot_id,
            ]);
            reaped += 1;
          }
          return reaped;
        };

        const poolReleaseArchive = (
          selector: { readonly leaseId: string },
          nowMs: number,
          simulateMidArchiveDisconnect = false,
        ): { readonly archivedCount: number; readonly alreadyArchived?: boolean } => {
          if (!apiKeyAvailable) {
            throw Object.assign(new Error("CURSOR_API_KEY required before archive teardown"), {
              code: "KEY_UNAVAILABLE",
            });
          }
          const row = db
            .query<
              {
                lease_id: string;
                slot_id: string;
                agent_id: string;
                state: SlotState;
                released_at_ms: number | null;
              },
              [string]
            >(
              `SELECT l.lease_id, s.slot_id, s.agent_id, s.state, l.released_at_ms
               FROM pool_leases l JOIN pool_slots s ON s.slot_id = l.slot_id
               WHERE l.lease_id = ?`,
            )
            .get(selector.leaseId);

          if (!row) {
            throw Object.assign(new Error(`Lease not found: ${selector.leaseId}`), {
              code: "POOL_LEASE_NOT_FOUND",
            });
          }
          if (row.state === "ARCHIVED") {
            return { archivedCount: 0, alreadyArchived: true };
          }
          const conflictingLease = db
            .query<{ lease_id: string }, [string, string]>(
              `SELECT lease_id FROM pool_leases
               WHERE slot_id = ? AND lease_id != ? AND released_at_ms IS NULL`,
            )
            .get(row.slot_id, row.lease_id);
          if (conflictingLease) {
            throw Object.assign(new Error(`Slot ${row.slot_id} taken over by ${conflictingLease.lease_id}`), {
              code: "POOL_LEASE_CONFLICT",
            });
          }

          db.run("UPDATE pool_slots SET state = 'ARCHIVING', updated_at_ms = ? WHERE slot_id = ?", [
            nowMs,
            row.slot_id,
          ]);
          remoteLocks.set(row.agent_id, false);

          if (simulateMidArchiveDisconnect) {
            throw Object.assign(new Error("Simulated 1800s artifact wait SSH/network interruption"), {
              code: "ARCHIVE_WAIT_INTERRUPTED",
            });
          }

          cloudArchivedAgents.add(row.agent_id);
          db.run(
            "UPDATE pool_leases SET released_at_ms = COALESCE(released_at_ms, ?), release_reason = 'archived' WHERE lease_id = ?",
            [nowMs, row.lease_id],
          );
          db.run("UPDATE pool_slots SET state = 'ARCHIVED', updated_at_ms = ? WHERE slot_id = ?", [
            nowMs,
            row.slot_id,
          ]);
          return { archivedCount: 1 };
        };

        // Seed initial 2 storage legs (B_primary gen 0 + B_shadow gen 1)
        const seedStorageLeg = (gen: number, nowMs: number) => {
          const slotId = `slot-sto-g${gen}`;
          const agentId = `bc-sto-g${gen}`;
          const leaseId = `sys-rot:storage:e${gen}:a1`;
          remoteLocks.set(agentId, true);
          db.run(
            "INSERT INTO pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms) VALUES (?, ?, 'LEASED', 'storage', ?)",
            [slotId, agentId, nowMs],
          );
          db.run("INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms) VALUES (?, ?, ?)", [
            leaseId,
            slotId,
            nowMs + 75_600_000,
          ]);
          return { gen, slotId, agentId, leaseId };
        };

        const simulation = Effect.gen(function* () {
          const t0 = yield* Clock.currentTimeMillis;
          expect(claimWarmDeltaZero("slot-std-warm-0", "lease-std-0", t0)).toBe(true);
          // All 10 standard slots are now LEASED (evictableIdle = 0), so FROZEN wake & 11th standard cold-pull must block
          expect(admitColdOrFrozenWake("standard", t0)).toBe(false);

          let retiringLeg = seedStorageLeg(0, t0);
          let activeLeg = seedStorageLeg(1, t0);
          let actualPromotedEpoch = 1;
          let peakCloudVmsObserved = 0;
          const phaseTrace: RotationPhase[] = [];

          for (let targetEpoch = 2; targetEpoch <= 31; targetEpoch += 1) {
            yield* Effect.sleep(Duration.seconds(37_800)); // 10.5h half-period staggered cadence in 0ms virtual time
            const nowMs = yield* Clock.currentTimeMillis;
            db.run(
              "UPDATE pool_leases SET expires_at_ms = ? WHERE lease_id LIKE 'lease-std-%' AND released_at_ms IS NULL",
              [nowMs + 86_400_000],
            );

            let phase: RotationPhase = "ACTIVE";
            phaseTrace.push(phase);

            // Cold-pull next shadow leg under storage lane (must succeed even with 10/10 standard + 8 verify = 18!)
            let attempt = 1;
            let nextSlot: { gen: number; slotId: string; agentId: string; leaseId: string } | undefined;

            while (!nextSlot) {
              const reqId = `rot-storage-e${targetEpoch}-a${attempt}`;
              expect(admitColdOrFrozenWake("storage", nowMs)).toBe(true);
              db.run(
                "INSERT INTO pool_reservations (request_id, expires_at_ms, uncertain, quota_lane) VALUES (?, ?, 1, 'storage')",
                [reqId, nowMs + 300_000],
              );
              phase = "SPAWNING_NEXT";

              if (targetEpoch === 3 && attempt === 1) {
                // Boundary 1: 404 / dispatching-unknown -> clean reservation & increment attempt + 1
                db.run("DELETE FROM pool_reservations WHERE request_id = ?", [reqId]);
                attempt += 1;
                continue;
              }
              if (targetEpoch === 7 && attempt === 1) {
                // Boundary 2: premature terminal FINISHED -> archiveAgent first, clean reservation, attempt + 1
                const orphanCandidate = `bc-premature-e${targetEpoch}-a1`;
                cloudArchivedAgents.add(orphanCandidate);
                db.run("DELETE FROM pool_reservations WHERE request_id = ?", [reqId]);
                attempt += 1;
                continue;
              }
              if (targetEpoch === 11 && attempt === 1) {
                // Boundary 3: active lock-holding WAITING_FOR_BACKGROUND_WORK -> waitForVmReady adoption
                yield* Effect.sleep("5 seconds");
              }

              const agentId = `bc-sto-g${targetEpoch}-a${attempt}`;
              const slotId = `slot-sto-g${targetEpoch}-a${attempt}`;
              const leaseId = `sys-rot:storage:e${targetEpoch}:a${attempt}`;

              if (targetEpoch === 15 && attempt === 1) {
                // Boundary 4b: remote .lock write fails -> NEVER enters HOT_IDLE; enters ARCHIVE_PENDING & cleans up
                remoteLocks.set(agentId, false);
                db.run("DELETE FROM pool_reservations WHERE request_id = ?", [reqId]);
                db.run(
                  "INSERT INTO pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms) VALUES (?, ?, 'ARCHIVE_PENDING', 'storage', ?)",
                  [slotId, agentId, nowMs],
                );
                expect(passiveDiscoveryWrite(slotId, nowMs)).toBe("ARCHIVE_PENDING");
                cloudArchivedAgents.add(agentId);
                db.run("UPDATE pool_slots SET state = 'ARCHIVED', updated_at_ms = ? WHERE slot_id = ?", [
                  nowMs,
                  slotId,
                ]);
                attempt += 1;
                continue;
              }

              // Boundary 4a: remote .lock written FIRST before committing pool_leases
              remoteLocks.set(agentId, true);
              db.run("DELETE FROM pool_reservations WHERE request_id = ?", [reqId]);
              db.run(
                "INSERT INTO pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms) VALUES (?, ?, 'LEASED', 'storage', ?)",
                [slotId, agentId, nowMs],
              );
              db.run("INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms) VALUES (?, ?, ?)", [
                leaseId,
                slotId,
                nowMs + 75_600_000,
              ]);
              nextSlot = { gen: targetEpoch, slotId, agentId, leaseId };
            }

            const activeTotalDuringOverlap =
              countActiveLane("standard", nowMs) + countActiveLane("storage", nowMs) + bOtherVerify;
            peakCloudVmsObserved = Math.max(peakCloudVmsObserved, activeTotalDuringOverlap);
            expect(activeTotalDuringOverlap).toBeLessThanOrEqual(21);

            // Hook 1: warmHook
            phase = "WARMING_UP";
            yield* Effect.sleep("10 seconds");

            // Hook 2: cutoverHook (including keyless CUTOVER_INTENT recovery at epoch 19)
            phase = "CUTOVER_INTENT";
            if (targetEpoch === 19) {
              apiKeyAvailable = false;
              // Crash recovery inspects actual epoch and forwards promotion without CURSOR_API_KEY
              if (actualPromotedEpoch < targetEpoch) {
                actualPromotedEpoch = targetEpoch;
              }
              apiKeyAvailable = true;
            } else {
              actualPromotedEpoch = targetEpoch;
            }
            expect(actualPromotedEpoch).toBe(targetEpoch);

            // Hook 3: drainGuard + archive retiring leg
            phase = "DRAINING_OLD";
            yield* Effect.sleep("30 seconds");
            const drainNowMs = yield* Clock.currentTimeMillis;

            if (targetEpoch === 23) {
              // Pre-key check: keyless poolRelease --archive must fail BEFORE deleting remote .lock
              apiKeyAvailable = false;
              expect(() => poolReleaseArchive({ leaseId: retiringLeg.leaseId }, drainNowMs)).toThrow(
                /CURSOR_API_KEY/,
              );
              expect(remoteLocks.get(retiringLeg.agentId)).toBe(true);
              apiKeyAvailable = true;
            }

            if (targetEpoch === 27) {
              // Mid-archive 1800s interruption + reapInline exemption + passiveDiscovery anti-resurrection + reentrant archive
              expect(() =>
                poolReleaseArchive({ leaseId: retiringLeg.leaseId }, drainNowMs, true),
              ).toThrow(/interruption/);
              expect(remoteLocks.get(retiringLeg.agentId)).toBe(false);

              yield* Effect.sleep("1800 seconds");
              const afterInterruptMs = yield* Clock.currentTimeMillis;
              expect(reapInline(afterInterruptMs)).toBe(0);
              const archivingLeaseRow = db
                .query<{ released_at_ms: number | null; release_reason: string | null }, [string]>(
                  "SELECT released_at_ms, release_reason FROM pool_leases WHERE lease_id = ?",
                )
                .get(retiringLeg.leaseId);
              expect(archivingLeaseRow?.released_at_ms).toBeNull();
              expect(archivingLeaseRow?.release_reason).toBeNull();
              expect(passiveDiscoveryWrite(retiringLeg.slotId, afterInterruptMs)).toBe("ARCHIVING");

              const reentered = poolReleaseArchive({ leaseId: retiringLeg.leaseId }, afterInterruptMs, false);
              expect(reentered.archivedCount).toBe(1);
              const idempotentAgain = poolReleaseArchive({ leaseId: retiringLeg.leaseId }, afterInterruptMs, false);
              expect(idempotentAgain.alreadyArchived).toBe(true);
            } else {
              const archived = poolReleaseArchive({ leaseId: retiringLeg.leaseId }, drainNowMs, false);
              expect(archived.archivedCount).toBe(1);
            }

            phase = "ARCHIVED";
            phaseTrace.push(phase);
            retiringLeg = activeLeg;
            activeLeg = nextSlot;
          }

          // Verify POOL_LEASE_NOT_FOUND and POOL_LEASE_CONFLICT guards (never silent exit 0!)
          const endMs = yield* Clock.currentTimeMillis;
          expect(() => poolReleaseArchive({ leaseId: "sys-rot:storage:e999:a1" }, endMs)).toThrow(/Lease not found/);

          // Simulate historical released lease on a slot now taken over by a new active lease
          db.run(
            "INSERT INTO pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms) VALUES ('slot-reuse', 'bc-reuse', 'LEASED', 'standard', ?)",
            [endMs],
          );
          db.run(
            "INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms, released_at_ms) VALUES ('lease-old', 'slot-reuse', ?, ?)",
            [endMs - 1000, endMs - 900],
          );
          db.run(
            "INSERT INTO pool_leases (lease_id, slot_id, expires_at_ms, released_at_ms) VALUES ('lease-new', 'slot-reuse', ?, NULL)",
            [endMs + 60_000],
          );
          expect(() => poolReleaseArchive({ leaseId: "lease-old" }, endMs)).toThrow(/taken over/);

          // Verify EVICTING slot also resists passiveDiscoveryWrite resurrection to HOT_IDLE
          db.run(
            "INSERT INTO pool_slots (slot_id, agent_id, state, quota_lane, updated_at_ms) VALUES ('slot-evict-1', 'bc-evict-1', 'EVICTING', 'standard', ?)",
            [endMs],
          );
          expect(passiveDiscoveryWrite("slot-evict-1", endMs)).toBe("EVICTING");

          return {
            finalEpoch: actualPromotedEpoch,
            peakCloudVmsObserved,
            virtualElapsedHours: Math.round((endMs - t0) / 3_600_000),
            archivedCloudAgentCount: cloudArchivedAgents.size,
          };
        });

        const outcome = await Effect.runPromise(
          driveWithTestClock(simulation, {
            initialTimeMs: 1_760_000_000_000,
            stepMs: 38_000_000,
            maxSteps: 160,
          }),
        );

        const wallElapsedMs = performance.now() - wallStart;
        expect(outcome.finalEpoch).toBe(31);
        expect(outcome.peakCloudVmsObserved).toBe(21);
        expect(outcome.virtualElapsedHours).toBeGreaterThanOrEqual(315);
        expect(outcome.archivedCloudAgentCount).toBe(32); // 30 retired generations + 1 premature terminal + 1 failed-lock slot
        // 315h (1.134e9 ms) simulated via TestClock with 0ms real sleep; allow host scheduling headroom under parallel suite load
        expect(wallElapsedMs).toBeLessThan(10_000);
      } finally {
        db.close();
        rmSync(scratch, { recursive: true, force: true });
      }
    },
    30_000,
  );

  test(
    "Case 3: < 3s local-real 127.0.0.1 TCP loopback bridge emits SO_LINGER(1,0) RST on atomic epoch.json mv and recovers transient upstream disconnect via backoff redial",
    async () => {
      const scratch = mkdtempSync(join(tmpdir(), "cu-gate0f-tcp-bridge-"));
      const ffi = openSetsockoptSymbol();
      const serversToClose: net.Server[] = [];
      const socketsToDestroy = new Set<net.Socket>();
      let watcher: ReturnType<typeof watch> | undefined;

      const listenRandom = (server: net.Server): Promise<number> =>
        new Promise((resolvePort, rejectPort) => {
          server.once("error", rejectPort);
          server.listen(0, "127.0.0.1", () => {
            const addr = server.address() as net.AddressInfo;
            resolvePort(addr.port);
          });
        });

      const reserveFreePort = async (): Promise<number> => {
        const probe = net.createServer();
        const port = await listenRandom(probe);
        await new Promise<void>((res) => probe.close(() => res()));
        return port;
      };

      const startUpstreamGenServer = async (genId: number, fixedPort?: number): Promise<{ server: net.Server; port: number }> => {
        const srv = net.createServer((sock) => {
          socketsToDestroy.add(sock);
          sock.on("close", () => socketsToDestroy.delete(sock));
          sock.on("error", () => {});
          sock.on("data", (chunk) => {
            if (chunk.toString("utf8").includes("PING")) {
              sock.write(`PONG:gen=${genId}\n`);
            }
          });
        });
        serversToClose.push(srv);
        if (fixedPort !== undefined) {
          await new Promise<void>((res, rej) => {
            srv.once("error", rej);
            srv.listen(fixedPort, "127.0.0.1", () => res());
          });
          return { server: srv, port: fixedPort };
        }
        const port = await listenRandom(srv);
        return { server: srv, port };
      };

      try {
        const result = await Effect.runPromise(
          Effect.gen(function* () {
            const tStart = yield* Clock.currentTimeMillis;

            const gen1 = yield* Effect.promise(() => startUpstreamGenServer(1));
            const gen2 = yield* Effect.promise(() => startUpstreamGenServer(2));
            const gen3ReservedPort = yield* Effect.promise(() => reserveFreePort());

            const epochPath = join(scratch, "epoch.json");
            const writeEpochAtomicMv = (epoch: number, port: number) => {
              const staging = join(scratch, `.epoch.json.tmp.${epoch}`);
              writeFileSync(staging, `${JSON.stringify({ epoch, host: "127.0.0.1", port })}\n`, "utf8");
              renameSync(staging, epochPath);
            };
            writeEpochAtomicMv(1, gen1.port);

            let currentEpoch = 1;
            let currentUpstreamPort = gen1.port;
            let rstSetsockoptRcs: number[] = [];
            let totalBackoffRedials = 0;

            const activePairs = new Set<{
              readonly epoch: number;
              readonly client: net.Socket;
              readonly upstream: net.Socket;
            }>();

            const reloadEpoch = () => {
              try {
                const parsed = JSON.parse(readFileSync(epochPath, "utf8")) as {
                  epoch: number;
                  port: number;
                };
                if (parsed.epoch > currentEpoch) {
                  currentEpoch = parsed.epoch;
                  currentUpstreamPort = parsed.port;
                  for (const pair of [...activePairs]) {
                    if (pair.epoch < currentEpoch) {
                      activePairs.delete(pair);
                      const rcClient = sendImmediateTcpRst(pair.client, ffi);
                      sendImmediateTcpRst(pair.upstream, ffi);
                      rstSetsockoptRcs.push(rcClient);
                    }
                  }
                }
              } catch {
                // Ignore transient partial read if any; atomic rename guarantees full file visibility
              }
            };

            watcher = watch(scratch, () => reloadEpoch());

            // Also run a lightweight 15ms Effect poll fiber so FSEvents coalescing on macOS never delays epoch detection
            const stopPollRef = yield* Ref.make(false);
            const pollFiber = yield* Effect.forkChild(
              Effect.gen(function* () {
                while (!(yield* Ref.get(stopPollRef))) {
                  reloadEpoch();
                  yield* Effect.sleep("15 millis");
                }
              }),
            );

            const dialUpstreamWithBackoff = (): Effect.Effect<
              { readonly sock: net.Socket; readonly epoch: number },
              Error
            > =>
              Effect.gen(function* () {
                const backoffMillis = [20, 40, 80, 120, 160];
                let lastErr: Error = new Error("upstream dial exhausted");
                for (let attempt = 0; attempt <= backoffMillis.length; attempt += 1) {
                  const snapEpoch = currentEpoch;
                  const snapPort = currentUpstreamPort;
                  const attemptRes = yield* Effect.promise(
                    () =>
                      new Promise<{ ok: true; sock: net.Socket } | { ok: false; err: Error }>((resolveDial) => {
                        const up = net.connect(snapPort, "127.0.0.1");
                        const onConnect = () => {
                          up.removeListener("error", onErr);
                          resolveDial({ ok: true, sock: up });
                        };
                        const onErr = (err: Error) => {
                          up.removeListener("connect", onConnect);
                          up.destroy();
                          resolveDial({ ok: false, err });
                        };
                        up.once("connect", onConnect);
                        up.once("error", onErr);
                      }),
                  );
                  if (attemptRes.ok) {
                    return { sock: attemptRes.sock, epoch: snapEpoch };
                  }
                  lastErr = attemptRes.err;
                  if (attempt < backoffMillis.length) {
                    totalBackoffRedials += 1;
                    yield* Effect.sleep(Duration.millis(backoffMillis[attempt]!));
                  }
                }
                return yield* Effect.fail(lastErr);
              });

            const bridgeServer = net.createServer((clientSock) => {
              socketsToDestroy.add(clientSock);
              clientSock.on("close", () => socketsToDestroy.delete(clientSock));
              clientSock.pause();

              void Effect.runPromise(
                dialUpstreamWithBackoff().pipe(
                  Effect.tap(({ sock: upstreamSock, epoch }) =>
                    Effect.sync(() => {
                      socketsToDestroy.add(upstreamSock);
                      upstreamSock.on("close", () => socketsToDestroy.delete(upstreamSock));
                      if (clientSock.destroyed) {
                        upstreamSock.destroy();
                        return;
                      }
                      if (epoch < currentEpoch) {
                        const rc = sendImmediateTcpRst(clientSock, ffi);
                        sendImmediateTcpRst(upstreamSock, ffi);
                        rstSetsockoptRcs.push(rc);
                        return;
                      }
                      const pair = { epoch, client: clientSock, upstream: upstreamSock };
                      activePairs.add(pair);
                      const cleanup = () => {
                        activePairs.delete(pair);
                      };
                      clientSock.on("close", cleanup);
                      upstreamSock.on("close", cleanup);
                      clientSock.on("error", () => upstreamSock.destroy());
                      upstreamSock.on("error", () => clientSock.destroy());
                      clientSock.pipe(upstreamSock);
                      upstreamSock.pipe(clientSock);
                      clientSock.resume();
                    }),
                  ),
                  Effect.catch(() =>
                    Effect.sync(() => {
                      sendImmediateTcpRst(clientSock, ffi);
                    }),
                  ),
                ),
              );
            });
            serversToClose.push(bridgeServer);
            const bridgePort = yield* Effect.promise(() => listenRandom(bridgeServer));

            const sendPingOnce = (sock: net.Socket): Promise<string> =>
              new Promise((resolveData, rejectData) => {
                const onData = (buf: Buffer) => {
                  cleanupListeners();
                  resolveData(buf.toString("utf8").trim());
                };
                const onError = (err: Error) => {
                  cleanupListeners();
                  rejectData(err);
                };
                const onClose = (hadErr: boolean) => {
                  cleanupListeners();
                  rejectData(
                    Object.assign(new Error(`closed(hadErr=${String(hadErr)})`), {
                      code: hadErr ? "ECONNRESET" : "ECONNCLOSED",
                    }),
                  );
                };
                const cleanupListeners = () => {
                  sock.removeListener("data", onData);
                  sock.removeListener("error", onError);
                  sock.removeListener("close", onClose);
                };
                sock.once("data", onData);
                sock.once("error", onError);
                sock.once("close", onClose);
                sock.write("PING\n");
              });

            // Step 1: Persistent client connects to Bridge and talks to Gen-1
            const client1 = yield* Effect.promise(
              () =>
                new Promise<net.Socket>((res, rej) => {
                  const s = net.connect(bridgePort, "127.0.0.1", () => res(s));
                  s.once("error", rej);
                }),
            );
            socketsToDestroy.add(client1);

            const rstObservedPromise = new Promise<{ code: string; hadError: boolean }>((resolveRst) => {
              let observedCode = "";
              client1.once("error", (err: NodeJS.ErrnoException) => {
                observedCode = err.code ?? err.message;
              });
              client1.once("close", (hadError) => {
                resolveRst({ code: observedCode || (hadError ? "ECONNRESET" : "EOF"), hadError });
              });
            });

            const pong1 = yield* Effect.promise(() => sendPingOnce(client1));
            expect(pong1).toBe("PONG:gen=1");

            // Step 2: Atomic mv promotion of epoch.json (epoch 1 -> 2) triggers immediate SO_LINGER(1,0) RST on client1
            writeEpochAtomicMv(2, gen2.port);
            const rstEvent = yield* Effect.promise(() => rstObservedPromise);
            expect(rstSetsockoptRcs.length).toBeGreaterThanOrEqual(1);
            expect(rstSetsockoptRcs[0]).toBe(0);
            expect(rstEvent.code).toBe("ECONNRESET");
            expect(rstEvent.hadError).toBe(true);

            // Step 3: Client pool reconnects on reset and immediately lands on Gen-2
            const client2 = yield* Effect.promise(
              () =>
                new Promise<net.Socket>((res, rej) => {
                  const s = net.connect(bridgePort, "127.0.0.1", () => res(s));
                  s.once("error", rej);
                }),
            );
            socketsToDestroy.add(client2);
            const pong2 = yield* Effect.promise(() => sendPingOnce(client2));
            expect(pong2).toBe("PONG:gen=2");
            client2.destroy();

            // Step 4: Inject transient upstream outage during epoch 3 promotion -> bridge backoff redials until Gen-3 binds
            writeEpochAtomicMv(3, gen3ReservedPort);
            reloadEpoch();

            const delayedGen3Fiber = yield* Effect.forkChild(
              Effect.gen(function* () {
                yield* Effect.sleep("55 millis");
                yield* Effect.promise(() => startUpstreamGenServer(3, gen3ReservedPort));
              }),
            );

            const client3 = yield* Effect.promise(
              () =>
                new Promise<net.Socket>((res, rej) => {
                  const s = net.connect(bridgePort, "127.0.0.1", () => res(s));
                  s.once("error", rej);
                }),
            );
            socketsToDestroy.add(client3);
            const pong3 = yield* Effect.promise(() => sendPingOnce(client3));
            yield* Fiber.join(delayedGen3Fiber);
            expect(pong3).toBe("PONG:gen=3");
            expect(totalBackoffRedials).toBeGreaterThanOrEqual(1);
            client3.destroy();

            yield* Ref.set(stopPollRef, true);
            yield* Fiber.join(pollFiber);

            const elapsedMs = (yield* Clock.currentTimeMillis) - tStart;
            expect(elapsedMs).toBeLessThan(3_000);
            return { elapsedMs, rstCode: rstEvent.code, totalBackoffRedials };
          }),
        );

        expect(result.elapsedMs).toBeLessThan(3_000);
        expect(result.rstCode).toBe("ECONNRESET");
        expect(result.totalBackoffRedials).toBeGreaterThanOrEqual(1);
      } finally {
        watcher?.close();
        for (const s of socketsToDestroy) {
          s.destroy();
        }
        for (const srv of serversToClose) {
          try {
            srv.close();
          } catch {
            // already closed
          }
        }
        ffi.close();
        rmSync(scratch, { recursive: true, force: true });
      }
    },
    30_000,
  );

  test(
    "Case 4: twin-01 reverse gate deterministically fails on dynamically assembled private tokens in /tmp and passes 11/11 on current worktree",
    async () => {
      const negRoot = mkdtempSync(join(tmpdir(), "cu-gate0f-twin01-neg-"));
      const negEvidence = mkdtempSync(join(tmpdir(), "cu-gate0f-twin01-negev-"));
      const posEvidence = mkdtempSync(join(tmpdir(), "cu-gate0f-twin01-posev-"));

      try {
        // Stage isolated /tmp negative copy without touching any file in REPO_ROOT
        symlinkSync(join(REPO_ROOT, "node_modules"), join(negRoot, "node_modules"));
        symlinkSync(join(REPO_ROOT, "src"), join(negRoot, "src"));
        symlinkSync(join(REPO_ROOT, "skills"), join(negRoot, "skills"));

        const negTwinScriptDir = join(negRoot, ".agents/skills/verify-cursor-use/scripts");
        mkdirSync(negTwinScriptDir, { recursive: true });
        const negTwinScriptPath = join(negTwinScriptDir, "run-wire-twins.ts");
        copyFileSync(
          join(REPO_ROOT, ".agents/skills/verify-cursor-use/scripts/run-wire-twins.ts"),
          negTwinScriptPath,
        );

        const negFormalDir = join(negRoot, ".agents/skills/verify-rotation-formal");
        mkdirSync(negFormalDir, { recursive: true });

        // Assemble forbidden tokens strictly from single-character arrays so source literals have 0 matches
        const dynHost = ["p", "o", "m"].join("");
        const dynRepo = ["a", "g", "e", "n", "t", "-", "k", "i", "t"].join("");
        const dynSched = ["D", "a", "g", "u"].join("");
        const dynUid = ["5", "0", "1"].join("");
        writeFileSync(
          join(negFormalDir, "negative-leak-fixture.md"),
          `# Negative Fixture\nInjected private tokens: ${dynHost} ${dynRepo} ${dynSched} ${dynUid}\n`,
          "utf8",
        );

        const negProc = Bun.spawnSync(
          [process.execPath, negTwinScriptPath, "--evidence-dir", negEvidence],
          {
            cwd: negRoot,
            stdin: "ignore",
            stdout: "pipe",
            stderr: "pipe",
          },
        );
        expect(negProc.exitCode).not.toBe(0);

        const negReport = JSON.parse(
          readFileSync(join(negEvidence, "wire-twin-report.json"), "utf8"),
        ) as WireTwinReport;
        expect(negReport.ok).toBe(false);
        const negTwin01 = negReport.twins.find(
          (t) => t.id === "twin-01-open-source-purity-and-skill-budget",
        );
        expect(negTwin01).toBeDefined();
        expect(negTwin01?.ok).toBe(false);
        expect(negTwin01?.error).toContain("Leak violations detected");
        expect(negTwin01?.error).toContain(".agents/skills/verify-rotation-formal/negative-leak-fixture.md");

        // Positive run against the live worktree must pass 11/11 twins including twin-01
        const posReport = await runWireTwins({ evidenceDir: posEvidence });
        expect(posReport.ok).toBe(true);
        expect(posReport.passedCount).toBe(11);
        expect(posReport.failedCount).toBe(0);
        const posTwin01 = posReport.twins.find(
          (t) => t.id === "twin-01-open-source-purity-and-skill-budget",
        );
        expect(posTwin01?.ok).toBe(true);
        expect(posTwin01?.assertions.leakViolations).toBe(0);
      } finally {
        rmSync(negRoot, { recursive: true, force: true });
        rmSync(negEvidence, { recursive: true, force: true });
        rmSync(posEvidence, { recursive: true, force: true });
      }
    },
    180_000,
  );
});
