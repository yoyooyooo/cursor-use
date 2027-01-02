import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate } from "node:timers";
import { BunServices } from "@effect/platform-bun";
import { Clock, Duration, Effect, Fiber, Layer, Ref, Stream } from "effect";
import { TestClock } from "effect/testing";
import { resolveNowMillis } from "../src/kernel/clock.ts";
import { Fault } from "../src/kernel/errors.ts";
import * as operations from "../src/modules/agents/operations.ts";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import {
  buildFencedPoolRenewScript,
  buildFencedWarmReleaseScript,
  ensurePoolSchema,
  makePoolStore,
  PoolStore,
  poolAcquire,
  poolRelease,
} from "../src/modules/pool/service.ts";
import { deriveRequestNonce, normalizeRequiredArtifactRelPath, VmTransport } from "../src/modules/vm/service.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { makeEnvConfigLayer } from "../src/platform/env-config.ts";
import { makeQuotaStore, QuotaStore } from "../src/platform/quota.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import { StateDb, type StateDbService, toSqliteFault } from "../src/platform/sqlite.ts";
import {
  buildRotationDeterministicLeaseId,
  buildRotationLaunchRequestId,
  poolReconcile,
  stepRotationGroup,
} from "../src/workflows/rotation.ts";

function assertValidPosixSyntax(script: string): void {
  const shRes = spawnSync("/bin/sh", ["-n"], { input: script, encoding: "utf8" });
  if (shRes.status !== 0) {
    throw new Error(`/bin/sh -n failed (${shRes.status}): ${shRes.stderr}\n${script}`);
  }
}

function runFiberWithTestClock<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  stepMs: number,
  maxSteps = 1200,
): Effect.Effect<A, E, R> {
  return Effect.gen(function* () {
    const done = yield* Ref.make(false);
    const fiber = yield* Effect.forkChild(effect.pipe(Effect.ensuring(Ref.set(done, true))));
    for (let i = 0; i < maxSteps; i += 1) {
      for (let y = 0; y < 6; y += 1) {
        yield* Effect.yieldNow;
        yield* Effect.promise(() => new Promise<void>((resolveTurn) => setImmediate(resolveTurn)));
        if (yield* Ref.get(done)) break;
      }
      if (yield* Ref.get(done)) break;
      yield* TestClock.adjust(Duration.millis(stepMs));
    }
    return yield* Fiber.join(fiber);
  });
}

type SimAgentRecord = {
  id: string;
  name: string;
  envName: string;
  status: string;
  archived: boolean;
  latestRunId?: string | undefined;
  runStatus: string;
  hostIp: string;
  nonce: string;
  artifacts: Array<{ path: string; sizeBytes: number }>;
};

function withIsolatedHome<A>(homeDir: string, fn: () => Promise<A>): Promise<A> {
  const prevHome = process.env.HOME;
  mkdirSync(homeDir, { recursive: true });
  process.env.HOME = homeDir;
  return fn().finally(() => {
    if (prevHome === undefined) {
      delete process.env.HOME;
    } else {
      process.env.HOME = prevHome;
    }
  });
}

function makePersistentFileStateDb(stateDir: string, db: Database): StateDbService {
  const migrated = new Set<string>();
  const brand = Symbol.for("cursor-use/StateDbInstance") as keyof StateDbService;
  const usingAt: StateDbService["usingAt"] = (errorMessage, schemaKey, ensureSchema, explicitNowMs, body) =>
    Effect.flatMap(resolveNowMillis(explicitNowMs), (nowMs) =>
      Effect.try({
        try: () => {
          if (!migrated.has(schemaKey)) {
            ensureSchema(db);
            migrated.add(schemaKey);
          }
          return body(db, nowMs);
        },
        catch: (err) => toSqliteFault(err, errorMessage),
      }),
    );
  const using: StateDbService["using"] = (errorMessage, schemaKey, ensureSchema, body) =>
    usingAt(errorMessage, schemaKey, ensureSchema, undefined, (handle) => body(handle));
  const writeTx: StateDbService["writeTx"] = (errorMessage, schemaKey, ensureSchema, body) =>
    using(errorMessage, schemaKey, ensureSchema, (handle) => handle.transaction(() => body(handle)).immediate());
  return {
    [brand]: true as never,
    stateDir,
    databasePath: join(stateDir, "state.sqlite"),
    isMemory: false,
    using,
    usingAt,
    writeTx,
  } as unknown as StateDbService;
}

function makeSimulatedCloudHarness(stateDir: string, sharedStateDb?: StateDbService) {
  const target = sharedStateDb ?? stateDir;
  const poolStore = makePoolStore(target);
  const receiptStore = makeReceiptStore(target);
  const quotaStore = makeQuotaStore(target);

  const agents = new Map<string, SimAgentRecord>();
  const notFoundAgentIds = new Set<string>();
  const onlinePeerIps = new Set<string>();
  const remoteLocks = new Map<string, { leaseId: string; ownerId: string; expiresAtEpoch: number }>();
  const remoteHolds = new Map<string, number>();
  const rejectRemoteLockExit17Hosts = new Set<string>();
  const customHealExitByHost = new Map<string, { exitCode: number; stdout?: string; stderr?: string }>();
  const failArchiveAgentIds = new Set<string>();
  const taintedReleaseHosts = new Set<string>();
  const unreachableSshHosts = new Set<string>();

  const apiCalls: Array<{ method: string; path: string; body?: unknown }> = [];
  const sshCalls: Array<{ host: string; user: string; cmd: string }> = [];
  let hostSeq = 10;
  let runSeq = 1;
  let latestReadyEvent: { agentId: string; hostIp: string; nonce: string } | undefined;
  let nextPostAgentFailure: Fault | undefined;
  let cancelRunCalls = 0;
  let postAgentCalls = 0;
  let archiveCalls = 0;

  const allocateIp = (): string => {
    hostSeq += 1;
    const third = Math.floor(hostSeq / 250) + 10;
    const fourth = (hostSeq % 250) + 1;
    return `100.64.${third}.${fourth}`;
  };

  const extractPromptNonce = (text: string): string => {
    const m = text.match(/'"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"'/i);
    return m?.[1] ?? "00000000-0000-0000-0000-000000000000";
  };

  const apiLayer = Layer.succeed(CursorApi, {
    request: (method, path, body) =>
      Effect.gen(function* () {
        apiCalls.push({ method, path, body });
        const nowEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000);

        if (method === "GET" && path === "/v1/me") {
          return { userId: "u-test", apiKeyName: "rotation-test" };
        }
        if (method === "GET" && path === "/v1/models") {
          const fastSlowVariants = [
            { params: [{ id: "fast", value: "false" }], isDefault: true },
            { params: [{ id: "fast", value: "true" }] },
          ];
          const effortVariants = [
            { params: [{ id: "reasoning_effort", value: "low" }], isDefault: true },
            { params: [{ id: "reasoning_effort", value: "high" }] },
          ];
          return {
            items: [
              { id: "composer-2.5", variants: fastSlowVariants },
              { id: "claude-haiku-5-5", variants: effortVariants },
              { id: "gpt-6-luna", variants: effortVariants },
            ],
          };
        }
        if (method === "POST" && path === "/v1/agents") {
          postAgentCalls += 1;
          if (nextPostAgentFailure) {
            const err = nextPostAgentFailure;
            nextPostAgentFailure = undefined;
            return yield* Effect.fail(err);
          }
          const payload = body as {
            agentId: string;
            name?: string;
            env?: { name?: string };
            prompt?: { text?: string };
          };
          const runId = `run-rot-${runSeq++}`;
          const hostIp = allocateIp();
          const nonce = extractPromptNonce(payload.prompt?.text ?? "");
          const rec: SimAgentRecord = {
            id: payload.agentId,
            name: payload.name ?? "pool-vm",
            envName: payload.env?.name ?? "env-linux",
            status: "RUNNING",
            archived: false,
            latestRunId: runId,
            runStatus: "RUNNING",
            hostIp,
            nonce,
            artifacts: [],
          };
          agents.set(rec.id, rec);
          onlinePeerIps.add(hostIp);
          remoteHolds.set(hostIp, nowEpoch + 84_600);
          latestReadyEvent = { agentId: rec.id, hostIp, nonce };
          return {
            agent: {
              id: rec.id,
              name: rec.name,
              status: rec.status,
              latestRunId: runId,
              env: { type: "cloud", name: rec.envName },
              repos: [],
            },
            run: { id: runId, agentId: rec.id, status: rec.runStatus },
          };
        }
        if (method === "POST" && path.endsWith("/runs") && path.startsWith("/v1/agents/")) {
          const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/runs".length));
          const rec = agents.get(id);
          if (!rec || notFoundAgentIds.has(id)) {
            return yield* Effect.fail(new Fault({ code: "NOT_FOUND", status: 404, message: `Agent ${id} not found` }));
          }
          const payload = body as { prompt?: { text?: string } };
          const runId = `run-wake-${runSeq++}`;
          rec.latestRunId = runId;
          rec.status = "RUNNING";
          rec.runStatus = "RUNNING";
          rec.nonce = extractPromptNonce(payload.prompt?.text ?? "");
          onlinePeerIps.add(rec.hostIp);
          remoteHolds.set(rec.hostIp, nowEpoch + 84_600);
          latestReadyEvent = { agentId: rec.id, hostIp: rec.hostIp, nonce: rec.nonce };
          return { run: { id: runId, agentId: rec.id, status: rec.runStatus } };
        }
        if (method === "POST" && path.endsWith("/archive") && path.startsWith("/v1/agents/")) {
          const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/archive".length));
          archiveCalls += 1;
          if (failArchiveAgentIds.has(id)) {
            return yield* Effect.fail(new Fault({ code: "UPSTREAM_UNAVAILABLE", status: 503, message: "archive temporarily unavailable" }));
          }
          const rec = agents.get(id);
          if (rec) {
            rec.archived = true;
            rec.status = "ARCHIVED";
            onlinePeerIps.delete(rec.hostIp);
          }
          return { id, status: "ARCHIVED" };
        }
        if (method === "POST" && path.endsWith("/unarchive") && path.startsWith("/v1/agents/")) {
          const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/unarchive".length));
          const rec = agents.get(id);
          if (rec) {
            rec.archived = false;
            rec.status = "IDLE";
          }
          return { id, status: "IDLE" };
        }
        if (method === "GET" && path.startsWith("/v1/agents/") && !path.slice("/v1/agents/".length).includes("/")) {
          const id = decodeURIComponent(path.slice("/v1/agents/".length));
          if (notFoundAgentIds.has(id) || !agents.has(id)) {
            return yield* Effect.fail(new Fault({ code: "NOT_FOUND", status: 404, message: `Agent ${id} not found` }));
          }
          const rec = agents.get(id)!;
          return {
            id: rec.id,
            name: rec.name,
            status: rec.status,
            archived: rec.archived,
            ...(rec.latestRunId ? { latestRunId: rec.latestRunId } : {}),
            env: { type: "cloud", name: rec.envName },
            repos: [],
          };
        }
        if (method === "GET" && path.includes("/runs/") && !path.endsWith("/stream")) {
          const [, rest = ""] = path.split("/v1/agents/");
          const [agPart = "", runPart = ""] = rest.split("/runs/");
          const agId = decodeURIComponent(agPart);
          const rId = decodeURIComponent(runPart);
          const rec = agents.get(agId);
          if (!rec || notFoundAgentIds.has(agId)) {
            return yield* Effect.fail(new Fault({ code: "NOT_FOUND", status: 404, message: `Run ${rId} not found` }));
          }
          return {
            id: rId,
            agentId: agId,
            status: rec.runStatus,
            result: rec.runStatus === "FINISHED" ? "hold completed" : null,
          };
        }
        if (method === "POST" && path.endsWith("/cancel") && path.includes("/runs/")) {
          cancelRunCalls += 1;
          const [, rest = ""] = path.split("/v1/agents/");
          const [agPart = "", tail = ""] = rest.split("/runs/");
          const agId = decodeURIComponent(agPart);
          const rId = decodeURIComponent(tail.slice(0, -"/cancel".length));
          const rec = agents.get(agId);
          if (rec) {
            rec.runStatus = "CANCELLED";
            rec.status = "IDLE";
          }
          return { id: rId };
        }
        if (method === "GET" && path.includes("/usage")) {
          return {
            totalUsage: { inputTokens: 100, outputTokens: 20, totalTokens: 120 },
            cost: { rawCostCents: 0.01, chargedCents: 0 },
          };
        }
        if (method === "GET" && path.endsWith("/artifacts")) {
          const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/artifacts".length));
          const rec = agents.get(id);
          return { items: rec?.artifacts ?? [] };
        }
        return yield* Effect.fail(new Fault({ code: "UNEXPECTED_API", message: `Unhandled ${method} ${path}` }));
      }),
    events: (streamPath) =>
      Stream.unwrap(
        Effect.gen(function* () {
          const agentId = streamPath.startsWith("/v1/agents/")
            ? decodeURIComponent(streamPath.slice("/v1/agents/".length).split("/")[0] ?? streamPath)
            : streamPath;
          const nowEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000);
          const rec = agents.get(agentId);
          const hostIp = rec?.hostIp ?? latestReadyEvent?.hostIp ?? "100.64.10.1";
          const nonce = rec?.nonce ?? latestReadyEvent?.nonce ?? "00000000-0000-0000-0000-000000000000";
          const expEpoch = remoteHolds.get(hostIp) ?? (nowEpoch + 84_600);
          const readyLine = `CURSOR_USE_VM_READY ${JSON.stringify({
            version: 1,
            nonce,
            agentId,
            host: hostIp,
            hostname: `vm-${agentId.slice(3, 11)}`,
            user: "ubuntu",
            startedAtEpoch: nowEpoch,
            expiresAtEpoch: expEpoch,
            ttlSeconds: 84_600,
          })}`;
          return Stream.fromIterable([{ event: "tool_call", id: "ev-1", data: { output: readyLine } }]);
        }),
      ),
  });

  const vmLayer = Layer.succeed(VmTransport, {
    tailscalePeers: () =>
      Effect.sync(() =>
        [...agents.values()]
          .filter((a) => onlinePeerIps.has(a.hostIp))
          .map((a) => ({
            ip: a.hostIp,
            hostName: a.name,
            dnsName: `${a.name}.example.ts.net`,
            online: true,
            tags: ["tag:cursor-cloud"],
          })),
      ),
    sshExec: (req) =>
      Effect.gen(function* () {
        sshCalls.push({ host: req.host, user: req.user, cmd: req.remoteCommand });
        if (unreachableSshHosts.has(req.host)) {
          return { exitCode: 255, stdout: "", stderr: "Connection timed out" };
        }
        const nowEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000);
        const ag = [...agents.values()].find((a) => a.hostIp === req.host);

        // 1. buildPoolSlotHealScript
        if (req.remoteCommand.includes("POOL_SLOT_READY")) {
          const customExit = customHealExitByHost.get(req.host);
          if (customExit) {
            return {
              exitCode: customExit.exitCode,
              stdout: customExit.stdout ?? "",
              stderr: customExit.stderr ?? "",
            };
          }
          if (rejectRemoteLockExit17Hosts.has(req.host)) {
            return { exitCode: 17, stdout: "", stderr: "" };
          }
          const leaseMatch = req.remoteCommand.match(/"(sys-rot:[^"]+|lease_[^"]+)"/);
          const expMatch = req.remoteCommand.match(/"(\d{9,})"\s*>\s*"\$HOME\/\.cursor-use\/lock\.tmp/);
          const existing = remoteLocks.get(req.host);
          const reqLeaseId = leaseMatch?.[1] ?? "lease_sim";
          if (existing && existing.leaseId !== reqLeaseId && existing.expiresAtEpoch > nowEpoch) {
            return { exitCode: 17, stdout: "", stderr: "" };
          }
          const newExp = expMatch?.[1] ? Number(expMatch[1]) : nowEpoch + 3600;
          remoteLocks.set(req.host, { leaseId: reqLeaseId, ownerId: "sim", expiresAtEpoch: newExp });
          remoteHolds.set(req.host, Math.max(remoteHolds.get(req.host) ?? 0, newExp));
          return { exitCode: 0, stdout: "POOL_SLOT_READY HOLD_EXTENDED\n", stderr: "" };
        }

        // 2. buildFencedTeardownPrecheckScript
        if (
          req.remoteCommand.includes("LOCK_CLEAR")
          || (req.remoteCommand.includes('rm -f "$HOME/.cursor-use/lock"') && !req.remoteCommand.includes("SLOT_TAINTED"))
        ) {
          const existing = remoteLocks.get(req.host);
          if (existing && existing.expiresAtEpoch > nowEpoch && !req.remoteCommand.includes(existing.leaseId)) {
            return { exitCode: 0, stdout: "LOCK_OWNED_BY_OTHER\n", stderr: "" };
          }
          remoteLocks.delete(req.host);
          return { exitCode: 0, stdout: "LOCK_CLEAR\n", stderr: "" };
        }

        // 3. buildFencedWarmReleaseScript
        if (req.remoteCommand.includes("SLOT_TAINTED") && req.remoteCommand.includes("HOLD_CONFIRMED")) {
          if (taintedReleaseHosts.has(req.host)) {
            remoteLocks.delete(req.host);
            return { exitCode: 0, stdout: "SLOT_TAINTED\n", stderr: "" };
          }
          remoteLocks.delete(req.host);
          return { exitCode: 0, stdout: "HOLD_CONFIRMED\n", stderr: "" };
        }

        // 4. buildFencedPoolRenewScript
        if (req.remoteCommand.includes("RENEWED_LEASED")) {
          return { exitCode: 0, stdout: `RENEWED_LEASED ${nowEpoch + 1800}\n`, stderr: "" };
        }
        if (req.remoteCommand.includes("RENEWED_IDLE")) {
          return { exitCode: 0, stdout: `RENEWED_IDLE ${nowEpoch + 1800}\n`, stderr: "" };
        }

        // 5. Dirty worktree gate on vmDownCore
        if (req.remoteCommand.includes("git status --porcelain")) {
          return { exitCode: 0, stdout: "", stderr: "" };
        }

        // 6. buildIdleReleaseRemoteCommand on vmDownCore (removes /tmp/cursor-use-lease.expires)
        if (req.remoteCommand.includes("rm -f /tmp/cursor-use-lease.expires")) {
          remoteHolds.set(req.host, 0);
          if (ag && ag.runStatus === "RUNNING") {
            ag.runStatus = "FINISHED";
            ag.status = "FINISHED";
          }
          return { exitCode: 0, stdout: "RELEASED\n", stderr: "" };
        }

        // 7. stampVmLeaseOverSsh
        if (req.remoteCommand.includes("base64 -d") && req.remoteCommand.includes("/tmp/cursor-use-lease.json")) {
          const exp = nowEpoch + 84_600;
          remoteHolds.set(req.host, exp);
          return {
            exitCode: 0,
            stdout: `NOW=${nowEpoch}\nEXP=${exp}\nHOST=${ag?.name ?? "cursor-vm"}\nRSYNC=1\n`,
            stderr: "",
          };
        }

        // 8. Probe script
        const holdExp = remoteHolds.get(req.host) ?? (nowEpoch + 84_600);
        const metaJson = JSON.stringify({
          version: 1,
          nonce: ag?.nonce ?? "00000000-0000-0000-0000-000000000000",
          agentId: ag?.id ?? "bc-sim",
          host: req.host,
          hostname: ag?.name ?? "cursor-vm",
          user: "ubuntu",
          startedAtEpoch: nowEpoch,
          expiresAtEpoch: holdExp,
          ttlSeconds: 84_600,
          ...(ag?.name ? { vmName: ag.name } : {}),
        });
        return {
          exitCode: 0,
          stdout: `NOW=${nowEpoch}\nHOST=${ag?.name ?? "cursor-vm"}\nRSYNC=1\nEXP=${holdExp > 0 ? holdExp : ""}\n---JSON---\n${metaJson}\n---CURSOR_USE_PERSIST_JSON---\n${metaJson}\n`,
          stderr: "",
        };
      }),
    hasLocalBinary: () => Effect.succeed(true),
    rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
    scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
    sshInteractive: () => Effect.succeed(0),
    isInteractiveTty: () => false,
  });

  const makeLayer = (apiKey: string | null = "crsr_test_rotation_key") =>
    Layer.mergeAll(
      BunServices.layer,
      makeEnvConfigLayer({
        HOME: stateDir,
        ...(apiKey ? { CURSOR_API_KEY: apiKey } : {}),
      }),
      apiLayer,
      vmLayer,
      Layer.succeed(ArtifactDownloader, {
        download: () => Effect.fail(new Fault({ code: "UNUSED", message: "unused" })),
      }),
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(QuotaStore, quotaStore),
      Layer.succeed(PoolStore, poolStore),
      ...(sharedStateDb ? [Layer.succeed(StateDb, sharedStateDb)] : []),
    );

  return {
    poolStore,
    receiptStore,
    quotaStore,
    agents,
    notFoundAgentIds,
    onlinePeerIps,
    remoteLocks,
    remoteHolds,
    rejectRemoteLockExit17Hosts,
    customHealExitByHost,
    failArchiveAgentIds,
    taintedReleaseHosts,
    unreachableSshHosts,
    apiCalls,
    sshCalls,
    allocateIp,
    setNextPostAgentFailure: (f: Fault | undefined) => {
      nextPostAgentFailure = f;
    },
    getCounts: () => ({ cancelRunCalls, postAgentCalls, archiveCalls }),
    makeLayer,
  };
}

describe("AH-1967 cross-slot make-before-break rotation kernel, 12-step schema migration & re-entrant 1800s archive", () => {
  test("ensurePoolSchema 12-step new_pool_slots rebuild losslessly upgrades legacy 19-column and 22-column pool_slots with foreign-key integrity and hot-path idempotency", () => {
    // 1. Legacy 19-column `v0.9.0` schema + active `pool_leases` child FK row
    const db19 = new Database(":memory:");
    try {
      db19.exec("PRAGMA foreign_keys = ON;");
      db19.exec(`
        CREATE TABLE pool_slots (
          slot_id TEXT PRIMARY KEY,
          agent_id TEXT NOT NULL UNIQUE,
          vm_name TEXT,
          env_name TEXT NOT NULL,
          platform TEXT NOT NULL CHECK (platform IN ('linux', 'macos', 'windows')),
          hibernate_semantics TEXT NOT NULL CHECK (hibernate_semantics IN ('ram_and_disk', 'disk_only')),
          state TEXT NOT NULL CHECK (state IN ('HOT_IDLE', 'IDLE_WARM', 'LEASED', 'FROZEN', 'ARCHIVED', 'DEAD')),
          host TEXT,
          dns_name TEXT,
          ssh_user TEXT NOT NULL,
          ephemeral_root TEXT NOT NULL,
          repos_root TEXT NOT NULL,
          sync_driver TEXT NOT NULL CHECK (sync_driver IN ('rsync', 'scp', 'artifacts')),
          freeze_stage TEXT,
          vm_lease_expires_at_ms INTEGER,
          idle_since_ms INTEGER,
          last_probed_at_ms INTEGER,
          last_error TEXT,
          updated_at TEXT NOT NULL
        );
        CREATE TABLE pool_leases (
          lease_id TEXT PRIMARY KEY,
          slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id) ON DELETE CASCADE,
          agent_id TEXT NOT NULL,
          request_id TEXT NOT NULL UNIQUE,
          owner_id TEXT NOT NULL,
          priority TEXT NOT NULL DEFAULT 'normal',
          preempted INTEGER NOT NULL DEFAULT 0,
          keep_warm_seconds INTEGER NOT NULL,
          acquired_at_ms INTEGER NOT NULL,
          expires_at_ms INTEGER NOT NULL,
          released_at_ms INTEGER,
          release_reason TEXT,
          descriptor_json TEXT
        );
        INSERT INTO pool_slots VALUES (
          'slot-leg19', 'bc-leg19000-1111-2222-3333-444444444444', 'pool-legacy-19', 'env-linux',
          'linux', 'ram_and_disk', 'LEASED', '100.64.9.19', 'leg19.example.ts.net', 'ubuntu',
          '/dev/shm/slot', '/workspace', 'rsync', 'LOCKED', 1800000900000, NULL, 1800000000000, NULL, '2026-12-01T00:00:00.000Z'
        );
        INSERT INTO pool_leases VALUES (
          'lease_leg19', 'slot-leg19', 'bc-leg19000-1111-2222-3333-444444444444', 'req-leg19',
          'legacy-owner', 'high', 0, 900, 1800000000000, 1800000900000, NULL, NULL, NULL
        );
      `);
      expect(db19.query("PRAGMA table_info(pool_slots)").all()).toHaveLength(19);

      ensurePoolSchema(db19);

      expect(db19.query<{ foreign_keys: number }, []>("PRAGMA foreign_keys").get()?.foreign_keys).toBe(1);
      expect(db19.query("PRAGMA foreign_key_check").all()).toEqual([]);

      const colsAfter19 = db19.query<{ name: string }, []>("PRAGMA table_info(pool_slots)").all().map((c) => c.name);
      expect(colsAfter19).toHaveLength(23);
      expect(colsAfter19).toContain("last_affinity_key");
      expect(colsAfter19).toContain("enrolled");
      expect(colsAfter19).toContain("epoch_started_at_ms");
      expect(colsAfter19).toContain("quota_lane");

      // Verify pool_leases DDL never got rewritten to "old_pool_slots"
      const leasesDdl = db19.query<{ sql: string }, []>(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'pool_leases'",
      ).get()?.sql ?? "";
      expect(leasesDdl).toContain("pool_slots");
      expect(leasesDdl).not.toContain("old_pool_slots");

      const pickupIdxDdl = db19.query<{ sql: string }, []>(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_pool_slots_pickup'",
      ).get()?.sql ?? "";
      expect(pickupIdxDdl).toContain("quota_lane");

      const migratedRow19 = db19.query<{ slot_id: string; state: string; quota_lane: string; enrolled: number }, []>(
        "SELECT slot_id, state, quota_lane, enrolled FROM pool_slots WHERE slot_id = 'slot-leg19'",
      ).get();
      expect(migratedRow19).toEqual({
        slot_id: "slot-leg19",
        state: "LEASED",
        quota_lane: "standard",
        enrolled: 0,
      });

      // All 3 draining states accepted by expanded 9-state CHECK; invalid state still rejected
      for (const drainingState of ["ARCHIVING", "ARCHIVE_PENDING", "EVICTING"] as const) {
        db19.query("UPDATE pool_slots SET state = ? WHERE slot_id = 'slot-leg19'").run(drainingState);
      }
      expect(() =>
        db19.query("UPDATE pool_slots SET state = 'INVALID_STATE' WHERE slot_id = 'slot-leg19'").run(),
      ).toThrow();
    } finally {
      db19.close();
    }

    // 2. Legacy 22-column `v0.13.x` schema + 7-column `pool_reservations` + hot-path zero-write idempotency
    const sandbox = mkdtempSync(join(tmpdir(), "cu-schema22-"));
    try {
      const fileDbPath = join(sandbox, "legacy22.sqlite");
      const db22 = new Database(fileDbPath, { create: true });
      try {
        db22.exec("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;");
        db22.exec(`
          CREATE TABLE pool_slots (
            slot_id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL UNIQUE,
            vm_name TEXT,
            env_name TEXT NOT NULL,
            platform TEXT NOT NULL CHECK (platform IN ('linux', 'macos', 'windows')),
            hibernate_semantics TEXT NOT NULL CHECK (hibernate_semantics IN ('ram_and_disk', 'disk_only')),
            state TEXT NOT NULL CHECK (state IN ('HOT_IDLE', 'IDLE_WARM', 'LEASED', 'FROZEN', 'ARCHIVED', 'DEAD')),
            host TEXT,
            dns_name TEXT,
            ssh_user TEXT NOT NULL,
            ephemeral_root TEXT NOT NULL,
            repos_root TEXT NOT NULL,
            sync_driver TEXT NOT NULL CHECK (sync_driver IN ('rsync', 'scp', 'artifacts')),
            freeze_stage TEXT,
            vm_lease_expires_at_ms INTEGER,
            idle_since_ms INTEGER,
            last_probed_at_ms INTEGER,
            last_error TEXT,
            last_affinity_key TEXT,
            enrolled INTEGER NOT NULL DEFAULT 0,
            epoch_started_at_ms INTEGER,
            updated_at TEXT NOT NULL
          );
          CREATE TABLE pool_reservations (
            request_id TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            env_name TEXT NOT NULL,
            vm_name TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL,
            uncertain INTEGER NOT NULL DEFAULT 0
          );
          INSERT INTO pool_slots VALUES (
            'slot-leg22', 'bc-leg22000-1111-2222-3333-444444444444', 'pool-legacy-22', 'env-linux',
            'linux', 'ram_and_disk', 'HOT_IDLE', '100.64.9.22', 'leg22.example.ts.net', 'ubuntu',
            '/dev/shm/slot', '/workspace', 'rsync', 'HOT_IDLE', 1800000900000, 1800000100000, 1800000200000, NULL,
            'affinity-repo-x', 1, 1799990000000, '2026-12-20T00:00:00.000Z'
          );
          INSERT INTO pool_reservations VALUES (
            'res-leg22', 'owner-22', 'env-linux', 'pool-res-22', 1800000000000, 1800000600000, 0
          );
        `);
        expect(db22.query("PRAGMA table_info(pool_slots)").all()).toHaveLength(22);

        ensurePoolSchema(db22);

        const migrated22 = db22.query<{
          last_affinity_key: string;
          enrolled: number;
          epoch_started_at_ms: number;
          quota_lane: string;
        }, []>(
          "SELECT last_affinity_key, enrolled, epoch_started_at_ms, quota_lane FROM pool_slots WHERE slot_id = 'slot-leg22'",
        ).get();
        expect(migrated22).toEqual({
          last_affinity_key: "affinity-repo-x",
          enrolled: 1,
          epoch_started_at_ms: 1799990000000,
          quota_lane: "standard",
        });
        const res22 = db22.query<{ quota_lane: string }, []>(
          "SELECT quota_lane FROM pool_reservations WHERE request_id = 'res-leg22'",
        ).get();
        expect(res22?.quota_lane).toBe("standard");
        expect(
          db22.query<{ name: string }, []>(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'pool_rotation_groups'",
          ).get()?.name,
        ).toBe("pool_rotation_groups");

        // Hot-path idempotency: second call executes zero write transactions
        const totalChangesBefore = db22.query<{ c: number }, []>("SELECT total_changes() AS c").get()!.c;
        ensurePoolSchema(db22);
        const totalChangesAfter = db22.query<{ c: number }, []>("SELECT total_changes() AS c").get()!.c;
        expect(totalChangesAfter).toBe(totalChangesBefore);
      } finally {
        db22.close();
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("unidirectional draining states (ARCHIVING, ARCHIVE_PENDING, EVICTING) resist passive discovery and reapInline resurrection, while wake-fail, --warm-only, SLOT_TAINTED, and poolReconcile obey retirement state transitions", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-draining-unidir-"));
    try {
      await withIsolatedHome(join(sandbox, "home"), async () => {
        const nowMs = 1_800_000_000_000;
        const harness = makeSimulatedCloudHarness(join(sandbox, "state"));
        const { poolStore } = harness;

        // 1. Seed slots in ARCHIVING (via active lease + beginLeaseTeardown), ARCHIVE_PENDING, and EVICTING
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: "slot-archiving",
            agentId: "bc-archv001-1111-2222-3333-444444444444",
            vmName: "pool-env-archiving",
            envName: "env-linux",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: "100.64.20.1",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
        const claimedArch = await Effect.runPromise(
          poolStore.claimWarmSlots({
            envName: "env-linux",
            count: 1,
            requestIdPrefix: "arch-claim",
            ownerId: "rot-worker",
            priority: "high",
            ttlSeconds: 60,
            keepWarmSeconds: 60,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        const archLeaseId = claimedArch.claimed[0]!.lease.leaseId;
        await Effect.runPromise(
          poolStore.beginLeaseTeardown({
            leaseId: archLeaseId,
            archive: true,
            holdDurationMs: 60_000,
            nowMs,
          }),
        );

        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: "slot-pending",
            agentId: "bc-pend0001-1111-2222-3333-444444444444",
            vmName: "pool-env-pending",
            envName: "env-linux",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "ARCHIVE_PENDING",
            host: "100.64.20.2",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: "slot-evicting",
            agentId: "bc-evict001-1111-2222-3333-444444444444",
            vmName: "pool-env-evicting",
            envName: "env-linux",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "EVICTING",
            host: "100.64.20.3",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );

        // Passive discovery and reapExpiredLeases well past TTL (+120_000ms) NEVER resurrect draining states or reap ARCHIVING lease!
        for (const [slotId, agentId] of [
          ["slot-archiving", "bc-archv001-1111-2222-3333-444444444444"],
          ["slot-pending", "bc-pend0001-1111-2222-3333-444444444444"],
          ["slot-evicting", "bc-evict001-1111-2222-3333-444444444444"],
        ] as const) {
          await Effect.runPromise(
            poolStore.discoverSlot({
              externallyLeased: false,
              slot: {
                slotId,
                agentId,
                vmName: `pool-${slotId}`,
                envName: "env-linux",
                platform: "linux",
                hibernateSemantics: "ram_and_disk",
                state: "HOT_IDLE",
                host: "100.64.20.99",
                sshUser: "ubuntu",
                ephemeralRoot: "/dev/shm/cursor-slot",
                reposRoot: "/workspace",
                syncDriver: "rsync",
                updatedAt: new Date(nowMs + 120_000).toISOString(),
              },
            }),
          );
        }
        const reaped = await Effect.runPromise(poolStore.reapExpiredLeases(nowMs + 120_000));
        expect(reaped).toBe(0);

        const afterReapSlots = await Effect.runPromise(poolStore.listSlots({ nowMs: nowMs + 120_000 }));
        expect(afterReapSlots.find((s) => s.slotId === "slot-archiving")?.state).toBe("ARCHIVING");
        expect(afterReapSlots.find((s) => s.slotId === "slot-pending")?.state).toBe("ARCHIVE_PENDING");
        expect(afterReapSlots.find((s) => s.slotId === "slot-evicting")?.state).toBe("EVICTING");
        const archLeaseAfter = await Effect.runPromise(poolStore.findLeaseById(archLeaseId));
        expect(archLeaseAfter?.releasedAtMs).toBeUndefined();

        // 2. --warm-only SSH probe failure degrades slot to FROZEN (not ARCHIVE_PENDING), whereas full wake failure transitions to ARCHIVE_PENDING
        const brokenIp = "100.64.20.50";
        harness.unreachableSshHosts.add(brokenIp);
        harness.notFoundAgentIds.add("bc-wakefail1-1111-2222-3333-444444444444");
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: "slot-wakefail",
            agentId: "bc-wakefail1-1111-2222-3333-444444444444",
            vmName: "pool-env-wakefail",
            envName: "env-wake",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "IDLE_WARM",
            host: brokenIp,
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            vmLeaseExpiresAtMs: nowMs + 600_000,
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );

        await expect(
          Effect.runPromise(
            poolAcquire({
              env: "env-wake",
              warmOnly: true,
              min: 1,
              max: 1,
            }).pipe(Effect.provide(harness.makeLayer(null))),
          ),
        ).rejects.toMatchObject({ code: "POOL_WAKE_FAILED" });
        const afterWarmOnlyFail = await Effect.runPromise(poolStore.listSlots({ envName: "env-wake", nowMs }));
        expect(afterWarmOnlyFail[0]?.state).toBe("FROZEN");

        // Now non-warm-only acquire attempts Cloud API wake -> 404 failure -> marks slot ARCHIVE_PENDING
        harness.setNextPostAgentFailure(new Fault({ code: "NOT_FOUND", status: 404, message: "cold blocked for test" }));
        await expect(
          Effect.runPromise(
            poolAcquire({
              env: "env-wake",
              min: 1,
              max: 1,
            }).pipe(Effect.provide(harness.makeLayer("crsr_wake_key"))),
          ),
        ).rejects.toBeDefined();
        const afterWake404 = await Effect.runPromise(poolStore.listSlots({ envName: "env-wake", nowMs }));
        expect(afterWake404.find((s) => s.slotId === "slot-wakefail")?.state).toBe("ARCHIVE_PENDING");

        // Seed another tainted slot to test keyless SLOT_TAINTED -> ARCHIVE_PENDING -> poolReconcile retirement!
        const taintIp = "100.64.20.60";
        harness.taintedReleaseHosts.add(taintIp);
        harness.agents.set("bc-tainted01-1111-2222-3333-444444444444", {
          id: "bc-tainted01-1111-2222-3333-444444444444",
          name: "pool-env-tainted",
          envName: "env-taint",
          status: "RUNNING",
          archived: false,
          latestRunId: "run-taint-1",
          runStatus: "RUNNING",
          hostIp: taintIp,
          nonce: "00000000-0000-0000-0000-000000000000",
          artifacts: [],
        });
        await Effect.runPromise(
          poolStore.upsertSlot({
            slotId: "slot-tainted",
            agentId: "bc-tainted01-1111-2222-3333-444444444444",
            vmName: "pool-env-tainted",
            envName: "env-taint",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: taintIp,
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            vmLeaseExpiresAtMs: nowMs + 600_000,
            updatedAt: new Date(nowMs).toISOString(),
          }),
        );
        const taintClaim = await Effect.runPromise(
          poolStore.claimWarmSlots({
            envName: "env-taint",
            count: 1,
            requestIdPrefix: "taint-req",
            ownerId: "taint-user",
            priority: "normal",
            ttlSeconds: 600,
            keepWarmSeconds: 600,
            maxActiveVms: 18,
            nowMs,
          }),
        );
        const keylessRel = await Effect.runPromise(
          poolRelease({
            leaseId: taintClaim.claimed[0]!.lease.leaseId,
            keepWarm: "5m",
            __bypassDelegationProxy: true,
          }).pipe(Effect.provide(harness.makeLayer(null))),
        );
        expect(keylessRel.items[0]?.action).toBe("archive-pending-tainted");
        expect(
          (await Effect.runPromise(poolStore.listSlots({ envName: "env-taint", nowMs })))[0]?.state,
        ).toBe("ARCHIVE_PENDING");

        // Keyless poolReconcile defers ARCHIVE_PENDING; keyed poolReconcile archives it to ARCHIVED
        const recKeyless = await Effect.runPromise(
          poolReconcile({ env: "env-taint", keylessOnly: true, nowMs }).pipe(
            Effect.provide(harness.makeLayer("crsr_key_present_but_keyless_flag")),
          ),
        );
        expect(recKeyless.keylessOnly).toBe(true);
        expect(recKeyless.deferredArchivePendingCount).toBe(1);
        expect(recKeyless.retiredArchivePendingCount).toBe(0);

        const recKeyed = await Effect.runPromise(
          poolReconcile({ env: "env-taint", keylessOnly: false, nowMs }).pipe(
            Effect.provide(harness.makeLayer("crsr_key_for_reconcile")),
          ),
        );
        expect(recKeyed.retiredArchivePendingCount).toBe(1);
        expect(recKeyed.deferredArchivePendingCount).toBe(0);
        expect(
          (await Effect.runPromise(poolStore.listSlots({ envName: "env-taint", nowMs })))[0]?.state,
        ).toBe("ARCHIVED");
      });
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("buildFencedPoolRenewScript and buildFencedWarmReleaseScript enforce .lock.guard _CU_GUARD_HELD dual-branch SSH renewal and stale guard race safety in real POSIX /bin/sh", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-lock-guard-sh-"));
    try {
      const fakeHome = join(sandbox, "home");
      const fakeTmp = join(sandbox, "tmp");
      mkdirSync(fakeHome, { recursive: true });
      mkdirSync(fakeTmp, { recursive: true });
      const holdFile = join(fakeTmp, "cursor-use-lease.expires");
      const lockFile = join(fakeHome, ".cursor-use", "lock");
      const guardDir = join(fakeHome, ".cursor-use", ".lock.guard");

      const rewriteTmpHold = (rawScript: string): string => {
        assertValidPosixSyntax(rawScript);
        return rawScript.replaceAll("/tmp/cursor-use-lease.expires", holdFile);
      };
      const runSh = (script: string) =>
        spawnSync("/bin/sh", ["-c", script], {
          env: { HOME: fakeHome, PATH: "/usr/bin:/bin" },
          encoding: "utf8",
        });

      const nowSec = Math.floor(Date.now() / 1000);

      // 1. Leased renewal writes both .lock and monotonic .expires, and cleans up .lock.guard
      const leased1 = runSh(
        rewriteTmpHold(
          buildFencedPoolRenewScript({
            mode: "leased",
            leaseId: "sys-rot:g1:e1:a0",
            ownerId: "rot:g1",
            expiresAtEpoch: nowSec + 1200,
          }),
        ),
      );
      expect(leased1.status).toBe(0);
      expect(leased1.stdout.trim()).toBe(`RENEWED_LEASED ${nowSec + 1200}`);
      expect(existsSync(guardDir)).toBe(false);
      expect(JSON.parse(readFileSync(lockFile, "utf8")).leaseId).toBe("sys-rot:g1:e1:a0");
      expect(readFileSync(holdFile, "utf8").trim()).toBe(String(nowSec + 1200));

      // Foreign lease renewal while live lock is owned by sys-rot:g1:e1:a0 exits 17 and keeps guard clean
      const leasedForeign = runSh(
        rewriteTmpHold(
          buildFencedPoolRenewScript({
            mode: "leased",
            leaseId: "lease_intruder",
            ownerId: "intruder",
            expiresAtEpoch: nowSec + 2400,
          }),
        ),
      );
      expect(leasedForeign.status).toBe(17);
      expect(leasedForeign.stdout.trim()).toBe("LOCK_OWNED_BY_OTHER");
      expect(existsSync(guardDir)).toBe(false);
      expect(JSON.parse(readFileSync(lockFile, "utf8")).leaseId).toBe("sys-rot:g1:e1:a0");

      // 2. Idle renewal while active .lock exists skips without modifying .lock or .expires
      const idleWhileLocked = runSh(
        rewriteTmpHold(
          buildFencedPoolRenewScript({
            mode: "idle",
            expiresAtEpoch: nowSec + 3600,
          }),
        ),
      );
      expect(idleWhileLocked.status).toBe(0);
      expect(idleWhileLocked.stdout.trim()).toBe("SKIP_ACTIVE_LOCK");
      expect(readFileSync(holdFile, "utf8").trim()).toBe(String(nowSec + 1200));

      // 3. Fenced warm release clears own .lock and extends .expires monotonically inside post-cleanup .lock.guard
      const warmRel = runSh(
        rewriteTmpHold(buildFencedWarmReleaseScript("sys-rot:g1:e1:a0", nowSec + 1800)),
      );
      expect(warmRel.status).toBe(0);
      expect(warmRel.stdout.trim()).toBe("HOLD_CONFIRMED");
      expect(existsSync(lockFile)).toBe(false);
      expect(existsSync(guardDir)).toBe(false);
      expect(readFileSync(holdFile, "utf8").trim()).toBe(String(nowSec + 1800));

      // Idle renewal now extends .expires monotonically (and never shrinks if smaller target passed) without creating .lock
      const idleExtend = runSh(
        rewriteTmpHold(buildFencedPoolRenewScript({ mode: "idle", expiresAtEpoch: nowSec + 2700 })),
      );
      expect(idleExtend.status).toBe(0);
      expect(idleExtend.stdout.trim()).toBe(`RENEWED_IDLE ${nowSec + 2700}`);
      expect(existsSync(lockFile)).toBe(false);
      expect(readFileSync(holdFile, "utf8").trim()).toBe(String(nowSec + 2700));

      const idleNoShrink = runSh(
        rewriteTmpHold(buildFencedPoolRenewScript({ mode: "idle", expiresAtEpoch: nowSec + 900 })),
      );
      expect(idleNoShrink.status).toBe(0);
      expect(readFileSync(holdFile, "utf8").trim()).toBe(String(nowSec + 2700));

      // 4. Stale .lock.guard contention race: if post-cleanup mkdir loses race to a concurrent winner,
      // loser exits 19 with _CU_GUARD_HELD=0 so EXIT trap does NOT delete the winner's .lock.guard!
      mkdirSync(guardDir, { recursive: true });
      const rawIdle = rewriteTmpHold(
        buildFencedPoolRenewScript({ mode: "idle", expiresAtEpoch: nowSec + 3000 }),
      )
        .replace("sleep 0.05 2>/dev/null || sleep 1", ":")
        // Simulate another SSH process winning mkdir right after stale guard removal!
        .replace(
          'rmdir "$_CU_GUARD" 2>/dev/null || rm -rf "$_CU_GUARD" 2>/dev/null || true',
          'rmdir "$_CU_GUARD" 2>/dev/null || true; mkdir "$_CU_GUARD"; touch "$_CU_GUARD/winner-sentinel"',
        );
      const lostRace = runSh(rawIdle);
      expect(lostRace.status).toBe(19);
      expect(lostRace.stderr).toContain("LOCK_GUARD_CONTENDED");
      // Winner's guard directory and sentinel survived loser's EXIT trap!
      expect(existsSync(join(guardDir, "winner-sentinel"))).toBe(true);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  }, 20_000);

  test("four-boundary crash-idempotent adoption recovers SPAWNING_NEXT and CUTOVER_INTENT across all crash points without duplicate VMs or HOT_IDLE leaks", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-four-boundaries-"));
    try {
      await withIsolatedHome(join(sandbox, "home"), async () => {
        const nowMs = await Effect.runPromise(Clock.currentTimeMillis);
        const nowIso = new Date(nowMs).toISOString();
        const harness = makeSimulatedCloudHarness(join(sandbox, "state"));
        const { poolStore, receiptStore } = harness;
        const layer = harness.makeLayer("crsr_key_four_boundary");
        const seedReceipt = (
          requestId: string,
          fingerprint: string,
          envName: string,
          agentId = "",
          state: "prepared" | "dispatching" | "submitted" | "unknown" | "rejected" = "prepared",
          runId?: string,
        ) =>
          Effect.runPromise(
            receiptStore.prepare({
              requestId,
              operation: "launch",
              account: "u-test",
              fingerprint,
              agentId,
              ...(runId ? { runId } : {}),
              state,
              createdAt: nowIso,
              updatedAt: nowIso,
              target: envName,
              environmentName: envName,
            }),
          );

        // Fingerprint invariant: hashes ONLY (requestId, envName, vmName)
        const fpA = operations.computeRotationLaunchFingerprint({
          requestId: "rot-svc-e1-a0",
          envName: "env-linux",
          vmName: "pool-env-linux-abc",
        });
        const fpSame = operations.computeRotationLaunchFingerprint({
          requestId: "rot-svc-e1-a0",
          envName: "env-linux",
          vmName: "pool-env-linux-abc",
        });
        const fpDiffAttempt = operations.computeRotationLaunchFingerprint({
          requestId: "rot-svc-e1-a1",
          envName: "env-linux",
          vmName: "pool-env-linux-abc",
        });
        const fpDiffEnv = operations.computeRotationLaunchFingerprint({
          requestId: "rot-svc-e1-a0",
          envName: "env-storage",
          vmName: "pool-env-linux-abc",
        });
        expect(fpA).toBe(fpSame);
        expect(fpA).not.toBe(fpDiffAttempt);
        expect(fpA).not.toBe(fpDiffEnv);

        const groupId = "core-svc";
        const envName = "env-linux";

        const reqA0 = buildRotationLaunchRequestId(groupId, 1, 0);
        const reqA1 = buildRotationLaunchRequestId(groupId, 1, 1);
        const reqA2 = buildRotationLaunchRequestId(groupId, 1, 2);
        const reqA3 = buildRotationLaunchRequestId(groupId, 1, 3);
        const reqA4 = buildRotationLaunchRequestId(groupId, 1, 4);

        await seedReceipt(reqA0, "fp-a0", envName, "", "prepared");
        await seedReceipt(reqA1, "fp-a1", envName, "", "rejected");

        // a2: dispatching receipt whose agent returns 404 NOT_FOUND
        const agA2 = "bc-a2000000-1111-2222-3333-444444444444";
        harness.notFoundAgentIds.add(agA2);
        await seedReceipt(reqA2, "fp-a2", envName, agA2, "dispatching");

        // a3: crashed receipt whose cloud agent prematurely exited to FINISHED without being archived yet
        const agA3 = "bc-a3000000-1111-2222-3333-444444444444";
        harness.agents.set(agA3, {
          id: agA3,
          name: "pool-a3",
          envName,
          status: "FINISHED",
          archived: false,
          latestRunId: "run-a3",
          runStatus: "FINISHED",
          hostIp: "100.64.30.3",
          nonce: "00000000-0000-0000-0000-000000000000",
          artifacts: [],
        });
        await seedReceipt(reqA3, "fp-a3", envName, agA3, "unknown", "run-a3");

        // a4: crashed `unknown` receipt whose cloud run is alive in WAITING_FOR_BACKGROUND_WORK (Boundary 2 adoption!)
        const agA4 = "bc-a4000000-1111-2222-3333-444444444444";
        const ipA4 = "100.64.30.4";
        harness.agents.set(agA4, {
          id: agA4,
          name: "pool-a4",
          envName,
          status: "RUNNING",
          archived: false,
          latestRunId: "run-a4",
          runStatus: "WAITING_FOR_BACKGROUND_WORK",
          hostIp: ipA4,
          nonce: deriveRequestNonce(reqA4)!,
          artifacts: [],
        });
        await seedReceipt(reqA4, "fp-a4", envName, agA4, "unknown");

        // Leave ipA4 OUT of onlinePeerIps initially to prove adoptLaunchedVmReady fails closed on unverified Tailscale host!
        await expect(
          Effect.runPromise(
            Effect.gen(function* () {
              yield* TestClock.setTime(nowMs);
              return yield* runFiberWithTestClock(
                stepRotationGroup({ groupId, envName, maxSpawnAttempts: 8 }),
                5_000,
                40,
              );
            }).pipe(Effect.provide(TestClock.layer()), Effect.provide(layer)),
          ),
        ).rejects.toMatchObject({ code: "POOL_WAKE_FAILED" });

        // Verify Boundaries 1a/1b/1c already ran cleanly: a3 was archived, and group advanced to attempt === 4 with ZERO POST /v1/agents!
        expect(harness.agents.get(agA3)?.archived).toBe(true);
        expect(harness.getCounts().postAgentCalls).toBe(0);
        const grpAtA4 = await Effect.runPromise(poolStore.getRotationGroup(groupId));
        expect(grpAtA4?.attempt).toBe(4);
        expect(grpAtA4?.state).toBe("SPAWNING_NEXT");

        // Now bring ipA4 online in Tailscale, and test Boundary 3:
        harness.onlinePeerIps.add(ipA4);
        harness.rejectRemoteLockExit17Hosts.add(ipA4);
        harness.setNextPostAgentFailure(
          new Fault({ code: "UPSTREAM_TIMEOUT", message: "simulated uncertain POST timeout", uncertain: true }),
        );
        await expect(
          Effect.runPromise(
            stepRotationGroup({ groupId, envName, maxSpawnAttempts: 8 }).pipe(Effect.provide(layer)),
          ),
        ).rejects.toMatchObject({ code: "OUTCOME_UNKNOWN", uncertain: true });

        // Verify a4 never leaked into HOT_IDLE (it was archived), attempt is 5, and a5 reservation was marked uncertain=1!
        const allSlotsAfterA4 = await Effect.runPromise(poolStore.listSlots({ nowMs }));
        const slotA4 = allSlotsAfterA4.find((s) => s.agentId === agA4);
        expect(slotA4?.state).toBe("ARCHIVED");
        const dbVerify = new Database(join(sandbox, "state", "state.sqlite"), { readonly: true });
        const uncertainRow = dbVerify.query<{ uncertain: number }, [string]>(
          "SELECT uncertain FROM pool_reservations WHERE request_id = ?",
        ).get(buildRotationLaunchRequestId(groupId, 1, 5));
        dbVerify.close();
        expect(uncertainRow?.uncertain).toBe(1);

        // Note vmUp already wrote a `dispatching` / `unknown` receipt for a5 before failing uncertainly!
        // Mark it `rejected` (or `prepared`) to test recovery advancing to a6 and completing epoch 1 cleanly
        const reqA5 = buildRotationLaunchRequestId(groupId, 1, 5);
        const existingA5 = await Effect.runPromise(Effect.option(receiptStore.get(reqA5)));
        if (existingA5._tag === "Some") {
          await Effect.runPromise(receiptStore.update(reqA5, { state: "rejected" }));
        } else {
          await seedReceipt(reqA5, "fp-a5", envName, "", "prepared");
        }

        let warmCalls = 0;
        let cutoverCalls = 0;
        const bootRes = await Effect.runPromise(
          stepRotationGroup({
            groupId,
            envName,
            maxSpawnAttempts: 8,
            hooks: {
              warmHook: ({ nextLease }) =>
                Effect.sync(() => {
                  warmCalls += 1;
                  expect(nextLease.leaseId).toBe(buildRotationDeterministicLeaseId(groupId, 1, 6));
                }),
              cutoverHook: () =>
                Effect.sync(() => {
                  cutoverCalls += 1;
                }),
            },
          }).pipe(Effect.provide(layer)),
        );
        expect(bootRes.reason).toBe("bootstrapped");
        expect(bootRes.generationEpoch).toBe(1);
        expect(warmCalls).toBe(1);
        expect(cutoverCalls).toBe(1);
        expect(bootRes.activeLease?.leaseId).toBe("sys-rot:core-svc:e1:a6");

        // Boundary 2 positive direct adoption check (zero POST /v1/agents) + Boundary 4 CUTOVER_INTENT keyless forward push:
        const postCallsBeforeE2 = harness.getCounts().postAgentCalls;
        const agE2 = "bc-e2adopt0-1111-2222-3333-444444444444";
        const ipE2 = "100.64.30.22";
        const reqE2 = buildRotationLaunchRequestId(groupId, 2, 0);
        harness.agents.set(agE2, {
          id: agE2,
          name: "pool-e2-adopt",
          envName,
          status: "RUNNING",
          archived: false,
          latestRunId: "run-e2-adopt",
          runStatus: "RUNNING",
          hostIp: ipE2,
          nonce: deriveRequestNonce(reqE2)!,
          artifacts: [],
        });
        harness.onlinePeerIps.add(ipE2);
        await seedReceipt(reqE2, "fp-e2", envName, agE2, "submitted", "run-e2-adopt");

        // Abort inside cutoverHook to leave group persisted in CUTOVER_INTENT!
        await expect(
          Effect.runPromise(
            stepRotationGroup({
              groupId,
              envName,
              forceRotate: true,
              hooks: {
                cutoverHook: () =>
                  Effect.fail(new Fault({ code: "SIMULATED_CRASH_AFTER_SWITCH", message: "crashed right after route switch" })),
              },
            }).pipe(Effect.provide(layer)),
          ),
        ).rejects.toMatchObject({ code: "SIMULATED_CRASH_AFTER_SWITCH" });

        // Adopted agE2 directly with ZERO new POST /v1/agents calls!
        expect(harness.getCounts().postAgentCalls).toBe(postCallsBeforeE2);
        const crashedCutoverGroup = await Effect.runPromise(poolStore.getRotationGroup(groupId));
        expect(crashedCutoverGroup?.state).toBe("CUTOVER_INTENT");
        expect(crashedCutoverGroup?.nextAgentId).toBe(agE2);

        // Boundary 4: keyless poolReconcile inspects actualEpoch === 2 and pushes CUTOVER_INTENT -> DRAINING_OLD without API key!
        const keylessCutoverRec = await Effect.runPromise(
          poolReconcile({
            env: envName,
            keylessOnly: true,
            inspectActualEpoch: () => Effect.succeed(2),
          }).pipe(Effect.provide(harness.makeLayer(null))),
        );
        expect(keylessCutoverRec.advancedCutoverGroupIds).toEqual([groupId]);
        const afterKeylessPush = await Effect.runPromise(poolStore.getRotationGroup(groupId));
        expect(afterKeylessPush?.state).toBe("DRAINING_OLD");
        expect(afterKeylessPush?.generationEpoch).toBe(2);
        expect(afterKeylessPush?.activeAgentId).toBe(agE2);
        expect(afterKeylessPush?.drainingAgentId).toBe(bootRes.activeSlot?.agentId);

        // Resuming stepRotationGroup drains and archives epoch 1 without re-running cutoverHook!
        let reCutoverCalls = 0;
        const finishedE2 = await Effect.runPromise(
          stepRotationGroup({
            groupId,
            envName,
            hooks: {
              inspectActualEpoch: () => Effect.succeed(2),
              cutoverHook: () =>
                Effect.sync(() => {
                  reCutoverCalls += 1;
                }),
            },
          }).pipe(Effect.provide(layer)),
        );
        expect(reCutoverCalls).toBe(0);
        expect(finishedE2.group.state).toBe("ACTIVE");
        expect(finishedE2.generationEpoch).toBe(2);
        expect(harness.agents.get(bootRes.activeSlot!.agentId)?.archived).toBe(true);
      });
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("prior-key synchronous check rejects keyless poolRelease --archive before SSH lock clear, and 1800s --require-finished-artifacts supports disconnected re-entrant S3 archive", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-archive-1800s-"));
    try {
      await withIsolatedHome(join(sandbox, "home"), async () => {
        expect(normalizeRequiredArtifactRelPath("/opt/cursor/artifacts/snapshots/gen-1.tar.zst")).toBe(
          "snapshots/gen-1.tar.zst",
        );
        expect(normalizeRequiredArtifactRelPath("artifacts/snapshots/manifest.json")).toBe("snapshots/manifest.json");

        const harness = makeSimulatedCloudHarness(join(sandbox, "state"));
        const keyedLayer = harness.makeLayer("crsr_archive_key");
        const keylessLayer = harness.makeLayer(null);
        const baseNowMs = await Effect.runPromise(Clock.currentTimeMillis);

        // Bootstrap a storage-lane rotation slot
        const boot = await Effect.runPromise(
          stepRotationGroup({
            groupId: "storage-leg-a",
            envName: "env-storage",
            quotaLane: "storage",
          }).pipe(Effect.provide(keyedLayer)),
        );
        const slot = boot.activeSlot!;
        const lease = boot.activeLease!;
        const simAgent = harness.agents.get(slot.agentId)!;
        expect(slot.quotaLane).toBe("storage");
        expect(harness.remoteLocks.get(slot.host!)?.leaseId).toBe(lease.leaseId);

        // 1. Keyless `poolRelease --archive` fails synchronously with AUTH_REQUIRED and ZERO SSH calls (remote .lock preserved!)
        const sshCountBeforeKeyless = harness.sshCalls.length;
        await expect(
          Effect.runPromise(
            poolRelease({
              leaseId: lease.leaseId,
              archive: true,
              __bypassDelegationProxy: true,
            }).pipe(Effect.provide(keylessLayer)),
          ),
        ).rejects.toMatchObject({ code: "AUTH_REQUIRED" });
        expect(harness.sshCalls.length).toBe(sshCountBeforeKeyless);
        expect(harness.remoteLocks.get(slot.host!)?.leaseId).toBe(lease.leaseId);

        // 2. Hold cloud run in WAITING_FOR_BACKGROUND_WORK (simulating heavy S3 fossil upload) to test 1800s timeout + cancelRun suppression!
        simAgent.runStatus = "WAITING_FOR_BACKGROUND_WORK";

        await expect(
          Effect.runPromise(
            Effect.gen(function* () {
              yield* TestClock.setTime(baseNowMs + 5_000);
              return yield* runFiberWithTestClock(
                poolRelease({
                  leaseId: lease.leaseId,
                  archive: true,
                  waitArtifactsTimeoutSeconds: 1800,
                  requireFinishedArtifacts: [
                    "/opt/cursor/artifacts/fossils/epoch-1.tar.zst",
                    "artifacts/fossils/epoch-1.manifest.json",
                  ],
                  allowDirty: true,
                  __bypassDelegationProxy: true,
                }),
                60_000,
                40,
              );
            }).pipe(Effect.provide(TestClock.layer()), Effect.provide(keyedLayer)),
          ),
        ).rejects.toMatchObject({ code: "WAIT_TIMEOUT" });

        // cancelRun was strictly suppressed during --require-finished-artifacts, and slot remained in ARCHIVING!
        expect(harness.getCounts().cancelRunCalls).toBe(0);
        const slotMidUpload = (await Effect.runPromise(harness.poolStore.listSlots()))[0]!;
        expect(slotMidUpload.state).toBe("ARCHIVING");

        // Zero-byte artifact rejected with ARTIFACT_MISSING
        simAgent.runStatus = "FINISHED";
        simAgent.status = "FINISHED";
        simAgent.artifacts = [
          { path: "artifacts/fossils/epoch-1.tar.zst", sizeBytes: 0 },
          { path: "artifacts/fossils/epoch-1.manifest.json", sizeBytes: 256 },
        ];
        await expect(
          Effect.runPromise(
            poolRelease({
              leaseId: lease.leaseId,
              archive: true,
              waitArtifactsTimeoutSeconds: 1800,
              requireFinishedArtifacts: [
                "/opt/cursor/artifacts/fossils/epoch-1.tar.zst",
                "artifacts/fossils/epoch-1.manifest.json",
              ],
              allowDirty: true,
              __bypassDelegationProxy: true,
            }).pipe(Effect.provide(keyedLayer)),
          ),
        ).rejects.toMatchObject({ code: "ARTIFACT_MISSING" });

        // Even if lease row already has released_at_ms IS NOT NULL while slot is ARCHIVING, re-entrant archive completes to ARCHIVED!
        const db = new Database(join(sandbox, "state", "state.sqlite"));
        db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = 'mid-flight' WHERE lease_id = ?").run(
          baseNowMs + 1_900_000,
          lease.leaseId,
        );
        db.close();

        simAgent.artifacts = [
          { path: "artifacts/fossils/epoch-1.tar.zst", sizeBytes: 4_194_304 },
          { path: "artifacts/fossils/epoch-1.manifest.json", sizeBytes: 512 },
        ];
        const reentrantDone = await Effect.runPromise(
          poolRelease({
            leaseId: lease.leaseId,
            archive: true,
            waitArtifactsTimeoutSeconds: 1800,
            requireFinishedArtifacts: [
              "/opt/cursor/artifacts/fossils/epoch-1.tar.zst",
              "artifacts/fossils/epoch-1.manifest.json",
            ],
            allowDirty: true,
            __bypassDelegationProxy: true,
          }).pipe(Effect.provide(keyedLayer)),
        );
        expect(reentrantDone.archivedCount).toBe(1);
        expect(reentrantDone.alreadyArchived).toBe(false);
        expect((await Effect.runPromise(harness.poolStore.listSlots()))[0]?.state).toBe("ARCHIVED");

        const secondCall = await Effect.runPromise(
          poolRelease({
            leaseId: lease.leaseId,
            archive: true,
            __bypassDelegationProxy: true,
          }).pipe(Effect.provide(keyedLayer)),
        );
        expect(secondCall.alreadyArchived).toBe(true);
        expect(secondCall.archivedCount).toBe(0);

        await expect(
          Effect.runPromise(
            poolRelease({
              leaseId: "sys-rot:nonexistent:e99:a0",
              archive: true,
              __bypassDelegationProxy: true,
            }).pipe(Effect.provide(keyedLayer)),
          ),
        ).rejects.toMatchObject({ code: "POOL_LEASE_NOT_FOUND" });

        // Unarchive and re-claim slot under a newer lease -> archiving old leaseId fails with POOL_LEASE_CONFLICT
        const reclaimMs = baseNowMs + 2_000_000;
        await Effect.runPromise(operations.unarchiveAgent(slot.agentId).pipe(Effect.provide(keyedLayer)));
        await Effect.runPromise(
          harness.poolStore.upsertSlot({
            ...slot,
            state: "HOT_IDLE",
            epochStartedAtMs: reclaimMs,
            vmLeaseExpiresAtMs: reclaimMs + 80_000_000,
            lastProbedAtMs: reclaimMs,
            updatedAt: new Date(reclaimMs).toISOString(),
          }),
        );
        const reclaimed = await Effect.runPromise(
          harness.poolStore.claimWarmSlots({
            envName: "env-storage",
            quotaLane: "storage",
            count: 1,
            requestIdPrefix: "replacement-owner",
            ownerId: "new-owner",
            priority: "high",
            ttlSeconds: 600,
            keepWarmSeconds: 600,
            maxActiveVms: 18,
            nowMs: reclaimMs,
          }),
        );
        expect(reclaimed.claimed).toHaveLength(1);
        await expect(
          Effect.runPromise(
            poolRelease({
              leaseId: lease.leaseId,
              archive: true,
              __bypassDelegationProxy: true,
            }).pipe(Effect.provide(keyedLayer)),
          ),
        ).rejects.toMatchObject({ code: "POOL_LEASE_CONFLICT" });
      });
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("TestClock drives 30 consecutive make-before-break cross-slot generations in 0ms wall sleep with keyless archive guard and 1800s S3 fossil re-entry", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-30gen-soak-"));
    try {
      await withIsolatedHome(join(sandbox, "home"), async () => {
        const startWallMs = performance.now();
        const lockPath = join(sandbox, "host-quota.lock");
        const leasesPath = join(sandbox, "host-quota-leases.json");
        const stateDir = join(sandbox, "state");
        mkdirSync(stateDir, { recursive: true });
        const walAnchorDb = new Database(join(stateDir, "state.sqlite"), { create: true });
        walAnchorDb.exec("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON;");
        const sharedStateDb = makePersistentFileStateDb(stateDir, walAnchorDb);
        try {
      const t0Ms = 1_800_000_000_000;
      writeFileSync(
        leasesPath,
        JSON.stringify({
          leases: [{ leaseId: "gate-v-concurrent", slots: 8, standardCap: 5, storageCap: 3, expiresAtMs: t0Ms + 9_999_999_000 }],
        }),
      );
      const hostQuotaEnv = {
        CURSOR_USE_HOST_QUOTA_LOCK: lockPath,
        CURSOR_USE_HOST_QUOTA_LEASES: leasesPath,
        CURSOR_USE_HOST_QUOTA_LEASE_ID: "",
      };

      const harness = makeSimulatedCloudHarness(stateDir, sharedStateDb);
      const keyedLayer = harness.makeLayer("crsr_30gen_soak_key");
      const keylessLayer = harness.makeLayer(null);

      const rotateAfterSeconds = 75_600; // 21h per generation
      const ttlSeconds = 84_600; // 23.5h hold
      const groupId = "paas-anchor-30g";
      const envName = "env-storage";

      const observedCutovers: Array<{
        epoch: number;
        nextSlotId: string;
        prevSlotId?: string | undefined;
        prevArchivedAtCutover: boolean;
      }> = [];

      await Effect.runPromise(
        Effect.gen(function* () {
          yield* TestClock.setTime(t0Ms);
          let activeRouterEpoch = 0;
          let prevAgentId: string | undefined;

          for (let targetGen = 1; targetGen <= 30; targetGen += 1) {
            if (targetGen > 1) {
              // Advance virtual clock to activeEpochStartedAtMs + (21h - 1s): verify group is NOT yet due
              const curNowMs = yield* Clock.currentTimeMillis;
              const curGrp = yield* harness.poolStore.getRotationGroup(groupId);
              const epochStartedMs = curGrp?.activeEpochStartedAtMs ?? curNowMs;
              const remainingToMinus1sMs = Math.max(0, epochStartedMs + (rotateAfterSeconds - 1) * 1000 - curNowMs);
              yield* TestClock.adjust(Duration.millis(remainingToMinus1sMs));
              const earlyCheck = yield* stepRotationGroup({
                groupId,
                envName,
                quotaLane: "storage",
                rotateAfterSeconds,
                ttlSeconds,
                keepWarmSeconds: ttlSeconds,
                hostQuotaEnv,
              });
              expect(earlyCheck.rotated).toBe(false);
              expect(earlyCheck.reason).toBe("not-due");
              expect(earlyCheck.generationEpoch).toBe(targetGen - 1);

              // Advance final +1s to reach 21h rotation threshold!
              yield* TestClock.adjust(Duration.seconds(1));
            }

            // At generation 15: verify keyless `poolRelease --archive` on live slot is rejected with AUTH_REQUIRED without deleting remote .lock
            if (targetGen === 15 && prevAgentId) {
              const prevRec = harness.agents.get(prevAgentId)!;
              const prevLeaseId = harness.remoteLocks.get(prevRec.hostIp)?.leaseId;
              expect(prevLeaseId).toBeDefined();
              const keylessAttempt = yield* Effect.result(
                poolRelease({
                  leaseId: prevLeaseId,
                  archive: true,
                  __bypassDelegationProxy: true,
                }).pipe(Effect.provide(keylessLayer)),
              );
              expect(keylessAttempt._tag).toBe("Failure");
              if (keylessAttempt._tag === "Failure") {
                expect(keylessAttempt.failure.code).toBe("AUTH_REQUIRED");
              }
              expect(harness.remoteLocks.get(prevRec.hostIp)?.leaseId).toBe(prevLeaseId);
            }

            let drainPolls = 0;
            // At generation 22: simulate a mid-flight 1800s S3 fossil upload disconnect during DRAINING_OLD,
            // prove ARCHIVING survives reapInline past TTL, then re-enter stepRotationGroup to complete epoch 22!
            if (targetGen === 22 && prevAgentId) {
              const prevRec = harness.agents.get(prevAgentId)!;
              prevRec.runStatus = "WAITING_FOR_BACKGROUND_WORK";
              const midFlightRes = yield* Effect.result(
                runFiberWithTestClock(
                  stepRotationGroup({
                    groupId,
                    envName,
                    quotaLane: "storage",
                    rotateAfterSeconds,
                    ttlSeconds,
                    keepWarmSeconds: ttlSeconds,
                    hostQuotaEnv,
                    drainPollIntervalMs: 500,
                    waitArtifactsTimeoutSeconds: 1800,
                    requireFinishedArtifacts: [`/opt/cursor/artifacts/fossil-e${targetGen - 1}.tar.zst`],
                    hooks: {
                      inspectActualEpoch: () => Effect.succeed(activeRouterEpoch),
                      warmHook: ({ nextSlot }) =>
                        Effect.sync(() => {
                          const ag = harness.agents.get(nextSlot.agentId)!;
                          ag.artifacts = [{ path: `artifacts/fossil-e${targetGen}.tar.zst`, sizeBytes: 1_048_576 }];
                        }),
                      cutoverHook: (ctx) =>
                        Effect.sync(() => {
                          activeRouterEpoch = ctx.targetEpoch;
                          const prevArchived = ctx.previousAgentId
                            ? Boolean(harness.agents.get(ctx.previousAgentId)?.archived)
                            : false;
                          observedCutovers.push({
                            epoch: ctx.targetEpoch,
                            nextSlotId: ctx.nextSlot.slotId,
                            prevSlotId: ctx.previousSlotId,
                            prevArchivedAtCutover: prevArchived,
                          });
                        }),
                      drainGuard: () =>
                        Effect.sync(() => {
                          drainPolls += 1;
                          return drainPolls >= 2;
                        }),
                    },
                  }),
                  30_000,
                  80,
                ),
              );
              expect(midFlightRes._tag).toBe("Failure");
              if (midFlightRes._tag === "Failure") {
                expect(midFlightRes.failure.code).toBe("WAIT_TIMEOUT");
              }
              const grpInDrain = yield* harness.poolStore.getRotationGroup(groupId);
              expect(grpInDrain?.state).toBe("DRAINING_OLD");
              expect(grpInDrain?.generationEpoch).toBe(22);

              // Advance virtual clock +600s and run reapExpiredLeases -> ARCHIVING old slot is protected!
              yield* TestClock.adjust(Duration.seconds(600));
              const nowCheck = yield* Clock.currentTimeMillis;
              yield* harness.poolStore.reapExpiredLeases(nowCheck);
              const slotsMid = yield* harness.poolStore.listSlots({ nowMs: nowCheck });
              expect(slotsMid.find((s) => s.agentId === prevAgentId)?.state).toBe("ARCHIVING");

              // Finalize S3 fossil upload on old slot and re-enter stepRotationGroup -> completes DRAINING_OLD -> ACTIVE!
              prevRec.runStatus = "FINISHED";
              prevRec.status = "FINISHED";
              prevRec.artifacts = [{ path: `artifacts/fossil-e${targetGen - 1}.tar.zst`, sizeBytes: 2_097_152 }];
            }

            const stepRes = yield* runFiberWithTestClock(
              stepRotationGroup({
                groupId,
                envName,
                quotaLane: "storage",
                rotateAfterSeconds,
                ttlSeconds,
                keepWarmSeconds: ttlSeconds,
                hostQuotaEnv,
                drainPollIntervalMs: 500,
                ...(targetGen === 22
                  ? {
                      waitArtifactsTimeoutSeconds: 1800,
                      requireFinishedArtifacts: [`/opt/cursor/artifacts/fossil-e${targetGen - 1}.tar.zst`],
                    }
                  : {}),
                hooks: {
                  inspectActualEpoch: () => Effect.succeed(activeRouterEpoch),
                  warmHook: ({ nextSlot }) =>
                    Effect.sync(() => {
                      const ag = harness.agents.get(nextSlot.agentId)!;
                      ag.artifacts = [{ path: `artifacts/fossil-e${targetGen}.tar.zst`, sizeBytes: 1_048_576 }];
                    }),
                  cutoverHook: (ctx) =>
                    Effect.sync(() => {
                      activeRouterEpoch = ctx.targetEpoch;
                      const prevArchived = ctx.previousAgentId
                        ? Boolean(harness.agents.get(ctx.previousAgentId)?.archived)
                        : false;
                      observedCutovers.push({
                        epoch: ctx.targetEpoch,
                        nextSlotId: ctx.nextSlot.slotId,
                        prevSlotId: ctx.previousSlotId,
                        prevArchivedAtCutover: prevArchived,
                      });
                    }),
                  drainGuard: () =>
                    Effect.sync(() => {
                      drainPolls += 1;
                      return drainPolls >= 2;
                    }),
                },
              }),
              500,
              30,
            );

            expect(stepRes.generationEpoch).toBe(targetGen);
            expect(stepRes.group.state).toBe("ACTIVE");
            expect(stepRes.activeSlot?.state).toBe("LEASED");
            if (prevAgentId) {
              expect(harness.agents.get(prevAgentId)?.archived).toBe(true);
            }
            prevAgentId = stepRes.activeSlot?.agentId;
          }

      // Verify after 30 full generations:
          const endMs = yield* Clock.currentTimeMillis;
          expect(endMs - t0Ms).toBeGreaterThanOrEqual(29 * rotateAfterSeconds * 1000);
          const activeLeases = yield* harness.poolStore.listActiveLeases(undefined, endMs);
          expect(activeLeases).toHaveLength(1);
          expect([...harness.agents.values()].filter((a) => a.archived)).toHaveLength(29);
          const allSlots = yield* harness.poolStore.listSlots({ nowMs: endMs });
          expect(allSlots.filter((s) => s.state === "LEASED")).toHaveLength(1);
          // reapInline retains ARCHIVED rows within the 72h ARCHIVED_SLOT_RETENTION_MS window (epochs 26..29 across 21h intervals) with zero leaked warm/draining slots
          expect(allSlots.filter((s) => s.state === "ARCHIVED")).toHaveLength(4);
          expect(allSlots).toHaveLength(5);

          // Finally retire the group cleanly (ACTIVE -> DRAINING_OLD -> ARCHIVED)
          const retired = yield* stepRotationGroup({
            groupId,
            envName,
            quotaLane: "storage",
            retireGroup: true,
            hostQuotaEnv,
          });
          expect(retired.reason).toBe("retired");
          expect(retired.group.state).toBe("ARCHIVED");
          expect(yield* harness.poolStore.listActiveLeases(undefined, endMs)).toHaveLength(0);
          expect([...harness.agents.values()].filter((a) => a.archived)).toHaveLength(30);
        }).pipe(Effect.provide(TestClock.layer()), Effect.provide(keyedLayer)),
      );

      // Every single one of the 30 cutovers happened sequentially and make-before-break (prevArchivedAtCutover === false)!
      expect(observedCutovers).toHaveLength(30);
      expect(observedCutovers.map((c) => c.epoch)).toEqual(Array.from({ length: 30 }, (_, i) => i + 1));
      expect(observedCutovers.every((c) => c.prevArchivedAtCutover === false)).toBe(true);
      const distinctSlotIds = new Set(observedCutovers.map((c) => c.nextSlotId));
      expect(distinctSlotIds.size).toBe(30);

      // Zero leaked cold-launch reservations in SQLite
      const dbFinal = new Database(join(sandbox, "state", "state.sqlite"), { readonly: true });
      const leftReservations = dbFinal.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM pool_reservations").get()!.c;
      dbFinal.close();
      expect(leftReservations).toBe(0);

      // Deterministic 0ms virtual clock execution finishes across 25+ virtual days without real wall sleep!
      expect(performance.now() - startWallMs).toBeLessThan(15_000);
        } finally {
          walAnchorDb.close();
        }
      });
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  }, 30_000);

  test("AH-1967 R1 regressions: [P2-1] upgrades 4-col idx_pool_slots_pickup to 5-col, [P0-1] evicts SSH exit 1/16/19 & DB failures without HOT_IDLE leaks, and [P1-1] expands colliding 72h tombstone slot_id prefixes", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-ah1967-r1-rot-"));
    try {
      await withIsolatedHome(join(sandbox, "home"), async () => {
        // 1. [P2-1]: 23-column `pool_slots` DB with legacy 4-column `idx_pool_slots_pickup` (missing `quota_lane`) upgrades to 5-column index
        const idxDbPath = join(sandbox, "idx-upgrade.sqlite");
        const idxDb = new Database(idxDbPath, { create: true });
        try {
          ensurePoolSchema(idxDb);
          idxDb.exec(`
            DROP INDEX idx_pool_slots_pickup;
            CREATE INDEX idx_pool_slots_pickup
              ON pool_slots(state, env_name, platform, vm_lease_expires_at_ms);
          `);
          const beforeSql = idxDb
            .query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_pool_slots_pickup'")
            .get()?.sql ?? "";
          expect(beforeSql.includes("quota_lane")).toBe(false);

          ensurePoolSchema(idxDb);
          const afterSql = idxDb
            .query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_pool_slots_pickup'")
            .get()?.sql ?? "";
          expect(afterSql.includes("quota_lane")).toBe(true);

          // Subsequent hot-path call is idempotent
          ensurePoolSchema(idxDb);
          const afterSecondSql = idxDb
            .query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_pool_slots_pickup'")
            .get()?.sql ?? "";
          expect(afterSecondSql).toBe(afterSql);
        } finally {
          idxDb.close();
        }

        // 2. [P1-1] + [P0-1]: 72h ARCHIVED tombstone colliding on 8-char prefix + SSH exit 1 / 16 / 19 (LOCK_GUARD_CONTENDED) eviction
        const stateDir = join(sandbox, "state");
        const harness = makeSimulatedCloudHarness(stateDir);
        const keyedLayer = harness.makeLayer("crsr_r1_rot_key");
        const nowMs = await Effect.runPromise(Clock.currentTimeMillis);
        const nowIso = new Date(nowMs).toISOString();
        const groupId = "r1-guard-grp";
        const envName = "env-linux";

        // Seed a 72h ARCHIVED tombstone row with `slot-samepref`
        const tombstoneAgentId = "bc-samepref-0000-1111-2222-333333333333";
        await Effect.runPromise(
          harness.poolStore.upsertSlot({
            slotId: "slot-samepref",
            agentId: tombstoneAgentId,
            vmName: "pool-env-linux-tomb",
            envName,
            quotaLane: "standard",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "ARCHIVED",
            host: "100.64.40.1",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            updatedAt: nowIso,
          }),
        );

        // Pre-seed attempts a0 (SSH exit 1 tmpfs check), a1 (SSH exit 16 expired hold), a2 (SSH exit 19 LOCK_GUARD_CONTENDED with archive API 503 -> stays ARCHIVE_PENDING),
        // and a3 (healthy VM whose agentId ALSO starts with `bc-samepref-...` to test [P1-1] prefix expansion!)
        const seedAdoptedAttempt = async (
          attempt: number,
          agentId: string,
          hostIp: string,
          healFailure?: { exitCode: number; stdout?: string; stderr?: string },
        ) => {
          const reqId = buildRotationLaunchRequestId(groupId, 1, attempt);
          harness.agents.set(agentId, {
            id: agentId,
            name: `pool-a${attempt}`,
            envName,
            status: "RUNNING",
            archived: false,
            latestRunId: `run-a${attempt}`,
            runStatus: "RUNNING",
            hostIp,
            nonce: deriveRequestNonce(reqId)!,
            artifacts: [],
          });
          harness.onlinePeerIps.add(hostIp);
          if (healFailure) {
            harness.customHealExitByHost.set(hostIp, healFailure);
          }
          await Effect.runPromise(
            harness.receiptStore.prepare({
              requestId: reqId,
              operation: "launch",
              account: "u-test",
              fingerprint: `fp-${attempt}`,
              agentId,
              runId: `run-a${attempt}`,
              state: "submitted",
              createdAt: nowIso,
              updatedAt: nowIso,
              target: envName,
              environmentName: envName,
            }),
          );
        };

        const agExit1 = "bc-exit0001-1111-2222-3333-444444444444";
        const agExit16 = "bc-exit0016-1111-2222-3333-444444444444";
        const agExit19 = "bc-exit0019-1111-2222-3333-444444444444";
        const agDbFail = "bc-dbfail03-1111-2222-3333-444444444444";
        const agCollidingHealthy = "bc-samepref-9999-8888-7777-666666666666";

        await seedAdoptedAttempt(0, agExit1, "100.64.41.1", { exitCode: 1, stdout: "", stderr: "" });
        await seedAdoptedAttempt(1, agExit16, "100.64.41.2", { exitCode: 16, stdout: "", stderr: "" });
        await seedAdoptedAttempt(2, agExit19, "100.64.41.3", { exitCode: 19, stdout: "", stderr: "LOCK_GUARD_CONTENDED" });
        harness.failArchiveAgentIds.add(agExit19);
        await seedAdoptedAttempt(3, agDbFail, "100.64.41.4");
        await seedAdoptedAttempt(4, agCollidingHealthy, "100.64.41.5");

        // Inject a targeted SQLite constraint failure on attempt 3's leaseId after remote `.lock` has been written!
        const dbTrig = new Database(join(stateDir, "state.sqlite"));
        dbTrig.exec(`
          CREATE TRIGGER fail_a3_lease_insert
          BEFORE INSERT ON pool_leases
          WHEN NEW.lease_id = '${buildRotationDeterministicLeaseId(groupId, 1, 3)}'
          BEGIN
            SELECT RAISE(ABORT, 'SQLITE_CONSTRAINT: simulated pool_leases failure on a3');
          END;
        `);
        dbTrig.close();

        const rotated = await Effect.runPromise(
          stepRotationGroup({
            groupId,
            envName,
            maxSpawnAttempts: 7,
          }).pipe(Effect.provide(keyedLayer)),
        );

        expect(rotated.generationEpoch).toBe(1);
        expect(rotated.activeSlot?.agentId).toBe(agCollidingHealthy);
        // [P1-1]: colliding prefix expanded past `slot-samepref` without touching tombstone row!
        expect(rotated.activeSlot?.slotId).not.toBe("slot-samepref");
        expect(rotated.activeSlot?.slotId.startsWith("slot-samepref")).toBe(true);

        const slotsAfter = await Effect.runPromise(harness.poolStore.listSlots({ nowMs }));
        expect(slotsAfter.find((s) => s.agentId === tombstoneAgentId)?.slotId).toBe("slot-samepref");
        expect(slotsAfter.find((s) => s.agentId === agExit1)?.state).toBe("ARCHIVED");
        expect(slotsAfter.find((s) => s.agentId === agExit16)?.state).toBe("ARCHIVED");
        // agExit19 failed archive API (503) so it stays tracked in ARCHIVE_PENDING (never untracked orphan!)
        expect(slotsAfter.find((s) => s.agentId === agExit19)?.state).toBe("ARCHIVE_PENDING");
        // agDbFail failed SQLite registration after SSH lock -> remote lock cleared, slot archived (`ARCHIVED`), and attempt advanced to a4!
        expect(slotsAfter.find((s) => s.agentId === agDbFail)?.state).toBe("ARCHIVED");
        expect(harness.remoteLocks.has("100.64.41.4")).toBe(false);

        // Passive discovery must NEVER draft an `ARCHIVE_PENDING` slot into `HOT_IDLE`!
        await Effect.runPromise(
          harness.poolStore.discoverSlot({
            externallyLeased: false,
            slot: {
              slotId: slotsAfter.find((s) => s.agentId === agExit19)!.slotId,
              agentId: agExit19,
              vmName: "pool-a2",
              envName,
              platform: "linux",
              hibernateSemantics: "ram_and_disk",
              state: "HOT_IDLE",
              host: "100.64.41.3",
              sshUser: "ubuntu",
              ephemeralRoot: "/dev/shm/cursor-slot",
              reposRoot: "/workspace",
              syncDriver: "rsync",
              updatedAt: nowIso,
            },
          }),
        );
        const afterPassiveDiscover = await Effect.runPromise(harness.poolStore.listSlots({ nowMs }));
        expect(afterPassiveDiscover.find((s) => s.agentId === agExit19)?.state).toBe("ARCHIVE_PENDING");
        expect(afterPassiveDiscover.filter((s) => s.state === "HOT_IDLE")).toHaveLength(0);
      });
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
