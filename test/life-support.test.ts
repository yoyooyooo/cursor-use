import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer, Stream } from "effect";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";
import {
  handlePoolRpcRequest,
  makePoolDelegationStore,
  POOL_RPC_SCHEMA,
  resolveDelegationEnvCredentials,
} from "../src/modules/bridge/delegation.ts";
import {
  buildFencedWarmReleaseScript,
  buildPoolServeDeps,
  buildPoolSlotHealScript,
  DEFAULT_POOL_KEEP_WARM_SECONDS,
  makePoolStore,
  poolAcquire,
  poolComplete,
  poolRenew,
  PoolStore,
  type PoolSlotRecord,
} from "../src/modules/pool/service.ts";
import { makeReceiptStore, ReceiptStore, type Receipt } from "../src/platform/receipts.ts";
import { queryLifecycleEvents, recordLifecycleEventBestEffort } from "../src/platform/trace.ts";
import { vmExec, VmTransport } from "../src/modules/vm/service.ts";

const tempDirs: string[] = [];
function makeTmpStateDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "cu-life-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
});

function makeTestLayers(stateDir: string) {
  const poolStore = makePoolStore(stateDir);
  const receiptStore = makeReceiptStore(stateDir);
  const sshCalls: Array<{ host: string; user: string; remoteCommand: string }> = [];
  const layers = Layer.mergeAll(
    Layer.succeed(PoolStore, poolStore),
    Layer.succeed(ReceiptStore, receiptStore),
    Layer.succeed(VmTransport, {
      tailscalePeers: () => Effect.succeed([]),
      hasLocalBinary: () => Effect.succeed(false),
      isInteractiveTty: () => false,
      sshExec: (req: { host: string; user: string; remoteCommand: string }) => {
        sshCalls.push({ host: req.host, user: req.user, remoteCommand: req.remoteCommand });
        if (req.remoteCommand.includes("startedAtEpoch")) {
          return Effect.succeed({ exitCode: 0, stdout: "1700000000\n", stderr: "" });
        }
        return Effect.succeed({ exitCode: 0, stdout: "", stderr: "" });
      },
      runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
    } as unknown as typeof VmTransport.Service),
    Layer.succeed(CursorApi, {} as typeof CursorApi.Service),
    Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service),
  );
  return { poolStore, receiptStore, sshCalls, layers };
}

function warmSlot(overrides: Partial<PoolSlotRecord> & { slotId: string; agentId: string }): PoolSlotRecord {
  return {
    envName: "env-linux",
    platform: "linux",
    hibernateSemantics: "ram_and_disk",
    state: "HOT_IDLE",
    host: "100.64.0.40",
    sshUser: "ubuntu",
    ephemeralRoot: "/dev/shm/cursor-slot",
    reposRoot: "/workspace",
    syncDriver: "rsync",
    updatedAt: new Date().toISOString(),
    ...overrides,
  };
}

describe("AH-1703 zero-cognition life support", () => {
  test("pool renew extends sqlite and remote expires; unrenewed leases are reaped", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, sshCalls, layers } = makeTestLayers(stateDir);
    const t0 = 1_700_000_000_000;
    await Effect.runPromise(poolStore.upsertSlot(warmSlot({ slotId: "slot-a", agentId: "bc-a" })));
    await Effect.runPromise(poolStore.upsertSlot(warmSlot({ slotId: "slot-b", agentId: "bc-b", host: "100.64.0.41" })));
    await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["req-a", "req-b"],
      ownerId: "owner-1",
      priority: "normal",
      ttlSeconds: 10,
      keepWarmSeconds: 900,
      maxActiveVms: 10,
      nowMs: t0,
    }));

    const renewed = await Effect.runPromise(poolRenew({
      slotId: "slot-a",
      ttlSeconds: 120,
      nowMs: t0 + 5_000,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers)));
    expect(renewed.slotId).toBe("slot-a");
    expect(renewed.expiresAtEpoch).toBeGreaterThan(Math.floor((t0 + 5_000) / 1000));
    expect(sshCalls.some((call) => call.remoteCommand.includes(String(renewed.expiresAtEpoch)))).toBe(true);

    await Effect.runPromise(poolStore.reapExpiredLeases(t0 + 20_000));
    const db = new Database(join(stateDir, "state.sqlite"), { readonly: true });
    const rows = db.query<{ slot_id: string; released_at_ms: number | null; expires_at_ms: number }, []>(
      "SELECT slot_id, released_at_ms, expires_at_ms FROM pool_leases",
    ).all();
    db.close();
    const slotA = rows.find((row) => row.slot_id === "slot-a")!;
    const slotB = rows.find((row) => row.slot_id === "slot-b")!;
    expect(slotA.released_at_ms).toBeNull();
    expect(slotA.expires_at_ms).toBeGreaterThan(t0 + 30_000);
    expect(slotB.released_at_ms).not.toBeNull();
  });

  test("delegated pool renew survives 3x the initial TTL and recommends rollover after 22h", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, receiptStore, layers } = makeTestLayers(stateDir);
    const t0 = 1_700_000_000_000;
    await Effect.runPromise(poolStore.upsertSlot(warmSlot({ slotId: "slot-child", agentId: "bc-child-age" })));
    const dlg = makePoolDelegationStore(stateDir);
    const minted = await Effect.runPromise(dlg.mint({
      endpoint: `local://${stateDir}`,
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-age",
      nowMs: t0,
    }));
    await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["req-child-age"],
      ownerId: minted.ownerId,
      priority: "normal",
      ttlSeconds: 30,
      keepWarmSeconds: 900,
      maxActiveVms: 10,
      nowMs: t0,
    }));
    const startedAtEpoch = Math.floor(t0 / 1000) - 80_000;
    const receipt: Receipt = {
      requestId: "req-child-age",
      operation: "launch",
      account: "acct",
      fingerprint: "fp-age",
      agentId: "bc-child-age",
      state: "prepared",
      createdAt: new Date(t0).toISOString(),
      updatedAt: new Date(t0).toISOString(),
    };
    await Effect.runPromise(receiptStore.prepare(receipt));
    await Effect.runPromise(receiptStore.update("req-child-age", {
      state: "submitted",
      vm: { startedAtEpoch },
    }));

    const renewed = await Effect.runPromise(poolRenew({
      slotId: "slot-child",
      ttlSeconds: 120,
      nowMs: t0 + 1_000,
      selfEnv: {
        CURSOR_USE_POOL_TOKEN: minted.rawToken,
        CURSOR_USE_POOL_ENDPOINT: `local://${stateDir}`,
      },
    }).pipe(Effect.provide(layers)));
    expect(renewed.rolloverRecommended).toBe(true);
    expect(renewed.runAgeSeconds).toBeGreaterThanOrEqual(79_200);

    await Effect.runPromise(poolStore.reapExpiredLeases(t0 + 90_000));
    const still = await Effect.runPromise(poolStore.listActiveLeases(minted.ownerId, t0 + 90_000));
    expect(still.some((lease) => lease.slotId === "slot-child")).toBe(true);
  });

  test("nested delegate-pool and non-linux masters are rejected", async () => {
    const stateDir = makeTmpStateDir();
    const { layers } = makeTestLayers(stateDir);
    const nested = await Effect.runPromise(Effect.result(poolAcquire({
      env: "env-linux",
      min: 1,
      delegatePool: 1,
      selfEnv: {
        CURSOR_USE_POOL_TOKEN: "cupd_example",
        CURSOR_USE_POOL_ENDPOINT: `local://${stateDir}`,
      },
    }).pipe(Effect.provide(layers))));
    expect(nested._tag).toBe("Failure");
    if (nested._tag === "Failure") expect(nested.failure.code).toBe("POOL_DELEGATION_FORBIDDEN");

    const mac = await Effect.runPromise(Effect.result(poolAcquire({
      env: "env-macos",
      min: 1,
      delegatePool: 1,
      delegateEndpoint: `local://${stateDir}`,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers))));
    expect(mac._tag).toBe("Failure");
    if (mac._tag === "Failure") expect(mac.failure.code).toBe("UNSUPPORTED_DELEGATION_PLATFORM");

    const win = await Effect.runPromise(Effect.result(poolAcquire({
      env: "my-windows-env",
      min: 1,
      delegatePool: 1,
      delegateEndpoint: `local://${stateDir}`,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers))));
    expect(win._tag).toBe("Failure");
    if (win._tag === "Failure") expect(win.failure.code).toBe("UNSUPPORTED_DELEGATION_PLATFORM");
  });

  test("pool.complete cascade-reaps child leases, revokes the delegation, and unpins the parent", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, receiptStore, layers } = makeTestLayers(stateDir);
    const now = Date.now();
    await Effect.runPromise(poolStore.upsertSlot(warmSlot({ slotId: "slot-kid", agentId: "bc-kid" })));
    const dlg = makePoolDelegationStore(stateDir);
    const minted = await Effect.runPromise(dlg.mint({
      endpoint: `local://${stateDir}`,
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-complete",
      nowMs: now,
    }));
    await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["req-kid"],
      ownerId: minted.ownerId,
      priority: "normal",
      ttlSeconds: 1800,
      keepWarmSeconds: 900,
      maxActiveVms: 10,
      nowMs: now,
    }));
    await Effect.runPromise(receiptStore.upsertPin({
      agentId: "bc-parent-complete",
      vmName: "parent-main",
      host: "100.64.0.40",
      sshUser: "ubuntu",
      ttlSeconds: 3600,
      maxHours: 48,
      rolloverAfterSeconds: 84_600,
      status: "active",
      pinnedAt: new Date(now).toISOString(),
      pinnedAtEpoch: Math.floor(now / 1000),
      maxExpiresAt: new Date(now + 48 * 3600_000).toISOString(),
      maxExpiresAtEpoch: Math.floor(now / 1000) + 48 * 3600,
      updatedAt: new Date(now).toISOString(),
    }));

    const resp = await Effect.runPromise(handlePoolRpcRequest(
      JSON.stringify({
        schema: POOL_RPC_SCHEMA,
        token: minted.rawToken,
        method: "complete",
        params: { pid: 4242 },
      }),
      buildPoolServeDeps(stateDir, { nowMs: now + 1_000 }),
    ).pipe(Effect.provide(layers)));
    expect(resp.ok).toBe(true);
    const active = await Effect.runPromise(poolStore.listActiveLeases(minted.ownerId, now + 1_000));
    expect(active).toHaveLength(0);
    const parentPin = await Effect.runPromise(receiptStore.getPin("bc-parent-complete"));
    expect(parentPin?.status).toBe("unpinned");
    expect(parentPin?.unpinReason).toBe("workload-complete");
    const again = await Effect.runPromise(handlePoolRpcRequest(
      JSON.stringify({ schema: POOL_RPC_SCHEMA, token: minted.rawToken, method: "heartbeat" }),
      buildPoolServeDeps(stateDir),
    ).pipe(Effect.provide(layers)));
    expect(again.ok).toBe(false);

    const direct = await Effect.runPromise(poolComplete({
      delegationId: minted.info.delegationId,
      ownerId: minted.ownerId,
      parentAgentId: "bc-parent-complete",
      stateDir,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers)));
    expect(direct.completed).toBe(true);
  });

  test("poolComplete clears the warm child remote lock so the slot is immediately re-acquirable", async () => {
    const stateDir = makeTmpStateDir();
    const childHost = "100.64.0.77";
    const locks = new Map<string, { leaseId: string; expiresAtEpoch: number }>();
    const sshCalls: Array<{ host: string; user: string; remoteCommand: string }> = [];
    const sshExec = (req: { host: string; user: string; remoteCommand: string }) => {
      sshCalls.push({ host: req.host, user: req.user, remoteCommand: req.remoteCommand });
      const nowEpoch = Math.floor(Date.now() / 1000);
      const lock = locks.get(req.host);
      const foreign = Boolean(lock && lock.expiresAtEpoch > nowEpoch && !req.remoteCommand.includes(lock.leaseId));
      if (req.remoteCommand.includes('rm -f "$HOME/.cursor-use/lock"')) {
        if (foreign) return Effect.succeed({ exitCode: 0, stdout: "LOCK_OWNED_BY_OTHER\n", stderr: "" });
        locks.delete(req.host);
        return Effect.succeed({ exitCode: 0, stdout: "HOLD_MISSING\n", stderr: "" });
      }
      if (req.remoteCommand.includes("exit 17")) {
        if (foreign) return Effect.succeed({ exitCode: 17, stdout: "", stderr: "foreign lock" });
        return Effect.succeed({ exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" });
      }
      return Effect.succeed({ exitCode: 0, stdout: "", stderr: "" });
    };
    const poolStore = makePoolStore(stateDir);
    const layers = Layer.mergeAll(
      Layer.succeed(PoolStore, poolStore),
      Layer.succeed(ReceiptStore, makeReceiptStore(stateDir)),
      Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(false),
        isInteractiveTty: () => false,
        sshExec,
        runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(CursorApi, {} as typeof CursorApi.Service),
      Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service),
    );
    const now = Date.now();
    await Effect.runPromise(poolStore.upsertSlot(warmSlot({ slotId: "slot-kid", agentId: "bc-kid-lock", host: childHost })));
    await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["req-lock"],
      ownerId: "owner-lock",
      priority: "normal",
      ttlSeconds: 1800,
      keepWarmSeconds: 900,
      maxActiveVms: 10,
      nowMs: now,
    }));
    const [held] = await Effect.runPromise(poolStore.listActiveLeases("owner-lock", now));
    if (!held) throw new Error("expected an active child lease");
    const heldLeaseId = held.leaseId;
    locks.set(childHost, { leaseId: heldLeaseId, expiresAtEpoch: Math.floor(now / 1000) + 3600 });

    const heal = (leaseId: string) => sshExec({
      host: childHost,
      user: "ubuntu",
      remoteCommand: buildPoolSlotHealScript({
        platform: "linux",
        ephemeralRoot: "/dev/shm/cursor-slot",
        leaseId,
        ownerId: "owner-next",
        expiresAtMs: now + 120_000,
      }),
    });
    const blocked = await Effect.runPromise(heal("lease-reacquire-next"));
    expect(blocked.exitCode).toBe(17);

    const callsBefore = sshCalls.length;
    const lowerEpoch = Math.floor(Date.now() / 1000);
    const completed = await Effect.runPromise(poolComplete({
      ownerId: "owner-lock",
      stateDir,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers)));
    const upperEpoch = Math.floor(Date.now() / 1000);
    expect(completed.releasedChildCount).toBe(1);
    expect(locks.has(childHost)).toBe(false);
    const releaseCalls = sshCalls.slice(callsBefore);
    expect(releaseCalls).toHaveLength(1);
    expect(releaseCalls[0]?.host).toBe(childHost);
    expect(releaseCalls[0]?.user).toBe("ubuntu");
    const releaseCommand = releaseCalls[0]?.remoteCommand;
    if (!releaseCommand) throw new Error("expected a fenced warm-release command");
    const expectedScripts: string[] = [];
    for (let epoch = lowerEpoch; epoch <= upperEpoch; epoch += 1) {
      expectedScripts.push(buildFencedWarmReleaseScript(heldLeaseId, epoch + DEFAULT_POOL_KEEP_WARM_SECONDS));
    }
    expect(expectedScripts).toContain(releaseCommand);

    const opened = await Effect.runPromise(heal("lease-reacquire-next"));
    expect(opened.exitCode).toBe(0);
    expect(opened.stdout).toContain("POOL_SLOT_READY");
    const active = await Effect.runPromise(poolStore.listActiveLeases("owner-lock", now + 1_000));
    expect(active).toHaveLength(0);
    const slot = (await Effect.runPromise(poolStore.listSlots({ nowMs: now + 1_000 }))).find((item) => item.slotId === "slot-kid");
    expect(slot?.state).toBe("HOT_IDLE");
  });

  test("trace returns a monotonic redacted timeline", async () => {
    const stateDir = makeTmpStateDir();
    const prev = process.env.CURSOR_USE_STATE_DIR;
    process.env.CURSOR_USE_STATE_DIR = stateDir;
    try {
      recordLifecycleEventBestEffort(stateDir, {
        eventType: "lease_acquire",
        createdAtMs: 10,
        agentId: "bc-trace-1",
        slotId: "slot-trace",
        details: { token: "cupd_supersecret", key: "crsr_live_key", bearer: "Bearer abc.def", pool: "CURSOR_USE_POOL_TOKEN=cupd_again" },
      });
      recordLifecycleEventBestEffort(stateDir, {
        eventType: "lease_renew",
        createdAtMs: 20,
        agentId: "bc-trace-1",
        slotId: "slot-trace",
        details: { note: "mk_ephem_should_hide" },
      });
      recordLifecycleEventBestEffort(stateDir, {
        eventType: "lease_acquire",
        createdAtMs: 5,
        agentId: "bc-other",
        details: {},
      });
      const events = queryLifecycleEvents({ stateDir, selector: "bc-trace-1" });
      expect(events.map((event) => event.createdAtMs)).toEqual([10, 20]);
      const serialized = JSON.stringify(events);
      expect(serialized).not.toContain("cupd_supersecret");
      expect(serialized).not.toContain("crsr_live_key");
      expect(serialized).not.toContain("mk_ephem_should_hide");
      expect(serialized).toContain("[REDACTED]");
    } finally {
      if (prev === undefined) delete process.env.CURSOR_USE_STATE_DIR;
      else process.env.CURSOR_USE_STATE_DIR = prev;
    }
  });

  test("resolveDelegationEnvCredentials prefers the healed env file over process.env", () => {
    const dir = makeTmpStateDir();
    const envFile = join(dir, "pool-delegation.env");
    writeFileSync(envFile, [
      "unset CURSOR_API_KEY",
      "export CURSOR_USE_POOL_TOKEN='cupd_from_file'",
      "export CURSOR_USE_POOL_ENDPOINT='tcp://127.0.0.1:44010'",
      `export CURSOR_USE_POOL_ENV_FILE='${envFile}'`,
      "",
    ].join("\n"), { mode: 0o600 });
    chmodSync(envFile, 0o600);
    const creds = resolveDelegationEnvCredentials({
      CURSOR_USE_POOL_ENV_FILE: envFile,
      CURSOR_USE_POOL_TOKEN: "cupd_from_env",
      CURSOR_USE_POOL_ENDPOINT: "tcp://127.0.0.1:1",
      CURSOR_USE_POOL_RPC_PORT: "59999",
    });
    expect(creds.source).toBe("file");
    expect(creds.endpoint).toBe("tcp://127.0.0.1:44010");
    expect(creds.token).toBe("cupd_from_file");
  });

  test("vmExec rides an already-reachable SSH session when rollover follow-up returns 409", async () => {
    const stateDir = makeTmpStateDir();
    const home = makeTmpStateDir();
    const agentId = "bc-roll-grace";
    const runId = "run-roll-1";
    const host = "100.64.0.77";
    const apiCalls: string[] = [];
    let wakeConflicts = 0;
    const sshCalls: string[] = [];
    const nowEpoch = Math.floor(Date.now() / 1000);
    const receiptStore = makeReceiptStore(stateDir);
    const receipt: Receipt = {
      requestId: "req-roll-grace",
      operation: "launch",
      account: "acct",
      fingerprint: "fp-roll-grace",
      agentId,
      state: "prepared",
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    await Effect.runPromise(receiptStore.prepare(receipt));
    await Effect.runPromise(receiptStore.update("req-roll-grace", {
      state: "submitted",
      vm: { host, hostname: "roll-vm", sshUser: "ubuntu", transport: "ssh", syncDriver: "scp" },
    }));
    const layers = Layer.mergeAll(
      Layer.succeed(PoolStore, makePoolStore(stateDir)),
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([{ ip: host, hostName: "roll-vm", online: true, tags: [] }]),
        hasLocalBinary: () => Effect.succeed(false),
        isInteractiveTty: () => false,
        sshExec: (req: { host: string; user: string; remoteCommand: string }) => {
          sshCalls.push(req.remoteCommand);
          if (req.remoteCommand.includes("---JSON---")) {
            return Effect.succeed({
              exitCode: 0,
              stdout: `NOW=${nowEpoch}\nHOST=roll-vm\nRSYNC=0\nEXP=\n---JSON---\n{}\n---CURSOR_USE_PERSIST_JSON---\n{}\n`,
              stderr: "",
            });
          }
          if (req.remoteCommand.includes("rollover-in-progress")) {
            return Effect.succeed({ exitCode: 0, stdout: "ROLLOVER_CLEAR\n", stderr: "" });
          }
          if (req.remoteCommand.includes("CAND=$((NOW +")) {
            return Effect.succeed({ exitCode: 2, stdout: "", stderr: "" });
          }
          if (req.remoteCommand.includes("ROLLOVER_EXEC_OK")) {
            return Effect.succeed({ exitCode: 0, stdout: "ROLLOVER_EXEC_OK\n", stderr: "" });
          }
          return Effect.succeed({ exitCode: 0, stdout: "", stderr: "" });
        },
        runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(CursorApi, {
        request: (method: string, path: string) => {
          apiCalls.push(`${method} ${path}`);
          if (method === "GET" && path === "/v1/me") return Effect.succeed({ userId: "user-roll" });
          if (method === "GET" && path === `/v1/agents/${agentId}`) {
            return Effect.succeed({ id: agentId, status: "IDLE", latestRunId: runId });
          }
          if (method === "GET" && path === `/v1/agents/${agentId}/runs/${runId}`) {
            return Effect.succeed({ id: runId, agentId, status: "FINISHED" });
          }
          if (method === "POST" && path === `/v1/agents/${agentId}/runs`) {
            wakeConflicts += 1;
            return Effect.fail(new Fault({
              code: "CONFLICT",
              status: 409,
              providerCode: "agent_busy",
              message: "Agent is busy",
              uncertain: false,
            }));
          }
          return Effect.fail(new Fault({ code: "NOT_FOUND", message: `unexpected ${method} ${path}` }));
        },
        events: () => Stream.empty,
      } as unknown as typeof CursorApi.Service),
      Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service),
    );
    const prevHome = process.env.HOME;
    const prevKey = process.env.CURSOR_API_KEY;
    process.env.HOME = home;
    process.env.CURSOR_API_KEY = "test-key";
    try {
      const result = await Effect.runPromise(vmExec({
        agentId,
        argv: ["echo", "ROLLOVER_EXEC_OK"],
      }).pipe(Effect.provide(layers)));
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toContain("ROLLOVER_EXEC_OK");
      expect(result.woken).toBe(false);
      expect(result.tokensBurned).toBe(0);
      expect(result.host).toBe(host);
      expect(wakeConflicts).toBe(1);
      expect(apiCalls.some((call) => call.startsWith("POST "))).toBe(true);
      expect(sshCalls.some((command) => command.includes("ROLLOVER_EXEC_OK"))).toBe(true);
    } finally {
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
      else process.env.CURSOR_API_KEY = prevKey;
    }
  });
});
