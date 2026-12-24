import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { Clock, Deferred, Effect, Fiber, Layer } from "effect";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import {
  buildPoolDelegationInjectScript,
  createPoolDelegation,
  detectTailscaleSshEndpoint,
  handlePoolRpcRequest,
  makePoolDelegationStore,
  POOL_RPC_MAX_REQUEST_BYTES,
  POOL_RPC_SCHEMA,
  servePoolStdio,
  sha256Hex,
  validateDelegatePoolOptions,
} from "../src/modules/bridge/delegation.ts";
import {
  buildPoolServeDeps,
  cascadeRevokeDelegationsForParent,
  makePoolStore,
  poolAcquire,
  poolComplete,
  poolRelease,
  poolStatus,
  PoolStore,
  type PoolSlotRecord,
} from "../src/modules/pool/service.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import { VmTransport } from "../src/modules/vm/service.ts";

const tempDirs: string[] = [];
function makeTmpStateDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "cu-pool-deleg-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

function makeTestLayers(
  stateDir: string,
  options?: {
    readonly onSshExec?: (req: { host: string; user: string; remoteCommand: string }) => { exitCode: number; stdout: string; stderr: string };
  },
) {
  const poolStore = makePoolStore(stateDir);
  const receiptStore = makeReceiptStore(stateDir);
  const sshCalls: Array<{ host: string; user: string; remoteCommand: string }> = [];

  const mockTransport = Layer.succeed(VmTransport, {
    tailscalePeers: () => Effect.succeed([]),
    hasLocalBinary: () => Effect.succeed(false),
    isInteractiveTty: () => false,
    sshExec: (req: { readonly host: string; readonly user: string; readonly remoteCommand: string }) => {
      sshCalls.push({ host: req.host, user: req.user, remoteCommand: req.remoteCommand });
      if (options?.onSshExec) {
        return Effect.succeed(options.onSshExec({ host: req.host, user: req.user, remoteCommand: req.remoteCommand }));
      }
      if (req.remoteCommand.includes("POOL_SLOT_READY")) {
        return Effect.succeed({ exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" });
      }
      if (req.remoteCommand.includes("HOLD_CONFIRMED")) {
        return Effect.succeed({ exitCode: 0, stdout: "HOLD_CONFIRMED\n", stderr: "" });
      }
      if (req.remoteCommand.includes("POOL_DELEGATION_INJECTED")) {
        return Effect.succeed({ exitCode: 0, stdout: "POOL_DELEGATION_INJECTED\n", stderr: "" });
      }
      return Effect.succeed({ exitCode: 0, stdout: "", stderr: "" });
    },
    runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
  } as unknown as typeof VmTransport.Service);

  const mockApi = Layer.succeed(CursorApi, {} as typeof CursorApi.Service);
  const mockDownloader = Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service);

  const layers = Layer.mergeAll(
    Layer.succeed(PoolStore, poolStore),
    Layer.succeed(ReceiptStore, receiptStore),
    mockTransport,
    mockApi,
    mockDownloader,
  );
  return { poolStore, receiptStore, sshCalls, layers };
}

function makeWarmSlot(overrides: Partial<PoolSlotRecord> & { slotId: string; agentId: string; envName: string }): PoolSlotRecord {
  const now = new Date().toISOString();
  return {
    platform: "linux",
    hibernateSemantics: "ram_and_disk",
    state: "HOT_IDLE",
    host: "100.64.0.10",
    sshUser: "ubuntu",
    ephemeralRoot: "/dev/shm/cursor-slot",
    reposRoot: "/workspace",
    syncDriver: "rsync",
    freezeStage: "HOT_IDLE",
    updatedAt: now,
    ...overrides,
  };
}

describe("pool-delegation (AH-1693 Slice B)", () => {
  test("zero raw token stored in SQLite and zero CURSOR_API_KEY in injection script", async () => {
    const stateDir = makeTmpStateDir();
    const dlgStore = makePoolDelegationStore(stateDir);
    const nowMs = Date.UTC(2026, 11, 19, 20, 0, 0);

    const minted = await Effect.runPromise(dlgStore.mint({
      endpoint: "ssh://ubuntu@control.tailnet.ts.net",
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-001",
      parentLeaseId: "lease-parent-001",
      slidingTtlSeconds: 900,
      nowMs,
    }));

    expect(minted.rawToken.startsWith("cupd_")).toBe(true);
    expect(minted.info.delegationId.startsWith("dlg_")).toBe(true);
    expect(JSON.stringify(minted.info)).not.toContain(minted.rawToken);
    expect(JSON.stringify(minted.info)).not.toContain("cupd_");

    const db = new Database(join(stateDir, "state.sqlite"), { readonly: true });
    const rows = db.query<Record<string, unknown>, []>("SELECT * FROM pool_delegations").all();
    db.close();
    expect(rows).toHaveLength(1);
    const serializedRow = JSON.stringify(rows[0]);
    expect(serializedRow).not.toContain(minted.rawToken);
    expect(rows[0]!.token_hash).toBe(sha256Hex(minted.rawToken));
    expect(rows[0]!.owner_id).toBe(`delegated:${minted.info.delegationId}`);

    const script = buildPoolDelegationInjectScript({
      rawToken: minted.rawToken,
      endpoint: minted.info.endpoint,
      ephemeralRoot: "/dev/shm/cursor-slot",
    });
    expect(script).toContain("chmod 0600");
    expect(script).toContain("CURSOR_USE_POOL_TOKEN");
    expect(script).toContain("CURSOR_USE_POOL_ENDPOINT");
    expect(script).toContain("unset CURSOR_API_KEY");
    expect(script).toContain("close_fds=True, start_new_session=True");
    expect(script).not.toContain("export CURSOR_API_KEY");
  });

  test("endpoint validation and Tailscale auto-detection", () => {
    const detected = detectTailscaleSshEndpoint({
      runTailscaleStatus: () => JSON.stringify({
        Self: { DNSName: "control-box.tail1234.ts.net.", TailscaleIPs: ["100.64.1.2"] },
      }),
      currentUser: "ubuntu",
    });
    expect(detected).toBe("ssh://ubuntu@control-box.tail1234.ts.net");

    expect(() => validateDelegatePoolOptions({
      delegatePool: 2,
      defaultEnv: "env-linux",
      env: {},
      detectEndpoint: () => undefined,
    })).toThrow(/--delegate-endpoint/);

    expect(() => validateDelegatePoolOptions({
      delegatePool: 0,
      delegateEndpoint: "ssh://ubuntu@host",
      defaultEnv: "env-linux",
    })).toThrow(/1 and 32/);

    expect(() => validateDelegatePoolOptions({
      delegatePool: 33,
      delegateEndpoint: "ssh://ubuntu@host",
      defaultEnv: "env-linux",
    })).toThrow(/1 and 32/);
  });

  test("transparent pool acquire/status/release over stdio JSON-RPC (pool serve) with quota, env whitelist, and cross-tenant isolation", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, layers } = makeTestLayers(stateDir);

    // Seed 3 warm env-linux slots, 1 env-macos slot, and 1 unrelated tenant leased slot
    await Effect.runPromise(Effect.all([
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-linux-1", agentId: "bc-linux-1", envName: "env-linux", host: "100.64.0.1" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-linux-2", agentId: "bc-linux-2", envName: "env-linux", host: "100.64.0.2" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-linux-3", agentId: "bc-linux-3", envName: "env-linux", host: "100.64.0.3" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-mac-1", agentId: "bc-mac-1", envName: "env-macos", platform: "macos", hibernateSemantics: "disk_only", sshUser: "lume", host: "100.64.0.4" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-other-1", agentId: "bc-other-1", envName: "env-linux", host: "100.64.0.5" })),
    ]));

    // Lease slot-other-1 to a different tenant (parent/other owner)
    await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["other-req-1"],
      ownerId: "tenant-other",
      priority: "normal",
      ttlSeconds: 1800,
      keepWarmSeconds: 900,
      maxActiveVms: 24,
      excludeAgentIds: new Set(["bc-linux-1", "bc-linux-2", "bc-linux-3"]),
    }));

    const dlgStore = makePoolDelegationStore(stateDir);
    const minted = await Effect.runPromise(dlgStore.mint({
      endpoint: `ssh://ubuntu@fake-control`,
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-master",
      slidingTtlSeconds: 900,
    }));

    // Real servePoolStdio RPC transport simulating `ssh control cursor-use pool serve`
    const deps = buildPoolServeDeps(stateDir);
    const fakeSshRpc = async ({ requestJson }: { endpoint: string; requestJson: string }) => {
      const stdin = new PassThrough();
      const lines: string[] = [];
      const serveEffect = servePoolStdio(deps, {
        stdin,
        writeLine: (line) => { lines.push(line); },
      }).pipe(Effect.provide(layers));
      stdin.write(`${requestJson}\n`);
      stdin.end();
      await Effect.runPromise(serveEffect);
      return lines.join("\n");
    };

    const masterEnv = {
      CURSOR_USE_POOL_TOKEN: minted.rawToken,
      CURSOR_USE_POOL_ENDPOINT: "ssh://ubuntu@fake-control",
    };

    // 1. Acquire 2 VMs transparently with zero CURSOR_API_KEY
    const acq = await Effect.runPromise(poolAcquire({
      env: "env-linux",
      min: 2,
      max: 2,
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers)));
    expect(acq.acquiredCount).toBe(2);
    expect(acq.ownerId).toBe(minted.ownerId);
    expect(JSON.stringify(acq.slots)).not.toContain("CURSOR_API_KEY");
    expect(JSON.stringify(acq.slots)).not.toContain("cupd_");

    // 2. Status sees ONLY this delegation's 2 child leases (NOT tenant-other!)
    const st = await Effect.runPromise(poolStatus({
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers)));
    expect(st.activeLeaseCount).toBe(2);
    expect(st.remainingVms).toBe(0);
    expect(st.slots.some((s: { slotId: string }) => s.slotId === "slot-other-1")).toBe(false);

    // 3. Quota enforcement: 3rd VM blocked with POOL_DELEGATION_QUOTA_EXCEEDED
    const thirdRes = await Effect.runPromise(Effect.result(poolAcquire({
      env: "env-linux",
      min: 1,
      max: 1,
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers))));
    expect(thirdRes._tag).toBe("Failure");
    if (thirdRes._tag === "Failure") {
      expect(thirdRes.failure.code).toBe("POOL_DELEGATION_QUOTA_EXCEEDED");
    }

    // 4. Env whitelist: env-macos blocked with POOL_DELEGATION_FORBIDDEN
    const macRes = await Effect.runPromise(Effect.result(poolAcquire({
      env: "env-macos",
      min: 1,
      max: 1,
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers))));
    expect(macRes._tag).toBe("Failure");
    if (macRes._tag === "Failure") {
      expect(macRes.failure.code).toBe("POOL_DELEGATION_FORBIDDEN");
    }

    // 5. Cross-tenant isolation: attempting to release tenant-other's slot fails with POOL_DELEGATION_FORBIDDEN
    const crossRel = await Effect.runPromise(Effect.result(poolRelease({
      slotId: "slot-other-1",
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers))));
    expect(crossRel._tag).toBe("Failure");
    if (crossRel._tag === "Failure") {
      expect(crossRel.failure.code).toBe("POOL_DELEGATION_FORBIDDEN");
    }

    // 6. Disallow archive from delegated child
    const archRel = await Effect.runPromise(Effect.result(poolRelease({
      slotId: acq.slots[0]!.slotId,
      archive: true,
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers))));
    expect(archRel._tag).toBe("Failure");
    if (archRel._tag === "Failure") {
      expect(archRel.failure.code).toBe("POOL_DELEGATION_FORBIDDEN");
    }

    // 7. Releasing own child slot succeeds and returns it to warm pool
    const ownRel = await Effect.runPromise(poolRelease({
      slotId: acq.slots[0]!.slotId,
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers)));
    expect(ownRel.releasedCount).toBe(1);
    const stAfter = await Effect.runPromise(poolStatus({
      selfEnv: masterEnv,
      __rpcTransport: fakeSshRpc,
    }).pipe(Effect.provide(layers)));
    expect(stAfter.activeLeaseCount).toBe(1);
    expect(stAfter.remainingVms).toBe(1);
  });

  test("automatic sliding auto-renewal extends expiry and rejects after TTL elapses without heartbeat", async () => {
    const stateDir = makeTmpStateDir();
    const { layers } = makeTestLayers(stateDir);
    const dlgStore = makePoolDelegationStore(stateDir);
    const t0 = Date.UTC(2026, 11, 19, 20, 0, 0);

    const minted = await Effect.runPromise(dlgStore.mint({
      endpoint: "ssh://ubuntu@control.ts.net",
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-renew",
      slidingTtlSeconds: 600, // 10m
      nowMs: t0,
    }));

    // At t0 + 8m (480s), automatic heartbeat RPC slides expiry forward to t0 + 18m
    const hbResp = await Effect.runPromise(handlePoolRpcRequest(
      JSON.stringify({ schema: POOL_RPC_SCHEMA, token: minted.rawToken, method: "heartbeat" }),
      buildPoolServeDeps(stateDir, { nowMs: t0 + 480_000 }),
    ).pipe(Effect.provide(layers)));
    expect(hbResp.ok).toBe(true);
    if (hbResp.ok) {
      const data = hbResp.data as { expiresAt: string; renewed: boolean };
      expect(data.renewed).toBe(true);
      expect(Date.parse(data.expiresAt)).toBe(t0 + 480_000 + 600_000);
    }

    // At t0 + 15m (still before t0 + 18m!), renewForParent (as triggered by vmReconcile) slides again
    const renewed = await Effect.runPromise(dlgStore.renewForParent({
      parentAgentId: "bc-parent-renew",
      extendHardCeilingSeconds: 86_400,
      nowMs: t0 + 900_000,
    }));
    expect(renewed).toHaveLength(1);
    expect(renewed[0]!.expiresAtMs).toBe(t0 + 900_000 + 600_000);

    // At t0 + 30m (15m after last renewal, > 10m TTL) -> rejected with POOL_DELEGATION_EXPIRED
    const expiredResp = await Effect.runPromise(handlePoolRpcRequest(
      JSON.stringify({ schema: POOL_RPC_SCHEMA, token: minted.rawToken, method: "heartbeat" }),
      buildPoolServeDeps(stateDir, { nowMs: t0 + 1_800_000 }),
    ).pipe(Effect.provide(layers)));
    expect(expiredResp.ok).toBe(false);
    if (!expiredResp.ok) {
      expect(expiredResp.error.code).toBe("POOL_DELEGATION_EXPIRED");
    }
  });

  test("cascade revocation on parent release revokes token and returns all child VMs to warm pool", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, sshCalls, layers } = makeTestLayers(stateDir);

    await Effect.runPromise(Effect.all([
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-parent", agentId: "bc-parent-1", envName: "env-linux", host: "100.64.0.20" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-child-1", agentId: "bc-child-1", envName: "env-linux", host: "100.64.0.21" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-child-2", agentId: "bc-child-2", envName: "env-linux", host: "100.64.0.22" })),
    ]));

    // Parent acquires with --delegate-pool 2 -> auto-mints + injects via SSH stdin
    const parentAcq = await Effect.runPromise(poolAcquire({
      env: "env-linux",
      min: 1,
      max: 1,
      ownerId: "parent-owner",
      delegatePool: 2,
      delegateEndpoint: `local://${stateDir}`,
    }).pipe(Effect.provide(layers)));
    expect(parentAcq.delegation).toBeDefined();
    expect(JSON.stringify(parentAcq)).not.toContain("cupd_");
    expect(sshCalls.some((c) => c.remoteCommand.includes("POOL_DELEGATION_INJECTED"))).toBe(true);

    // Manually mint a known token bound to parent so we can test child acquire + post-revoke rejection
    const dlgStore = makePoolDelegationStore(stateDir);
    const knownDeleg = await Effect.runPromise(dlgStore.mint({
      endpoint: `local://${stateDir}`,
      maxVms: 2,
      allowedEnvs: ["env-linux"],
      parentAgentId: parentAcq.slots[0]!.agentId,
    }));

    // Child acquires 2 slots via local:// delegation proxy
    const childAcq = await Effect.runPromise(poolAcquire({
      env: "env-linux",
      min: 2,
      max: 2,
      selfEnv: {
        CURSOR_USE_POOL_TOKEN: knownDeleg.rawToken,
        CURSOR_USE_POOL_ENDPOINT: `local://${stateDir}`,
      },
    }).pipe(Effect.provide(layers)));
    expect(childAcq.acquiredCount).toBe(2);

    // Verify child slots are LEASED before parent release
    const beforeSlots = await Effect.runPromise(poolStore.listSlots());
    expect(beforeSlots.filter((s) => s.slotId.startsWith("slot-child-") && s.state === "LEASED")).toHaveLength(2);

    // Releasing parent cascades revocation + releases child VMs back to warm pool (IDLE_WARM / HOT_IDLE)
    const rel = await Effect.runPromise(poolRelease({
      agentId: parentAcq.slots[0]!.agentId,
    }).pipe(Effect.provide(layers)));
    expect(rel.releasedCount).toBe(1);
    expect(rel.cascadeReleasedChildCount).toBe(2);
    expect(rel.revokedDelegationIds).toContain(knownDeleg.info.delegationId);

    const afterSlots = await Effect.runPromise(poolStore.listSlots());
    for (const cid of ["slot-child-1", "slot-child-2"]) {
      const slot = afterSlots.find((s) => s.slotId === cid)!;
      expect(["HOT_IDLE", "IDLE_WARM"]).toContain(slot.state);
    }

    // Subsequent RPC with revoked token is immediately rejected
    const afterResp = await Effect.runPromise(handlePoolRpcRequest(
      JSON.stringify({ schema: POOL_RPC_SCHEMA, token: knownDeleg.rawToken, method: "heartbeat" }),
      buildPoolServeDeps(stateDir),
    ).pipe(Effect.provide(layers)));
    expect(afterResp.ok).toBe(false);
    if (!afterResp.ok) {
      expect(afterResp.error.code).toBe("POOL_DELEGATION_UNAUTHORIZED");
    }

    // Direct helper check for idempotency
    const noopCascade = await Effect.runPromise(
      cascadeRevokeDelegationsForParent({ parentAgentId: parentAcq.slots[0]!.agentId, stateDir }).pipe(Effect.provide(layers)),
    );
    expect(noopCascade.revokedDelegationIds).toHaveLength(0);
  });

  test("rejects oversized RPC requests (> 64 KiB)", async () => {
    const stateDir = makeTmpStateDir();
    const { layers } = makeTestLayers(stateDir);
    const oversized = "x".repeat(POOL_RPC_MAX_REQUEST_BYTES + 128);
    const resp = await Effect.runPromise(
      handlePoolRpcRequest(oversized, buildPoolServeDeps(stateDir)).pipe(Effect.provide(layers)),
    );
    expect(resp.ok).toBe(false);
    if (!resp.ok) {
      expect(resp.error.code).toBe("INVALID_INPUT");
    }

    // Also verify streaming servePoolStdio recovers from an oversized frame and serves subsequent NDJSON frames
    const dlgStore = makePoolDelegationStore(stateDir);
    const minted = await Effect.runPromise(dlgStore.mint({
      endpoint: "ssh://ubuntu@fake-control",
      maxVms: 1,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-parent-ndjson",
      slidingTtlSeconds: 900,
    }));
    const stdin = new PassThrough();
    const outLines: Array<string> = [];
    const serveFiber = servePoolStdio(buildPoolServeDeps(stateDir), {
      stdin,
      writeLine: (line) => outLines.push(line),
    }).pipe(Effect.provide(layers));
    stdin.write(`${"y".repeat(POOL_RPC_MAX_REQUEST_BYTES + 64)}\n`);
    const validFrame = Buffer.from(
      `${JSON.stringify({ schema: POOL_RPC_SCHEMA, token: minted.rawToken, method: "heartbeat" })}\n`,
      "utf8",
    );
    // Split frame across two byte writes to exercise Stream.decodeText() + Ndjson framing
    stdin.write(validFrame.subarray(0, 17));
    stdin.write(validFrame.subarray(17));
    stdin.end();
    await Effect.runPromise(serveFiber);
    expect(outLines).toHaveLength(2);
    expect(JSON.parse(outLines[0]!)).toMatchObject({ ok: false, error: { code: "INVALID_INPUT" } });
    expect(JSON.parse(outLines[1]!)).toMatchObject({ ok: true });
  });

  test("prevents concurrent pool.acquire TOCTOU quota race, rejects float min/max, and binds delayed parentAgentId", async () => {
    const stateDir = makeTmpStateDir();
    const { layers } = makeTestLayers(stateDir);
    const dlgStore = makePoolDelegationStore(stateDir);

    // 1. Delayed bindParent (e.g. runTask without upfront requestId)
    const unbound = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 2,
        allowedEnvs: ["my-linux-env"],
      }),
    );
    await Effect.runPromise(
      dlgStore.bindParent({
        delegationId: unbound.info.delegationId,
        parentAgentId: "bc-delayed-parent-01",
      }),
    );
    const revokedBound = await Effect.runPromise(
      dlgStore.revokeForParent({ parentAgentId: "bc-delayed-parent-01" }),
    );
    expect(revokedBound).toHaveLength(1);
    expect(revokedBound[0]!.delegationId).toBe(unbound.info.delegationId);

    // 2. Concurrent pool.acquire TOCTOU race with maxVms = 2
    const minted = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 2,
        allowedEnvs: ["my-linux-env"],
        parentAgentId: "bc-race-parent",
      }),
    );
    const deps = buildPoolServeDeps(stateDir);
    let slowAcquireCount = 0;
    const racingDeps: typeof deps = {
      ...deps,
      acquire: (opts) =>
        Effect.gen(function* () {
          yield* Effect.sleep("40 millis");
          slowAcquireCount += opts.max ?? opts.min;
          return {
            schema: "v1" as const,
            dryRun: false as const,
            envName: opts.env,
            requestedMin: opts.min,
            requestedMax: opts.max ?? opts.min,
            selfIncluded: false,
            slots: [],
            events: [],
          };
        }),
    };
    const req1 = JSON.stringify({
      schema: "cursor-use.pool.rpc.v1",
      token: minted.rawToken,
      method: "acquire",
      params: { env: "my-linux-env", min: 2, max: 2, requestId: "race-1" },
    });
    const req2 = JSON.stringify({
      schema: "cursor-use.pool.rpc.v1",
      token: minted.rawToken,
      method: "acquire",
      params: { env: "my-linux-env", min: 2, max: 2, requestId: "race-2" },
    });
    const [r1, r2] = await Promise.all([
      Effect.runPromise(handlePoolRpcRequest(req1, racingDeps).pipe(Effect.provide(layers))),
      Effect.runPromise(handlePoolRpcRequest(req2, racingDeps).pipe(Effect.provide(layers))),
    ]);
    const okCount = [r1, r2].filter((r) => r.ok).length;
    const errResps = [r1, r2].filter((r) => !r.ok);
    expect(okCount).toBe(1);
    expect(errResps).toHaveLength(1);
    if (!errResps[0]!.ok) {
      expect(errResps[0]!.error.code).toBe("POOL_DELEGATION_QUOTA_EXCEEDED");
    }
    expect(slowAcquireCount).toBe(2);

    // 3. Reject non-integer float min/max
    const floatReq = JSON.stringify({
      schema: "cursor-use.pool.rpc.v1",
      token: minted.rawToken,
      method: "acquire",
      params: { env: "my-linux-env", min: 1.5, max: 2 },
    });
    const floatResp = await Effect.runPromise(handlePoolRpcRequest(floatReq, deps).pipe(Effect.provide(layers)));
    expect(floatResp.ok).toBe(false);
    if (!floatResp.ok) {
      expect(floatResp.error.code).toBe("INVALID_INPUT");
    }
  });

  test("loopback TCP endpoint validation, reverse bridge daemon lifecycle, and revokeForParent bridge teardown", async () => {
    const { callDelegatedPoolRpc, servePoolReverseBridge, validatePoolDelegationEndpoint } = await import("../src/modules/bridge/delegation.ts");
    const { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } = await import("node:fs");
    const { createConnection } = await import("node:net");
    const { join } = await import("node:path");

    expect(validatePoolDelegationEndpoint("reverse")).toBe("reverse");
    expect(validatePoolDelegationEndpoint("tcp://127.0.0.1:24567")).toBe("tcp://127.0.0.1:24567");
    expect(validatePoolDelegationEndpoint("tcp://localhost:31234")).toBe("tcp://localhost:31234");
    expect(() => validatePoolDelegationEndpoint("tcp://100.64.0.10:24567")).toThrow(/non-loopback/);
    expect(() => validatePoolDelegationEndpoint("tcp://0.0.0.0:24567")).toThrow(/non-loopback/);
    expect(validateDelegatePoolOptions({
      delegatePool: 2,
      defaultEnv: "my-linux-env",
      env: {},
      defaultToReverseBridge: true,
    }).endpoint).toBe("reverse");

    const stateDir = makeTmpStateDir();
    const { layers } = makeTestLayers(stateDir);
    const dlgStore = makePoolDelegationStore(stateDir);
    const minted = await Effect.runPromise(
      dlgStore.mint({
        endpoint: "reverse",
        maxVms: 2,
        allowedEnvs: ["my-linux-env"],
        parentAgentId: "bc-rev-bridge-parent",
      }),
    );

    const binDir = join(stateDir, "fake-bin");
    mkdirSync(binDir, { recursive: true });
    const fakeSsh = join(binDir, "fake-ssh");
    writeFileSync(
      fakeSsh,
      `#!/usr/bin/env bash
set -eu
printf 'CU_BRIDGE_READY\\n'
exec sleep 30
`,
    );
    chmodSync(fakeSsh, 0o755);

    const readyFile = join(stateDir, "bridge-ready.json");
    const deps = buildPoolServeDeps(stateDir);
    const bridgePromise = Effect.runPromise(
      servePoolReverseBridge(deps, {
        stateDir,
        delegationId: minted.info.delegationId,
        vmHost: "100.64.0.20",
        sshUser: "ubuntu",
        readyFile,
        sshBin: fakeSsh,
      }).pipe(Effect.provide(layers)),
    );

    await Effect.runPromise(
      Effect.gen(function* () {
        const deadline = (yield* Clock.currentTimeMillis) + 8_000;
        while (!existsSync(readyFile) && (yield* Clock.currentTimeMillis) < deadline) {
          yield* Effect.sleep("40 millis");
        }
      }),
    );
    expect(existsSync(readyFile)).toBe(true);
    const readyMeta = JSON.parse(readFileSync(readyFile, "utf8")) as { ok: boolean; localPort: number; endpoint: string };
    expect(readyMeta.ok).toBe(true);
    expect(readyMeta.localPort).toBeGreaterThan(0);
    expect(readyMeta.endpoint).toMatch(/^tcp:\/\/127\.0\.0\.1:\d+$/);

    const statusResp = await Effect.runPromise(
      callDelegatedPoolRpc({
        endpoint: `tcp://127.0.0.1:${readyMeta.localPort}`,
        token: minted.rawToken,
        method: "status",
      }),
    ) as { delegationId?: string; maxVms?: number };
    expect(statusResp.delegationId).toBe(minted.info.delegationId);
    expect(statusResp.maxVms).toBe(2);

    // Oversized single-chunk newline request (> 64 KiB + "\n") must be rejected with INVALID_INPUT
    const oversizedResp = await new Promise<string>((res, rej) => {
      const s = createConnection({ host: "127.0.0.1", port: readyMeta.localPort }, () => {
        s.write(`${"x".repeat(70_000)}\n`);
      });
      let acc = "";
      s.on("data", (c: Buffer) => { acc += c.toString("utf8"); });
      s.on("close", () => res(acc.trim()));
      s.on("error", rej);
    });
    expect(JSON.parse(oversizedResp)).toMatchObject({ ok: false, error: { code: "INVALID_INPUT" } });

    await Effect.runPromise(dlgStore.revokeForParent({ parentAgentId: "bc-rev-bridge-parent" }));
    await bridgePromise;
    expect(existsSync(join(stateDir, "bridges", `${minted.info.delegationId}.json`))).toBe(false);
  });

  test("buildPoolDelegationInjectScript spawns heartbeat via /bin/sh so noexec tmpfs succeeds cleanly", async () => {
    const { existsSync, mkdirSync, readFileSync, rmSync } = await import("node:fs");
    const { spawnSync } = await import("node:child_process");
    const { join } = await import("node:path");
    const ephemDir = makeTmpStateDir();
    const fakeHome = makeTmpStateDir();
    mkdirSync(ephemDir, { recursive: true, mode: 0o700 });
    const script = buildPoolDelegationInjectScript({
      rawToken: "cupd_noexec_test_token_123456",
      endpoint: "tcp://127.0.0.1:45678",
      ephemeralRoot: ephemDir,
      heartbeatIntervalSeconds: 60,
    });
    // Simulate noexec mount behavior by keeping $HB_SCRIPT non-executable (0600)
    const noexecScript = script.replace('chmod 0700 "$HB_SCRIPT"', 'chmod 0600 "$HB_SCRIPT"');
    expect(noexecScript).toContain('["/bin/sh", sys.argv[1], sys.argv[2]]');
    expect(noexecScript).toContain('nohup /bin/sh "$HB_SCRIPT"');
    const heartbeatStart = script.indexOf("#!/bin/sh");
    const heartbeat = script.slice(heartbeatStart, script.indexOf("\n__CU_HB_EOF__", heartbeatStart));
    const guardAt = heartbeat.lastIndexOf('if [ ! -f "$EPHEM_DIR/rollover-in-progress" ]; then');
    const mvAt = heartbeat.indexOf('mv -f "$TMP_EXP" /tmp/cursor-use-lease.expires');
    expect(guardAt).toBeGreaterThan(-1);
    expect(mvAt).toBeGreaterThan(guardAt);
    const afterGuard = heartbeat.slice(guardAt).split("\n").map((line) => line.trim()).filter((line) => line.length > 0);
    expect(afterGuard[1]).toBe('mv -f "$TMP_EXP" /tmp/cursor-use-lease.expires');
    const run = spawnSync("/bin/sh", ["-c", noexecScript], {
      env: { ...process.env, HOME: fakeHome },
      encoding: "utf8",
    });
    expect(run.status).toBe(0);
    expect(run.stdout).toContain("POOL_DELEGATION_INJECTED");
    const pidFile = join(ephemDir, "pool-heartbeat.pid");
    expect(existsSync(pidFile)).toBe(true);
    const hbPid = Number.parseInt(readFileSync(pidFile, "utf8").trim(), 10);
    expect(hbPid).toBeGreaterThan(1);
    try { process.kill(hbPid, "SIGTERM"); } catch { /* ignore */ }
    rmSync(ephemDir, { recursive: true, force: true });
    rmSync(fakeHome, { recursive: true, force: true });
  });

  test("hardTtlMs is stored and renewForParent extends by that duration", async () => {
    const stateDir = makeTmpStateDir();
    const dlg = makePoolDelegationStore(stateDir);
    const now = 1_700_000_000_000;
    const minted = await Effect.runPromise(createPoolDelegation(dlg, {
      endpoint: "tcp://127.0.0.1:9",
      maxVms: 1,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-short",
      slidingTtlSeconds: 120,
      hardTtlMs: 90_000,
      nowMs: now,
    }));
    expect(Date.parse(minted.info.hardExpiresAt)).toBe(now + 90_000);
    const db = new Database(join(stateDir, "state.sqlite"), { readonly: true });
    const row = db.query<{ hard_ttl_ms: number; hard_expires_at_ms: number }, []>(
      "SELECT hard_ttl_ms, hard_expires_at_ms FROM pool_delegations",
    ).get();
    db.close();
    expect(row?.hard_ttl_ms).toBe(90_000);
    expect(row?.hard_expires_at_ms).toBe(now + 90_000);

    const renewed = await Effect.runPromise(dlg.renewForParent({
      parentAgentId: "bc-short",
      nowMs: now + 30_000,
    }));
    expect(renewed).toHaveLength(1);
    expect(renewed[0]?.hardExpiresAtMs).toBe(now + 30_000 + 90_000);

    const legacyDir = makeTmpStateDir();
    const legacy = new Database(join(legacyDir, "state.sqlite"));
    legacy.exec(`
      CREATE TABLE pool_delegations (
        delegation_id TEXT PRIMARY KEY,
        token_hash TEXT NOT NULL UNIQUE,
        parent_agent_id TEXT,
        parent_lease_id TEXT,
        owner_id TEXT NOT NULL,
        max_vms INTEGER NOT NULL,
        allowed_envs_json TEXT NOT NULL,
        sliding_ttl_seconds INTEGER NOT NULL,
        hard_expires_at_ms INTEGER NOT NULL,
        expires_at_ms INTEGER NOT NULL,
        revoked_at_ms INTEGER,
        last_renewed_at_ms INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        endpoint TEXT
      );
    `);
    legacy.query(`
      INSERT INTO pool_delegations (
        delegation_id, token_hash, parent_agent_id, parent_lease_id, owner_id,
        max_vms, allowed_envs_json, sliding_ttl_seconds, hard_expires_at_ms,
        expires_at_ms, revoked_at_ms, last_renewed_at_ms, created_at, endpoint
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
    `).run(
      "dlg_legacyttl",
      "a".repeat(64),
      "bc-legacy",
      null,
      "delegated:dlg_legacyttl",
      1,
      '["env-linux"]',
      900,
      now + 86_400_000,
      now + 900_000,
      now,
      new Date(now).toISOString(),
      "tcp://127.0.0.1:9",
    );
    legacy.close();
    const migrated = makePoolDelegationStore(legacyDir);
    const extended = await Effect.runPromise(migrated.renewForParent({
      parentAgentId: "bc-legacy",
      nowMs: now + 1_000,
    }));
    expect(extended[0]?.hardExpiresAtMs).toBe(now + 1_000 + 86_400_000);
    const migratedDb = new Database(join(legacyDir, "state.sqlite"), { readonly: true });
    const migratedRow = migratedDb.query<{ hard_ttl_ms: number }, [string]>(
      "SELECT hard_ttl_ms FROM pool_delegations WHERE delegation_id = ?",
    ).get("dlg_legacyttl");
    migratedDb.close();
    expect(migratedRow?.hard_ttl_ms).toBe(86_400_000);
  });

  test("C4/C5 regressions: complete racing an in-flight acquire leaves zero orphaned child leases, and delegated release honors leaseId ABA fencing", async () => {
    const stateDir = makeTmpStateDir();
    const { poolStore, layers } = makeTestLayers(stateDir);
    const dlgStore = makePoolDelegationStore(stateDir);

    await Effect.runPromise(
      poolStore.upsertSlot({
        slotId: "slot-race-child-1",
        agentId: "bc-racechild1-0000-0000-0000-000000000001",
        vmName: "pool-race-child-1",
        envName: "env-linux",
        platform: "linux",
        hibernateSemantics: "ram_and_disk",
        state: "HOT_IDLE",
        host: "100.64.77.11",
        sshUser: "ubuntu",
        ephemeralRoot: "/dev/shm/cursor-slot",
        reposRoot: "/workspace",
        syncDriver: "rsync",
        freezeStage: "HOT_IDLE",
        updatedAt: new Date().toISOString(),
      }),
    );

    const minted = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 2,
        allowedEnvs: ["env-linux"],
        parentAgentId: "bc-race-parent-c4",
      }),
    );

    const baseDeps = buildPoolServeDeps(stateDir);
    const raceOutcome = await Effect.runPromise(
      Effect.gen(function* () {
        const enteredAcquire = yield* Deferred.make<void>();
        const unblockAcquire = yield* Deferred.make<void>();
        const gatedDeps: typeof baseDeps = {
          ...baseDeps,
          acquire: (params) =>
            Effect.gen(function* () {
              yield* Deferred.succeed(enteredAcquire, undefined);
              yield* Deferred.await(unblockAcquire);
              return yield* baseDeps.acquire(params);
            }),
        };

        const acqFiber = yield* Effect.forkChild(
          handlePoolRpcRequest(
            JSON.stringify({
              schema: POOL_RPC_SCHEMA,
              token: minted.rawToken,
              method: "acquire",
              params: { env: "env-linux", min: 1, max: 1 },
            }),
            gatedDeps,
          ),
        );
        yield* Deferred.await(enteredAcquire);

        // Complete runs to completion while acquire has already passed auth & quota reservation
        const completeResp = yield* handlePoolRpcRequest(
          JSON.stringify({
            schema: POOL_RPC_SCHEMA,
            token: minted.rawToken,
            method: "complete",
            params: { pid: 4242 },
          }),
          gatedDeps,
        );
        yield* Deferred.succeed(unblockAcquire, undefined);
        const acqResp = yield* Fiber.join(acqFiber);
        return { completeResp, acqResp };
      }).pipe(Effect.provide(layers)),
    );

    expect(raceOutcome.completeResp.ok).toBe(true);
    expect(raceOutcome.acqResp.ok).toBe(false);
    if (!raceOutcome.acqResp.ok) {
      expect(raceOutcome.acqResp.error.code).toBe("POOL_DELEGATION_UNAUTHORIZED");
    }
    expect(await Effect.runPromise(poolStore.listActiveLeases())).toHaveLength(0);
    const slotAfterRace = (await Effect.runPromise(poolStore.listSlots())).find((s) => s.slotId === "slot-race-child-1");
    expect(slotAfterRace).toBeDefined();
    expect(["HOT_IDLE", "IDLE_WARM"]).toContain(slotAfterRace!.state);

    // C5 delegated ABA fencing: dlgA's stale leaseId does not clobber dlgB's active lease, while targeting dlgB's active leaseId is forbidden
    const dlgA = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 1,
        allowedEnvs: ["env-linux"],
        parentAgentId: "bc-dlg-a",
      }),
    );
    const dlgB = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 1,
        allowedEnvs: ["env-linux"],
        parentAgentId: "bc-dlg-b",
      }),
    );
    const acqA = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgA.rawToken,
          method: "acquire",
          params: { env: "env-linux", min: 1, max: 1, ttlSeconds: 60 },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(acqA.ok).toBe(true);
    const leaseA = ((acqA as { ok: true; data: { slots: Array<{ leaseId?: string }> } }).data.slots[0]?.leaseId)!;
    expect(leaseA.startsWith("lease_")).toBe(true);

    // Expire leaseA so dlgB re-acquires the exact same slot
    await Effect.runPromise(poolStore.reapExpiredLeases(Date.now() + 120_000));
    const acqB = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgB.rawToken,
          method: "acquire",
          params: { env: "env-linux", min: 1, max: 1, ttlSeconds: 600 },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(acqB.ok).toBe(true);
    const leaseB = ((acqB as { ok: true; data: { slots: Array<{ leaseId?: string }> } }).data.slots[0]?.leaseId)!;
    expect(leaseB).not.toBe(leaseA);

    // Stale release by dlgA with its expired leaseA is an idempotent 0-count release
    const staleRelA = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgA.rawToken,
          method: "release",
          params: { slotId: "slot-race-child-1", leaseId: leaseA },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(staleRelA.ok).toBe(true);
    expect((staleRelA as { ok: true; data: { releasedCount: number } }).data.releasedCount).toBe(0);
    expect((await Effect.runPromise(poolStore.listActiveLeases()))[0]?.leaseId).toBe(leaseB);

    // Cross-tenant attempt by dlgA targeting dlgB's active leaseB is rejected with POOL_DELEGATION_FORBIDDEN
    const crossTenantRel = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgA.rawToken,
          method: "release",
          params: { leaseId: leaseB },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(crossTenantRel.ok).toBe(false);
    if (!crossTenantRel.ok) {
      expect(crossTenantRel.error.code).toBe("POOL_DELEGATION_FORBIDDEN");
    }

    // Foreign slotId or agentId paired with a fabricated leaseId is ALSO rejected with POOL_DELEGATION_FORBIDDEN
    const fakeLeaseForeignSlot = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgA.rawToken,
          method: "release",
          params: { slotId: "slot-race-child-1", leaseId: "lease_fabricated_nonexistent" },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(fakeLeaseForeignSlot.ok).toBe(false);
    if (!fakeLeaseForeignSlot.ok) {
      expect(fakeLeaseForeignSlot.error.code).toBe("POOL_DELEGATION_FORBIDDEN");
    }

    // Interrupting an in-flight 2nd acquire on a LIVE delegation preserves its existing 1st active child lease
    const dlgLive = await Effect.runPromise(
      dlgStore.mint({
        endpoint: `local://${stateDir}`,
        maxVms: 2,
        allowedEnvs: ["env-linux"],
        parentAgentId: "bc-dlg-live-int",
      }),
    );
    await Effect.runPromise(
      poolStore.upsertSlot({
        slotId: "slot-live-child-2",
        agentId: "bc-livechild2-0000-0000-0000-000000000002",
        vmName: "pool-live-child-2",
        envName: "env-linux",
        platform: "linux",
        hibernateSemantics: "ram_and_disk",
        state: "HOT_IDLE",
        host: "100.64.77.12",
        sshUser: "ubuntu",
        ephemeralRoot: "/dev/shm/cursor-slot",
        reposRoot: "/workspace",
        syncDriver: "rsync",
        freezeStage: "HOT_IDLE",
        updatedAt: new Date().toISOString(),
      }),
    );
    const firstLiveAcq = await Effect.runPromise(
      handlePoolRpcRequest(
        JSON.stringify({
          schema: POOL_RPC_SCHEMA,
          token: dlgLive.rawToken,
          method: "acquire",
          params: { env: "env-linux", min: 1, max: 1 },
        }),
        baseDeps,
      ).pipe(Effect.provide(layers)),
    );
    expect(firstLiveAcq.ok).toBe(true);
    const firstLiveLeaseId = ((firstLiveAcq as { ok: true; data: { slots: Array<{ leaseId?: string }> } }).data.slots[0]?.leaseId)!;

    await Effect.runPromise(
      Effect.gen(function* () {
        const enteredSecond = yield* Deferred.make<void>();
        const hangSecond = yield* Deferred.make<void>();
        const slowSecondDeps: typeof baseDeps = {
          ...baseDeps,
          acquire: () =>
            Effect.gen(function* () {
              yield* Deferred.succeed(enteredSecond, undefined);
              return yield* Deferred.await(hangSecond);
            }),
        };
        const secondFiber = yield* Effect.forkChild(
          handlePoolRpcRequest(
            JSON.stringify({
              schema: POOL_RPC_SCHEMA,
              token: dlgLive.rawToken,
              method: "acquire",
              params: { env: "env-linux", min: 1, max: 1 },
            }),
            slowSecondDeps,
          ),
        );
        yield* Deferred.await(enteredSecond);
        yield* Fiber.interrupt(secondFiber);
      }).pipe(Effect.provide(layers)),
    );
    const remainingLive = await Effect.runPromise(poolStore.listActiveLeases(dlgLive.ownerId));
    expect(remainingLive).toHaveLength(1);
    expect(remainingLive[0]?.leaseId).toBe(firstLiveLeaseId);

    // Retried poolComplete after delegation was already revoked still sweeps and releases active child leases
    await Effect.runPromise(dlgStore.revokeForParent({ parentAgentId: "bc-dlg-live-int" }));
    const retriedComplete = await Effect.runPromise(
      poolComplete({
        parentAgentId: "bc-dlg-live-int",
        stateDir,
        __bypassDelegationProxy: true,
      }).pipe(Effect.provide(layers)),
    );
    expect(retriedComplete.releasedChildCount).toBe(1);
    expect(await Effect.runPromise(poolStore.listActiveLeases(dlgLive.ownerId))).toHaveLength(0);
  });
});
