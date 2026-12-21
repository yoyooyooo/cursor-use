import { Database } from "bun:sqlite";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, test } from "bun:test";
import { Deferred, Effect, Fiber } from "effect";
import { makeRuntimeTestLayer } from "../src/host/layers.ts";
import * as operations from "../src/modules/agents/operations.ts";
import {
  callDelegatedPoolRpc,
  PoolBridgeRegistry,
  PoolDelegationStoreTag,
  servePoolReverseBridge,
} from "../src/modules/bridge/delegation.ts";
import { PoolStore } from "../src/modules/pool/ports.ts";
import { buildPoolServeDeps, poolAcquire, poolComplete, poolRenew, poolStatus } from "../src/modules/pool/service.ts";
import { VmTransport } from "../src/modules/vm/service.ts";
import { IdGen } from "../src/platform/id-gen.ts";
import { QuotaStore } from "../src/platform/quota.ts";
import { ReceiptStore } from "../src/platform/receipts.ts";
import { traceEvents } from "../src/platform/trace.ts";
import { vmReconcile } from "../src/workflows/vm-lifecycle.ts";
import { JobStore } from "../src/workflows/job.ts";
import { driveWithTestClock } from "./helpers/virtual-clock.ts";

const silentVmTransport: typeof VmTransport.Service = {
  tailscalePeers: () => Effect.succeed([]),
  hasLocalBinary: () => Effect.succeed(true),
  sshExec: ({ remoteCommand }) =>
    Effect.succeed({
      exitCode: 0,
      stdout: remoteCommand.includes("POOL_SLOT_READY")
        ? "POOL_SLOT_READY\n"
        : remoteCommand.includes("HOLD_CONFIRMED")
          ? "HOLD_CONFIRMED\n"
          : "",
      stderr: "",
    }),
  sshInteractive: () => Effect.succeed(0),
  rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
  scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
  isInteractiveTty: () => false,
};

describe("Wave 3B: StateDb resource gate, Context.Service/Layer DI, and structured concurrency (AH-1711)", () => {
  test("pure :memory: makeRuntimeTestLayer runs full stores, launch, pool, delegation, and trace with zero disk writes or leaked handles", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-mem-guard-"));
    const untouchedStateDir = join(sandbox, "must-never-exist");
    const previousStateEnv = process.env.CURSOR_USE_STATE_DIR;
    process.env.CURSOR_USE_STATE_DIR = untouchedStateDir;

    let dbClosedCount = 0;
    try {
      const layer = makeRuntimeTestLayer({
        idSeedPrefix: "cafebabe",
        onDbClose: () => {
          dbClosedCount += 1;
        },
        vmTransport: silentVmTransport,
        fetch: async (url, init) => {
          if (url.endsWith("/v1/me")) {
            return Response.json({ userId: "user-mem", apiKeyName: "mem-key" });
          }
          if (url.endsWith("/v1/models")) {
            return Response.json({
              items: [
                {
                  id: "composer-2.5",
                  parameters: [{ id: "thinking_level", values: [{ value: "low" }, { value: "medium" }] }],
                },
              ],
            });
          }
          if (url.endsWith("/v1/agents") && (init.method ?? "GET") === "POST") {
            const parsedBody = (init.body ? await new Response(init.body).json() : {}) as {
              agentId?: string;
              id?: string;
            };
            const echoedId = parsedBody.agentId ?? parsedBody.id ?? "bc-mem-agent-1";
            return Response.json({
              agent: {
                id: echoedId,
                status: "RUNNING",
                latestRunId: "run-mem-1",
                env: { type: "cloud" },
                repos: [],
              },
              run: {
                id: "run-mem-1",
                agentId: echoedId,
                status: "RUNNING",
              },
            });
          }
          if (url.includes("/v1/agents/")) {
            const seg = url.split("/v1/agents/")[1]?.split("/")[0] ?? "bc-mem-warm-01";
            return Response.json({ id: seg, status: "RUNNING", latestRunId: "run-mem-warm" });
          }
          return Response.json({});
        },
      });

      const outcome = await Effect.runPromise(
        Effect.gen(function* () {
          const idGen = yield* IdGen;
          const u1 = yield* idGen.nextUuid;
          const u2 = yield* idGen.nextUuid;

          const launched = yield* operations.launch({
            requestId: "req-mem-launch-1",
            prompt: "verify pure in-memory layer",
            scratch: true,
            model: "composer-2.5",
          });

          const quota = yield* QuotaStore;
          yield* quota.tripBar({ bar: "bar1", modelId: "composer-2.5", cooldownSeconds: 60 });

          const pool = yield* PoolStore;
          yield* pool.upsertSlot({
            slotId: "slot-mem-01",
            agentId: "bc-mem-warm-01",
            vmName: "pool-mem-01",
            envName: "linux-test",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "HOT_IDLE",
            host: "100.64.0.11",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/workspace",
            syncDriver: "rsync",
            updatedAt: new Date().toISOString(),
          });

          const acquired = yield* poolAcquire({
            env: "linux-test",
            min: 1,
            max: 1,
            ownerId: "eco-worker",
            priority: "eco",
            requestId: "req-mem-pool-1",
            includeSelf: false,
          });
          if (acquired.dryRun) throw new Error("expected live in-memory acquire");

          // Trigger cooperative preemption against the eco lease via high-priority claim
          const highFail = yield* Effect.result(
            poolAcquire({
              env: "linux-test",
              min: 1,
              max: 1,
              ownerId: "high-worker",
              priority: "high",
              maxActiveVms: 1,
              requestId: "req-mem-high-1",
              includeSelf: false,
            }),
          );
          expect(highFail._tag).toBe("Failure");

          const renewed = yield* poolRenew({
            ownerId: "eco-worker",
            slotId: "slot-mem-01",
            ttlSeconds: 600,
          });

          const dlgStore = yield* PoolDelegationStoreTag;
          const minted = yield* dlgStore.mint({
            endpoint: "ssh://ubuntu@100.64.0.1",
            maxVms: 2,
            allowedEnvs: ["linux-test"],
            parentAgentId: launched.receipt.agentId,
          });

          const jobs = yield* JobStore;
          yield* jobs.insert({
            schema: "v1",
            jobId: "job_mem_1",
            requestId: "req-job-mem-1",
            account: "acct-mem",
            fingerprint: "fp-mem",
            agentId: launched.receipt.agentId,
            runId: "run-mem-1",
            state: "submitted",
            platform: "linux",
            target: "scratch",
            command: "echo ok",
            bundleName: "job-mem-1-out",
            artifactsDir: "/opt/cursor/artifacts",
            chunkMb: 32,
            drainAfterSeconds: 300,
            epochCurrent: 1,
            epochMax: 1,
            epochFence: "fence-1",
            resumeCount: 0,
            stagedMode: "none",
            remoteWorkdir: "/workspace",
            archived: false,
            createdAt: new Date().toISOString(),
            updatedAt: new Date().toISOString(),
          });

          const completed = yield* poolComplete({
            delegationId: minted.info.delegationId,
            ownerId: "eco-worker",
            parentAgentId: launched.receipt.agentId,
          });

          const slotTrace = yield* traceEvents({ selector: "slot-mem-01" });
          const barTrace = yield* traceEvents({ selector: launched.receipt.agentId });
          const receipts = yield* (yield* ReceiptStore).list();
          const savedJobs = yield* jobs.list();

          return {
            u1,
            u2,
            launchedState: launched.receipt.state,
            renewed,
            completed,
            slotTraceTypes: slotTrace.events.map((e) => e.eventType),
            barTraceTypes: barTrace.events.map((e) => e.eventType),
            receiptCount: receipts.length,
            jobCount: savedJobs.length,
          };
        }).pipe(Effect.provide(layer)),
      );

      expect(outcome.u1).toBe("cafebabe-0000-4000-8000-000000000001");
      expect(outcome.u2).toBe("cafebabe-0000-4000-8000-000000000002");
      expect(outcome.launchedState).toBe("submitted");
      expect(outcome.renewed.preempted).toBe(true);
      expect(outcome.renewed.reason).toBe("tier_preempted_by_high");
      expect(outcome.completed.releasedChildCount).toBe(1);
      expect(outcome.completed.revokedDelegationIds).toHaveLength(1);
      expect(outcome.slotTraceTypes).toContain("lease_acquire");
      expect(outcome.slotTraceTypes).toContain("lease_renew");
      expect(outcome.barTraceTypes).toContain("cascade_reap");
      expect(outcome.receiptCount).toBe(1);
      expect(outcome.jobCount).toBe(1);
      expect(dbClosedCount).toBe(1);
      expect(existsSync(untouchedStateDir)).toBe(false);
    } finally {
      if (previousStateEnv === undefined) delete process.env.CURSOR_USE_STATE_DIR;
      else process.env.CURSOR_USE_STATE_DIR = previousStateEnv;
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("pre-existing state.sqlite ledger (including legacy pool_delegations schema) upgrades and reads/writes non-destructively", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-legacy-db-"));
    let closed = false;
    try {
      const dbPath = join(stateDir, "state.sqlite");
      const rawDb = new Database(dbPath, { create: true });
      rawDb.exec(`
        PRAGMA journal_mode = WAL;
        CREATE TABLE receipts (request_id TEXT PRIMARY KEY, account TEXT NOT NULL, fingerprint TEXT NOT NULL, state TEXT NOT NULL, data TEXT NOT NULL);
        INSERT INTO receipts VALUES (
          'legacy-req-1',
          'acct-1',
          'fp-1',
          'submitted',
          '{"requestId":"legacy-req-1","operation":"launch","account":"acct-1","fingerprint":"fp-1","agentId":"bc-legacy-01","state":"submitted","createdAt":"2026-12-01T00:00:00.000Z","updatedAt":"2026-12-01T00:00:00.000Z"}'
        );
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
          created_at TEXT NOT NULL
        );
        INSERT INTO pool_delegations VALUES (
          'dlg_legacy0001',
          '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
          'bc-legacy-01',
          NULL,
          'delegated:dlg_legacy0001',
          2,
          '["linux-test"]',
          900,
          4102444800000,
          4102444800000,
          NULL,
          1760000000000,
          '2026-12-01T00:00:00.000Z'
        );
        CREATE TABLE lifecycle_events (
          event_id INTEGER PRIMARY KEY AUTOINCREMENT,
          created_at_ms INTEGER NOT NULL,
          event_type TEXT NOT NULL,
          agent_id TEXT,
          vm_name TEXT,
          slot_id TEXT,
          lease_id TEXT,
          job_id TEXT,
          delegation_id TEXT,
          request_id TEXT,
          details_json TEXT NOT NULL
        );
        INSERT INTO lifecycle_events (created_at_ms, event_type, agent_id, details_json)
        VALUES (${Date.now()}, 'lease_acquire', 'bc-legacy-01', '{"legacy":true}');
      `);
      rawDb.close();

      const layer = makeRuntimeTestLayer({
        stateDir,
        onDbClose: () => {
          closed = true;
        },
      });

      const verified = await Effect.runPromise(
        Effect.gen(function* () {
          const receipts = yield* ReceiptStore;
          const legacyReceipt = yield* receipts.get("legacy-req-1");
          const dlgStore = yield* PoolDelegationStoreTag;
          const active = yield* dlgStore.listActiveForParent({ parentAgentId: "bc-legacy-01" });
          yield* dlgStore.updateEndpoint("dlg_legacy0001", "ssh://ubuntu@100.64.0.9");
          const afterUpdate = yield* dlgStore.listActiveForParent({ parentAgentId: "bc-legacy-01" });
          const trace = yield* traceEvents({ selector: "bc-legacy-01" });
          return { legacyReceipt, active, afterUpdate, trace };
        }).pipe(Effect.provide(layer)),
      );

      expect(verified.legacyReceipt.agentId).toBe("bc-legacy-01");
      expect(verified.active).toHaveLength(1);
      expect(verified.afterUpdate[0]?.endpoint).toBe("ssh://ubuntu@100.64.0.9");
      expect(verified.trace.events).toHaveLength(1);
      expect(closed).toBe(true);
    } finally {
      rmSync(stateDir, { recursive: true, force: true });
    }
  });

  test("vmReconcile Semaphore strictly bounds in-flight pin reconciliations to --concurrency", async () => {
    const nowSec = Math.floor(Date.now() / 1000);
    const nowIso = new Date(nowSec * 1000).toISOString();
    const pinIds = Array.from({ length: 8 }, (_, idx) => ({
      agentId: `bc-sem-pin-${idx + 1}`,
      host: `100.64.10.${idx + 1}`,
      vmName: `sem-vm-${idx + 1}`,
    }));

    let discoveryPhaseDone = false;
    let inFlightReconciles = 0;
    let peakInFlightReconciles = 0;

    const transport: typeof VmTransport.Service = {
      ...silentVmTransport,
      tailscalePeers: () =>
        Effect.succeed(
          pinIds.map((p) => ({
            ip: p.host,
            hostName: p.vmName,
            dnsName: `${p.vmName}.example.ts.net.`,
            online: true,
            tags: ["tag:cursor-vm"],
          })),
        ),
      sshExec: ({ host, remoteCommand }) =>
        Effect.gen(function* () {
          const matched = pinIds.find((p) => p.host === host);
          const vmName = matched?.vmName ?? "sem-vm";
          if (!discoveryPhaseDone) {
            // Probe script returns LEASE_EXPIRING (remaining 300s <= extendBelow) so Step 5 triggers extendOverSsh
            const probeJson = JSON.stringify({
              version: 1,
              agentId: matched?.agentId,
              host,
              hostname: vmName,
              user: "ubuntu",
              startedAtEpoch: nowSec - 1200,
              expiresAtEpoch: nowSec + 300,
              ttlSeconds: 3600,
              vmName,
              runId: "run-sem-active",
            });
            return {
              exitCode: 0,
              stdout: `NOW=${nowSec}\nHOST=${vmName}\nRSYNC=1\nEXP=${nowSec + 300}\n---JSON---\n${probeJson}\n---CURSOR_USE_PERSIST_JSON---\n${probeJson}\n`,
              stderr: "",
            };
          }
          if (remoteCommand.includes("base64 -d")) {
            inFlightReconciles += 1;
            if (inFlightReconciles > peakInFlightReconciles) {
              peakInFlightReconciles = inFlightReconciles;
            }
            yield* Effect.sleep("25 millis");
            inFlightReconciles -= 1;
          }
          return {
            exitCode: 0,
            stdout: `NOW=${nowSec}\nEXP=${nowSec + 3600}\nHOST=${vmName}\nRSYNC=1\n`,
            stderr: "",
          };
        }),
    };

    const layer = makeRuntimeTestLayer({ vmTransport: transport });

    const summary = await Effect.runPromise(
      Effect.gen(function* () {
        const store = yield* ReceiptStore;
        for (const p of pinIds) {
          yield* store.upsertPin({
            agentId: p.agentId,
            vmName: p.vmName,
            host: p.host,
            sshUser: "ubuntu",
            tailscaleTag: "tag:cursor-vm",
            ttlSeconds: 3600,
            maxHours: 24,
            rolloverAfterSeconds: 84_600,
            status: "active",
            pinnedAt: nowIso,
            pinnedAtEpoch: nowSec - 1200,
            maxExpiresAt: new Date((nowSec + 86_400) * 1000).toISOString(),
            maxExpiresAtEpoch: nowSec + 86_400,
            updatedAt: nowIso,
          });
        }
        // Flip flag right as listVms finishes inside vmReconcile: wrap tailscalePeers -> probe -> reconcile
        const origPeers = transport.tailscalePeers;
        let probesSeen = 0;
        const gatedTransport: typeof VmTransport.Service = {
          ...transport,
          tailscalePeers: origPeers,
          sshExec: (opts) =>
            Effect.gen(function* () {
              if (!discoveryPhaseDone) {
                probesSeen += 1;
                const res = yield* transport.sshExec(opts);
                if (probesSeen >= pinIds.length) {
                  discoveryPhaseDone = true;
                }
                return res;
              }
              return yield* transport.sshExec(opts);
            }),
        };
        return yield* driveWithTestClock(
          vmReconcile({ concurrency: 3, tailscaleTag: "tag:cursor-vm" }).pipe(
            Effect.provideService(VmTransport, gatedTransport),
          ),
          { initialTimeMs: nowSec * 1000, stepMs: 25 },
        );
      }).pipe(Effect.provide(layer)),
    );

    expect(summary.activePinCount).toBe(8);
    expect(summary.extendedCount).toBe(8);
    expect(summary.failedCount).toBe(0);
    expect(peakInFlightReconciles).toBeGreaterThanOrEqual(2);
    expect(peakInFlightReconciles).toBeLessThanOrEqual(3);
  });

  test("interrupting a high-priority poolAcquire Fiber deterministically rolls back claimed warm leases and restores preempted eco flag", async () => {
    const enteredHealGate = Deferred.makeUnsafe<void>();
    const blockHealForever = Deferred.makeUnsafe<void>();

    const blockingVmTransport: typeof VmTransport.Service = {
      ...silentVmTransport,
      sshExec: ({ host, remoteCommand }) =>
        host === "100.64.20.2"
          ? Effect.gen(function* () {
              yield* Deferred.succeed(enteredHealGate, undefined);
              yield* Deferred.await(blockHealForever);
              return { exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" };
            })
          : silentVmTransport.sshExec({ host, user: "ubuntu", remoteCommand }),
    };

    const layer = makeRuntimeTestLayer({
      vmTransport: blockingVmTransport,
      fetch: async (url) => {
        const seg = url.split("/v1/agents/")[1]?.split("/")[0] ?? "bc-slot";
        return Response.json({ id: seg, status: "RUNNING", latestRunId: "run-active" });
      },
    });

    const verified = await Effect.runPromise(
      Effect.gen(function* () {
        const pool = yield* PoolStore;
        const nowIso = new Date().toISOString();
        yield* pool.upsertSlot({
          slotId: "slot-eco-1",
          agentId: "bc-eco-slot-1",
          envName: "linux-pool",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "HOT_IDLE",
          host: "100.64.20.1",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          updatedAt: nowIso,
        });
        yield* pool.upsertSlot({
          slotId: "slot-warm-2",
          agentId: "bc-warm-slot-2",
          envName: "linux-pool",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "HOT_IDLE",
          host: "100.64.20.2",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          updatedAt: nowIso,
        });

        // First acquire slot-eco-1 as an eco lease
        yield* poolAcquire({
          env: "linux-pool",
          min: 1,
          max: 1,
          ownerId: "eco-holder",
          priority: "eco",
          requestId: "req-eco-hold-1",
          includeSelf: false,
        });

        // Fork a high-priority acquire requesting 2 slots with maxActiveVms=2 (claims slot-warm-2 AND preempts slot-eco-1!)
        const highFiber = yield* Effect.forkChild(
          poolAcquire({
            env: "linux-pool",
            min: 2,
            max: 2,
            ownerId: "high-requester",
            priority: "high",
            maxActiveVms: 2,
            requestId: "req-high-cancel",
            includeSelf: false,
          }),
        );

        // Wait until slot-warm-2 has been claimed in SQLite and entered verifyAndHealWarmSlot
        yield* Deferred.await(enteredHealGate);
        const midStatus = yield* poolStatus({ env: "linux-pool", syncLive: false });
        expect(midStatus.activeLeaseCount).toBe(2);
        expect(midStatus.preemptedLeaseCount).toBe(1);

        // Interrupt the high-priority acquire Fiber mid-flight!
        yield* Fiber.interrupt(highFiber);

        const postStatus = yield* poolStatus({ env: "linux-pool", syncLive: false });
        const slots = yield* pool.listSlots({ envName: "linux-pool" });
        const warmSlot2 = slots.find((s) => s.slotId === "slot-warm-2");
        return { postStatus, warmSlot2State: warmSlot2?.state };
      }).pipe(Effect.provide(layer)),
    );

    expect(verified.postStatus.activeLeaseCount).toBe(1);
    expect(verified.postStatus.preemptedLeaseCount).toBe(0);
    expect(verified.warmSlot2State).toBe("HOT_IDLE");
  });

  test("servePoolReverseBridge Scope + Latch + FiberMap supervises RPC fibers and cleans up deterministically on Fiber interruption", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-bridge-fibermap-"));
    try {
      const binDir = join(sandbox, "bin");
      mkdirSync(binDir, { recursive: true });
      const fakeSsh = join(binDir, "fake-ssh");
      writeFileSync(
        fakeSsh,
        `#!/usr/bin/env bash
set -eu
printf 'CU_BRIDGE_READY\\n'
cat >/dev/null
`,
      );
      chmodSync(fakeSsh, 0o755);

      const readyFile = join(sandbox, "ready.json");
      const rpcEntered = Deferred.makeUnsafe<void>();
      let rpcInterrupted = false;

      const layer = makeRuntimeTestLayer({ stateDir: sandbox, vmTransport: silentVmTransport });

      await Effect.runPromise(
        Effect.gen(function* () {
          const dlgStore = yield* PoolDelegationStoreTag;
          const registry = yield* PoolBridgeRegistry;
          const minted = yield* dlgStore.mint({
            endpoint: "reverse",
            maxVms: 2,
            allowedEnvs: ["linux-test"],
            parentAgentId: "bc-bridge-sup-parent",
          });

          const baseDeps = buildPoolServeDeps(sandbox);
          const slowDeps = {
            ...baseDeps,
            listSlots: () =>
              Effect.gen(function* () {
                yield* Deferred.succeed(rpcEntered, undefined);
                return yield* Effect.never;
              }).pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    rpcInterrupted = true;
                  }),
                ),
              ),
          };

          const bridgeFiber = yield* Effect.forkChild(
            servePoolReverseBridge(slowDeps, {
              stateDir: sandbox,
              delegationId: minted.info.delegationId,
              vmHost: "100.64.30.1",
              sshUser: "ubuntu",
              readyFile,
              sshBin: fakeSsh,
            }),
          );

          while (!existsSync(readyFile)) {
            yield* Effect.sleep("20 millis");
          }
          expect(yield* registry.activeCount).toBe(1);
          const readyMeta = JSON.parse(readFileSync(readyFile, "utf8")) as { localPort: number };

          // Start a slow `status` RPC call (which calls `deps.listSlots`) in background
          const clientFiber = yield* Effect.forkChild(
            Effect.result(
              callDelegatedPoolRpc({
                endpoint: `tcp://127.0.0.1:${readyMeta.localPort}`,
                token: minted.rawToken,
                method: "status",
                timeoutMs: 5_000,
              }),
            ),
          );

          yield* Deferred.await(rpcEntered);
          // Interrupt the bridge Fiber directly: Scope must interrupt FiberMap (RPC + watchdog), close server & ssh, and remove metadata!
          yield* Fiber.interrupt(bridgeFiber);
          const clientOutcome = yield* Fiber.join(clientFiber);
          expect(clientOutcome._tag).toBe("Failure");
          expect(rpcInterrupted).toBe(true);
          expect(yield* registry.activeCount).toBe(0);
          expect(existsSync(join(sandbox, "bridges", `${minted.info.delegationId}.json`))).toBe(false);

          // Verify TCP port is closed
          const connectable = yield* Effect.promise(
            () =>
              new Promise<boolean>((res) => {
                const sock = createConnection({ host: "127.0.0.1", port: readyMeta.localPort });
                sock.once("connect", () => {
                  sock.destroy();
                  res(true);
                });
                sock.once("error", () => res(false));
              }),
          );
          expect(connectable).toBe(false);
        }).pipe(Effect.provide(layer)),
      );
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
