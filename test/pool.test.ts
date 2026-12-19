import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BunServices } from "@effect/platform-bun";
import { Effect, Layer, Stream } from "effect";
import { ArtifactDownloader } from "../src/artifact-download.ts";
import { CursorApi } from "../src/cursor-api.ts";
import { Fault } from "../src/errors.ts";
import * as operations from "../src/operations.ts";
import {
  assertZeroKeyDescriptor,
  makePoolStore,
  PoolStore,
  poolAcquire,
  poolRelease,
  poolStatus,
  type PoolSlotDescriptor,
} from "../src/pool.ts";
import { makeQuotaStore, QuotaStore } from "../src/quota.ts";
import { makeReceiptStore, ReceiptStore } from "../src/receipts.ts";
import { VmTransport } from "../src/vm.ts";

describe("AH-1679 multi-platform warm pool, Slot-0 guard & Zero-Key slot descriptors", () => {
  test("assertZeroKeyDescriptor enforces cursor-use.pool.descriptor.v1 schema and blocks any secret leakage", () => {
    const clean: PoolSlotDescriptor = {
      schema: "cursor-use.pool.descriptor.v1",
      slotId: "slot-12345678",
      agentId: "bc-12345678-1111-2222-3333-444444444444",
      requestId: "req-pool-01",
      envName: "env-macos",
      platform: "macos",
      hibernateSemantics: "disk_only",
      sshUser: "lume",
      tailscaleHost: "100.64.10.20",
      host: "100.64.10.20",
      dnsName: "cursor-cloud-mac.example.ts.net",
      ephemeralRoot: "/private/tmp/cursor-ephemeral-501",
      reposRoot: "/Users/lume/agent/repos",
      expiresAt: "2026-12-19T12:00:00.000Z",
      leaseExpiresAt: "2026-12-19T12:00:00.000Z",
      syncDriver: "rsync",
      selfCompute: false,
      preempted: false,
    };
    expect(assertZeroKeyDescriptor(clean, "my-secret-token-xyz")).toEqual(clean);

    expect(() =>
      assertZeroKeyDescriptor({ ...clean, dnsName: "crsr_1234567890abcdef" }, "other"),
    ).toThrow();
    expect(() =>
      assertZeroKeyDescriptor({ ...clean, requestId: "leak-my-secret-token-xyz" }, "my-secret-token-xyz"),
    ).toThrow();
  });

  test("concurrent warm-pool claims prevent split-brain double lease, reuse warm slots without minting new bc-* VMs, heal macOS IP rotation, and mark archived agents", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-pool-test-"));
    try {
      const stateDir = join(sandbox, "state");
      const poolStore = makePoolStore(stateDir);
      const receiptStore = makeReceiptStore(stateDir);
      const quotaStore = makeQuotaStore(stateDir);

      // Seed 1 warm Linux slot and 1 macOS slot whose IP rotated from 100.64.0.10 -> 100.64.0.99
      await Effect.runPromise(poolStore.upsertSlot({
        slotId: "slot-linux001",
        agentId: "bc-linux001-aaaa-bbbb-cccc-111111111111",
        vmName: "pool-tts-warm1",
        envName: "tts",
        platform: "linux",
        hibernateSemantics: "ram_and_disk",
        state: "HOT_IDLE",
        host: "100.64.1.10",
        dnsName: "vm-linux-1.example.ts.net",
        sshUser: "ubuntu",
        ephemeralRoot: "/dev/shm",
        reposRoot: "/workspace",
        syncDriver: "rsync",
        freezeStage: "HOT_IDLE",
        vmLeaseExpiresAtMs: Date.now() + 600_000,
        lastProbedAtMs: Date.now(),
        updatedAt: new Date().toISOString(),
      }));

      await Effect.runPromise(poolStore.upsertSlot({
        slotId: "slot-macos001",
        agentId: "bc-macos001-aaaa-bbbb-cccc-222222222222",
        vmName: "pool-macos-warm1",
        envName: "env-macos",
        platform: "macos",
        hibernateSemantics: "disk_only",
        state: "HOT_IDLE",
        host: "100.64.0.10", // Stale pre-sleep IP
        dnsName: "vm-macos-1.example.ts.net",
        sshUser: "lume",
        ephemeralRoot: "/private/tmp/cursor-ephemeral-501",
        reposRoot: "/Users/lume/agent/repos",
        syncDriver: "rsync",
        freezeStage: "HOT_IDLE",
        updatedAt: new Date().toISOString(),
      }));

      // Concurrent claim test: 2 callers race for the single `tts` warm slot -> exactly 1 wins!
      const [c1, c2] = await Promise.all([
        Effect.runPromise(poolStore.claimWarmSlots({
          envName: "tts",
          count: 1,
          requestIdPrefix: "race-1",
          ownerId: "worker-a",
          priority: "eco",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 24,
        })),
        Effect.runPromise(poolStore.claimWarmSlots({
          envName: "tts",
          count: 1,
          requestIdPrefix: "race-2",
          ownerId: "worker-b",
          priority: "eco",
          ttlSeconds: 600,
          keepWarmSeconds: 900,
          maxActiveVms: 24,
        })),
      ]);
      expect(c1.claimed.length + c2.claimed.length).toBe(1);

      // Release back to IDLE_WARM
      await Effect.runPromise(poolStore.releaseLeases({
        slotId: "slot-linux001",
        nextSlotState: "IDLE_WARM",
        reason: "keep-warm",
      }));

      let agentLaunches = 0;
      const sshCommands: Array<{ host: string; user: string; cmd: string }> = [];

      const fakeApi = Layer.succeed(CursorApi, {
        request: (method, path) => Effect.sync(() => {
          if (method === "POST" && path === "/v1/agents") {
            agentLaunches += 1;
          }
          if (method === "POST" && path.endsWith("/archive")) {
            const id = path.split("/")[3]!;
            return { id, status: "ARCHIVED" };
          }
          throw new Fault({ code: "UNEXPECTED_API", message: `${method} ${path}` });
        }),
        events: () => Stream.empty,
      });

      const fakeVm = Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([
          {
            ip: "100.64.1.10",
            hostName: "pool-tts-warm1",
            dnsName: "vm-linux-1.example.ts.net",
            online: true,
            tags: ["tag:cursor-cloud"],
          },
          {
            ip: "100.64.0.99", // Rotated post-wake IP for macOS VM!
            hostName: "pool-macos-warm1",
            dnsName: "vm-macos-1.example.ts.net",
            online: true,
            tags: ["tag:cursor-cloud"],
          },
        ]),
        sshExec: (req) => Effect.sync(() => {
          sshCommands.push({ host: req.host, user: req.user, cmd: req.remoteCommand });
          if (req.host === "100.64.0.10") {
            return { exitCode: 255, stdout: "", stderr: "stale IP unreachable" };
          }
          if (req.remoteCommand.includes("POOL_SLOT_READY")) {
            return { exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" };
          }
          return { exitCode: 0, stdout: "NOW=1797670000\nHOST=vm\nRSYNC=1\nEXP=\n---JSON---\n{}\n---CURSOR_USE_PERSIST_JSON---\n{}", stderr: "" };
        }),
        hasLocalBinary: () => Effect.succeed(true),
        rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        sshInteractive: () => Effect.succeed(0),
        isInteractiveTty: () => false,
      });

      const testLayer = Layer.mergeAll(
        BunServices.layer,
        fakeApi,
        fakeVm,
        Layer.succeed(ArtifactDownloader, { download: () => Effect.fail(new Fault({ code: "UNUSED", message: "unused" })) }),
        Layer.succeed(ReceiptStore, receiptStore),
        Layer.succeed(QuotaStore, quotaStore),
        Layer.succeed(PoolStore, poolStore),
      );

      const prevHome = process.env.HOME;
      process.env.HOME = sandbox;
      try {
        // 1. Acquire warm Linux slot -> 0 cold launches, exports zero-key descriptor file
        const descFile = join(sandbox, "slot.json");
        const acqLinux = await Effect.runPromise(
          poolAcquire({
            env: "tts",
            min: 1,
            max: 1,
            ownerId: "tts-runner",
            priority: "eco",
            exportDescriptor: true,
            descriptorOut: descFile,
          }).pipe(Effect.provide(testLayer)),
        );
        if (acqLinux.dryRun) throw new Error("expected non-dryRun");
        expect(acqLinux.warmedCount).toBe(1);
        expect(acqLinux.coldLaunchedCount).toBe(0);
        expect(agentLaunches).toBe(0);
        expect(acqLinux.descriptor?.sshUser).toBe("ubuntu");
        expect(acqLinux.descriptor?.hibernateSemantics).toBe("ram_and_disk");
        expect(JSON.parse(readFileSync(descFile, "utf8")).tailscaleHost).toBe("100.64.1.10");

        // 2. Cooperative preemption: high-priority acquire with maxActiveVms=1 preempts active eco lease
        await expect(
          Effect.runPromise(
            poolAcquire({
              env: "tts",
              min: 1,
              max: 1,
              priority: "high",
              maxActiveVms: 1,
            }).pipe(Effect.provide(testLayer))),
        ).rejects.toMatchObject({ code: "POOL_CAPACITY_EXHAUSTED" });
        const stAfterPreempt = await Effect.runPromise(poolStatus({ syncLive: false }).pipe(Effect.provide(testLayer)));
        expect(stAfterPreempt.preemptedLeaseCount).toBe(1);
        expect(stAfterPreempt.events[0]?.type).toBe("DRAINING");

        // Release Linux slot with keep-warm 15m
        const relLinux = await Effect.runPromise(
          poolRelease({ ownerId: "tts-runner", keepWarm: "15m" }).pipe(Effect.provide(testLayer)),
        );
        expect(relLinux.releasedCount).toBe(1);
        expect(relLinux.archivedCount).toBe(0);

        // 3. Acquire macOS slot with stale IP -> auto-resolves rotated Tailscale IP 100.64.0.99 & passes MACOS_KEEP_SIMULATOR=1
        const acqMac = await Effect.runPromise(
          poolAcquire({
            env: "env-macos",
            min: 1,
            max: 1,
            keepSimulator: true,
            exportDescriptor: true,
          }).pipe(Effect.provide(testLayer)),
        );
        if (acqMac.dryRun) throw new Error("expected non-dryRun");
        expect(acqMac.descriptor?.host).toBe("100.64.0.99");
        expect(acqMac.descriptor?.sshUser).toBe("lume");
        expect(acqMac.descriptor?.ephemeralRoot).toBe("/private/tmp/cursor-ephemeral-501");
        expect(sshCommands.some((c) => c.host === "100.64.0.99" && c.cmd.includes("MACOS_KEEP_SIMULATOR=1"))).toBe(true);

        // 4. Cloud VM Slot-0 anti-self-lock & anti-suicide archive guard
        const acqSelf = await Effect.runPromise(
          poolAcquire({
            env: "tts",
            min: 2,
            max: 2,
            includeSelf: true,
            selfEnv: { CURSOR_AGENT_ID: "bc-self0001-1111-2222-3333-444444444444", CURSOR_SELF_TAILSCALE_IP: "100.64.9.9" },
          }).pipe(Effect.provide(testLayer)),
        );
        expect(acqSelf.slots[0]?.slotId).toBe("slot-0");
        expect(acqSelf.slots[0]?.selfCompute).toBe(true);
        expect(acqSelf.slots[1]?.slotId).toBe("slot-linux001");

        const relSelf = await Effect.runPromise(
          poolRelease({
            slotId: "slot-0",
            archive: true,
            selfEnv: { CURSOR_AGENT_ID: "bc-self0001-1111-2222-3333-444444444444" },
          }).pipe(Effect.provide(testLayer)),
        );
        expect(relSelf.selfProtected).toBe(true);
        expect(relSelf.archivedCount).toBe(0);

        // 5. operations.archiveAgent marks pool slot ARCHIVED automatically
        await Effect.runPromise(
          operations.archiveAgent("bc-linux001-aaaa-bbbb-cccc-111111111111").pipe(Effect.provide(testLayer)),
        );
        const slotsAfterArchive = await Effect.runPromise(poolStore.listSlots({ envName: "tts" }));
        expect(slotsAfterArchive[0]?.state).toBe("ARCHIVED");
      } finally {
        process.env.HOME = prevHome;
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
