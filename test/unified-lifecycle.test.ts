import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer } from "effect";
import { forwardToRemoteHost } from "../src/host/remote-host.ts";
import {
  buildFencedWarmReleaseScript,
  makePoolStore,
  poolAcquire,
  poolRelease,
  poolRenew,
  poolStatus,
  PoolStore,
  scoreWarmSlotCandidate,
} from "../src/modules/pool/service.ts";
import { VM_MAX_RUN_HARD_TIMEOUT_SECONDS, VmTransport } from "../src/modules/vm/service.ts";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { inferCallerPoolContext, parseGitRemoteRepoSlug } from "../src/platform/caller-context.ts";
import { parseSshHostUrl } from "../src/platform/config.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { makeQuotaStore, QuotaStore } from "../src/platform/quota.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import { Fault } from "../src/kernel/errors.ts";
import { vmDown, vmExec, vmSync } from "../src/workflows/vm-lifecycle.ts";

describe("v0.13.0 unified minimal VM/Pool lifecycle & zero-boilerplate Agent contract", () => {
  test("1. inferCallerPoolContext extracts Git affinity, purpose, and ownerId, and remote-host injects them on pool acquire", () => {
    expect(parseGitRemoteRepoSlug("https://token@github.com/acme/nebula-core.git")).toBe("acme/nebula-core");
    expect(parseGitRemoteRepoSlug("git@github.com:acme/nebula-core.git")).toBe("acme/nebula-core");
    expect(parseGitRemoteRepoSlug("ssh://git@gitlab.example.com/org/sub/service.git")).toBe("sub/service");

    const inferredGit = inferCallerPoolContext({
      cwd: "/tmp/nebula-core",
      env: { USER: "alice" },
      hostName: "workstation.local",
      pid: 4242,
      gitProbe: (_cwd, args) => {
        const key = args.join(" ");
        if (key === "rev-parse --show-toplevel") return "/tmp/nebula-core";
        if (key === "config --get remote.origin.url") return "git@github.com:acme/nebula-core.git";
        if (key === "rev-parse --abbrev-ref HEAD") return "feat/zero-ceremony";
        return undefined;
      },
    });
    expect(inferredGit).toEqual({
      affinity: "acme/nebula-core",
      purpose: "acme/nebula-core@feat/zero-ceremony",
      ownerId: "workstation:alice:4242",
    });

    const inferredNonGit = inferCallerPoolContext({
      cwd: "/tmp/plain-dir",
      env: { USER: "bob" },
      hostName: "laptop",
      pid: 99,
      gitProbe: () => undefined,
    });
    expect(inferredNonGit.affinity).toBeUndefined();
    expect(inferredNonGit.purpose).toBeUndefined();
    expect(inferredNonGit.ownerId).toBe("laptop:bob:99");

    const scratch = mkdtempSync(join(tmpdir(), "cu-v13-fwd-"));
    try {
      const repoDir = join(scratch, "repo");
      mkdirSync(repoDir, { recursive: true });
      spawnSync("git", ["init", "-b", "main"], { cwd: repoDir });
      spawnSync("git", ["remote", "add", "origin", "https://github.com/acme/orbital-sdk.git"], { cwd: repoDir });

      const fakeSsh = join(scratch, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        ["#!/usr/bin/env bash", "set -eu", "while [ $# -gt 1 ]; do shift; done", 'exec /bin/sh -c "$1"'].join("\n") + "\n",
        { mode: 0o755 },
      );
      const fakeRemote = join(scratch, "fake-remote.sh");
      writeFileSync(
        fakeRemote,
        ["#!/usr/bin/env bash", 'printf \'%s\\n\' "$*"'].join("\n") + "\n",
        { mode: 0o755 },
      );
      const fwdRes = forwardToRemoteHost(
        parseSshHostUrl("ssh://root@example-hub", "--host"),
        ["pool", "acquire", "--env", "env-linux"],
        {
          sshBin: fakeSsh,
          remoteBin: fakeRemote,
          cwd: repoDir,
          env: {
            PATH: process.env.PATH,
            HOME: process.env.HOME,
            USER: "runner",
          },
        },
      );
      expect(fwdRes.exitCode).toBe(0);
      expect(fwdRes.stdout).toContain("--affinity acme/orbital-sdk");
      expect(fwdRes.stdout).toContain("--purpose acme/orbital-sdk@");
      expect(fwdRes.stdout).toContain("--owner-id ");
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("2. warm release script preserves named $HOME/work/<project> subdirs, sweeps loose files, caps released trash, and detects taint/low-disk", () => {
    const sandboxHome = mkdtempSync(join(tmpdir(), "cu-v13-hygiene-"));
    try {
      const projectA = join(sandboxHome, "work", "acme__repo-a", "target");
      const projectB = join(sandboxHome, "work", "acme__repo-b");
      mkdirSync(projectA, { recursive: true });
      mkdirSync(projectB, { recursive: true });
      writeFileSync(join(projectA, "incremental.bin"), "cached-artifacts");
      writeFileSync(join(sandboxHome, "work", "stray-top-level.txt"), "sweep-me");

      // Pre-populate 4 old .cursor-use-released snapshots to verify <= 3 retention cap
      for (let i = 1; i <= 4; i++) {
        const oldDir = join(sandboxHome, ".cursor-use-released", `old-${i}`);
        mkdirSync(oldDir, { recursive: true });
      }

      const expEpoch = Math.floor(Date.now() / 1000) + 900;
      const script = buildFencedWarmReleaseScript("lease_hygiene_1", expEpoch);

      const cleanRun = spawnSync("/bin/sh", ["-c", script], {
        env: {
          ...process.env,
          HOME: sandboxHome,
          CURSOR_USE_SKIP_PROC_HYGIENE: "1",
          CURSOR_USE_MIN_FREE_KB: "1024",
          CURSOR_USE_MIN_SHM_KB: "0",
        },
      });
      expect(cleanRun.status).toBe(0);
      // Named project workspaces stay intact in-place!
      expect(existsSync(join(projectA, "incremental.bin"))).toBe(true);
      expect(existsSync(projectB)).toBe(true);
      // Loose top-level file was swept and .cursor-use-released is capped to <= 3 snapshots
      expect(existsSync(join(sandboxHome, "work", "stray-top-level.txt"))).toBe(false);
      expect(readdirSync(join(sandboxHome, ".cursor-use-released")).length).toBeLessThanOrEqual(3);

      // Simulate low disk threshold failure -> SLOT_TAINTED:low-disk
      const lowDiskRun = spawnSync("/bin/sh", ["-c", script], {
        env: {
          ...process.env,
          HOME: sandboxHome,
          CURSOR_USE_SKIP_PROC_HYGIENE: "1",
          CURSOR_USE_MIN_FREE_KB: "999999999999",
          CURSOR_USE_MIN_SHM_KB: "0",
        },
      });
      expect(lowDiskRun.status).toBe(0);
      expect(lowDiskRun.stdout.toString("utf8")).toContain("SLOT_TAINTED:low-disk");

      // Simulate $HOME/.cursor-use/tainted marker -> SLOT_TAINTED:marker
      mkdirSync(join(sandboxHome, ".cursor-use"), { recursive: true });
      writeFileSync(join(sandboxHome, ".cursor-use", "tainted"), "1");
      const taintedRun = spawnSync("/bin/sh", ["-c", script], {
        env: {
          ...process.env,
          HOME: sandboxHome,
          CURSOR_USE_SKIP_PROC_HYGIENE: "1",
          CURSOR_USE_MIN_FREE_KB: "1024",
          CURSOR_USE_MIN_SHM_KB: "0",
        },
      });
      expect(taintedRun.status).toBe(0);
      expect(taintedRun.stdout.toString("utf8")).toContain("SLOT_TAINTED:marker");
    } finally {
      rmSync(sandboxHome, { recursive: true, force: true });
    }
  });

  test("3. single-handle --lease-id fences vmExec/vmSync, defaults cwd to workDir, exposes purpose, filters near-24h slots, auto-archives tainted releases, and enrolls vm down --keep-warm", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-v13-e2e-"));
    const prevKey = process.env.CURSOR_API_KEY;
    try {
      process.env.CURSOR_API_KEY = "crsr_test_dummy_v13_key";
      const stateDir = join(sandbox, "state");
      const poolStore = makePoolStore(stateDir);
      const receiptStore = makeReceiptStore(stateDir);
      const quotaStore = makeQuotaStore(stateDir);
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();

      // Slot A: near 24h ceiling (23h55m old -> only 5m remaining, must be skipped for 30m lease!)
      await Effect.runPromise(poolStore.upsertSlot({
        slotId: "slot-near24h",
        agentId: "bc-near24h00-1111-2222-3333-444444444444",
        vmName: "pool-env-linux-old",
        envName: "env-linux",
        platform: "linux",
        hibernateSemantics: "ram_and_disk",
        state: "IDLE_WARM",
        host: "100.64.10.1",
        sshUser: "ubuntu",
        ephemeralRoot: "/dev/shm/cursor-slot",
        reposRoot: "/workspace",
        syncDriver: "rsync",
        freezeStage: "LOCKED",
        vmLeaseExpiresAtMs: nowMs + 900_000,
        epochStartedAtMs: nowMs - (VM_MAX_RUN_HARD_TIMEOUT_SECONDS - 300) * 1000,
        lastAffinityKey: "acme/alpha",
        updatedAt: nowIso,
      }));
      expect(
        scoreWarmSlotCandidate(
          (await Effect.runPromise(poolStore.listSlots()))[0]!,
          nowMs,
          "acme/alpha",
          1800,
        ),
      ).toBe(Number.NEGATIVE_INFINITY);

      // Slot B: healthy IDLE_WARM slot (1h old)
      await Effect.runPromise(poolStore.upsertSlot({
        slotId: "slot-healthy1",
        agentId: "bc-healthy10-1111-2222-3333-444444444444",
        vmName: "pool-env-linux-good",
        envName: "env-linux",
        platform: "linux",
        hibernateSemantics: "ram_and_disk",
        state: "IDLE_WARM",
        host: "100.64.10.2",
        sshUser: "ubuntu",
        ephemeralRoot: "/dev/shm/cursor-slot",
        reposRoot: "/workspace",
        syncDriver: "rsync",
        freezeStage: "LOCKED",
        vmLeaseExpiresAtMs: nowMs + 900_000,
        epochStartedAtMs: nowMs - 3600_000,
        updatedAt: nowIso,
      }));

      let simulateTaintedNextRelease = false;
      let archivedAgentIds: string[] = [];
      const executedSshCmds: Array<{ host: string; cmd: string }> = [];
      let listVmsCallCount = 0;

      const testLayer = Layer.mergeAll(
        Layer.succeed(PoolStore, poolStore),
        Layer.succeed(ReceiptStore, receiptStore),
        Layer.succeed(QuotaStore, quotaStore),
        Layer.succeed(ArtifactDownloader, {
          download: () => Effect.fail(new Fault({ code: "UNEXPECTED", message: "no artifacts" })),
        }),
        Layer.succeed(CursorApi, {
          request: (method: string, path: string) =>
            Effect.sync(() => {
              const archiveMatch = path.match(/^\/v1\/agents\/([^/]+)\/archive$/);
              if (method === "POST" && archiveMatch?.[1]) {
                archivedAgentIds.push(archiveMatch[1]);
                return { id: archiveMatch[1], archived: true };
              }
              const getMatch = path.match(/^\/v1\/agents\/([^/]+)$/);
              if (method === "GET" && getMatch?.[1]) {
                return { id: getMatch[1], status: "IDLE" };
              }
              return { ok: true };
            }),
          stream: () => {
            throw new Error("unexpected stream");
          },
        } as any),
        Layer.succeed(VmTransport, {
          isInteractiveTty: () => false,
          hasLocalBinary: () => Effect.succeed(true),
          tailscalePeers: () => {
            listVmsCallCount += 1;
            return Effect.succeed([
              {
                hostName: "custom-pet-vm",
                dnsName: "custom-pet-vm.ts.net",
                ip: "100.64.10.77",
                tailscaleIps: ["100.64.10.77"],
                online: true,
                tags: ["tag:cursor-vm", "tag:cursor-cloud"],
              } as any,
            ]);
          },
          sshExec: (req) =>
            Effect.sync(() => {
              executedSshCmds.push({ host: req.host, cmd: req.remoteCommand });
              if (req.remoteCommand.includes("POOL_SLOT_READY")) {
                return { exitCode: 0, stdout: "POOL_SLOT_READY HOLD_EXTENDED\n", stderr: "" };
              }
              if (req.remoteCommand.includes("HOLD_CONFIRMED")) {
                if (simulateTaintedNextRelease) {
                  simulateTaintedNextRelease = false;
                  return { exitCode: 0, stdout: "SLOT_TAINTED:marker\n", stderr: "" };
                }
                return { exitCode: 0, stdout: "HOLD_CONFIRMED\n", stderr: "" };
              }
              if (req.remoteCommand.includes("LOCK_CLEAR")) {
                return { exitCode: 0, stdout: "LOCK_CLEAR\n", stderr: "" };
              }
              if (req.remoteCommand.includes("VM_DIRTY_SCAN") || req.remoteCommand.includes("git status --porcelain")) {
                // Simulate dirty git worktree on remote VM!
                return {
                  exitCode: 0,
                  stdout: "DIRTY_REPO\t/home/ubuntu/work/acme__alpha\tuncommitted\tmain\n",
                  stderr: "",
                };
              }
              if (req.host === "100.64.10.77" && req.remoteCommand.includes("---CURSOR_USE_PERSIST_JSON---")) {
                const meta = JSON.stringify({
                  version: 1,
                  agentId: "bc-petvm0001-1111-2222-3333-444444444444",
                  vmName: "custom-pet-vm",
                  environmentName: "env-linux",
                  target: "env-linux",
                  host: "100.64.10.77",
                  user: "ubuntu",
                  startedAtEpoch: Math.floor(nowMs / 1000) - 600,
                  expiresAtEpoch: Math.floor(nowMs / 1000) + 1200,
                });
                return {
                  exitCode: 0,
                  stdout: `NOW=${Math.floor(nowMs / 1000)}\nHOST=custom-pet-vm\nRSYNC=1\nEXP=${Math.floor(nowMs / 1000) + 1200}\n---JSON---\n${meta}\n---CURSOR_USE_PERSIST_JSON---\n${meta}\n`,
                  stderr: "",
                };
              }
              return { exitCode: 0, stdout: "EXEC_OK\n", stderr: "" };
            }),
          sshInteractive: () => Effect.succeed(0),
          rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        }),
      );

      // Step A: Acquire picks healthy slot-healthy1 (skipping near-24h slot-near24h!) and populates workDir + purpose
      const acq = await Effect.runPromise(
        poolAcquire({
          env: "env-linux",
          min: 1,
          max: 1,
          ttlSeconds: 1800,
          ownerId: "pro:dev:101",
          affinity: "acme/alpha",
          purpose: "acme/alpha@main (cargo test)",
        }).pipe(Effect.provide(testLayer)),
      );
      expect(acq.slots.length).toBe(1);
      const slotDesc = acq.slots[0]!;
      expect(slotDesc.slotId).toBe("slot-healthy1");
      expect(slotDesc.workDir).toBe("/home/ubuntu/work/acme__alpha");
      const leaseId = slotDesc.leaseId!;
      expect(leaseId.startsWith("lease_")).toBe(true);

      // Step B: poolStatus exposes ownerId + affinity + purpose, and poolRenew can update purpose
      const st1 = await Effect.runPromise(poolStatus({ syncLive: false }).pipe(Effect.provide(testLayer)));
      const active1 = st1.activeLeases.find((l: any) => l.leaseId === leaseId);
      expect(active1.affinity).toBe("acme/alpha");
      expect(active1.purpose).toBe("acme/alpha@main (cargo test)");

      const renewed = await Effect.runPromise(
        poolRenew({ leaseId, ttlSeconds: 1800, purpose: "acme/alpha@main (bench)" }).pipe(Effect.provide(testLayer)),
      );
      expect(renewed.purpose).toBe("acme/alpha@main (bench)");

      // Step C: vmExec with --lease-id skips listVms() fleet scan and defaults cwd to /home/ubuntu/work/acme__alpha
      const scansBeforeExec = listVmsCallCount;
      const execOut = await Effect.runPromise(
        vmExec({ leaseId, command: "cargo test --workspace" }).pipe(Effect.provide(testLayer)),
      );
      expect(execOut.exitCode).toBe(0);
      expect(listVmsCallCount).toBe(scansBeforeExec);
      const lastExecCmd = executedSshCmds.findLast((c) => c.host === "100.64.10.2" && c.cmd.includes("cargo test"))!;
      expect(lastExecCmd.cmd).toContain("/home/ubuntu/work/acme__alpha");

      // Step D: Tainted warm release (e.g. /tmp/.cursor-use-tainted present) auto-downgrades normal poolRelease to ARCHIVED!
      simulateTaintedNextRelease = true;
      const taintedRel = await Effect.runPromise(
        poolRelease({ leaseId }).pipe(Effect.provide(testLayer)),
      );
      expect(taintedRel.archivedCount).toBe(1);
      expect(taintedRel.items[0]?.action).toBe("archived-tainted");
      expect(archivedAgentIds).toContain("bc-healthy10-1111-2222-3333-444444444444");

      // Step E: Post-release --lease-id fence immediately blocks stale vmExec and vmSync locally!
      const staleExec = await Effect.runPromise(
        Effect.result(vmExec({ leaseId, command: "whoami" }).pipe(Effect.provide(testLayer))),
      );
      expect(staleExec._tag).toBe("Failure");
      if (staleExec._tag === "Failure") {
        expect(staleExec.failure.code).toBe("POOL_LEASE_EXPIRED");
      }
      const locFile = join(sandbox, "dummy.txt");
      writeFileSync(locFile, "hello");
      const stalePush = await Effect.runPromise(
        Effect.result(
          vmSync({ direction: "push", leaseId, source: locFile, destination: "/tmp/dummy.txt" }).pipe(
            Effect.provide(testLayer),
          ),
        ),
      );
      expect(stalePush._tag).toBe("Failure");
      if (stalePush._tag === "Failure") {
        expect(stalePush.failure.code).toBe("POOL_LEASE_EXPIRED");
      }

      // Step F: vm down --keep-warm 15m donates a clean named VM ("custom-pet-vm") into IDLE_WARM (enrolled=true),
      // and 1-flag `pool release --archive` retires it cleanly WITHOUT requiring --allow-dirty!
      const yielded = (await Effect.runPromise(
        vmDown({ name: "custom-pet-vm", keepWarm: "15m", tailscaleTag: "tag:cursor-vm" }).pipe(
          Effect.provide(testLayer),
        ),
      )) as any;
      expect(yielded.enrolled).toBe(true);
      expect(yielded.releaseMethod).toBe("warm-pool-enrolled");

      const acqEnrolled = await Effect.runPromise(
        poolAcquire({
          env: "env-linux",
          min: 1,
          max: 1,
          ownerId: "pro:dev:202",
          affinity: "acme/beta",
        }).pipe(Effect.provide(testLayer)),
      );
      expect(acqEnrolled.slots[0]?.agentId).toBe("bc-petvm0001-1111-2222-3333-444444444444");
      const enrolledLeaseId = acqEnrolled.slots[0]!.leaseId!;

      // 1-flag `pool release <leaseId> --archive` succeeds despite dirty git worktree mock!
      const oneFlagArchive = await Effect.runPromise(
        poolRelease({ leaseId: enrolledLeaseId, archive: true }).pipe(Effect.provide(testLayer)),
      );
      expect(oneFlagArchive.archivedCount).toBe(1);
      expect(archivedAgentIds).toContain("bc-petvm0001-1111-2222-3333-444444444444");
    } finally {
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
      else process.env.CURSOR_API_KEY = prevKey;
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
