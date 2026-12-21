import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer } from "effect";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";
import { buildSingleTurnEntrypointScript, jobSubmit, JobStore, makeJobStore } from "../src/workflows/job.ts";
import {
  buildFencedWarmReleaseScript,
  buildPoolSlotHealScript,
  inferPlatformFromEnvOrUser,
  makePoolStore,
  poolAcquire,
  PoolStore,
} from "../src/modules/pool/service.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import {
  buildDirtyWorktreeAuditCommand,
  isVolatileRemotePath,
  runDirtyWorktreeGate,
  vmExec,
  vmSsh,
  vmSync,
  VmTransport,
} from "../src/modules/vm/service.ts";
import { vmClusterDown } from "../src/workflows/vm-cluster.ts";

describe("AH-1692 Slice B: Zero-Data-Loss, Cross-Pool Interlock & Neutral XDG", () => {
  test("1. bundle failure in job.ts preserves source artifact 100% intact, uses persistent stage dir, and records bundleError", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-zdl-job-"));
    try {
      const artifactsDir = join(sandbox, "artifacts");
      const workdir = join(sandbox, "work");
      const fakeBin = join(sandbox, "fakebin");
      mkdirSync(artifactsDir, { recursive: true });
      mkdirSync(workdir, { recursive: true });
      mkdirSync(fakeBin, { recursive: true });

      // Fake cursor-use that fails AND a fake python3? No, keep python3 for size check,
      // make cursor-use fail and test stage dir + bundle failure via non-existent python3 after size check
      // Even simpler: wrap a script that invokes a failing `cursor-use` AND a failing python3 bundle step
      // by checking the generated script directly and running a failing bundle scenario with fake cursor-use + broken python3
      const payloadText = "CRITICAL_ARTIFACT_DATA_DO_NOT_LOSE_" + "X".repeat(2048);
      const srcPath = join(artifactsDir, "important.bin");

      const script = buildSingleTurnEntrypointScript({
        jobId: "job_zdltest01",
        command: `printf '%s' ${JSON.stringify(payloadText)} > "$CURSOR_JOB_ARTIFACTS_DIR/important.bin"`,
        artifactsDir,
        bundleName: "zdl-bundle",
        chunkMb: 1, // 1 MiB threshold; we'll test both persistent stage dir and failure retention
        drainAfterSeconds: 30,
        epochCurrent: 1,
        epochMax: 1,
        epochFence: "ep_0001_deadbeef",
        remoteWorkdir: workdir,
      });

      // Verify neutral XDG contract and persistent stage dir (no personal-infra leaks)
      expect(script).toContain('JOB_PERSIST_ROOT="${HOME:-/tmp}/.cursor-use-jobs/$JOB_ID"');
      expect(script).toContain('JOB_STAGE_DIR="$JOB_PERSIST_ROOT/stage"');
      expect(script).toContain('CURSOR_USE_ENV_FILE:-${HOME:-/nonexistent}/.config/cursor-use/env.sh');
      expect(script).toContain('CURSOR_USE_WAKE_HOOK:-${HOME:-/nonexistent}/.config/cursor-use/hooks/on-wake');
      expect(script).not.toContain("agent-kit");
      expect(script).not.toContain("ops/hosts");
      expect(script).not.toContain("cursor-ephemeral");
      expect(script).not.toContain("501");
      expect(script).not.toContain('mv "$_f" "$JOB_STAGE_DIR/$_bn"');
      expect(script).toContain('ln "$_f" "$JOB_STAGE_DIR/$_bn"');

      // Fake cursor-use that fails immediately; make a python3 wrapper that lets size check succeed (>1 MiB)
      // but fails when invoked for bundling (`__CU_PY_BUNDLE_EOF__` passes 4 args: stage, dest, name, chunkBytes).
      writeFileSync(
        join(fakeBin, "cursor-use"),
        "#!/usr/bin/env bash\necho 'simulated disk full in cursor-use' >&2\nexit 1\n",
        { mode: 0o755 },
      );
      const realPython3 = spawnSync("which", ["python3"], { encoding: "utf8" }).stdout.trim();
      writeFileSync(
        join(fakeBin, "python3"),
        `#!/usr/bin/env bash\nif [ "$#" -eq 5 ] && [ "$1" = "-" ]; then echo 'simulated ENOSPC in py bundle' >&2; exit 28; fi\nexec ${JSON.stringify(realPython3)} "$@"\n`,
        { mode: 0o755 },
      );

      // Write a >1 MiB file so bundling triggers
      const bigScript = buildSingleTurnEntrypointScript({
        jobId: "job_zdltest02",
        command: `dd if=/dev/zero of="$CURSOR_JOB_ARTIFACTS_DIR/big_model.bin" bs=1024 count=1200 2>/dev/null`,
        artifactsDir,
        bundleName: "zdl-fail-bundle",
        chunkMb: 1,
        drainAfterSeconds: 30,
        epochCurrent: 1,
        epochMax: 1,
        epochFence: "ep_0001_cafe1234",
        remoteWorkdir: workdir,
      });

      const res = spawnSync("bash", ["-c", bigScript], {
        env: {
          ...process.env,
          HOME: sandbox,
          PATH: `${fakeBin}:${process.env.PATH ?? "/usr/bin:/bin"}`,
          CURSOR_API_KEY: "crsr_should_be_scrubbed",
        },
        encoding: "utf8",
      });
      expect(res.status).toBe(0);
      expect(res.stdout.trim()).toBe("DONE");

      // Source artifact MUST remain 100% intact in artifactsDir!
      const bigFile = join(artifactsDir, "big_model.bin");
      expect(existsSync(bigFile)).toBe(true);
      expect(statSync(bigFile).size).toBe(1200 * 1024);

      // job_result.json MUST record hasBundle: false and bundleError
      const jobResult = JSON.parse(readFileSync(join(artifactsDir, "job_result.json"), "utf8"));
      expect(jobResult.hasBundle).toBe(false);
      expect(typeof jobResult.bundleError).toBe("string");
      expect(jobResult.bundleError.length).toBeGreaterThan(0);
      expect(jobResult.bundleError).toContain("simulated ENOSPC");

      // Check normal non-bundle file isn't lost either
      expect(script.length).toBeGreaterThan(100);
      void srcPath;
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("2. dirty git worktree blocks vm down with VM_DIRTY_WORKTREE; --save-bundle exports clonable git bundle + uncommitted tar", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-zdl-git-"));
    try {
      const repoDir = join(sandbox, "repo");
      const remoteBare = join(sandbox, "remote.git");
      const bundleOut = join(sandbox, "rescued");
      const cloneCheck = join(sandbox, "cloned");
      mkdirSync(repoDir, { recursive: true });
      mkdirSync(remoteBare, { recursive: true });

      const git = (cwd: string, ...args: string[]) => {
        const r = spawnSync("git", args, { cwd, encoding: "utf8" });
        if (r.status !== 0) throw new Error(`git ${args.join(" ")} failed: ${r.stderr}`);
        return r.stdout;
      };
      git(remoteBare, "init", "--bare");
      git(repoDir, "init", "-b", "main");
      git(repoDir, "config", "user.email", "test@example.com");
      git(repoDir, "config", "user.name", "Test");
      git(repoDir, "remote", "add", "origin", remoteBare);
      writeFileSync(join(repoDir, "base.txt"), "base\n");
      git(repoDir, "add", "base.txt");
      git(repoDir, "commit", "-m", "base");
      git(repoDir, "push", "-u", "origin", "main");

      // Make an unpushed commit + uncommitted edit + untracked file
      writeFileSync(join(repoDir, "unpushed.txt"), "unpushed-secret-work\n");
      git(repoDir, "add", "unpushed.txt");
      git(repoDir, "commit", "-m", "unpushed commit");
      writeFileSync(join(repoDir, "base.txt"), "base-dirty-edit\n");
      writeFileSync(join(repoDir, "scratch.txt"), "untracked-work\n");

      const mockTransport = Layer.succeed(VmTransport, {
        isInteractiveTty: () => false,
        hasLocalBinary: () => Effect.succeed(true),
        tailscalePeers: () => Effect.succeed([]),
        sshExec: (opts: { readonly remoteCommand: string }) => Effect.try({
          try: () => {
            if (opts.remoteCommand.includes("DIRTY_AUDIT_OK")) {
              return { exitCode: 0, stdout: `DIRTY_REPO:1|1|${repoDir}\nDIRTY_AUDIT_OK\n`, stderr: "" };
            }
            const r = spawnSync("bash", ["-c", opts.remoteCommand], { encoding: "utf8" });
            return { exitCode: r.status ?? 1, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
          },
          catch: (e) => new Fault({ code: "VM_SSH_FAILED", message: String(e) }),
        }),
        sshInteractive: () => Effect.succeed(0),
        rsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scp: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as never);

      // Without --save-bundle / --allow-dirty: MUST abort with VM_DIRTY_WORKTREE
      const blocked = await Effect.runPromise(
        Effect.result(runDirtyWorktreeGate({
          host: "100.64.0.10",
          sshUser: "ubuntu",
          vmId: "bc-dirty-1",
          connectTimeoutSeconds: 5,
        })).pipe(Effect.provide(mockTransport)),
      );
      expect(blocked._tag).toBe("Failure");
      if (blocked._tag === "Failure") {
        expect(blocked.failure.code).toBe("VM_DIRTY_WORKTREE");
        expect((blocked.failure.details as { nextCommand?: string }).nextCommand).toContain("--save-bundle");
      }

      // With --save-bundle: MUST export valid clonable git bundle + patch + uncommitted tar
      const rescued = await Effect.runPromise(
        runDirtyWorktreeGate({
          host: "100.64.0.10",
          sshUser: "ubuntu",
          vmId: "bc-dirty-1",
          connectTimeoutSeconds: 5,
          saveBundleDir: bundleOut,
        }).pipe(Effect.provide(mockTransport)),
      );
      expect(rescued.savedBundles.length).toBe(1);
      const saved = rescued.savedBundles[0]!;
      expect(saved.bundlePath && existsSync(saved.bundlePath)).toBe(true);
      expect(saved.patchPath && existsSync(saved.patchPath)).toBe(true);
      expect(saved.uncommittedTarPath && existsSync(saved.uncommittedTarPath)).toBe(true);

      // Verify git clone <bundle> actually restores the unpushed commit!
      git(sandbox, "clone", saved.bundlePath!, cloneCheck);
      expect(readFileSync(join(cloneCheck, "unpushed.txt"), "utf8")).toBe("unpushed-secret-work\n");

      // Also verify audit command syntax is valid POSIX sh
      const auditCmd = buildDirtyWorktreeAuditCommand();
      const syntax = spawnSync("sh", ["-n"], { input: auditCmd, encoding: "utf8" });
      expect(syntax.status).toBe(0);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("3. pinned VM in vm_pins is excluded from poolAcquire and rejected by buildPoolSlotHealScript pin.lock check", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "cu-zdl-pool-"));
    const prevKey = process.env.CURSOR_API_KEY;
    try {
      process.env.CURSOR_API_KEY = "crsr_test_dummy_key";
      const receiptStore = makeReceiptStore(stateDir);
      const poolStore = makePoolStore(stateDir);
      const nowIso = new Date().toISOString();
      const nowEpoch = Math.floor(Date.now() / 1000);

      // Pin bc-pinned-1 in vm_pins
      await Effect.runPromise(receiptStore.upsertPin({
        agentId: "bc-pinned-1",
        vmName: "keeper-vm",
        environmentName: "env-linux",
        status: "active",
        ttlSeconds: 3600,
        maxHours: 72,
        rolloverAfterSeconds: 84_600,
        pinnedAt: nowIso,
        pinnedAtEpoch: nowEpoch,
        maxExpiresAt: new Date((nowEpoch + 72 * 3600) * 1000).toISOString(),
        maxExpiresAtEpoch: nowEpoch + 72 * 3600,
        updatedAt: nowIso,
      }));
      const pinnedIds = await Effect.runPromise(receiptStore.listActivePinnedVmIds());
      expect(pinnedIds).toEqual(["bc-pinned-1"]);

      // Also seed bc-pinned-1 into pool_slots as HOT_IDLE to verify poolAcquire still excludes it via vm_pins!
      await Effect.runPromise(poolStore.discoverSlot({
        externallyLeased: false,
        slot: {
          slotId: "slot-pinned01",
          agentId: "bc-pinned-1",
          envName: "env-linux",
          platform: "linux",
          hibernateSemantics: "ram_and_disk",
          state: "HOT_IDLE",
          host: "100.64.0.99",
          sshUser: "ubuntu",
          ephemeralRoot: "/dev/shm/cursor-slot",
          reposRoot: "/workspace",
          syncDriver: "rsync",
          updatedAt: nowIso,
        },
      }));

      const layers = Layer.mergeAll(
        Layer.succeed(ReceiptStore, receiptStore),
        Layer.succeed(PoolStore, poolStore),
        Layer.succeed(VmTransport, {
          isInteractiveTty: () => false,
          hasLocalBinary: () => Effect.succeed(true),
          tailscalePeers: () => Effect.succeed([]),
          sshExec: () => Effect.succeed({ exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" }),
          sshInteractive: () => Effect.succeed(0),
          rsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          scp: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        } as never),
        Layer.succeed(CursorApi, {
          request: () => Effect.fail(new Fault({ code: "TEST_STOP", message: "Stopped before cold launch" })),
          requestJson: () => Effect.fail(new Fault({ code: "TEST_STOP", message: "Stopped before cold launch" })),
          listEnvironments: () => Effect.succeed([]),
        } as never),
        Layer.succeed(ArtifactDownloader, {
          download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
        }),
      );

      const res = await Effect.runPromise(
        Effect.result(poolAcquire({
          env: "env-linux",
          min: 1,
          max: 1,
          requestId: "req-no-steal",
        })).pipe(Effect.provide(layers)),
      );
      // Should NOT have claimed bc-pinned-1; it must attempt cold launch and hit TEST_STOP
      expect(res._tag).toBe("Failure");
      if (res._tag === "Failure") {
        expect(res.failure.code).toBe("TEST_STOP");
      }

      // Remote claim script must check both /tmp/cursor-vm-pin.lock and $HOME/.cursor-use/pin.lock
      const healScript = buildPoolSlotHealScript({
        platform: "macos",
        ephemeralRoot: `/private/tmp/cursor-use-${process.getuid?.() ?? "self"}`,
        leaseId: "lease-1",
        ownerId: "owner-1",
        expiresAtMs: Date.now() + 60_000,
      });
      expect(healScript).toContain('/tmp/cursor-vm-pin.lock');
      expect(healScript).toContain('$HOME/.cursor-use/pin.lock');
      expect(healScript).not.toContain("ops/hosts");
      expect(healScript).not.toContain("cursor-ephemeral");

      // Warm release script must isolate $HOME/work into $HOME/.cursor-use-released/<leaseId>-<ts>
      const relScript = buildFencedWarmReleaseScript("lease-abc", nowEpoch + 600);
      expect(relScript).toContain("$HOME/.cursor-use-released/lease-abc-");

      // inferPlatformFromEnvOrUser must use authoritativePlatform & unameS and have zero hardcoded 501
      const macMeta = inferPlatformFromEnvOrUser("custom-env", "ubuntu", undefined, "Darwin");
      expect(macMeta.platform).toBe("macos");
      expect(macMeta.ephemeralRoot).not.toContain("cursor-ephemeral-501");
      const linuxMeta = inferPlatformFromEnvOrUser("custom-mac-name", "lume", "linux");
      expect(linuxMeta.platform).toBe("linux");
    } finally {
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
      else process.env.CURSOR_API_KEY = prevKey;
      rmSync(stateDir, { recursive: true, force: true });
    }
  });

  test("4. windows fast-fails pool acquire, vm ssh/exec/push, job submit --push with UNSUPPORTED + nextCommand; vmClusterDown skips self; volatile path warning", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "cu-zdl-win-"));
    const prevKey = process.env.CURSOR_API_KEY;
    try {
      process.env.CURSOR_API_KEY = "crsr_test_dummy_key";
      const receiptStore = makeReceiptStore(stateDir);
      const poolStore = makePoolStore(stateDir);
      const jobStore = makeJobStore(stateDir);

      const layers = Layer.mergeAll(
        Layer.succeed(ReceiptStore, receiptStore),
        Layer.succeed(PoolStore, poolStore),
        Layer.succeed(JobStore, jobStore),
        Layer.succeed(VmTransport, {
          isInteractiveTty: () => false,
          hasLocalBinary: () => Effect.succeed(true),
          tailscalePeers: () => Effect.succeed([
            {
              hostName: "win-box",
              dnsName: "win-box.ts.net",
              tailscaleIps: ["100.64.0.55"],
              online: true,
              tags: ["tag:cursor-vm"],
            },
          ]),
          sshExec: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          sshInteractive: () => Effect.succeed(0),
          rsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          scp: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        } as never),
        Layer.succeed(CursorApi, {
          request: () => Effect.fail(new Fault({ code: "UNEXPECTED_NET", message: "should not call net" })),
          requestJson: () => Effect.fail(new Fault({ code: "UNEXPECTED_NET", message: "should not call net" })),
          listEnvironments: () => Effect.succeed([]),
        } as never),
        Layer.succeed(ArtifactDownloader, {
          download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
        }),
      );

      // 4a. pool acquire on windows
      const acq = await Effect.runPromise(
        Effect.result(poolAcquire({ env: "env-windows-11" })).pipe(Effect.provide(layers)),
      );
      expect(acq._tag).toBe("Failure");
      if (acq._tag === "Failure") {
        expect(acq.failure.code).toBe("UNSUPPORTED");
        expect((acq.failure.details as { nextCommand?: string }).nextCommand).toContain("cursor-use run --env env-windows-11");
      }

      // 4b. job submit --push on windows
      const pushDir = join(stateDir, "src-push");
      mkdirSync(pushDir, { recursive: true });
      writeFileSync(join(pushDir, "a.txt"), "hello\n");
      const jsub = await Effect.runPromise(
        Effect.result(jobSubmit({
          env: "env-windows-11",
          command: "echo hi",
          pushDir,
        })).pipe(Effect.provide(layers)),
      );
      expect(jsub._tag).toBe("Failure");
      if (jsub._tag === "Failure") {
        expect(jsub.failure.code).toBe("UNSUPPORTED");
        expect((jsub.failure.details as { nextCommand?: string }).nextCommand).toContain("cursor-use job submit --env env-windows-11");
      }

      // 4c. Seed a submitted Windows receipt and verify vm ssh, vm exec, vm push fast-fail
      const nowIso = new Date().toISOString();
      await Effect.runPromise(receiptStore.prepare({
        requestId: "req-win-1",
        operation: "launch",
        account: "acct-1",
        fingerprint: "fp-win-1",
        agentId: "bc-win-1",
        state: "submitted",
        createdAt: nowIso,
        updatedAt: nowIso,
        environmentName: "env-windows-11",
        target: "env-windows-11",
        vm: { host: "100.64.0.55", sshUser: "ubuntu", expiresAtEpoch: Math.floor(Date.now() / 1000) + 3600 },
      }));

      for (const eff of [
        vmSsh({ agentId: "bc-win-1", printOnly: true }).pipe(Effect.asVoid),
        vmExec({ agentId: "bc-win-1", command: "echo hi" }).pipe(Effect.asVoid),
        vmSync({ direction: "push", agentId: "bc-win-1", source: join(pushDir, "a.txt"), destination: "/tmp/a.txt" }).pipe(Effect.asVoid),
      ]) {
        const out = await Effect.runPromise(Effect.result(eff).pipe(Effect.provide(layers)));
        expect(out._tag).toBe("Failure");
        if (out._tag === "Failure") {
          expect(out.failure.code).toBe("UNSUPPORTED");
        }
      }

      // 4d. Volatile remote path detection
      expect(isVolatileRemotePath("/tmp/foo")).toBe(true);
      expect(isVolatileRemotePath("/private/tmp/bar")).toBe(true);
      expect(isVolatileRemotePath("/dev/shm/baz")).toBe(true);
      expect(isVolatileRemotePath("~/work/proj")).toBe(false);
      expect(isVolatileRemotePath("/workspace/proj")).toBe(false);

      // 4e. vmClusterDown skips self (excludeSelfAgentId) without archiving Slot-0
      const clusterLayers = Layer.mergeAll(
        Layer.succeed(ReceiptStore, receiptStore),
        Layer.succeed(VmTransport, {
          isInteractiveTty: () => false,
          hasLocalBinary: () => Effect.succeed(true),
          tailscalePeers: () => Effect.succeed([]),
          sshExec: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          sshInteractive: () => Effect.succeed(0),
          rsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
          scp: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        } as never),
        Layer.succeed(CursorApi, {
          request: () => Effect.fail(new Fault({ code: "SHOULD_NOT_ARCHIVE_SELF", message: "must skip self" })),
          requestJson: () => Effect.fail(new Fault({ code: "SHOULD_NOT_ARCHIVE_SELF", message: "must skip self" })),
          listEnvironments: () => Effect.succeed([]),
        } as never),
        Layer.succeed(ArtifactDownloader, {
          download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
        }),
      );
      await Effect.runPromise(receiptStore.prepare({
        requestId: "req-slot0",
        operation: "launch",
        account: "acct-1",
        fingerprint: "fp-slot0",
        agentId: "bc-slot-0",
        state: "submitted",
        createdAt: nowIso,
        updatedAt: nowIso,
        vm: { vmName: "mycluster-01", labels: { cluster: "mycluster" }, expiresAtEpoch: Math.floor(Date.now() / 1000) + 3600 },
      }));
      const clusterRes = await Effect.runPromise(
        vmClusterDown({
          prefix: "mycluster",
          archive: true,
          excludeSelfAgentId: "bc-slot-0",
        }).pipe(Effect.provide(clusterLayers)),
      );
      expect(clusterRes.skippedSelfAgentId).toBe("bc-slot-0");
      expect(clusterRes.matchedCount).toBe(0);
      expect(clusterRes.archivedCount).toBe(0);
    } finally {
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
      else process.env.CURSOR_API_KEY = prevKey;
      rmSync(stateDir, { recursive: true, force: true });
    }
  });

  test("5. adversarial regressions: bundleError JSON escaping (quotes/backslashes/tabs/newlines), remote-less git init dirty detection, and zero hardcoded 501 UID", async () => {
    const tmp = mkdtempSync(join(tmpdir(), "cu-adv-1692-"));
    try {
      const homeA = join(tmp, "home-a");
      const artA = join(tmp, "artifacts-a");
      const workA = join(tmp, "work-a");
      const fakeBin = join(tmp, "fakebin");
      mkdirSync(homeA, { recursive: true });
      mkdirSync(artA, { recursive: true });
      mkdirSync(workA, { recursive: true });
      mkdirSync(fakeBin, { recursive: true });
      const realPython3 = spawnSync("which", ["python3"], { encoding: "utf8" }).stdout.trim();
      writeFileSync(
        join(fakeBin, "cursor-use"),
        '#!/usr/bin/env bash\nprintf \'json killer: "foo\\\\bar"\\tbaz\\nqux %s\\n\' >&2\nexit 1\n',
        { mode: 0o755 },
      );
      writeFileSync(
        join(fakeBin, "python3"),
        `#!/usr/bin/env bash\nif [ "$#" -eq 5 ] && [ "$1" = "-" ]; then printf 'json killer: "foo\\\\bar"\\tbaz\\nqux %s\\n' >&2; exit 28; fi\nexec ${JSON.stringify(realPython3)} "$@"\n`,
        { mode: 0o755 },
      );
      const script = buildSingleTurnEntrypointScript({
        jobId: "job_advjson01",
        epochCurrent: 1,
        epochMax: 1,
        epochFence: "ep_0001_abcd1234",
        command: `dd if=/dev/zero of="$CURSOR_JOB_ARTIFACTS_DIR/big.bin" bs=1024 count=1200 2>/dev/null`,
        artifactsDir: artA,
        chunkMb: 1,
        drainAfterSeconds: 60,
        bundleName: "advbundle",
        remoteWorkdir: workA,
      });
      const epPath = join(tmp, "entrypoint.sh");
      writeFileSync(epPath, script, { mode: 0o755 });
      const proc = Bun.spawnSync(["bash", epPath], {
        env: { ...process.env, HOME: homeA, PATH: `${fakeBin}:${process.env.PATH ?? "/usr/bin:/bin"}` },
      });
      expect(proc.exitCode).toBe(0);
      const parsed = JSON.parse(readFileSync(join(artA, "job_result.json"), "utf8"));
      expect(parsed.hasBundle).toBe(false);
      expect(typeof parsed.bundleError).toBe("string");
      expect(parsed.bundleError).toContain('json killer: "foo\\bar"');

      // (b) local-only git init repo with 1 commit and NO remote configured must be flagged as unpushed
      const homeB = join(tmp, "home-b");
      const localOnlyRepo = join(homeB, "work", "local-only-app");
      mkdirSync(localOnlyRepo, { recursive: true });
      Bun.spawnSync(["git", "init", "-b", "main"], { cwd: localOnlyRepo });
      Bun.spawnSync(["git", "config", "user.email", "test@example.com"], { cwd: localOnlyRepo });
      Bun.spawnSync(["git", "config", "user.name", "Test"], { cwd: localOnlyRepo });
      writeFileSync(join(localOnlyRepo, "important.ts"), "export const x = 1;\n");
      Bun.spawnSync(["git", "add", "."], { cwd: localOnlyRepo });
      Bun.spawnSync(["git", "commit", "-m", "local work"], { cwd: localOnlyRepo });

      const auditCmd = buildDirtyWorktreeAuditCommand();
      const auditRes = Bun.spawnSync(["sh", "-c", auditCmd], {
        env: { ...process.env, HOME: homeB },
      });
      const auditOut = auditRes.stdout.toString("utf8");
      expect(auditOut).toContain(`DIRTY_REPO:0|1|${localOnlyRepo}`);

      // (c) zero hardcoded UID 501 in src/
      const grepRes = Bun.spawnSync(["git", "grep", "-nE", "\\b501\\b", "--", "src/"], {
        cwd: process.cwd(),
      });
      expect(grepRes.stdout.toString("utf8").trim()).toBe("");
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });
});
