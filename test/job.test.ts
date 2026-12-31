import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BunServices } from "@effect/platform-bun";
import { Effect, Layer, Stream } from "effect";
import { ArtifactDownloader, makeArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";
import {
  buildSingleTurnEntrypointScript,
  buildSingleTurnJobPrompt,
  isValidJobTransition,
  JobStore,
  jobPull,
  jobResume,
  jobStatus,
  jobSubmit,
  makeJobStore,
  mintEpochFence,
  parseDurationSeconds,
} from "../src/workflows/job.ts";
import { makeQuotaStore, QuotaStore } from "../src/platform/quota.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import { VmTransport } from "../src/modules/vm/service.ts";
import { driveWithTestClock } from "./helpers/virtual-clock.ts";

describe("AH-1678 single-turn Exit-0 detached job runner", () => {
  test("parseDurationSeconds and FSM transition table enforce bounded invariants", () => {
    expect(parseDurationSeconds("40m")).toBe(2400);
    expect(parseDurationSeconds("2m")).toBe(120);
    expect(parseDurationSeconds("90s")).toBe(90);
    expect(parseDurationSeconds("1h")).toBe(3600);
    expect(() => parseDurationSeconds("0s")).toThrow();
    expect(isValidJobTransition("submitted", "running")).toBe(true);
    expect(isValidJobTransition("paused_epoch", "running")).toBe(true);
    expect(isValidJobTransition("archived", "running")).toBe(false);
  });

  test("generated entrypoint.sh is Bash 3.2/POSIX clean, scrubs CURSOR_API_KEY, captures exit 42 while exiting 0, handles drain-after, and auto-bundles >chunkMb payloads", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-job-sh-"));
    try {
      const artifactsDir = join(sandbox, "artifacts");
      const workdir = join(sandbox, "work");
      mkdirSync(artifactsDir, { recursive: true });
      mkdirSync(join(sandbox, ".config", "cursor-use"), { recursive: true });
      // Verify neutral env.sh cannot re-inject CURSOR_API_KEY
      writeFileSync(join(sandbox, ".config", "cursor-use", "env.sh"), 'CURSOR_API_KEY="crsr_reinjected_bad"\nMY_EPHEM_VAR="ok_ephem"\n');

      // 1. Non-zero exit 42 + CURSOR_API_KEY scrubbing (even after env.sh) + heredoc breakout immunity + Bash 3.2 syntax check
      const script42 = buildSingleTurnEntrypointScript({
        jobId: "job_testexit42",
        command: 'if [ -n "${CURSOR_API_KEY:-}" ]; then echo LEAKED; exit 99; fi\ncat <<\'__CURSOR_JOB_WORKLOAD_EOF__\'\nsafe-heredoc-line\n__CURSOR_JOB_WORKLOAD_EOF__\necho "hello-42-${MY_EPHEM_VAR:-}"; exit 42',
        artifactsDir,
        bundleName: "job_testexit42-bundle",
        chunkMb: 1,
        drainAfterSeconds: 30,
        epochCurrent: 1,
        epochMax: 2,
        epochFence: "ep_0001_deadbeef",
        remoteWorkdir: workdir,
      });

      expect(script42).not.toMatch(/declare\s+-A|mapfile|readarray|wait\s+-n|\|&|\$\{[A-Za-z_]+\^\^/);
      const syntaxCheck = Bun.spawnSync(["/bin/bash", "-n"], { stdin: Buffer.from(script42, "utf8") });
      expect(syntaxCheck.exitCode).toBe(0);

      const scriptPath = join(sandbox, "entry42.sh");
      writeFileSync(scriptPath, script42, { mode: 0o700 });
      const run42 = Bun.spawnSync(["/bin/bash", scriptPath], {
        env: { ...process.env, HOME: sandbox, CURSOR_API_KEY: "crsr_secret_should_never_leak" },
        stdout: "pipe",
        stderr: "pipe",
      });
      // Wrapper MUST always exit 0 and print DONE so @cheap LLM finishes in 1 single turn
      expect(run42.exitCode).toBe(0);
      expect(new TextDecoder().decode(run42.stdout).trim()).toBe("DONE");
      const res42 = JSON.parse(readFileSync(join(artifactsDir, "job_result.json"), "utf8"));
      expect(res42.exitCode).toBe(42);
      expect(res42.pausedEpoch).toBe(false);
      expect(readFileSync(join(artifactsDir, "run.log"), "utf8")).toContain("hello-42-ok_ephem");
      expect(readFileSync(join(artifactsDir, "run.log"), "utf8")).toContain("safe-heredoc-line");

      // 2. --drain-after timeout checkpointing -> pausedEpoch=true & exit 0
      const artifactsDrain = join(sandbox, "artifacts-drain");
      mkdirSync(artifactsDrain, { recursive: true });
      const scriptDrain = buildSingleTurnEntrypointScript({
        jobId: "job_testdrain01",
        command: 'trap "echo drained > \\"$CURSOR_JOB_CHECKPOINT_FILE\\"; exit 0" TERM; sleep 15',
        artifactsDir: artifactsDrain,
        bundleName: "job_testdrain01-bundle",
        chunkMb: 1,
        drainAfterSeconds: 1,
        epochCurrent: 1,
        epochMax: 3,
        epochFence: mintEpochFence(1),
        remoteWorkdir: join(sandbox, "work-drain"),
      });
      const drainPath = join(sandbox, "entry-drain.sh");
      writeFileSync(drainPath, scriptDrain, { mode: 0o700 });
      const runDrain = Bun.spawnSync(["/bin/bash", drainPath], {
        env: { ...process.env, HOME: sandbox },
        stdout: "pipe",
        stderr: "pipe",
      });
      expect(runDrain.exitCode).toBe(0);
      const resDrain = JSON.parse(readFileSync(join(artifactsDrain, "job_result.json"), "utf8"));
      expect(resDrain.pausedEpoch).toBe(true);
      expect(resDrain.drainTimedOut).toBe(true);

      // 3. Direct >1 MiB payload written inside a subdirectory of artifactsDir auto-bundles via streaming Python USTAR writer
      const artifactsBundle = join(sandbox, "artifacts-bundle");
      mkdirSync(artifactsBundle, { recursive: true });
      const scriptBundle = buildSingleTurnEntrypointScript({
        jobId: "job_testbundle1",
        command: 'mkdir -p "$CURSOR_JOB_ARTIFACTS_DIR/sub" && dd if=/dev/zero of="$CURSOR_JOB_ARTIFACTS_DIR/sub/big.bin" bs=1048576 count=2 status=none',
        artifactsDir: artifactsBundle,
        bundleName: "job_testbundle1-bundle",
        chunkMb: 1,
        drainAfterSeconds: 30,
        epochCurrent: 1,
        epochMax: 1,
        epochFence: mintEpochFence(1),
        remoteWorkdir: join(sandbox, "work-bundle"),
      });
      const bundleScriptPath = join(sandbox, "entry-bundle.sh");
      writeFileSync(bundleScriptPath, scriptBundle, { mode: 0o700 });
      const runBundle = Bun.spawnSync(["/bin/bash", bundleScriptPath], {
        env: { ...process.env, HOME: sandbox, PATH: "/usr/bin:/bin" }, // Exercise pure-Python USTAR fallback too
        stdout: "pipe",
        stderr: "pipe",
      });
      expect(runBundle.exitCode).toBe(0);
      const resBundle = JSON.parse(readFileSync(join(artifactsBundle, "job_result.json"), "utf8"));
      expect(resBundle.hasBundle).toBe(true);
      expect(existsSync(join(artifactsBundle, "job_testbundle1-bundle.bundle.json"))).toBe(true);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  }, 20_000);

  test("jobSubmit, replay, paused_epoch -> jobResume (with EPOCH_CEILING & macOS recoveryMode), and verified jobPull --archive lifecycle", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-job-lifecycle-"));
    try {
      const stateDir = join(sandbox, "state");
      const pushDir = join(sandbox, "push-input");
      mkdirSync(pushDir, { recursive: true });
      writeFileSync(join(pushDir, "task.txt"), "batch-payload\n");

      let currentRunId = "run-ep1-001";
      let currentAgentId = "";
      let archivedCalled = false;
      let followUpCalls = 0;
      const artifactFiles = new Map<string, Uint8Array>();

      const setRemoteResult = (payload: Record<string, unknown>) => {
        const bytes = new TextEncoder().encode(JSON.stringify(payload));
        artifactFiles.set("artifacts/job_result.json", bytes);
        artifactFiles.set(`artifacts/${String(payload.jobId)}.job_result.json`, bytes);
        artifactFiles.set("artifacts/run.log", new TextEncoder().encode("step ok\n"));
      };

      const fakeApi = Layer.succeed(CursorApi, {
        request: (method, path, body) => Effect.sync(() => {
          if (method === "GET" && path.includes("/artifacts/download?")) {
            const q = new URL(`https://api.example.com${path}`).searchParams.get("path") ?? "";
            return { url: `https://agent-stores.s3.us-east-1.amazonaws.com/${encodeURIComponent(q)}`, expiresAt: new Date(Date.now() + 60_000).toISOString() };
          }
          if (method === "GET" && path === "/v1/me") return { userId: "user-1", email: "dev@example.com" };
          if (method === "GET" && path === "/v1/models") {
            return {
              items: [
                {
                  id: "composer-2.5",
                  name: "Composer 2.5",
                  variants: [{ id: "slow", params: [{ id: "fast", value: "false" }] }],
                },
              ],
            };
          }
          if (method === "POST" && path === "/v1/agents") {
            const b = body as { agentId: string };
            currentAgentId = b.agentId;
            return {
              agent: { id: currentAgentId, status: "RUNNING", latestRunId: currentRunId, repos: [], env: { type: "cloud", id: "env-mac-1", name: "env-macos" } },
              run: { id: currentRunId, agentId: currentAgentId, status: "RUNNING" },
            };
          }
          if (method === "POST" && path === `/v1/agents/${currentAgentId}/runs`) {
            followUpCalls += 1;
            currentRunId = `run-ep2-00${followUpCalls}`;
            return { run: { id: currentRunId, agentId: currentAgentId, status: "RUNNING" } };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}`) {
            return { id: currentAgentId, status: archivedCalled ? "ARCHIVED" : "IDLE", latestRunId: currentRunId, repos: [], env: { type: "cloud", id: "env-mac-1", name: "env-macos" } };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}/runs/${currentRunId}`) {
            return { id: currentRunId, agentId: currentAgentId, status: "FINISHED", result: "DONE" };
          }
          if (method === "GET" && path.includes("/usage")) {
            return { totalUsage: { inputTokens: 1200, outputTokens: 12, totalTokens: 1212 }, cost: { rawCostCents: 3.14, chargedCents: 0 }, runs: [] };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}/artifacts`) {
            return {
              items: [...artifactFiles.entries()].map(([p, b]) => ({ path: p, sizeBytes: b.byteLength })),
            };
          }
          if (method === "POST" && path === `/v1/agents/${currentAgentId}/archive`) {
            archivedCalled = true;
            return { id: currentAgentId, status: "ARCHIVED" };
          }
          throw new Fault({ code: "UNEXPECTED_ROUTE", message: `${method} ${path}` });
        }),
        events: () => Stream.empty,
      });

      const fakeS3 = Layer.succeed(ArtifactDownloader, makeArtifactDownloader(async (url) => {
        const key = decodeURIComponent(new URL(url).pathname.slice(1));
        const bytes = artifactFiles.get(key);
        if (!bytes) return new Response("not found", { status: 404 });
        return new Response(Buffer.from(bytes), {
          status: 200,
          headers: { "content-length": String(bytes.byteLength) },
        });
      }));

      const fakeVm = Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(true),
        sshExec: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        sshInteractive: () => Effect.succeed(0),
        isInteractiveTty: () => false,
      });

      const testLayer = Layer.mergeAll(
        BunServices.layer,
        fakeApi,
        fakeS3,
        fakeVm,
        Layer.succeed(ReceiptStore, makeReceiptStore(stateDir)),
        Layer.succeed(QuotaStore, makeQuotaStore(stateDir)),
        Layer.succeed(JobStore, makeJobStore(stateDir)),
      );

      const prevHome = process.env.HOME;
      process.env.HOME = sandbox;
      try {
        // Submit job with --push and maxEpochs=1
        const submitted = await Effect.runPromise(
          jobSubmit({
            command: "echo run-epoch",
            env: "env-macos",
            pushDir,
            requestId: "req-job-e2e-1",
            maxEpochs: 1,
          }).pipe(Effect.provide(testLayer)),
        );
        expect(submitted.replayed).toBe(false);
        if (submitted.dryRun) throw new Error("expected non-dryRun");
        expect(submitted.job.stagedMode).toBe("inline");
        expect(submitted.job.platform).toBe("macos");
        const jobId = submitted.job.jobId;

        // Idempotent replay with same requestId
        const replayed = await Effect.runPromise(
          jobSubmit({
            command: "echo run-epoch",
            env: "env-macos",
            pushDir,
            requestId: "req-job-e2e-1",
            maxEpochs: 1,
          }).pipe(Effect.provide(testLayer)),
        );
        expect(replayed.replayed).toBe(true);
        if (replayed.dryRun) throw new Error("expected non-dryRun");
        expect(replayed.job.jobId).toBe(jobId);

        // Epoch 1 pauses at checkpoint
        setRemoteResult({
          schema: "v1",
          jobId,
          epoch: 1,
          epochFence: submitted.job.epochFence,
          exitCode: 0,
          pausedEpoch: true,
          platform: "macos",
          durationMs: 1200,
          bundleName: submitted.job.bundleName,
          hasBundle: false,
          completedAt: new Date().toISOString(),
        });

        const st1 = await Effect.runPromise(jobStatus({ jobId }).pipe(Effect.provide(testLayer)));
        expect(st1.job.state).toBe("paused_epoch");
        expect(st1.job.rawCostCents).toBe(3.14);
        expect(st1.job.chargedCents).toBe(0);

        // Resume without raising --max-epochs hits EPOCH_CEILING
        await expect(
          Effect.runPromise(jobResume({ jobId }).pipe(Effect.provide(testLayer))),
        ).rejects.toMatchObject({ code: "EPOCH_CEILING" });

        // Authorize --max-epochs 2 -> resumes on SAME agentId with macos "rehydrate-followup"
        const resumed = await Effect.runPromise(
          jobResume({ jobId, maxEpochs: 2 }).pipe(Effect.provide(testLayer)),
        );
        if (resumed.dryRun) throw new Error("expected non-dryRun");
        expect(resumed.recoveryMode).toBe("rehydrate-followup");
        expect(resumed.job.agentId).toBe(currentAgentId);
        expect(resumed.job.epochCurrent).toBe(2);
        expect(resumed.job.resumeCount).toBe(1);
        expect(followUpCalls).toBe(1);

        // Simulate transient epoch failure -> error recorded -> resume & succeed -> stale error is cleared!
        setRemoteResult({
          schema: "v1",
          jobId,
          epoch: 2,
          epochFence: resumed.job.epochFence,
          exitCode: 9,
          pausedEpoch: false,
          platform: "macos",
          durationMs: 500,
          bundleName: submitted.job.bundleName,
          hasBundle: false,
          completedAt: new Date().toISOString(),
        });
        const stFailed = await Effect.runPromise(jobStatus({ jobId }).pipe(Effect.provide(testLayer)));
        expect(stFailed.job.state).toBe("failed");
        expect(stFailed.job.error).toContain("exited with code 9");

        const resumed3 = await Effect.runPromise(
          jobResume({ jobId, maxEpochs: 3 }).pipe(Effect.provide(testLayer)),
        );
        if (resumed3.dryRun) throw new Error("expected non-dryRun");
        expect(resumed3.job.error).toBeUndefined();

        // Epoch 3 finishes cleanly -> error stays undefined
        setRemoteResult({
          schema: "v1",
          jobId,
          epoch: 3,
          epochFence: resumed3.job.epochFence,
          exitCode: 0,
          pausedEpoch: false,
          platform: "macos",
          durationMs: 1800,
          bundleName: submitted.job.bundleName,
          hasBundle: false,
          completedAt: new Date().toISOString(),
        });

        const pullDir = join(sandbox, "pulled-out");
        const pulled = await Effect.runPromise(
          jobPull({ jobId, outDir: pullDir, archive: true }).pipe(Effect.provide(testLayer)),
        );
        expect(pulled.archived).toBe(true);
        expect(archivedCalled).toBe(true);
        expect(pulled.job.state).toBe("archived");
        expect(pulled.job.error).toBeUndefined();
        expect(existsSync(join(pullDir, "run.log"))).toBe(true);
        expect(createHash("sha256").update(readFileSync(join(pullDir, "run.log"))).digest("hex")).toBe(
          createHash("sha256").update("step ok\n").digest("hex"),
        );
      } finally {
        process.env.HOME = prevHome;
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("buildSingleTurnJobPrompt emits plain readable Bash without Base64 runner wrapper so @cheap models never corrupt long opaque tokens", () => {
    const script = buildSingleTurnEntrypointScript({
      jobId: "job_plainprompt01",
      command: 'echo "plain-bash-ok" && exit 0',
      artifactsDir: "/opt/cursor/artifacts",
      bundleName: "plain-bundle",
      chunkMb: 90,
      drainAfterSeconds: 60,
      epochCurrent: 1,
      epochMax: 1,
      epochFence: "ep_0001_aabbccdd",
      remoteWorkdir: ".cursor-use-jobs/job_plainprompt01/workspace",
    });
    const prompt = buildSingleTurnJobPrompt(script);
    expect(prompt).not.toContain("tempfile.mkstemp(prefix=\"cu-job-\"");
    expect(prompt).not.toContain("base64.b64decode(sys.argv[1])");
    const bashBlock = prompt.match(/```bash\n([\s\S]*?)\n```/)?.[1];
    expect(bashBlock).toBeDefined();
    const syntax = Bun.spawnSync(["/bin/bash", "-n"], { stdin: Buffer.from(bashBlock!, "utf8") });
    expect(syntax.exitCode).toBe(0);
  });

  test("Windows jobSubmit defaults to C:/opt/cursor/artifacts and emits plain PowerShell 5.1 without bash.exe or Base64", async () => {
    const { buildWindowsSingleTurnEntrypointScript, buildWindowsSingleTurnJobPrompt, DEFAULT_WINDOWS_ARTIFACTS_DIR } = await import("../src/workflows/job.ts");
    expect(DEFAULT_WINDOWS_ARTIFACTS_DIR).toBe("C:/opt/cursor/artifacts");
    const ps1 = buildWindowsSingleTurnEntrypointScript({
      jobId: "job_winplain001",
      command: '$out = Join-Path $CURSOR_JOB_ARTIFACTS_DIR "win_probe.json"\n\'@ ; Write-Output "escaped-here-end"\n[IO.File]::WriteAllText($out, "{\\"ok\\":true}")\nexit 42',
      artifactsDir: DEFAULT_WINDOWS_ARTIFACTS_DIR,
      bundleName: "win-bundle",
      chunkMb: 90,
      drainAfterSeconds: 120,
      epochCurrent: 1,
      epochMax: 2,
      epochFence: "ep_0001_11223344",
      remoteWorkdir: ".cursor-use-jobs/job_winplain001/workspace",
    });
    expect(ps1).not.toContain("??");
    expect(ps1).not.toContain("FromBase64String");
    expect(ps1).toContain("C:\\opt\\cursor\\artifacts");
    expect(ps1).toContain("on-wake.ps1");
    expect(ps1).toContain("Remove-Item Env:\\CURSOR_API_KEY");
    expect(ps1).toContain("'''@ ; Write-Output \"escaped-here-end\"'");
    expect(ps1).toContain('if ($StagedSources.Count -gt 0)');
    expect(ps1).not.toContain('""""$WorkScript""""');
    expect(ps1).not.toContain("$HOME = ");
    expect(ps1).toContain("if (-not $env:HOME)");
    expect(ps1).toContain("$utf8Bom = New-Object System.Text.UTF8Encoding($true)");
    expect(ps1).toContain("[IO.File]::WriteAllText($WorkScript, $WorkBody, $utf8Bom)");

    const prompt = buildWindowsSingleTurnJobPrompt(ps1);
    expect(prompt).toContain("```powershell");
    expect(prompt).toContain("NEVER invoke `bash.exe`");
    expect(prompt).not.toContain("FromBase64String");
    expect(prompt).not.toContain("/bin/bash");
  });

  test("Windows job wrapper writes workload.ps1 with UTF-8 BOM for PowerShell 5.1 while keeping JSON and Python outputs BOM-free", async () => {
    const { buildWindowsSingleTurnEntrypointScript, buildWindowsSingleTurnJobPrompt, DEFAULT_WINDOWS_ARTIFACTS_DIR } = await import("../src/workflows/job.ts");
    const ps1 = buildWindowsSingleTurnEntrypointScript({
      jobId: "job_winutf8bom01",
      command: 'Write-Output "phase 1 — 中文多字节校验"\nexit 0',
      artifactsDir: DEFAULT_WINDOWS_ARTIFACTS_DIR,
      bundleName: "win-utf8-bundle",
      chunkMb: 90,
      drainAfterSeconds: 120,
      epochCurrent: 1,
      epochMax: 1,
      epochFence: "ep_0001_aabbccdd",
      remoteWorkdir: ".cursor-use-jobs/job_winutf8bom01/workspace",
    });
    expect(ps1).toContain("$utf8Bom = New-Object System.Text.UTF8Encoding($true)");
    expect(ps1).toContain("$utf8NoBom = New-Object System.Text.UTF8Encoding($false)");
    expect(ps1).toContain("[IO.File]::WriteAllText($WorkScript, $WorkBody, $utf8Bom)");
    expect(ps1).not.toContain("[IO.File]::WriteAllText($WorkScript, $WorkBody, $utf8NoBom)");
    expect(ps1).toContain("[IO.File]::WriteAllText($pyFile, $PyBundleBody, $utf8NoBom)");
    expect(ps1).toContain("[IO.File]::WriteAllText($tmpRes, $resJson, $utf8NoBom)");
    expect(ps1).toContain("[IO.File]::WriteAllText($tmpScoped, $resJson, $utf8NoBom)");
    expect(ps1).toContain('Write-Output "phase 1 — 中文多字节校验"');
    const prompt = buildWindowsSingleTurnJobPrompt(ps1);
    expect(prompt).toContain('Write-Output "phase 1 — 中文多字节校验"');
  });

  test("jobSubmit --wait and late jobStatus absorb post-FINISHED S3 job_result.json indexing lag for exitCode 0 and 42", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-job-s3-grace-"));
    try {
      const stateDir = join(sandbox, "state");
      let currentAgentId = "";
      const currentRunId = "run-win-grace-01";
      let artifactPolls = 0;
      let desiredExitCode = 0;
      let emptyPollsBeforeAppear = 1;

      const fakeApi = Layer.succeed(CursorApi, {
        request: (method, path, body) => Effect.sync(() => {
          if (method === "GET" && path.includes("/artifacts/download?")) {
            const q = new URL(`https://api.example.com${path}`).searchParams.get("path") ?? "";
            return { url: `https://agent-stores.s3.us-east-1.amazonaws.com/${encodeURIComponent(q)}`, expiresAt: new Date(Date.now() + 60_000).toISOString() };
          }
          if (method === "GET" && path === "/v1/me") return { userId: "user-1", email: "dev@example.com" };
          if (method === "GET" && path.startsWith("/v1/environments")) {
            return {
              items: [{
                id: "env-win-1",
                name: "env-windows",
                repos: [{ url: "https://github.com/example/demo" }],
                parsedConfiguration: { platform: "windows", inboundSsh: false },
              }],
            };
          }
          if (method === "GET" && path === "/v1/models") {
            return {
              items: [{
                id: "composer-2.5",
                name: "Composer 2.5",
                variants: [{ id: "slow", params: [{ id: "fast", value: "false" }] }],
              }],
            };
          }
          if (method === "POST" && path === "/v1/agents") {
            const b = body as { agentId: string };
            currentAgentId = b.agentId;
            return {
              agent: { id: currentAgentId, status: "RUNNING", latestRunId: currentRunId, repos: [], env: { type: "cloud", id: "env-win-1", name: "env-windows" } },
              run: { id: currentRunId, agentId: currentAgentId, status: "RUNNING" },
            };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}`) {
            return { id: currentAgentId, status: "IDLE", latestRunId: currentRunId, repos: [], env: { type: "cloud", id: "env-win-1", name: "env-windows" } };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}/runs/${currentRunId}`) {
            return { id: currentRunId, agentId: currentAgentId, status: "FINISHED", result: "DONE" };
          }
          if (method === "GET" && path.includes("/usage")) {
            return { totalUsage: { inputTokens: 100, outputTokens: 10, totalTokens: 110 }, cost: { rawCostCents: 1.0, chargedCents: 0 }, runs: [] };
          }
          if (method === "GET" && path === `/v1/agents/${currentAgentId}/artifacts`) {
            artifactPolls += 1;
            if (artifactPolls <= emptyPollsBeforeAppear) return { items: [] };
            return { items: [{ path: "artifacts/job_result.json", sizeBytes: 256 }] };
          }
          throw new Fault({ code: "UNEXPECTED_ROUTE", message: `${method} ${path}` });
        }),
        events: () => Stream.empty,
      });

      const fakeS3 = Layer.succeed(ArtifactDownloader, makeArtifactDownloader(async () => {
        const payload = JSON.stringify({
          schema: "v1",
          jobId: "job_grace_ok",
          epoch: 1,
          epochFence: "ep_0001_deadbeef",
          exitCode: desiredExitCode,
          pausedEpoch: false,
          drainTimedOut: false,
          platform: "windows",
          durationMs: 180,
          bundleName: "job_grace_ok-bundle",
          hasBundle: false,
          completedAt: "2026-12-20T08:30:00Z",
        });
        return new Response(payload, { status: 200, headers: { "content-length": String(Buffer.byteLength(payload)) } });
      }));

      const fakeVm = Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(true),
        sshExec: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        sshInteractive: () => Effect.succeed(0),
        isInteractiveTty: () => false,
      });

      const testLayer = Layer.mergeAll(
        BunServices.layer,
        fakeApi,
        fakeS3,
        fakeVm,
        Layer.succeed(ReceiptStore, makeReceiptStore(stateDir)),
        Layer.succeed(QuotaStore, makeQuotaStore(stateDir)),
        Layer.succeed(JobStore, makeJobStore(stateDir)),
      );

      const prevHome = process.env.HOME;
      process.env.HOME = sandbox;
      try {
        // Case 1: exitCode 0 arrives on poll #2 inside grace window -> transitions running -> succeeded cleanly
        const submitted = await Effect.runPromise(
          driveWithTestClock(
            jobSubmit({
              command: "exit 0",
              env: "env-windows",
              requestId: "req-win-s3-grace-1",
              wait: true,
            }),
            { initialTimeMs: 1_800_000_000_000, stepMs: 500 },
          ).pipe(Effect.provide(testLayer)),
        );
        if (submitted.dryRun) throw new Error("expected non-dryRun");
        expect(artifactPolls).toBe(2);
        expect(submitted.job.state).toBe("succeeded");
        expect(submitted.job.exitCode).toBe(0);
        expect(submitted.job.error).toBeUndefined();

        // Case 2: S3 lags past the entire 4-poll grace window, then arrives on a subsequent `jobStatus` call -> bridges failed -> running -> succeeded without JOB_STATE_CONFLICT
        artifactPolls = 0;
        emptyPollsBeforeAppear = 4;
        desiredExitCode = 0;
        const lateSubmitted = await Effect.runPromise(
          driveWithTestClock(
            jobSubmit({
              command: "exit 0",
              env: "env-windows",
              requestId: "req-win-s3-grace-late-2",
              wait: true,
            }),
            { initialTimeMs: 1_800_000_020_000, stepMs: 500 },
          ).pipe(Effect.provide(testLayer)),
        );
        if (lateSubmitted.dryRun) throw new Error("expected non-dryRun");
        expect(lateSubmitted.job.state).toBe("failed");
        expect(lateSubmitted.job.exitCode).toBeUndefined();
        const healed = await Effect.runPromise(
          jobStatus({ jobId: lateSubmitted.job.jobId, refresh: true }).pipe(Effect.provide(testLayer)),
        );
        expect(healed.job.state).toBe("succeeded");
        expect(healed.job.exitCode).toBe(0);
        expect(healed.job.error).toBeUndefined();
      } finally {
        process.env.HOME = prevHome;
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  }, 20_000);
});
