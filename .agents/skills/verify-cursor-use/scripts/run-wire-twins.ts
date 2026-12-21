#!/usr/bin/env bun
import { Database } from "bun:sqlite";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { PassThrough } from "node:stream";
import { fileURLToPath } from "node:url";
import { Clock, Effect, Layer, Redacted } from "effect";
import { ArtifactDownloader } from "../../../../src/modules/artifacts/download.ts";
import { parseSshHostUrl, parseUserConfig } from "../../../../src/platform/config.ts";
import { CursorApi, makeCursorApi } from "../../../../src/platform/cursor-api.ts";
import { Fault } from "../../../../src/kernel/errors.ts";
import {
  buildSingleTurnEntrypointScript,
  jobResume,
  jobSubmit,
  JobStore,
  makeJobStore,
} from "../../../../src/workflows/job.ts";
import * as operations from "../../../../src/modules/agents/operations.ts";
import {
  buildDelegationEndpointHealScript,
  buildPoolDelegationInjectScript,
  isReverseBridgeHealthy,
  makePoolDelegationStore,
  servePoolStdio,
  sha256Hex,
} from "../../../../src/modules/bridge/delegation.ts";
import {
  assertZeroKeyDescriptor,
  buildPoolServeDeps,
  cascadeRevokeDelegationsForParent,
  DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS,
  makePoolStore,
  poolAcquire,
  poolRelease,
  poolRenew,
  poolStatus,
  PoolStore,
  type PoolSlotRecord,
} from "../../../../src/modules/pool/service.ts";
import {
  classifyQuotaPool,
  makeQuotaStore,
  QuotaStore,
} from "../../../../src/platform/quota.ts";
import { makeReceiptStore, ReceiptStore, type Receipt } from "../../../../src/platform/receipts.ts";
import { queryLifecycleEvents, recordLifecycleEventBestEffort } from "../../../../src/platform/trace.ts";
import {
  forwardToRemoteHost,
  resolveForwardDecision,
} from "../../../../src/host/remote-host.ts";
import { vmClusterDown } from "../../../../src/workflows/vm-cluster.ts";
import {
  buildDirtyWorktreeAuditCommand,
  runDirtyWorktreeGate,
  callerKeyGraceSeconds,
  mintCallerKey,
  vmExec,
  vmSsh,
  vmSync,
  VmTransport,
} from "../../../../src/modules/vm/service.ts";

export interface WireTwinResult {
  readonly id: string;
  readonly ok: boolean;
  readonly durationMs: number;
  readonly assertions: Readonly<Record<string, boolean | number | string>>;
  readonly error?: string;
}

export interface WireTwinReport {
  readonly schema: "wire-twin-report/v1";
  readonly generatedAt: string;
  readonly ok: boolean;
  readonly passedCount: number;
  readonly failedCount: number;
  readonly totalDurationMs: number;
  readonly evidenceDir: string;
  readonly twins: ReadonlyArray<WireTwinResult>;
}

const REPO_ROOT = resolve(fileURLToPath(new URL("../../../../", import.meta.url)));
const MAIN_TS = join(REPO_ROOT, "src/main.ts");

function assertCondition(condition: boolean, message: string): void {
  if (!condition) {
    throw new Error(message);
  }
}

function fileSha256(path: string): string {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

function listFilesRecursive(rootDir: string, relativeBase: string): string[] {
  if (!existsSync(rootDir)) return [];
  const results: string[] = [];
  for (const entry of readdirSync(rootDir, { withFileTypes: true })) {
    const absPath = join(rootDir, entry.name);
    const relPath = relativeBase ? `${relativeBase}/${entry.name}` : entry.name;
    if (entry.isDirectory()) {
      if (entry.name === ".git" || entry.name === "node_modules" || entry.name === "dist") continue;
      results.push(...listFilesRecursive(absPath, relPath));
    } else if (entry.isFile()) {
      results.push(relPath);
    }
  }
  return results;
}

function makeWarmSlot(
  overrides: Partial<PoolSlotRecord> & { slotId: string; agentId: string; envName: string },
): PoolSlotRecord {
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

function startWireTwinServer(): {
  readonly baseUrl: string;
  readonly s3BaseUrl: string;
  readonly getRequestLog: () => ReadonlyArray<{ method: string; path: string }>;
  readonly recordAttempt: (method: string, path: string) => void;
  readonly shouldDropTransientGet: (path: string) => boolean;
  readonly shouldDropPost: (path: string) => boolean;
  readonly setTransientGetFailures: (path: string, remaining: number) => void;
  readonly setNextPostDrop: (path: string, drop: boolean) => void;
  readonly stop: () => void;
} {
  const log: Array<{ method: string; path: string }> = [];
  const transientGetFailures = new Map<string, number>();
  const postDrop = new Map<string, boolean>();
  const s3Objects = new Map<string, Uint8Array>();

  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      log.push({ method: req.method, path: url.pathname });

      if (url.pathname.startsWith("/s3/")) {
        const key = url.pathname.slice("/s3/".length);
        if (req.method === "PUT") {
          s3Objects.set(key, new Uint8Array(await req.arrayBuffer()));
          return new Response(null, { status: 200 });
        }
        if (req.method === "GET") {
          const data = s3Objects.get(key);
          if (!data) return new Response("Not Found", { status: 404 });
          return new Response(Buffer.from(data), { status: 200 });
        }
      }

      if (req.method === "GET" && url.pathname === "/v1/me") {
        return Response.json({ userId: "twin-user-1", email: "twin@example.com" });
      }
      if (req.method === "GET" && url.pathname === "/v1/models") {
        return Response.json({
          items: [
            { id: "composer-2.5", name: "Composer 2.5" },
            { id: "claude-haiku-5-5", name: "Haiku 5.5" },
            { id: "grok-4.7", name: "Grok 4.7" },
          ],
        });
      }
      if (req.method === "GET" && url.pathname === "/v1/environments") {
        return Response.json({
          environments: [
            {
              id: "env-win-id",
              name: "env-windows-11",
              parsedConfiguration: { platform: "windows" },
            },
            {
              id: "env-linux-id",
              name: "env-linux",
              parsedConfiguration: { platform: "linux" },
            },
          ],
        });
      }
      if (req.method === "GET" && url.pathname.startsWith("/v0/agents/")) {
        const agentId = url.pathname.slice("/v0/agents/".length);
        return Response.json({ id: agentId, status: "FINISHED" });
      }
      if (req.method === "GET" && /^\/v1\/agents\/[^/]+\/usage$/.test(url.pathname)) {
        return Response.json({});
      }
      if (req.method === "GET" && /^\/v1\/agents\/[^/]+\/artifacts$/.test(url.pathname)) {
        return Response.json({ items: [] });
      }
      if (req.method === "GET" && /^\/v1\/agents\/[^/]+\/runs\/[^/]+$/.test(url.pathname)) {
        const parts = url.pathname.split("/");
        const agentId = parts[3] ?? "bc-twin-1";
        const runId = parts[5] ?? "run-twin-0";
        return Response.json({ id: runId, agentId, status: "FINISHED" });
      }
      if (req.method === "GET" && url.pathname.startsWith("/v1/agents/")) {
        const agentId = url.pathname.slice("/v1/agents/".length);
        return Response.json({ id: agentId, status: "FINISHED", latestRunId: "run-twin-0" });
      }
      if (req.method === "POST" && url.pathname === "/v1/agents") {
        return Response.json({
          agent: { id: "bc-twin-created", status: "RUNNING", env: { type: "cloud" } },
          run: { id: "run-twin-created", agentId: "bc-twin-created", status: "RUNNING" },
        });
      }
      if (req.method === "POST" && url.pathname.includes("/runs")) {
        return Response.json({
          run: { id: "run-twin-post", agentId: "bc-twin-1", status: "RUNNING" },
        });
      }
      return Response.json({ error: { message: `Unhandled ${req.method} ${url.pathname}` } }, { status: 404 });
    },
  });

  const baseUrl = `http://127.0.0.1:${server.port}`;
  return {
    baseUrl,
    s3BaseUrl: `${baseUrl}/s3`,
    getRequestLog: () => log,
    recordAttempt: (method: string, path: string) => {
      log.push({ method, path });
    },
    shouldDropTransientGet: (path: string) => {
      const remaining = transientGetFailures.get(path) ?? 0;
      if (remaining > 0) {
        transientGetFailures.set(path, remaining - 1);
        return true;
      }
      return false;
    },
    shouldDropPost: (path: string) => {
      if (postDrop.get(path)) {
        postDrop.set(path, false);
        return true;
      }
      return false;
    },
    setTransientGetFailures: (path: string, remaining: number) => {
      transientGetFailures.set(path, remaining);
    },
    setNextPostDrop: (path: string, drop: boolean) => {
      postDrop.set(path, drop);
    },
    stop: () => server.stop(true),
  };
}

function buildLeakPatterns(): ReadonlyArray<{ readonly label: string; readonly re: RegExp }> {
  const mk = (...parts: string[]) => parts.join("");
  const k1 = mk("agent", "-kit");
  const k2 = mk("ops", "/", "hosts");
  const k3 = mk("cursor", "-ephemeral");
  const k4 = mk("O", "MP");
  const k5 = mk("Da", "gu");
  const k6 = mk("CURSOR_USE_", "REMOTE_HUB");
  const k7 = mk("mag", "pie");
  const k8 = mk("p", "om");
  const k9 = mk("phy", "jjy");
  const k10 = mk("5", "0", "1");
  return [
    { label: k1, re: new RegExp(`\\b${k1}\\b`, "i") },
    { label: k2, re: new RegExp(k2, "i") },
    { label: k3, re: new RegExp(k3, "i") },
    { label: k4, re: new RegExp(`\\b${k4}\\b`, "i") },
    { label: k5, re: new RegExp(`\\b${k5}\\b`, "i") },
    { label: k6, re: new RegExp(k6, "i") },
    { label: k7, re: new RegExp(`\\b${k7}\\b`, "i") },
    { label: k8, re: new RegExp(`\\b${k8}\\b`, "i") },
    { label: k9, re: new RegExp(`\\b${k9}\\b`, "i") },
    { label: `hardcoded-uid-${k10}`, re: new RegExp(`\\b${k10}\\b`) },
  ];
}

async function runTwin01PurityAndSkillBudget(): Promise<Record<string, boolean | number | string>> {
  const patterns = buildLeakPatterns();
  const scanRoots = ["src", "skills", "docs", ".agents"];
  const filesToScan: string[] = [];
  for (const rootRel of scanRoots) {
    filesToScan.push(...listFilesRecursive(join(REPO_ROOT, rootRel), rootRel));
  }
  for (const entry of readdirSync(REPO_ROOT, { withFileTypes: true })) {
    if (entry.isFile() && /^README/i.test(entry.name)) {
      filesToScan.push(entry.name);
    }
  }

  const violations: string[] = [];
  for (const relPath of filesToScan) {
    const content = readFileSync(join(REPO_ROOT, relPath), "utf8");
    for (const pat of patterns) {
      if (pat.re.test(content)) {
        violations.push(`${relPath}: matched ${pat.label}`);
      }
    }
  }
  assertCondition(violations.length === 0, `Leak violations detected: ${violations.join("; ")}`);

  const skillPath = join(REPO_ROOT, "skills/cursor-use/SKILL.md");
  const skillBytes = statSync(skillPath).size;
  assertCondition(skillBytes <= 8000, `SKILL.md exceeds 8000 bytes: ${skillBytes}`);

  const sandbox = mkdtempSync(join(tmpdir(), "cu-twin01-"));
  try {
    const env = { ...process.env, HOME: sandbox, CURSOR_USE_STATE_DIR: join(sandbox, "state") };
    const vmPoolRun = Bun.spawnSync([process.execPath, "run", MAIN_TS, "skill", "--section", "vm-pool"], {
      cwd: REPO_ROOT,
      env,
      stdout: "pipe",
      stderr: "pipe",
    });
    assertCondition(vmPoolRun.exitCode === 0, `skill --section vm-pool failed: ${vmPoolRun.stderr.toString("utf8")}`);
    const vmPoolText = vmPoolRun.stdout.toString("utf8");
    assertCondition(vmPoolText.length > 100, "skill --section vm-pool returned empty output");

    const allRun = Bun.spawnSync([process.execPath, "run", MAIN_TS, "skill", "--section", "all"], {
      cwd: REPO_ROOT,
      env,
      stdout: "pipe",
      stderr: "pipe",
    });
    assertCondition(allRun.exitCode === 0, `skill --section all failed: ${allRun.stderr.toString("utf8")}`);
    const allText = allRun.stdout.toString("utf8");
    assertCondition(allText.length > vmPoolText.length, "skill --section all should include more content than vm-pool");

    return {
      scannedFiles: filesToScan.length,
      leakViolations: violations.length,
      skillMdBytes: skillBytes,
      vmPoolSectionBytes: Buffer.byteLength(vmPoolText, "utf8"),
      allSectionBytes: Buffer.byteLength(allText, "utf8"),
    };
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
}

async function runTwin02JobPersistentStaging(): Promise<Record<string, boolean | number | string>> {
  const sandbox = mkdtempSync(join(tmpdir(), "cu-twin02-"));
  try {
    const homeDir = join(sandbox, "home");
    const artifactsDir = join(sandbox, "artifacts");
    const workdir = join(sandbox, "work");
    const fakeBin = join(sandbox, "fakebin");
    mkdirSync(homeDir, { recursive: true });
    mkdirSync(artifactsDir, { recursive: true });
    mkdirSync(workdir, { recursive: true });
    mkdirSync(fakeBin, { recursive: true });

    const realPython3 = spawnSync("which", ["python3"], { encoding: "utf8" }).stdout.trim();
    assertCondition(realPython3.length > 0, "python3 is required for twin-02");

    writeFileSync(
      join(fakeBin, "cursor-use"),
      '#!/usr/bin/env bash\nprintf \'bundle fault: "quoted\\\\path"\\tcol\\n\' >&2\nexit 1\n',
      { mode: 0o755 },
    );
    writeFileSync(
      join(fakeBin, "python3"),
      `#!/usr/bin/env bash\nif [ "$#" -eq 5 ] && [ "$1" = "-" ]; then printf 'bundle fault: "quoted\\\\path"\\tcol\\n' >&2; exit 28; fi\nexec ${JSON.stringify(realPython3)} "$@"\n`,
      { mode: 0o755 },
    );

    const payloadBytes = 1200 * 1024;
    const script = buildSingleTurnEntrypointScript({
      jobId: "job_twin02stage",
      command: `dd if=/dev/urandom of="$CURSOR_JOB_ARTIFACTS_DIR/model.bin" bs=1024 count=1200 2>/dev/null && sha256sum "$CURSOR_JOB_ARTIFACTS_DIR/model.bin" | awk '{print $1}' > "$CURSOR_JOB_ARTIFACTS_DIR/model.sha256"`,
      artifactsDir,
      bundleName: "twin02-bundle",
      chunkMb: 1,
      drainAfterSeconds: 30,
      epochCurrent: 1,
      epochMax: 1,
      epochFence: "ep_0001_cafe1234",
      remoteWorkdir: workdir,
    });

    assertCondition(
      script.includes('JOB_PERSIST_ROOT="${HOME:-/tmp}/.cursor-use-jobs/$JOB_ID"'),
      "entrypoint missing persistent JOB_PERSIST_ROOT under $HOME/.cursor-use-jobs/$JOB_ID",
    );
    assertCondition(
      script.includes('JOB_STAGE_DIR="$JOB_PERSIST_ROOT/stage"'),
      "entrypoint missing JOB_STAGE_DIR under JOB_PERSIST_ROOT/stage",
    );

    const epPath = join(sandbox, "entrypoint.sh");
    writeFileSync(epPath, script, { mode: 0o755 });
    const proc = Bun.spawnSync(["bash", epPath], {
      env: { ...process.env, HOME: homeDir, PATH: `${fakeBin}:${process.env.PATH ?? "/usr/bin:/bin"}` },
      stdout: "pipe",
      stderr: "pipe",
    });
    assertCondition(proc.exitCode === 0, `entrypoint exited ${proc.exitCode}: ${proc.stderr.toString("utf8")}`);

    const artifactPath = join(artifactsDir, "model.bin");
    assertCondition(existsSync(artifactPath), "source artifact disappeared after bundler failure");
    const actualSize = statSync(artifactPath).size;
    assertCondition(actualSize === payloadBytes, `artifact size mismatch: ${actualSize} !== ${payloadBytes}`);
    const expectedSha = readFileSync(join(artifactsDir, "model.sha256"), "utf8").trim();
    const actualSha = fileSha256(artifactPath);
    assertCondition(actualSha === expectedSha, `artifact SHA-256 mismatch: ${actualSha} !== ${expectedSha}`);

    const jobResultRaw = readFileSync(join(artifactsDir, "job_result.json"), "utf8");
    const jobResult = JSON.parse(jobResultRaw) as { hasBundle: boolean; bundleError?: string };
    assertCondition(jobResult.hasBundle === false, "job_result.json must record hasBundle: false");
    assertCondition(
      typeof jobResult.bundleError === "string" && jobResult.bundleError.includes('bundle fault: "quoted\\path"'),
      `bundleError missing escaped stderr text: ${String(jobResult.bundleError)}`,
    );

    return {
      artifactBytes: actualSize,
      sha256Matched: true,
      hasBundle: jobResult.hasBundle,
      bundleErrorCaptured: true,
    };
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
}

async function runTwin03DirtyWorktreeAndSaveBundle(): Promise<Record<string, boolean | number | string>> {
  const sandbox = mkdtempSync(join(tmpdir(), "cu-twin03-"));
  try {
    const repoDir = join(sandbox, "repo");
    const remoteBare = join(sandbox, "remote.git");
    const bundleOut = join(sandbox, "bundle-out");
    const cloneCheck = join(sandbox, "clone-check");
    const untarCheck = join(sandbox, "untar-check");
    mkdirSync(repoDir, { recursive: true });
    mkdirSync(remoteBare, { recursive: true });
    mkdirSync(untarCheck, { recursive: true });

    const git = (cwd: string, ...args: string[]): string => {
      const r = spawnSync("git", args, { cwd, encoding: "utf8" });
      assertCondition(r.status === 0, `git ${args.join(" ")} failed: ${r.stderr}`);
      return r.stdout;
    };

    git(remoteBare, "init", "--bare");
    git(repoDir, "init", "-b", "main");
    git(repoDir, "config", "user.email", "twin@example.com");
    git(repoDir, "config", "user.name", "Twin");
    git(repoDir, "remote", "add", "origin", remoteBare);
    writeFileSync(join(repoDir, "tracked.txt"), "base\n");
    git(repoDir, "add", "tracked.txt");
    git(repoDir, "commit", "-m", "base");
    git(repoDir, "push", "-u", "origin", "main");

    writeFileSync(join(repoDir, "unpushed.txt"), "important-unpushed-commit\n");
    git(repoDir, "add", "unpushed.txt");
    git(repoDir, "commit", "-m", "unpushed");
    const expectedHeadSha = git(repoDir, "rev-parse", "HEAD").trim();

    writeFileSync(join(repoDir, "tracked.txt"), "dirty-edit\n");
    writeFileSync(join(repoDir, "untracked.txt"), "untracked-file-content\n");

    const mockTransport = Layer.succeed(VmTransport, {
      isInteractiveTty: () => false,
      hasLocalBinary: () => Effect.succeed(true),
      tailscalePeers: () => Effect.succeed([]),
      sshExec: (opts: { readonly remoteCommand: string }) =>
        Effect.try({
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
    } as unknown as typeof VmTransport.Service);

    const blocked = await Effect.runPromise(
      Effect.result(
        runDirtyWorktreeGate({
          host: "100.64.0.10",
          sshUser: "ubuntu",
          vmId: "bc-dirty-twin",
          connectTimeoutSeconds: 5,
        }),
      ).pipe(Effect.provide(mockTransport)),
    );
    assertCondition(
      blocked._tag === "Failure" && blocked.failure.code === "VM_DIRTY_WORKTREE",
      "Expected VM_DIRTY_WORKTREE block without --save-bundle",
    );

    const rescued = await Effect.runPromise(
      runDirtyWorktreeGate({
        host: "100.64.0.10",
        sshUser: "ubuntu",
        vmId: "bc-dirty-twin",
        connectTimeoutSeconds: 5,
        saveBundleDir: bundleOut,
      }).pipe(Effect.provide(mockTransport)),
    );
    assertCondition(rescued.savedBundles.length === 1, "Expected 1 saved bundle");
    const saved = rescued.savedBundles[0]!;
    assertCondition(Boolean(saved.bundlePath && existsSync(saved.bundlePath)), "Missing exported .bundle");
    assertCondition(
      Boolean(saved.uncommittedTarPath && existsSync(saved.uncommittedTarPath)),
      "Missing exported uncommitted tar",
    );

    git(sandbox, "clone", saved.bundlePath!, cloneCheck);
    const clonedSha = git(cloneCheck, "rev-parse", "HEAD").trim();
    assertCondition(clonedSha === expectedHeadSha, `Cloned SHA mismatch: ${clonedSha} !== ${expectedHeadSha}`);

    const untar = spawnSync("tar", ["-xf", saved.uncommittedTarPath!, "-C", untarCheck], { encoding: "utf8" });
    assertCondition(untar.status === 0, `tar extract failed: ${untar.stderr}`);
    assertCondition(
      readFileSync(join(untarCheck, "untracked.txt"), "utf8") === "untracked-file-content\n",
      "uncommitted tar missing untracked.txt",
    );

    const homeB = join(sandbox, "home-b");
    const remoteLessRepo = join(homeB, "work", "local-only");
    mkdirSync(remoteLessRepo, { recursive: true });
    git(remoteLessRepo, "init", "-b", "main");
    git(remoteLessRepo, "config", "user.email", "twin@example.com");
    git(remoteLessRepo, "config", "user.name", "Twin");
    writeFileSync(join(remoteLessRepo, "solo.ts"), "export const solo = true;\n");
    git(remoteLessRepo, "add", ".");
    git(remoteLessRepo, "commit", "-m", "solo");

    const auditOut = spawnSync("sh", ["-c", buildDirtyWorktreeAuditCommand()], {
      env: { ...process.env, HOME: homeB },
      encoding: "utf8",
    }).stdout;
    assertCondition(
      auditOut.includes(`DIRTY_REPO:0|1|${remoteLessRepo}`),
      `Remote-less repo not flagged as unpushed: ${auditOut}`,
    );

    return {
      blockedCode: "VM_DIRTY_WORKTREE",
      clonedCommitSha: clonedSha,
      uncommittedTarVerified: true,
      remoteLessRepoFlagged: true,
    };
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
}

async function runTwin04PoolPinClusterInterlock(
  twinServerUrl: string,
): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin04-"));
  const prevKey = process.env.CURSOR_API_KEY;
  try {
    process.env.CURSOR_API_KEY = "crsr_twin_dummy_key";
    const receiptStore = makeReceiptStore(stateDir);
    const poolStore = makePoolStore(stateDir);
    const nowIso = new Date().toISOString();
    const nowEpoch = Math.floor(Date.now() / 1000);

    await Effect.runPromise(
      receiptStore.upsertPin({
        agentId: "bc-pinned-hot",
        vmName: "keeper-hot",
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
      }),
    );

    await Effect.runPromise(
      Effect.all([
        poolStore.discoverSlot({
          externallyLeased: false,
          slot: makeWarmSlot({
            slotId: "slot-pinned",
            agentId: "bc-pinned-hot",
            envName: "env-linux",
            host: "100.64.0.91",
          }),
        }),
        poolStore.discoverSlot({
          externallyLeased: true,
          slot: makeWarmSlot({
            slotId: "slot-cluster",
            agentId: "bc-cluster-01",
            envName: "env-linux",
            host: "100.64.0.92",
          }),
        }),
      ]),
    );

    await Effect.runPromise(
      receiptStore.prepare({
        requestId: "req-cluster-slot0",
        operation: "launch",
        account: "twin-user-1",
        fingerprint: "fp-slot0",
        agentId: "bc-cluster-01",
        state: "submitted",
        createdAt: nowIso,
        updatedAt: nowIso,
        vm: {
          vmName: "twincluster-01",
          labels: { cluster: "twincluster" },
          expiresAtEpoch: nowEpoch + 3600,
        },
      }),
    );

    const api = makeCursorApi({
      apiKey: "crsr_twin_dummy_key",
      retryBaseDelayMs: 0,
      fetch: (url, init) => fetch(url.replace("https://api.cursor.com", twinServerUrl), init),
    });
    const layers = Layer.mergeAll(
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(PoolStore, poolStore),
      Layer.succeed(CursorApi, api),
      Layer.succeed(VmTransport, {
        isInteractiveTty: () => false,
        hasLocalBinary: () => Effect.succeed(true),
        tailscalePeers: () => Effect.succeed([]),
        sshExec: () => Effect.succeed({ exitCode: 0, stdout: "POOL_SLOT_READY\n", stderr: "" }),
        sshInteractive: () => Effect.succeed(0),
        rsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scp: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(ArtifactDownloader, {
        download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
      }),
    );

    const acq = await Effect.runPromise(
      Effect.result(
        poolAcquire({
          env: "env-linux",
          min: 1,
          max: 1,
          requestId: "req-twin04-acquire",
        }),
      ).pipe(Effect.provide(layers)),
    );
    const stolenPinned = acq._tag === "Success" && acq.success.slots.some((s) => s.agentId === "bc-pinned-hot");
    const stolenCluster = acq._tag === "Success" && acq.success.slots.some((s) => s.agentId === "bc-cluster-01");
    assertCondition(!stolenPinned, "poolAcquire stole pinned HOT_IDLE VM");
    assertCondition(!stolenCluster, "poolAcquire stole [cursor-use-cluster:...] VM");

    const clusterRes = await Effect.runPromise(
      vmClusterDown({
        prefix: "twincluster",
        archive: true,
        excludeSelfAgentId: "bc-cluster-01",
      }).pipe(Effect.provide(layers)),
    );
    assertCondition(
      clusterRes.skippedSelfAgentId === "bc-cluster-01",
      `Expected skippedSelfAgentId bc-cluster-01, got ${String(clusterRes.skippedSelfAgentId)}`,
    );
    assertCondition(clusterRes.archivedCount === 0, `Expected 0 archived VMs, got ${clusterRes.archivedCount}`);

    return {
      pinnedVmExcluded: !stolenPinned,
      clusterVmExcluded: !stolenCluster,
      skippedSelfAgentId: clusterRes.skippedSelfAgentId ?? "",
      archivedCount: clusterRes.archivedCount,
    };
  } finally {
    if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
    else process.env.CURSOR_API_KEY = prevKey;
    rmSync(stateDir, { recursive: true, force: true });
  }
}

async function runTwin05WindowsAndGetRetry(
  twin: ReturnType<typeof startWireTwinServer>,
): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin05-"));
  const prevKey = process.env.CURSOR_API_KEY;
  try {
    process.env.CURSOR_API_KEY = "crsr_twin_dummy_key";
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
        tailscalePeers: () =>
          Effect.succeed([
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
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(
        CursorApi,
        makeCursorApi({
          apiKey: "crsr_twin_dummy_key",
          retryBaseDelayMs: 0,
          fetch: (url, init) => fetch(url.replace("https://api.cursor.com", twin.baseUrl), init),
        }),
      ),
      Layer.succeed(ArtifactDownloader, {
        download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
      }),
    );

    const pushDir = join(stateDir, "push-src");
    mkdirSync(pushDir, { recursive: true });
    writeFileSync(join(pushDir, "data.txt"), "win\n");

    const acq = await Effect.runPromise(
      Effect.result(poolAcquire({ env: "env-windows-11" })).pipe(Effect.provide(layers)),
    );
    assertCondition(
      acq._tag === "Failure" && acq.failure.code === "UNSUPPORTED" &&
        Boolean((acq.failure.details as { nextCommand?: string } | undefined)?.nextCommand),
      "poolAcquire on windows must fast-fail with UNSUPPORTED + nextCommand",
    );

    const jsub = await Effect.runPromise(
      Effect.result(jobSubmit({ env: "env-windows-11", command: "echo hi", pushDir })).pipe(Effect.provide(layers)),
    );
    assertCondition(
      jsub._tag === "Failure" && jsub.failure.code === "UNSUPPORTED" &&
        Boolean((jsub.failure.details as { nextCommand?: string } | undefined)?.nextCommand),
      "jobSubmit --push on windows must fast-fail with UNSUPPORTED + nextCommand",
    );

    const nowIso = new Date().toISOString();
    await Effect.runPromise(
      receiptStore.prepare({
        requestId: "req-twin05-win",
        operation: "launch",
        account: "twin-user-1",
        fingerprint: "fp-twin05-win",
        agentId: "bc-win-twin",
        state: "submitted",
        createdAt: nowIso,
        updatedAt: nowIso,
        environmentName: "env-windows-11",
        target: "env-windows-11",
        vm: { host: "100.64.0.55", sshUser: "ubuntu", expiresAtEpoch: Math.floor(Date.now() / 1000) + 3600 },
      }),
    );

    for (const [label, eff] of [
      ["vmSsh", vmSsh({ agentId: "bc-win-twin", printOnly: true }).pipe(Effect.asVoid)],
      ["vmExec", vmExec({ agentId: "bc-win-twin", command: "echo hi" }).pipe(Effect.asVoid)],
      ["vmPush", vmSync({ direction: "push", agentId: "bc-win-twin", source: join(pushDir, "data.txt"), destination: "/tmp/data.txt" }).pipe(Effect.asVoid)],
    ] as const) {
      const out = await Effect.runPromise(Effect.result(eff).pipe(Effect.provide(layers)));
      assertCondition(out._tag === "Failure" && out.failure.code === "UNSUPPORTED", `${label} on windows must fail UNSUPPORTED`);
    }

    const api = makeCursorApi({
      apiKey: "crsr_twin_dummy_key",
      retryBaseDelayMs: 5,
      fetch: async (url, init) => {
        const parsed = new URL(url);
        const method = (init?.method ?? "GET").toUpperCase();
        if (method === "GET" && twin.shouldDropTransientGet(parsed.pathname)) {
          twin.recordAttempt(method, parsed.pathname);
          throw new TypeError("simulated transient socket reset");
        }
        if (method === "POST" && twin.shouldDropPost(parsed.pathname)) {
          twin.recordAttempt(method, parsed.pathname);
          throw new TypeError("simulated post socket drop");
        }
        return fetch(url.replace("https://api.cursor.com", twin.baseUrl), init);
      },
    });
    const startGetCount = twin.getRequestLog().filter((e) => e.method === "GET" && e.path === "/v1/me").length;
    twin.setTransientGetFailures("/v1/me", 2);
    const me = (await Effect.runPromise(api.request("GET", "/v1/me"))) as { userId: string };
    assertCondition(me.userId === "twin-user-1", "Expected GET /v1/me to succeed on 3rd attempt");
    const getAttempts = twin.getRequestLog().filter((e) => e.method === "GET" && e.path === "/v1/me").length - startGetCount;
    assertCondition(getAttempts === 3, `Expected 3 GET attempts (2 retries), got ${getAttempts}`);

    const startPostCount = twin.getRequestLog().filter((e) => e.method === "POST" && e.path === "/v1/agents").length;
    twin.setNextPostDrop("/v1/agents", true);
    const postRes = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents", { prompt: { text: "hi" } })));
    assertCondition(postRes._tag === "Failure", "Expected dropped POST to fail without retry");
    const postAttempts = twin.getRequestLog().filter((e) => e.method === "POST" && e.path === "/v1/agents").length - startPostCount;
    assertCondition(postAttempts === 1, `Expected 1 POST attempt (0 retries), got ${postAttempts}`);

    return {
      windowsFastFailCommands: 5,
      getAttemptsOnTransientFailure: getAttempts,
      postAttemptsOnTransientFailure: postAttempts,
    };
  } finally {
    if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
    else process.env.CURSOR_API_KEY = prevKey;
    rmSync(stateDir, { recursive: true, force: true });
  }
}

async function runTwin06RemoteHostSshForwarding(): Promise<Record<string, boolean | number | string>> {
  const sandbox = mkdtempSync(join(tmpdir(), "cu-twin06-"));
  try {
    const remoteHome = join(sandbox, "remote-home");
    const pushDir = join(sandbox, "src-dir");
    const outDir = join(sandbox, "local-out");
    const promptPath = join(sandbox, "prompt.txt");
    mkdirSync(remoteHome, { recursive: true });
    mkdirSync(pushDir, { recursive: true });
    writeFileSync(join(pushDir, "input.txt"), "twin06-payload\n");
    writeFileSync(promptPath, "Prompt streamed via stdin\n");

    const localOverride = resolveForwardDecision(["agents", "list", "--local", "--host", "ssh://hub@remote"], {
      env: { CURSOR_USE_HOST: "ssh://env-hub" },
      configHost: "ssh://cfg-hub",
    });
    assertCondition(localOverride.shouldForward === false, "--local must override --host, env, and config.json");

    const seenFile = join(sandbox, "ssh-seen.log");
    const fakeSsh = join(sandbox, "fake-ssh");
    writeFileSync(
      fakeSsh,
      `#!/usr/bin/env bash
set -eu
while [ $# -gt 1 ]; do shift; done
printf '%s\\n' "$1" >> ${JSON.stringify(seenFile)}
export HOME=${JSON.stringify(remoteHome)}
exec /bin/sh -c "$1"
`,
      { mode: 0o755 },
    );

    const realRemoteCursorUse = join(sandbox, "cursor-use-real");
    writeFileSync(
      realRemoteCursorUse,
      `#!/usr/bin/env bash\nexec ${JSON.stringify(process.execPath)} run ${JSON.stringify(MAIN_TS)} "$@"\n`,
      { mode: 0o755 },
    );

    const host = parseSshHostUrl("ssh://hub@remote");
    const dryRunRes = forwardToRemoteHost(
      host,
      ["run", "--env", "sandbox-env", "--prompt-file", promptPath, "--dry-run"],
      { sshBin: fakeSsh, remoteBin: realRemoteCursorUse, env: { ...process.env, HOME: sandbox } },
    );
    assertCondition(dryRunRes.exitCode === 0, `dry-run forward failed: ${dryRunRes.stderr}`);
    assertCondition((JSON.parse(dryRunRes.stdout) as { ok: boolean }).ok === true, "dry-run JSON ok !== true");

    const fakeRelayCursorUse = join(sandbox, "cursor-use-relay-stub");
    writeFileSync(
      fakeRelayCursorUse,
      `#!/usr/bin/env bash
set -eu
PUSH_DIR=""
OUT_DIR=""
PREV=""
for a in "$@"; do
  if [ "$PREV" = "--push" ]; then PUSH_DIR="$a"; fi
  if [ "$PREV" = "--out" ]; then OUT_DIR="$a"; fi
  PREV="$a"
done
if [ -n "$PUSH_DIR" ]; then test -f "$PUSH_DIR/input.txt"; fi
if [ -n "$OUT_DIR" ]; then mkdir -p "$OUT_DIR"; printf 'pulled-twin06\\n' > "$OUT_DIR/out.txt"; fi
printf '{"ok":true,"data":{"push":"%s","out":"%s"}}\\n' "$PUSH_DIR" "$OUT_DIR"
`,
      { mode: 0o755 },
    );

    const pushRes = forwardToRemoteHost(
      host,
      ["job", "submit", "--cmd", "echo ok", "--push", pushDir],
      { sshBin: fakeSsh, remoteBin: fakeRelayCursorUse },
    );
    assertCondition(pushRes.exitCode === 0, `job submit --push forward failed: ${pushRes.stderr}`);

    const pullRes = forwardToRemoteHost(
      host,
      ["job", "pull", "job-twin06", "--out", outDir],
      { sshBin: fakeSsh, remoteBin: fakeRelayCursorUse },
    );
    assertCondition(pullRes.exitCode === 0, `job pull --out forward failed: ${pullRes.stderr}`);
    assertCondition(
      readFileSync(join(outDir, "out.txt"), "utf8") === "pulled-twin06\n",
      "job pull --out failed to materialize out.txt locally",
    );

    const seen = readFileSync(seenFile, "utf8");
    const cleanupMatches = [...seen.matchAll(/rm -rf '([^']+cursor-use-relay\/[^']+)'/g)];
    assertCondition(cleanupMatches.length >= 2, "Expected relay cleanup commands for push and pull");
    let residualCount = 0;
    for (const m of cleanupMatches) {
      if (existsSync(m[1]!)) residualCount++;
    }
    assertCondition(residualCount === 0, `Found ${residualCount} residual relay directories`);

    return {
      localOverrideVerified: true,
      promptFileStreamed: true,
      pushStagedAndVerified: true,
      pullMaterializedLocally: true,
      residualRelayDirs: residualCount,
    };
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
}

async function runTwin07DelegatedPoolLifecycle(): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin07-"));
  try {
    const poolStore = makePoolStore(stateDir);
    const receiptStore = makeReceiptStore(stateDir);
    const dlgStore = makePoolDelegationStore(stateDir);

    await Effect.runPromise(
      Effect.all([
        poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-1", agentId: "bc-c1", envName: "env-linux", host: "100.64.1.1" })),
        poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-2", agentId: "bc-c2", envName: "env-linux", host: "100.64.1.2" })),
        poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-3", agentId: "bc-c3", envName: "env-linux", host: "100.64.1.3" })),
        poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-other", agentId: "bc-other", envName: "env-linux", host: "100.64.1.4" })),
      ]),
    );

    const otherAcq = await Effect.runPromise(
      poolStore.claimWarmSlots({
        envName: "env-linux",
        requestIds: ["other-req"],
        ownerId: "tenant-other",
        priority: "normal",
        ttlSeconds: 1800,
        keepWarmSeconds: 900,
        maxActiveVms: 24,
        excludeAgentIds: new Set(["bc-c1", "bc-c2", "bc-c3"]),
      }),
    );
    assertCondition(otherAcq.claimed.length === 1, "Failed to seed cross-tenant lease");

    const layers = Layer.mergeAll(
      Layer.succeed(PoolStore, poolStore),
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(false),
        isInteractiveTty: () => false,
        sshExec: () => Effect.succeed({ exitCode: 0, stdout: "POOL_SLOT_READY\nHOLD_CONFIRMED\n", stderr: "" }),
        runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(CursorApi, {} as typeof CursorApi.Service),
      Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service),
    );

    const t0 = Date.now();
    const minted = await Effect.runPromise(
      dlgStore.mint({
        endpoint: "ssh://ubuntu@twin-control",
        maxVms: 2,
        allowedEnvs: ["env-linux"],
        parentAgentId: "bc-parent",
        parentLeaseId: "lease-parent",
        slidingTtlSeconds: 600,
        nowMs: t0,
      }),
    );

    const db = new Database(join(stateDir, "state.sqlite"), { readonly: true });
    const rows = db.query<Record<string, unknown>, []>("SELECT * FROM pool_delegations").all();
    db.close();
    assertCondition(rows.length === 1, "Expected 1 delegation row");
    assertCondition(!JSON.stringify(rows[0]).includes("cupd_"), "Raw cupd_ token found in SQLite");
    assertCondition(rows[0]!.token_hash === sha256Hex(minted.rawToken), "token_hash mismatch");

    const deps = buildPoolServeDeps(stateDir);
    const fakeRpc = async ({ requestJson }: { endpoint: string; requestJson: string }): Promise<string> => {
      const stdin = new PassThrough();
      const lines: string[] = [];
      const eff = servePoolStdio(deps, {
        stdin,
        writeLine: (line) => {
          lines.push(line);
        },
      }).pipe(Effect.provide(layers));
      stdin.write(`${requestJson}\n`);
      stdin.end();
      await Effect.runPromise(eff);
      return lines.join("\n");
    };

    const selfEnv = {
      CURSOR_USE_POOL_TOKEN: minted.rawToken,
      CURSOR_USE_POOL_ENDPOINT: "ssh://ubuntu@twin-control",
    };

    const acq2 = await Effect.runPromise(
      poolAcquire({ env: "env-linux", min: 2, max: 2, selfEnv, __rpcTransport: fakeRpc }).pipe(Effect.provide(layers)),
    );
    assertCondition(acq2.acquiredCount === 2, `Expected 2 child VMs acquired, got ${acq2.acquiredCount}`);

    const acq3 = await Effect.runPromise(
      Effect.result(
        poolAcquire({ env: "env-linux", min: 1, max: 1, selfEnv, __rpcTransport: fakeRpc }).pipe(Effect.provide(layers)),
      ),
    );
    assertCondition(
      acq3._tag === "Failure" && acq3.failure.code === "POOL_DELEGATION_QUOTA_EXCEEDED",
      `Expected POOL_DELEGATION_QUOTA_EXCEEDED, got ${acq3._tag === "Failure" ? acq3.failure.code : "Success"}`,
    );

    const crossRel = await Effect.runPromise(
      Effect.result(
        poolRelease({ slotId: "slot-other", agentId: "bc-other", selfEnv, __rpcTransport: fakeRpc }).pipe(Effect.provide(layers)),
      ),
    );
    assertCondition(
      crossRel._tag === "Failure" && crossRel.failure.code === "POOL_DELEGATION_FORBIDDEN",
      `Expected POOL_DELEGATION_FORBIDDEN, got ${crossRel._tag === "Failure" ? crossRel.failure.code : "Success"}`,
    );

    const dbBefore = new Database(join(stateDir, "state.sqlite"), { readonly: true });
    const rowBefore = dbBefore
      .query<{ expires_at_ms: number }, [string]>("SELECT expires_at_ms FROM pool_delegations WHERE delegation_id = ?")
      .get(minted.info.delegationId);
    dbBefore.close();
    assertCondition(rowBefore !== null, "Delegation missing before renewal");
    const renewed = await Effect.runPromise(
      dlgStore.authenticateAndSlide(minted.rawToken, t0 + 120_000),
    );
    assertCondition(
      renewed.expiresAtMs > rowBefore!.expires_at_ms,
      `Expected sliding renewal to extend expiresAtMs (${renewed.expiresAtMs} <= ${rowBefore!.expires_at_ms})`,
    );

    const shortNow = t0;
    const short = await Effect.runPromise(dlgStore.mint({
      endpoint: "tcp://127.0.0.1:9",
      maxVms: 1,
      allowedEnvs: ["env-linux"],
      parentAgentId: "bc-short-ttl",
      slidingTtlSeconds: 120,
      hardTtlMs: 90_000,
      nowMs: shortNow,
    }));
    assertCondition(Date.parse(short.info.hardExpiresAt) === shortNow + 90_000, "90s hard TTL was not stored");
    const shortRenewed = await Effect.runPromise(dlgStore.renewForParent({
      parentAgentId: "bc-short-ttl",
      nowMs: shortNow + 30_000,
    }));
    assertCondition(shortRenewed[0]?.hardExpiresAtMs === shortNow + 30_000 + 90_000, "renewForParent did not extend by the stored 90s hard TTL");

    const helperPath = join(stateDir, "caller-key-helper");
    writeFileSync(helperPath, "#!/bin/sh\nif [ \"$1\" = \"mint\" ]; then printf '%s\\n' 'mk_ephem_twin'; exit 0; fi\nexit 0\n");
    chmodSync(helperPath, 0o755);
    const mintedKey = mintCallerKey(helperPath, "twin-label", 90, 1_700_000_000);
    assertCondition(
      Redacted.isRedacted(mintedKey.apiKey)
        && String(mintedKey.apiKey) === "<redacted>"
        && !JSON.stringify(mintedKey).includes("mk_ephem_twin")
        && Redacted.value(mintedKey.apiKey) === "mk_ephem_twin",
      "T=0 caller-key mint did not return a Redacted helper key",
    );
    assertCondition(mintedKey.keyId === "twin-label", "T=0 caller-key mint did not keep the label as key id");
    assertCondition(callerKeyGraceSeconds(90) === 30, "compressed caller-key grace must be 30s");
    assertCondition(callerKeyGraceSeconds(86_400) === 120, "24h caller-key grace must stay 120s");
    const help = Bun.spawnSync([process.execPath, MAIN_TS, "vm", "up", "--help"], {
      cwd: REPO_ROOT,
      stdout: "pipe",
      stderr: "pipe",
    });
    assertCondition(help.exitCode === 0, `vm up --help failed: ${help.stderr.toString("utf8")}`);
    assertCondition(help.stdout.toString("utf8").includes("--delegate-hard-ttl"), "vm up is missing --delegate-hard-ttl");

    const cascade = await Effect.runPromise(
      cascadeRevokeDelegationsForParent({
        stateDir,
        parentAgentId: "bc-parent",
        parentLeaseId: "lease-parent",
      }).pipe(Effect.provide(layers)),
    );
    assertCondition(cascade.revokedDelegationIds.length >= 1, "Expected cascade revoke >= 1");

    const stAfter = await Effect.runPromise(poolStatus({}).pipe(Effect.provide(layers)));
    const warmAgents = stAfter.slots
      .filter((s: PoolSlotRecord) => s.state === "HOT_IDLE" || s.state === "IDLE_WARM")
      .map((s: PoolSlotRecord) => s.agentId);
    const childReturned = acq2.slots.every((c) => warmAgents.includes(c.agentId));
    assertCondition(childReturned, "Not all child VMs returned to warm pool after parent cascade revoke");

    return {
      rawTokenInSqlite: false,
      acquiredChildVms: acq2.acquiredCount ?? 0,
      quotaExceededCode: "POOL_DELEGATION_QUOTA_EXCEEDED",
      crossTenantCode: "POOL_DELEGATION_FORBIDDEN",
      slidingRenewalExtendedMs: renewed.expiresAtMs - rowBefore!.expires_at_ms,
      cascadeRevokedCount: cascade.revokedDelegationIds.length,
      releasedChildCount: cascade.releasedChildCount ?? 0,
      childVmsReturnedWarm: childReturned,
      hardTtlExtendedByMs: 90_000,
      callerKeyMintedAtT0: true,
      delegateHardTtlFlag: true,
    };
  } finally {
    try {
      rmSync(stateDir, { recursive: true, force: true });
    } catch {
      // Ignore transient SQLite handle lock (e.g. EBUSY on Windows) during temp dir cleanup.
    }
  }
}

async function runTwin08QuotaCircuitBreaker(
  twinServerUrl: string,
): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin08-"));
  try {
    const cfg = parseUserConfig(
      JSON.stringify({
        version: 2,
        quota: {
          pools: {
            bar1: { matchModels: ["custom-bar1-*"] },
            bar2: { matchModels: ["custom-bar2-*"] },
            premium: { matchModels: ["custom-prem-*"] },
          },
        },
      }),
    );
    assertCondition(classifyQuotaPool("custom-bar1-fast", cfg.quota) === "bar1", "custom bar1 pool classification failed");
    assertCondition(classifyQuotaPool("custom-bar2-mini", cfg.quota) === "bar2", "custom bar2 pool classification failed");
    assertCondition(classifyQuotaPool("custom-prem-max", cfg.quota) === "premium", "custom premium pool classification failed");

    const quotaStore = makeQuotaStore(stateDir, { cooldownSeconds: 600 });
    const receiptStore = makeReceiptStore(stateDir);
    const jobStore = makeJobStore(stateDir);
    await Effect.runPromise(quotaStore.tripBar({ bar: "bar1", errorCode: "quota_exceeded" }));
    await Effect.runPromise(quotaStore.tripBar({ bar: "bar2", errorCode: "quota_exceeded" }));

    const api = makeCursorApi({
      apiKey: "crsr_twin_dummy_key",
      retryBaseDelayMs: 0,
      fetch: (url, init) => fetch(url.replace("https://api.cursor.com", twinServerUrl), init),
    });
    const layer = Layer.mergeAll(
      Layer.succeed(CursorApi, api),
      Layer.succeed(QuotaStore, quotaStore),
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(JobStore, jobStore),
      Layer.succeed(ArtifactDownloader, {
        download: () => Effect.fail(new Fault({ code: "NOT_USED", message: "not used" })),
      }),
    );

    const fuRes = await Effect.runPromise(
      Effect.result(
        operations.followUp({
          agentId: "bc-twin-1",
          prompt: "follow up while exhausted",
          requestId: "req-twin08-fu",
        }),
      ).pipe(Effect.provide(layer)),
    );
    assertCondition(
      fuRes._tag === "Failure" && fuRes.failure.code === "QUOTA_EXHAUSTED",
      `Expected followUp QUOTA_EXHAUSTED, got ${fuRes._tag === "Failure" ? fuRes.failure.code : "Success"}`,
    );

    const steerRes = await Effect.runPromise(
      Effect.result(
        operations.steer({
          agentId: "bc-twin-1",
          prompt: "steer while exhausted",
          requestId: "req-twin08-steer",
        }),
      ).pipe(Effect.provide(layer)),
    );
    assertCondition(
      steerRes._tag === "Failure" && steerRes.failure.code === "QUOTA_EXHAUSTED",
      `Expected steer QUOTA_EXHAUSTED, got ${steerRes._tag === "Failure" ? steerRes.failure.code : "Success"}`,
    );

    const nowIso = new Date().toISOString();
    await Effect.runPromise(
      jobStore.insert({
        schema: "v1",
        jobId: "job_twin08paused",
        requestId: "req-twin08-initial",
        account: "twin-user-1",
        fingerprint: "fp-twin08",
        agentId: "bc-twin-1",
        runId: "run-twin-0",
        state: "paused_epoch",
        platform: "linux",
        envName: "env-linux",
        target: "env-linux",
        tier: "cheap",
        command: "echo resume",
        artifactsDir: "/tmp/artifacts",
        bundleName: "bundle",
        chunkMb: 90,
        drainAfterSeconds: 60,
        epochCurrent: 1,
        epochMax: 3,
        epochFence: "ep_0001_abcd1234",
        resumeCount: 0,
        stagedMode: "none",
        remoteWorkdir: "/tmp/work",
        archived: false,
        createdAt: nowIso,
        updatedAt: nowIso,
      }),
    );

    const resumeRes = await Effect.runPromise(
      Effect.result(
        jobResume({
          jobId: "job_twin08paused",
          requestId: "req-twin08-resume",
        }),
      ).pipe(Effect.provide(layer)),
    );
    assertCondition(
      resumeRes._tag === "Failure" && resumeRes.failure.code === "QUOTA_EXHAUSTED",
      `Expected jobResume QUOTA_EXHAUSTED, got ${resumeRes._tag === "Failure" ? resumeRes.failure.code : "Success"}`,
    );

    return {
      customPoolsVerified: true,
      followUpBlocked: true,
      steerBlocked: true,
      jobResumeBlocked: true,
    };
  } finally {
    try {
      rmSync(stateDir, { recursive: true, force: true });
    } catch {
      // Ignore transient SQLite handle lock (e.g. EBUSY on Windows) during temp dir cleanup.
    }
  }
}

function shellQuoteTwin(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

function extractHeartbeatScript(injectScript: string): string {
  const start = injectScript.indexOf("#!/bin/sh\n");
  const end = injectScript.indexOf("\n__CU_HB_EOF__");
  assertCondition(start >= 0 && end > start, "pool-heartbeat.sh heredoc missing from inject script");
  return injectScript.slice(start, end);
}

async function runTwin09PoolRenewAndRolloverHint(): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin09-"));
  try {
    const poolStore = makePoolStore(stateDir);
    const receiptStore = makeReceiptStore(stateDir);
    const stampedEpochs: number[] = [];
    const layers = Layer.mergeAll(
      Layer.succeed(PoolStore, poolStore),
      Layer.succeed(ReceiptStore, receiptStore),
      Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(false),
        isInteractiveTty: () => false,
        sshExec: (req: { remoteCommand: string }) => {
          const match = req.remoteCommand.match(/printf '%s\\n' (\d+)/);
          if (match?.[1]) stampedEpochs.push(Number(match[1]));
          return Effect.succeed({ exitCode: 0, stdout: "", stderr: "" });
        },
        runRsync: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      } as unknown as typeof VmTransport.Service),
      Layer.succeed(CursorApi, {} as typeof CursorApi.Service),
      Layer.succeed(ArtifactDownloader, {} as typeof ArtifactDownloader.Service),
    );

    const t0 = Date.now();
    const nowEpoch = Math.floor(t0 / 1000);
    await Effect.runPromise(Effect.all([
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-aged", agentId: "bc-aged", envName: "env-linux", host: "100.64.9.1" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-control", agentId: "bc-control", envName: "env-linux", host: "100.64.9.2" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-fresh", agentId: "bc-fresh", envName: "env-linux", host: "100.64.9.3" })),
      poolStore.upsertSlot(makeWarmSlot({ slotId: "slot-eco", agentId: "bc-eco", envName: "env-linux", host: "100.64.9.4" })),
    ]));

    const claim = (slotRequest: { requestId: string; priority: "normal" | "eco"; ttlSeconds: number }) =>
      poolStore.claimWarmSlots({
        envName: "env-linux",
        requestIds: [slotRequest.requestId],
        ownerId: "twin09",
        priority: slotRequest.priority,
        ttlSeconds: slotRequest.ttlSeconds,
        keepWarmSeconds: 900,
        maxActiveVms: 8,
        nowMs: t0,
      });
    await Effect.runPromise(claim({ requestId: "req-aged", priority: "normal", ttlSeconds: 90 }));
    await Effect.runPromise(claim({ requestId: "req-control", priority: "normal", ttlSeconds: 90 }));
    await Effect.runPromise(claim({ requestId: "req-fresh", priority: "normal", ttlSeconds: 1800 }));
    await Effect.runPromise(claim({ requestId: "req-eco", priority: "eco", ttlSeconds: 1800 }));

    const putReceipt = async (requestId: string, agentId: string, startedAtEpoch: number) => {
      const receipt: Receipt = {
        requestId,
        operation: "launch",
        account: "twin09",
        fingerprint: `fp-${requestId}`,
        agentId,
        state: "prepared",
        createdAt: new Date(t0).toISOString(),
        updatedAt: new Date(t0).toISOString(),
      };
      await Effect.runPromise(receiptStore.prepare(receipt));
      await Effect.runPromise(receiptStore.update(requestId, { state: "submitted", vm: { startedAtEpoch } }));
    };
    await putReceipt("req-aged", "bc-aged", nowEpoch - 80_000);
    await putReceipt("req-fresh", "bc-fresh", nowEpoch - 30);

    const renewedAged = await Effect.runPromise(poolRenew({
      slotId: "slot-aged",
      ttlSeconds: 180,
      nowMs: t0 + 60_000,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers)));
    const renewedFresh = await Effect.runPromise(poolRenew({
      slotId: "slot-fresh",
      ttlSeconds: 180,
      nowMs: t0 + 60_000,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provide(layers)));
    assertCondition(renewedAged.rolloverRecommended === true, "22h run age must set rolloverRecommended");
    assertCondition(renewedAged.runAgeSeconds >= DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS, "aged run is below the 22h hint");
    assertCondition(renewedFresh.rolloverRecommended === false, "fresh run must not recommend rollover");
    assertCondition(stampedEpochs.length >= 2, "pool renew did not stamp remote lease expiry");

    await Effect.runPromise(poolStore.reapExpiredLeases(t0 + 130_000));
    const alive = await Effect.runPromise(poolStore.listActiveLeases("twin09", t0 + 130_000));
    const aliveSlots = alive.map((lease) => lease.slotId).sort();
    assertCondition(!aliveSlots.includes("slot-control"), "unrenewed 90s lease survived the virtual 130s mark");
    assertCondition(aliveSlots.includes("slot-aged"), "renewed lease was reaped inside the original 90s TTL");

    const high = await Effect.runPromise(poolStore.claimWarmSlots({
      envName: "env-linux",
      requestIds: ["req-high"],
      ownerId: "twin09-high",
      priority: "high",
      ttlSeconds: 1800,
      keepWarmSeconds: 900,
      maxActiveVms: alive.length,
      nowMs: t0 + 60_000,
    }));
    assertCondition(high.preemptedLeaseIds.length >= 1, "high-priority claim did not mark an eco lease preempted");
    const status = await Effect.runPromise(poolStatus({ syncLive: false }).pipe(Effect.provide(layers)));
    assertCondition(status.preemptedLeaseCount >= 1, "pool status did not report a draining eco lease");

    const traced = queryLifecycleEvents({ stateDir, selector: "bc-aged", eventType: "lease_renew" });
    assertCondition(traced.length >= 1, "lease_renew was not recorded for the aged slot");

    return {
      rolloverRecommended: true,
      freshRolloverRecommended: false,
      renewedSurvivedPast90sTtl: true,
      controlReapedAt130s: true,
      preemptedLeaseCount: status.preemptedLeaseCount,
      recommendRolloverAfterSeconds: DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS,
    };
  } finally {
    try {
      rmSync(stateDir, { recursive: true, force: true });
    } catch {
      // SQLite may briefly keep the temp dir busy; the evidence dir is untouched.
    }
  }
}

function relocateLeasePaths(heartbeat: string, expiresPath: string, jsonPath: string): string {
  return heartbeat
    .replaceAll("/tmp/cursor-use-lease.expires", expiresPath)
    .replaceAll("/tmp/cursor-use-lease.json", jsonPath);
}

function startHeartbeat(
  sandbox: string,
  heartbeatPath: string,
  envFile: string,
  binDir: string,
  mode: "race" | "open",
  ephemDir: string,
): number {
  const marker = join(sandbox, `stub-${mode}`);
  const launcher = join(sandbox, `launch-${mode}.sh`);
  writeFileSync(launcher, `#!/bin/sh
export MODE=${mode}
export MARKER=${shellQuoteTwin(marker)}
export EPHEM=${shellQuoteTwin(ephemDir)}
export PATH=${shellQuoteTwin(binDir)}:$PATH
/bin/sh ${shellQuoteTwin(heartbeatPath)} ${shellQuoteTwin(envFile)} >${shellQuoteTwin(join(sandbox, `hb-${mode}.log`))} 2>&1 &
echo $!
`, { mode: 0o755 });
  const started = spawnSync("/bin/sh", [launcher], { encoding: "utf8" });
  assertCondition(started.status === 0, `heartbeat launch failed: ${started.stderr}`);
  const pid = Number.parseInt(started.stdout.trim(), 10);
  assertCondition(Number.isInteger(pid) && pid > 1, `heartbeat pid missing: ${started.stdout}`);
  return pid;
}

function waitForFile(path: string, timeoutMs: number): Promise<boolean> {
  return Effect.runPromise(
    Effect.gen(function* () {
      const deadline = (yield* Clock.currentTimeMillis) + timeoutMs;
      while ((yield* Clock.currentTimeMillis) < deadline) {
        if (existsSync(path)) return true;
        yield* Effect.sleep("20 millis");
      }
      return false;
    }),
  );
}

async function runTwin10RolloverGuardAndBridgeHeal(): Promise<Record<string, boolean | number | string>> {
  const sandbox = mkdtempSync(join(tmpdir(), "cu-twin10-"));
  const pids: number[] = [];
  try {
    const home = join(sandbox, "home");
    const ephem = join(sandbox, "ephem");
    const binDir = join(sandbox, "bin");
    mkdirSync(home, { recursive: true });
    mkdirSync(ephem, { recursive: true });
    mkdirSync(binDir, { recursive: true });
    writeFileSync(join(binDir, "cursor-use"), `#!/bin/sh
touch "$MARKER"
if [ "$MODE" = race ]; then touch "$EPHEM/rollover-in-progress"; fi
exit 0
`, { mode: 0o755 });

    const token = "cupd_twin10_token_value";
    const inject = buildPoolDelegationInjectScript({
      rawToken: token,
      endpoint: "tcp://127.0.0.1:44099",
      ephemeralRoot: ephem,
      startHeartbeat: false,
    });
    const injected = spawnSync("/bin/sh", ["-c", inject], {
      env: { ...process.env, HOME: home, PATH: process.env.PATH },
      encoding: "utf8",
    });
    assertCondition(injected.status === 0, `inject failed: ${injected.stderr}`);
    const envPath = join(ephem, "pool-delegation.env");
    const envLines = readFileSync(envPath, "utf8").split("\n").filter((line) => line.length > 0);
    assertCondition(envLines.length === 4, `pool-delegation.env must be 4 lines, got ${envLines.length}`);
    assertCondition(envLines[0] === "unset CURSOR_API_KEY", "env file must unset the API key first");
    assertCondition(envLines[1]?.includes(token) === true, "inject dropped the delegation token");

    const healedEndpoint = "tcp://127.0.0.1:44100";
    const heal = buildDelegationEndpointHealScript(ephem, healedEndpoint);
    assertCondition(!heal.includes(token) && !heal.includes("cupd_"), "heal script embedded the raw token");
    const healedRun = spawnSync("/bin/sh", ["-c", heal], { encoding: "utf8" });
    assertCondition(healedRun.status === 0, `heal script failed: ${healedRun.stderr}`);
    const healedLines = readFileSync(envPath, "utf8").split("\n").filter((line) => line.length > 0);
    assertCondition(healedLines.length === 4, "healed env file is no longer 4 lines");
    assertCondition(healedLines[1]?.includes(token) === true, "heal dropped the token read from the env file");
    assertCondition(healedLines[2]?.includes(healedEndpoint) === true, "heal did not rewrite the endpoint");
    assertCondition(!healedLines.some((line) => line.startsWith("CURSOR_API_KEY=") || line.startsWith("export CURSOR_API_KEY=")), "heal reintroduced an API key assignment");

    const heartbeat = extractHeartbeatScript(buildPoolDelegationInjectScript({
      rawToken: token,
      endpoint: healedEndpoint,
      ephemeralRoot: ephem,
      heartbeatIntervalSeconds: 5,
    }));
    const guard = 'if [ ! -f "$EPHEM_DIR/rollover-in-progress" ]; then';
    const mvLine = 'mv -f "$TMP_EXP" /tmp/cursor-use-lease.expires';
    const afterGuard = heartbeat.slice(heartbeat.lastIndexOf(guard)).split("\n").map((line) => line.trim()).filter((line) => line.length > 0);
    assertCondition(afterGuard[0] === guard, "rollover re-check is missing before the lease mv");
    assertCondition(afterGuard[1] === mvLine, "lease mv is not the command immediately inside the rollover re-check");

    const raceExpires = join(sandbox, "race.expires");
    const raceJson = join(sandbox, "race.json");
    writeFileSync(raceExpires, "100\n", { mode: 0o600 });
    writeFileSync(raceJson, "{\"startedAtEpoch\":0}\n", { mode: 0o600 });
    const raceScript = join(sandbox, "hb-race.sh");
    writeFileSync(raceScript, `${relocateLeasePaths(heartbeat, raceExpires, raceJson)}\n`, { mode: 0o700 });
    pids.push(startHeartbeat(sandbox, raceScript, envPath, binDir, "race", ephem));
    assertCondition(await waitForFile(join(sandbox, "stub-race"), 2_000), "race heartbeat never called cursor-use");
    await Effect.runPromise(Effect.sleep("150 millis"));
    assertCondition(readFileSync(raceExpires, "utf8").trim() === "100", "heartbeat mv updated the lease file during rollover-in-progress");
    try { process.kill(pids[pids.length - 1]!, "SIGKILL"); } catch { /* already exited */ }

    const openExpires = join(sandbox, "open.expires");
    const openJson = join(sandbox, "open.json");
    writeFileSync(openExpires, "100\n", { mode: 0o600 });
    writeFileSync(openJson, "{\"startedAtEpoch\":0}\n", { mode: 0o600 });
    const openScript = join(sandbox, "hb-open.sh");
    writeFileSync(openScript, `${relocateLeasePaths(heartbeat, openExpires, openJson)}\n`, { mode: 0o700 });
    try { rmSync(join(ephem, "rollover-in-progress"), { force: true }); } catch { /* absent */ }
    pids.push(startHeartbeat(sandbox, openScript, envPath, binDir, "open", ephem));
    const advanced = await Effect.runPromise(
      Effect.gen(function* () {
        const openDeadline = (yield* Clock.currentTimeMillis) + 2_000;
        while ((yield* Clock.currentTimeMillis) < openDeadline) {
          const cur = Number.parseInt(readFileSync(openExpires, "utf8").trim(), 10);
          if (Number.isInteger(cur) && cur > 100) {
            return true;
          }
          yield* Effect.sleep("20 millis");
        }
        return false;
      }),
    );
    assertCondition(advanced, "heartbeat did not stamp the lease file when rollover was idle");

    const deadBridge = await isReverseBridgeHealthy({
      ok: true,
      delegationId: "dlg_deadbeef",
      bridgePid: 999_999,
      sshPid: 999_998,
      localPort: 1,
      endpoint: "tcp://127.0.0.1:1",
    });
    assertCondition(deadBridge === false, "dead reverse bridge was reported healthy");
    assertCondition(await isReverseBridgeHealthy(undefined) === false, "missing bridge metadata was reported healthy");

    recordLifecycleEventBestEffort(sandbox, {
      eventType: "rollover_start",
      createdAtMs: 1,
      agentId: "bc-twin10",
      details: { token },
    });
    recordLifecycleEventBestEffort(sandbox, {
      eventType: "bridge_heal",
      createdAtMs: 2,
      agentId: "bc-twin10",
      details: { endpoint: healedEndpoint, token },
    });
    recordLifecycleEventBestEffort(sandbox, {
      eventType: "rollover_done",
      createdAtMs: 3,
      agentId: "bc-twin10",
      details: { endpoint: healedEndpoint },
    });
    const events = queryLifecycleEvents({ stateDir: sandbox, selector: "bc-twin10" });
    assertCondition(events.map((event) => event.eventType).join(",") === "rollover_start,bridge_heal,rollover_done", "rollover/heal trace order mismatch");
    assertCondition(!JSON.stringify(events).includes(token), "trace kept the raw delegation token");

    return {
      envFileLines: healedLines.length,
      tokenKeptOutOfHealScript: true,
      rolloverGuardBlocksMv: true,
      openTickAdvancesExpiry: true,
      deadBridgeHealthy: false,
      traceRedacted: true,
    };
  } finally {
    for (const pid of pids) {
      try { process.kill(pid, "SIGKILL"); } catch { /* already exited */ }
    }
    rmSync(sandbox, { recursive: true, force: true });
  }
}

async function runTwin11TraceAndZeroKeyScrub(): Promise<Record<string, boolean | number | string>> {
  const stateDir = mkdtempSync(join(tmpdir(), "cu-twin11-"));
  try {
    const now = Date.now();
    recordLifecycleEventBestEffort(stateDir, {
      eventType: "lease_acquire",
      createdAtMs: now - (31 * 86_400_000),
      agentId: "bc-twin11",
      details: { note: "stale" },
    });
    recordLifecycleEventBestEffort(stateDir, {
      eventType: "lease_acquire",
      createdAtMs: now,
      agentId: "bc-twin11",
      slotId: "slot-twin11",
      details: {
        token: "cupd_supersecret",
        key: "crsr_live_key_abcdefghijkl",
        bearer: "Bearer abc.def",
        pool: "CURSOR_USE_POOL_TOKEN=cupd_again",
        ephem: "mk_ephem_should_hide",
      },
    });
    recordLifecycleEventBestEffort(stateDir, {
      eventType: "lease_renew",
      createdAtMs: now + 1,
      agentId: "bc-twin11",
      details: { note: "key_should_hide_too" },
    });
    const events = queryLifecycleEvents({ stateDir, selector: "bc-twin11" });
    const serialized = JSON.stringify(events);
    assertCondition(events.length === 2, `expected retention to keep 2 events, got ${events.length}`);
    assertCondition(events[0]?.createdAtMs === now, "trace order is not oldest-first after pruning");
    for (const secret of ["cupd_supersecret", "crsr_live_key_abcdefghijkl", "mk_ephem_should_hide", "cupd_again", "key_should_hide_too", "abc.def"]) {
      assertCondition(!serialized.includes(secret), `trace leaked ${secret}`);
    }
    assertCondition(serialized.includes("[REDACTED]"), "trace did not record a redaction marker");

    const descriptor = {
      schema: "cursor-use.pool.descriptor.v1" as const,
      slotId: "slot-zk",
      agentId: "bc-zk",
      requestId: "req-zk",
      envName: "env-linux",
      platform: "linux" as const,
      hibernateSemantics: "ram_and_disk" as const,
      sshUser: "ubuntu",
      tailscaleHost: "100.64.9.50",
      host: "100.64.9.50",
      ephemeralRoot: "/dev/shm/cursor-slot",
      reposRoot: "/workspace",
      expiresAt: new Date(now).toISOString(),
      leaseExpiresAt: new Date(now).toISOString(),
      syncDriver: "rsync" as const,
      selfCompute: false,
      preempted: false,
    };
    const clean = assertZeroKeyDescriptor(descriptor);
    assertCondition(clean.host === descriptor.host, "clean descriptor was rewritten");
    let leakBlocked = false;
    try {
      assertZeroKeyDescriptor({ ...descriptor, host: "crsr_live_key_abcdefghijkl" });
    } catch (error) {
      leakBlocked = error instanceof Fault && error.code === "DESCRIPTOR_SECRET_LEAK";
    }
    assertCondition(leakBlocked, "zero-key descriptor guard did not block a key-shaped host");

    return {
      retainedEvents: events.length,
      prunedStaleEvent: true,
      redactionMarker: true,
      zeroKeyLeakBlocked: true,
    };
  } finally {
    try {
      rmSync(stateDir, { recursive: true, force: true });
    } catch {
      // evidence dir is a different path and is not removed here
    }
  }
}

export async function runWireTwins(options: { readonly evidenceDir: string }): Promise<WireTwinReport> {
  const evidenceDir = resolve(options.evidenceDir);
  const twinsDir = join(evidenceDir, "twins");
  mkdirSync(twinsDir, { recursive: true });

  const startAll = Date.now();
  const twinServer = startWireTwinServer();

  const specs: ReadonlyArray<{
    readonly id: string;
    readonly run: () => Promise<Record<string, boolean | number | string>>;
  }> = [
    { id: "twin-01-open-source-purity-and-skill-budget", run: () => runTwin01PurityAndSkillBudget() },
    { id: "twin-02-job-persistent-staging-zero-data-loss", run: () => runTwin02JobPersistentStaging() },
    { id: "twin-03-dirty-worktree-gate-and-save-bundle", run: () => runTwin03DirtyWorktreeAndSaveBundle() },
    { id: "twin-04-pool-pin-cluster-slot0-interlock", run: () => runTwin04PoolPinClusterInterlock(twinServer.baseUrl) },
    { id: "twin-05-three-os-windows-and-get-retry", run: () => runTwin05WindowsAndGetRetry(twinServer) },
    { id: "twin-06-remote-host-ssh-control-and-data-plane", run: () => runTwin06RemoteHostSshForwarding() },
    { id: "twin-07-delegated-pool-sliding-renewal-and-cascade-reap", run: () => runTwin07DelegatedPoolLifecycle() },
    { id: "twin-08-quota-circuit-breaker-and-custom-pools", run: () => runTwin08QuotaCircuitBreaker(twinServer.baseUrl) },
    { id: "twin-09-pool-renew-and-22h-rollover-hint", run: () => runTwin09PoolRenewAndRolloverHint() },
    { id: "twin-10-out-of-band-4line-rollover-and-bridge-heal", run: () => runTwin10RolloverGuardAndBridgeHeal() },
    { id: "twin-11-trace-flight-recorder-and-zero-key-scrub", run: () => runTwin11TraceAndZeroKeyScrub() },
  ];

  const results: WireTwinResult[] = [];
  try {
    for (const spec of specs) {
      const t0 = Date.now();
      let result: WireTwinResult;
      try {
        const assertions = await spec.run();
        result = {
          id: spec.id,
          ok: true,
          durationMs: Date.now() - t0,
          assertions,
        };
      } catch (err) {
        result = {
          id: spec.id,
          ok: false,
          durationMs: Date.now() - t0,
          assertions: {},
          error: err instanceof Error ? err.message : String(err),
        };
      }
      results.push(result);
      writeFileSync(join(twinsDir, `${spec.id}.json`), `${JSON.stringify(result, null, 2)}\n`);
    }
  } finally {
    twinServer.stop();
  }

  const passedCount = results.filter((r) => r.ok).length;
  const failedCount = results.length - passedCount;
  const report: WireTwinReport = {
    schema: "wire-twin-report/v1",
    generatedAt: new Date().toISOString(),
    ok: failedCount === 0,
    passedCount,
    failedCount,
    totalDurationMs: Date.now() - startAll,
    evidenceDir,
    twins: results,
  };
  writeFileSync(join(evidenceDir, "wire-twin-report.json"), `${JSON.stringify(report, null, 2)}\n`);
  return report;
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  let evidenceDir = join(tmpdir(), `cursor-use-wire-twins-${Date.now()}`);
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--evidence-dir" && args[i + 1]) {
      evidenceDir = args[i + 1]!;
      i++;
    }
  }
  const report = await runWireTwins({ evidenceDir });
  console.log(JSON.stringify(report, null, 2));
  if (!report.ok) {
    process.exit(1);
  }
}
