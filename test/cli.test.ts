import { describe, expect, test } from "bun:test";
import { BunServices } from "@effect/platform-bun";
import { ConfigProvider, Console, Effect, Exit, Layer, Option, Stdio, Stream } from "effect";
import { Command } from "effect/cli";
import { fileURLToPath } from "node:url";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { version } from "../package.json";
import {
  BUILT_IN_GLOBAL_FLAGS,
  CompactSetting,
  HostSetting,
  JsonSetting,
  LocalSetting,
  ROOT_GLOBAL_FLAGS,
  runCliWithArgs,
} from "../src/host/cli.ts";
import { makeOutputCapture } from "../src/host/output.ts";
import { Fault } from "../src/kernel/errors.ts";
import { ArtifactDownloaderLive } from "../src/modules/artifacts/download.ts";
import { PoolStoreLive } from "../src/modules/pool/service.ts";
import { VmTransport } from "../src/modules/vm/service.ts";
import { CursorApiLive } from "../src/platform/cursor-api.ts";
import { QuotaStoreLive } from "../src/platform/quota.ts";
import { ReceiptStoreLive } from "../src/platform/receipts.ts";
import { JobStoreLive } from "../src/workflows/job.ts";
import { CliConfig } from "effect/cli";

const root = fileURLToPath(new URL("../", import.meta.url));

async function invoke(entrypoint: string, args: ReadonlyArray<string>, home = mkdtempSync(join(tmpdir(), "cursor-use-cli-home-"))) {
  const stateDir = join(home, ".state");
  const child = Bun.spawn([process.execPath, entrypoint, ...args], {
    cwd: root,
    env: { NO_COLOR: "1", TERM: "dumb", HOME: home, CURSOR_USE_STATE_DIR: stateDir },
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    timeout: 4_000,
  });

  try {
    const [exitCode, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    return { exitCode, stdout, stderr };
  } finally {
    if (child.exitCode === null) child.kill();
  }
}

for (const entrypoint of ["src/main.ts", "dist/main.js"]) {
  describe(entrypoint, () => {
    test.each(["--help", "-h"])("%s describes the installed command without credentials", async (flag) => {
      const result = await invoke(entrypoint, [flag]);
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toContain("cursor-use");
      expect(result.stdout).toContain("--help");
      expect(result.stdout).toContain("--version");
      expect(result.stdout).toContain("Control Cursor Cloud Agents");
      expect(result.stdout).toContain("run");
      expect(result.stdout).toContain("agents");
      expect(result.stdout).toContain("stats");
      expect(result.stderr).toBe("");
    });

    test.each(["--version", "-v"])("%s agrees with the package being executed", async (flag) => {
      const result = await invoke(entrypoint, [flag]);
      expect(result).toEqual({ exitCode: 0, stdout: `cursor-use v${version}\n`, stderr: "" });
    });

    test("an unknown option fails instead of running a task", async () => {
      const result = await invoke(entrypoint, ["--not-a-real-option"]);
      expect(result.exitCode).toBe(1);
      expect(result.stderr).toContain("not-a-real-option");
      expect(result.stdout).toBe("");
    });

    test("no arguments show help without starting an interactive prompt", async () => {
      const result = await invoke(entrypoint, []);
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toContain("cursor-use");
      expect(result.stdout).toContain("USAGE");
      expect(result.stdout).not.toContain("--wizard");
      expect(result.stderr).toBe("");
    });

    test("an unimplemented command fails instead of reporting success", async () => {
      const result = await invoke(entrypoint, ["not-implemented"]);
      expect(result.exitCode).toBe(1);
      expect(JSON.parse(result.stderr).error.code).toBe("INVALID_INPUT");
      expect(result.stdout).toBe("");
    });

    test("remote reads without a key fail with a machine-readable auth error", async () => {
      const result = await invoke(entrypoint, ["agents", "list", "--json"]);
      expect(result.exitCode).toBe(1);
      expect(JSON.parse(result.stderr)).toMatchObject({ ok: false, error: { code: "AUTH_REQUIRED" } });
      expect(result.stdout).toBe("");
    });

    test("capabilities report authoritative environment catalog and out-of-scope native Projects", async () => {
      const result = await invoke(entrypoint, ["capabilities", "--json"]);
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout)).toMatchObject({
        ok: true,
        data: { nativeProjects: { available: false }, environmentCatalog: { available: "authoritative", complete: true } },
      });
      expect(result.stderr).toBe("");
      const projects = await invoke(entrypoint, ["projects", "list", "--json"]);
      expect(projects.exitCode).toBe(1);
      expect(JSON.parse(projects.stderr).error.code).toBe("UNSUPPORTED");
    });

    test("launch and run dry-run apply v1/v2 modelRoles defaults and explicit @role flags", async () => {
      const home = mkdtempSync(join(tmpdir(), "cursor-use-cli-config-"));
      mkdirSync(join(home, ".cursor-use"));
      writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
        version: 2,
        defaultThinkingLevel: "high",
        modelRoles: {
          worker: ["grok-4.7:high"],
          flash: ["deepseek-v41-flash-1017:max"],
          default: "@worker",
          smol: "@flash",
        },
      }));
      const configured = await invoke(entrypoint, ["agents", "launch", "--scratch", "--prompt", "configured role", "--dry-run", "--json"], home);
      expect(configured.exitCode).toBe(0);
      expect(JSON.parse(configured.stdout)).toMatchObject({
        ok: true,
        data: {
          request: { model: { id: "grok-4.7" } },
          modelSelection: { requested: "@default", fromRole: true, candidates: [{ id: "grok-4.7", level: "high" }] },
        },
      });
      const smolRun = await invoke(entrypoint, ["run", "--pr", "https://github.com/example/repo/pull/42", "--push-to-ref", "--model", "@smol", "--archive-on-finish", "--prompt", "fix ci", "--dry-run", "--json"], home);
      expect(smolRun.exitCode).toBe(0);
      expect(JSON.parse(smolRun.stdout)).toMatchObject({
        ok: true,
        data: {
          request: {
            workOnCurrentBranch: true,
            repos: [{ url: "https://github.com/example/repo", prUrl: "https://github.com/example/repo/pull/42" }],
            model: { id: "deepseek-v41-flash-1017" },
          },
          lifecycle: { mode: "one-shot-run", archiveOnFinish: true },
        },
      });
    });

    test("--push-to-ref rejects mainline branches locally before any network call", async () => {
      const blocked = await invoke(entrypoint, ["run", "--repo", "https://github.com/example/repo", "--ref", "main", "--push-to-ref", "--prompt", "bad push", "--dry-run", "--json"]);
      expect(blocked.exitCode).toBe(1);
      expect(JSON.parse(blocked.stderr).error.code).toBe("INVALID_INPUT");
    });

    test("invalid user config fails before dry-run", async () => {
      const home = mkdtempSync(join(tmpdir(), "cursor-use-cli-config-"));
      mkdirSync(join(home, ".cursor-use"));
      writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({ version: 1, unsupported: true }));
      const result = await invoke(entrypoint, ["agents", "launch", "--scratch", "--prompt", "config failure", "--dry-run", "--json"], home);
      expect(result.exitCode).toBe(1);
      expect(JSON.parse(result.stderr)).toMatchObject({ ok: false, error: { code: "INVALID_CONFIG" } });
      expect(result.stdout).toBe("");
    });

    test("dry-run is offline and does not echo prompt contents", async () => {
      const result = await invoke(entrypoint, ["agents", "launch", "--scratch", "--prompt", "private test prompt", "--dry-run", "--json"]);
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout)).toMatchObject({ ok: true, data: { dryRun: true, remoteValidated: false, receiptCreated: false } });
      expect(result.stdout).not.toContain("private test prompt");
      expect(result.stderr).toBe("");
    });

    test("env dry-run surfaces snapshot git limits without combining --repo", async () => {
      const result = await invoke(entrypoint, ["agents", "launch", "--env", "common", "--prompt", "private env prompt", "--dry-run", "--json"]);
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout)).toMatchObject({
        ok: true,
        data: {
          dryRun: true,
          remoteValidated: false,
          request: { env: { type: "cloud", name: "common" } },
          git: {
            source: "named-environment-snapshot",
            repos: [],
            reposProvenance: "unavailable",
            requestIncludesRepos: false,
            promptDoesNotReplaceSnapshotRepos: true,
            envExclusiveOfRepoAndRef: true,
            authoritativeAfterLaunch: "agent.repos",
          },
        },
      });
      expect(JSON.parse(result.stdout).data.request.repos).toBeUndefined();
      expect(result.stdout).not.toContain("private env prompt");
      const combined = await invoke(entrypoint, ["agents", "launch", "--env", "common", "--repo", "https://github.com/example/repo", "--prompt", "no", "--dry-run", "--json"]);
      expect(combined.exitCode).toBe(1);
      expect(JSON.parse(combined.stderr).error.code).toBe("INVALID_INPUT");
    });

    test("envs create and update dry-run validate normalized payloads offline", async () => {
      const envCreateDry = await invoke(entrypoint, [
        "envs", "create",
        "--name", "tts",
        "--repo", "https://github.com/example/agent-kit",
        "--config", `{"install":"bash install.sh","start":"bash start.sh"}`,
        "--dry-run",
        "--json",
      ]);
      expect(envCreateDry.exitCode).toBe(0);
      expect(JSON.parse(envCreateDry.stdout)).toMatchObject({
        ok: true,
        data: {
          dryRun: true,
          remoteValidated: false,
          request: {
            owner: "personal",
            name: "tts",
            repos: [{ url: "https://github.com/example/agent-kit" }],
            parsedConfiguration: { install: "bash install.sh", start: "bash start.sh" },
          },
        },
      });
      const envUpdateDry = await invoke(entrypoint, [
        "envs", "update",
        "--name", "tts",
        "--install-timeout-minutes", "180",
        "--dry-run",
        "--json",
      ]);
      expect(envUpdateDry.exitCode).toBe(0);
      expect(JSON.parse(envUpdateDry.stdout)).toMatchObject({
        ok: true,
        data: {
          dryRun: true,
          selector: { name: "tts" },
          buildSettingsPatch: { installTimeoutMinutes: 180 },
        },
      });
    });

    test("follow-up, result, envs, stats, and vm pin/unpin/reconcile help/local modes work cleanly", async () => {
      const follow = await invoke(entrypoint, ["agents", "follow-up", "--help"]);
      expect(follow.exitCode).toBe(0);
      expect(follow.stdout).toContain("--wait");
      expect(follow.stdout.toLowerCase()).toContain("busy");
      const result = await invoke(entrypoint, ["agents", "result", "--help"]);
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toContain("emptyResult");
      const envs = await invoke(entrypoint, ["envs", "show", "--help"]);
      expect(envs.exitCode).toBe(0);
      expect(envs.stdout).toContain("--name");
      expect(envs.stdout).toContain("--id");
      const localStats = await invoke(entrypoint, ["stats", "--days", "7"]);
      expect(localStats.exitCode).toBe(0);
      expect(JSON.parse(localStats.stdout)).toMatchObject({ ok: true, data: { remoteSampled: false, local: { windowDays: 7, receiptCount: 0 } } });
      const vmHelp = await invoke(entrypoint, ["vm", "--help"]);
      expect(vmHelp.exitCode).toBe(0);
      expect(vmHelp.stdout).toContain("cluster");
      expect(vmHelp.stdout).toContain("up");
      expect(vmHelp.stdout).toContain("exec");
      expect(vmHelp.stdout).toContain("down");
      expect(vmHelp.stdout).toContain("pin");
      expect(vmHelp.stdout).toContain("unpin");
      expect(vmHelp.stdout).toContain("reconcile");

      const clusterDry = await invoke(entrypoint, [
        "vm", "cluster", "up",
        "--env", "common",
        "--prefix", "swarm",
        "--count", "3",
        "--allow-partial",
        "--pin",
        "--request-id", "dry-swarm",
        "--dry-run",
        "--json",
      ]);
      expect(clusterDry.exitCode).toBe(0);
      expect(JSON.parse(clusterDry.stdout)).toMatchObject({
        ok: true,
        data: {
          dryRun: true,
          remoteValidated: false,
          prefix: "swarm",
          requestedCount: 3,
          allowPartial: true,
          pin: true,
        },
      });
      const vmDry = await invoke(entrypoint, ["vm", "up", "--env", "common", "--name", "builder", "--label", "role=ci,region=iad", "--ttl", "2400", "--dry-run", "--json"]);
      expect(vmDry.exitCode).toBe(0);
      expect(JSON.parse(vmDry.stdout)).toMatchObject({
        ok: true,
        data: {
          dryRun: true,
          vm: {
            mode: "launch",
            ttlSeconds: 2400,
            vmName: "builder",
            labels: { role: "ci", region: "iad" },
          },
        },
      });
      const reconcileEmpty = await invoke(entrypoint, ["vm", "reconcile", "--json"]);
      expect(reconcileEmpty.exitCode).toBe(0);
      expect(JSON.parse(reconcileEmpty.stdout)).toEqual({
        ok: true,
        data: {
          activePinCount: 0,
          reconciledCount: 0,
          extendedCount: 0,
          rolledOverCount: 0,
          wokenCount: 0,
          expiredPinCount: 0,
          failedCount: 0,
          items: [],
        },
      });
      const unpinEmpty = await invoke(entrypoint, ["vm", "unpin", "--json"]);
      expect(unpinEmpty.exitCode).toBe(1);
      expect(JSON.parse(unpinEmpty.stderr)).toMatchObject({ ok: false, error: { code: "NOT_FOUND" } });
      const receiptsFiltered = await invoke(entrypoint, ["receipts", "list", "--limit", "5", "--state", "submitted"]);
      expect(receiptsFiltered.exitCode).toBe(0);
      expect(JSON.parse(receiptsFiltered.stdout)).toEqual({ ok: true, data: [] });

      const skillRaw = await invoke(entrypoint, ["skill"]);
      expect(skillRaw.exitCode).toBe(0);
      expect(skillRaw.stdout).toContain("name: cursor-use");
      expect(skillRaw.stdout).toContain("Zero-Key Stateless Data-Plane");

      const skillJson = await invoke(entrypoint, ["skill", "--json"]);
      expect(skillJson.exitCode).toBe(0);
      expect(JSON.parse(skillJson.stdout)).toMatchObject({
        ok: true,
        data: { name: "cursor-use", version },
      });

      const skillPath = await invoke(entrypoint, ["skill", "--path"]);
      expect(skillPath.exitCode).toBe(0);
      expect(skillPath.stdout.trim().endsWith("SKILL.md")).toBe(true);

      const skillHome = mkdtempSync(join(tmpdir(), "cursor-use-cli-skill-"));
      const installOut = await invoke(entrypoint, ["skill", "--install", "--json"], skillHome);
      expect(installOut.exitCode).toBe(0);
      expect(JSON.parse(installOut.stdout)).toMatchObject({
        ok: true,
        data: { action: "installed", name: "cursor-use", version },
      });

      const badFlags = await invoke(entrypoint, ["skill", "--path", "--install"]);
      expect(badFlags.exitCode).toBe(1);
      expect(JSON.parse(badFlags.stderr).error.code).toBe("INVALID_INPUT");

      const execHelp = await invoke(entrypoint, ["vm", "exec", "--help"]);
      expect(execHelp.exitCode).toBe(0);
      expect(execHelp.stdout).toContain("--stdin");
      expect(execHelp.stdout).toContain("--stdin-file");

      const clusterExecHelp = await invoke(entrypoint, ["vm", "cluster", "exec", "--help"]);
      expect(clusterExecHelp.exitCode).toBe(0);
      expect(clusterExecHelp.stdout).toContain("--stdin");
      expect(clusterExecHelp.stdout).toContain("--stdin-file");

      const conflictingStdin = await invoke(entrypoint, [
        "vm",
        "exec",
        "--stdin",
        "--stdin-file",
        "/tmp/nonexistent",
        "--command",
        "cat",
      ]);
      expect(conflictingStdin.exitCode).toBe(1);
      expect(JSON.parse(conflictingStdin.stderr).error.code).toBe("INVALID_INPUT");
    }, 15_000);
  });
}

describe("in-process Command.runWith declarative combinators (effect/cli 4.2.1)", () => {
  async function invokeInProcess(
    argv: ReadonlyArray<string>,
    options: {
      readonly configEnv?: Record<string, string>;
      readonly stdinText?: string;
      readonly homeDir?: string;
    } = {},
  ) {
    const sandbox = options.homeDir ?? mkdtempSync(join(tmpdir(), "cu-inproc-"));
    const ownsSandbox = options.homeDir === undefined;
    const prevHome = process.env.HOME;
    const prevStateDir = process.env.CURSOR_USE_STATE_DIR;
    process.env.HOME = sandbox;
    process.env.CURSOR_USE_STATE_DIR = join(sandbox, ".state");

    const capture = makeOutputCapture();
    const consoleOut: Array<string> = [];
    const mockConsole: Console.Console = {
      ...console,
      log: (...args: ReadonlyArray<unknown>) => {
        consoleOut.push(`${args.map(String).join(" ")}\n`);
      },
      error: (...args: ReadonlyArray<unknown>) => {
        consoleOut.push(`${args.map(String).join(" ")}\n`);
      },
    };

    const stdinStream = options.stdinText !== undefined
      ? Stream.fromIterable([new TextEncoder().encode(options.stdinText)])
      : Stream.empty;

    const stubVmTransport = Layer.succeed(VmTransport, {
      tailscalePeers: () =>
        Effect.fail(new Fault({ code: "TAILSCALE_UNAVAILABLE", message: "Stubbed Tailscale transport in unit test." })),
      hasLocalBinary: () => Effect.succeed(false),
      sshExec: () =>
        Effect.fail(new Fault({ code: "SSH_FAILED", message: "Stubbed SSH transport in unit test." })),
      sshInteractive: () =>
        Effect.fail(new Fault({ code: "SSH_FAILED", message: "Stubbed interactive SSH in unit test." })),
      rsyncTransfer: () =>
        Effect.fail(new Fault({ code: "SYNC_FAILED", message: "Stubbed rsync transport in unit test." })),
      scpTransfer: () =>
        Effect.fail(new Fault({ code: "SYNC_FAILED", message: "Stubbed scp transport in unit test." })),
      isInteractiveTty: () => false,
    });

    const testLayer = Layer.mergeAll(
      BunServices.layer,
      Stdio.layerTest({ stdin: stdinStream }),
      Layer.succeed(Console.Console, mockConsole),
      capture.layer,
      ConfigProvider.layer(ConfigProvider.fromUnknown(options.configEnv ?? {})),
      CursorApiLive,
      ReceiptStoreLive,
      QuotaStoreLive,
      JobStoreLive,
      PoolStoreLive,
      ArtifactDownloaderLive,
      stubVmTransport,
    );

    try {
      const exit = await Effect.runPromiseExit(runCliWithArgs(argv).pipe(Effect.provide(testLayer)));
      return {
        ok: Exit.isSuccess(exit),
        stdout: `${consoleOut.join("")}${capture.stdout.join("")}`,
        stderr: capture.stderr.join(""),
      };
    } finally {
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      if (prevStateDir === undefined) delete process.env.CURSOR_USE_STATE_DIR;
      else process.env.CURSOR_USE_STATE_DIR = prevStateDir;
      if (ownsSandbox) rmSync(sandbox, { recursive: true, force: true });
    }
  }

  test("Flag.Literals and boundedIntFlag reject invalid enums and out-of-range integers declaratively", async () => {
    const badCases: ReadonlyArray<ReadonlyArray<string>> = [
      ["agents", "launch", "--scratch", "--prompt", "hi", "--tier", "expensive", "--dry-run"],
      ["agents", "launch", "--scratch", "--prompt", "hi", "--mode", "yolo", "--dry-run"],
      ["pool", "acquire", "--env", "common", "--format", "xml", "--dry-run"],
      ["quota", "--bar", "bar9"],
      ["skill", "--section", "nonexistent"],
      ["envs", "create", "--name", "demo", "--owner", "enterprise", "--no-repos", "--empty-config", "--dry-run"],
      ["run", "--scratch", "--prompt", "hi", "--delegate-pool", "0", "--dry-run"],
      ["run", "--scratch", "--prompt", "hi", "--delegate-pool", "33", "--dry-run"],
      ["vm", "cluster", "up", "--env", "common", "--prefix", "sw", "--count", "0", "--dry-run"],
      ["vm", "cluster", "up", "--env", "common", "--prefix", "sw", "--count", "51", "--dry-run"],
      ["trace", "bc-test", "--limit", "5001"],
      ["vm", "up", "--env", "common", "--ttl", "10s", "--dry-run"],
      ["vm", "up", "--env", "common", "--label", "missing_equals", "--dry-run"],
    ];

    for (const argv of badCases) {
      const res = await invokeInProcess(argv);
      expect(res.ok).toBe(false);
      expect(res.stdout).toBe("");
      const parsed = JSON.parse(res.stderr) as { ok: boolean; error: { code: string; details?: { diagnostics?: string[] } } };
      expect(parsed.ok).toBe(false);
      expect(parsed.error.code).toBe("INVALID_INPUT");
      expect((parsed.error.details?.diagnostics?.length ?? 0) > 0).toBe(true);
    }
  });

  test("Flag.withAlias, Command.withAlias('ls'), and declarative human duration decoding work and reject duplicate conflicting aliases", async () => {
    const viaOut = await invokeInProcess([
      "run",
      "--scratch",
      "--prompt",
      "alias test",
      "--timeout",
      "25m",
      "--out",
      "/tmp/out-dir",
      "--dry-run",
    ]);
    expect(viaOut.ok).toBe(true);
    expect(JSON.parse(viaOut.stdout)).toMatchObject({
      ok: true,
      data: {
        lifecycle: {
          timeoutSeconds: 1500,
          pullArtifactsDir: "/tmp/out-dir",
        },
      },
    });

    const duplicateAliases = await invokeInProcess([
      "run",
      "--scratch",
      "--prompt",
      "dup test",
      "--out",
      "/tmp/a",
      "--pull-artifacts",
      "/tmp/b",
      "--dry-run",
    ]);
    expect(duplicateAliases.ok).toBe(false);
    expect(JSON.parse(duplicateAliases.stderr).error.code).toBe("INVALID_INPUT");

    const jobLs = await invokeInProcess(["job", "ls"]);
    expect(jobLs.ok).toBe(true);
    expect(JSON.parse(jobLs.stdout)).toMatchObject({ ok: true, data: { count: 0, items: [] } });

    const poolLs = await invokeInProcess(["pool", "ls", "--no-sync"]);
    expect(poolLs.ok).toBe(true);
    expect(JSON.parse(poolLs.stdout)).toMatchObject({ ok: true, data: { slots: [] } });
  });

  test("Flag.withFallbackConfig and GlobalFlag.Setting read ConfigProvider values and preserve local --host on vm pin", async () => {
    // 1. CURSOR_USE_POOL_ENDPOINT fallback on `job submit --delegate-pool`
    const validPoolEndpointFromEnv = await invokeInProcess(
      ["job", "submit", "--env", "common", "--cmd", "echo ok", "--delegate-pool", "2", "--dry-run"],
      { configEnv: { CURSOR_USE_POOL_ENDPOINT: "ssh://hub@100.64.0.10" } },
    );
    expect(validPoolEndpointFromEnv.ok).toBe(true);
    expect(JSON.parse(validPoolEndpointFromEnv.stdout)).toMatchObject({ ok: true, data: { dryRun: true } });

    const invalidPoolEndpointFromEnv = await invokeInProcess(
      ["job", "submit", "--env", "common", "--cmd", "echo ok", "--delegate-pool", "4", "--dry-run"],
      { configEnv: { CURSOR_USE_POOL_ENDPOINT: "http://not-an-ssh-endpoint" } },
    );
    expect(invalidPoolEndpointFromEnv.ok).toBe(false);
    expect(JSON.parse(invalidPoolEndpointFromEnv.stderr)).toMatchObject({
      ok: false,
      error: { code: "INVALID_INPUT" },
    });
    expect(invalidPoolEndpointFromEnv.stderr).toContain("http://not-an-ssh-endpoint");

    // Explicit --delegate-endpoint overrides CURSOR_USE_POOL_ENDPOINT fallback
    const withPoolEndpoint = await invokeInProcess(
      [
        "job",
        "submit",
        "--env",
        "common",
        "--cmd",
        "echo ok",
        "--delegate-pool",
        "4",
        "--delegate-endpoint",
        "ssh://hub@100.64.0.10",
        "--dry-run",
      ],
      { configEnv: { CURSOR_USE_POOL_ENDPOINT: "http://not-an-ssh-endpoint" } },
    );
    expect(withPoolEndpoint.ok).toBe(true);
    expect(JSON.parse(withPoolEndpoint.stdout)).toMatchObject({ ok: true, data: { dryRun: true } });

    // Empty CURSOR_USE_POOL_ENDPOINT="" cleanly falls through to undefined (reverse bridge default on vm up)
    const withEmptyEndpoint = await invokeInProcess(
      ["vm", "up", "--env", "common", "--delegate-pool", "2", "--dry-run"],
      { configEnv: { CURSOR_USE_POOL_ENDPOINT: "" } },
    );
    expect(withEmptyEndpoint.ok).toBe(true);
    expect(JSON.parse(withEmptyEndpoint.stdout)).toMatchObject({ ok: true, data: { dryRun: true } });

    // 2. GlobalFlag.Setting values resolved via ConfigProvider
    let observed:
      | { json: boolean; compact: boolean; local: boolean; host: string | undefined }
      | undefined;
    const probeCmd = Command.make("probe", {}, () =>
      Effect.gen(function* () {
        observed = {
          json: yield* JsonSetting,
          compact: yield* CompactSetting,
          local: yield* LocalSetting,
          host: Option.getOrUndefined(yield* HostSetting),
        };
      }),
    ).pipe(Command.withGlobalFlags(ROOT_GLOBAL_FLAGS));

    await Effect.runPromise(
      Command.runWith(probeCmd, { version })(
        ["--local", "--json"],
      ).pipe(
        Effect.provide(
          Layer.mergeAll(
            BunServices.layer,
            Stdio.layerTest({}),
            CliConfig.layer({ builtIns: BUILT_IN_GLOBAL_FLAGS }),
            ConfigProvider.layer(
              ConfigProvider.fromUnknown({
                CURSOR_USE_COMPACT: "1",
                CURSOR_USE_HOST: "ssh://controller@example.internal",
              }),
            ),
          ),
        ),
      ),
    );
    expect(observed).toEqual({
      json: true,
      compact: true,
      local: true,
      host: "ssh://controller@example.internal",
    });

    // 3. `vm pin --host <tailscale-ip>` binds to local peer flag rather than being consumed by global HostSetting
    const pinLocalHost = await invokeInProcess(
      ["vm", "pin", "--host", "100.64.0.12"],
      { configEnv: { CURSOR_USE_HOST: "ssh://controller@example.internal" } },
    );
    expect(pinLocalHost.ok).toBe(false);
    expect(JSON.parse(pinLocalHost.stderr)).toMatchObject({
      ok: false,
      error: {
        code: "TAILSCALE_UNAVAILABLE",
      },
    });
  });

  test("Stdio.layerTest drives --prompt-file -, GlobalFlag.Completions emits shell scripts, and `--` separates boolean flags from variadic argv", async () => {
    const pipedPrompt = await invokeInProcess(
      ["agents", "launch", "--scratch", "--prompt-file", "-", "--dry-run"],
      { stdinText: "in-memory stdio prompt body" },
    );
    expect(pipedPrompt.ok).toBe(true);
    expect(JSON.parse(pipedPrompt.stdout)).toMatchObject({
      ok: true,
      data: {
        dryRun: true,
        promptBytes: Buffer.byteLength("in-memory stdio prompt body", "utf8"),
      },
    });
    expect(pipedPrompt.stdout).not.toContain("in-memory stdio prompt body");

    const oversizedPrompt = await invokeInProcess(
      ["agents", "launch", "--scratch", "--prompt-file", "-", "--dry-run"],
      { stdinText: "a".repeat(512 * 1024 + 1) },
    );
    expect(oversizedPrompt.ok).toBe(false);
    expect(JSON.parse(oversizedPrompt.stderr).error.code).toBe("INVALID_INPUT");

    const zshCompletions = await invokeInProcess(["--completions", "zsh"]);
    expect(zshCompletions.ok).toBe(true);
    expect(zshCompletions.stdout).toContain("#compdef cursor-use");
    expect(zshCompletions.stderr).toBe("");

    const wizardDisabled = await invokeInProcess(["--wizard"]);
    expect(wizardDisabled.ok).toBe(false);
    expect(JSON.parse(wizardDisabled.stderr).error.code).toBe("INVALID_INPUT");

    // Without `--`, Flag.Boolean("stdin") consumes `"false"`, leaving argv empty -> INVALID_INPUT
    const withoutDashDash = await invokeInProcess(["vm", "exec", "--name", "box", "--stdin", "false"]);
    expect(withoutDashDash.ok).toBe(false);
    expect(JSON.parse(withoutDashDash.stderr).error.code).toBe("INVALID_INPUT");

    // With `--`, Flag.Boolean("stdin") is true and `argv` receives `["false"]` -> reaches VmTransport stub
    const withDashDash = await invokeInProcess(["vm", "exec", "--name", "box", "--stdin", "--", "false"]);
    expect(withDashDash.ok).toBe(false);
    expect(JSON.parse(withDashDash.stderr).error.code).toBe("TAILSCALE_UNAVAILABLE");
  });
});
