import { describe, expect, test } from "bun:test";
import { fileURLToPath } from "node:url";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { version } from "../package.json";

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
