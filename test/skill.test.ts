import { expect, test } from "bun:test";
import { cpSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Option } from "effect";
import { version } from "../package.json";
import {
  collectCommandSpecs,
  resolveCommandSpec,
  resolveSubcommandPath,
  specAcceptsFlag,
} from "../src/host/cli.ts";
import {
  getEmbeddedSkill,
  installBundledSkill,
  resolveBundledSkillPath,
  SKILL_MARKER_FILENAME,
  uninstallBundledSkill,
} from "../src/modules/skill/service.ts";

test("the shipped skill has parseable discovery metadata", async () => {
  const text = await Bun.file(new URL("../skills/cursor-use/SKILL.md", import.meta.url)).text();
  const frontmatter = text.match(/^---\n([\s\S]*?)\n---\n/)?.[1];
  expect(frontmatter).toBeDefined();
  const metadata = Bun.YAML.parse(frontmatter!) as { name: string; description: string };
  expect(metadata.name).toBe("cursor-use");
  expect(typeof metadata.description).toBe("string");
  expect(metadata.description).toContain("Cloud Agents");
  expect(metadata.description.length).toBeGreaterThan(80);
});

test("the skill matches shipped CLI contract, zero-key data plane, multi-VM mesh, and public sanitization rules", async () => {
  const text = await Bun.file(new URL("../skills/cursor-use/SKILL.md", import.meta.url)).text();
  expect(getEmbeddedSkill().content).toBe(text);
  expect(getEmbeddedSkill().version).toBe(version);
  expect(text).toContain("cursor-use skill");
  expect(text).toContain("cursor-use run");
  expect(text).toContain("agents follow-up");
  expect(text).toContain("--wait");
  expect(text).toContain("wait-then-new-request-id");
  expect(text).toContain("never queued");
  expect(text).toContain("emptyResult");
  expect(text).toContain("envs show");
  expect(text).toContain("Prompt clone URLs do not replace");
  expect(text).toContain("agent.repos");
  expect(text).toContain("modelRoles");
  expect(text).toContain("cursor-use vm");
  expect(text).toContain("vm exec");
  expect(text).toContain("vm down");
  expect(text).toContain("vm pin");
  expect(text).toContain("vm unpin");
  expect(text).toContain("vm reconcile");
  expect(text).toContain("~/.cursor-use-vm.json");
  expect(text).toContain("WAITING_FOR_BACKGROUND_WORK");
  expect(text).toContain("Zero-Key Stateless Data-Plane");
  expect(text).toContain("Multi-VM Clusters & Inter-VM Mesh");
  expect(text).toContain("vm cluster up");
  expect(text).toContain("vm cluster exec");
  expect(text).toContain("vm cluster down");
  expect(text).toContain("CURSOR_VM_PEERS");
  expect(text).toContain("Data-plane routing & swarm topologies");
  expect(text).toContain("East-West vs. North-South Data Plane");
  expect(text).toContain("Autonomous Cloud Master + Pure-Compute Peer Swarm");
  expect(text).toContain("sshUsers");
  expect(text).toContain("--detach");
  expect(text).toContain("2 GiB");
  expect(text).toContain("cursor-use quota");
  expect(text).toContain("artifacts bundle push");
  expect(text).toContain("artifacts bundle pull");
  expect(text).toContain("QUOTA_EXHAUSTED");

  // Full tracked-repository public desensitization gate across src/, test/, skills/, docs/, and root manifests
  const repoRoot = new URL("../", import.meta.url).pathname;
  const ls = Bun.spawnSync(["git", "ls-files"], { cwd: repoRoot, stdout: "pipe", stderr: "pipe" });
  expect(ls.exitCode).toBe(0);
  const trackedFiles = new TextDecoder().decode(ls.stdout).split("\n").map((s) => s.trim()).filter(Boolean);
  expect(trackedFiles.length).toBeGreaterThan(20);
  const forbiddenTokens = [
    ["mag", "pie"].join(""),
    ["tail", "9146e0"].join(""),
    ["dev", "Space"].join(""),
    ["ntn-", "skills"].join(""),
    ["phy", "jjy"].join(""),
    ["imi", "le"].join(""),
    ["100.126", ".6.125"].join(""),
  ];
  for (const relPath of trackedFiles) {
    const fileText = readFileSync(join(repoRoot, relPath), "utf8");
    for (const tok of forbiddenTokens) {
      expect(fileText.toLowerCase().includes(tok.toLowerCase())).toBe(false);
    }
  }

  // Wave 1B desensitization gate across src/, skills/, README*, and docs/
  const blacklistRe = new RegExp(
    `\\b(agent-kit|cursor-ephemeral|OMP|Dagu|${["mag", "pie-us"].join("")}|${["phy", "jjy"].join("")})\\b|ops\\/hosts|\\bcommon\\s*\\|\\s*tts\\b|common,\\s*tts,\\s*env-macos`,
    "i",
  );
  const scopedFiles = trackedFiles.filter((p) =>
    p.startsWith("src/") || p.startsWith("skills/") || p.startsWith("docs/") || /^README/i.test(p),
  );
  const violations: string[] = [];
  for (const relPath of scopedFiles) {
    const fileText = readFileSync(join(repoRoot, relPath), "utf8");
    const match = fileText.match(blacklistRe);
    if (match) violations.push(`${relPath}: ${match[0]}`);
  }
  expect(violations).toEqual([]);
});

test("installBundledSkill and uninstallBundledSkill protect unmanaged dirs and external symlinks unless --force is passed", async () => {
  const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-skill-unit-"));
  try {
    const dest = join(sandbox, "skills");

    const pathInfo = await Effect.runPromise(resolveBundledSkillPath());
    expect(existsSync(pathInfo.path)).toBe(true);
    expect(readFileSync(pathInfo.path, "utf8")).toBe(getEmbeddedSkill().content);

    const first = await Effect.runPromise(installBundledSkill({ dest }));
    expect(first.action).toBe("installed");
    expect(readFileSync(first.skillFile, "utf8")).toBe(getEmbeddedSkill().content);
    expect(existsSync(join(first.targetDir, SKILL_MARKER_FILENAME))).toBe(true);

    const second = await Effect.runPromise(installBundledSkill({ dest }));
    expect(second.action).toBe("updated");

    const removed = await Effect.runPromise(uninstallBundledSkill({ dest }));
    expect(removed.action).toBe("uninstalled");
    expect(removed.removed).toBe(true);
    expect(existsSync(first.targetDir)).toBe(false);

    const noop = await Effect.runPromise(uninstallBundledSkill({ dest }));
    expect(noop.action).toBe("noop");
    expect(noop.removed).toBe(false);

    // Foreign symlink (e.g. managed by external skill manager) must not be clobbered without --force.
    const externalStoreDir = join(sandbox, "external-store");
    mkdirSync(externalStoreDir, { recursive: true });
    const externalSkillMd = join(externalStoreDir, "SKILL.md");
    writeFileSync(externalSkillMd, "# external managed\n");
    symlinkSync(externalStoreDir, join(dest, "cursor-use"));

    await expect(Effect.runPromise(installBundledSkill({ dest }))).rejects.toMatchObject({ code: "SKILL_DEST_EXISTS" });
    await expect(Effect.runPromise(uninstallBundledSkill({ dest }))).rejects.toMatchObject({ code: "SKILL_NOT_MANAGED" });
    expect(readFileSync(externalSkillMd, "utf8")).toBe("# external managed\n");

    // --force replaces only the symlink itself without mutating the external store target!
    const forced = await Effect.runPromise(installBundledSkill({ dest, force: true }));
    expect(forced.action).toBe("installed");
    expect(forced.forced).toBe(true);
    expect(lstatSync(forced.targetDir).isSymbolicLink()).toBe(false);
    expect(readFileSync(externalSkillMd, "utf8")).toBe("# external managed\n");
    expect(readFileSync(forced.skillFile, "utf8")).toBe(getEmbeddedSkill().content);
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
});

test("standalone bun build --compile binary embeds SKILL.md and materializes a real filesystem --path outside /$bunfs", () => {
  const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-compiled-skill-"));
  try {
    const binPath = join(sandbox, "cursor-use-standalone");
    const homeDir = join(sandbox, "home");
    mkdirSync(homeDir, { recursive: true });

    const compile = Bun.spawnSync([
      process.execPath,
      "build",
      "--compile",
      new URL("../src/main.ts", import.meta.url).pathname,
      "--outfile",
      binPath,
    ], { stdout: "pipe", stderr: "pipe" });
    expect(compile.exitCode).toBe(0);

    const showRun = Bun.spawnSync([binPath, "skill"], {
      cwd: sandbox,
      env: { HOME: homeDir, PATH: "/usr/bin:/bin", NO_COLOR: "1" },
      stdout: "pipe",
      stderr: "pipe",
    });
    expect(showRun.exitCode).toBe(0);
    expect(new TextDecoder().decode(showRun.stdout)).toBe(getEmbeddedSkill().content);

    const pathRun = Bun.spawnSync([binPath, "skill", "--path", "--json"], {
      cwd: sandbox,
      env: { HOME: homeDir, PATH: "/usr/bin:/bin", NO_COLOR: "1" },
      stdout: "pipe",
      stderr: "pipe",
    });
    expect(pathRun.exitCode).toBe(0);
    const parsed = JSON.parse(new TextDecoder().decode(pathRun.stdout)) as {
      ok: boolean;
      data: { path: string; source: string; version: string };
    };
    expect(parsed.ok).toBe(true);
    expect(parsed.data.source).toBe("materialized-cache");
    expect(parsed.data.path.includes("/$bunfs/")).toBe(false);
    expect(existsSync(parsed.data.path)).toBe(true);
    expect(readFileSync(parsed.data.path, "utf8")).toBe(getEmbeddedSkill().content);
  } finally {
    rmSync(sandbox, { recursive: true, force: true });
  }
});

test("both src/main.ts and bundled dist/main.js resolve package-tree skill path without falling back to cache", () => {
  const repoRoot = realpathSync(new URL("../", import.meta.url).pathname);
  const sandboxHome = realpathSync(mkdtempSync(join(tmpdir(), "cu-skill-pkgtree-")));
  try {
    const stagedPkg = join(sandboxHome, "pkg");
    mkdirSync(join(stagedPkg, "dist"), { recursive: true });
    cpSync(join(repoRoot, "skills"), join(stagedPkg, "skills"), { recursive: true });
    const buildRes = Bun.spawnSync([
      process.execPath,
      "build",
      join(repoRoot, "src/main.ts"),
      "--target=bun",
      "--outdir",
      join(stagedPkg, "dist"),
    ], {
      cwd: repoRoot,
      stdout: "pipe",
      stderr: "pipe",
    });
    expect(buildRes.exitCode).toBe(0);

    const cases = [
      { entry: join(repoRoot, "src/main.ts"), expectedRoot: repoRoot },
      { entry: join(stagedPkg, "dist/main.js"), expectedRoot: stagedPkg },
    ] as const;
    for (const { entry, expectedRoot } of cases) {
      const run = Bun.spawnSync([process.execPath, entry, "skill", "--path", "--json"], {
        cwd: sandboxHome,
        env: { HOME: sandboxHome, PATH: "/usr/bin:/bin", NO_COLOR: "1" },
        stdout: "pipe",
        stderr: "pipe",
      });
      expect(run.exitCode).toBe(0);
      const parsed = JSON.parse(new TextDecoder().decode(run.stdout)) as {
        ok: boolean;
        data: { path: string; referencesDir: string; source: string };
      };
      expect(parsed.ok).toBe(true);
      expect(parsed.data.source).toBe("package-tree");
      expect(parsed.data.path).toBe(join(expectedRoot, "skills/cursor-use/SKILL.md"));
      expect(parsed.data.referencesDir).toBe(join(expectedRoot, "skills/cursor-use/references"));
    }
  } finally {
    rmSync(sandboxHome, { recursive: true, force: true });
  }
});

test("CommandSpec introspection matches shipped SKILL.md and reference command/flag contracts with zero drift", () => {
  const specs = collectCommandSpecs();
  expect(specs.length).toBeGreaterThanOrEqual(80);

  // Every command spec must expose built-in help/version/completions and GlobalFlag.Setting flags without wizard
  for (const spec of specs) {
    expect(specAcceptsFlag(spec, "--help")).toBe(true);
    expect(specAcceptsFlag(spec, "--version")).toBe(true);
    expect(specAcceptsFlag(spec, "--completions")).toBe(true);
    expect(specAcceptsFlag(spec, "--json")).toBe(true);
    expect(specAcceptsFlag(spec, "--compact")).toBe(true);
    expect(specAcceptsFlag(spec, "--local")).toBe(true);
    expect(specAcceptsFlag(spec, "--host")).toBe(true);
    expect(specAcceptsFlag(spec, "--wizard")).toBe(false);
  }

  // Verify Config fallbacks on global settings and --delegate-endpoint
  const rootSpec = Option.getOrThrow(resolveCommandSpec(["cursor-use"]));
  const compactFlag = rootSpec.flags.find((f) => f.name === "compact" && f.scope._tag === "Global");
  const hostFlag = rootSpec.flags.find((f) => f.name === "host" && f.scope._tag === "Global");
  expect(compactFlag?.fallbacks.some((fb) => fb._tag === "Config")).toBe(true);
  expect(hostFlag?.fallbacks.some((fb) => fb._tag === "Config")).toBe(true);

  for (const path of [
    ["cursor-use", "run"],
    ["cursor-use", "job", "submit"],
    ["cursor-use", "pool", "acquire"],
    ["cursor-use", "vm", "up"],
  ]) {
    const spec = Option.getOrThrow(resolveCommandSpec(path));
    const endpointFlag = spec.flags.find((f) => f.name === "delegate-endpoint");
    expect(endpointFlag?.fallbacks.some((fb) => fb._tag === "Config")).toBe(true);
  }

  // Subcommand aliases (`job ls` -> `job list`, `pool ls` -> `pool status`)
  expect(Option.getOrThrow(resolveSubcommandPath(["job", "ls"])).path).toEqual(["cursor-use", "job", "list"]);
  expect(Option.getOrThrow(resolveSubcommandPath(["pool", "ls"])).path).toEqual(["cursor-use", "pool", "status"]);

  // Normalized --out and --cmd aliases documented in SKILL.md
  for (const outCmd of [["run"], ["job", "pull"], ["artifacts", "download"], ["artifacts", "bundle", "pull"], ["vm", "down"]]) {
    const spec = Option.getOrThrow(resolveSubcommandPath(outCmd));
    expect(specAcceptsFlag(spec, "--out")).toBe(true);
  }
  for (const cmdAliasTarget of [["vm", "exec"], ["vm", "cluster", "exec"], ["job", "submit"]]) {
    const spec = Option.getOrThrow(resolveSubcommandPath(cmdAliasTarget));
    expect(specAcceptsFlag(spec, "--cmd")).toBe(true);
    expect(specAcceptsFlag(spec, "--command")).toBe(true);
  }

  // Every `cursor-use ...` command and `--flag` across SKILL.md and references/*.md must resolve in CommandSpec
  const skillRoot = new URL("../skills/cursor-use/", import.meta.url).pathname;
  const mdFiles = [
    join(skillRoot, "SKILL.md"),
    join(skillRoot, "references/vm-pool.md"),
    join(skillRoot, "references/jobs-artifacts.md"),
    join(skillRoot, "references/envs-models.md"),
    join(skillRoot, "references/recovery.md"),
  ];
  let verifiedCommands = 0;
  let verifiedFlags = 0;
  const drift: Array<string> = [];

  for (const mdFile of mdFiles) {
    const md = readFileSync(mdFile, "utf8");
    for (const match of md.matchAll(/`cursor-use\s+([^`\n]+)`|^cursor-use\s+([^\n#]+)/gm)) {
      const raw = (match[1] ?? match[2] ?? "").trim();
      const rawTokens = raw.split(/\s+/);
      const subTokens: Array<string> = [];
      let idx = 0;
      while (idx < rawTokens.length) {
        const tok = rawTokens[idx]!;
        if (tok === "--host" && idx + 1 < rawTokens.length) {
          idx += 2;
          continue;
        }
        if (tok === "--local" || tok === "--json" || tok === "--compact") {
          idx += 1;
          continue;
        }
        if (
          tok.startsWith("-")
          || tok.startsWith("<")
          || tok.startsWith("[")
          || tok.includes("/")
          || tok.includes("|")
          || tok.includes("$")
          || tok === "..."
        ) {
          break;
        }
        subTokens.push(tok);
        idx += 1;
        if (Option.isNone(resolveSubcommandPath(subTokens))) {
          subTokens.pop();
          idx -= 1;
          break;
        }
      }
      if (subTokens.length === 0) continue;
      const specOpt = resolveSubcommandPath(subTokens);
      if (Option.isNone(specOpt)) {
        drift.push(`${mdFile}: unknown command "${subTokens.join(" ")}" in "${raw}"`);
        continue;
      }
      verifiedCommands += 1;
      const spec = specOpt.value;
      for (let j = idx; j < rawTokens.length; j += 1) {
        const tok = rawTokens[j]!;
        if (tok === "--") break;
        if (tok.startsWith("--") && /^--[a-z][a-z0-9-]*(?:=|$)/.test(tok)) {
          const flagName = tok.split("=")[0]!;
          verifiedFlags += 1;
          if (!specAcceptsFlag(spec, flagName)) {
            drift.push(`${mdFile}: ${spec.path.join(" ")} rejects ${flagName} in "${raw}"`);
          }
        }
      }
    }
  }

  expect(drift).toEqual([]);
  expect(verifiedCommands).toBeGreaterThanOrEqual(70);
  expect(verifiedFlags).toBeGreaterThanOrEqual(130);
});
