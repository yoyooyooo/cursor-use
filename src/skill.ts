import { createHash, randomUUID } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { Effect } from "effect";
import { version } from "../package.json";
import embeddedSkillMarkdown from "../skills/cursor-use/SKILL.md" with { type: "text" };
import { assertInput, Fault } from "./errors.ts";

export const SKILL_NAME = "cursor-use";
export const SKILL_MARKER_FILENAME = ".cursor-use-skill.json";
const SKILL_BYTES = Buffer.byteLength(embeddedSkillMarkdown, "utf8");
const SKILL_SHA256 = createHash("sha256").update(embeddedSkillMarkdown, "utf8").digest("hex");

export interface SkillInfo {
  readonly name: string;
  readonly version: string;
  readonly sha256: string;
  readonly bytes: number;
  readonly content: string;
}

export interface SkillPathInfo {
  readonly name: string;
  readonly version: string;
  readonly sha256: string;
  readonly bytes: number;
  readonly path: string;
  readonly source: "package-tree" | "materialized-cache";
}

export interface SkillInstallResult {
  readonly action: "installed" | "updated";
  readonly name: string;
  readonly version: string;
  readonly sha256: string;
  readonly bytes: number;
  readonly destRoot: string;
  readonly targetDir: string;
  readonly skillFile: string;
  readonly forced: boolean;
}

export interface SkillUninstallResult {
  readonly action: "uninstalled" | "noop";
  readonly name: string;
  readonly removed: boolean;
  readonly destRoot: string;
  readonly targetDir: string;
  readonly forced: boolean;
}

function resolveHomeDir(): string {
  const envHome = process.env.HOME?.trim();
  return envHome && envHome.length > 0 ? envHome : homedir();
}

function expandDestDir(rawDest?: string): string {
  const home = resolveHomeDir();
  const trimmed = rawDest?.trim();
  if (!trimmed) return resolve(home, ".agents", "skills");
  if (trimmed === "~") return resolve(home);
  if (trimmed.startsWith("~/")) return resolve(home, trimmed.slice(2));
  assertInput(!trimmed.startsWith("~"), "Unsupported tilde user prefix in --dest; pass an explicit path.");
  return isAbsolute(trimmed) ? resolve(trimmed) : resolve(process.cwd(), trimmed);
}

function isVirtualBunfsPath(candidate: string): boolean {
  return candidate.startsWith("/$bunfs/") || candidate.includes("/$bunfs/") || /^[A-Za-z]:[\\/]~BUN[\\/]/i.test(candidate);
}

function tryPackageTreeSkillPath(): string | undefined {
  try {
    const candidate = fileURLToPath(new URL("../skills/cursor-use/SKILL.md", import.meta.url));
    if (isVirtualBunfsPath(candidate)) return undefined;
    const st = lstatSync(candidate, { throwIfNoEntry: false });
    if (!st || !st.isFile()) return undefined;
    const diskContent = readFileSync(candidate, "utf8");
    const diskSha = createHash("sha256").update(diskContent, "utf8").digest("hex");
    return diskSha === SKILL_SHA256 ? candidate : undefined;
  } catch {
    return undefined;
  }
}

function materializeCachedSkillFile(): string {
  const xdgCache = process.env.XDG_CACHE_HOME?.trim();
  const cacheBase = xdgCache && isAbsolute(xdgCache)
    ? xdgCache
    : join(resolveHomeDir(), ".cache");
  const skillDir = join(cacheBase, "cursor-use", "skills", `v${version}`, SKILL_NAME);
  mkdirSync(skillDir, { recursive: true, mode: 0o700 });
  const dirStat = lstatSync(skillDir, { throwIfNoEntry: false });
  if (!dirStat || dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    throw new Fault({ code: "SKILL_CACHE_UNSAFE", message: "Refusing to write cached SKILL.md through a non-directory or symlinked cache path." });
  }
  const targetFile = join(skillDir, "SKILL.md");
  const existing = lstatSync(targetFile, { throwIfNoEntry: false });
  if (existing?.isSymbolicLink()) {
    throw new Fault({ code: "SKILL_CACHE_UNSAFE", message: "Refusing to overwrite a symlinked cached SKILL.md." });
  }
  if (existing?.isFile()) {
    try {
      const curSha = createHash("sha256").update(readFileSync(targetFile, "utf8"), "utf8").digest("hex");
      if (curSha === SKILL_SHA256) return targetFile;
    } catch {
      // Rewrite below via atomic temp file.
    }
  }
  const tmpFile = join(skillDir, `.SKILL.md.tmp-${process.pid}-${randomUUID().slice(0, 8)}`);
  writeFileSync(tmpFile, embeddedSkillMarkdown, { encoding: "utf8", mode: 0o644 });
  chmodSync(tmpFile, 0o644);
  renameSync(tmpFile, targetFile);
  return targetFile;
}

function isCursorUseManagedDir(targetDir: string): boolean {
  const dirStat = lstatSync(targetDir, { throwIfNoEntry: false });
  if (!dirStat || dirStat.isSymbolicLink() || !dirStat.isDirectory()) return false;
  const markerPath = join(targetDir, SKILL_MARKER_FILENAME);
  const markerStat = lstatSync(markerPath, { throwIfNoEntry: false });
  if (!markerStat || markerStat.isSymbolicLink() || !markerStat.isFile() || markerStat.size > 16 * 1024) return false;
  try {
    const parsed = JSON.parse(readFileSync(markerPath, "utf8")) as { managedBy?: unknown; name?: unknown };
    return parsed?.managedBy === "cursor-use" && parsed?.name === SKILL_NAME;
  } catch {
    return false;
  }
}

function writeFileAtomically(targetPath: string, content: string): void {
  const existing = lstatSync(targetPath, { throwIfNoEntry: false });
  if (existing && (existing.isSymbolicLink() || existing.isDirectory())) {
    throw new Fault({ code: "SKILL_INSTALL_UNSAFE", message: "Refusing to write skill file over a symlink or directory.", details: { targetPath } });
  }
  const parent = dirname(targetPath);
  const tmpPath = join(parent, `.tmp-${process.pid}-${randomUUID().slice(0, 8)}`);
  writeFileSync(tmpPath, content, { encoding: "utf8", mode: 0o644 });
  chmodSync(tmpPath, 0o644);
  renameSync(tmpPath, targetPath);
}

export function getEmbeddedSkill(): SkillInfo {
  return {
    name: SKILL_NAME,
    version,
    sha256: SKILL_SHA256,
    bytes: SKILL_BYTES,
    content: embeddedSkillMarkdown,
  };
}

export const resolveBundledSkillPath = (): Effect.Effect<SkillPathInfo, Fault> => Effect.try({
  try: () => {
    const pkgPath = tryPackageTreeSkillPath();
    if (pkgPath) {
      return {
        name: SKILL_NAME,
        version,
        sha256: SKILL_SHA256,
        bytes: SKILL_BYTES,
        path: pkgPath,
        source: "package-tree" as const,
      };
    }
    const cachedPath = materializeCachedSkillFile();
    return {
      name: SKILL_NAME,
      version,
      sha256: SKILL_SHA256,
      bytes: SKILL_BYTES,
      path: cachedPath,
      source: "materialized-cache" as const,
    };
  },
  catch: (err) => err instanceof Fault ? err : new Fault({ code: "SKILL_PATH_FAILED", message: "Unable to materialize bundled SKILL.md path." }),
});

export const installBundledSkill = (options: { readonly dest?: string | undefined; readonly force?: boolean | undefined } = {}): Effect.Effect<SkillInstallResult, Fault> => Effect.try({
  try: () => {
    const destRoot = expandDestDir(options.dest);
    const force = Boolean(options.force);
    mkdirSync(destRoot, { recursive: true });
    const rootStat = statSync(destRoot, { throwIfNoEntry: false });
    if (!rootStat || !rootStat.isDirectory()) {
      throw new Fault({ code: "INVALID_INPUT", message: "Target --dest must be a directory.", details: { destRoot } });
    }

    const targetDir = join(destRoot, SKILL_NAME);
    const targetStat = lstatSync(targetDir, { throwIfNoEntry: false });
    let action: "installed" | "updated" = "installed";

    if (targetStat) {
      const managed = isCursorUseManagedDir(targetDir);
      if (managed) {
        action = "updated";
      } else if (!force) {
        throw new Fault({
          code: "SKILL_DEST_EXISTS",
          message: "Skill destination already exists and is not managed by cursor-use. Pass --force to replace it.",
          details: { targetDir, isSymbolicLink: targetStat.isSymbolicLink() },
        });
      } else {
        rmSync(targetDir, { recursive: true, force: true });
      }
    }

    const markerPayload = `${JSON.stringify({
      managedBy: "cursor-use",
      name: SKILL_NAME,
      version,
      sha256: SKILL_SHA256,
      bytes: SKILL_BYTES,
    }, null, 2)}\n`;

    if (action === "updated") {
      const skillFile = join(targetDir, "SKILL.md");
      const markerFile = join(targetDir, SKILL_MARKER_FILENAME);
      writeFileAtomically(skillFile, embeddedSkillMarkdown);
      writeFileAtomically(markerFile, markerPayload);
      return {
        action,
        name: SKILL_NAME,
        version,
        sha256: SKILL_SHA256,
        bytes: SKILL_BYTES,
        destRoot,
        targetDir,
        skillFile,
        forced: force,
      };
    }

    const stagingDir = join(destRoot, `.cursor-use-skill.tmp-${process.pid}-${randomUUID().slice(0, 8)}`);
    mkdirSync(stagingDir, { mode: 0o755 });
    try {
      writeFileAtomically(join(stagingDir, "SKILL.md"), embeddedSkillMarkdown);
      writeFileAtomically(join(stagingDir, SKILL_MARKER_FILENAME), markerPayload);
      renameSync(stagingDir, targetDir);
    } catch (err) {
      rmSync(stagingDir, { recursive: true, force: true });
      throw err;
    }

    return {
      action,
      name: SKILL_NAME,
      version,
      sha256: SKILL_SHA256,
      bytes: SKILL_BYTES,
      destRoot,
      targetDir,
      skillFile: join(targetDir, "SKILL.md"),
      forced: force,
    };
  },
  catch: (err) => err instanceof Fault ? err : new Fault({ code: "SKILL_INSTALL_FAILED", message: "Unable to install bundled cursor-use skill." }),
});

export const uninstallBundledSkill = (options: { readonly dest?: string | undefined; readonly force?: boolean | undefined } = {}): Effect.Effect<SkillUninstallResult, Fault> => Effect.try({
  try: () => {
    const destRoot = expandDestDir(options.dest);
    const force = Boolean(options.force);
    const targetDir = join(destRoot, SKILL_NAME);
    const targetStat = lstatSync(targetDir, { throwIfNoEntry: false });
    if (!targetStat) {
      return {
        action: "noop",
        name: SKILL_NAME,
        removed: false,
        destRoot,
        targetDir,
        forced: force,
      };
    }

    const managed = isCursorUseManagedDir(targetDir);
    if (!managed && !force) {
      throw new Fault({
        code: "SKILL_NOT_MANAGED",
        message: "Refusing to remove a skill entry not installed by cursor-use. Pass --force to remove it.",
        details: { targetDir, isSymbolicLink: targetStat.isSymbolicLink() },
      });
    }

    rmSync(targetDir, { recursive: true, force: true });
    return {
      action: "uninstalled",
      name: SKILL_NAME,
      removed: true,
      destRoot,
      targetDir,
      forced: !managed && force,
    };
  },
  catch: (err) => err instanceof Fault ? err : new Fault({ code: "SKILL_UNINSTALL_FAILED", message: "Unable to uninstall bundled cursor-use skill." }),
});
