import { spawnSync } from "node:child_process";
import { hostname, userInfo } from "node:os";
import { basename } from "node:path";

const AFFINITY_SANITIZE_RE = /[^A-Za-z0-9._/-]+/g;
const VALID_AFFINITY_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/;
const OWNER_SANITIZE_RE = /[^A-Za-z0-9._:-]+/g;

export interface InferredCallerPoolContext {
  readonly affinity?: string | undefined;
  readonly purpose?: string | undefined;
  readonly ownerId?: string | undefined;
}

export function parseGitRemoteRepoSlug(rawUrl: string): string | undefined {
  const trimmed = rawUrl.trim();
  if (!trimmed) return undefined;
  let pathPart = "";
  const scpMatch = trimmed.match(/^(?:[^@/\s]+@)?[A-Za-z0-9.-]+:([A-Za-z0-9._/-]+)$/);
  if (scpMatch && !trimmed.includes("://")) {
    pathPart = scpMatch[1] ?? "";
  } else {
    try {
      const parsed = new URL(trimmed);
      pathPart = parsed.pathname.replace(/^\/+/, "");
    } catch {
      return undefined;
    }
  }
  const cleaned = pathPart.replace(/\.git$/i, "").replace(/^\/+|\/+$/g, "");
  const segments = cleaned.split("/").filter(Boolean);
  if (segments.length >= 2) {
    const slug = `${segments[segments.length - 2]}/${segments[segments.length - 1]}`
      .replace(AFFINITY_SANITIZE_RE, "-")
      .replace(/^[^A-Za-z0-9]+/, "")
      .slice(0, 128);
    return VALID_AFFINITY_RE.test(slug) ? slug : undefined;
  }
  if (segments.length === 1) {
    const slug = segments[0]!
      .replace(AFFINITY_SANITIZE_RE, "-")
      .replace(/^[^A-Za-z0-9]+/, "")
      .slice(0, 128);
    return VALID_AFFINITY_RE.test(slug) ? slug : undefined;
  }
  return undefined;
}

export function sanitizePoolPurposeText(raw?: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  const cleaned = raw
    .replace(/[\x00-\x1f\x7f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 160);
  return cleaned.length > 0 ? cleaned : undefined;
}

function defaultGitProbe(cwd: string, args: ReadonlyArray<string>, env: NodeJS.ProcessEnv): string | undefined {
  const res = spawnSync("git", [...args], {
    cwd,
    env,
    stdio: ["ignore", "pipe", "ignore"],
    timeout: 800,
    maxBuffer: 64 * 1024,
  });
  if (res.error || res.status !== 0 || !res.stdout) return undefined;
  const out = res.stdout.toString("utf8").trim();
  return out.length > 0 ? out : undefined;
}

/**
 * Zero-flag caller context inference for `cursor-use pool acquire`.
 * Extracts repository affinity (`owner/repo`), branch/workflow purpose (`repo@branch`),
 * and host/process owner attribution without requiring manual CLI flags.
 */
export function inferCallerPoolContext(options: {
  readonly cwd?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
  readonly pid?: number | undefined;
  readonly hostName?: string | undefined;
  readonly userName?: string | undefined;
  readonly gitProbe?: ((cwd: string, args: ReadonlyArray<string>) => string | undefined) | undefined;
} = {}): InferredCallerPoolContext {
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();
  const probe = options.gitProbe ?? ((dir, args) => defaultGitProbe(dir, args, env));

  let affinity: string | undefined;
  const ghRepo = env.GITHUB_REPOSITORY?.trim();
  if (ghRepo && VALID_AFFINITY_RE.test(ghRepo)) {
    affinity = ghRepo;
  }

  let gitTopLevel: string | undefined;
  let gitBranch: string | undefined;
  if (!affinity || !env.GITHUB_WORKFLOW) {
    gitTopLevel = probe(cwd, ["rev-parse", "--show-toplevel"]);
    if (gitTopLevel) {
      if (!affinity) {
        const originUrl = probe(cwd, ["config", "--get", "remote.origin.url"]);
        affinity = (originUrl ? parseGitRemoteRepoSlug(originUrl) : undefined) ?? (() => {
          const base = basename(gitTopLevel!)
            .replace(AFFINITY_SANITIZE_RE, "-")
            .replace(/^[^A-Za-z0-9]+/, "")
            .slice(0, 128);
          return VALID_AFFINITY_RE.test(base) ? base : undefined;
        })();
      }
      gitBranch = probe(cwd, ["rev-parse", "--abbrev-ref", "HEAD"]);
    }
  }

  let purpose: string | undefined;
  const ghWorkflow = env.GITHUB_WORKFLOW?.trim();
  if (ghWorkflow) {
    const ghJob = env.GITHUB_JOB?.trim();
    purpose = sanitizePoolPurposeText(
      `${affinity ? `${affinity}: ` : ""}${ghWorkflow}${ghJob ? ` (${ghJob})` : ""}`,
    );
  } else if (gitTopLevel && affinity) {
    const refLabel = gitBranch && gitBranch !== "HEAD"
      ? gitBranch
      : (probe(cwd, ["rev-parse", "--short", "HEAD"]) ?? "HEAD");
    purpose = sanitizePoolPurposeText(`${affinity}@${refLabel}`);
  }

  let ownerId: string | undefined;
  const ghRunId = env.GITHUB_RUN_ID?.trim();
  if (ghRunId && /^[0-9]+$/.test(ghRunId)) {
    const attempt = env.GITHUB_RUN_ATTEMPT?.trim();
    ownerId = `gha-${ghRunId}${attempt && /^[0-9]+$/.test(attempt) ? `-${attempt}` : ""}`.slice(0, 96);
  } else {
    const rawHost = (options.hostName ?? hostname() ?? "host").split(".")[0] || "host";
    let rawUser = options.userName ?? env.USER?.trim() ?? "";
    if (!rawUser) {
      try {
        rawUser = userInfo().username;
      } catch {
        rawUser = "user";
      }
    }
    const pidVal = options.pid ?? process.pid;
    const candidate = `${rawHost}:${rawUser}:${pidVal}`
      .replace(OWNER_SANITIZE_RE, "-")
      .replace(/^[^A-Za-z0-9]+/, "")
      .slice(0, 96);
    if (candidate.length > 0) ownerId = candidate;
  }

  return {
    ...(affinity ? { affinity } : {}),
    ...(purpose ? { purpose } : {}),
    ...(ownerId ? { ownerId } : {}),
  };
}
