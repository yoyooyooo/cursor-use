// @ts-check
import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  appendFileSync,
  closeSync,
  createReadStream,
  createWriteStream,
  existsSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createConnection } from "node:net";
import { homedir, tmpdir } from "node:os";
import { dirname, join, posix, relative, resolve, sep } from "node:path";

const CARGO_BURST_PY_B64 = readFileSync(new URL("./cargo_burst.py", import.meta.url)).toString("base64");

export class BurstError extends Error {
  /**
   * @param {string} code
   * @param {string} [message]
   */
  constructor(code, message) {
    super(message ? `${code}: ${message}` : code);
    this.name = "BurstError";
    this.code = code;
  }
}

/**
 * Inspect archive magic bytes (`0x28 0xB5 0x2F 0xFD` for zstd; fallback to gzip).
 * @param {string} archiveFile
 * @returns {"zstd" | "gzip"}
 */
export function detectArchiveCompression(archiveFile) {
  let fd = -1;
  try {
    fd = openSync(archiveFile, "r");
    const magic = Buffer.alloc(4);
    const bytesRead = readSync(fd, magic, 0, 4, 0);
    if (
      bytesRead === 4 &&
      magic[0] === 0x28 &&
      magic[1] === 0xb5 &&
      magic[2] === 0x2f &&
      magic[3] === 0xfd
    ) {
      return "zstd";
    }
  } catch {
    // fall back to gzip
  } finally {
    if (fd >= 0) {
      try {
        closeSync(fd);
      } catch {
        // ignore
      }
    }
  }
  return "gzip";
}

/**
 * @param {string} name
 * @param {string} [fallback]
 * @param {NodeJS.ProcessEnv} [env]
 */
export function getInput(name, fallback = "", env = process.env) {
  const exactKey = `INPUT_${name.replace(/ /g, "_").toUpperCase()}`;
  const underKey = `INPUT_${name.replace(/[- ]/g, "_").toUpperCase()}`;
  const raw = env[exactKey] ?? env[underKey];
  if (typeof raw !== "string") return fallback;
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : fallback;
}

/**
 * @param {string | undefined} filePath
 * @param {string} key
 * @param {string} value
 */
function appendCommandFile(filePath, key, value) {
  if (!filePath) return;
  const delim = `ghadelim_${randomUUID().replace(/-/g, "")}`;
  appendFileSync(filePath, `${key}<<${delim}\n${value}\n${delim}\n`, "utf8");
}

/**
 * @param {string} key
 * @param {string} value
 * @param {NodeJS.ProcessEnv} [env]
 */
export function saveState(key, value, env = process.env) {
  if (env.GITHUB_STATE) {
    appendCommandFile(env.GITHUB_STATE, key, value);
  }
}

/**
 * @param {string} key
 * @param {NodeJS.ProcessEnv} [env]
 */
export function getState(key, env = process.env) {
  return env[`STATE_${key}`] ?? "";
}

/**
 * @param {string} key
 * @param {string | number} value
 * @param {NodeJS.ProcessEnv} [env]
 */
export function setOutput(key, value, env = process.env) {
  if (env.GITHUB_OUTPUT) {
    appendCommandFile(env.GITHUB_OUTPUT, key, String(value));
  }
}

/**
 * @param {string} markdown
 * @param {NodeJS.ProcessEnv} [env]
 */
export function appendStepSummary(markdown, env = process.env) {
  if (env.GITHUB_STEP_SUMMARY) {
    appendFileSync(env.GITHUB_STEP_SUMMARY, `${markdown}\n`, "utf8");
  }
}

/**
 * @param {NodeJS.ProcessEnv} [env]
 */
export function buildOwnerId(env = process.env) {
  const rawRun = (env.GITHUB_RUN_ID || String(Date.now())).replace(/[^0-9]/g, "");
  const runDigits = (rawRun || "1").slice(0, 18);
  const rawAttempt = (env.GITHUB_RUN_ATTEMPT || "1").replace(/[^0-9]/g, "");
  const attemptDigits = (rawAttempt || "1").slice(0, 3);
  const nonce = randomBytes(4).toString("hex");
  return `ci-${runDigits}-${attemptDigits}-${nonce}`;
}

/**
 * @param {string} ownerId
 * @param {string} [baseTmp]
 */
export function localCleanupManifestPath(ownerId, baseTmp = tmpdir()) {
  return join(baseTmp, `cb-cleanup-${ownerId}.json`);
}

/**
 * @param {string} socketPath
 * @param {string} verb
 * @param {Record<string, unknown>} params
 * @param {string} idempotencyKey
 * @param {number} [timeoutMs]
 * @param {AbortSignal} [signal]
 * @returns {Promise<Record<string, any>>}
 */
export function udsBrokerRpc(socketPath, verb, params, idempotencyKey, timeoutMs = 430_000, signal) {
  return new Promise((resolvePromise, rejectPromise) => {
    if (signal?.aborted) {
      rejectPromise(new BurstError("BROKER_ABORTED", `${verb} aborted`));
      return;
    }
    let settled = false;
    let buffer = "";
    const client = createConnection(socketPath);
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      client.destroy();
      rejectPromise(new BurstError("BROKER_TIMEOUT", `${verb} timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    const onAbort = () => {
      finish(new BurstError("BROKER_ABORTED", `${verb} aborted`), null);
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    const finish = (/** @type {Error | null} */ err, /** @type {Record<string, any> | null} */ res) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      client.destroy();
      if (err) rejectPromise(err);
      else resolvePromise(res ?? { ok: false, code: "EMPTY_RESPONSE" });
    };

    client.on("error", err => {
      finish(new BurstError("BROKER_CONNECT_ERROR", err.message), null);
    });

    client.on("connect", () => {
      const payload = JSON.stringify({ v: 1, verb, idempotencyKey, params }) + "\n";
      client.write(payload);
    });

    client.on("data", chunk => {
      buffer += chunk.toString("utf8");
      const nl = buffer.indexOf("\n");
      if (nl !== -1) {
        const line = buffer.slice(0, nl).trim();
        try {
          finish(null, JSON.parse(line));
        } catch (err) {
          finish(new BurstError("BROKER_INVALID_JSON", String(err)), null);
        }
      }
    });

    client.on("end", () => {
      if (!settled) {
        const line = buffer.trim();
        if (line) {
          try {
            finish(null, JSON.parse(line));
            return;
          } catch {
            // fall through
          }
        }
        finish(new BurstError("BROKER_EOF", "Socket closed before response newline"), null);
      }
    });
  });
}

/**
 * @param {string} cmd
 * @param {string[]} args
 * @param {{ cwd?: string; env?: NodeJS.ProcessEnv; stdinBytes?: Buffer | null; stdinFile?: string; activeProcs?: Set<import("node:child_process").ChildProcess>; timeoutMs?: number; signal?: AbortSignal }} [opts]
 * @returns {Promise<{ code: number; stdout: string; stderr: string }>}
 */
export function runSubprocess(cmd, args, opts = {}) {
  return new Promise((resolvePromise, rejectPromise) => {
    if (opts.signal?.aborted) {
      rejectPromise(new BurstError("SUBPROCESS_ABORTED", `${cmd} aborted`));
      return;
    }
    const child = spawn(cmd, args, {
      cwd: opts.cwd,
      env: opts.env ?? process.env,
      stdio: ["pipe", "pipe", "pipe"],
    });
    opts.activeProcs?.add(child);
    /** @type {Buffer[]} */
    const outChunks = [];
    /** @type {Buffer[]} */
    const errChunks = [];
    let timer = null;
    if (opts.timeoutMs && opts.timeoutMs > 0) {
      timer = setTimeout(() => {
        child.kill("SIGTERM");
      }, opts.timeoutMs);
    }
    const onAbort = () => {
      child.kill("SIGTERM");
    };
    opts.signal?.addEventListener("abort", onAbort, { once: true });
    child.stdin.on("error", () => {});
    child.stdout.on("data", c => outChunks.push(Buffer.from(c)));
    child.stderr.on("data", c => errChunks.push(Buffer.from(c)));
    child.on("error", err => {
      if (timer) clearTimeout(timer);
      opts.signal?.removeEventListener("abort", onAbort);
      opts.activeProcs?.delete(child);
      rejectPromise(err);
    });
    child.on("close", code => {
      if (timer) clearTimeout(timer);
      opts.signal?.removeEventListener("abort", onAbort);
      opts.activeProcs?.delete(child);
      if (opts.signal?.aborted) {
        rejectPromise(new BurstError("SUBPROCESS_ABORTED", `${cmd} aborted`));
        return;
      }
      resolvePromise({
        code: code ?? 1,
        stdout: Buffer.concat(outChunks).toString("utf8"),
        stderr: Buffer.concat(errChunks).toString("utf8"),
      });
    });
    if (opts.stdinFile) {
      const rs = createReadStream(opts.stdinFile);
      rs.on("error", err => {
        child.kill("SIGTERM");
        rejectPromise(err);
      });
      rs.pipe(child.stdin);
    } else if (opts.stdinBytes && opts.stdinBytes.length > 0) {
      child.stdin.end(opts.stdinBytes);
    } else {
      child.stdin.end();
    }
  });
}

/**
 * @param {string} text
 */
function parseLastJsonObject(text) {
  const trimmed = text.trim();
  if (!trimmed) return null;
  try {
    return JSON.parse(trimmed);
  } catch {
    const lines = trimmed.split(/\r?\n/).reverse();
    for (const line of lines) {
      const s = line.trim();
      if (!s) continue;
      try {
        return JSON.parse(s);
      } catch {
        continue;
      }
    }
  }
  return null;
}

/**
 * @param {{ brokerSocket?: string; cursorUseBin?: string; env?: NodeJS.ProcessEnv; activeProcs?: Set<import("node:child_process").ChildProcess> }} opts
 */
export function createPoolProvider(opts = {}) {
  const env = opts.env ?? process.env;
  const candidateSock = (opts.brokerSocket || env.CURSOR_USE_BROKER_SOCK || "").trim();
  if (candidateSock && existsSync(candidateSock)) {
    return {
      mode: /** @type {const} */ ("uds-broker"),
      socketPath: candidateSock,
      /** @param {string} envName */
      async status(envName) {
        const key = `st-${Date.now()}-${randomBytes(3).toString("hex")}`;
        const res = await udsBrokerRpc(candidateSock, "vm_pool.status", {}, key, 15_000);
        if (!res.ok) {
          return { hotIdleCount: 0, availableQuota: 8 };
        }
        const slots = Array.isArray(res.slots) ? res.slots : [];
        const hotIdleCount = slots.filter(
          s => s && s.env === envName && (s.state === "hot-idle" || s.state === "HOT_IDLE")
        ).length;
        const quota = res.ciQuota || {};
        const avail =
          envName === "env-macos" && typeof quota.availableMacosSlots === "number"
            ? quota.availableMacosSlots
            : typeof quota.availableSlots === "number"
              ? quota.availableSlots
              : 12;
        return { hotIdleCount, availableQuota: Math.max(0, avail) };
      },
      /**
       * @param {{ envName: string; count: number; ttlSec: number; keepWarm: string; priority: string; ownerId: string; requestId: string; allowPartial: boolean; runnerPid?: number; affinity?: string; purpose?: string; signal?: AbortSignal }} req
       */
      async acquire(req) {
        const baseParams = {
          env: req.envName,
          count: req.count,
          ttlSec: req.ttlSec,
          keepWarm: req.keepWarm,
          priority: req.priority,
          ownerId: req.ownerId,
          requestId: req.requestId,
          allowPartial: req.allowPartial,
          ...(req.runnerPid ? { runnerPid: req.runnerPid } : {}),
        };
        const params = {
          ...baseParams,
          ...(req.affinity ? { affinity: req.affinity } : {}),
          ...(req.purpose ? { purpose: req.purpose } : {}),
        };
        let res = await udsBrokerRpc(candidateSock, "vm_pool.acquire", params, req.requestId, 430_000, req.signal);
        if (
          !res.ok &&
          req.purpose &&
          (res.code === "UNKNOWN_FIELD" || res.code === "UNKNOWN_PARAM" || res.code === "INVALID_PARAMS")
        ) {
          const affOnly = {
            ...baseParams,
            ...(req.affinity ? { affinity: req.affinity } : {}),
          };
          res = await udsBrokerRpc(candidateSock, "vm_pool.acquire", affOnly, `${req.requestId}-np`, 430_000, req.signal);
        }
        if (
          !res.ok &&
          req.affinity &&
          (res.code === "UNKNOWN_FIELD" || res.code === "UNKNOWN_PARAM" || res.code === "INVALID_PARAMS")
        ) {
          res = await udsBrokerRpc(candidateSock, "vm_pool.acquire", baseParams, `${req.requestId}-na`, 430_000, req.signal);
        }
        if (!res.ok) {
          throw new BurstError(String(res.code || "POOL_ACQUIRE_FAILED"), res.detail);
        }
        const slots = Array.isArray(res.slots)
          ? res.slots
          : Array.isArray(res.data?.slots)
            ? res.data.slots
            : [];
        return slots.map((/** @type {any} */ s) => ({
          slotId: String(s.slotId || ""),
          leaseId: String(s.leaseId || ""),
          vmName: String(s.vmName || s.slotId || "vm"),
          envName: String(s.envName || req.envName),
          host: String(s.tailscaleHost || s.host || ""),
          sshUser: String(s.sshUser || (req.envName === "env-macos" ? "lume" : "ubuntu")),
        }));
      },
      /** @param {{ leaseId: string; ttlSec: number }} req */
      async renew(req) {
        const key = `ren-${req.leaseId.slice(0, 24)}-${Date.now()}`;
        const res = await udsBrokerRpc(
          candidateSock,
          "vm_pool.renew",
          { leaseId: req.leaseId, ttlSec: req.ttlSec },
          key,
          30_000
        );
        if (!res.ok) {
          throw new BurstError(String(res.code || "POOL_RENEW_FAILED"), res.detail);
        }
        return res;
      },
      /** @param {{ leaseId: string; ownerId: string; keepWarm: string }} req */
      async releaseLease(req) {
        const key = `rel-l-${req.leaseId.slice(0, 24)}-${Date.now()}`;
        return udsBrokerRpc(
          candidateSock,
          "vm_pool.release",
          { leaseId: req.leaseId, ownerId: req.ownerId, keepWarm: req.keepWarm },
          key,
          45_000
        );
      },
      /** @param {{ ownerId: string; keepWarm: string }} req */
      async releaseOwner(req) {
        const key = `rel-o-${req.ownerId.slice(0, 32)}-${Date.now()}`;
        return udsBrokerRpc(
          candidateSock,
          "vm_pool.release",
          { ownerId: req.ownerId, keepWarm: req.keepWarm },
          key,
          60_000
        );
      },
    };
  }

  const bin = opts.cursorUseBin || env.CURSOR_USE_BIN || "cursor-use";
  return {
    mode: /** @type {const} */ ("direct-cli"),
    socketPath: "",
    /** @param {string} envName */
    async status(envName) {
      const res = await runSubprocess(bin, ["pool", "status", "--no-sync", "--json"], {
        env,
        activeProcs: opts.activeProcs,
        timeoutMs: 15_000,
      });
      const doc = parseLastJsonObject(res.stdout);
      const rawSlots = Array.isArray(doc?.data?.slots)
        ? doc.data.slots
        : Array.isArray(doc?.slots)
          ? doc.slots
          : [];
      const hotIdleCount = rawSlots.filter(
        (/** @type {any} */ s) =>
          s &&
          (s.envName === envName || s.env === envName) &&
          ["HOT_IDLE", "IDLE_WARM", "hot-idle"].includes(String(s.state))
      ).length;
      return { hotIdleCount, availableQuota: 12 };
    },
    /**
     * @param {{ envName: string; count: number; ttlSec: number; keepWarm: string; priority: string; ownerId: string; requestId: string; allowPartial: boolean; affinity?: string; purpose?: string; signal?: AbortSignal }} req
     */
    async acquire(req) {
      const minCount = req.allowPartial ? 1 : req.count;
      const baseArgs = [
        "pool",
        "acquire",
        "--env",
        req.envName,
        "--min",
        String(minCount),
        "--max",
        String(req.count),
        "--ttl",
        String(req.ttlSec),
        "--keep-warm",
        req.keepWarm,
        "--tier",
        "cheap",
        "--priority",
        req.priority,
        "--owner-id",
        req.ownerId,
        "--request-id",
        req.requestId,
        "--format",
        "json",
      ];
      const affArgs = req.affinity ? [...baseArgs, "--affinity", req.affinity] : baseArgs;
      const args = req.purpose ? [...affArgs, "--purpose", req.purpose] : affArgs;
      let res = await runSubprocess(bin, args, {
        env,
        activeProcs: opts.activeProcs,
        timeoutMs: 430_000,
        signal: req.signal,
      });
      if (
        res.code !== 0 &&
        req.purpose &&
        /unknown (?:option|flag)|--purpose/i.test(`${res.stderr}\n${res.stdout}`)
      ) {
        res = await runSubprocess(bin, affArgs, {
          env,
          activeProcs: opts.activeProcs,
          timeoutMs: 430_000,
          signal: req.signal,
        });
      }
      if (
        res.code !== 0 &&
        req.affinity &&
        /unknown (?:option|flag)|--affinity/i.test(`${res.stderr}\n${res.stdout}`)
      ) {
        res = await runSubprocess(bin, baseArgs, {
          env,
          activeProcs: opts.activeProcs,
          timeoutMs: 430_000,
          signal: req.signal,
        });
      }
      const doc = parseLastJsonObject(res.stdout);
      if (res.code !== 0 || !doc || doc.ok === false) {
        throw new BurstError(
          String(doc?.code || doc?.error?.code || "CLI_POOL_ACQUIRE_FAILED"),
          res.stderr.trim() || res.stdout.trim()
        );
      }
      const slots = Array.isArray(doc?.data?.slots)
        ? doc.data.slots
        : Array.isArray(doc?.slots)
          ? doc.slots
          : [];
      return slots.map((/** @type {any} */ s) => ({
        slotId: String(s.slotId || ""),
        leaseId: String(s.leaseId || ""),
        vmName: String(s.vmName || s.slotId || "vm"),
        envName: String(s.envName || req.envName),
        host: String(s.tailscaleHost || s.host || ""),
        sshUser: String(s.sshUser || (req.envName === "env-macos" ? "lume" : "ubuntu")),
      }));
    },
    /** @param {{ leaseId: string; ttlSec: number }} req */
    async renew(req) {
      const res = await runSubprocess(
        bin,
        ["pool", "renew", "--lease-id", req.leaseId, "--ttl", String(req.ttlSec), "--json"],
        { env, activeProcs: opts.activeProcs, timeoutMs: 30_000 }
      );
      if (res.code !== 0) {
        throw new BurstError("CLI_POOL_RENEW_FAILED", res.stderr.trim());
      }
      return parseLastJsonObject(res.stdout) ?? { ok: true };
    },
    /** @param {{ leaseId: string; keepWarm: string }} req */
    async releaseLease(req) {
      const extra = req.keepWarm === "0s" || req.keepWarm === "0" ? ["--allow-dirty"] : [];
      await runSubprocess(
        bin,
        ["pool", "release", "--lease-id", req.leaseId, "--keep-warm", req.keepWarm, ...extra, "--json"],
        { env, activeProcs: opts.activeProcs, timeoutMs: 45_000 }
      );
      return { ok: true };
    },
    /** @param {{ ownerId: string; keepWarm: string }} req */
    async releaseOwner(req) {
      await runSubprocess(
        bin,
        ["pool", "release", "--owner-id", req.ownerId, "--keep-warm", req.keepWarm, "--json"],
        { env, activeProcs: opts.activeProcs, timeoutMs: 60_000 }
      );
      return { ok: true };
    },
  };
}

/**
 * @param {string} pattern
 * @returns {RegExp}
 */
export function globToRegExp(pattern) {
  const norm = pattern.replace(/\\/g, "/").replace(/^\.\//, "");
  let re = "^";
  for (let i = 0; i < norm.length; i++) {
    const ch = norm[i];
    if (ch === "*") {
      if (norm[i + 1] === "*") {
        if (norm[i + 2] === "/") {
          re += "(?:.+/)?";
          i += 2;
        } else {
          re += ".*";
          i += 1;
        }
      } else {
        re += "[^/]*";
      }
    } else if (ch === "?") {
      re += "[^/]";
    } else if ("+.^$|()[]{}".includes(ch ?? "")) {
      re += `\\${ch}`;
    } else {
      re += ch;
    }
  }
  re += "$";
  return new RegExp(re);
}

/**
 * @param {string} rootDir
 * @returns {string[]}
 */
function walkRelativeFiles(rootDir) {
  /** @type {string[]} */
  const out = [];
  /** @param {string} dir */
  function visit(dir) {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === ".git" || entry.name === "node_modules") continue;
      const full = join(dir, entry.name);
      if (entry.isDirectory()) {
        visit(full);
      } else if (entry.isFile()) {
        const rel = relative(rootDir, full).split(sep).join(posix.sep);
        out.push(rel);
      }
    }
  }
  visit(rootDir);
  return out.sort();
}

/**
 * @param {{ workDir: string; discoverCmd?: string; shardGlobs?: string; allowDeferredToPrepare?: boolean; env?: NodeJS.ProcessEnv }} opts
 * @returns {Promise<string[]>}
 */
export async function discoverShardItems(opts) {
  if (opts.discoverCmd && opts.discoverCmd.trim()) {
    const res = await runSubprocess("/bin/bash", ["-eo", "pipefail", "-c", opts.discoverCmd], {
      cwd: opts.workDir,
      env: opts.env,
      timeoutMs: 60_000,
    });
    if (res.code !== 0) {
      throw new BurstError("DISCOVER_FAILED", res.stderr.trim() || `exit ${res.code}`);
    }
    const seen = new Set();
    /** @type {string[]} */
    const items = [];
    for (const line of res.stdout.split(/\r?\n/)) {
      const s = line.trim();
      if (s && !seen.has(s)) {
        seen.add(s);
        items.push(s);
      }
    }
    if (items.length === 0 && !opts.allowDeferredToPrepare) {
      throw new BurstError("NO_SHARD_ITEMS", "discover-cmd returned 0 items");
    }
    return items;
  }

  const rawPatterns = (opts.shardGlobs || "")
    .split(/[\r\n\s]+/)
    .map(s => s.trim())
    .filter(Boolean);
  if (rawPatterns.length === 0) {
    if (opts.allowDeferredToPrepare) {
      return [];
    }
    throw new BurstError("MISSING_DISCOVERY", "Either discover-cmd or shard-globs must be provided");
  }
  const positives = rawPatterns.filter(p => !p.startsWith("!")).map(globToRegExp);
  const negatives = rawPatterns.filter(p => p.startsWith("!")).map(p => globToRegExp(p.slice(1)));
  const allFiles = walkRelativeFiles(opts.workDir);
  const matched = allFiles.filter(
    f => positives.some(rx => rx.test(f)) && !negatives.some(rx => rx.test(f))
  );
  if (matched.length === 0 && !opts.allowDeferredToPrepare) {
    throw new BurstError("NO_SHARD_ITEMS", `No files matched shard-globs: ${rawPatterns.join(", ")}`);
  }
  return matched;
}

/**
 * Resolve an out-of-workspace persistent timings ledger path so `actions/checkout` (`clean: true`)
 * does not wipe historical EWMA shard weights between CI runs on persistent runners.
 * @param {string} workDir
 * @param {string} timingsRel
 * @param {NodeJS.ProcessEnv} [env]
 */
export function resolvePersistentTimingsPath(workDir, timingsRel, env = process.env) {
  const explicitCacheRoot = (env.CURSOR_BURST_CACHE_DIR || "").trim();
  if (explicitCacheRoot === "off" || explicitCacheRoot === "0") return "";
  const homeRoot = (env.HOME || homedir() || "").trim();
  const cacheBase = explicitCacheRoot || (homeRoot ? join(homeRoot, ".cache", "cursor-burst", "timings") : "");
  if (!cacheBase) return "";
  const resolvedWork = resolve(workDir);
  const resolvedCache = resolve(cacheBase);
  if (resolvedCache === resolvedWork || resolvedCache.startsWith(resolvedWork + sep)) {
    return "";
  }
  const rawKey = `${env.GITHUB_REPOSITORY || resolvedWork}:${timingsRel}`;
  const safeRepo = (env.GITHUB_REPOSITORY || "workspace")
    .replace(/[^A-Za-z0-9._-]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 48) || "workspace";
  const hash = createHash("sha1").update(rawKey).digest("hex").slice(0, 12);
  return join(resolvedCache, `${safeRepo}-${hash}.json`);
}

/**
 * @typedef {{ ewmaSlotCostSec: number; rawBytes?: number; strippedBytes?: number; testCount?: number }} CargoTargetTiming
 */

/**
 * @param {unknown} rawTargets
 * @returns {Record<string, CargoTargetTiming>}
 */
function sanitizeCargoTargetsMap(rawTargets) {
  /** @type {Record<string, CargoTargetTiming>} */
  const out = {};
  if (!rawTargets || typeof rawTargets !== "object") return out;
  for (const [k, v] of Object.entries(rawTargets)) {
    if (!k || !v || typeof v !== "object") continue;
    const ewma = /** @type {any} */ (v).ewmaSlotCostSec;
    if (typeof ewma !== "number" || !Number.isFinite(ewma) || ewma <= 0) continue;
    /** @type {CargoTargetTiming} */
    const entry = { ewmaSlotCostSec: Number(ewma.toFixed(3)) };
    const rawB = /** @type {any} */ (v).rawBytes;
    if (typeof rawB === "number" && Number.isFinite(rawB) && rawB >= 0) entry.rawBytes = Math.trunc(rawB);
    const stripB = /** @type {any} */ (v).strippedBytes;
    if (typeof stripB === "number" && Number.isFinite(stripB) && stripB >= 0) entry.strippedBytes = Math.trunc(stripB);
    const tCount = /** @type {any} */ (v).testCount;
    if (typeof tCount === "number" && Number.isFinite(tCount) && tCount >= 0) entry.testCount = Math.trunc(tCount);
    out[k] = entry;
  }
  return out;
}

/**
 * Parse dynamic post-`prepare-cmd` shard manifest (`$CURSOR_BURST_DYNAMIC_SHARDS_FILE`).
 * @param {string} rawJson
 * @returns {{ present: boolean; items: Array<{ item: string; estSec?: number }>; cargoTargets: Record<string, CargoTargetTiming> }}
 */
export function parseDynamicShardsManifest(rawJson) {
  const trimmed = (rawJson || "").trim();
  if (!trimmed) return { present: false, items: [], cargoTargets: {} };
  let doc;
  try {
    doc = JSON.parse(trimmed);
  } catch (err) {
    throw new BurstError("INVALID_DYNAMIC_SHARDS_JSON", String(err));
  }
  if (!doc || typeof doc !== "object") {
    throw new BurstError("INVALID_DYNAMIC_SHARDS_JSON", "Expected JSON object in dynamic shards manifest");
  }
  const rawList = Array.isArray(doc.items) ? doc.items : [];
  /** @type {Array<{ item: string; estSec?: number }>} */
  const items = [];
  const seen = new Set();
  for (const entry of rawList) {
    if (typeof entry === "string") {
      const s = entry.trim();
      if (s && !seen.has(s)) {
        seen.add(s);
        items.push({ item: s });
      }
    } else if (entry && typeof entry === "object" && typeof entry.item === "string") {
      const s = entry.item.trim();
      if (!s || seen.has(s)) continue;
      seen.add(s);
      const est =
        typeof entry.estSec === "number" && Number.isFinite(entry.estSec) && entry.estSec > 0
          ? entry.estSec
          : undefined;
      items.push(est !== undefined ? { item: s, estSec: est } : { item: s });
    }
  }
  const cargoTargets = sanitizeCargoTargetsMap(doc.cargoTargets);
  return { present: true, items, cargoTargets };
}

/**
 * @param {string} filePath
 * @returns {{ items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming>; updatedAtMs: number } | null}
 */
function readSingleTimingsFile(filePath) {
  try {
    if (!filePath || !existsSync(filePath)) return null;
    const lst = lstatSync(filePath);
    if (!lst.isFile() || lst.isSymbolicLink() || lst.size > 4 * 1024 * 1024) return null;
    const doc = JSON.parse(readFileSync(filePath, "utf8"));
    if (doc && typeof doc === "object" && doc.items && typeof doc.items === "object") {
      /** @type {Record<string, number>} */
      const clean = {};
      for (const [k, v] of Object.entries(doc.items)) {
        if (typeof v === "number" && Number.isFinite(v) && v > 0) {
          clean[k] = v;
        }
      }
      const prepSec =
        typeof doc.prepSec === "number" && Number.isFinite(doc.prepSec) && doc.prepSec >= 0
          ? doc.prepSec
          : undefined;
      const cargoTargets = sanitizeCargoTargetsMap(doc.cargoTargets);
      const parsedTs = typeof doc.updatedAt === "string" ? Date.parse(doc.updatedAt) : NaN;
      const updatedAtMs = Number.isFinite(parsedTs) ? parsedTs : lst.mtimeMs;
      return {
        items: clean,
        ...(prepSec !== undefined ? { prepSec } : {}),
        ...(Object.keys(cargoTargets).length > 0 ? { cargoTargets } : {}),
        updatedAtMs,
      };
    }
  } catch {
    // ignore corrupt cache
  }
  return null;
}

/**
 * @param {string} timingsPath
 * @param {string} [persistentPath]
 * @returns {{ items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> }}
 */
export function loadTimingsLedger(timingsPath, persistentPath = "") {
  const wsDoc = readSingleTimingsFile(timingsPath);
  const hostDoc = persistentPath && persistentPath !== timingsPath ? readSingleTimingsFile(persistentPath) : null;
  if (!wsDoc && !hostDoc) return { items: {} };
  if (wsDoc && !hostDoc) {
    return {
      items: wsDoc.items,
      ...(wsDoc.prepSec !== undefined ? { prepSec: wsDoc.prepSec } : {}),
      ...(wsDoc.cargoTargets ? { cargoTargets: wsDoc.cargoTargets } : {}),
    };
  }
  if (!wsDoc && hostDoc) {
    return {
      items: hostDoc.items,
      ...(hostDoc.prepSec !== undefined ? { prepSec: hostDoc.prepSec } : {}),
      ...(hostDoc.cargoTargets ? { cargoTargets: hostDoc.cargoTargets } : {}),
    };
  }
  const [older, newer] =
    (wsDoc?.updatedAtMs ?? 0) <= (hostDoc?.updatedAtMs ?? 0) ? [wsDoc, hostDoc] : [hostDoc, wsDoc];
  const items = { ...(older?.items || {}), ...(newer?.items || {}) };
  const prepSec = newer?.prepSec !== undefined ? newer.prepSec : older?.prepSec;
  const cargoTargets = { ...(older?.cargoTargets || {}), ...(newer?.cargoTargets || {}) };
  return {
    items,
    ...(prepSec !== undefined ? { prepSec } : {}),
    ...(Object.keys(cargoTargets).length > 0 ? { cargoTargets } : {}),
  };
}

/**
 * @param {string} timingsPath
 * @param {{ items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> }} prev
 * @param {Record<string, number>} observedItems
 * @param {number | undefined} observedPrepSec
 * @param {number} [alpha]
 * @param {string} [persistentPath]
 * @param {Record<string, CargoTargetTiming>} [observedCargoTargets]
 */
export function saveTimingsLedger(
  timingsPath,
  prev,
  observedItems,
  observedPrepSec,
  alpha = 0.35,
  persistentPath = "",
  observedCargoTargets = {}
) {
  const merged = { ...prev.items };
  for (const [item, obs] of Object.entries(observedItems)) {
    if (!Number.isFinite(obs) || obs <= 0) continue;
    const old = merged[item];
    const next = old !== undefined ? alpha * obs + (1 - alpha) * old : obs;
    merged[item] = Math.max(0.05, Number(next.toFixed(3)));
  }
  let prepSec = prev.prepSec;
  if (observedPrepSec !== undefined && Number.isFinite(observedPrepSec) && observedPrepSec >= 0) {
    prepSec =
      prepSec !== undefined
        ? Number((alpha * observedPrepSec + (1 - alpha) * prepSec).toFixed(2))
        : Number(observedPrepSec.toFixed(2));
  }
  const mergedCargo = {
    ...(prev.cargoTargets || {}),
    ...sanitizeCargoTargetsMap(observedCargoTargets),
  };
  const payload = {
    version: 1,
    updatedAt: new Date().toISOString(),
    prepSec,
    items: merged,
    ...(Object.keys(mergedCargo).length > 0 ? { cargoTargets: mergedCargo } : {}),
  };
  const serialized =
    JSON.stringify(payload, null, 2) + "\n";
  mkdirSync(dirname(timingsPath), { recursive: true });
  writeFileSync(timingsPath, serialized, "utf8");

  if (persistentPath && persistentPath !== timingsPath) {
    let tmpFile = "";
    try {
      const pDir = dirname(persistentPath);
      if (existsSync(pDir) && lstatSync(pDir).isSymbolicLink()) return;
      mkdirSync(pDir, { recursive: true, mode: 0o700 });
      if (lstatSync(pDir).isSymbolicLink()) return;
      if (existsSync(persistentPath) && lstatSync(persistentPath).isSymbolicLink()) return;
      tmpFile = `${persistentPath}.tmp.${process.pid}.${randomBytes(4).toString("hex")}`;
      writeFileSync(tmpFile, serialized, { encoding: "utf8", mode: 0o600, flag: "wx" });
      renameSync(tmpFile, persistentPath);
      tmpFile = "";
    } catch {
      if (tmpFile) rmSync(tmpFile, { force: true });
      // best-effort host cache mirror
    }
  }
}

/**
 * Parse `warm-utilization` input ('greedy' default or 'sla').
 * @param {string} raw
 * @returns {"greedy" | "sla"}
 */
export function parseWarmUtilization(raw) {
  const val = (raw || "").trim().toLowerCase();
  if (!val || val === "greedy") return "greedy";
  if (val === "sla") return "sla";
  throw new BurstError(
    "INVALID_WARM_UTILIZATION",
    `Invalid warm-utilization '${raw}' (expected 'greedy' or 'sla')`
  );
}

/**
 * @param {{
 *   items: string[];
 *   timings: { items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> };
 *   batchTargetSec: number;
 *   batchMaxItems: number;
 *   sharding: string;
 *   minVms: number;
 *   maxVms: number;
 *   targetDurationSec: number;
 *   hotIdleCount: number;
 *   availableQuota: number;
 *   coldBurstPolicy: string;
 *   warmUtilization?: string;
 *   hasPrepareCmd: boolean;
 * }} cfg
 */
export function planAdaptiveBurst(cfg) {
  const warmMode = parseWarmUtilization(cfg.warmUtilization || "greedy");
  if (cfg.items.length === 0) {
    return {
      batches: [],
      totalWorkSec: 0,
      maxItemSec: 0,
      desiredTotalVms: 1,
      wave1Count: 1,
      wave2Count: 0,
    };
  }
  const knownVals = Object.values(cfg.timings.items)
    .filter(v => Number.isFinite(v) && v > 0)
    .sort((a, b) => a - b);
  const defaultEst =
    knownVals.length > 0
      ? knownVals[Math.min(knownVals.length - 1, Math.floor(knownVals.length * 0.75))] ?? 2.5
      : 2.5;

  const weighted = cfg.items.map(item => ({
    item,
    estSec: Math.max(0.05, cfg.timings.items[item] ?? defaultEst),
  }));
  // LPT: Longest Processing Time first
  weighted.sort((a, b) => b.estSec - a.estSec || a.item.localeCompare(b.item));

  const totalWorkSec = weighted.reduce((acc, x) => acc + x.estSec, 0);
  const maxItemSec = weighted[0]?.estSec ?? 0;

  /** @type {Array<{ id: number; items: string[]; estSec: number; itemWeights: number[]; retries: number }>} */
  const batches = [];
  const maxPerBatch = Math.max(1, cfg.batchMaxItems);
  const targetBatch = Math.max(0.5, cfg.batchTargetSec);

  for (const entry of weighted) {
    const last = batches[batches.length - 1];
    if (
      last &&
      last.items.length < maxPerBatch &&
      last.estSec + entry.estSec <= targetBatch
    ) {
      last.items.push(entry.item);
      last.itemWeights.push(entry.estSec);
      last.estSec += entry.estSec;
    } else {
      batches.push({
        id: batches.length + 1,
        items: [entry.item],
        itemWeights: [entry.estSec],
        estSec: entry.estSec,
        retries: 0,
      });
    }
  }

  const quotaFloor = Math.max(1, cfg.availableQuota);
  const cap = Math.max(1, Math.min(cfg.maxVms, quotaFloor, batches.length));
  const minReq = Math.max(1, Math.min(cfg.minVms, cap));

  if (cfg.sharding !== "auto") {
    const explicit = Math.max(minReq, Math.min(cap, Number.parseInt(cfg.sharding, 10) || 1));
    if (cfg.coldBurstPolicy === "two-wave" && cfg.hotIdleCount > 0 && explicit > cfg.hotIdleCount) {
      return {
        batches,
        totalWorkSec,
        maxItemSec,
        desiredTotalVms: explicit,
        wave1Count: cfg.hotIdleCount,
        wave2Count: explicit - cfg.hotIdleCount,
      };
    }
    const clamped =
      cfg.coldBurstPolicy === "warm-only" && cfg.hotIdleCount > 0
        ? Math.min(explicit, cfg.hotIdleCount)
        : explicit;
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: clamped,
      wave1Count: clamped,
      wave2Count: 0,
    };
  }

  // Adaptive SLA sizing
  if (totalWorkSec <= 25 || batches.length <= 1) {
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: minReq,
      wave1Count: minReq,
      wave2Count: 0,
    };
  }

  const cPrep = cfg.hasPrepareCmd ? (cfg.timings.prepSec ?? 10) : 1;
  const cWarm = 4;
  const cCold = 35;
  const minColdGainSec = 20;

  const denomUnit = Math.max(maxItemSec, Math.min(targetBatch, totalWorkSec));
  const kEff = Math.max(minReq, Math.min(cap, Math.ceil(totalWorkSec / Math.max(1, denomUnit))));
  const effectiveBudget = Math.max(15, cfg.targetDurationSec - cPrep - cWarm);
  const kSla = Math.max(minReq, Math.min(kEff, Math.ceil(totalWorkSec / effectiveBudget)));

  if (cfg.coldBurstPolicy === "eager") {
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: kSla,
      wave1Count: kSla,
      wave2Count: 0,
    };
  }

  if (cfg.hotIdleCount <= 0) {
    const coldOnly = cfg.coldBurstPolicy === "warm-only" ? minReq : kSla;
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: coldOnly,
      wave1Count: coldOnly,
      wave2Count: 0,
    };
  }

  // Under 'greedy' (default), eagerly utilize already-running HOT_IDLE VMs up to real parallel batch
  // demand (accounting for peer sync skew and discrete packing around outlier items) without forcing
  // users to lower target-duration-sec; target-duration-sec strictly governs cold-boot expansion (kSla).
  const warmPeerBudget = Math.max(targetBatch, maxItemSec - cWarm - targetBatch * 0.5);
  const kWarmEff =
    totalWorkSec > maxItemSec
      ? Math.max(kEff, Math.min(cap, 1 + Math.ceil((totalWorkSec - maxItemSec) / Math.max(1, warmPeerBudget))))
      : kEff;
  const k1 =
    warmMode === "sla"
      ? Math.max(minReq, Math.min(kSla, cfg.hotIdleCount, cap))
      : Math.max(minReq, Math.min(kWarmEff, cfg.hotIdleCount, cap));
  if (cfg.coldBurstPolicy === "warm-only" || kSla <= k1) {
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: k1,
      wave1Count: k1,
      wave2Count: 0,
    };
  }

  const tWarmOnly = cPrep + cWarm + Math.max(maxItemSec, totalWorkSec / k1);
  const headStartWork = k1 * Math.max(0, cCold - cPrep - cWarm);
  const tTwoWave = cCold + cWarm + Math.max(0, totalWorkSec - headStartWork) / kSla;

  if (tWarmOnly - tTwoWave >= minColdGainSec) {
    return {
      batches,
      totalWorkSec,
      maxItemSec,
      desiredTotalVms: kSla,
      wave1Count: k1,
      wave2Count: kSla - k1,
    };
  }

  return {
    batches,
    totalWorkSec,
    maxItemSec,
    desiredTotalVms: k1,
    wave1Count: k1,
    wave2Count: 0,
  };
}

/**
 * @param {string} str
 */
function shQuote(str) {
  return `'${str.replace(/'/g, `'\\''`)}'`;
}

/**
 * @param {string} ownerId
 * @param {string} slotId
 */
export function muxSocketPath(ownerId, slotId) {
  const digest = createHash("sha1").update(`${ownerId}:${slotId}`).digest("hex").slice(0, 14);
  return `/tmp/cb-${digest}`;
}

const MAX_REVERSE_FORWARDS = 16;
const AFFINITY_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/;
const SLOT_SLUG_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/;
const WEBDAV_PREFIX_RE = /^\/?[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$/;

/**
 * @param {string} explicitRaw
 * @param {NodeJS.ProcessEnv} [env]
 */
export function resolveBurstAffinity(explicitRaw, env = process.env) {
  const trimmed = (explicitRaw || "").trim();
  if (trimmed === "off" || trimmed === "none" || trimmed === "false") return "";
  if (trimmed) {
    if (!AFFINITY_RE.test(trimmed)) {
      throw new BurstError(
        "INVALID_AFFINITY",
        `Invalid affinity '${trimmed}' (expected 1..128 chars matching [A-Za-z0-9._/-])`
      );
    }
    return trimmed;
  }
  const repo = (env.GITHUB_REPOSITORY || "").trim();
  return repo && AFFINITY_RE.test(repo) ? repo : "";
}

/**
 * Parse canonical-build-slot input ('false' -> '', 'true' -> 'burst', '<slug>' -> '<slug>').
 * @param {string} raw
 */
export function parseCanonicalBuildSlot(raw) {
  const val = (raw || "").trim();
  if (!val || val.toLowerCase() === "false" || val === "0" || val.toLowerCase() === "off") return "";
  if (val.toLowerCase() === "true" || val === "1") return "burst";
  if (!SLOT_SLUG_RE.test(val) || val.includes("..")) {
    throw new BurstError(
      "INVALID_CANONICAL_BUILD_SLOT",
      `Invalid canonical-build-slot '${val}' (expected 'true', 'false', or [A-Za-z0-9._-]{1,32})`
    );
  }
  return val;
}

/**
 * @param {string} portRaw
 * @param {string} prefixRaw
 * @param {NodeJS.ProcessEnv} [env]
 * @returns {{ port: number; prefix: string } | null}
 */
export function parseSccacheWebdavConfig(portRaw, prefixRaw, env = process.env) {
  const pStr = (portRaw || "").trim();
  if (!pStr) return null;
  if (!/^[1-9][0-9]{3,4}$/.test(pStr)) {
    throw new BurstError("INVALID_SCCACHE_WEBDAV_PORT", `Invalid sccache-webdav-port '${pStr}' (expected 1024..65535)`);
  }
  const port = Number(pStr);
  if (!Number.isInteger(port) || port < 1024 || port > 65535) {
    throw new BurstError("INVALID_SCCACHE_WEBDAV_PORT", `Out-of-range sccache-webdav-port '${pStr}' (must be 1024..65535)`);
  }
  let prefix = (prefixRaw || "").trim();
  if (!prefix) {
    const repoTail = ((env.GITHUB_REPOSITORY || "burst").split("/").pop() || "burst")
      .replace(/[^A-Za-z0-9._-]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 32) || "burst";
    prefix = `/${repoTail}-v1`;
  } else {
    if (!WEBDAV_PREFIX_RE.test(prefix) || prefix.includes("..")) {
      throw new BurstError(
        "INVALID_SCCACHE_WEBDAV_PREFIX",
        `Invalid sccache-webdav-prefix '${prefix}' (expected '/<slug>' matching [A-Za-z0-9._/-])`
      );
    }
    if (!prefix.startsWith("/")) prefix = `/${prefix}`;
    prefix = prefix.replace(/\/+$/, "") || "/burst-v1";
  }
  return { port, prefix };
}

/**
 * @param {NodeJS.ProcessEnv} env
 */
function buildForwardedGitEnvExports(env) {
  /** @type {string[]} */
  const lines = ["unset CURSOR_API_KEY", "export CI=true"];
  for (const key of ["GITHUB_REPOSITORY", "GITHUB_SHA", "GITHUB_REF", "GITHUB_REF_NAME"]) {
    const val = (env[key] || "").trim();
    if (val && val.length <= 256 && !val.includes("\0")) {
      lines.push(`export ${key}=${shQuote(val)}`);
    }
  }
  return lines;
}

/**
 * Stage the built-in `cargo_burst.py` helper outside `ws/` (`<remoteDir>/cargo_burst.py`).
 * @param {string} remoteDir
 */
function buildStageCargoHelperCmd(remoteDir) {
  const helperQuoted = shQuote(`${remoteDir}/cargo_burst.py`);
  return `(printf '%s' '${CARGO_BURST_PY_B64}' | (base64 -d 2>/dev/null || base64 -D) > ${helperQuoted} && chmod 0755 ${helperQuoted})`;
}

/**
 * Encode compact Rust-relevant prior timings (`prepSec`, `rust-test:*` items, `cargoTargets`) for Slot-0 `cargo_burst.py`.
 * @param {{ items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> }} timings
 */
function encodePriorTimingsForPrepare(timings) {
  /** @type {Record<string, number>} */
  const rustItems = {};
  let nonRustMaxSec = 0;
  for (const [k, v] of Object.entries(timings.items || {})) {
    if (typeof v !== "number" || !Number.isFinite(v) || v <= 0) continue;
    if (k.startsWith("rust-test:")) {
      rustItems[k] = v;
    } else if (v > nonRustMaxSec) {
      nonRustMaxSec = v;
    }
  }
  const cargoTargets = timings.cargoTargets || {};
  if (
    Object.keys(rustItems).length === 0 &&
    Object.keys(cargoTargets).length === 0 &&
    nonRustMaxSec <= 0 &&
    timings.prepSec === undefined
  ) {
    return "";
  }
  const payload = JSON.stringify({
    version: 1,
    ...(timings.prepSec !== undefined ? { prepSec: timings.prepSec } : {}),
    ...(nonRustMaxSec > 0 ? { nonRustMaxSec: Number(nonRustMaxSec.toFixed(2)) } : {}),
    items: rustItems,
    cargoTargets,
  });
  return Buffer.from(payload, "utf8").toString("base64");
}

/**
 * Wrap `prepare-cmd` with optional 0700 flock canonical build slot (`/tmp/<slug>-build-slot-<uid>/ws`)
 * and loopback sccache WebDAV multilevel auto-configuration.
 * @param {{
 *   remoteWsDir: string;
 *   remoteDir?: string;
 *   prepareCmd: string;
 *   canonicalSlotSlug: string;
 *   sccacheWebdav: { port: number; prefix: string } | null;
 *   priorTimingsB64?: string;
 *   env: NodeJS.ProcessEnv;
 * }} opts
 */
export function buildPrepareRemoteScript(opts) {
  const parentRemoteDir = opts.remoteDir || posix.dirname(opts.remoteWsDir);
  const helperPath = `${parentRemoteDir}/cargo_burst.py`;
  const dynamicShardsPath = `${parentRemoteDir}/dynamic-shards.json`;
  const priorTimingsPath = `${parentRemoteDir}/prior-timings.json`;
  const header = [
    ...buildForwardedGitEnvExports(opts.env),
    `export CURSOR_BURST_CARGO_HELPER=${shQuote(helperPath)}`,
    `export CURSOR_BURST_DYNAMIC_SHARDS_FILE=${shQuote(dynamicShardsPath)}`,
    `export CURSOR_BURST_PRIOR_TIMINGS_FILE=${shQuote(priorTimingsPath)}`,
    ...(opts.canonicalSlotSlug ? [`export CURSOR_BURST_CANONICAL_SLUG=${shQuote(opts.canonicalSlotSlug)}`] : []),
    ...(opts.priorTimingsB64
      ? [
          `if command -v python3 >/dev/null 2>&1; then python3 -c 'import base64,os,sys; p=sys.argv[1]; fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600); os.write(fd,base64.b64decode(sys.argv[2])); os.close(fd)' ${shQuote(priorTimingsPath)} '${opts.priorTimingsB64}'; fi`,
        ]
      : []),
  ];
  const wsQuoted = shQuote(opts.remoteWsDir);

  /** @type {string[]} */
  const sccacheWebdavLines = opts.sccacheWebdav
    ? [
        'if [ -z "${SCCACHE_DIR:-}" ]; then',
        '  if [ -n "${CURSOR_BURST_SLOT_CACHE:-}" ]; then',
        '    export SCCACHE_DIR="$CURSOR_BURST_SLOT_CACHE/sccache"',
        "  else",
        '    export SCCACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/sccache"',
        "  fi",
        "fi",
        'mkdir -p -m 0700 "$SCCACHE_DIR" 2>/dev/null || mkdir -p "$SCCACHE_DIR"',
        `if command -v curl >/dev/null 2>&1 && curl -fsS --max-time 2 -o /dev/null ${shQuote(`http://127.0.0.1:${opts.sccacheWebdav.port}/`)} 2>/dev/null; then`,
        `  export SCCACHE_WEBDAV_ENDPOINT=${shQuote(`http://127.0.0.1:${opts.sccacheWebdav.port}`)}`,
        `  export SCCACHE_WEBDAV_KEY_PREFIX=${shQuote(opts.sccacheWebdav.prefix)}`,
        `  export SCCACHE_MULTILEVEL_CHAIN="disk,webdav"`,
        `  echo "[cursor-burst] sccache multilevel=disk,webdav endpoint=http://127.0.0.1:${opts.sccacheWebdav.port} prefix=${opts.sccacheWebdav.prefix}"`,
        "else",
        '  echo "[cursor-burst] sccache multilevel=disk-only (loopback webdav endpoint unreachable)"',
        "fi",
      ]
    : [];

  if (!opts.canonicalSlotSlug) {
    return [...header, `cd ${wsQuoted}`, ...sccacheWebdavLines, opts.prepareCmd].join("\n");
  }

  return [
    ...header,
    `cd ${wsQuoted}`,
    'ORIG_WS="$PWD"',
    `SLOT_ROOT="/tmp/${opts.canonicalSlotSlug}-build-slot-$(id -u)"`,
    'if [ -L "$SLOT_ROOT" ] || { [ -e "$SLOT_ROOT" ] && { [ ! -d "$SLOT_ROOT" ] || [ ! -O "$SLOT_ROOT" ]; }; }; then',
    '  echo "[cursor-burst] refusing untrusted canonical build slot directory: $SLOT_ROOT" >&2',
    "  exit 1",
    "fi",
    'mkdir -p -m 0700 "$SLOT_ROOT"',
    'chmod 0700 "$SLOT_ROOT"',
    'test ! -L "$SLOT_ROOT" && test -O "$SLOT_ROOT" && test "$(stat -c \'%a\' "$SLOT_ROOT" 2>/dev/null || stat -f \'%Lp\' "$SLOT_ROOT")" = "700"',
    'export SCCACHE_SERVER_UDS="$SLOT_ROOT/sccache.sock"',
    "_cb_has_flock=0",
    "if command -v flock >/dev/null 2>&1; then",
    "  _cb_has_flock=1",
    '  exec 9>"$SLOT_ROOT/slot.lock"',
    '  flock -w 120 9 || { echo "[cursor-burst] canonical build slot $SLOT_ROOT remained locked after 120s" >&2; exit 1; }',
    "else",
    "  _cb_waited=0",
    '  while ! mkdir "$SLOT_ROOT/slot.lockdir" 2>/dev/null; do',
    "    _cb_waited=$((_cb_waited + 1))",
    '    if [ "$_cb_waited" -ge 1200 ]; then',
    '      echo "[cursor-burst] canonical build slot $SLOT_ROOT remained locked after 120s" >&2',
    "      exit 1",
    "    fi",
    "    sleep 0.1",
    "  done",
    "fi",
    'SLOT_CACHE="$SLOT_ROOT/cache"',
    'if [ -L "$SLOT_CACHE" ] || { [ -e "$SLOT_CACHE" ] && { [ ! -d "$SLOT_CACHE" ] || [ ! -O "$SLOT_CACHE" ]; }; }; then',
    '  echo "[cursor-burst] refusing untrusted canonical build slot cache directory: $SLOT_CACHE" >&2',
    "  exit 1",
    "fi",
    'mkdir -p -m 0700 "$SLOT_CACHE"',
    'chmod 0700 "$SLOT_CACHE"',
    'test ! -L "$SLOT_CACHE" && test -O "$SLOT_CACHE" && test "$(stat -c \'%a\' "$SLOT_CACHE" 2>/dev/null || stat -f \'%Lp\' "$SLOT_CACHE")" = "700"',
    'export CURSOR_BURST_SLOT_CACHE="$SLOT_CACHE"',
    'if [ -z "${SCCACHE_DIR:-}" ]; then',
    '  export SCCACHE_DIR="$SLOT_CACHE/sccache"',
    "fi",
    'mkdir -p -m 0700 "$SCCACHE_DIR"',
    'FIXED_WS="$SLOT_ROOT/ws"',
    'rm -rf "$FIXED_WS"',
    "_cb_restore_ws() {",
    "  local rc=$?",
    "  set +e",
    '  if [ -S "$SCCACHE_SERVER_UDS" ] && [ -f "$HOME/.local/bin/sccache" ] && [ ! -L "$HOME/.local/bin/sccache" ] && [ -x "$HOME/.local/bin/sccache" ]; then',
    '    "$HOME/.local/bin/sccache" --stop-server >/dev/null 2>&1 || true',
    "  fi",
    '  rm -f "$SCCACHE_SERVER_UDS" >/dev/null 2>&1 || true',
    "  cd /tmp >/dev/null 2>&1 || true",
    '  if [ -d "$FIXED_WS" ] && [ ! -e "$ORIG_WS" ]; then',
    '    mv "$FIXED_WS" "$ORIG_WS"',
    "  fi",
    '  if [ "$_cb_has_flock" = "1" ]; then',
    "    flock -u 9 >/dev/null 2>&1 || true",
    "  else",
    '    rmdir "$SLOT_ROOT/slot.lockdir" >/dev/null 2>&1 || true',
    "  fi",
    '  return "$rc"',
    "}",
    "trap _cb_restore_ws EXIT",
    "trap 'exit 130' INT",
    "trap 'exit 143' TERM HUP",
    'mv "$ORIG_WS" "$FIXED_WS"',
    'cd "$FIXED_WS"',
    'export CURSOR_BURST_CANONICAL_WS="$FIXED_WS"',
    'export SCCACHE_BASEDIRS="$FIXED_WS"',
    'rm -f "$SCCACHE_SERVER_UDS"',
    ...sccacheWebdavLines,
    "(",
    '  if [ "$_cb_has_flock" = "1" ]; then exec 9>&-; fi',
    opts.prepareCmd,
    ")",
  ].join("\n");
}

/**
 * Format a bottom-of-log failure replay digest and Markdown summary section so CLI Agents running
 * `tail` on failed GitHub Actions step logs immediately see every failing shard and stack trace.
 * @param {Array<{ batchId: number; vmName: string; code: number; items: string[]; output: string }>} failures
 * @param {{ maxLinesPerBatch?: number; maxCharsPerBatch?: number }} [opts]
 */
export function formatFailureDigest(failures, opts = {}) {
  if (!Array.isArray(failures) || failures.length === 0) {
    return { stderrDigest: "", markdownDigest: "" };
  }
  const maxLines = opts.maxLinesPerBatch ?? 60;
  const maxChars = opts.maxCharsPerBatch ?? 8192;
  /** @type {string[]} */
  const errLines = [
    "",
    `========== CURSOR BURST FAILURE DIGEST (${failures.length} failed micro-batch${failures.length === 1 ? "" : "es"}) ==========`,
  ];
  /** @type {string[]} */
  const mdLines = ["", "#### Failed Shards", ""];

  for (const f of failures) {
    const header = `[Shard #${f.batchId} · ${f.vmName} · exit ${f.code}] items: ${f.items.join(", ")}`;
    errLines.push(`--- ${header} ---`);
    const rawOut = (f.output || "").trim();
    let tailText = "(no stdout/stderr captured)";
    if (rawOut) {
      const split = rawOut.split(/\r?\n/);
      const sliced = split.length > maxLines ? [`... (${split.length - maxLines} earlier lines omitted) ...`, ...split.slice(-maxLines)] : split;
      tailText = sliced.join("\n");
      if (tailText.length > maxChars) {
        tailText = `... (truncated to last ${maxChars} chars) ...\n` + tailText.slice(-maxChars);
      }
    }
    errLines.push(tailText);
    mdLines.push(`- **Shard #${f.batchId}** (\`${f.vmName}\`, \`exit ${f.code}\`): \`${f.items.join("`, `")}\``);
    mdLines.push("```text");
    mdLines.push(tailText.replace(/```/g, "'''"));
    mdLines.push("```");
  }
  errLines.push("==========================================================================", "");
  return {
    stderrDigest: errLines.join("\n"),
    markdownDigest: mdLines.join("\n"),
  };
}

/**
 * Parse and strictly validate loopback-only SSH reverse port-forward pairs (`remotePort:localPort`).
 * Both ports must be integers in `1024..65535` (non-privileged loopback only; zero host/flag injection).
 * @param {string} raw
 * @returns {Array<{ remotePort: number; localPort: number }>}
 */
export function parseReverseForwards(raw) {
  if (!raw || !raw.trim()) return [];
  /** @type {Map<number, number>} */
  const byRemote = new Map();
  for (const token of raw.split(/[\r\n,]+/)) {
    const entry = token.trim();
    if (!entry) continue;
    const m = /^([1-9][0-9]{3,4}):([1-9][0-9]{3,4})$/.exec(entry);
    if (!m) {
      throw new BurstError(
        "INVALID_REVERSE_FORWARD",
        `Invalid ssh-reverse-forwards entry '${entry}' (expected 'remotePort:localPort' in 1024..65535)`
      );
    }
    const remotePort = Number(m[1]);
    const localPort = Number(m[2]);
    if (
      !Number.isInteger(remotePort) ||
      !Number.isInteger(localPort) ||
      remotePort < 1024 ||
      remotePort > 65535 ||
      localPort < 1024 ||
      localPort > 65535
    ) {
      throw new BurstError(
        "INVALID_REVERSE_FORWARD",
        `Out-of-range ssh-reverse-forwards entry '${entry}' (ports must be within 1024..65535)`
      );
    }
    const prev = byRemote.get(remotePort);
    if (prev !== undefined && prev !== localPort) {
      throw new BurstError(
        "INVALID_REVERSE_FORWARD",
        `Conflicting ssh-reverse-forwards bindings for remote port ${remotePort}`
      );
    }
    byRemote.set(remotePort, localPort);
    if (byRemote.size > MAX_REVERSE_FORWARDS) {
      throw new BurstError(
        "INVALID_REVERSE_FORWARD",
        `Too many ssh-reverse-forwards entries (maximum ${MAX_REVERSE_FORWARDS})`
      );
    }
  }
  return [...byRemote.entries()].map(([remotePort, localPort]) => ({ remotePort, localPort }));
}

/**
 * @param {string} muxPath
 * @param {string} knownHostsPath
 * @param {Array<{ remotePort: number; localPort: number }>} [reverseForwards]
 * @param {boolean} [includeForwards]
 */
function buildSshArgs(muxPath, knownHostsPath, reverseForwards = [], includeForwards = false) {
  const args = [
    "-F",
    "/dev/null",
    "-o",
    "BatchMode=yes",
    "-o",
    "StrictHostKeyChecking=accept-new",
    "-o",
    `UserKnownHostsFile=${knownHostsPath}`,
    "-o",
    "IdentityAgent=none",
    "-o",
    "PasswordAuthentication=no",
    "-o",
    "KbdInteractiveAuthentication=no",
    "-o",
    "ConnectTimeout=15",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=3",
    "-o",
    "ControlMaster=auto",
    "-o",
    "ControlPersist=120s",
    "-o",
    `ControlPath=${muxPath}`,
  ];
  if (includeForwards && reverseForwards.length > 0) {
    args.push("-o", "ExitOnForwardFailure=yes");
    for (const fwd of reverseForwards) {
      args.push("-R", `127.0.0.1:${fwd.remotePort}:127.0.0.1:${fwd.localPort}`);
    }
  }
  return args;
}

/**
 * @param {{
 *   ownerId: string;
 *   brokerSocket?: string;
 *   cursorUseBin?: string;
 *   keepWarm: string;
 *   tempPaths?: string[];
 *   muxTargets?: Array<{ muxPath: string; target: string }>;
 *   sshBin?: string;
 *   env?: NodeJS.ProcessEnv;
 * }} manifest
 */
export async function performZeroOrphanCleanup(manifest) {
  const sshBin = manifest.sshBin || manifest.env?.CURSOR_BURST_SSH_BIN || "ssh";
  if (Array.isArray(manifest.muxTargets)) {
    await Promise.all(
      manifest.muxTargets.map(async m => {
        if (existsSync(m.muxPath)) {
          try {
            await runSubprocess(sshBin, ["-o", `ControlPath=${m.muxPath}`, "-O", "exit", m.target], {
              env: manifest.env,
              timeoutMs: 3_000,
            });
          } catch {
            // ignore mux close errors
          }
          rmSync(m.muxPath, { force: true });
        }
      })
    );
  }
  if (manifest.ownerId) {
    const provider = createPoolProvider({
      brokerSocket: manifest.brokerSocket,
      cursorUseBin: manifest.cursorUseBin,
      env: manifest.env,
    });
    try {
      await provider.releaseOwner({
        ownerId: manifest.ownerId,
        keepWarm: manifest.keepWarm || "15m",
      });
    } catch (err) {
      process.stderr.write(`[cursor-burst] warning: releaseOwner(${manifest.ownerId}) failed: ${String(err)}\n`);
    }
  }
  if (Array.isArray(manifest.tempPaths)) {
    for (const p of manifest.tempPaths) {
      if (p) rmSync(p, { recursive: true, force: true });
    }
  }
}

/**
 * @param {{ env?: NodeJS.ProcessEnv; baseTmp?: string }} [opts]
 */
export async function executeBurstAction(opts = {}) {
  const env = opts.env ?? process.env;
  const baseTmp = opts.baseTmp ?? tmpdir();
  const startedMs = Date.now();

  const envName = getInput("env", "env-linux", env);
  const relWorkDir = getInput("working-directory", ".", env);
  const ghWorkspace = env.GITHUB_WORKSPACE || process.cwd();
  const workDir = resolve(ghWorkspace, relWorkDir);
  const discoverCmd = getInput("discover-cmd", "", env);
  const shardGlobs = getInput("shard-globs", "", env);
  const prepareCmd = getInput("prepare-cmd", "", env);
  const shardCmd = getInput("shard-cmd", "", env);
  const finalizeCmd = getInput("finalize-cmd", "", env);
  const batchTargetSec = Number.parseFloat(getInput("batch-target-sec", "8", env)) || 8;
  const batchMaxItems = Number.parseInt(getInput("batch-max-items", "16", env), 10) || 16;
  const sharding = getInput("sharding", "auto", env);
  const maxVms = Math.max(1, Number.parseInt(getInput("max-vms", "8", env), 10) || 8);
  const minVms = Math.max(1, Number.parseInt(getInput("min-vms", "1", env), 10) || 1);
  const targetDurationSec = Number.parseFloat(getInput("target-duration-sec", "90", env)) || 90;
  const coldBurstPolicy = getInput("cold-burst-policy", "two-wave", env);
  const warmUtilization = parseWarmUtilization(getInput("warm-utilization", "greedy", env));
  const priority = getInput("priority", "normal", env);
  const keepWarm = getInput("keep-warm", "15m", env);
  const syncExcludesRaw = getInput("sync-excludes", ".turbo\nnode_modules/.cache", env);
  const collectGlobsRaw = getInput("collect-globs", "", env);
  const timingsRel = getInput("timings-file", ".cache/cursor-burst/timings.json", env);
  const failFast = getInput("fail-fast", "false", env).toLowerCase() === "true";
  const explicitBrokerSock = getInput("broker-socket", "", env);
  const affinity = resolveBurstAffinity(getInput("affinity", "", env), env);
  const burstLabelBase = [
    affinity,
    String(env.GITHUB_WORKFLOW || "burst").trim(),
    String(env.GITHUB_JOB || "").trim(),
  ]
    .filter(Boolean)
    .join(" / ")
    .replace(/[\x00-\x1f\x7f]+/g, " ")
    .trim()
    .slice(0, 128);
  const buildPhasePurpose = phase => (burstLabelBase ? `${burstLabelBase} (${phase})`.slice(0, 160) : `burst (${phase})`);
  const excludeGit = getInput("exclude-git", "false", env).toLowerCase() === "true";
  const canonicalSlotSlug = parseCanonicalBuildSlot(getInput("canonical-build-slot", "false", env));
  const sccacheWebdav = parseSccacheWebdavConfig(
    getInput("sccache-webdav-port", "", env),
    getInput("sccache-webdav-prefix", "", env),
    env
  );
  const combinedReverseForwardsRaw = [
    getInput("ssh-reverse-forwards", "", env),
    sccacheWebdav ? `${sccacheWebdav.port}:${sccacheWebdav.port}` : "",
  ]
    .filter(Boolean)
    .join("\n");
  const reverseForwards = parseReverseForwards(combinedReverseForwardsRaw);

  if (!shardCmd) {
    throw new BurstError("MISSING_SHARD_CMD", "Input 'shard-cmd' is required");
  }
  const needsCargoHelper = /\b(?:CURSOR_BURST_CARGO_HELPER|cargo_burst)\b/.test(`${prepareCmd}\n${shardCmd}`);

  const sshBin = env.CURSOR_BURST_SSH_BIN || "ssh";
  const leaseTtlSec = Number.parseInt(env.CURSOR_BURST_LEASE_TTL_SEC || "180", 10) || 180;
  const heartbeatMs = Number.parseInt(env.CURSOR_BURST_HEARTBEAT_MS || "45000", 10) || 45_000;

  /** @type {Set<import("node:child_process").ChildProcess>} */
  const activeProcs = new Set();
  const provider = createPoolProvider({
    brokerSocket: explicitBrokerSock,
    env,
    activeProcs,
  });

  // STEP 1: Pre-register ownerId in GITHUB_STATE & local manifest BEFORE any Broker RPC!
  const ownerId = buildOwnerId(env);
  const knownHostsPath = join(baseTmp, `cb-kh-${ownerId}`);
  const srcArchivePath = join(baseTmp, `cb-src-${ownerId}.tar.gz`);
  const prepArchivePath = join(baseTmp, `cb-prep-${ownerId}.tar.gz`);
  const manifestFile = localCleanupManifestPath(ownerId, baseTmp);

  /** @type {{ ownerId: string; brokerSocket: string; keepWarm: string; tempPaths: string[]; muxTargets: Array<{ muxPath: string; target: string }> }} */
  const cleanupManifest = {
    ownerId,
    brokerSocket: provider.socketPath,
    keepWarm,
    tempPaths: [knownHostsPath, srcArchivePath, prepArchivePath, manifestFile],
    muxTargets: [],
  };
  const persistManifest = () => {
    writeFileSync(manifestFile, JSON.stringify(cleanupManifest), "utf8");
  };
  persistManifest();
  saveState("BURST_OWNER_ID", ownerId, env);
  saveState("BURST_MANIFEST_PATH", manifestFile, env);
  saveState("BURST_CLEANUP_JSON", JSON.stringify(cleanupManifest), env);

  let aborted = false;
  let cleanedUp = false;
  const teardownOnce = async () => {
    if (cleanedUp) return;
    cleanedUp = true;
    for (const child of activeProcs) {
      try {
        child.kill("SIGTERM");
      } catch {
        // ignore
      }
    }
    await performZeroOrphanCleanup({ ...cleanupManifest, sshBin, env });
  };

  /** @param {NodeJS.Signals} sig */
  const onSignal = sig => {
    if (aborted) return;
    aborted = true;
    process.stderr.write(`\n[cursor-burst] received ${sig}; draining SSH children and tombstoning owner ${ownerId}...\n`);
    void teardownOnce().finally(() => {
      process.exit(sig === "SIGINT" ? 130 : 143);
    });
  };
  process.on("SIGINT", onSignal);
  process.on("SIGTERM", onSignal);

  /** @type {ReturnType<typeof setInterval> | null} */
  let heartbeatTimer = null;
  /** @type {Array<{ slotId: string; leaseId: string; vmName: string; envName: string; host: string; sshUser: string; muxPath: string; remoteDir: string; muxEstablished?: boolean; quarantined?: boolean; quarantineReason?: string; batchesRun: number; batchesPassed: number; busySec: number }>} */
  const leasedWorkers = [];

  try {
    const items = await discoverShardItems({
      workDir,
      discoverCmd,
      shardGlobs,
      allowDeferredToPrepare: Boolean(prepareCmd),
      env,
    });
    const timingsPath = resolve(workDir, timingsRel);
    const persistentTimingsPath = resolvePersistentTimingsPath(workDir, timingsRel, env);
    const timings = loadTimingsLedger(timingsPath, persistentTimingsPath);
    /** @type {Record<string, CargoTargetTiming>} */
    const observedCargoTargets = {};
    const poolStat = await provider.status(envName);

    let plan = planAdaptiveBurst({
      items,
      timings,
      batchTargetSec,
      batchMaxItems,
      sharding,
      minVms,
      maxVms,
      targetDurationSec,
      hotIdleCount: poolStat.hotIdleCount,
      availableQuota: poolStat.availableQuota,
      coldBurstPolicy,
      warmUtilization,
      hasPrepareCmd: Boolean(prepareCmd),
    });

    process.stdout.write(
      `[cursor-burst] owner=${ownerId} provider=${provider.mode} items=${items.length} batches=${plan.batches.length} ` +
        `estWork=${plan.totalWorkSec.toFixed(1)}s hotIdle=${poolStat.hotIdleCount} wave1=${plan.wave1Count} wave2=${plan.wave2Count}\n`
    );

    // Pack source archive locally while/before acquiring Wave-1
    const excludes = syncExcludesRaw
      .split(/\r?\n/)
      .map(s => s.trim())
      .filter(Boolean);
    if (excludeGit && !excludes.includes(".git")) {
      excludes.push(".git");
    }
    const tarExcludeArgs = [
      ...excludes.flatMap(pattern => ["--exclude", pattern]),
      "--exclude",
      "burst-artifacts",
    ];

    const packLocalPromise = runSubprocess(
      "tar",
      [...tarExcludeArgs, "-czf", srcArchivePath, "."],
      {
        cwd: workDir,
        env: { ...env, COPYFILE_DISABLE: "1" },
        activeProcs,
        timeoutMs: 120_000,
      }
    ).then(res => {
      if (res.code !== 0) {
        throw new BurstError("PACK_WORKSPACE_FAILED", res.stderr.trim() || `tar exit ${res.code}`);
      }
    });

    const registerWorker = (/** @type {{ slotId: string; leaseId: string; vmName: string; envName: string; host: string; sshUser: string }} */ s) => {
      const muxPath = muxSocketPath(ownerId, s.leaseId || s.slotId);
      rmSync(muxPath, { force: true });
      const target = `${s.sshUser}@${s.host}`;
      cleanupManifest.muxTargets.push({ muxPath, target });
      persistManifest();
      const worker = {
        ...s,
        muxPath,
        muxEstablished: false,
        remoteDir: `/tmp/cursor-burst/${ownerId}`,
        quarantined: false,
        quarantineReason: "",
        batchesRun: 0,
        batchesPassed: 0,
        busySec: 0,
      };
      leasedWorkers.push(worker);
      return worker;
    };

    /**
     * Deterministically tear down SSH mux (and any reverse port forwards) BEFORE releasing a quarantined VM back to the warm pool.
     * @param {typeof leasedWorkers[number]} w
     * @param {string} [reason]
     */
    const quarantineAndReleaseWorker = async (w, reason = "SSH 255") => {
      w.quarantined = true;
      w.quarantineReason = reason;
      w.muxEstablished = false;
      if (existsSync(w.muxPath)) {
        try {
          await runSubprocess(
            sshBin,
            ["-o", `ControlPath=${w.muxPath}`, "-O", "exit", `${w.sshUser}@${w.host}`],
            { env, timeoutMs: 3_000 }
          );
        } catch {
          // ignore mux exit failure
        }
        rmSync(w.muxPath, { force: true });
      }
      if (w.leaseId) {
        // Release with keepWarm='0s' so dead/disconnected SSH-255 slots cool to FROZEN instead of re-entering HOT_IDLE
        await provider.releaseLease({ leaseId: w.leaseId, ownerId, keepWarm: "0s" }).catch(() => {});
      }
    };

    /**
     * Register only non-duplicate worker slots.
     * @param {Array<{ slotId: string; leaseId: string; vmName: string; envName: string; host: string; sshUser: string }>} slots
     */
    const registerUniqueWorkers = slots => {
      /** @type {typeof leasedWorkers} */
      const added = [];
      for (const s of slots) {
        const dup = leasedWorkers.some(
          existing =>
            (s.leaseId && existing.leaseId === s.leaseId) ||
            (s.slotId && existing.slotId === s.slotId && !existing.quarantined)
        );
        if (!dup) {
          added.push(registerWorker(s));
        }
      }
      return added;
    };

    // When hotIdle === 0 (entire pool is cold/frozen), avoid serializing two ~185s VM cold-wakes
    // (Slot-0 first, then Wave-1 peers after prepare-cmd); wake Wave-1 VMs in parallel upfront.
    const eagerColdParallelWake =
      Boolean(prepareCmd) &&
      poolStat.hotIdleCount <= 0 &&
      plan.wave1Count > 1 &&
      coldBurstPolicy !== "warm-only";
    const initialAcquireCount = !prepareCmd || eagerColdParallelWake ? plan.wave1Count : 1;
    const initialRequestId = prepareCmd && !eagerColdParallelWake ? `${ownerId}-prep` : `${ownerId}-w1`;

    const [initialSlots] = await Promise.all([
      provider.acquire({
        envName,
        count: initialAcquireCount,
        ttlSec: leaseTtlSec,
        keepWarm,
        priority,
        ownerId,
        requestId: initialRequestId,
        allowPartial: true,
        runnerPid: process.pid,
        ...(affinity ? { affinity } : {}),
        purpose: buildPhasePurpose(prepareCmd && !eagerColdParallelWake ? "prepare" : "wave-1"),
      }),
      packLocalPromise,
    ]);

    if (initialSlots.length === 0) {
      throw new BurstError("EMPTY_POOL_ALLOCATION", "Wave-1 acquire returned 0 VM slots");
    }
    const wave1Workers = registerUniqueWorkers(initialSlots);
    let warmHitVms = Math.min(wave1Workers.length, poolStat.hotIdleCount);

    // Start sliding lease heartbeat loop
    heartbeatTimer = setInterval(() => {
      if (aborted) return;
      for (const w of leasedWorkers) {
        if (w.quarantined || !w.leaseId) continue;
        void provider.renew({ leaseId: w.leaseId, ttlSec: leaseTtlSec }).catch(err => {
          process.stderr.write(`[cursor-burst] renew warning (${w.vmName}): ${String(err)}\n`);
        });
      }
    }, heartbeatMs);
    if (typeof heartbeatTimer.unref === "function") heartbeatTimer.unref();

    /**
     * @param {typeof leasedWorkers[number]} w
     * @param {string} remoteScript
     * @param {Buffer | null} [stdinBytes]
     * @param {number} [timeoutMs]
     * @param {string} [stdinFile]
     */
    const sshExec = async (w, remoteScript, stdinBytes = null, timeoutMs = 900_000, stdinFile) => {
      const includeForwards = reverseForwards.length > 0 && (!w.muxEstablished || !existsSync(w.muxPath));
      const res = await runSubprocess(
        sshBin,
        [
          ...buildSshArgs(w.muxPath, knownHostsPath, reverseForwards, includeForwards),
          `${w.sshUser}@${w.host}`,
          `/bin/bash -eo pipefail -c ${shQuote(remoteScript)}`,
        ],
        { env, stdinBytes, stdinFile, activeProcs, timeoutMs }
      );
      if (res.code === 0) {
        w.muxEstablished = true;
      } else if (res.code === 255) {
        w.muxEstablished = false;
      }
      return res;
    };

    /**
     * @param {typeof leasedWorkers[number]} w
     * @param {string} archiveFile
     * @param {boolean} [alreadyPrewarmed]
     */
    const syncArchiveToWorker = async (w, archiveFile, alreadyPrewarmed = false) => {
      const codec = detectArchiveCompression(archiveFile);
      const extractCmd =
        codec === "zstd"
          ? `zstd -dc -q | tar -xf - -C ${shQuote(w.remoteDir)}/ws`
          : `tar -xzf - -C ${shQuote(w.remoteDir)}/ws`;
      const prepDirCmd = alreadyPrewarmed
        ? `mkdir -p ${shQuote(w.remoteDir)}/ws`
        : `rm -rf ${shQuote(w.remoteDir)} && mkdir -p ${shQuote(w.remoteDir)}/ws`;
      const stageHelperPart = needsCargoHelper ? ` && ${buildStageCargoHelperCmd(w.remoteDir)}` : "";
      const script = `${prepDirCmd}${stageHelperPart} && ${extractCmd}`;
      const res = await sshExec(w, script, null, 180_000, archiveFile);
      if (res.code !== 0) {
        throw new BurstError("WORKER_SYNC_FAILED", `${w.vmName}: ${res.stderr.trim() || res.stdout.trim()}`);
      }
    };

    // Prepare on Slot-0 (if prepare-cmd specified), then snapshot prepared tree for peer workers
    let broadcastArchive = srcArchivePath;
    let observedPrepSec;
    let slot0 = wave1Workers[0];
    /** @type {Set<typeof leasedWorkers[number]>} */
    const prewarmedPeers = new Set();
    if (!slot0) throw new BurstError("NO_SLOT0", "Missing Slot-0 worker");

    if (prepareCmd) {
      const prepStart = Date.now();
      let syncedSlot0 = null;
      let lastSyncErr = null;
      for (const candidate of wave1Workers) {
        try {
          await syncArchiveToWorker(candidate, srcArchivePath);
          syncedSlot0 = candidate;
          break;
        } catch (err) {
          lastSyncErr = err;
          process.stderr.write(
            `::warning::[cursor-burst] ${candidate.vmName} failed initial Slot-0 SSH sync; quarantining and trying next slot (${String(err)})\n`
          );
          await quarantineAndReleaseWorker(candidate);
        }
      }
      if (!syncedSlot0) {
        const replacementSlots = await provider.acquire({
          envName,
          count: 1,
          ttlSec: leaseTtlSec,
          keepWarm,
          priority,
          ownerId,
          requestId: `${ownerId}-prep-r1`,
          allowPartial: true,
          runnerPid: process.pid,
          ...(affinity ? { affinity } : {}),
          purpose: buildPhasePurpose("prepare-retry"),
        });
        const replacements = registerUniqueWorkers(replacementSlots);
        wave1Workers.push(...replacements);
        for (const candidate of replacements) {
          try {
            await syncArchiveToWorker(candidate, srcArchivePath);
            syncedSlot0 = candidate;
            break;
          } catch (err) {
            lastSyncErr = err;
            await quarantineAndReleaseWorker(candidate);
          }
        }
      }
      if (!syncedSlot0) {
        throw lastSyncErr || new BurstError("NO_SLOT0", "All Wave-1 VMs failed initial SSH sync");
      }
      slot0 = syncedSlot0;
      const upfrontPeers = wave1Workers.filter(w => w !== slot0 && !w.quarantined);
      const upfrontPrewarmPromise =
        upfrontPeers.length > 0
          ? Promise.all(
              upfrontPeers.map(async peer => {
                try {
                  const res = await sshExec(
                    peer,
                    `rm -rf ${shQuote(peer.remoteDir)} && mkdir -p ${shQuote(peer.remoteDir)}/ws`,
                    null,
                    30_000
                  );
                  if (res.code === 0) prewarmedPeers.add(peer);
                } catch {
                  // syncArchiveToWorker retries full setup or quarantines unreachable peers
                }
              })
            )
          : Promise.resolve();
      const priorTimingsB64 = encodePriorTimingsForPrepare(timings);
      const prepScript = buildPrepareRemoteScript({
        remoteWsDir: `${slot0.remoteDir}/ws`,
        remoteDir: slot0.remoteDir,
        prepareCmd,
        canonicalSlotSlug,
        sccacheWebdav,
        priorTimingsB64,
        env,
      });
      process.stdout.write(`::group::[Prepare · ${slot0.vmName}] ${prepareCmd}\n`);
      const prepRes = await sshExec(slot0, prepScript, null, 1_200_000);
      await upfrontPrewarmPromise;
      process.stdout.write(prepRes.stdout);
      if (prepRes.stderr) process.stderr.write(prepRes.stderr);
      process.stdout.write("::endgroup::\n");
      if (prepRes.code !== 0) {
        throw new BurstError("PREPARE_CMD_FAILED", `prepare-cmd exited with code ${prepRes.code}`);
      }
      observedPrepSec = (Date.now() - prepStart) / 1000;

      // Inspect optional post-prepare dynamic shards manifest emitted outside `ws/` (`$CURSOR_BURST_DYNAMIC_SHARDS_FILE`)
      let hasDynamicManifest = false;
      const dynRes = await sshExec(
        slot0,
        `if [ -f ${shQuote(`${slot0.remoteDir}/dynamic-shards.json`)} ]; then cat ${shQuote(`${slot0.remoteDir}/dynamic-shards.json`)}; fi`,
        null,
        30_000
      );
      if (dynRes.code === 0 && dynRes.stdout.trim()) {
        const dyn = parseDynamicShardsManifest(dynRes.stdout);
        if (dyn.present) {
          hasDynamicManifest = true;
          Object.assign(observedCargoTargets, dyn.cargoTargets);
          const existingSet = new Set(items);
          /** @type {Record<string, number>} */
          const seededDynamicPriors = {};
          let addedDynamic = 0;
          for (const entry of dyn.items) {
            if (!existingSet.has(entry.item)) {
              existingSet.add(entry.item);
              items.push(entry.item);
              addedDynamic += 1;
            }
            if (
              entry.estSec !== undefined &&
              Number.isFinite(entry.estSec) &&
              entry.estSec > 0 &&
              timings.items[entry.item] === undefined
            ) {
              seededDynamicPriors[entry.item] = entry.estSec;
            }
          }
          if (addedDynamic > 0 || items.length === 0) {
            plan = planAdaptiveBurst({
              items,
              timings: {
                ...timings,
                items: { ...seededDynamicPriors, ...timings.items },
                ...(observedPrepSec !== undefined ? { prepSec: observedPrepSec } : {}),
              },
              batchTargetSec,
              batchMaxItems,
              sharding,
              minVms,
              maxVms,
              targetDurationSec,
              hotIdleCount: poolStat.hotIdleCount,
              availableQuota: poolStat.availableQuota,
              coldBurstPolicy,
              warmUtilization,
              hasPrepareCmd: true,
            });
            process.stdout.write(
              `[cursor-burst] dynamic-shards=+${addedDynamic} totalItems=${items.length} batches=${plan.batches.length} ` +
                `estWork=${plan.totalWorkSec.toFixed(1)}s hotIdle=${poolStat.hotIdleCount} wave1=${plan.wave1Count} wave2=${plan.wave2Count}\n`
            );
          }
        }
      }
      if (items.length === 0 && !hasDynamicManifest) {
        throw new BurstError("NO_SHARD_ITEMS", "No static or dynamic shard items discovered");
      }
    }

    // Stage-2 Lazy Peer Acquire + Binary-safe archive pull from Slot-0 after prepareCmd completes
    const bgAcquireController = new AbortController();
    const activeWave1Count = wave1Workers.filter(w => !w.quarantined).length;
    const lazyPeerCount =
      prepareCmd && plan.batches.length > 0 ? Math.max(0, plan.wave1Count - activeWave1Count) : 0;
    const lazyWave1RequestId = initialRequestId === `${ownerId}-w1` ? `${ownerId}-w1-more` : `${ownerId}-w1`;
    const needPreparedPull =
      Boolean(prepareCmd) &&
      plan.batches.length > 0 &&
      (lazyPeerCount > 0 || wave1Workers.some(w => w !== slot0 && !w.quarantined) || plan.wave2Count > 0);
    let lazyPeersResolved = lazyPeerCount <= 0;
    /** @type {Array<{ slotId: string; leaseId: string; vmName: string; envName: string; host: string; sshUser: string }>} */
    let rawLazyPeers = [];
    let lazyRawAcquirePromise = Promise.resolve(/** @type {typeof rawLazyPeers} */ ([]));
    let lazyDeferredToBackground = false;

    if (needPreparedPull) {
      const pullStartMs = Date.now();
      const archiveCodec = (env.CURSOR_BURST_ARCHIVE_CODEC || "auto").trim().toLowerCase();
      const remoteExcludes = excludes.map(p => `--exclude=${shQuote(p)}`).join(" ");
      const remotePullCmd =
        archiveCodec === "gzip"
          ? `cd ${shQuote(slot0.remoteDir)}/ws && COPYFILE_DISABLE=1 tar ${remoteExcludes} -czf - .`
          : `cd ${shQuote(slot0.remoteDir)}/ws && if command -v zstd >/dev/null 2>&1; then COPYFILE_DISABLE=1 tar ${remoteExcludes} -cf - . | zstd -1 -T0 -q; else COPYFILE_DISABLE=1 tar ${remoteExcludes} -czf - .; fi`;
      const pullPreparedPromise = new Promise((resolvePull, rejectPull) => {
        const errChunks = /** @type {Buffer[]} */ ([]);
        const outStream = createWriteStream(prepArchivePath);
        let settled = false;
        const failPull = (/** @type {Error} */ err) => {
          if (settled) return;
          settled = true;
          outStream.destroy();
          rmSync(prepArchivePath, { force: true });
          rejectPull(err);
        };
        const child = spawn(
          sshBin,
          [
            ...buildSshArgs(slot0.muxPath, knownHostsPath),
            `${slot0.sshUser}@${slot0.host}`,
            `/bin/bash -eo pipefail -c ${shQuote(remotePullCmd)}`,
          ],
          { env, stdio: ["ignore", "pipe", "pipe"] }
        );
        activeProcs.add(child);
        outStream.on("error", err => {
          child.kill("SIGTERM");
          failPull(err);
        });
        child.stdout.pipe(outStream);
        child.stderr.on("data", c => errChunks.push(Buffer.from(c)));
        child.on("error", err => {
          activeProcs.delete(child);
          failPull(err);
        });
        child.on("close", code => {
          activeProcs.delete(child);
          if (code !== 0) {
            failPull(new BurstError("PULL_PREPARED_ARCHIVE_FAILED", Buffer.concat(errChunks).toString("utf8")));
          } else {
            outStream.end(() => {
              if (settled) return;
              settled = true;
              broadcastArchive = prepArchivePath;
              resolvePull(undefined);
            });
          }
        });
      });

      lazyRawAcquirePromise =
        lazyPeerCount > 0
          ? provider
              .acquire({
                envName,
                count: lazyPeerCount,
                ttlSec: leaseTtlSec,
                keepWarm,
                priority,
                ownerId,
                requestId: lazyWave1RequestId,
                allowPartial: true,
                runnerPid: process.pid,
                ...(affinity ? { affinity } : {}),
                purpose: buildPhasePurpose("wave-1"),
                signal: bgAcquireController.signal,
              })
              .then(slots => {
                rawLazyPeers = slots;
                lazyPeersResolved = true;
                return slots;
              })
              .catch(err => {
                lazyPeersResolved = true;
                if (!bgAcquireController.signal.aborted) {
                  process.stderr.write(
                    `[cursor-burst] warning: lazy Wave-1 peer acquire degraded to Slot-0: ${String(err)}\n`
                  );
                }
                return [];
              })
          : Promise.resolve([]);

      await pullPreparedPromise;
      const prepBytes = existsSync(prepArchivePath) ? statSync(prepArchivePath).size : 0;
      const prepCodec = detectArchiveCompression(prepArchivePath);
      process.stdout.write(
        `[cursor-burst] pulled prepared workspace (${(prepBytes / (1024 * 1024)).toFixed(2)} MiB, codec=${prepCodec}) in ${((Date.now() - pullStartMs) / 1000).toFixed(2)}s\n`
      );

      // Bounded warm-pickup grace window: warm peers arrive in <2-3s and join Wave-1 before dispatch,
      // while any freeze-cliff cold wake (>grace) never head-of-line blocks Slot-0 or already-ready peers.
      const parsedGraceMs = Number.parseInt(env.CURSOR_BURST_LAZY_PEER_GRACE_MS ?? "8000", 10);
      const lazyPeerGraceMs = Number.isFinite(parsedGraceMs) && parsedGraceMs >= 0 ? parsedGraceMs : 8_000;
      if (!lazyPeersResolved) {
        const remainingGraceMs = Math.max(0, lazyPeerGraceMs - (Date.now() - pullStartMs));
        if (remainingGraceMs > 0) {
          await Promise.race([
            lazyRawAcquirePromise,
            new Promise(res => {
              const t = setTimeout(res, remainingGraceMs);
              if (typeof t.unref === "function") t.unref();
            }),
          ]);
        }
      }

      if (lazyPeersResolved) {
        if (rawLazyPeers.length > 0) {
          const addedPeers = registerUniqueWorkers(rawLazyPeers);
          wave1Workers.push(...addedPeers);
          warmHitVms = Math.min(wave1Workers.filter(w => !w.quarantined).length, poolStat.hotIdleCount);
          await Promise.all(
            addedPeers.map(async peer => {
              if (peer.quarantined) return;
              try {
                const res = await sshExec(
                  peer,
                  `rm -rf ${shQuote(peer.remoteDir)} && mkdir -p ${shQuote(peer.remoteDir)}/ws`,
                  null,
                  30_000
                );
                if (res.code === 0) {
                  prewarmedPeers.add(peer);
                }
              } catch {
                // syncArchiveToWorker retries full directory setup or quarantines unreachable peers
              }
            })
          );
        }
      } else {
        lazyDeferredToBackground = true;
        process.stdout.write(
          `[cursor-burst] lazy Wave-1 peer acquire still waking after ${(lazyPeerGraceMs / 1000).toFixed(1)}s; dispatching ready worker(s) without barrier\n`
        );
      }
    }

    // Shared Work-Stealing Queue
    const queue = [...plan.batches];
    /** @type {Record<string, number>} */
    const observedItemSec = {};
    /** @type {Array<{ batchId: number; vmName: string; code: number; items: string[]; output: string }>} */
    const failures = [];
    let serialCpuSec = 0;
    let stopDispatch = false;

    /**
     * @param {typeof leasedWorkers[number]} w
     * @param {number} workerIdx
     */
    const runWorkerLoop = async (w, workerIdx) => {
      if (w.quarantined) return;
      while (!aborted && !stopDispatch) {
        const batch = queue.shift();
        if (!batch) break;
        const bStart = Date.now();
        const itemPayload = Buffer.from(batch.items.join("\n") + "\n", "utf8");
        const batchTmp = `${w.remoteDir}/tmp-b${batch.id}`;
        const shardFile = `${batchTmp}/items.txt`;
        const quotedItems = batch.items.map(shQuote).join(" ");
        const remoteCmd = [
          ...buildForwardedGitEnvExports(env),
          `export CURSOR_BURST_CARGO_HELPER=${shQuote(`${w.remoteDir}/cargo_burst.py`)}`,
          ...(canonicalSlotSlug ? [`export CURSOR_BURST_CANONICAL_SLUG=${shQuote(canonicalSlotSlug)}`] : []),
          `mkdir -p ${shQuote(batchTmp)}`,
          `cat > ${shQuote(shardFile)}`,
          `cleanup_b() { rm -rf ${shQuote(batchTmp)} >/dev/null 2>&1 || true; }`,
          `trap cleanup_b EXIT`,
          `cd ${shQuote(w.remoteDir)}/ws`,
          `export TMPDIR=${shQuote(batchTmp)} BURST_SHARD_FILE=${shQuote(shardFile)} BURST_WORKER_INDEX=${workerIdx} BURST_SLOT_ID=${shQuote(w.slotId)}`,
          `export BURST_SHARD_ITEMS=${shQuote(batch.items.join(" "))}`,
          `set -- ${quotedItems}`,
          shardCmd,
        ].join("\n");

        const res = await sshExec(w, remoteCmd, itemPayload, 900_000);
        const elapsedSec = Math.max(0.02, (Date.now() - bStart) / 1000);

        if (!aborted && res.code === 255 && batch.retries < 1) {
          batch.retries += 1;
          queue.unshift(batch);
          process.stderr.write(
            `::warning::[cursor-burst] ${w.vmName} SSH transport disconnected (exit 255); quarantining slot and re-queuing shard #${batch.id}\n`
          );
          await quarantineAndReleaseWorker(w, "SSH 255");
          return;
        }

        // Poison-worker fast-fail circuit breaker: prevent one broken/misconfigured VM in a multi-VM pool
        // (0 prior passed batches, <2.0s instant exit) from draining and failing the entire shared queue.
        const healthyPeerExists = leasedWorkers.some(other => other !== w && !other.quarantined);
        if (
          !aborted &&
          res.code !== 0 &&
          w.batchesPassed === 0 &&
          elapsedSec < 2.0 &&
          batch.retries < 1 &&
          healthyPeerExists
        ) {
          batch.retries += 1;
          queue.unshift(batch);
          process.stderr.write(
            `::warning::[cursor-burst] ${w.vmName} failed initial shard #${batch.id} in ${elapsedSec.toFixed(2)}s (exit ${res.code}) with 0 prior passes; quarantining suspect worker and re-queuing on peer VM\n`
          );
          await quarantineAndReleaseWorker(w, `Fast-Fail exit ${res.code}`);
          return;
        }

        w.batchesRun += 1;
        if (res.code === 0) {
          w.batchesPassed += 1;
        }
        w.busySec += elapsedSec;
        serialCpuSec += elapsedSec;

        const totalPriorWeight = batch.itemWeights.reduce((a, b) => a + b, 0) || batch.items.length;
        batch.items.forEach((it, idx) => {
          const share = (batch.itemWeights[idx] ?? 1) / totalPriorWeight;
          observedItemSec[it] = elapsedSec * share;
        });

        const combinedOut = [res.stdout.trimEnd(), res.stderr.trimEnd()].filter(Boolean).join("\n");
        if (res.code === 0) {
          process.stdout.write(
            `::group::[Shard #${batch.id} · ${w.vmName} · ${elapsedSec.toFixed(2)}s] ${batch.items.length} item(s) passed\n`
          );
          if (combinedOut) process.stdout.write(`${combinedOut}\n`);
          process.stdout.write("::endgroup::\n");
        } else {
          failures.push({
            batchId: batch.id,
            vmName: w.vmName,
            code: res.code,
            items: batch.items,
            output: combinedOut,
          });
          process.stderr.write(
            `\n::error::[Shard #${batch.id} · ${w.vmName}] failed (exit ${res.code}) on: ${batch.items.join(", ")}\n`
          );
          if (combinedOut) process.stderr.write(`${combinedOut}\n`);
          if (failFast) {
            stopDispatch = true;
          }
        }
      }
    };

    const streamWave1Immediately =
      Boolean(prepareCmd) && queue.length > Math.max(4, wave1Workers.length * 2);

    /** @type {Promise<void>[]} */
    let workerPromises;
    if (streamWave1Immediately) {
      // Zero-barrier streaming dispatch: Slot-0 starts executing shard #1 immediately while each
      // peer enters work-stealing as soon as its own archive extraction finishes.
      workerPromises = wave1Workers.map(async (w, idx) => {
        if (w.quarantined) return;
        if (w !== slot0) {
          try {
            await syncArchiveToWorker(w, broadcastArchive, prewarmedPeers.has(w));
          } catch (err) {
            process.stderr.write(
              `::warning::[cursor-burst] ${w.vmName} failed initial SSH workspace sync; quarantining slot (${String(err)})\n`
            );
            await quarantineAndReleaseWorker(w);
            return;
          }
        }
        await runWorkerLoop(w, idx);
      });
    } else {
      await Promise.all(
        wave1Workers.map(async w => {
          if (w.quarantined) return;
          if (w === slot0 && prepareCmd) return;
          try {
            await syncArchiveToWorker(w, broadcastArchive, prewarmedPeers.has(w));
          } catch (err) {
            process.stderr.write(
              `::warning::[cursor-burst] ${w.vmName} failed initial SSH workspace sync; quarantining slot (${String(err)})\n`
            );
            await quarantineAndReleaseWorker(w);
          }
        })
      );
      workerPromises = wave1Workers.map((w, idx) => runWorkerLoop(w, idx));
    }

    /** @type {Promise<void>[]} */
    const dynamicWorkerPromises = [];

    // Async Late Wave-1 Join (when lazy peer acquire exceeded warm-pickup grace due to a freeze-cliff wake)
    let lazyPeerJoinPromise = Promise.resolve();
    if (lazyDeferredToBackground) {
      lazyPeerJoinPromise = (async () => {
        const lateSlots = await lazyRawAcquirePromise;
        if (!lateSlots || lateSlots.length === 0) return;
        if (aborted || stopDispatch || failures.length > 0 || queue.length === 0) {
          for (const s of lateSlots) {
            if (s.leaseId) {
              void provider.releaseLease({ leaseId: s.leaseId, ownerId, keepWarm }).catch(() => {});
            }
          }
          return;
        }
        const addedLatePeers = registerUniqueWorkers(lateSlots);
        wave1Workers.push(...addedLatePeers);
        warmHitVms = Math.min(wave1Workers.filter(w => !w.quarantined).length, poolStat.hotIdleCount);
        const p = Promise.all(
          addedLatePeers.map(async w => {
            if (w.quarantined || aborted || stopDispatch || queue.length === 0) return;
            const workerIdx = leasedWorkers.indexOf(w);
            try {
              await syncArchiveToWorker(w, broadcastArchive);
              await runWorkerLoop(w, workerIdx >= 0 ? workerIdx : wave1Workers.length);
            } catch (err) {
              process.stderr.write(`[cursor-burst] late Wave-1 worker ${w.vmName} skipped: ${String(err)}\n`);
              await quarantineAndReleaseWorker(w);
            }
          })
        ).then(() => {});
        dynamicWorkerPromises.push(p);
        await p;
      })();
    }

    // Async Wave-2 Cold-Burst Join: start acquiring immediately without blocking Wave-1!
    let wave2Promise = Promise.resolve();
    if (plan.wave2Count > 0) {
      wave2Promise = (async () => {
        try {
          if (aborted || stopDispatch || failures.length > 0 || queue.length === 0) return;
          const wave2Slots = await provider.acquire({
            envName,
            count: plan.wave2Count,
            ttlSec: leaseTtlSec,
            keepWarm,
            priority,
            ownerId,
            requestId: `${ownerId}-w2`,
            allowPartial: true,
            runnerPid: process.pid,
            ...(affinity ? { affinity } : {}),
            purpose: buildPhasePurpose("wave-2"),
            signal: bgAcquireController.signal,
          });
          const wave2Workers = wave2Slots.map(registerWorker);
          if (aborted || stopDispatch || failures.length > 0 || queue.length === 0) {
            for (const w of wave2Workers) {
              if (w.leaseId) {
                void provider.releaseLease({ leaseId: w.leaseId, ownerId, keepWarm }).catch(() => {});
              }
            }
            return;
          }
          const p = Promise.all(
            wave2Workers.map(async (w, offset) => {
              if (aborted || stopDispatch || queue.length === 0) return;
              try {
                await syncArchiveToWorker(w, broadcastArchive);
                await runWorkerLoop(w, wave1Workers.length + offset);
              } catch (err) {
                process.stderr.write(`[cursor-burst] Wave-2 worker ${w.vmName} skipped: ${String(err)}\n`);
                await quarantineAndReleaseWorker(w);
              }
            })
          ).then(() => {});
          dynamicWorkerPromises.push(p);
          await p;
        } catch (err) {
          if (!bgAcquireController.signal.aborted) {
            process.stderr.write(`[cursor-burst] Wave-2 elastic expansion skipped: ${String(err)}\n`);
          }
        }
      })();
    }

    await Promise.all(workerPromises);
    while (dynamicWorkerPromises.length > 0) {
      const batchPromises = dynamicWorkerPromises.splice(0, dynamicWorkerPromises.length);
      await Promise.all(batchPromises);
    }
    if (queue.length === 0 || stopDispatch || aborted || failures.length > 0) {
      bgAcquireController.abort();
    }
    await Promise.allSettled([lazyPeerJoinPromise, wave2Promise]);

    // Fallback recovery if ALL Wave-1 workers suffered SSH 255 disconnect while items remained
    if (!aborted && !stopDispatch && queue.length > 0 && failures.length === 0) {
      const rescueSlots = await provider.acquire({
        envName,
        count: 1,
        ttlSec: leaseTtlSec,
        keepWarm,
        priority,
        ownerId,
        requestId: `${ownerId}-rescue`,
        allowPartial: true,
        runnerPid: process.pid,
        ...(affinity ? { affinity } : {}),
        purpose: buildPhasePurpose("rescue"),
      });
      if (rescueSlots[0]) {
        const rw = registerWorker(rescueSlots[0]);
        await syncArchiveToWorker(rw, broadcastArchive);
        await runWorkerLoop(rw, leasedWorkers.length - 1);
      }
    }

    if (!aborted && !stopDispatch && failures.length === 0 && queue.length > 0) {
      throw new BurstError(
        "UNEXECUTED_SHARDS_REMAINING",
        `${queue.length} micro-batch(es) remained unexecuted after worker exhaustion`
      );
    }

    // Optional finalize-cmd on healthy worker (prefer Slot-0)
    if (!aborted && failures.length === 0 && finalizeCmd) {
      const finalWorker = leasedWorkers.find(w => !w.quarantined);
      if (!finalWorker) {
        throw new BurstError("NO_HEALTHY_WORKER", "No non-quarantined VM worker remained for finalize-cmd");
      }
      process.stdout.write(`::group::[Finalize · ${finalWorker.vmName}] ${finalizeCmd}\n`);
      const finRes = await sshExec(
        finalWorker,
        [...buildForwardedGitEnvExports(env), `cd ${shQuote(finalWorker.remoteDir)}/ws`, finalizeCmd].join("\n"),
        null,
        600_000
      );
      process.stdout.write(finRes.stdout);
      if (finRes.stderr) process.stderr.write(finRes.stderr);
      process.stdout.write("::endgroup::\n");
      if (finRes.code !== 0) {
        throw new BurstError("FINALIZE_CMD_FAILED", `finalize-cmd exited with code ${finRes.code}`);
      }
    }

    // Optional artifact collection + clean remote ephemeral workspace on all healthy workers
    const collectGlobs = collectGlobsRaw
      .split(/\r?\n/)
      .map(s => s.trim())
      .filter(
        s =>
          s.length > 0 &&
          /^[A-Za-z0-9._/*?-]+$/.test(s) &&
          !s.startsWith("/") &&
          !s.startsWith("-") &&
          !s.includes("..")
      );

    await Promise.all(
      leasedWorkers
        .filter(w => !w.quarantined)
        .map(async w => {
          if (collectGlobs.length > 0) {
            const rawSlotDir = w.slotId || w.vmName || "worker";
            const safeSlotDir =
              /^[A-Za-z0-9._-]+$/.test(rawSlotDir) && !rawSlotDir.includes("..")
                ? rawSlotDir
                : createHash("sha1").update(rawSlotDir).digest("hex").slice(0, 12);
            const outDir = resolve(workDir, "burst-artifacts", safeSlotDir);
            mkdirSync(outDir, { recursive: true });
            const expr = collectGlobs.join(" ");
            const tmpTar = join(outDir, ".collect.tar.gz");
            await new Promise(resolveCol => {
              const outStream = createWriteStream(tmpTar);
              let wroteBytes = false;
              const child = spawn(
                sshBin,
                [
                  ...buildSshArgs(w.muxPath, knownHostsPath),
                  `${w.sshUser}@${w.host}`,
                  `/bin/bash -c ${shQuote(`cd ${shQuote(w.remoteDir)}/ws && shopt -s nullglob globstar 2>/dev/null || true; files=(${expr}); if [ "\${#files[@]}" -gt 0 ]; then COPYFILE_DISABLE=1 tar -czf - -- "\${files[@]}"; fi`)}`,
                ],
                { env, stdio: ["ignore", "pipe", "ignore"] }
              );
              child.stdout.on("data", c => {
                if (c.length > 0) wroteBytes = true;
              });
              child.stdout.pipe(outStream);
              child.on("close", async () => {
                outStream.end(async () => {
                  if (wroteBytes && existsSync(tmpTar)) {
                    await runSubprocess("tar", ["--no-same-owner", "-xzf", tmpTar, "-C", outDir], { env });
                  }
                  rmSync(tmpTar, { force: true });
                  resolveCol(undefined);
                });
              });
            });
          }
          await sshExec(w, `rm -rf ${shQuote(w.remoteDir)}`, null, 15_000).catch(() => {});
        })
    );

    // Update EWMA timings ledger when run completed without failures
    if (
      failures.length === 0 &&
      (Object.keys(observedItemSec).length > 0 || Object.keys(observedCargoTargets).length > 0)
    ) {
      saveTimingsLedger(
        timingsPath,
        timings,
        observedItemSec,
        observedPrepSec,
        0.35,
        persistentTimingsPath,
        observedCargoTargets
      );
    }

    const wallClockSec = Math.max(0.1, (Date.now() - startedMs) / 1000);
    const effectiveSerial = serialCpuSec + (observedPrepSec ?? 0);
    const speedup = effectiveSerial / wallClockSec;

    setOutput("owner-id", ownerId, env);
    setOutput("provider-mode", provider.mode, env);
    setOutput("leased-vms", leasedWorkers.length, env);
    setOutput("warm-hit-vms", warmHitVms, env);
    setOutput("shard-items-count", items.length, env);
    setOutput("serial-cpu-sec", effectiveSerial.toFixed(2), env);
    setOutput("wall-clock-sec", wallClockSec.toFixed(2), env);
    setOutput("speedup-factor", speedup.toFixed(2), env);

    const summaryRows = leasedWorkers
      .map(
        w =>
          `| \`${w.vmName}\` | \`${w.envName}\` | ${w.batchesRun} | ${w.busySec.toFixed(1)}s | ${w.quarantined ? `Quarantined (${w.quarantineReason || "SSH 255"})` : "Released Warm"} |`
      )
      .join("\n");

    const failureDigest = formatFailureDigest(failures);

    appendStepSummary(
      [
        `### Cursor Burst CI Summary (${failures.length === 0 ? "Passed" : "Failed"})`,
        "",
        `- **Provider**: \`${provider.mode}\` · **Owner**: \`${ownerId}\` · **VMs Leased**: **${leasedWorkers.length}** (${warmHitVms} warm hit)`,
        `- **Items / Micro-Batches**: **${items.length}** items across **${plan.batches.length}** batches`,
        `- **Cumulative Compute vs. Wall Clock**: **${effectiveSerial.toFixed(1)}s** -> **${wallClockSec.toFixed(1)}s** (**${speedup.toFixed(2)}x** effective speedup)`,
        "",
        "| Worker VM | Environment | Batches Executed | Busy Compute | Final State |",
        "| :--- | :--- | ---: | ---: | :--- |",
        summaryRows,
        ...(failureDigest.markdownDigest ? [failureDigest.markdownDigest] : []),
      ].join("\n"),
      env
    );

    if (failures.length > 0) {
      if (failureDigest.stderrDigest) {
        process.stderr.write(failureDigest.stderrDigest);
      }
      throw new BurstError(
        "SHARD_EXECUTION_FAILED",
        `${failures.length} micro-batch(es) failed across ${items.length} shard items`
      );
    }

    return {
      ownerId,
      providerMode: provider.mode,
      leasedVms: leasedWorkers.length,
      warmHitVms,
      itemsCount: items.length,
      wallClockSec,
      serialCpuSec: effectiveSerial,
    };
  } finally {
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
    await teardownOnce();
  }
}

/**
 * @param {{ env?: NodeJS.ProcessEnv }} [opts]
 */
export async function executePostCleanup(opts = {}) {
  const env = opts.env ?? process.env;
  const manifestPath = getState("BURST_MANIFEST_PATH", env);
  const rawJson = getState("BURST_CLEANUP_JSON", env);
  const ownerId = getState("BURST_OWNER_ID", env);

  let manifest = null;
  if (manifestPath && existsSync(manifestPath)) {
    try {
      manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
    } catch {
      // fallback to state JSON
    }
  }
  if (!manifest && rawJson) {
    try {
      manifest = JSON.parse(rawJson);
    } catch {
      // fallback to bare ownerId
    }
  }
  if (!manifest && ownerId) {
    manifest = {
      ownerId,
      brokerSocket: getInput("broker-socket", "", env) || env.CURSOR_USE_BROKER_SOCK || "",
      keepWarm: getInput("keep-warm", "15m", env),
      tempPaths: manifestPath ? [manifestPath] : [],
      muxTargets: [],
    };
  }
  if (!manifest || !manifest.ownerId) {
    return { skipped: true };
  }
  await performZeroOrphanCleanup({ ...manifest, env });
  return { skipped: false, ownerId: manifest.ownerId };
}
