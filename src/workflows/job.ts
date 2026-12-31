import type { Database } from "bun:sqlite";
import { createHash, randomBytes } from "node:crypto";
import {
  existsSync,
  lstatSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, relative, resolve } from "node:path";
import { gzipSync } from "node:zlib";
import { Clock, Context, Effect, Layer, Option, Schema } from "effect";
import {
  currentEpochSeconds,
  formatIsoTimestamp,
  liveClockEpochSecondsSync,
  liveClockMillisSync,
} from "../kernel/clock.ts";
import {
  buildDelegationEnvSnippetForPrompt,
  resolvePoolDelegationStore,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
} from "../modules/bridge/delegation.ts";
import { cascadeRevokeDelegationsForParent } from "../modules/pool/service.ts";
import {
  bundlePull,
  DEFAULT_ARTIFACTS_DIR,
  DEFAULT_BUNDLE_CHUNK_MB,
  DEFAULT_BUNDLE_PULL_CONCURRENCY,
  DEFAULT_BUNDLE_PULL_MAX_BYTES,
  DEFAULT_BUNDLE_PULL_RETRIES,
  DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
  validateBundleName,
} from "../modules/artifacts/bundle.ts";
import { ArtifactDownloader, downloadArtifact, type DownloadOptions } from "../modules/artifacts/download.ts";
import { loadUserConfig, tryLoadUserConfigSync } from "../platform/config.ts";
import { resolveEnvironmentCapabilities } from "../modules/env/environments.ts";
import { CursorApi } from "../platform/cursor-api.ts";
import { assertInput, Fault, redact } from "../kernel/errors.ts";
import * as operations from "../modules/agents/operations.ts";
import { defaultStateDir, QuotaStore } from "../platform/quota.ts";
import { resolveStateDbTarget, StateDb, type StateDbService } from "../platform/sqlite.ts";
import { prepareArtifactsRoot, resolveSafeArtifactOutput } from "./run-task.ts";
import { shellQuote, vmSync, vmUp } from "../modules/vm/service.ts";
import { vmDown } from "./vm-lifecycle.ts";

export const JOB_STATES = [
  "submitted",
  "running",
  "paused_epoch",
  "succeeded",
  "failed",
  "pulled",
  "cancelled",
  "archived",
] as const;
export type JobState = (typeof JOB_STATES)[number];
export type JobPlatform = "linux" | "macos" | "windows" | "unknown";

export const DEFAULT_JOB_DRAIN_AFTER_SECONDS = 40 * 60; // 40m safe single-turn window
export const DEFAULT_WINDOWS_ARTIFACTS_DIR = "C:/opt/cursor/artifacts";
export const MAX_INLINE_PUSH_TAR_GZ_BYTES = 192 * 1024; // 192 KiB inline threshold
export const SINGLE_TURN_FOREGROUND_TIMEOUT_MS = 84_600_000;

const JOB_ID_RE = /^job_[a-z0-9]{8,32}$/;
const EPOCH_FENCE_RE = /^ep_\d{4}_[a-f0-9]{8}$/;

export const JobResultArtifactSchema = Schema.Struct({
  schema: Schema.Literal("v1"),
  jobId: Schema.String,
  epoch: Schema.Number,
  epochFence: Schema.String,
  exitCode: Schema.Number,
  pausedEpoch: Schema.Boolean,
  drainTimedOut: Schema.optional(Schema.Boolean),
  platform: Schema.Literals(["linux", "macos", "windows", "unknown"]),
  durationMs: Schema.Number,
  bundleName: Schema.String,
  hasBundle: Schema.Boolean,
  bundleError: Schema.optional(Schema.String),
  completedAt: Schema.String,
});
export type JobResultArtifact = typeof JobResultArtifactSchema.Type;

export const JobRecordSchema = Schema.Struct({
  schema: Schema.Literal("v1"),
  jobId: Schema.String,
  requestId: Schema.String,
  account: Schema.String,
  fingerprint: Schema.String,
  agentId: Schema.String,
  runId: Schema.optional(Schema.String),
  state: Schema.Literals(JOB_STATES),
  platform: Schema.Literals(["linux", "macos", "windows", "unknown"]),
  envName: Schema.optional(Schema.String),
  target: Schema.String,
  tier: Schema.optional(Schema.String),
  resolvedModel: Schema.optional(Schema.String),
  command: Schema.String,
  artifactsDir: Schema.String,
  bundleName: Schema.String,
  chunkMb: Schema.Number,
  drainAfterSeconds: Schema.Number,
  epochCurrent: Schema.Number,
  epochMax: Schema.Number,
  epochFence: Schema.String,
  resumeCount: Schema.Number,
  stagedMode: Schema.Literals(["none", "inline", "vm-push"]),
  remoteWorkdir: Schema.String,
  exitCode: Schema.optional(Schema.Number),
  pausedEpoch: Schema.optional(Schema.Boolean),
  hasBundle: Schema.optional(Schema.Boolean),
  durationMs: Schema.optional(Schema.Number),
  rawCostCents: Schema.optional(Schema.Number),
  chargedCents: Schema.optional(Schema.Number),
  pulledDir: Schema.optional(Schema.String),
  pulledTarSha256: Schema.optional(Schema.String),
  archived: Schema.Boolean,
  error: Schema.optional(Schema.String),
  createdAt: Schema.String,
  updatedAt: Schema.String,
});
export type JobRecord = typeof JobRecordSchema.Type;

const ALLOWED_JOB_TRANSITIONS: Readonly<Record<JobState, ReadonlySet<JobState>>> = {
  submitted: new Set(["submitted", "running", "paused_epoch", "succeeded", "failed", "cancelled", "archived"]),
  running: new Set(["running", "paused_epoch", "succeeded", "failed", "cancelled", "archived"]),
  paused_epoch: new Set(["paused_epoch", "running", "failed", "cancelled", "pulled", "archived"]),
  succeeded: new Set(["succeeded", "pulled", "archived"]),
  failed: new Set(["failed", "running", "pulled", "archived"]),
  pulled: new Set(["pulled", "archived"]),
  cancelled: new Set(["cancelled", "pulled", "archived"]),
  archived: new Set(["archived"]),
};

export function isValidJobTransition(from: JobState, to: JobState): boolean {
  return ALLOWED_JOB_TRANSITIONS[from].has(to);
}

export function parseDurationSeconds(raw: string | number | undefined, flagName = "--drain-after"): number {
  if (raw === undefined) return DEFAULT_JOB_DRAIN_AFTER_SECONDS;
  if (typeof raw === "number") {
    assertInput(Number.isInteger(raw) && raw >= 1 && raw <= 84_600, `${flagName} must be between 1s and 84600s.`);
    return raw;
  }
  const trimmed = raw.trim().toLowerCase();
  const match = trimmed.match(/^(\d+)(s|m|h)?$/);
  assertInput(match !== null, `Invalid duration "${raw}" for ${flagName}. Expected e.g. "40m", "120s", or "1h".`);
  const amount = Number.parseInt(match![1]!, 10);
  const unit = match![2] ?? "s";
  const mult = unit === "h" ? 3600 : unit === "m" ? 60 : 1;
  const seconds = amount * mult;
  assertInput(Number.isInteger(seconds) && seconds >= 1 && seconds <= 84_600, `${flagName} must resolve between 1s and 84600s.`);
  return seconds;
}

export function mintJobId(nowMs = liveClockMillisSync()): string {
  return `job_${nowMs.toString(36)}${randomBytes(4).toString("hex")}`;
}

export function mintEpochFence(epoch: number): string {
  assertInput(Number.isInteger(epoch) && epoch >= 1 && epoch <= 9999, "Epoch must be between 1 and 9999.");
  return `ep_${String(epoch).padStart(4, "0")}_${randomBytes(4).toString("hex")}`;
}

export function validateJobId(id: string): string {
  const trimmed = id.trim();
  assertInput(JOB_ID_RE.test(trimmed), `Invalid job ID "${id}". Expected job_<alnum>.`);
  return trimmed;
}

export function classifyJobPlatform(raw: string | undefined, authoritativePlatform?: string): JobPlatform {
  const auth = (authoritativePlatform ?? "").trim().toLowerCase();
  if (auth === "macos" || auth === "darwin") return "macos";
  if (auth === "windows" || auth === "win32") return "windows";
  if (auth === "linux") return "linux";
  const lower = (raw ?? "").trim().toLowerCase();
  if (lower === "darwin" || lower === "macos" || lower.includes("macos")) return "macos";
  if (lower === "windows" || lower === "win32" || lower.includes("windows") || /(?:^|[-_])win(?:[-_]|$)/.test(lower)) return "windows";
  if (lower === "linux" || lower.includes("linux")) return "linux";
  return "unknown";
}

type JobRow = {
  job_id: string;
  request_id: string;
  account: string;
  fingerprint: string;
  agent_id: string;
  run_id: string | null;
  state: string;
  platform: string;
  bundle_name: string;
  epoch_current: number;
  epoch_max: number;
  epoch_fence: string;
  resume_count: number;
  updated_at: string;
  data: string;
};

export class JobStore extends Context.Service<JobStore, {
  readonly insert: (record: JobRecord) => Effect.Effect<JobRecord, Fault>;
  readonly get: (jobId: string) => Effect.Effect<JobRecord, Fault>;
  readonly getByRequestId: (requestId: string) => Effect.Effect<JobRecord | undefined, Fault>;
  readonly latest: () => Effect.Effect<JobRecord, Fault>;
  readonly update: (jobId: string, patch: Partial<JobRecord>, allowedFrom?: ReadonlyArray<JobState>) => Effect.Effect<JobRecord, Fault>;
  readonly list: (options?: { readonly state?: JobState | undefined; readonly limit?: number | undefined }) => Effect.Effect<ReadonlyArray<JobRecord>, Fault>;
}>()("cursor-use/JobStore") {}

function ensureJobsSchema(db: Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS jobs (
      job_id TEXT PRIMARY KEY,
      request_id TEXT NOT NULL UNIQUE,
      account TEXT NOT NULL,
      fingerprint TEXT NOT NULL,
      agent_id TEXT NOT NULL,
      run_id TEXT,
      state TEXT NOT NULL,
      platform TEXT NOT NULL DEFAULT 'unknown',
      bundle_name TEXT NOT NULL,
      epoch_current INTEGER NOT NULL DEFAULT 1,
      epoch_max INTEGER NOT NULL DEFAULT 1,
      epoch_fence TEXT NOT NULL,
      resume_count INTEGER NOT NULL DEFAULT 0,
      updated_at TEXT NOT NULL,
      data TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state, updated_at DESC);
    CREATE INDEX IF NOT EXISTS idx_jobs_agent ON jobs(agent_id);
  `);
}

export function makeJobStore(target: string | StateDbService = defaultStateDir()): typeof JobStore.Service {
  const stateDb = resolveStateDbTarget(target);
  const using = <A>(body: (db: Database) => A): Effect.Effect<A, Fault> =>
    stateDb.using("Unable to read or update cursor-use job ledger.", "jobs_v1", ensureJobsSchema, body);
  const usingIso = <A>(body: (db: Database, nowIso: string) => A): Effect.Effect<A, Fault> =>
    stateDb.usingAt("Unable to read or update cursor-use job ledger.", "jobs_v1", ensureJobsSchema, undefined, (db, nowMs) =>
      body(db, formatIsoTimestamp(nowMs)),
    );

  const decodeRow = (row: JobRow): JobRecord => Schema.decodeUnknownSync(JobRecordSchema)(JSON.parse(row.data));

  return {
    insert: (record) => using((db) => db.transaction(() => {
      const safe: JobRecord = {
        ...record,
        ...(record.error !== undefined ? { error: redact(record.error) } : {}),
      };
      db.query(`
        INSERT INTO jobs (
          job_id, request_id, account, fingerprint, agent_id, run_id, state, platform,
          bundle_name, epoch_current, epoch_max, epoch_fence, resume_count, updated_at, data
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).run(
        safe.jobId,
        safe.requestId,
        safe.account,
        safe.fingerprint,
        safe.agentId,
        safe.runId ?? null,
        safe.state,
        safe.platform,
        safe.bundleName,
        safe.epochCurrent,
        safe.epochMax,
        safe.epochFence,
        safe.resumeCount,
        safe.updatedAt,
        JSON.stringify(safe),
      );
      return safe;
    }).immediate()),

    get: (jobId) => using((db) => {
      const row = db.query<JobRow, [string]>("SELECT * FROM jobs WHERE job_id = ?").get(jobId);
      if (!row) throw new Fault({ code: "JOB_NOT_FOUND", message: `Job "${jobId}" was not found in local ledger.` });
      return decodeRow(row);
    }),

    getByRequestId: (requestId) => using((db) => {
      const row = db.query<JobRow, [string]>("SELECT * FROM jobs WHERE request_id = ?").get(requestId);
      return row ? decodeRow(row) : undefined;
    }),

    latest: () => using((db) => {
      const row = db.query<JobRow, []>("SELECT * FROM jobs ORDER BY updated_at DESC LIMIT 1").get();
      if (!row) throw new Fault({ code: "JOB_NOT_FOUND", message: "No recorded jobs found in local ledger." });
      return decodeRow(row);
    }),

    update: (jobId, patch, allowedFrom) =>
      usingIso((db, nowIso) => db.transaction(() => {
        const row = db.query<JobRow, [string]>("SELECT * FROM jobs WHERE job_id = ?").get(jobId);
      if (!row) throw new Fault({ code: "JOB_NOT_FOUND", message: `Job "${jobId}" was not found in local ledger.` });
      const current = decodeRow(row);
      if (allowedFrom && !allowedFrom.includes(current.state)) {
        throw new Fault({
          code: "JOB_STATE_CONFLICT",
          message: `Job "${jobId}" is in state "${current.state}", expected one of: ${allowedFrom.join(", ")}.`,
          details: { jobId, currentState: current.state, allowedFrom },
        });
      }
      const nextState = patch.state ?? current.state;
      if (!isValidJobTransition(current.state, nextState)) {
        throw new Fault({
          code: "JOB_STATE_CONFLICT",
          message: `Illegal job state transition ${current.state} -> ${nextState} for "${jobId}".`,
          details: { jobId, from: current.state, to: nextState },
        });
      }
      const updatedAt = patch.updatedAt ?? nowIso;
      const hasExplicitErrorKey = Object.prototype.hasOwnProperty.call(patch, "error");
      const nextError = hasExplicitErrorKey
        ? (patch.error !== undefined ? redact(patch.error) : undefined)
        : current.error;
      const { error: _prevErr, ...restCurrent } = current;
      const { error: _patchErr, ...restPatch } = patch;
      const merged: JobRecord = {
        ...restCurrent,
        ...restPatch,
        state: nextState,
        updatedAt,
        ...(nextError !== undefined ? { error: nextError } : {}),
      };
      db.query(`
        UPDATE jobs
        SET run_id = ?, state = ?, platform = ?, epoch_current = ?, epoch_max = ?,
            epoch_fence = ?, resume_count = ?, updated_at = ?, data = ?
        WHERE job_id = ?
      `).run(
        merged.runId ?? null,
        merged.state,
        merged.platform,
        merged.epochCurrent,
        merged.epochMax,
        merged.epochFence,
        merged.resumeCount,
        merged.updatedAt,
        JSON.stringify(merged),
        jobId,
      );
      return merged;
      }).immediate()),

    list: (options = {}) => using((db) => {
      const limit = options.limit ?? 50;
      const rows = options.state !== undefined
        ? db.query<JobRow, [string, number]>("SELECT * FROM jobs WHERE state = ? ORDER BY updated_at DESC LIMIT ?").all(options.state, limit)
        : db.query<JobRow, [number]>("SELECT * FROM jobs ORDER BY updated_at DESC LIMIT ?").all(limit);
      return rows.map(decodeRow);
    }),
  };
}

export const JobStoreLive: Layer.Layer<JobStore> = Layer.effect(
  JobStore,
  Effect.gen(function* () {
    const dbOpt = yield* Effect.serviceOption(StateDb);
    return makeJobStore(Option.isSome(dbOpt) ? dbOpt.value : defaultStateDir());
  }),
);

function packInlinePushDirectory(
  srcDir: string,
  nowEpoch = liveClockEpochSecondsSync(),
): { readonly base64TarGz: string; readonly rawBytes: number } | null {
  const target = resolve(srcDir);
  const info = lstatSync(target);
  assertInput(!info.isSymbolicLink() && info.isDirectory(), "--push must point to a regular directory, not a file or symlink.");

  // Build a clean deterministic POSIX ustar archive in memory excluding macOS AppleDouble / .DS_Store and symlinks.
  const files: Array<{ readonly relPath: string; readonly bytes: Uint8Array; readonly mode: number }> = [];
  let totalRaw = 0;
  const walk = (cur: string): boolean => {
    const entries = readdirSync(cur, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (entry.name === ".DS_Store" || entry.name.startsWith("._") || entry.name === ".git") continue;
      const full = join(cur, entry.name);
      const st = lstatSync(full);
      assertInput(!st.isSymbolicLink(), `Refusing symlink inside --push directory: ${full}`);
      if (st.isDirectory()) {
        if (!walk(full)) return false;
        continue;
      }
      if (!st.isFile()) continue;
      totalRaw += st.size;
      if (totalRaw > 2 * 1024 * 1024) return false; // Over 2 MiB raw -> delegate to 0-token vm push
      const rel = relative(target, full).split("\\").join("/");
      assertInput(rel.length > 0 && !rel.startsWith("..") && Buffer.byteLength(rel) <= 100, `Path "${rel}" exceeds inline tar limit; use shorter relative paths or large-dir staging.`);
      files.push({ relPath: rel, bytes: new Uint8Array(readFileSync(full)), mode: st.mode & 0o777 });
    }
    return true;
  };
  if (!walk(target)) return null;

  const blocks: Uint8Array[] = [];
  const enc = new TextEncoder();
  const nowOct = Math.max(0, Math.trunc(nowEpoch)).toString(8).padStart(11, "0");
  const writeOct = (buf: Uint8Array, off: number, len: number, val: number) => {
    const s = Math.max(0, Math.trunc(val)).toString(8).padStart(len - 1, "0");
    for (let i = 0; i < len - 1 && i < s.length; i++) buf[off + i] = s.charCodeAt(i);
    buf[off + len - 1] = 0;
  };
  for (const f of files) {
    const hdr = new Uint8Array(512);
    hdr.set(enc.encode(f.relPath).subarray(0, 100), 0);
    writeOct(hdr, 100, 8, f.mode || 0o644);
    writeOct(hdr, 108, 8, 0);
    writeOct(hdr, 116, 8, 0);
    writeOct(hdr, 124, 12, f.bytes.byteLength);
    for (let i = 0; i < 11; i++) hdr[136 + i] = nowOct.charCodeAt(i);
    hdr[147] = 0;
    hdr.fill(0x20, 148, 156);
    hdr[156] = "0".charCodeAt(0);
    hdr.set(enc.encode("ustar\0"), 257);
    hdr.set(enc.encode("00"), 263);
    let sum = 0;
    for (let i = 0; i < 512; i++) sum += hdr[i]!;
    const chk = sum.toString(8).padStart(6, "0");
    for (let i = 0; i < 6; i++) hdr[148 + i] = chk.charCodeAt(i);
    hdr[154] = 0;
    hdr[155] = 0x20;
    blocks.push(hdr, f.bytes);
    const rem = f.bytes.byteLength % 512;
    if (rem !== 0) blocks.push(new Uint8Array(512 - rem));
  }
  blocks.push(new Uint8Array(1024));
  const tarLen = blocks.reduce((acc, b) => acc + b.byteLength, 0);
  const tar = new Uint8Array(tarLen);
  let off = 0;
  for (const b of blocks) {
    tar.set(b, off);
    off += b.byteLength;
  }
  const gz = gzipSync(tar);
  if (gz.byteLength > MAX_INLINE_PUSH_TAR_GZ_BYTES) return null;
  return { base64TarGz: Buffer.from(gz).toString("base64"), rawBytes: totalRaw };
}

export type EntrypointBuildInput = {
  readonly jobId: string;
  readonly command: string;
  readonly artifactsDir: string;
  readonly bundleName: string;
  readonly chunkMb: number;
  readonly drainAfterSeconds: number;
  readonly epochCurrent: number;
  readonly epochMax: number;
  readonly epochFence: string;
  readonly remoteWorkdir: string;
  readonly inlinePushBase64TarGz?: string | undefined;
};

/**
 * Generates a strict POSIX / Bash 3.2.57 compatible single-turn Exit-0 entrypoint script.
 * - Forbids Bash 4+ associative arrays (`declare -A`), `mapfile`, `readarray`, `wait -n`, `|&`, `${var^^}`, and GNU-only `timeout`.
 * - Enforces Zero-Key sandbox (`unset CURSOR_API_KEY`) to prohibit autonomous cloud self-chaining.
 * - Hydrates cross-platform PATH and neutral `${CURSOR_USE_ENV_FILE:-$HOME/.config/cursor-use/env.sh}` (running `${CURSOR_USE_WAKE_HOOK:-$HOME/.config/cursor-use/hooks/on-wake}` if executable).
 * - Stages bundling on persistent disk (`$HOME/.cursor-use-jobs/$JOB_ID/stage`) and NEVER removes source artifacts until bundle manifest and all part files are verified in `$ARTIFACTS_DIR`.
 * - Captures real exit code, enforces `--drain-after` graceful checkpoint window, writes `job_result.json` (including `bundleError` if bundling fails), and exits 0.
 */
export function buildSingleTurnEntrypointScript(input: EntrypointBuildInput): string {
  validateJobId(input.jobId);
  validateBundleName(input.bundleName);
  assertInput(EPOCH_FENCE_RE.test(input.epochFence), `Invalid epoch fence "${input.epochFence}".`);
  assertInput(input.command.trim().length > 0, "--cmd must be a non-empty command string.");
  assertInput(
    Number.isInteger(input.chunkMb) && input.chunkMb >= 1 && input.chunkMb <= 512,
    "--chunk-mb must be an integer between 1 and 512.",
  );
  assertInput(
    Number.isInteger(input.drainAfterSeconds) && input.drainAfterSeconds >= 1 && input.drainAfterSeconds <= 84_600,
    "--drain-after must be between 1 and 84600 seconds.",
  );

  const inlineExtractLines = input.inlinePushBase64TarGz
    ? [
        'mkdir -p "$JOB_WORKDIR"',
        `python3 - "$JOB_WORKDIR" ${shellQuote(input.inlinePushBase64TarGz)} <<'__CU_INLINE_EXTRACT_EOF__'`,
        "import base64, io, os, sys, tarfile",
        "dest = os.path.realpath(sys.argv[1])",
        "raw = base64.b64decode(sys.argv[2])",
        'with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:',
        "    for m in tf.getmembers():",
        "        if not (m.isfile() or m.isdir()):",
        '            raise ValueError(f"Refusing non-regular tar entry: {m.name}")',
        "        if m.issym() or m.islnk() or m.name.startswith('/'):",
        '            raise ValueError(f"Refusing unsafe tar member: {m.name}")',
        "        parts = [p for p in m.name.replace('\\\\', '/').split('/') if p and p != '.']",
        "        if not parts or any(p == '..' for p in parts):",
        '            raise ValueError(f"Refusing path traversal tar member: {m.name}")',
        "        target = os.path.realpath(os.path.join(dest, *parts))",
        "        if target != dest and not target.startswith(dest + os.sep):",
        '            raise ValueError(f"Tar member escapes destination: {m.name}")',
        '    kw = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}',
        "    tf.extractall(dest, **kw)",
        "__CU_INLINE_EXTRACT_EOF__",
      ]
    : [];

  const normalizedCommand = input.command.replace(/\r\n/g, "\n");
  const workloadScriptText = `#!/usr/bin/env bash\nset -e\n${normalizedCommand}\n`;
  let workloadEofTag = `__CU_WORK_${createHash("sha256").update(workloadScriptText).digest("hex").slice(0, 12)}__`;
  while (workloadScriptText.includes(workloadEofTag)) {
    workloadEofTag = `${workloadEofTag}_X`;
  }
  const isRelWorkdir = !input.remoteWorkdir.startsWith("/") && !input.remoteWorkdir.startsWith("$");
  const workdirAssignLine = isRelWorkdir
    ? `JOB_WORKDIR="\${HOME:-/tmp}/${input.remoteWorkdir.replace(/^\/+/, "")}"`
    : `JOB_WORKDIR=${shellQuote(input.remoteWorkdir)}`;

  return [
    "#!/usr/bin/env bash",
    "set -eu",
    "unset CURSOR_API_KEY",
    'if [ -z "${HOME:-}" ] && [ -n "${USERPROFILE:-}" ]; then HOME="$USERPROFILE"; export HOME; fi',
    'for _cu_d in "${HOME:-/tmp}/.local/bin" "${HOME:-/tmp}/.bun/bin" "/opt/homebrew/bin" "/usr/local/bin" "/usr/bin" "/bin" "/usr/sbin" "/sbin"; do case ":${PATH:-}:" in *":$_cu_d:"*) ;; *) PATH="${PATH:+$PATH:}$_cu_d" ;; esac; done; unset _cu_d',
    "export PATH",
    'UNAME_S=$(uname -s 2>/dev/null || echo Linux)',
    'UID_CUR="$(id -u 2>/dev/null || echo 1000)"',
    'WAKE_HOOK="${CURSOR_USE_WAKE_HOOK:-${HOME:-/nonexistent}/.config/cursor-use/hooks/on-wake}"',
    'if [ -x "$WAKE_HOOK" ]; then "$WAKE_HOOK" >/dev/null 2>&1 || true; fi',
    'EPHEM_BASE="${CURSOR_USE_EPHEMERAL_ROOT:-}"',
    'case "$UNAME_S" in',
    '  Darwin)',
    '    JOB_PLATFORM="macos"',
    '    if [ -z "$EPHEM_BASE" ]; then EPHEM_BASE="/private/tmp/cursor-use-${UID_CUR}"; fi',
    '    if [ -L "$EPHEM_BASE" ]; then echo "Refusing symlinked ephemeral root $EPHEM_BASE" >&2; exit 0; fi',
    '    mkdir -p -m 0700 "$EPHEM_BASE" 2>/dev/null || true',
    '    chmod 0700 "$EPHEM_BASE" 2>/dev/null || true',
    '    ;;',
    '  MINGW*|MSYS*|CYGWIN*|Windows_NT)',
    '    JOB_PLATFORM="windows"',
    '    if [ -z "$EPHEM_BASE" ]; then EPHEM_BASE="${TMPDIR:-/tmp}/cursor-use-${UID_CUR}"; fi',
    '    mkdir -p -m 0700 "$EPHEM_BASE" 2>/dev/null || true',
    '    ;;',
    '  *)',
    '    JOB_PLATFORM="linux"',
    '    if [ -z "$EPHEM_BASE" ]; then',
    '      if [ -d "/dev/shm" ] && [ -w "/dev/shm" ] && [ ! -L "/dev/shm" ]; then',
    '        EPHEM_BASE="/dev/shm/cursor-use-${UID_CUR}"',
    '      else',
    '        EPHEM_BASE="/tmp/cursor-use-${UID_CUR}"',
    '      fi',
    '    fi',
    '    if [ -L "$EPHEM_BASE" ]; then echo "Refusing symlinked ephemeral root $EPHEM_BASE" >&2; exit 0; fi',
    '    mkdir -p -m 0700 "$EPHEM_BASE"',
    '    chmod 0700 "$EPHEM_BASE"',
    '    ;;',
    'esac',
    'ENV_FILE="${CURSOR_USE_ENV_FILE:-${HOME:-/nonexistent}/.config/cursor-use/env.sh}"',
    'if [ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ]; then',
    "  set +eu",
    "  set -a",
    '  . "$ENV_FILE" || true',
    "  set +a",
    "  set -eu",
    "fi",
    "unset CURSOR_API_KEY",
    `JOB_ID=${shellQuote(input.jobId)}`,
    `BUNDLE_NAME=${shellQuote(input.bundleName)}`,
    `CHUNK_MB=${String(input.chunkMb)}`,
    `ARTIFACTS_DIR=${shellQuote(input.artifactsDir)}`,
    `EPOCH_CUR=${String(input.epochCurrent)}`,
    `EPOCH_MAX=${String(input.epochMax)}`,
    `EPOCH_FENCE=${shellQuote(input.epochFence)}`,
    `DRAIN_AFTER=${String(input.drainAfterSeconds)}`,
    workdirAssignLine,
    'mkdir -p "$ARTIFACTS_DIR" 2>/dev/null || sudo -n install -d -m 0755 -o "$UID_CUR" "$ARTIFACTS_DIR" 2>/dev/null || true',
    'if [ ! -d "$ARTIFACTS_DIR" ] || [ ! -w "$ARTIFACTS_DIR" ]; then',
    '  ARTIFACTS_DIR="${HOME:-/tmp}/.cursor-use-jobs/$JOB_ID/artifacts"',
    '  mkdir -p -m 0700 "$ARTIFACTS_DIR"',
    'fi',
    'rm -f "$ARTIFACTS_DIR"/.*.tmp-* "$ARTIFACTS_DIR"/*.tmp-* 2>/dev/null || true',
    'JOB_SCRATCH="$EPHEM_BASE/$JOB_ID"',
    'JOB_PERSIST_ROOT="${HOME:-/tmp}/.cursor-use-jobs/$JOB_ID"',
    'JOB_STAGE_DIR="$JOB_PERSIST_ROOT/stage"',
    'mkdir -p -m 0700 "$JOB_SCRATCH" "$JOB_STAGE_DIR"',
    'mkdir -p "$JOB_WORKDIR"',
    ...inlineExtractLines,
    'cleanup_job_tmp() {',
    '  rm -rf "$JOB_SCRATCH" 2>/dev/null || true',
    '  rm -f "$ARTIFACTS_DIR"/.*.tmp-* 2>/dev/null || true',
    '}',
    'trap cleanup_job_tmp EXIT',
    'START_SEC=$(date +%s)',
    'DEADLINE_SEC=$((START_SEC + DRAIN_AFTER))',
    'export CURSOR_JOB_ID="$JOB_ID"',
    'export CURSOR_JOB_EPOCH="$EPOCH_CUR"',
    'export CURSOR_JOB_MAX_EPOCHS="$EPOCH_MAX"',
    'export CURSOR_JOB_EPOCH_FENCE="$EPOCH_FENCE"',
    'export CURSOR_JOB_ARTIFACTS_DIR="$ARTIFACTS_DIR"',
    'export CURSOR_JOB_STAGE_DIR="$JOB_STAGE_DIR"',
    'export CURSOR_JOB_CHECKPOINT_FILE="$ARTIFACTS_DIR/resume_epoch.json"',
    'export CURSOR_JOB_DRAIN_AFTER_SEC="$DRAIN_AFTER"',
    'export CURSOR_JOB_DRAIN_DEADLINE_EPOCH="$DEADLINE_SEC"',
    'RUN_LOG="$ARTIFACTS_DIR/run.log"',
    'DRAIN_MARKER="$JOB_SCRATCH/drain_triggered"',
    'WORK_SCRIPT="$JOB_SCRATCH/workload.sh"',
    `cat <<'${workloadEofTag}' > "$WORK_SCRIPT"`,
    workloadScriptText.replace(/\n$/, ""),
    workloadEofTag,
    'chmod 0700 "$WORK_SCRIPT"',
    "set +e",
    '( cd "$JOB_WORKDIR" && bash "$WORK_SCRIPT" ) >"$RUN_LOG" 2>&1 &',
    'WORK_PID=$!',
    '(',
    '  _elapsed=0',
    '  while [ "$_elapsed" -lt "$DRAIN_AFTER" ]; do',
    '    if ! kill -0 "$WORK_PID" 2>/dev/null; then exit 0; fi',
    '    sleep 1',
    '    _elapsed=$((_elapsed + 1))',
    '  done',
    '  if kill -0 "$WORK_PID" 2>/dev/null; then',
    '    printf "1" > "$DRAIN_MARKER"',
    '    pkill -TERM -P "$WORK_PID" 2>/dev/null || true',
    '    kill -TERM "$WORK_PID" 2>/dev/null || true',
    '    _grace=0',
    '    while [ "$_grace" -lt 15 ]; do',
    '      if ! kill -0 "$WORK_PID" 2>/dev/null; then exit 0; fi',
    '      sleep 1',
    '      _grace=$((_grace + 1))',
    '    done',
    '    pkill -KILL -P "$WORK_PID" 2>/dev/null || true',
    '    kill -KILL "$WORK_PID" 2>/dev/null || true',
    '  fi',
    ') &',
    'WATCH_PID=$!',
    'wait "$WORK_PID" 2>/dev/null',
    'REAL_EXIT=$?',
    'kill -TERM "$WATCH_PID" 2>/dev/null || true',
    'wait "$WATCH_PID" 2>/dev/null || true',
    "set -e",
    'END_SEC=$(date +%s)',
    'DUR_MS=$(( (END_SEC - START_SEC) * 1000 ))',
    'DRAIN_TIMED_OUT="false"',
    'if [ -f "$DRAIN_MARKER" ]; then DRAIN_TIMED_OUT="true"; fi',
    'PAUSED_EPOCH="false"',
    'if [ "$DRAIN_TIMED_OUT" = "true" ] || [ "$REAL_EXIT" = "75" ] || [ -f "$ARTIFACTS_DIR/resume_epoch.json" ]; then',
    '  if [ "$REAL_EXIT" = "0" ] || [ "$REAL_EXIT" = "75" ] || [ "$DRAIN_TIMED_OUT" = "true" ]; then',
    '    PAUSED_EPOCH="true"',
    '  fi',
    'fi',
    'HAS_BUNDLE="false"',
    'BUNDLE_ERROR=""',
    'STAGED_SOURCES_FILE="$JOB_SCRATCH/staged_sources.txt"',
    ': > "$STAGED_SOURCES_FILE"',
    'STAGE_COUNT=$(ls -A "$JOB_STAGE_DIR" 2>/dev/null | wc -l | tr -d " ")',
    'CHUNK_BYTES=$((CHUNK_MB * 1024 * 1024))',
    'if [ "$STAGE_COUNT" = "0" ] && [ ! -f "$ARTIFACTS_DIR/${BUNDLE_NAME}.bundle.json" ]; then',
    '  DIRECT_BYTES=$(python3 - "$ARTIFACTS_DIR" <<\'__CU_SIZE_EOF__\' 2>/dev/null || echo 0',
    'import os, sys',
    'root = sys.argv[1]',
    'skip = {"run.log", "resume_epoch.json", "cursor-use-lease.json", "assets"}',
    'tot = 0',
    'for name in os.listdir(root):',
    '    if name in skip or name.endswith("job_result.json") or name.endswith(".bundle.json") or ".tar.part" in name:',
    '        continue',
    '    p = os.path.join(root, name)',
    '    if os.path.islink(p):',
    '        continue',
    '    if os.path.isfile(p):',
    '        tot += os.path.getsize(p)',
    '    elif os.path.isdir(p):',
    '        for r, _, fs in os.walk(p):',
    '            for fn in fs:',
    '                fp = os.path.join(r, fn)',
    '                if not os.path.islink(fp) and os.path.isfile(fp):',
    '                    tot += os.path.getsize(fp)',
    'print(tot)',
    '__CU_SIZE_EOF__',
    '  )',
    '  if [ "$DIRECT_BYTES" -gt "$CHUNK_BYTES" ]; then',
    '    for _f in "$ARTIFACTS_DIR"/*; do',
    '      [ -e "$_f" ] || continue',
    '      _bn=$(basename "$_f")',
    '      case "$_bn" in run.log|*job_result.json|resume_epoch.json|*.bundle.json|*.tar.part*|cursor-use-lease.json|assets) continue ;; esac',
    '      if [ -d "$_f" ]; then',
    '        if ! cp -Rp "$_f" "$JOB_STAGE_DIR/$_bn"; then',
    '          BUNDLE_ERROR="Failed to stage directory $_bn into $JOB_STAGE_DIR"',
    '          break',
    '        fi',
    '      else',
    '        if ! (ln "$_f" "$JOB_STAGE_DIR/$_bn" 2>/dev/null || cp -p "$_f" "$JOB_STAGE_DIR/$_bn"); then',
    '          BUNDLE_ERROR="Failed to stage file $_bn into $JOB_STAGE_DIR"',
    '          break',
    '        fi',
    '      fi',
    '      printf "%s\\n" "$_f" >> "$STAGED_SOURCES_FILE"',
    '    done',
    '    STAGE_COUNT=$(ls -A "$JOB_STAGE_DIR" 2>/dev/null | wc -l | tr -d " ")',
    '  fi',
    'fi',
    'BUNDLE_ERR_FILE="$JOB_SCRATCH/bundle.err"',
    ': > "$BUNDLE_ERR_FILE"',
    'if [ -n "$BUNDLE_ERROR" ]; then',
    '  rm -rf "$JOB_STAGE_DIR"/* 2>/dev/null || true',
    '  printf "BUNDLE_ERROR: %s\\n" "$BUNDLE_ERROR" >>"$RUN_LOG"',
    'elif [ -f "$ARTIFACTS_DIR/${BUNDLE_NAME}.bundle.json" ]; then',
    '  HAS_BUNDLE="true"',
    'elif [ "$STAGE_COUNT" != "0" ]; then',
    '  _bundled_ok="false"',
    '  if command -v cursor-use >/dev/null 2>&1; then',
    '    if cursor-use artifacts bundle push --src "$JOB_STAGE_DIR" --dest "$ARTIFACTS_DIR" --name "$BUNDLE_NAME" --chunk-mb "$CHUNK_MB" --json >>"$RUN_LOG" 2>"$BUNDLE_ERR_FILE"; then',
    '      _bundled_ok="true"',
    '    fi',
    '  fi',
    '  if [ "$_bundled_ok" != "true" ] && command -v python3 >/dev/null 2>&1; then',
    '    if python3 - "$JOB_STAGE_DIR" "$ARTIFACTS_DIR" "$BUNDLE_NAME" "$CHUNK_BYTES" >>"$RUN_LOG" 2>>"$BUNDLE_ERR_FILE" <<\'__CU_PY_BUNDLE_EOF__\'',
    'import hashlib, json, os, secrets, sys, tarfile, time',
    'src, dest, name, chunk = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])',
    'gen = "g" + hex(int(time.time()*1000))[2:] + secrets.token_hex(3)',
    'class StreamingPartWriter:',
    '    def __init__(self):',
    '        self.total = 0; self.parts = []; self.idx = 0; self.cur_bytes = 0',
    '        self.cur_hash = None; self.cur_fp = None; self.cur_tmp = None; self.cur_pfn = None',
    '    def _open_next(self):',
    '        self.cur_pfn = f"{name}.{gen}.tar.part{self.idx:02d}"',
    '        self.cur_tmp = os.path.join(dest, f".{self.cur_pfn}.tmp")',
    '        self.cur_fp = open(self.cur_tmp, "wb")',
    '        self.cur_hash = hashlib.sha256(); self.cur_bytes = 0',
    '    def _close_cur(self):',
    '        if self.cur_fp is None: return',
    '        self.cur_fp.flush(); os.fsync(self.cur_fp.fileno()); self.cur_fp.close()',
    '        os.chmod(self.cur_tmp, 0o644); os.replace(self.cur_tmp, os.path.join(dest, self.cur_pfn))',
    '        self.parts.append({"index": self.idx, "filename": self.cur_pfn, "artifactPath": f"artifacts/{self.cur_pfn}", "bytes": self.cur_bytes, "sha256": self.cur_hash.hexdigest()})',
    '        self.idx += 1; self.cur_fp = None',
    '    def write(self, data):',
    '        mv = memoryview(data); off = 0',
    '        while off < len(mv):',
    '            if self.cur_fp is None: self._open_next()',
    '            room = chunk - self.cur_bytes',
    '            piece = mv[off:off+room]',
    '            self.cur_fp.write(piece); self.cur_hash.update(piece); tar_hash.update(piece)',
    '            n = len(piece); self.cur_bytes += n; self.total += n; off += n',
    '            if self.cur_bytes >= chunk: self._close_cur()',
    '        return len(mv)',
    '    def finish(self):',
    '        if self.cur_fp is None and not self.parts: self._open_next()',
    '        self._close_cur()',
    'tar_hash = hashlib.sha256(); sink = StreamingPartWriter()',
    'entries = 0',
    'payload = 0',
    'with tarfile.open(fileobj=sink, mode="w|", format=tarfile.USTAR_FORMAT) as tf:',
    '    for root, dirs, files in os.walk(src):',
    '        dirs.sort(); files.sort()',
    '        for fn in files:',
    '            if fn == ".DS_Store" or fn.startswith("._"): continue',
    '            fp = os.path.join(root, fn)',
    '            if os.path.islink(fp): continue',
    '            rel = os.path.relpath(fp, src).replace(os.sep, "/")',
    '            st = os.stat(fp); payload += st.st_size; entries += 1',
    '            tf.add(fp, arcname=rel, recursive=False)',
    'sink.finish()',
    'man = {"schema":"v1","name":name,"format":"ustar","compression":"none","sourceKind":"directory","chunkBytes":chunk,"totalBytes":sink.total,"payloadBytes":payload,"tarSha256":tar_hash.hexdigest(),"entryCount":entries,"partCount":len(sink.parts),"createdAt":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),"parts":sink.parts}',
    'mtmp = os.path.join(dest, f".{name}.bundle.json.tmp")',
    'with open(mtmp, "w", encoding="utf-8") as f: json.dump(man, f); f.flush(); os.fsync(f.fileno())',
    'os.chmod(mtmp, 0o644); os.replace(mtmp, os.path.join(dest, f"{name}.bundle.json"))',
    '__CU_PY_BUNDLE_EOF__',
    '    then',
    '      _bundled_ok="true"',
    '    fi',
    '  fi',
    '  if [ "$_bundled_ok" = "true" ] && [ -f "$ARTIFACTS_DIR/${BUNDLE_NAME}.bundle.json" ]; then',
    '    if python3 - "$ARTIFACTS_DIR" "${BUNDLE_NAME}.bundle.json" <<\'__CU_VERIFY_BUNDLE_EOF__\' 2>>"$BUNDLE_ERR_FILE"',
    'import json, os, sys',
    'dest, mf = sys.argv[1], sys.argv[2]',
    'mp = os.path.join(dest, mf)',
    'with open(mp, "r", encoding="utf-8") as f: man = json.load(f)',
    'parts = man.get("parts") or []',
    'if not parts:',
    '    raise SystemExit("bundle manifest has no parts")',
    'for part in parts:',
    '    fn = part.get("filename") or ""',
    '    pp = os.path.join(dest, fn)',
    '    if not fn or not os.path.isfile(pp) or os.path.getsize(pp) <= 0:',
    '        raise SystemExit(f"missing or empty bundle part: {fn}")',
    '__CU_VERIFY_BUNDLE_EOF__',
    '    then',
    '      HAS_BUNDLE="true"',
    '      while IFS= read -r _src_path; do',
    '        [ -n "$_src_path" ] && rm -rf "$_src_path" 2>/dev/null || true',
    '      done < "$STAGED_SOURCES_FILE"',
    '      rm -rf "$JOB_STAGE_DIR"/* 2>/dev/null || true',
    '    else',
    '      BUNDLE_ERROR="Bundle verification failed; source artifacts retained intact"',
    '      rm -f "$ARTIFACTS_DIR"/."${BUNDLE_NAME}"*.tmp "$ARTIFACTS_DIR"/"${BUNDLE_NAME}".bundle.json 2>/dev/null || true',
    '      if [ -s "$STAGED_SOURCES_FILE" ]; then rm -rf "$JOB_STAGE_DIR"/* 2>/dev/null || true; fi',
    '    fi',
    '  else',
    '    _raw_err=$(tail -n 5 "$BUNDLE_ERR_FILE" 2>/dev/null | cut -c1-400)',
    '    BUNDLE_ERROR="${_raw_err:-Bundling failed or bundle manifest missing; source artifacts retained intact}"',
    '    rm -f "$ARTIFACTS_DIR"/."${BUNDLE_NAME}"*.tmp 2>/dev/null || true',
    '    if [ -s "$STAGED_SOURCES_FILE" ]; then rm -rf "$JOB_STAGE_DIR"/* 2>/dev/null || true; fi',
    '    printf "BUNDLE_ERROR: %s\n" "$BUNDLE_ERROR" >>"$RUN_LOG"',
    '  fi',
    'fi',
    'COMPLETED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)',
    'if command -v python3 >/dev/null 2>&1; then',
    '  RESULT_JSON=$(python3 - "$JOB_ID" "$EPOCH_CUR" "$EPOCH_FENCE" "$REAL_EXIT" "$PAUSED_EPOCH" "$DRAIN_TIMED_OUT" "$JOB_PLATFORM" "$DUR_MS" "$BUNDLE_NAME" "$HAS_BUNDLE" "$COMPLETED_AT" "$BUNDLE_ERROR" <<\'__CU_RES_EOF__\'',
    'import json, sys',
    'job_id, ep, fence, rc, paused, drained, plat, dur, bname, has_b, done, berr = sys.argv[1:13]',
    'obj = {"schema":"v1","jobId":job_id,"epoch":int(ep),"epochFence":fence,"exitCode":int(rc),"pausedEpoch":paused=="true","drainTimedOut":drained=="true","platform":plat,"durationMs":int(dur),"bundleName":bname,"hasBundle":has_b=="true","completedAt":done}',
    'if berr: obj["bundleError"] = berr',
    'print(json.dumps(obj, separators=(",", ":")))',
    '__CU_RES_EOF__',
    '  )',
    'elif [ -n "$BUNDLE_ERROR" ]; then',
    '  _esc_err=$(printf "%s" "$BUNDLE_ERROR" | LC_ALL=C tr "[:cntrl:]" " " | sed \'s/\\/\\\\/g; s/"/\\"/g\')',
    '  RESULT_JSON=$(printf \'{"schema":"v1","jobId":"%s","epoch":%s,"epochFence":"%s","exitCode":%s,"pausedEpoch":%s,"drainTimedOut":%s,"platform":"%s","durationMs":%s,"bundleName":"%s","hasBundle":%s,"bundleError":"%s","completedAt":"%s"}\n\' "$JOB_ID" "$EPOCH_CUR" "$EPOCH_FENCE" "$REAL_EXIT" "$PAUSED_EPOCH" "$DRAIN_TIMED_OUT" "$JOB_PLATFORM" "$DUR_MS" "$BUNDLE_NAME" "$HAS_BUNDLE" "$_esc_err" "$COMPLETED_AT")',
    'else',
    '  RESULT_JSON=$(printf \'{"schema":"v1","jobId":"%s","epoch":%s,"epochFence":"%s","exitCode":%s,"pausedEpoch":%s,"drainTimedOut":%s,"platform":"%s","durationMs":%s,"bundleName":"%s","hasBundle":%s,"completedAt":"%s"}\n\' "$JOB_ID" "$EPOCH_CUR" "$EPOCH_FENCE" "$REAL_EXIT" "$PAUSED_EPOCH" "$DRAIN_TIMED_OUT" "$JOB_PLATFORM" "$DUR_MS" "$BUNDLE_NAME" "$HAS_BUNDLE" "$COMPLETED_AT")',
    'fi',
    'TMP_RES="$ARTIFACTS_DIR/.job_result.json.tmp-$$"',
    'TMP_SCOPED="$ARTIFACTS_DIR/.${JOB_ID}.job_result.json.tmp-$$"',
    'printf "%s" "$RESULT_JSON" > "$TMP_RES"',
    'chmod 0644 "$TMP_RES" 2>/dev/null || true',
    'mv "$TMP_RES" "$ARTIFACTS_DIR/job_result.json"',
    'printf "%s" "$RESULT_JSON" > "$TMP_SCOPED"',
    'chmod 0644 "$TMP_SCOPED" 2>/dev/null || true',
    'mv "$TMP_SCOPED" "$ARTIFACTS_DIR/${JOB_ID}.job_result.json"',
    'chmod 0644 "$RUN_LOG" 2>/dev/null || true',
    'printf "DONE\\n"',
    "exit 0",
    "",
  ].join("\n");
}

export function buildSingleTurnJobPrompt(entrypointScript: string): string {
  const cleanBody = entrypointScript.replace(/^#!\/usr\/bin\/env bash\r?\n/, "").trim();
  let outerEof = `__CU_ENTRY_${createHash("sha256").update(cleanBody).digest("hex").slice(0, 12)}__`;
  while (cleanBody.includes(outerEof)) {
    outerEof = `${outerEof}_X`;
  }
  return [
    "You are a deterministic single-turn batch runner. STRICT RULES:",
    "1. Execute the SINGLE foreground bash script below ONCE via `run_terminal_cmd` (`is_background: false`, `timeout: 84600000`). NEVER set `is_background: true`.",
    "2. Do NOT inspect repositories, read logs, debug exit codes, modify scripts, retry commands, or write prose summaries.",
    "3. Regardless of command output, reply with the exact single word `DONE` immediately after the command exits.",
    "```bash",
    `/bin/bash <<'${outerEof}'`,
    cleanBody,
    outerEof,
    "```",
  ].join("\n");
}

function psSingleQuote(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function psHereStringExpr(text: string): string {
  const normalized = text.replace(/\r\n/g, "\n");
  const lines = normalized.split("\n");
  const segments: string[] = [];
  let safeBuf: string[] = [];
  const flushSafe = () => {
    if (safeBuf.length > 0) {
      segments.push(`@'\r\n${safeBuf.join("\r\n")}\r\n'@`);
      safeBuf = [];
    }
  };
  for (const ln of lines) {
    if (ln.startsWith("'@")) {
      flushSafe();
      segments.push(psSingleQuote(ln));
    } else {
      safeBuf.push(ln);
    }
  }
  flushSafe();
  return segments.length > 0 ? segments.join(' + "`r`n" + ') : "''";
}

function buildWindowsDelegationEnvSnippetForPrompt(rawToken: string, endpoint: string): string {
  return [
    `$env:CURSOR_USE_POOL_TOKEN = ${psSingleQuote(rawToken)}`,
    `$env:CURSOR_USE_POOL_ENDPOINT = ${psSingleQuote(endpoint)}`,
    "Remove-Item Env:\\CURSOR_API_KEY -ErrorAction SilentlyContinue",
  ].join("\n");
}

/**
 * Generates a Windows PowerShell 5.1 native single-turn Exit-0 entrypoint script.
 * - Avoids MSYS2 `bash.exe` (`msys-2.0.dll`), which faults with `0xC0000005` inside Windows Server 2022 Cloud Agent containers.
 * - Defaults artifacts output to `C:/opt/cursor/artifacts` so Cursor's Windows S3 harvester persists `job_result.json`, `run.log`, and bundles.
 * - Enforces Zero-Key sandbox (`Remove-Item Env:\CURSOR_API_KEY`), hydrates `~/.config/cursor-use/hooks/on-wake.ps1` and `~/.config/cursor-use/env.sh` path pointers, stages bundles on persistent disk, verifies all parts before removing staged sources, and exits 0.
 * - Writes `workload.ps1` with a UTF-8 BOM (`System.Text.UTF8Encoding($true)`) so Windows PowerShell 5.1 (`powershell.exe -File`) parses multi-byte UTF-8 characters deterministically instead of falling back to ANSI/CP1252, while keeping JSON/Python files BOM-free UTF-8.
 */
export function buildWindowsSingleTurnEntrypointScript(input: EntrypointBuildInput): string {
  validateJobId(input.jobId);
  validateBundleName(input.bundleName);
  assertInput(EPOCH_FENCE_RE.test(input.epochFence), `Invalid epoch fence "${input.epochFence}".`);
  assertInput(input.command.trim().length > 0, "--cmd must be a non-empty command string.");
  assertInput(
    Number.isInteger(input.chunkMb) && input.chunkMb >= 1 && input.chunkMb <= 512,
    "--chunk-mb must be an integer between 1 and 512.",
  );
  assertInput(
    Number.isInteger(input.drainAfterSeconds) && input.drainAfterSeconds >= 1 && input.drainAfterSeconds <= 84_600,
    "--drain-after must be between 1 and 84600 seconds.",
  );

  const normalizedCommand = input.command.replace(/\r\n/g, "\n");
  const workloadPs1 = [
    '$ErrorActionPreference = "Stop"',
    '$ProgressPreference = "SilentlyContinue"',
    'Remove-Item Env:\\CURSOR_API_KEY -ErrorAction SilentlyContinue',
    'if (-not $env:HOME) { $env:HOME = if ($env:USERPROFILE) { $env:USERPROFILE } else { $HOME } }',
    '$CURSOR_JOB_ID = $env:CURSOR_JOB_ID',
    '$CURSOR_JOB_EPOCH = $env:CURSOR_JOB_EPOCH',
    '$CURSOR_JOB_MAX_EPOCHS = $env:CURSOR_JOB_MAX_EPOCHS',
    '$CURSOR_JOB_EPOCH_FENCE = $env:CURSOR_JOB_EPOCH_FENCE',
    '$CURSOR_JOB_ARTIFACTS_DIR = $env:CURSOR_JOB_ARTIFACTS_DIR',
    '$CURSOR_JOB_STAGE_DIR = $env:CURSOR_JOB_STAGE_DIR',
    '$CURSOR_JOB_CHECKPOINT_FILE = $env:CURSOR_JOB_CHECKPOINT_FILE',
    '$CURSOR_JOB_DRAIN_AFTER_SEC = $env:CURSOR_JOB_DRAIN_AFTER_SEC',
    '$CURSOR_JOB_DRAIN_DEADLINE_EPOCH = $env:CURSOR_JOB_DRAIN_DEADLINE_EPOCH',
    normalizedCommand,
    "",
  ].join("\r\n");
  const relClean = input.remoteWorkdir.replace(/^\$\{[^}]+\}[\\/]?/, "").replace(/^[\\/]+/, "").replace(/\//g, "\\");
  const artifactsWin = input.artifactsDir.replace(/\//g, "\\");

  const pyBundleScript = [
    "import hashlib, json, os, secrets, sys, tarfile, time",
    "src, dest, name, chunk = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])",
    'gen = "g" + hex(int(time.time()*1000))[2:] + secrets.token_hex(3)',
    "class StreamingPartWriter:",
    "    def __init__(self):",
    "        self.total = 0; self.parts = []; self.idx = 0; self.cur_bytes = 0",
    "        self.cur_hash = None; self.cur_fp = None; self.cur_tmp = None; self.cur_pfn = None",
    "    def _open_next(self):",
    '        self.cur_pfn = f"{name}.{gen}.tar.part{self.idx:02d}"',
    '        self.cur_tmp = os.path.join(dest, f".{self.cur_pfn}.tmp")',
    '        self.cur_fp = open(self.cur_tmp, "wb")',
    "        self.cur_hash = hashlib.sha256(); self.cur_bytes = 0",
    "    def _close_cur(self):",
    "        if self.cur_fp is None: return",
    "        self.cur_fp.flush(); os.fsync(self.cur_fp.fileno()); self.cur_fp.close()",
    "        os.replace(self.cur_tmp, os.path.join(dest, self.cur_pfn))",
    '        self.parts.append({"index": self.idx, "filename": self.cur_pfn, "artifactPath": f"artifacts/{self.cur_pfn}", "bytes": self.cur_bytes, "sha256": self.cur_hash.hexdigest()})',
    "        self.idx += 1; self.cur_fp = None",
    "    def write(self, data):",
    "        mv = memoryview(data); off = 0",
    "        while off < len(mv):",
    "            if self.cur_fp is None: self._open_next()",
    "            room = chunk - self.cur_bytes",
    "            piece = mv[off:off+room]",
    "            self.cur_fp.write(piece); self.cur_hash.update(piece); tar_hash.update(piece)",
    "            n = len(piece); self.cur_bytes += n; self.total += n; off += n",
    "            if self.cur_bytes >= chunk: self._close_cur()",
    "        return len(mv)",
    "    def finish(self):",
    "        if self.cur_fp is None and not self.parts: self._open_next()",
    "        self._close_cur()",
    "tar_hash = hashlib.sha256(); sink = StreamingPartWriter()",
    "entries = 0; payload = 0",
    'with tarfile.open(fileobj=sink, mode="w|", format=tarfile.USTAR_FORMAT) as tf:',
    "    for root, dirs, files in os.walk(src):",
    "        dirs.sort(); files.sort()",
    "        for fn in files:",
    '            if fn == ".DS_Store" or fn.startswith("._"): continue',
    "            fp = os.path.join(root, fn)",
    "            if os.path.islink(fp): continue",
    '            rel = os.path.relpath(fp, src).replace(os.sep, "/")',
    "            st = os.stat(fp); payload += st.st_size; entries += 1",
    "            tf.add(fp, arcname=rel, recursive=False)",
    "sink.finish()",
    'man = {"schema":"v1","name":name,"format":"ustar","compression":"none","sourceKind":"directory","chunkBytes":chunk,"totalBytes":sink.total,"payloadBytes":payload,"tarSha256":tar_hash.hexdigest(),"entryCount":entries,"partCount":len(sink.parts),"createdAt":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),"parts":sink.parts}',
    'mtmp = os.path.join(dest, f".{name}.bundle.json.tmp")',
    'with open(mtmp, "w", encoding="utf-8") as f: json.dump(man, f); f.flush(); os.fsync(f.fileno())',
    'os.replace(mtmp, os.path.join(dest, f"{name}.bundle.json"))',
  ].join("\n");
  return [
    "& {",
    '$ErrorActionPreference = "Stop"',
    '$ProgressPreference = "SilentlyContinue"',
    "Remove-Item Env:\\CURSOR_API_KEY -ErrorAction SilentlyContinue",
    '$UserHome = if ($env:USERPROFILE) { $env:USERPROFILE } else { [Environment]::GetFolderPath("UserProfile") }',
    '$UserName = if ($env:USERNAME) { $env:USERNAME } else { "Docker" }',
    'foreach ($d in @((Join-Path $UserHome ".local\\bin"), (Join-Path $UserHome ".local"), (Join-Path $UserHome ".cargo\\bin"), (Join-Path $UserHome ".bun\\bin"))) {',
    '  if ($env:PATH -notlike "*$d*") { $env:PATH = "$d;$env:PATH" }',
    "}",
    '$WakePs1 = if ($env:CURSOR_USE_WAKE_HOOK_PS1) { $env:CURSOR_USE_WAKE_HOOK_PS1 } else { Join-Path $UserHome ".config\\cursor-use\\hooks\\on-wake.ps1" }',
    "if (Test-Path -LiteralPath $WakePs1 -PathType Leaf) {",
    '  $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"',
    "  & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $WakePs1 *> $null",
    "  $ErrorActionPreference = $prevEap",
    "}",
    '$EnvSh = if ($env:CURSOR_USE_ENV_FILE) { $env:CURSOR_USE_ENV_FILE } else { Join-Path $UserHome ".config\\cursor-use\\env.sh" }',
    "if (Test-Path -LiteralPath $EnvSh -PathType Leaf) {",
    "  foreach ($ln in (Get-Content -LiteralPath $EnvSh -ErrorAction SilentlyContinue)) {",
    "    if ($ln -match \"^\\s*export\\s+([A-Za-z_][A-Za-z0-9_]*)='([^']*)'\\s*$\") {",
    '      if ($Matches[1] -ne "CURSOR_API_KEY") { [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], "Process") }',
    "    }",
    "  }",
    "}",
    "Remove-Item Env:\\CURSOR_API_KEY -ErrorAction SilentlyContinue",
    `$JobId = ${psSingleQuote(input.jobId)}`,
    `$BundleName = ${psSingleQuote(input.bundleName)}`,
    `$ChunkMb = ${String(input.chunkMb)}`,
    `$ArtifactsDir = ${psSingleQuote(artifactsWin)}`,
    `$EpochCur = ${String(input.epochCurrent)}`,
    `$EpochMax = ${String(input.epochMax)}`,
    `$EpochFence = ${psSingleQuote(input.epochFence)}`,
    `$DrainAfter = ${String(input.drainAfterSeconds)}`,
    `$JobWorkdir = Join-Path $UserHome ${psSingleQuote(relClean)}`,
    '$EphemBase = if ($env:CURSOR_USE_EPHEMERAL_ROOT) { $env:CURSOR_USE_EPHEMERAL_ROOT } else { Join-Path ([IO.Path]::GetTempPath()) ("cursor-use-" + $UserName) }',
    "$epItem = Get-Item -LiteralPath $EphemBase -Force -ErrorAction SilentlyContinue",
    'if ($epItem -and ($epItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) { [Console]::Error.WriteLine("Refusing reparse-point ephemeral root"); exit 0 }',
    "New-Item -ItemType Directory -Path $EphemBase -Force | Out-Null",
    '& icacls.exe $EphemBase /inheritance:r /grant:r "${UserName}:(OI)(CI)F" *> $null',
    "$JobScratch = Join-Path $EphemBase $JobId",
    '$JobPersistRoot = Join-Path $UserHome (".cursor-use-jobs\\" + $JobId)',
    '$JobStageDir = Join-Path $JobPersistRoot "stage"',
    "New-Item -ItemType Directory -Path $JobScratch -Force | Out-Null",
    "New-Item -ItemType Directory -Path $JobStageDir -Force | Out-Null",
    "New-Item -ItemType Directory -Path $JobWorkdir -Force | Out-Null",
    "$artWritable = $false",
    "try {",
    "  New-Item -ItemType Directory -Path $ArtifactsDir -Force -ErrorAction Stop | Out-Null",
    '  $probeTmp = Join-Path $ArtifactsDir (".cu-write-probe-" + [Guid]::NewGuid().ToString("N"))',
    '  [IO.File]::WriteAllText($probeTmp, "ok")',
    "  Remove-Item -LiteralPath $probeTmp -Force -ErrorAction SilentlyContinue",
    "  $artWritable = $true",
    "} catch { $artWritable = $false }",
    "if (-not $artWritable) {",
    '  $ArtifactsDir = Join-Path $JobPersistRoot "artifacts"',
    "  New-Item -ItemType Directory -Path $ArtifactsDir -Force | Out-Null",
    "}",
    "try {",
    "  $StartMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()",
    "  $StartSec = [int][Math]::Floor($StartMs / 1000)",
    "  $env:CURSOR_JOB_ID = $JobId",
    "  $env:CURSOR_JOB_EPOCH = [string]$EpochCur",
    "  $env:CURSOR_JOB_MAX_EPOCHS = [string]$EpochMax",
    "  $env:CURSOR_JOB_EPOCH_FENCE = $EpochFence",
    "  $env:CURSOR_JOB_ARTIFACTS_DIR = $ArtifactsDir",
    "  $env:CURSOR_JOB_STAGE_DIR = $JobStageDir",
    '  $env:CURSOR_JOB_CHECKPOINT_FILE = Join-Path $ArtifactsDir "resume_epoch.json"',
    "  $env:CURSOR_JOB_DRAIN_AFTER_SEC = [string]$DrainAfter",
    "  $env:CURSOR_JOB_DRAIN_DEADLINE_EPOCH = [string]($StartSec + $DrainAfter)",
    '  $RunLog = Join-Path $ArtifactsDir "run.log"',
    '  $WorkScript = Join-Path $JobScratch "workload.ps1"',
    "  $utf8Bom = New-Object System.Text.UTF8Encoding($true)",
    "  $utf8NoBom = New-Object System.Text.UTF8Encoding($false)",
    `  $WorkBody = ${psHereStringExpr(workloadPs1)}`,
    "  [IO.File]::WriteAllText($WorkScript, $WorkBody, $utf8Bom)",
    "  $psi = New-Object System.Diagnostics.ProcessStartInfo",
    '  $psi.FileName = "cmd.exe"',
    '  $psi.Arguments = "/d /s /c ""powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ""$WorkScript"" > ""$RunLog"" 2>&1"""',
    "  $psi.WorkingDirectory = $JobWorkdir",
    "  $psi.UseShellExecute = $false",
    "  $psi.CreateNoWindow = $true",
    "  $proc = [System.Diagnostics.Process]::Start($psi)",
    "  $DrainTimedOut = $false",
    "  $RealExit = 0",
    "  if (-not $proc.WaitForExit($DrainAfter * 1000)) {",
    "    $DrainTimedOut = $true",
    "    & taskkill.exe /T /F /PID $proc.Id *> $null",
    "    $proc.WaitForExit(5000) | Out-Null",
    "    $RealExit = 124",
    "  } else {",
    "    $RealExit = $proc.ExitCode",
    "  }",
    "  $DurMs = [int][Math]::Max(0, ([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - $StartMs))",
    '  $ResumeFile = Join-Path $ArtifactsDir "resume_epoch.json"',
    "  $PausedEpoch = $false",
    "  if ($DrainTimedOut -or ($RealExit -eq 75) -or (Test-Path -LiteralPath $ResumeFile)) {",
    "    if (($RealExit -eq 0) -or ($RealExit -eq 75) -or $DrainTimedOut) { $PausedEpoch = $true }",
    "  }",
    "  $HasBundle = $false",
    '  $BundleError = ""',
    "  $StagedSources = New-Object System.Collections.Generic.List[string]",
    "  $ChunkBytes = [int64]$ChunkMb * 1048576",
    '  $ManifestPath = Join-Path $ArtifactsDir ($BundleName + ".bundle.json")',
    "  $stageItems = @(Get-ChildItem -LiteralPath $JobStageDir -Force -ErrorAction SilentlyContinue)",
    "  if (($stageItems.Count -eq 0) -and (-not (Test-Path -LiteralPath $ManifestPath))) {",
    '    $skipNames = @("run.log", "resume_epoch.json", "cursor-use-lease.json", "assets")',
    "    $directBytes = [int64]0",
    "    $candItems = New-Object System.Collections.Generic.List[System.IO.FileSystemInfo]",
    "    foreach ($it in @(Get-ChildItem -LiteralPath $ArtifactsDir -Force -ErrorAction SilentlyContinue)) {",
    '      if ($skipNames -contains $it.Name -or $it.Name.EndsWith("job_result.json") -or $it.Name.EndsWith(".bundle.json") -or $it.Name.Contains(".tar.part")) { continue }',
    "      if ($it.Attributes -band [IO.FileAttributes]::ReparsePoint) { continue }",
    "      $candItems.Add($it)",
    "      if ($it.PSIsContainer) {",
    "        foreach ($sub in @(Get-ChildItem -LiteralPath $it.FullName -Recurse -File -Force -ErrorAction SilentlyContinue)) {",
    "          if (-not ($sub.Attributes -band [IO.FileAttributes]::ReparsePoint)) { $directBytes += $sub.Length }",
    "        }",
    "      } else {",
    "        $directBytes += ([System.IO.FileInfo]$it).Length",
    "      }",
    "    }",
    "    if ($directBytes -gt $ChunkBytes) {",
    "      foreach ($it in $candItems) {",
    "        $dst = Join-Path $JobStageDir $it.Name",
    "        try {",
    "          Copy-Item -LiteralPath $it.FullName -Destination $dst -Recurse -Force -ErrorAction Stop",
    "          $StagedSources.Add($it.FullName)",
    "        } catch {",
    '          $BundleError = "Failed to stage " + $it.Name + ": " + $_.Exception.Message',
    "          break",
    "        }",
    "      }",
    "      $stageItems = @(Get-ChildItem -LiteralPath $JobStageDir -Force -ErrorAction SilentlyContinue)",
    "    }",
    "  }",
    "  if ($BundleError) {",
    "    if ($StagedSources.Count -gt 0) { Remove-Item -Path (Join-Path $JobStageDir '*') -Recurse -Force -ErrorAction SilentlyContinue }",
    '    Add-Content -LiteralPath $RunLog -Value ("BUNDLE_ERROR: " + $BundleError) -Encoding UTF8',
    "  } elseif (Test-Path -LiteralPath $ManifestPath) {",
    "    $HasBundle = $true",
    "  } elseif ($stageItems.Count -gt 0) {",
    "    $bundledOk = $false",
    "    $cuCmd = Get-Command cursor-use.exe -ErrorAction SilentlyContinue",
    "    if (-not $cuCmd) { $cuCmd = Get-Command cursor-use -ErrorAction SilentlyContinue }",
    "    if ($cuCmd) {",
    '      $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"',
    "      & $cuCmd.Source artifacts bundle push --src $JobStageDir --dest $ArtifactsDir --name $BundleName --chunk-mb $ChunkMb --json >> $RunLog 2>&1",
    "      if ($LASTEXITCODE -eq 0) { $bundledOk = $true }",
    "      $ErrorActionPreference = $prevEap",
    "    }",
    "    if (-not $bundledOk) {",
    "      $pyCmd = Get-Command python.exe -ErrorAction SilentlyContinue",
    "      if (-not $pyCmd) { $pyCmd = Get-Command python3 -ErrorAction SilentlyContinue }",
    "      if ($pyCmd) {",
    '        $pyFile = Join-Path $JobScratch "bundle_push.py"',
    `        $PyBundleBody = ${psHereStringExpr(pyBundleScript)}`,
    "        [IO.File]::WriteAllText($pyFile, $PyBundleBody, $utf8NoBom)",
    '        $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"',
    "        & $pyCmd.Source $pyFile $JobStageDir $ArtifactsDir $BundleName ([string]$ChunkBytes) >> $RunLog 2>&1",
    "        if ($LASTEXITCODE -eq 0) { $bundledOk = $true }",
    "        $ErrorActionPreference = $prevEap",
    "      }",
    "    }",
    "    if ($bundledOk -and (Test-Path -LiteralPath $ManifestPath)) {",
    "      $manObj = Get-Content -LiteralPath $ManifestPath -Raw | ConvertFrom-Json",
    "      $partsOk = ($manObj.parts -and $manObj.parts.Count -gt 0)",
    "      if ($partsOk) {",
    "        foreach ($pt in $manObj.parts) {",
    "          $pp = Join-Path $ArtifactsDir ([string]$pt.filename)",
    "          if (-not (Test-Path -LiteralPath $pp) -or ((Get-Item -LiteralPath $pp).Length -le 0)) { $partsOk = $false; break }",
    "        }",
    "      }",
    "      if ($partsOk) {",
    "        $HasBundle = $true",
    "        foreach ($sp in $StagedSources) { Remove-Item -LiteralPath $sp -Recurse -Force -ErrorAction SilentlyContinue }",
    "        Remove-Item -Path (Join-Path $JobStageDir '*') -Recurse -Force -ErrorAction SilentlyContinue",
    "      } else {",
    '        $BundleError = "Bundle verification failed; source artifacts retained intact"',
    "        Remove-Item -LiteralPath $ManifestPath -Force -ErrorAction SilentlyContinue",
    "        if ($StagedSources.Count -gt 0) { Remove-Item -Path (Join-Path $JobStageDir '*') -Recurse -Force -ErrorAction SilentlyContinue }",
    "      }",
    "    } else {",
    '      $BundleError = "Bundling failed or bundle manifest missing; source artifacts retained intact"',
    "      if ($StagedSources.Count -gt 0) { Remove-Item -Path (Join-Path $JobStageDir '*') -Recurse -Force -ErrorAction SilentlyContinue }",
    '      Add-Content -LiteralPath $RunLog -Value ("BUNDLE_ERROR: " + $BundleError) -Encoding UTF8',
    "    }",
    "  }",
    '  $CompletedAt = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ")',
    "  $resMap = [ordered]@{",
    '    schema = "v1"',
    "    jobId = $JobId",
    "    epoch = [int]$EpochCur",
    "    epochFence = $EpochFence",
    "    exitCode = [int]$RealExit",
    "    pausedEpoch = [bool]$PausedEpoch",
    "    drainTimedOut = [bool]$DrainTimedOut",
    '    platform = "windows"',
    "    durationMs = [int]$DurMs",
    "    bundleName = $BundleName",
    "    hasBundle = [bool]$HasBundle",
    "  }",
    '  if ($BundleError) { $resMap["bundleError"] = $BundleError }',
    '  $resMap["completedAt"] = $CompletedAt',
    "  $resJson = ($resMap | ConvertTo-Json -Compress -Depth 5)",
    '  $tmpRes = Join-Path $ArtifactsDir (".job_result.json.tmp-" + $PID)',
    '  $tmpScoped = Join-Path $ArtifactsDir ("." + $JobId + ".job_result.json.tmp-" + $PID)',
    "  [IO.File]::WriteAllText($tmpRes, $resJson, $utf8NoBom)",
    '  Move-Item -LiteralPath $tmpRes -Destination (Join-Path $ArtifactsDir "job_result.json") -Force',
    "  [IO.File]::WriteAllText($tmpScoped, $resJson, $utf8NoBom)",
    '  Move-Item -LiteralPath $tmpScoped -Destination (Join-Path $ArtifactsDir ($JobId + ".job_result.json")) -Force',
    '  [Console]::Out.WriteLine("DONE")',
    "} finally {",
    "  Remove-Item -LiteralPath $JobScratch -Recurse -Force -ErrorAction SilentlyContinue",
    "}",
    "}",
    "exit 0",
    "",
  ].join("\r\n");
}

export function buildWindowsSingleTurnJobPrompt(entrypointPs1: string): string {
  const cleanPs1 = entrypointPs1.replace(/\r\n/g, "\n").trim();
  return [
    "You are a deterministic single-turn Windows batch runner. STRICT RULES:",
    "1. Execute the SINGLE foreground PowerShell command below ONCE via `run_terminal_cmd` (`is_background: false`, `timeout: 84600000`). NEVER set `is_background: true` and NEVER invoke `bash.exe`.",
    "2. Do NOT inspect repositories, read logs, debug exit codes, modify scripts, retry commands, or write prose summaries.",
    "3. Regardless of command output, reply with the exact single word `DONE` immediately after the command exits.",
    "```powershell",
    cleanPs1,
    "```",
  ].join("\n");
}

export type JobSubmitOptions = {
  readonly command: string;
  readonly env?: string | undefined;
  readonly repo?: string | undefined;
  readonly ref?: string | undefined;
  readonly pr?: string | undefined;
  readonly repos?: ReadonlyArray<{ url: string; startingRef?: string | undefined; prUrl?: string | undefined }> | undefined;
  readonly scratch?: boolean | undefined;
  readonly tier?: string | undefined;
  readonly model?: string | undefined;
  readonly pushDir?: string | undefined;
  readonly artifactsDir?: string | undefined;
  readonly bundleName?: string | undefined;
  readonly chunkMb?: number | undefined;
  readonly drainAfter?: string | number | undefined;
  readonly maxEpochs?: number | undefined;
  readonly requestId?: string | undefined;
  readonly wait?: boolean | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly intervalSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
  readonly delegatePool?: number | undefined;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
};

function computeJobFingerprint(payload: Record<string, unknown>): string {
  return createHash("sha256").update(JSON.stringify(payload)).digest("hex");
}

export const jobSubmit = Effect.fn("job.submit")(function* (options: JobSubmitOptions) {
    const config = yield* loadUserConfig();
    const jobStore = yield* JobStore;

    const userCfg = tryLoadUserConfigSync();
    const submitNowMs = yield* Clock.currentTimeMillis;
    const submitNowEpoch = yield* currentEpochSeconds;
    let resolvedEnvPlatform: string | undefined;
    let resolvedInboundSsh: boolean | undefined;
    if (options.env) {
      const cfgCaps = resolveEnvironmentCapabilities(options.env, userCfg);
      if (cfgCaps.platform !== "unknown" || userCfg?.environments?.[options.env]?.inboundSsh !== undefined) {
        resolvedEnvPlatform = cfgCaps.platform;
        resolvedInboundSsh = cfgCaps.inboundSsh;
      }
    }
    const effectiveJobPlatform = classifyJobPlatform(options.env, resolvedEnvPlatform);

    const validated = yield* operations.validate(() => {
      assertInput(options.command.trim().length > 0, "--cmd requires a non-empty deterministic command.");
      const hasTarget = Boolean(
        options.env !== undefined
        || options.repo !== undefined
        || (options.repos && options.repos.length > 0)
        || options.pr !== undefined
        || options.scratch === true,
      );
      assertInput(hasTarget, "Provide a target (--env, --repo, --repos-file, --pr, or --scratch) for `job submit`.");
      const drainAfterSeconds = parseDurationSeconds(options.drainAfter, "--drain-after");
      const chunkMb = options.chunkMb ?? DEFAULT_BUNDLE_CHUNK_MB;
      assertInput(Number.isInteger(chunkMb) && chunkMb >= 1 && chunkMb <= 512, "--chunk-mb must be 1..512.");
      const maxEpochs = options.maxEpochs ?? 1;
      assertInput(Number.isInteger(maxEpochs) && maxEpochs >= 1 && maxEpochs <= 64, "--max-epochs must be 1..64.");
      const tier = options.tier ?? (options.model === undefined ? "cheap" : undefined);
      const defaultArtDir = effectiveJobPlatform === "windows" ? DEFAULT_WINDOWS_ARTIFACTS_DIR : DEFAULT_ARTIFACTS_DIR;
      const artifactsDir = (options.artifactsDir ?? defaultArtDir).trim();
      const isValidRemoteArt = (
        artifactsDir.startsWith("/")
        || (effectiveJobPlatform === "windows" && /^[A-Za-z]:[\\/]/.test(artifactsDir))
      ) && !artifactsDir.includes("..");
      assertInput(isValidRemoteArt, "--artifacts must be an absolute normalized remote path.");
      const pushPack = options.pushDir !== undefined ? packInlinePushDirectory(options.pushDir, submitNowEpoch) : undefined;
      return { drainAfterSeconds, chunkMb, maxEpochs, tier, artifactsDir, pushPack };
    });

    if (options.pushDir !== undefined && (effectiveJobPlatform === "windows" || resolvedInboundSsh === false)) {
      const envArg = options.env ? ` --env ${options.env}` : "";
      const repoArg = options.repo ? ` --repo ${options.repo}` : " --repo <url>";
      return yield* Effect.fail(new Fault({
        code: "UNSUPPORTED",
        message: "Windows environments do not support inbound SSH for `job submit --push`.",
        nextStep: "omit-push-or-use-run",
        details: {
          platform: "windows",
          ...(options.env ? { env: options.env } : {}),
          nextCommand: `cursor-use job submit${envArg}${repoArg} --cmd "..." --json`,
        },
      }));
    }

    const fingerprint = computeJobFingerprint({
      command: options.command,
      env: options.env ?? null,
      repo: options.repo ?? null,
      ref: options.ref ?? null,
      pr: options.pr ?? null,
      repos: options.repos ?? null,
      scratch: Boolean(options.scratch),
      tier: validated.tier ?? null,
      model: options.model ?? null,
      artifactsDir: validated.artifactsDir,
      chunkMb: validated.chunkMb,
      drainAfterSeconds: validated.drainAfterSeconds,
      maxEpochs: validated.maxEpochs,
      pushDir: options.pushDir ? resolve(options.pushDir) : null,
    });

    let preExistingSubmitted: JobRecord | undefined;
    if (options.requestId !== undefined) {
      const existing = yield* jobStore.getByRequestId(options.requestId);
      if (existing) {
        if (existing.fingerprint !== fingerprint) {
          return yield* Effect.fail(new Fault({
            code: "REQUEST_CONFLICT",
            message: `Request ID "${options.requestId}" belongs to a different job specification.`,
          }));
        }
        if (existing.state !== "submitted" || existing.runId !== undefined) {
          return {
            schema: "v1" as const,
            replayed: true,
            dryRun: false as const,
            costTargetCents: 3.14,
            job: existing,
          };
        }
        preExistingSubmitted = existing;
      }
    }

    const jobId = preExistingSubmitted?.jobId ?? mintJobId(submitNowMs);
    const bundleName = validateBundleName(preExistingSubmitted?.bundleName ?? options.bundleName ?? `${jobId}-bundle`);
    const epochFence = preExistingSubmitted?.epochFence ?? mintEpochFence(1);
    const requestId = options.requestId ?? `req_${jobId}`;
    const relWorkdir = `.cursor-use-jobs/${jobId}/workspace`;
    const remoteWorkdir = effectiveJobPlatform === "windows"
      ? `\${USERPROFILE}/${relWorkdir}`
      : `\${HOME:-/tmp}/${relWorkdir}`;
    const stagedMode: "none" | "inline" | "vm-push" = options.pushDir === undefined
      ? "none"
      : (validated.pushPack !== null && validated.pushPack !== undefined ? "inline" : "vm-push");

    let delegationInfo: DelegationPublicInfo | undefined;
    let effectiveCommand = options.command;
    if (options.delegatePool !== undefined && !options.dryRun) {
      const dlgSpec = yield* operations.validate(() => validateDelegatePoolOptions({
        delegatePool: options.delegatePool!,
        delegateEnvs: options.delegateEnvs,
        delegateEndpoint: options.delegateEndpoint,
        defaultEnv: options.env,
      }));
      if (dlgSpec.endpoint === "reverse") {
        return yield* Effect.fail(new Fault({
          code: "INVALID_INPUT",
          message: "Detached `job submit --delegate-pool` requires a direct `--delegate-endpoint ssh://user@host` (reverse SSH loopback bridges apply to `vm up` and `pool acquire`).",
        }));
      }
      const dlgStore = yield* resolvePoolDelegationStore();
      const minted = yield* dlgStore.mint({
        endpoint: dlgSpec.endpoint,
        maxVms: dlgSpec.maxVms,
        allowedEnvs: dlgSpec.allowedEnvs,
        parentLeaseId: jobId,
        slidingTtlSeconds: dlgSpec.slidingTtlSeconds,
        parentTtlSeconds: validated.drainAfterSeconds,
      });
      delegationInfo = minted.info;
      const envSnippet = effectiveJobPlatform === "windows"
        ? buildWindowsDelegationEnvSnippetForPrompt(minted.rawToken, dlgSpec.endpoint)
        : buildDelegationEnvSnippetForPrompt(minted.rawToken, dlgSpec.endpoint);
      effectiveCommand = `${envSnippet}\n${options.command}`;
    } else if (options.delegatePool !== undefined && options.dryRun) {
      const drySpec = yield* operations.validate(() => validateDelegatePoolOptions({
        delegatePool: options.delegatePool!,
        delegateEnvs: options.delegateEnvs,
        delegateEndpoint: options.delegateEndpoint,
        defaultEnv: options.env,
      }));
      if (drySpec.endpoint === "reverse") {
        return yield* Effect.fail(new Fault({
          code: "INVALID_INPUT",
          message: "Detached `job submit --delegate-pool` requires a direct `--delegate-endpoint ssh://user@host` (reverse SSH loopback bridges apply to `vm up` and `pool acquire`).",
        }));
      }
    }

    const entryInput: EntrypointBuildInput = {
      jobId,
      command: effectiveCommand,
      artifactsDir: validated.artifactsDir,
      bundleName,
      chunkMb: validated.chunkMb,
      drainAfterSeconds: validated.drainAfterSeconds,
      epochCurrent: 1,
      epochMax: validated.maxEpochs,
      epochFence,
      remoteWorkdir: relWorkdir,
      inlinePushBase64TarGz: validated.pushPack?.base64TarGz,
    };
    const entrypoint = effectiveJobPlatform === "windows"
      ? buildWindowsSingleTurnEntrypointScript(entryInput)
      : buildSingleTurnEntrypointScript(entryInput);
    const prompt = effectiveJobPlatform === "windows"
      ? buildWindowsSingleTurnJobPrompt(entrypoint)
      : buildSingleTurnJobPrompt(entrypoint);

    if (options.dryRun) {
      const launchPreview = yield* operations.validate(() => operations.previewLaunch({
        prompt,
        env: options.env,
        repo: options.repo,
        ref: options.ref,
        pr: options.pr,
        repos: options.repos,
        scratch: options.scratch,
        tier: validated.tier,
        model: options.model,
        configModel: config.model,
        modelRoles: config.modelRoles,
        defaultThinkingLevel: config.defaultThinkingLevel,
        name: jobId.replace(/_/g, "-"),
        requestId,
      }));
      return {
        schema: "v1" as const,
        dryRun: true as const,
        replayed: false,
        costTargetCents: 3.14,
        jobPreview: {
          jobId,
          requestId,
          bundleName,
          stagedMode,
          drainAfterSeconds: validated.drainAfterSeconds,
          maxEpochs: validated.maxEpochs,
          epochFence,
          promptBytes: Buffer.byteLength(prompt, "utf8"),
          entrypointPreview: entrypoint,
        },
        launchPreview,
      };
    }

    const me = yield* operations.whoami();
    const nowIso = new Date(yield* Clock.currentTimeMillis).toISOString();
    const targetLabel = options.env ?? options.pr ?? options.repo ?? (options.repos ? "multiple-repositories" : "scratch");

    let record: JobRecord;
    let agentId: string;
    let runId: string | undefined;
    let resolvedModel: string | undefined;

    if (stagedMode === "vm-push" && options.pushDir !== undefined) {
      // Large --push directory (>192 KiB compressed):
      // 1. Boot or replay 0-token staging hold;
      // 2. Persist `jobs` row in `submitted` state IMMEDIATELY so any subsequent failure or OUTCOME_UNKNOWN is durably tracked;
      // 3. Rsync payload over Tailscale SSH (cleaning up staging hold via vmDown if sync fails);
      // 4. Release staging hold via vmDown and dispatch single-turn follow-up (`wait: true` only waits ~1-3s for the released hold run to turn IDLE before POSTing once, then returns immediately).
      const stageReqId = `${requestId}-stage`;
      const up = yield* vmUp({
        name: jobId.replace(/_/g, "-"),
        env: options.env,
        repo: options.repo,
        ref: options.ref,
        pr: options.pr,
        repos: options.repos,
        scratch: options.scratch,
        tier: validated.tier,
        model: options.model,
        requestId: stageReqId,
        ttlSeconds: 900,
      });
      if (!up.agentId) {
        return yield* Effect.fail(new Fault({
          code: "OUTCOME_UNKNOWN",
          message: "Staging VM launch returned no agentId.",
          uncertain: true,
          details: { requestId: stageReqId },
        }));
      }
      agentId = up.agentId;
      resolvedModel = up.resolvedModel;

      record = preExistingSubmitted ?? (yield* jobStore.insert({
        schema: "v1",
        jobId,
        requestId,
        account: String(me.userId),
        fingerprint,
        agentId,
        state: "submitted",
        platform: effectiveJobPlatform,
        ...(options.env ? { envName: options.env } : {}),
        target: targetLabel,
        ...(validated.tier ? { tier: validated.tier } : {}),
        ...(resolvedModel ? { resolvedModel } : {}),
        command: options.command,
        artifactsDir: validated.artifactsDir,
        bundleName,
        chunkMb: validated.chunkMb,
        drainAfterSeconds: validated.drainAfterSeconds,
        epochCurrent: 1,
        epochMax: validated.maxEpochs,
        epochFence,
        resumeCount: 0,
        stagedMode,
        remoteWorkdir,
        archived: false,
        createdAt: nowIso,
        updatedAt: nowIso,
      }));

      const syncAndRelease = yield* Effect.result(
        vmSync({
          direction: "push",
          agentId,
          source: resolve(options.pushDir),
          destination: relWorkdir,
        }).pipe(Effect.andThen(vmDown({ agentId }))),
      );
      if (syncAndRelease._tag === "Failure") {
        yield* Effect.ignore(vmDown({ agentId }));
        yield* Effect.ignore(jobStore.update(jobId, { error: syncAndRelease.failure.message }));
        return yield* Effect.fail(syncAndRelease.failure);
      }

      const dispatched = yield* Effect.result(operations.followUp({
        agentId,
        prompt,
        requestId,
        wait: true,
        timeoutSeconds: 45,
        intervalSeconds: 1,
      }));
      if (dispatched._tag === "Failure") {
        yield* Effect.ignore(jobStore.update(jobId, { error: dispatched.failure.message }));
        return yield* Effect.fail(dispatched.failure);
      }
      runId = dispatched.success.receipt.runId;
      record = yield* jobStore.update(jobId, {
        state: "running",
        ...(runId ? { runId } : {}),
        error: undefined,
      });
    } else {
      const launched = yield* operations.launch({
        prompt,
        env: options.env,
        repo: options.repo,
        ref: options.ref,
        pr: options.pr,
        repos: options.repos,
        scratch: options.scratch,
        tier: validated.tier,
        model: options.model,
        configModel: config.model,
        modelRoles: config.modelRoles,
        defaultThinkingLevel: config.defaultThinkingLevel,
        name: jobId.replace(/_/g, "-"),
        requestId,
      });
      agentId = launched.receipt.agentId;
      runId = launched.receipt.runId;
      resolvedModel = launched.receipt.resolvedModel;

      record = yield* jobStore.insert({
        schema: "v1",
        jobId,
        requestId,
        account: String(me.userId),
        fingerprint,
        agentId,
        ...(runId ? { runId } : {}),
        state: "running",
        platform: effectiveJobPlatform,
        ...(options.env ? { envName: options.env } : {}),
        target: targetLabel,
        ...(validated.tier ? { tier: validated.tier } : {}),
        ...(resolvedModel ? { resolvedModel } : {}),
        command: options.command,
        artifactsDir: validated.artifactsDir,
        bundleName,
        chunkMb: validated.chunkMb,
        drainAfterSeconds: validated.drainAfterSeconds,
        epochCurrent: 1,
        epochMax: validated.maxEpochs,
        epochFence,
        resumeCount: 0,
        stagedMode,
        remoteWorkdir,
        archived: false,
        createdAt: nowIso,
        updatedAt: nowIso,
      });
    }

    if (options.wait && runId) {
      yield* Effect.ignore(operations.waitRun(
        agentId,
        runId,
        options.timeoutSeconds ?? config.wait?.timeoutSeconds ?? 900,
        options.intervalSeconds ?? config.wait?.intervalSeconds ?? 5,
      ));
      const refreshed = yield* jobStatus({ jobId, refresh: true });
      record = refreshed.job;
      if (delegationInfo) {
        yield* cascadeRevokeDelegationsForParent({
          parentAgentId: agentId,
          parentLeaseId: jobId,
          stateDir: defaultStateDir(),
        });
      }
    }

    return {
      schema: "v1" as const,
      dryRun: false as const,
      replayed: false,
      costTargetCents: 3.14,
      job: record,
      ...(delegationInfo ? { delegation: delegationInfo } : {}),
      pollAfterSec: 15,
      nextCommand: `cursor-use job status ${jobId} --json`,
    };
});

const POST_FINISH_ARTIFACT_GRACE_DELAYS_MS = [1_500, 2_500, 4_000] as const;

function resolveJobRecord(jobStore: typeof JobStore.Service, selector?: {
  readonly jobId?: string | undefined;
  readonly requestId?: string | undefined;
}) {
  return Effect.gen(function* () {
    if (selector?.jobId) return yield* jobStore.get(validateJobId(selector.jobId));
    if (selector?.requestId) {
      const found = yield* jobStore.getByRequestId(selector.requestId);
      if (!found) return yield* Effect.fail(new Fault({ code: "JOB_NOT_FOUND", message: `No job found for request ID "${selector.requestId}".` }));
      return found;
    }
    return yield* jobStore.latest();
  });
}

function fetchJobResultArtifact(
  agentId: string,
  jobId: string,
  artifactPaths: ReadonlySet<string>,
): Effect.Effect<JobResultArtifact | undefined, Fault, CursorApi | ArtifactDownloader> {
  return Effect.gen(function* () {
    const scopedPath = `artifacts/${jobId}.job_result.json`;
    const genericPath = "artifacts/job_result.json";
    const chosen = artifactPaths.has(scopedPath) ? scopedPath : (artifactPaths.has(genericPath) ? genericPath : undefined);
    if (!chosen) return undefined;
    const tmpDir = mkdtempSync(join(tmpdir(), "cursor-use-jobres-"));
    const destFile = join(tmpDir, "job_result.json");
    return yield* downloadArtifact(agentId, chosen, destFile, { maxBytes: 1024 * 1024, timeoutSeconds: 60 }).pipe(
      Effect.flatMap(() => Effect.try({
        try: () => Schema.decodeUnknownSync(JobResultArtifactSchema)(JSON.parse(readFileSync(destFile, "utf8"))),
        catch: (e) => new Fault({ code: "JOB_CHECKPOINT_CORRUPT", message: `Malformed job_result.json for ${jobId}: ${String(e)}` }),
      })),
      Effect.ensuring(Effect.sync(() => {
        try { rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
      })),
    );
  });
}

export const jobStatus = Effect.fn("job.status")(function* (options: {
  readonly jobId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly refresh?: boolean | undefined;
} = {}) {
    const jobStore = yield* JobStore;
    let job = yield* resolveJobRecord(jobStore, options);
    const shouldRefresh = options.refresh !== false && job.state !== "pulled" && job.state !== "archived";
    if (!shouldRefresh) {
      return {
        schema: "v1" as const,
        job,
        remoteRunStatus: null,
        jobResult: null,
        artifacts: undefined,
      };
    }

    let summary = yield* operations.agentResult(job.agentId, job.runId);
    let runStatus = summary.run?.status;
    let artifactItems = summary.artifacts.items;
    let artifactSet = new Set(artifactItems.map((a) => a.path));
    let rawCostCents = (summary.usage as { cost?: { rawCostCents?: number } } | undefined)?.cost?.rawCostCents;
    let chargedCents = (summary.usage as { cost?: { chargedCents?: number } } | undefined)?.cost?.chargedCents;

    let resultJson: JobResultArtifact | undefined;
    if (runStatus && operations.terminalRunStatuses.has(runStatus)) {
      if (runStatus === "FINISHED" && job.state !== "failed") {
        const firstTry = yield* Effect.result(fetchJobResultArtifact(job.agentId, job.jobId, artifactSet));
        if (firstTry._tag === "Success") {
          resultJson = firstTry.success;
        } else if (firstTry.failure.code === "JOB_CHECKPOINT_CORRUPT") {
          return yield* Effect.fail(firstTry.failure);
        }
        for (let i = 0; i < POST_FINISH_ARTIFACT_GRACE_DELAYS_MS.length && runStatus === "FINISHED" && !resultJson; i += 1) {
          const delayMs = POST_FINISH_ARTIFACT_GRACE_DELAYS_MS[i]!;
          const isLast = i === POST_FINISH_ARTIFACT_GRACE_DELAYS_MS.length - 1;
          yield* Effect.sleep(`${delayMs} millis`);
          summary = yield* operations.agentResult(job.agentId, job.runId);
          runStatus = summary.run?.status;
          artifactItems = summary.artifacts.items;
          artifactSet = new Set(artifactItems.map((a) => a.path));
          rawCostCents = (summary.usage as { cost?: { rawCostCents?: number } } | undefined)?.cost?.rawCostCents;
          chargedCents = (summary.usage as { cost?: { chargedCents?: number } } | undefined)?.cost?.chargedCents;
          if (runStatus && operations.terminalRunStatuses.has(runStatus)) {
            if (isLast) {
              resultJson = yield* fetchJobResultArtifact(job.agentId, job.jobId, artifactSet);
            } else {
              const nextTry = yield* Effect.result(fetchJobResultArtifact(job.agentId, job.jobId, artifactSet));
              if (nextTry._tag === "Success") {
                resultJson = nextTry.success;
              } else if (nextTry.failure.code === "JOB_CHECKPOINT_CORRUPT") {
                return yield* Effect.fail(nextTry.failure);
              }
            }
          }
        }
      } else {
        resultJson = yield* fetchJobResultArtifact(job.agentId, job.jobId, artifactSet);
      }
    }

    let nextState: JobState = job.state;
    let errorText = job.error;
    if (summary.agent.status === "ARCHIVED" && job.state !== "pulled") {
      nextState = "archived";
    } else if (runStatus === "CANCELLED") {
      nextState = "cancelled";
    } else if (runStatus && operations.activeRunStatuses.has(runStatus)) {
      nextState = "running";
    } else if (runStatus === "FINISHED") {
      if (resultJson) {
        if (resultJson.pausedEpoch) {
          nextState = "paused_epoch";
        } else if (resultJson.exitCode === 0) {
          nextState = "succeeded";
          errorText = undefined;
        } else {
          nextState = "failed";
          errorText = `Deterministic command exited with code ${resultJson.exitCode}.`;
        }
      } else {
        nextState = "failed";
        errorText = "Cloud run finished without committing job_result.json.";
      }
    } else if (runStatus === "ERROR" || runStatus === "EXPIRED") {
      nextState = resultJson?.pausedEpoch ? "paused_epoch" : "failed";
      errorText = `Cloud run ended with ${runStatus}.`;
    }

    // If an earlier status check marked the job `failed` solely due to delayed S3 artifact indexing
    // (`exitCode === undefined`) and a later refresh discovers `job_result.json`, bridge cleanly via `running`.
    if (
      job.state === "failed"
      && job.exitCode === undefined
      && resultJson !== undefined
      && (nextState === "succeeded" || nextState === "paused_epoch")
    ) {
      job = yield* jobStore.update(job.jobId, { state: "running", error: undefined });
    }

    job = yield* jobStore.update(job.jobId, {
      state: nextState,
      ...(summary.run?.id ? { runId: summary.run.id } : {}),
      ...(resultJson ? {
        platform: resultJson.platform,
        exitCode: resultJson.exitCode,
        pausedEpoch: resultJson.pausedEpoch,
        hasBundle: resultJson.hasBundle,
        durationMs: resultJson.durationMs,
      } : {}),
      ...(rawCostCents !== undefined ? { rawCostCents } : {}),
      ...(chargedCents !== undefined ? { chargedCents } : {}),
      archived: summary.agent.status === "ARCHIVED" || job.archived,
      error: errorText,
    });

    const nextCommand = job.state === "paused_epoch"
      ? `cursor-use job resume ${job.jobId} --json`
      : (job.state === "succeeded" || job.state === "failed"
          ? `cursor-use job pull ${job.jobId} --out ./out-${job.jobId} --json`
          : `cursor-use job status ${job.jobId} --json`);

    return {
      schema: "v1" as const,
      job,
      remoteRunStatus: runStatus ?? null,
      jobResult: resultJson ?? null,
      artifacts: artifactItems,
      ...(job.state === "running" ? { pollAfterSec: 15 } : {}),
      nextCommand,
    };
});

export const jobResume = Effect.fn("job.resume")(function* (options: {
  readonly jobId: string;
  readonly requestId?: string | undefined;
  readonly maxEpochs?: number | undefined;
  readonly drainAfter?: string | number | undefined;
  readonly wait?: boolean | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly intervalSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
}) {
    const config = yield* loadUserConfig();
    const jobStore = yield* JobStore;
    const refreshed = yield* jobStatus({ jobId: options.jobId, refresh: true });
    const job = refreshed.job;

    if (job.state !== "paused_epoch" && job.state !== "failed") {
      return yield* Effect.fail(new Fault({
        code: "JOB_STATE_CONFLICT",
        message: `Job "${job.jobId}" is in state "${job.state}"; only "paused_epoch" or interrupted "failed" jobs can be resumed.`,
        details: { jobId: job.jobId, state: job.state },
      }));
    }

    const effectiveMaxEpochs = options.maxEpochs ?? job.epochMax;
    assertInput(Number.isInteger(effectiveMaxEpochs) && effectiveMaxEpochs >= 1 && effectiveMaxEpochs <= 64, "--max-epochs must be 1..64.");
    const nextEpoch = job.epochCurrent + 1;
    if (nextEpoch > effectiveMaxEpochs) {
      return yield* Effect.fail(new Fault({
        code: "EPOCH_CEILING",
        message: `Job "${job.jobId}" reached epoch ceiling (${job.epochCurrent}/${effectiveMaxEpochs}); pass a higher --max-epochs to authorize continuation.`,
        details: { jobId: job.jobId, epochCurrent: job.epochCurrent, epochMax: effectiveMaxEpochs },
      }));
    }

    const drainAfterSeconds = options.drainAfter !== undefined
      ? parseDurationSeconds(options.drainAfter, "--drain-after")
      : job.drainAfterSeconds;
    const nextFence = mintEpochFence(nextEpoch);
    const resumeReqId = options.requestId ?? `req_${job.jobId}_ep${nextEpoch}_${nextFence.slice(-4)}`;
    const recoveryMode = (job.platform === "macos" || job.platform === "windows")
      ? "rehydrate-followup" as const
      : "thaw-in-place" as const;

    const resumeEntryInput: EntrypointBuildInput = {
      jobId: job.jobId,
      command: job.command,
      artifactsDir: job.artifactsDir,
      bundleName: job.bundleName,
      chunkMb: job.chunkMb,
      drainAfterSeconds,
      epochCurrent: nextEpoch,
      epochMax: effectiveMaxEpochs,
      epochFence: nextFence,
      remoteWorkdir: `.cursor-use-jobs/${job.jobId}/workspace`,
    };
    const entrypoint = job.platform === "windows"
      ? buildWindowsSingleTurnEntrypointScript(resumeEntryInput)
      : buildSingleTurnEntrypointScript(resumeEntryInput);
    const prompt = job.platform === "windows"
      ? buildWindowsSingleTurnJobPrompt(entrypoint)
      : buildSingleTurnJobPrompt(entrypoint);

    if (options.dryRun) {
      return {
        schema: "v1" as const,
        dryRun: true as const,
        jobId: job.jobId,
        agentId: job.agentId,
        nextEpoch,
        epochMax: effectiveMaxEpochs,
        epochFence: nextFence,
        recoveryMode,
        requestId: resumeReqId,
      };
    }

    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    if (quotaOpt._tag === "Some" && (job.tier === "cheap" || job.tier === "tiny")) {
      const q = yield* quotaOpt.value.inspect();
      const bar1Ok = job.tier === "cheap" && q.bars.bar1.status === "healthy";
      const bar2Ok = q.bars.bar2.status === "healthy";
      if (!bar1Ok && !bar2Ok) {
        return yield* Effect.fail(new Fault({
          code: "QUOTA_EXHAUSTED",
          message: `Low-cost quota bars for tier "${job.tier}" are tripped; refusing to resume job "${job.jobId}".`,
          status: 402,
          retryAfterSeconds: Math.max(q.bars.bar1.cooldownRemainingSec, q.bars.bar2.cooldownRemainingSec, 60),
          details: { jobId: job.jobId, tier: job.tier },
        }));
      }
    }

    const dispatchedRes = yield* Effect.result(operations.followUp({
      agentId: job.agentId,
      prompt,
      requestId: resumeReqId,
    }));
    if (dispatchedRes._tag === "Failure") {
      if (quotaOpt._tag === "Some" && (dispatchedRes.failure.status === 402 || dispatchedRes.failure.status === 429)) {
        yield* Effect.ignore(quotaOpt.value.tripBar({
          bar: job.tier === "tiny" ? "bar2" : "bar1",
          ...(job.resolvedModel ? { modelId: job.resolvedModel } : {}),
          errorCode: dispatchedRes.failure.code,
          ...(dispatchedRes.failure.retryAfterSeconds ? { cooldownSeconds: dispatchedRes.failure.retryAfterSeconds } : {}),
        }));
      }
      return yield* Effect.fail(dispatchedRes.failure);
    }
    const dispatched = dispatchedRes.success;
    const nextRunId = dispatched.receipt.runId;

    let updated = yield* jobStore.update(job.jobId, {
      state: "running",
      ...(nextRunId ? { runId: nextRunId } : {}),
      epochCurrent: nextEpoch,
      epochMax: effectiveMaxEpochs,
      epochFence: nextFence,
      drainAfterSeconds,
      resumeCount: job.resumeCount + 1,
      pausedEpoch: false,
      error: undefined,
    }, ["paused_epoch", "failed"]);

    if (options.wait && nextRunId) {
      yield* Effect.ignore(operations.waitRun(
        job.agentId,
        nextRunId,
        options.timeoutSeconds ?? config.wait?.timeoutSeconds ?? 900,
        options.intervalSeconds ?? config.wait?.intervalSeconds ?? 5,
      ));
      updated = (yield* jobStatus({ jobId: job.jobId, refresh: true })).job;
    }

    return {
      schema: "v1" as const,
      dryRun: false as const,
      recoveryMode,
      job: updated,
      pollAfterSec: 15,
      nextCommand: `cursor-use job status ${job.jobId} --json`,
    };
});

export const jobPull = Effect.fn("job.pull")(function* (options: {
  readonly jobId?: string | undefined;
  readonly outDir: string;
  readonly concurrency?: number | undefined;
  readonly maxBytes?: number | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly retries?: number | undefined;
  readonly archive?: boolean | undefined;
}) {
    const jobStore = yield* JobStore;
    const status = yield* jobStatus({ jobId: options.jobId, refresh: true });
    let job = status.job;
    if (job.state === "running" || job.state === "submitted") {
      return yield* Effect.fail(new Fault({
        code: "JOB_STATE_CONFLICT",
        message: `Job "${job.jobId}" is still active (${job.state}); wait until terminal or paused_epoch before pulling.`,
        retryAfterSeconds: 15,
      }));
    }

    const outRoot = yield* operations.validate(() => prepareArtifactsRoot(options.outDir));
    const artifacts = status.artifacts ?? (yield* operations.agentResult(job.agentId, job.runId)).artifacts.items;
    const artifactPaths = new Set(artifacts.map((a: { readonly path: string }) => a.path));
    const bundleManifestPath = `artifacts/${job.bundleName}.bundle.json`;
    const dlOpts: DownloadOptions = {
      maxBytes: options.maxBytes ?? DEFAULT_BUNDLE_PULL_MAX_BYTES,
      timeoutSeconds: options.timeoutSeconds ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
    };

    let bundleResult: { readonly tarSha256: string; readonly partCount: number; readonly extractedEntries: number } | null = null;
    const pulledFiles: Array<{ readonly artifactPath: string; readonly output: string; readonly bytes: number; readonly sha256: string }> = [];

    if (artifactPaths.has(bundleManifestPath)) {
      const bundleDest = join(outRoot, "bundle");
      const pulledBundle = yield* bundlePull({
        agentId: job.agentId,
        name: job.bundleName,
        dest: bundleDest,
        concurrency: options.concurrency ?? DEFAULT_BUNDLE_PULL_CONCURRENCY,
        maxBytes: options.maxBytes ?? DEFAULT_BUNDLE_PULL_MAX_BYTES,
        timeoutSeconds: options.timeoutSeconds ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
        retries: options.retries ?? DEFAULT_BUNDLE_PULL_RETRIES,
      });
      bundleResult = {
        tarSha256: pulledBundle.tarSha256,
        partCount: pulledBundle.partCount,
        extractedEntries: pulledBundle.extractedEntries,
      };
    }

    // Pull control metadata & any non-shard regular artifacts (never globbing stale unreferenced .tar.part* shards)
    for (const item of artifacts) {
      if (item.path === bundleManifestPath) continue;
      if (/\.tar\.part\d+$/.test(item.path)) continue;
      if (/\/\.[^/]+\.tmp-/.test(item.path)) continue;
      const destPath = yield* operations.validate(() => resolveSafeArtifactOutput(outRoot, item.path));
      if (existsSync(destPath)) rmSync(destPath, { force: true });
      const dl = yield* downloadArtifact(job.agentId, item.path, destPath, dlOpts);
      pulledFiles.push({
        artifactPath: dl.artifactPath,
        output: dl.output,
        bytes: dl.bytes,
        sha256: dl.sha256,
      });
    }

    job = yield* jobStore.update(job.jobId, {
      state: "pulled",
      pulledDir: outRoot,
      ...(bundleResult ? { pulledTarSha256: bundleResult.tarSha256 } : {}),
    });

    let archived = job.archived;
    if (options.archive && !archived) {
      yield* operations.archiveAgent(job.agentId);
      archived = true;
      job = yield* jobStore.update(job.jobId, { state: "archived", archived: true });
      const dlgStore = yield* resolvePoolDelegationStore();
      const activeForJob = yield* Effect.orElseSucceed(
        dlgStore.listActiveForParent({ parentAgentId: job.agentId, parentLeaseId: job.jobId }),
        () => [] as const,
      );
      if (activeForJob.length > 0) {
        yield* cascadeRevokeDelegationsForParent({
          parentAgentId: job.agentId,
          parentLeaseId: job.jobId,
          ...(dlgStore.stateDir ? { stateDir: dlgStore.stateDir } : {}),
        });
      }
    }

    return {
      schema: "v1" as const,
      job,
      outDir: outRoot,
      bundle: bundleResult,
      pulledFiles,
      archived,
    };
});

export const jobList = Effect.fn("job.list")(function* (options: {
  readonly state?: string | undefined;
  readonly limit?: number | undefined;
} = {}) {
    const jobStore = yield* JobStore;
    const stateFilter = yield* operations.validate(() => {
      if (options.state === undefined) return undefined;
      assertInput(
        (JOB_STATES as ReadonlyArray<string>).includes(options.state),
        `--state must be one of: ${JOB_STATES.join(", ")}.`,
      );
      return options.state as JobState;
    });
    const limit = options.limit ?? 20;
    assertInput(Number.isInteger(limit) && limit >= 1 && limit <= 500, "--limit must be 1..500.");
    const items = yield* jobStore.list({ state: stateFilter, limit });
    return {
      schema: "v1" as const,
      count: items.length,
      items,
    };
});

export const jobCancel = Effect.fn("job.cancel")(function* (options: {
  readonly jobId?: string | undefined;
  readonly archive?: boolean | undefined;
}) {
    const jobStore = yield* JobStore;
    let job = yield* resolveJobRecord(jobStore, { jobId: options.jobId });
    let cancelledRunId: string | null = null;
    if (job.runId && (job.state === "submitted" || job.state === "running")) {
      const summary = yield* operations.agentResult(job.agentId, job.runId);
      if (summary.run && operations.activeRunStatuses.has(summary.run.status)) {
        yield* operations.cancelRun(job.agentId, summary.run.id);
        cancelledRunId = summary.run.id;
      }
    }
    job = yield* jobStore.update(job.jobId, { state: "cancelled" });
    {
      const dlgStore = yield* resolvePoolDelegationStore();
      const activeForJob = yield* Effect.orElseSucceed(
        dlgStore.listActiveForParent({ parentAgentId: job.agentId, parentLeaseId: job.jobId }),
        () => [] as const,
      );
      if (activeForJob.length > 0) {
        yield* cascadeRevokeDelegationsForParent({
          parentAgentId: job.agentId,
          parentLeaseId: job.jobId,
          ...(dlgStore.stateDir ? { stateDir: dlgStore.stateDir } : {}),
        });
      }
    }
    let archived = job.archived;
    if (options.archive && !archived) {
      yield* operations.archiveAgent(job.agentId);
      archived = true;
      job = yield* jobStore.update(job.jobId, { state: "archived", archived: true });
    }
    return {
      schema: "v1" as const,
      job,
      cancelledRunId,
      archived,
    };
});
