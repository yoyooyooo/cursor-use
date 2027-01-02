import { dlopen, FFIType } from "bun:ffi";
import type { Database } from "bun:sqlite";
import {
  closeSync,
  constants,
  fchmodSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readSync,
} from "node:fs";
import { dirname, resolve } from "node:path";
import { Fault } from "../kernel/errors.ts";

export type HostQuotaLane = "standard" | "storage";

export const HOST_QUOTA_DEFAULT_STANDARD_CAP = 18;
export const HOST_QUOTA_DEFAULT_STORAGE_CAP = 3;
export const HOST_QUOTA_DEFAULT_TOTAL_CAP = 21;
export const HOST_QUOTA_ISOLATED_DEFAULT_STANDARD_CAP = 5;
export const HOST_QUOTA_ISOLATED_DEFAULT_STORAGE_CAP = 3;
export const HOST_QUOTA_ISOLATED_DEFAULT_SLOTS = 8;
export const MAX_HOST_QUOTA_LEASES_BYTES = 262_144;

const CB_HOT_IDLE_GRACE_SECONDS = 900;

export type HostQuotaEnv = {
  readonly lockPath?: string | undefined;
  readonly leasesPath?: string | undefined;
  readonly leaseId: string;
  readonly enabled: boolean;
};

export type HostQuotaLeaseEntry = {
  readonly leaseId: string;
  readonly slots: number;
  readonly standardCap: number;
  readonly storageCap: number;
  readonly expiresAtMs?: number | undefined;
};

export type ParsedHostQuotaLeases = {
  readonly leases: ReadonlyArray<HostQuotaLeaseEntry>;
  readonly myLease?: HostQuotaLeaseEntry | undefined;
  readonly otherReservedSlots: number;
};

export type ActiveHostQuotaCounts = {
  readonly activeStandard: number;
  readonly activeStorage: number;
  readonly activeTotal: number;
  readonly activeStandardAgentIds: ReadonlyArray<string>;
  readonly activeStorageAgentIds: ReadonlyArray<string>;
};

export type HostQuotaAdmissionDecision = {
  readonly admitted: boolean;
  readonly mode: "standalone" | "host-production" | "host-isolated";
  readonly quotaLane: HostQuotaLane;
  readonly counts: ActiveHostQuotaCounts;
  readonly effectiveLaneCap: number;
  readonly effectiveTotalCap: number;
  readonly otherReservedSlots: number;
  readonly leaseId: string;
};

const FLOCK_LOCK_EX = 2;
const FLOCK_LOCK_UN = 8;

type FlockSymbol = (fd: number, operation: number) => number;
let cachedFlock: FlockSymbol | undefined;

function loadNativeFlock(): FlockSymbol {
  if (cachedFlock) return cachedFlock;
  const candidates = process.platform === "darwin"
    ? ["libSystem.B.dylib", "/usr/lib/libSystem.B.dylib"]
    : ["libc.so.6", "libc.so", "libc.musl-x86_64.so.1", "libc.musl-aarch64.so.1"];
  let lastError: unknown;
  for (const libName of candidates) {
    try {
      const lib = dlopen(libName, {
        flock: {
          args: [FFIType.i32, FFIType.i32],
          returns: FFIType.i32,
        },
      });
      cachedFlock = (fd: number, op: number) => lib.symbols.flock(fd, op);
      return cachedFlock;
    } catch (error) {
      lastError = error;
    }
  }
  throw new Fault({
    code: "LOCAL_STORE_ERROR",
    message: `Unable to load native flock(2) via Bun FFI: ${String(lastError)}`,
  });
}

export function readHostQuotaEnv(
  envVars: Readonly<Record<string, string | undefined>> = process.env,
): HostQuotaEnv {
  const lockRaw = envVars.CURSOR_USE_HOST_QUOTA_LOCK?.trim();
  const leasesRaw = envVars.CURSOR_USE_HOST_QUOTA_LEASES?.trim();
  const leaseId = envVars.CURSOR_USE_HOST_QUOTA_LEASE_ID?.trim() ?? "";
  const lockPath = lockRaw && lockRaw.length > 0 ? lockRaw : undefined;
  const leasesPath = leasesRaw && leasesRaw.length > 0 ? leasesRaw : undefined;
  return {
    ...(lockPath ? { lockPath } : {}),
    ...(leasesPath ? { leasesPath } : {}),
    leaseId,
    enabled: Boolean(lockPath || leasesPath || leaseId.length > 0),
  };
}

export function resolveEffectiveMaxActiveVms(
  explicitMaxActiveVms: number | undefined,
  fallbackDefault: number,
  envVars: Readonly<Record<string, string | undefined>> = process.env,
): number {
  if (explicitMaxActiveVms !== undefined) return explicitMaxActiveVms;
  const quotaEnv = readHostQuotaEnv(envVars);
  if (quotaEnv.leasesPath || quotaEnv.lockPath) {
    return HOST_QUOTA_DEFAULT_STANDARD_CAP;
  }
  return fallbackDefault;
}

function ensureParentDirectory(filePath: string): string {
  const resolved = resolve(filePath);
  const parentDir = dirname(resolved);
  try {
    const parentStat = lstatSync(parentDir);
    if (parentStat.isSymbolicLink() || !parentStat.isDirectory()) {
      throw new Fault({
        code: "LOCAL_FILE_ERROR",
        message: `Refusing host quota path whose parent "${parentDir}" is a symlink or non-directory.`,
      });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
    if (code !== "ENOENT") {
      throw new Fault({
        code: "LOCAL_FILE_ERROR",
        message: `Unable to stat host quota parent directory "${parentDir}": ${String(error)}`,
      });
    }
    mkdirSync(parentDir, { recursive: true, mode: 0o755 });
    const createdStat = lstatSync(parentDir);
    if (createdStat.isSymbolicLink() || !createdStat.isDirectory()) {
      throw new Fault({
        code: "LOCAL_FILE_ERROR",
        message: `Refusing host quota path whose created parent "${parentDir}" is a symlink or non-directory.`,
      });
    }
  }
  return resolved;
}

/**
 * Acquires the outer host-level `flock(LOCK_EX)` strictly outside SQLite `BEGIN IMMEDIATE`
 * and releases it immediately after the `< 1ms` synchronous transaction callback completes.
 */
export function withHostQuotaLock<A>(
  envVars: Readonly<Record<string, string | undefined>> | undefined,
  body: () => A,
): A {
  const quotaEnv = readHostQuotaEnv(envVars ?? process.env);
  if (!quotaEnv.lockPath) {
    return body();
  }
  const resolvedLockPath = ensureParentDirectory(quotaEnv.lockPath);
  try {
    const st = lstatSync(resolvedLockPath);
    if (st.isSymbolicLink()) {
      throw new Fault({
        code: "LOCAL_FILE_ERROR",
        message: `Refusing to acquire host quota flock on symlink "${resolvedLockPath}".`,
      });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
    if (code !== "ENOENT") {
      throw new Fault({
        code: "LOCAL_FILE_ERROR",
        message: `Unable to stat host quota lock path "${resolvedLockPath}": ${String(error)}`,
      });
    }
  }

  const flockFn = loadNativeFlock();
  const openFlags = constants.O_CREAT | constants.O_RDWR | (constants.O_NOFOLLOW ?? 0);
  let fd: number;
  try {
    fd = openSync(resolvedLockPath, openFlags, 0o600);
  } catch (error) {
    throw new Fault({
      code: "LOCAL_FILE_ERROR",
      message: `Unable to open host quota lock "${resolvedLockPath}": ${String(error)}`,
    });
  }

  let locked = false;
  try {
    try {
      fchmodSync(fd, 0o600);
    } catch {
      // Best-effort permission tightening when lock file is owned by another user.
    }
    let attempts = 0;
    while (true) {
      const rc = flockFn(fd, FLOCK_LOCK_EX);
      if (rc === 0) {
        locked = true;
        break;
      }
      attempts += 1;
      if (attempts >= 8) {
        throw new Fault({
          code: "LOCAL_STORE_BUSY",
          message: `Failed acquiring host quota flock(LOCK_EX) on "${resolvedLockPath}" (rc=${rc}).`,
        });
      }
    }
    return body();
  } finally {
    try {
      if (locked) {
        flockFn(fd, FLOCK_LOCK_UN);
      }
    } finally {
      try {
        closeSync(fd);
      } catch {
        // ignore close failure
      }
    }
  }
}

function parseLeaseExpiryMs(record: Record<string, unknown>): {
  readonly hasExpiry: boolean;
  readonly expiresAtMs?: number | undefined;
  readonly invalid: boolean;
} {
  const candidates: ReadonlyArray<readonly [string, boolean]> = [
    ["expiresAtMs", false],
    ["expires_at_ms", false],
    ["expiresAtEpoch", true],
    ["expires_at_epoch", true],
    ["expiresAt", false],
    ["expires_at", false],
  ];
  for (const [key, forceSeconds] of candidates) {
    const raw = record[key];
    if (raw === undefined || raw === null || raw === "") continue;
    if (typeof raw === "number") {
      if (!Number.isFinite(raw) || raw <= 0) {
        return { hasExpiry: true, expiresAtMs: 0, invalid: !Number.isFinite(raw) };
      }
      const ms = forceSeconds || raw < 1e11 ? Math.floor(raw * 1000) : Math.floor(raw);
      return { hasExpiry: true, expiresAtMs: ms, invalid: false };
    }
    if (typeof raw === "string") {
      const trimmed = raw.trim();
      if (!trimmed) continue;
      if (/^[+-]?\d+(?:\.\d+)?$/.test(trimmed)) {
        const num = Number(trimmed);
        if (!Number.isFinite(num) || num <= 0) {
          return { hasExpiry: true, expiresAtMs: 0, invalid: !Number.isFinite(num) };
        }
        const ms = forceSeconds || num < 1e11 ? Math.floor(num * 1000) : Math.floor(num);
        return { hasExpiry: true, expiresAtMs: ms, invalid: false };
      }
      const parsed = Date.parse(trimmed);
      if (!Number.isFinite(parsed)) {
        return { hasExpiry: true, invalid: true };
      }
      return { hasExpiry: true, expiresAtMs: parsed, invalid: false };
    }
    return { hasExpiry: true, invalid: true };
  }
  return { hasExpiry: false, invalid: false };
}

function toNonNegativeInt(raw: unknown, fallback: number): number {
  if (typeof raw === "number" && Number.isFinite(raw)) {
    return Math.max(0, Math.floor(raw));
  }
  if (typeof raw === "string" && /^\d+$/.test(raw.trim())) {
    return Math.max(0, Number.parseInt(raw.trim(), 10));
  }
  return fallback;
}

function isLeaseScalarField(value: unknown): boolean {
  return typeof value === "number" || typeof value === "string";
}

function hasLeasePayloadFields(rec: Record<string, unknown>): boolean {
  return (
    "slots" in rec
    || "reservedSlots" in rec
    || "reserved_slots" in rec
    || "standardCap" in rec
    || "standard_cap" in rec
    || "storageCap" in rec
    || "storage_cap" in rec
    || "expiresAtMs" in rec
    || "expires_at_ms" in rec
    || "expiresAtEpoch" in rec
    || "expires_at_epoch" in rec
    || "expiresAt" in rec
    || "expires_at" in rec
  );
}

function isSingleLeaseRootObject(obj: Record<string, unknown>): boolean {
  if (typeof obj.leaseId === "string" || typeof obj.lease_id === "string" || typeof obj.id === "string") {
    return true;
  }
  return (
    isLeaseScalarField(obj.slots)
    || isLeaseScalarField(obj.reservedSlots)
    || isLeaseScalarField(obj.reserved_slots)
    || isLeaseScalarField(obj.standardCap)
    || isLeaseScalarField(obj.standard_cap)
    || isLeaseScalarField(obj.storageCap)
    || isLeaseScalarField(obj.storage_cap)
  );
}

function readHostQuotaLeasesTextSafe(
  rawLeasesPath: string,
  leaseId: string,
): string | undefined {
  const resolvedPath = resolve(rawLeasesPath);
  const parentDir = dirname(resolvedPath);
  try {
    const parentStat = lstatSync(parentDir);
    if (parentStat.isSymbolicLink() || !parentStat.isDirectory()) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Refusing CURSOR_USE_HOST_QUOTA_LEASES whose parent "${parentDir}" is a symlink or non-directory (fail-closed).`,
        details: { leaseId, reason: "leases_parent_symlink" },
      });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
    if (code === "ENOENT") {
      try {
        mkdirSync(parentDir, { recursive: true, mode: 0o755 });
        const createdParent = lstatSync(parentDir);
        if (createdParent.isSymbolicLink() || !createdParent.isDirectory()) {
          throw new Fault({
            code: "POOL_CAPACITY_EXHAUSTED",
            message: `Refusing CURSOR_USE_HOST_QUOTA_LEASES whose parent "${parentDir}" is a symlink or non-directory (fail-closed).`,
            details: { leaseId, reason: "leases_parent_symlink" },
          });
        }
      } catch (mkErr) {
        if (mkErr instanceof Fault) throw mkErr;
        throw new Fault({
          code: "POOL_CAPACITY_EXHAUSTED",
          message: `Unable to prepare parent directory for CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" (fail-closed): ${String(mkErr)}`,
          details: { leaseId, reason: "leases_parent_prepare_error" },
        });
      }
    } else {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Unable to stat parent directory of CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" (fail-closed): ${String(error)}`,
        details: { leaseId, reason: "leases_parent_stat_error" },
      });
    }
  }

  try {
    const preStat = lstatSync(resolvedPath);
    if (preStat.isSymbolicLink()) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Refusing symlink CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" (fail-closed).`,
        details: { leaseId, reason: "leases_file_symlink" },
      });
    }
    if (!preStat.isFile()) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Refusing non-regular CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" (fail-closed).`,
        details: { leaseId, reason: "leases_file_not_regular" },
      });
    }
    if (preStat.size < 0 || preStat.size >= MAX_HOST_QUOTA_LEASES_BYTES) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" exceeds ${MAX_HOST_QUOTA_LEASES_BYTES - 1} bytes (${preStat.size} bytes, fail-closed).`,
        details: { leaseId, reason: "leases_file_too_large", size: preStat.size },
      });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
    if (code === "ENOENT") {
      if (leaseId.length > 0) {
        throw new Fault({
          code: "POOL_CAPACITY_EXHAUSTED",
          message: `Host quota pre-lease "${leaseId}" not found because "${resolvedPath}" does not exist (fail-closed).`,
          details: { leaseId, reason: "leases_file_enoent" },
        });
      }
      return undefined;
    }
    throw new Fault({
      code: "POOL_CAPACITY_EXHAUSTED",
      message: `Unable to stat CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" (fail-closed): ${String(error)}`,
      details: { leaseId, reason: "leases_file_read_error" },
    });
  }

  const openFlags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);
  let fd: number;
  try {
    fd = openSync(resolvedPath, openFlags);
  } catch (error) {
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
    if (code === "ENOENT") {
      if (leaseId.length > 0) {
        throw new Fault({
          code: "POOL_CAPACITY_EXHAUSTED",
          message: `Host quota pre-lease "${leaseId}" not found because "${resolvedPath}" does not exist (fail-closed).`,
          details: { leaseId, reason: "leases_file_enoent" },
        });
      }
      return undefined;
    }
    throw new Fault({
      code: "POOL_CAPACITY_EXHAUSTED",
      message: `Unable to open CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" with O_NOFOLLOW (fail-closed): ${String(error)}`,
      details: { leaseId, reason: code === "ELOOP" ? "leases_file_symlink" : "leases_file_read_error" },
    });
  }

  try {
    const fdStat = fstatSync(fd);
    if (!fdStat.isFile()) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Refusing non-regular CURSOR_USE_HOST_QUOTA_LEASES descriptor at "${resolvedPath}" (fail-closed).`,
        details: { leaseId, reason: "leases_file_not_regular" },
      });
    }
    if (fdStat.size < 0 || fdStat.size >= MAX_HOST_QUOTA_LEASES_BYTES) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" exceeds ${MAX_HOST_QUOTA_LEASES_BYTES - 1} bytes (${fdStat.size} bytes, fail-closed).`,
        details: { leaseId, reason: "leases_file_too_large", size: fdStat.size },
      });
    }

    const buffer = Buffer.allocUnsafe(MAX_HOST_QUOTA_LEASES_BYTES);
    let offset = 0;
    while (offset < MAX_HOST_QUOTA_LEASES_BYTES) {
      const bytesRead = readSync(fd, buffer, offset, MAX_HOST_QUOTA_LEASES_BYTES - offset, null);
      if (bytesRead === 0) break;
      offset += bytesRead;
    }
    if (offset >= MAX_HOST_QUOTA_LEASES_BYTES) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `CURSOR_USE_HOST_QUOTA_LEASES at "${resolvedPath}" reached >= ${MAX_HOST_QUOTA_LEASES_BYTES} bytes while reading (fail-closed).`,
        details: { leaseId, reason: "leases_file_too_large", size: offset },
      });
    }
    return buffer.subarray(0, offset).toString("utf8");
  } finally {
    try {
      closeSync(fd);
    } catch {
      // ignore close failure
    }
  }
}

function normalizeLeaseEntry(
  rawEntry: unknown,
  fallbackId?: string,
  anonymousId?: string,
): {
  readonly entry?: HostQuotaLeaseEntry | undefined;
  readonly released: boolean;
  readonly releasedLeaseId?: string | undefined;
  readonly invalidExpiry: boolean;
} {
  if (!rawEntry || typeof rawEntry !== "object" || Array.isArray(rawEntry)) {
    return { released: false, invalidExpiry: false };
  }
  const rec = rawEntry as Record<string, unknown>;
  const idRaw = rec.leaseId ?? rec.lease_id ?? rec.id ?? fallbackId;
  let leaseId = typeof idRaw === "string" ? idRaw.trim() : "";
  if (!leaseId) {
    if (anonymousId && hasLeasePayloadFields(rec)) {
      leaseId = anonymousId;
    } else {
      return { released: false, invalidExpiry: false };
    }
  }

  const isReleased =
    rec.released === true
    || rec.revoked === true
    || (rec.releasedAtMs !== undefined && rec.releasedAtMs !== null)
    || (rec.released_at_ms !== undefined && rec.released_at_ms !== null);
  if (isReleased) {
    return {
      released: true,
      releasedLeaseId: leaseId,
      invalidExpiry: false,
    };
  }

  const expiry = parseLeaseExpiryMs(rec);
  if (expiry.invalid) {
    return { released: false, invalidExpiry: true };
  }
  const standardCap = toNonNegativeInt(
    rec.standardCap ?? rec.standard_cap,
    HOST_QUOTA_ISOLATED_DEFAULT_STANDARD_CAP,
  );
  const storageCap = toNonNegativeInt(
    rec.storageCap ?? rec.storage_cap,
    HOST_QUOTA_ISOLATED_DEFAULT_STORAGE_CAP,
  );
  const slotsFallback = standardCap + storageCap;
  const slots = toNonNegativeInt(
    rec.slots ?? rec.reservedSlots ?? rec.reserved_slots,
    slotsFallback > 0 ? slotsFallback : HOST_QUOTA_ISOLATED_DEFAULT_SLOTS,
  );
  return {
    entry: {
      leaseId,
      slots,
      standardCap,
      storageCap,
      ...(expiry.hasExpiry && expiry.expiresAtMs !== undefined ? { expiresAtMs: expiry.expiresAtMs } : {}),
    },
    released: false,
    invalidExpiry: false,
  };
}

export function parseHostQuotaLeases(
  quotaEnv: HostQuotaEnv,
  nowMs: number,
): ParsedHostQuotaLeases {
  const leaseId = quotaEnv.leaseId;
  if (!quotaEnv.leasesPath) {
    if (leaseId.length > 0) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Host quota pre-lease "${leaseId}" cannot be verified because CURSOR_USE_HOST_QUOTA_LEASES is unset (fail-closed).`,
        details: { leaseId, reason: "missing_leases_path" },
      });
    }
    return { leases: [], otherReservedSlots: 0 };
  }

  const rawText = readHostQuotaLeasesTextSafe(quotaEnv.leasesPath, leaseId);
  if (rawText === undefined) {
    return { leases: [], otherReservedSlots: 0 };
  }

  const trimmed = rawText.trim();
  if (trimmed.length === 0) {
    if (leaseId.length > 0) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Host quota pre-lease "${leaseId}" is absent in empty CURSOR_USE_HOST_QUOTA_LEASES (fail-closed).`,
        details: { leaseId, reason: "leases_file_empty" },
      });
    }
    return { leases: [], otherReservedSlots: 0 };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    throw new Fault({
      code: "POOL_CAPACITY_EXHAUSTED",
      message: "CURSOR_USE_HOST_QUOTA_LEASES contains malformed JSON (fail-closed).",
      details: { leaseId, reason: "leases_json_corrupt" },
    });
  }

  const rawEntries: Array<{
    readonly value: unknown;
    readonly key?: string | undefined;
    readonly anonymousId?: string | undefined;
  }> = [];
  if (Array.isArray(parsed)) {
    for (const [idx, item] of parsed.entries()) {
      rawEntries.push({ value: item, anonymousId: `__lease_idx_${idx}__` });
    }
  } else if (parsed && typeof parsed === "object") {
    const obj = parsed as Record<string, unknown>;
    if (Array.isArray(obj.leases)) {
      for (const [idx, item] of obj.leases.entries()) {
        rawEntries.push({ value: item, anonymousId: `__lease_idx_${idx}__` });
      }
    } else if (obj.leases && typeof obj.leases === "object" && !Array.isArray(obj.leases)) {
      for (const [k, v] of Object.entries(obj.leases as Record<string, unknown>)) {
        rawEntries.push({ key: k, value: v });
      }
    } else if (Array.isArray(obj.items)) {
      for (const [idx, item] of obj.items.entries()) {
        rawEntries.push({ value: item, anonymousId: `__lease_idx_${idx}__` });
      }
    } else if (isSingleLeaseRootObject(obj)) {
      rawEntries.push({ value: obj, anonymousId: "__single_root_lease__" });
    } else {
      for (const [k, v] of Object.entries(obj)) {
        if (v && typeof v === "object" && !Array.isArray(v)) {
          rawEntries.push({ key: k, value: v });
        }
      }
    }
  } else {
    throw new Fault({
      code: "POOL_CAPACITY_EXHAUSTED",
      message: "CURSOR_USE_HOST_QUOTA_LEASES root must be a JSON object or array (fail-closed).",
      details: { leaseId, reason: "leases_json_invalid_root" },
    });
  }

  const activeLeases: HostQuotaLeaseEntry[] = [];
  const releasedLeaseIds = new Set<string>();
  for (const item of rawEntries) {
    const normalized = normalizeLeaseEntry(item.value, item.key, item.anonymousId);
    if (normalized.invalidExpiry) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: "CURSOR_USE_HOST_QUOTA_LEASES contains an invalid expiry timestamp (fail-closed).",
        details: { leaseId, reason: "lease_invalid_expiry" },
      });
    }
    if (normalized.released) {
      if (normalized.releasedLeaseId) {
        releasedLeaseIds.add(normalized.releasedLeaseId);
      }
      continue;
    }
    if (!normalized.entry) continue;
    if (normalized.entry.expiresAtMs !== undefined && normalized.entry.expiresAtMs <= nowMs) {
      continue;
    }
    if (normalized.entry.slots <= 0) continue;
    activeLeases.push(normalized.entry);
  }

  const myLease = leaseId.length > 0
    ? activeLeases.find((entry) => entry.leaseId === leaseId)
    : undefined;
  if (leaseId.length > 0 && !myLease) {
    if (releasedLeaseIds.has(leaseId)) {
      throw new Fault({
        code: "POOL_CAPACITY_EXHAUSTED",
        message: `Host quota pre-lease "${leaseId}" is released or revoked (missing or expired active pre-lease) in CURSOR_USE_HOST_QUOTA_LEASES (fail-closed).`,
        details: { leaseId, reason: "lease_released_or_revoked" },
      });
    }
    throw new Fault({
      code: "POOL_CAPACITY_EXHAUSTED",
      message: `Host quota pre-lease "${leaseId}" is missing or expired in CURSOR_USE_HOST_QUOTA_LEASES (fail-closed).`,
      details: { leaseId, reason: "lease_missing_or_expired" },
    });
  }

  let otherReservedSlots = 0;
  for (const entry of activeLeases) {
    if (entry.leaseId !== leaseId) {
      otherReservedSlots += entry.slots;
    }
  }

  return {
    leases: activeLeases,
    ...(myLease ? { myLease } : {}),
    otherReservedSlots,
  };
}

const ACTIVE_POOL_SLOT_STATES = new Set([
  "LEASED",
  "HOT_IDLE",
  "IDLE_WARM",
  "ARCHIVING",
  "EVICTING",
  "ARCHIVE_PENDING",
]);

const TERMINAL_RECEIPT_STATUSES = new Set([
  "FINISHED",
  "ERROR",
  "CANCELLED",
  "EXPIRED",
  "FAILED",
  "ARCHIVED",
  "IDLE",
]);

/**
 * Deduplicates active running Cloud VMs by `agent_id` across `pool_slots`, `pool_reservations`
 * (dynamically adapting to 2-column stub tables), `jobs`, `vm_pins`, and running `cb-*` receipts,
 * while excluding `$0` sleeping `FROZEN` VMs and historical terminal/archived rows.
 */
export function countActiveHostQuotaVms(db: Database, nowMs: number): ActiveHostQuotaCounts {
  const tableRows = db.query<{ name: string }, []>(
    "SELECT name FROM sqlite_master WHERE type = 'table'",
  ).all();
  const tables = new Set(tableRows.map((r) => r.name));

  const activeStandardAgents = new Set<string>();
  const activeStorageAgents = new Set<string>();
  const inactiveSlotAgents = new Set<string>();

  if (tables.has("pool_slots")) {
    const slotCols = new Set(
      db.query<{ name: string }, []>("PRAGMA table_info(pool_slots)").all().map((c) => c.name),
    );
    const hasQuotaLane = slotCols.has("quota_lane");
    const rows = db.query<{
      agent_id: string;
      state: string;
      quota_lane?: string | null;
    }, []>(
      hasQuotaLane
        ? "SELECT agent_id, state, quota_lane FROM pool_slots"
        : "SELECT agent_id, state FROM pool_slots",
    ).all();
    for (const row of rows) {
      if (!row.agent_id) continue;
      if (ACTIVE_POOL_SLOT_STATES.has(row.state)) {
        if (row.quota_lane === "storage") {
          activeStorageAgents.add(row.agent_id);
          activeStandardAgents.delete(row.agent_id);
        } else if (!activeStorageAgents.has(row.agent_id)) {
          activeStandardAgents.add(row.agent_id);
        }
      } else {
        inactiveSlotAgents.add(row.agent_id);
      }
    }
  }

  let standardPendingReservations = 0;
  let storagePendingReservations = 0;
  if (tables.has("pool_reservations")) {
    const resCols = new Set(
      db.query<{ name: string }, []>("PRAGMA table_info(pool_reservations)").all().map((c) => c.name),
    );
    const hasRequestId = resCols.has("request_id");
    const hasUncertain = resCols.has("uncertain");
    const hasExpiresAtMs = resCols.has("expires_at_ms");
    const hasQuotaLane = resCols.has("quota_lane");

    const activeLeaseReqIds = new Set<string>();
    if (hasRequestId && tables.has("pool_leases")) {
      const leaseRows = db.query<{ request_id: string }, []>(
        "SELECT request_id FROM pool_leases WHERE released_at_ms IS NULL",
      ).all();
      for (const r of leaseRows) {
        if (r.request_id) activeLeaseReqIds.add(r.request_id);
      }
    }

    const selectCols = [
      hasRequestId ? "request_id" : "NULL AS request_id",
      hasQuotaLane ? "quota_lane" : "'standard' AS quota_lane",
    ].join(", ");

    let resRows: Array<{ request_id: string | null; quota_lane: string | null }>;
    if (hasUncertain && hasExpiresAtMs) {
      resRows = db.query<{ request_id: string | null; quota_lane: string | null }, [number]>(
        `SELECT ${selectCols} FROM pool_reservations WHERE COALESCE(uncertain, 0) = 1 OR expires_at_ms > ?`,
      ).all(nowMs);
    } else if (hasExpiresAtMs) {
      resRows = db.query<{ request_id: string | null; quota_lane: string | null }, [number]>(
        `SELECT ${selectCols} FROM pool_reservations WHERE expires_at_ms > ?`,
      ).all(nowMs);
    } else {
      resRows = db.query<{ request_id: string | null; quota_lane: string | null }, []>(
        `SELECT ${selectCols} FROM pool_reservations`,
      ).all();
    }

    for (const row of resRows) {
      if (row.request_id && activeLeaseReqIds.has(row.request_id)) continue;
      if (row.quota_lane === "storage") {
        storagePendingReservations += 1;
      } else {
        standardPendingReservations += 1;
      }
    }
  }

  if (tables.has("jobs")) {
    const jobRows = db.query<{ agent_id: string }, []>(
      "SELECT agent_id FROM jobs WHERE state IN ('submitted', 'running')",
    ).all();
    for (const row of jobRows) {
      if (row.agent_id && !activeStorageAgents.has(row.agent_id)) {
        activeStandardAgents.add(row.agent_id);
        inactiveSlotAgents.delete(row.agent_id);
      }
    }
  }

  if (tables.has("vm_pins")) {
    const pinRows = db.query<{ agent_id: string }, []>(
      "SELECT agent_id FROM vm_pins WHERE status = 'active'",
    ).all();
    for (const row of pinRows) {
      if (row.agent_id && !activeStorageAgents.has(row.agent_id)) {
        activeStandardAgents.add(row.agent_id);
        inactiveSlotAgents.delete(row.agent_id);
      }
    }
  }

  if (tables.has("receipts")) {
    const nowEpoch = Math.floor(nowMs / 1000);
    const cbRows = db.query<{ request_id: string; state: string; data: string }, []>(
      "SELECT request_id, state, data FROM receipts WHERE state NOT IN ('prepared', 'rejected') ORDER BY rowid ASC",
    ).all();

    type CbSummary = {
      isCb: boolean;
      state: string;
      archived: boolean;
      terminalStatus?: string | undefined;
      expiresAtEpoch?: number | undefined;
      idleSinceEpoch?: number | undefined;
    };
    const byAgent = new Map<string, CbSummary>();
    for (const row of cbRows) {
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(row.data) as Record<string, unknown>;
      } catch {
        continue;
      }
      const agentId = typeof parsed.agentId === "string" ? parsed.agentId : "";
      if (!agentId) continue;
      const vm = parsed.vm && typeof parsed.vm === "object" && !Array.isArray(parsed.vm)
        ? (parsed.vm as Record<string, unknown>)
        : undefined;
      const vmName = typeof vm?.vmName === "string" ? vm.vmName : "";
      const target = typeof parsed.target === "string" ? parsed.target : "";
      const isCb =
        vmName.toLowerCase().startsWith("cb-")
        || row.request_id.toLowerCase().startsWith("cb-")
        || target.toLowerCase().startsWith("cb-");
      const prev = byAgent.get(agentId);
      if (!isCb && !prev?.isCb) continue;

      const archived = parsed.archived === true || prev?.archived === true;
      const terminalStatus = typeof parsed.terminalStatus === "string"
        ? parsed.terminalStatus
        : prev?.terminalStatus;
      const expiresAtEpoch = typeof vm?.expiresAtEpoch === "number"
        ? vm.expiresAtEpoch
        : prev?.expiresAtEpoch;
      const idleSinceEpoch = typeof vm?.idleSinceEpoch === "number"
        ? vm.idleSinceEpoch
        : prev?.idleSinceEpoch;

      byAgent.set(agentId, {
        isCb: true,
        state: row.state,
        archived,
        ...(terminalStatus !== undefined ? { terminalStatus } : {}),
        ...(expiresAtEpoch !== undefined ? { expiresAtEpoch } : {}),
        ...(idleSinceEpoch !== undefined ? { idleSinceEpoch } : {}),
      });
    }

    for (const [agentId, summary] of byAgent.entries()) {
      if (!summary.isCb) continue;
      if (activeStandardAgents.has(agentId) || activeStorageAgents.has(agentId) || inactiveSlotAgents.has(agentId)) {
        continue;
      }
      if (summary.archived) continue;
      if (summary.terminalStatus && TERMINAL_RECEIPT_STATUSES.has(summary.terminalStatus.toUpperCase())) {
        continue;
      }
      if (summary.expiresAtEpoch !== undefined) {
        if (summary.expiresAtEpoch > nowEpoch) {
          activeStandardAgents.add(agentId);
        } else if (summary.expiresAtEpoch === 0) {
          if (summary.idleSinceEpoch !== undefined && nowEpoch - summary.idleSinceEpoch < CB_HOT_IDLE_GRACE_SECONDS) {
            activeStandardAgents.add(agentId);
          }
        } else if (nowEpoch - summary.expiresAtEpoch < CB_HOT_IDLE_GRACE_SECONDS) {
          activeStandardAgents.add(agentId);
        }
      } else {
        activeStandardAgents.add(agentId);
      }
    }
  }

  const activeStandard = activeStandardAgents.size + standardPendingReservations;
  const activeStorage = activeStorageAgents.size + storagePendingReservations;
  return {
    activeStandard,
    activeStorage,
    activeTotal: activeStandard + activeStorage,
    activeStandardAgentIds: [...activeStandardAgents].sort(),
    activeStorageAgentIds: [...activeStorageAgents].sort(),
  };
}

export function evaluateHostQuotaAdmission(
  db: Database,
  nowMs: number,
  options: {
    readonly quotaLane: HostQuotaLane;
    readonly maxActiveVms: number;
    readonly needed?: number | undefined;
    readonly envVars?: Readonly<Record<string, string | undefined>> | undefined;
  },
): HostQuotaAdmissionDecision {
  const needed = Math.max(1, options.needed ?? 1);
  const quotaEnv = readHostQuotaEnv(options.envVars ?? process.env);
  const counts = countActiveHostQuotaVms(db, nowMs);

  if (!quotaEnv.enabled) {
    const laneCap = options.quotaLane === "storage"
      ? Math.min(HOST_QUOTA_DEFAULT_STORAGE_CAP, options.maxActiveVms)
      : options.maxActiveVms;
    const laneCount = options.quotaLane === "storage" ? counts.activeStorage : counts.activeStandard;
    const admitted =
      laneCount + needed <= laneCap
      && counts.activeTotal + needed <= options.maxActiveVms;
    return {
      admitted,
      mode: "standalone",
      quotaLane: options.quotaLane,
      counts,
      effectiveLaneCap: laneCap,
      effectiveTotalCap: options.maxActiveVms,
      otherReservedSlots: 0,
      leaseId: "",
    };
  }

  const parsed = parseHostQuotaLeases(quotaEnv, nowMs);

  if (quotaEnv.leaseId.length > 0) {
    const myLease = parsed.myLease!;
    const effectiveLaneCap = options.quotaLane === "storage"
      ? myLease.storageCap
      : Math.min(options.maxActiveVms, myLease.standardCap);
    const effectiveTotalCap = myLease.slots;
    const laneCount = options.quotaLane === "storage" ? counts.activeStorage : counts.activeStandard;
    const admitted =
      laneCount + needed <= effectiveLaneCap
      && counts.activeTotal + needed <= effectiveTotalCap;
    return {
      admitted,
      mode: "host-isolated",
      quotaLane: options.quotaLane,
      counts,
      effectiveLaneCap,
      effectiveTotalCap,
      otherReservedSlots: parsed.otherReservedSlots,
      leaseId: quotaEnv.leaseId,
    };
  }

  const bOther = parsed.otherReservedSlots;
  const effectiveTotalCap = Math.max(0, HOST_QUOTA_DEFAULT_TOTAL_CAP - bOther);
  const effectiveLaneCap = options.quotaLane === "storage"
    ? HOST_QUOTA_DEFAULT_STORAGE_CAP
    : Math.min(options.maxActiveVms, Math.max(0, HOST_QUOTA_DEFAULT_STANDARD_CAP - bOther));
  const laneCount = options.quotaLane === "storage" ? counts.activeStorage : counts.activeStandard;
  const admitted =
    laneCount + needed <= effectiveLaneCap
    && counts.activeTotal + needed <= effectiveTotalCap;
  return {
    admitted,
    mode: "host-production",
    quotaLane: options.quotaLane,
    counts,
    effectiveLaneCap,
    effectiveTotalCap,
    otherReservedSlots: bOther,
    leaseId: "",
  };
}
