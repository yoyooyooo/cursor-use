import type { Database } from "bun:sqlite";
import { createHash, randomBytes } from "node:crypto";
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { Cause, Clock, Effect, Exit, Layer, Option, Schema, SynchronizedRef } from "effect";
import { currentIsoTimestamp, formatIsoTimestamp } from "../../kernel/clock.ts";
import { sanitizePoolPurposeText } from "../../platform/caller-context.ts";
import { tryLoadUserConfigSync } from "../../platform/config.ts";
import type { ArtifactDownloader } from "../../platform/artifact-downloader.ts";
import type { CursorApi } from "../../platform/cursor-api.ts";
import { readCursorUseEnvSync } from "../../platform/env-config.ts";
import { resolveEnvironmentCapabilities } from "../env/environments.ts";
import { assertInput, Fault, redact, type SecretInput, unwrapSecret } from "../../kernel/errors.ts";
import * as operations from "../agents/operations.ts";
import { defaultStateDir, QuotaStore } from "../../platform/quota.ts";
import { ReceiptStore } from "../../platform/receipts.ts";
import { resolveStateDbTarget, StateDb, type StateDbService } from "../../platform/sqlite.ts";
import {
  isWindowsEnvName,
  listVms,
  revokePinCallerKeys,
  shellQuote,
  upsertDelegatedMasterPin,
  VM_HOT_IDLE_WINDOW_SECONDS,
  VM_MAX_RUN_HARD_TIMEOUT_SECONDS,
  vmDownCore,
  VmTransport,
  vmUp,
  type DiscoveredVm,
} from "../vm/service.ts";
import {
  assertDelegatedLinuxMaster,
  buildPoolDelegationInjectScript,
  callDelegatedPoolRpc,
  handlePoolRpcRequest,
  isDelegationProxyEnvActive,
  readActiveDelegationCredentials,
  resolvePoolDelegationStore,
  servePoolReverseBridge,
  servePoolStdio,
  startReversePoolBridge,
  stopReversePoolBridge,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
  type PoolDelegationRpcTransport,
  type PoolRpcResponse,
  type PoolServeDeps,
} from "../bridge/delegation.ts";
import { emitLifecycleEventBestEffort, makeTraceStore } from "../../platform/trace.ts";

import {
  DEFAULT_POOL_KEEP_WARM_SECONDS,
  DEFAULT_POOL_LEASE_TTL_SECONDS,
  DEFAULT_POOL_MAX_ACTIVE_VMS,
  MAX_POOL_ACTIVE_VMS,
  POOL_PRIORITIES,
  POOL_SLOT_STATES,
  PoolSlotDescriptorSchema,
  PoolStore,
  type ClaimedWarmSlotItem,
  type PoolHibernateSemantics,
  type PoolLeaseRecord,
  type PoolLifecycleEvent,
  type PoolPlatform,
  type PoolPriority,
  type PoolSlotDescriptor,
  type PoolSlotRecord,
  type PoolSlotState,
} from "./ports.ts";
export * from "./ports.ts";

export function inferPlatformFromEnvOrUser(
  envName: string,
  sshUser?: string,
  authoritativePlatform?: "linux" | "macos" | "windows",
  unameS?: string,
): {
  readonly platform: PoolPlatform;
  readonly hibernateSemantics: PoolHibernateSemantics;
  readonly sshUser: string;
  readonly ephemeralRoot: string;
  readonly reposRoot: string;
} {
  const trimmedEnv = envName.trim();
  const cfg = tryLoadUserConfigSync();
  const caps = trimmedEnv ? resolveEnvironmentCapabilities(trimmedEnv, cfg) : { platform: "unknown" as const, inboundSsh: true };
  const effAuth = authoritativePlatform ?? (caps.platform !== "unknown" ? caps.platform : undefined);
  const lowerEnv = trimmedEnv.toLowerCase();
  const uname = (unameS ?? "").trim();
  const isMac = effAuth === "macos"
    || (effAuth === undefined && /^Darwin$/i.test(uname))
    || (effAuth === undefined && uname === "" && (lowerEnv.includes("macos") || lowerEnv.includes("darwin") || (sshUser ?? caps.sshUser) === "lume"));
  if (isMac) {
    const uid = typeof process.getuid === "function" ? String(process.getuid()) : "self";
    const resolvedUser = sshUser ?? caps.sshUser ?? "lume";
    return {
      platform: "macos",
      hibernateSemantics: "disk_only",
      sshUser: resolvedUser,
      ephemeralRoot: caps.ephemeralRoot ?? `/private/tmp/cursor-use-${uid}`,
      reposRoot: `/Users/${resolvedUser}/agent/repos`,
    };
  }
  return {
    platform: "linux",
    hibernateSemantics: "ram_and_disk",
    sshUser: sshUser ?? caps.sshUser ?? "ubuntu",
    ephemeralRoot: caps.ephemeralRoot ?? "/dev/shm/cursor-slot",
    reposRoot: "/workspace",
  };
}

export function normalizeSlotEphemeralRoot(platform: PoolPlatform, ephemeralRoot: string): string {
  if (platform === "linux" && ephemeralRoot === "/dev/shm") {
    return "/dev/shm/cursor-slot";
  }
  return ephemeralRoot;
}

export function buildDeterministicPoolVmName(envName: string, requestId: string): string {
  const cleanEnv = envName
    .replace(/[^a-z0-9-]+/gi, "-")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "")
    .toLowerCase()
    .slice(0, 48) || "env";
  const suffix = createHash("sha256").update(requestId).digest("hex").slice(0, 8);
  return `pool-${cleanEnv}-${suffix}`;
}

export function isPoolManagedVmName(vmName: string | null | undefined): boolean {
  const trimmed = typeof vmName === "string" ? vmName.trim() : "";
  return trimmed.length === 0 || trimmed.toLowerCase().startsWith("pool-");
}

export function deriveRemoteOrdinalRequestIds(prefix: string, remoteCount: number, hasSlot0: boolean): ReadonlyArray<string> {
  if (remoteCount <= 0) return [];
  if (remoteCount === 1 && !hasSlot0) return [prefix];
  return Array.from({ length: remoteCount }, (_, idx) => `${prefix}-${idx + 1}`);
}

export function parsePoolDurationSeconds(raw: string | number | undefined, fallbackSeconds: number, flagName: string): number {
  if (raw === undefined) return fallbackSeconds;
  if (typeof raw === "number") {
    assertInput(Number.isInteger(raw) && raw >= 0 && raw <= 86_400, `${flagName} must be 0..86400 seconds.`);
    return raw;
  }
  const trimmed = raw.trim().toLowerCase();
  if (trimmed === "0") return 0;
  const match = trimmed.match(/^(\d+)(s|m|h)?$/);
  assertInput(match !== null, `Invalid duration "${raw}" for ${flagName}. Expected e.g. "15m", "900s", or "0".`);
  const val = Number.parseInt(match![1]!, 10);
  const unit = match![2] ?? "s";
  const mult = unit === "h" ? 3600 : unit === "m" ? 60 : 1;
  const seconds = val * mult;
  assertInput(Number.isInteger(seconds) && seconds >= 0 && seconds <= 86_400, `${flagName} must resolve to 0..86400 seconds.`);
  return seconds;
}

/**
 * Hard Zero-Key security invariant: ensures exported slot descriptors NEVER carry
 * CURSOR_API_KEY or token-shaped credentials onto zero-key data-plane hosts.
 */
export function assertZeroKeyDescriptor(
  descriptor: PoolSlotDescriptor,
  secretKey: SecretInput = Option.getOrUndefined(readCursorUseEnvSync().apiKey),
): PoolSlotDescriptor {
  const validated = Schema.decodeUnknownSync(PoolSlotDescriptorSchema, { onExcessProperty: "error" })(descriptor);
  const trimmedSecret = unwrapSecret(secretKey)?.trim();
  if (trimmedSecret && trimmedSecret.length > 0) {
    for (const val of Object.values(validated)) {
      if (typeof val === "string" && val.includes(trimmedSecret)) {
        throw new Fault({
          code: "DESCRIPTOR_SECRET_LEAK",
          message: "Blocked pool slot descriptor emission due to detected secret or API key pattern.",
        });
      }
    }
  }
  const serialized = JSON.stringify(validated);
  if (
    /CURSOR_API_KEY/i.test(serialized)
    || /\b(?:crsr|key)_[A-Za-z0-9_-]{12,}\b/.test(serialized)
    || /\bsk-[A-Za-z0-9_-]{16,}\b/.test(serialized)
    || (trimmedSecret && trimmedSecret.length > 0 && serialized.includes(trimmedSecret))
  ) {
    throw new Fault({
      code: "DESCRIPTOR_SECRET_LEAK",
      message: "Blocked pool slot descriptor emission due to detected secret or API key pattern.",
    });
  }
  return validated;
}

export const POOL_HOLD_SAFETY_MARGIN_MS = 15_000;
export const POOL_EPOCH_SAFETY_BUFFER_MS = 10 * 60 * 1000;
export const STALE_WARM_IDLE_COOLING_MS = 30 * 60 * 1000;
export const STALE_FROZEN_ARCHIVE_MS = 24 * 60 * 60 * 1000;
export const ARCHIVED_SLOT_RETENTION_MS = 72 * 60 * 60 * 1000;
export const POOL_AFFINITY_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/;

export function normalizePoolAffinityKey(raw?: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  assertInput(
    POOL_AFFINITY_KEY_RE.test(trimmed),
    "--affinity must be 1..128 characters matching [A-Za-z0-9._/-] and starting with an alphanumeric character.",
  );
  return trimmed;
}

export function normalizePoolPurpose(raw?: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  assertInput(trimmed.length <= 160 && !/[\x00-\x1f\x7f]/.test(trimmed), "--purpose must be 1..160 printable characters.");
  return sanitizePoolPurposeText(trimmed);
}

export function derivePoolWorkDirSlug(affinityKey?: string | undefined): string {
  if (!affinityKey) return "default";
  const slug = affinityKey
    .trim()
    .replace(/\/+/g, "__")
    .replace(/[^A-Za-z0-9._-]+/g, "-")
    .replace(/^[.-]+|[.-]+$/g, "")
    .slice(0, 96);
  return slug.length > 0 ? slug : "default";
}

export function resolvePoolRemoteWorkDir(
  platform: PoolPlatform,
  sshUser: string,
  affinityKey?: string | undefined,
): string {
  const slug = derivePoolWorkDirSlug(affinityKey);
  if (sshUser === "root") return `/root/work/${slug}`;
  return platform === "macos" ? `/Users/${sshUser}/work/${slug}` : `/home/${sshUser}/work/${slug}`;
}

export function scoreWarmSlotCandidate(
  slot: PoolSlotRecord,
  nowMs: number,
  affinityKey?: string,
  requiredTtlSeconds: number = DEFAULT_POOL_LEASE_TTL_SECONDS,
): number {
  const hasAffinity = Boolean(affinityKey && slot.lastAffinityKey === affinityKey);
  if (slot.state === "FROZEN") return hasAffinity ? -5 : -10;
  if (slot.state !== "HOT_IDLE" && slot.state !== "IDLE_WARM") return Number.NEGATIVE_INFINITY;
  if (slot.epochStartedAtMs !== undefined && slot.epochStartedAtMs > 0) {
    const epochAgeMs = Math.max(0, nowMs - slot.epochStartedAtMs);
    const remainingEpochMs = VM_MAX_RUN_HARD_TIMEOUT_SECONDS * 1000 - epochAgeMs;
    if (remainingEpochMs < requiredTtlSeconds * 1000 + POOL_EPOCH_SAFETY_BUFFER_MS) {
      return Number.NEGATIVE_INFINITY;
    }
  }
  const hasActiveTrackedHold =
    slot.vmLeaseExpiresAtMs !== undefined && slot.vmLeaseExpiresAtMs > nowMs + POOL_HOLD_SAFETY_MARGIN_MS;
  const hasExpiredTrackedHold = slot.vmLeaseExpiresAtMs !== undefined && !hasActiveTrackedHold;
  let score = 0;
  if (slot.state === "IDLE_WARM" && hasActiveTrackedHold) {
    score += 120;
  } else if (slot.freezeStage === "HOT_IDLE") {
    score += 100;
  }
  if (hasExpiredTrackedHold) {
    score -= 90;
  }
  if (slot.hibernateSemantics === "ram_and_disk" && slot.host) score += 60;
  if (slot.syncDriver === "rsync") score += 40;
  if (slot.lastProbedAtMs && nowMs - slot.lastProbedAtMs <= 120_000) score += 30;
  if (slot.vmLeaseExpiresAtMs && slot.vmLeaseExpiresAtMs > nowMs) {
    const remSec = Math.min(VM_HOT_IDLE_WINDOW_SECONDS, Math.floor((slot.vmLeaseExpiresAtMs - nowMs) / 1000));
    score += Math.round((remSec / VM_HOT_IDLE_WINDOW_SECONDS) * 25);
  }
  if (hasAffinity) {
    score += 45;
  }
  if (slot.freezeStage === "FREEZE_IMMINENT") score -= 50;
  return score;
}

type SlotRow = {
  slot_id: string;
  agent_id: string;
  vm_name: string | null;
  env_name: string;
  platform: PoolPlatform;
  hibernate_semantics: PoolHibernateSemantics;
  state: PoolSlotState;
  host: string | null;
  dns_name: string | null;
  ssh_user: "ubuntu" | "lume";
  ephemeral_root: string;
  repos_root: string;
  sync_driver: "rsync" | "scp" | "artifacts";
  freeze_stage: string | null;
  vm_lease_expires_at_ms: number | null;
  idle_since_ms: number | null;
  last_probed_at_ms: number | null;
  last_error: string | null;
  last_affinity_key?: string | null;
  enrolled?: number | null;
  epoch_started_at_ms?: number | null;
  updated_at: string;
};

type LeaseRow = {
  lease_id: string;
  slot_id: string;
  agent_id: string;
  request_id: string;
  owner_id: string;
  affinity_key?: string | null;
  purpose?: string | null;
  priority: PoolPriority;
  preempted: number;
  keep_warm_seconds: number;
  acquired_at_ms: number;
  expires_at_ms: number;
  released_at_ms: number | null;
  release_reason: string | null;
  descriptor_json: string | null;
};

type ReservationRow = {
  request_id: string;
  owner_id: string;
  env_name: string;
  vm_name: string;
  created_at_ms: number;
  expires_at_ms: number;
  uncertain: number;
};

function ensurePoolSchema(db: Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS pool_slots (
      slot_id TEXT PRIMARY KEY,
      agent_id TEXT NOT NULL UNIQUE,
      vm_name TEXT,
      env_name TEXT NOT NULL,
      platform TEXT NOT NULL CHECK (platform IN ('linux','macos')),
      hibernate_semantics TEXT NOT NULL CHECK (hibernate_semantics IN ('ram_and_disk','disk_only')),
      state TEXT NOT NULL CHECK (state IN ('HOT_IDLE','IDLE_WARM','LEASED','FROZEN','ARCHIVED','DEAD')),
      host TEXT,
      dns_name TEXT,
      ssh_user TEXT NOT NULL CHECK (ssh_user IN ('ubuntu','lume')),
      ephemeral_root TEXT NOT NULL,
      repos_root TEXT NOT NULL,
      sync_driver TEXT NOT NULL CHECK (sync_driver IN ('rsync','scp','artifacts')),
      freeze_stage TEXT,
      vm_lease_expires_at_ms INTEGER,
      idle_since_ms INTEGER,
      last_probed_at_ms INTEGER,
      last_error TEXT,
      last_affinity_key TEXT,
      enrolled INTEGER NOT NULL DEFAULT 0,
      epoch_started_at_ms INTEGER,
      updated_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_pool_slots_pickup
      ON pool_slots(state, env_name, platform, vm_lease_expires_at_ms);

    CREATE TABLE IF NOT EXISTS pool_leases (
      lease_id TEXT PRIMARY KEY,
      slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id),
      agent_id TEXT NOT NULL,
      request_id TEXT NOT NULL UNIQUE,
      owner_id TEXT NOT NULL,
      affinity_key TEXT,
      purpose TEXT,
      priority TEXT NOT NULL DEFAULT 'normal',
      preempted INTEGER NOT NULL DEFAULT 0,
      keep_warm_seconds INTEGER NOT NULL DEFAULT 900,
      acquired_at_ms INTEGER NOT NULL,
      expires_at_ms INTEGER NOT NULL,
      released_at_ms INTEGER,
      release_reason TEXT,
      descriptor_json TEXT
    );
    CREATE UNIQUE INDEX IF NOT EXISTS idx_pool_leases_active_slot
      ON pool_leases(slot_id) WHERE released_at_ms IS NULL;
    CREATE INDEX IF NOT EXISTS idx_pool_leases_expiry
      ON pool_leases(expires_at_ms) WHERE released_at_ms IS NULL;

    CREATE TABLE IF NOT EXISTS pool_reservations (
      request_id TEXT PRIMARY KEY,
      owner_id TEXT NOT NULL,
      env_name TEXT NOT NULL,
      vm_name TEXT NOT NULL,
      created_at_ms INTEGER NOT NULL,
      expires_at_ms INTEGER NOT NULL,
      uncertain INTEGER NOT NULL DEFAULT 0
    );
  `);
  const slotCols = db.query<{ name: string }, []>("PRAGMA table_info(pool_slots)").all();
  if (!slotCols.some((c) => c.name === "last_affinity_key")) {
    db.exec("ALTER TABLE pool_slots ADD COLUMN last_affinity_key TEXT;");
  }
  if (!slotCols.some((c) => c.name === "enrolled")) {
    db.exec("ALTER TABLE pool_slots ADD COLUMN enrolled INTEGER NOT NULL DEFAULT 0;");
  }
  if (!slotCols.some((c) => c.name === "epoch_started_at_ms")) {
    db.exec("ALTER TABLE pool_slots ADD COLUMN epoch_started_at_ms INTEGER;");
  }
  const leaseCols = db.query<{ name: string }, []>("PRAGMA table_info(pool_leases)").all();
  if (!leaseCols.some((c) => c.name === "affinity_key")) {
    db.exec("ALTER TABLE pool_leases ADD COLUMN affinity_key TEXT;");
  }
  if (!leaseCols.some((c) => c.name === "purpose")) {
    db.exec("ALTER TABLE pool_leases ADD COLUMN purpose TEXT;");
  }
}

export function makePoolStore(target: string | StateDbService = defaultStateDir()): typeof PoolStore.Service {
  const stateDb = resolveStateDbTarget(target);
  const traceStore = makeTraceStore(stateDb);
  const using = <A>(body: (db: Database) => A): Effect.Effect<A, Fault> =>
    stateDb.using("Unable to read or update cursor-use warm-pool ledger.", "pool_v1", ensurePoolSchema, body);

  const rowToSlot = (r: SlotRow): PoolSlotRecord => ({
    slotId: r.slot_id,
    agentId: r.agent_id,
    ...(r.vm_name ? { vmName: r.vm_name } : {}),
    envName: r.env_name,
    platform: r.platform,
    hibernateSemantics: r.hibernate_semantics,
    state: r.state,
    ...(r.host ? { host: r.host } : {}),
    ...(r.dns_name ? { dnsName: r.dns_name } : {}),
    sshUser: r.ssh_user,
    ephemeralRoot: r.ephemeral_root,
    reposRoot: r.repos_root,
    syncDriver: r.sync_driver,
    ...(r.freeze_stage ? { freezeStage: r.freeze_stage } : {}),
    ...(r.vm_lease_expires_at_ms !== null ? { vmLeaseExpiresAtMs: r.vm_lease_expires_at_ms } : {}),
    ...(r.idle_since_ms !== null ? { idleSinceMs: r.idle_since_ms } : {}),
    ...(r.last_probed_at_ms !== null ? { lastProbedAtMs: r.last_probed_at_ms } : {}),
    ...(r.last_error ? { lastError: r.last_error } : {}),
    ...(r.last_affinity_key ? { lastAffinityKey: r.last_affinity_key } : {}),
    ...(r.enrolled === 1 ? { enrolled: true } : {}),
    ...(r.epoch_started_at_ms !== null && r.epoch_started_at_ms !== undefined
      ? { epochStartedAtMs: r.epoch_started_at_ms }
      : {}),
    updatedAt: r.updated_at,
  });

  const rowToLease = (r: LeaseRow): PoolLeaseRecord => ({
    leaseId: r.lease_id,
    slotId: r.slot_id,
    agentId: r.agent_id,
    requestId: r.request_id,
    ownerId: r.owner_id,
    ...(r.affinity_key ? { affinity: r.affinity_key } : {}),
    ...(r.purpose ? { purpose: r.purpose } : {}),
    priority: r.priority,
    preempted: r.preempted === 1,
    keepWarmSeconds: r.keep_warm_seconds,
    acquiredAtMs: r.acquired_at_ms,
    expiresAtMs: r.expires_at_ms,
    ...(r.released_at_ms !== null ? { releasedAtMs: r.released_at_ms } : {}),
    ...(r.release_reason ? { releaseReason: r.release_reason } : {}),
    ...(r.descriptor_json ? { descriptor: Schema.decodeUnknownSync(PoolSlotDescriptorSchema)(JSON.parse(r.descriptor_json)) } : {}),
  });

  const reapInline = (db: Database, nowMs: number): number => {
    db.query("DELETE FROM pool_reservations WHERE expires_at_ms <= ?").run(nowMs);
    const expired = db.query<LeaseRow, [number]>(
      "SELECT * FROM pool_leases WHERE released_at_ms IS NULL AND expires_at_ms <= ?",
    ).all(nowMs);
    const nowIso = formatIsoTimestamp(nowMs);
    for (const l of expired) {
      const upd = db.query(
        "UPDATE pool_leases SET released_at_ms = ?, release_reason = 'ttl-expired' WHERE lease_id = ? AND released_at_ms IS NULL",
      ).run(nowMs, l.lease_id);
      if (upd.changes === 1) {
        const otherActive = db.query<{ c: number }, [string]>(
          "SELECT COUNT(*) AS c FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NULL",
        ).get(l.slot_id)?.c ?? 0;
        if (otherActive === 0) {
          db.query(
            "UPDATE pool_slots SET state = CASE WHEN state IN ('ARCHIVED','DEAD') THEN state ELSE 'HOT_IDLE' END, idle_since_ms = ?, updated_at = ? WHERE slot_id = ?",
          ).run(nowMs, nowIso, l.slot_id);
        }
      }
    }

    const staleArchiveCutoffMs = nowMs - STALE_FROZEN_ARCHIVE_MS;
    db.query(`
      UPDATE pool_slots
      SET state = 'ARCHIVED',
          updated_at = ?
      WHERE state IN ('HOT_IDLE', 'IDLE_WARM', 'FROZEN')
        AND NOT EXISTS (
          SELECT 1 FROM pool_leases l
          WHERE l.slot_id = pool_slots.slot_id AND l.released_at_ms IS NULL
        )
        AND (
          (idle_since_ms IS NOT NULL AND idle_since_ms <= ?)
          OR (vm_lease_expires_at_ms IS NOT NULL AND vm_lease_expires_at_ms <= ?)
        )
        AND (vm_lease_expires_at_ms IS NULL OR vm_lease_expires_at_ms <= ?)
        AND (last_probed_at_ms IS NULL OR last_probed_at_ms <= ?)
    `).run(nowIso, staleArchiveCutoffMs, staleArchiveCutoffMs, staleArchiveCutoffMs, staleArchiveCutoffMs);

    const staleWarmCutoffMs = nowMs - STALE_WARM_IDLE_COOLING_MS;
    db.query(`
      UPDATE pool_slots
      SET state = 'FROZEN',
          freeze_stage = CASE WHEN freeze_stage = 'LOCKED' THEN 'LOCKED' ELSE 'FROZEN' END,
          updated_at = ?
      WHERE state IN ('HOT_IDLE', 'IDLE_WARM')
        AND NOT EXISTS (
          SELECT 1 FROM pool_leases l
          WHERE l.slot_id = pool_slots.slot_id AND l.released_at_ms IS NULL
        )
        AND (
          (idle_since_ms IS NOT NULL AND idle_since_ms <= ?)
          OR (vm_lease_expires_at_ms IS NOT NULL AND vm_lease_expires_at_ms <= ?)
        )
        AND (vm_lease_expires_at_ms IS NULL OR vm_lease_expires_at_ms <= ?)
        AND (last_probed_at_ms IS NULL OR last_probed_at_ms <= ?)
    `).run(nowIso, staleWarmCutoffMs, staleWarmCutoffMs, nowMs, staleWarmCutoffMs);

    // Evict passively-discovered bespoke user-named interactive VMs (`vm up --name <custom>`) that were never pool-registered
    db.query(`
      UPDATE pool_slots
      SET state = 'ARCHIVED',
          last_error = COALESCE(last_error, 'non-pool-named-vm-excluded'),
          updated_at = ?
      WHERE vm_name IS NOT NULL
        AND TRIM(vm_name) != ''
        AND LOWER(TRIM(vm_name)) NOT LIKE 'pool-%'
        AND COALESCE(enrolled, 0) = 0
        AND state NOT IN ('LEASED', 'ARCHIVED', 'DEAD')
        AND NOT EXISTS (
          SELECT 1 FROM pool_leases l
          WHERE l.slot_id = pool_slots.slot_id
        )
    `).run(nowIso);

    const archivedCutoffIso = formatIsoTimestamp(nowMs - ARCHIVED_SLOT_RETENTION_MS);
    const staleArchived = db.query<{ slot_id: string }, [string]>(`
      SELECT slot_id FROM pool_slots
      WHERE state IN ('ARCHIVED', 'DEAD')
        AND updated_at <= ?
        AND NOT EXISTS (
          SELECT 1 FROM pool_leases l
          WHERE l.slot_id = pool_slots.slot_id AND l.released_at_ms IS NULL
        )
    `).all(archivedCutoffIso);
    for (const row of staleArchived) {
      db.query("DELETE FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NOT NULL").run(row.slot_id);
      db.query("DELETE FROM pool_slots WHERE slot_id = ? AND state IN ('ARCHIVED', 'DEAD')").run(row.slot_id);
    }

    return expired.length;
  };

  const countActiveCapacity = (db: Database, nowMs: number): number => {
    const leaseCount = db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM pool_leases WHERE released_at_ms IS NULL").get()?.c ?? 0;
    const resCount = db.query<{ c: number }, [number]>(
      "SELECT COUNT(*) AS c FROM pool_reservations WHERE expires_at_ms > ?",
    ).get(nowMs)?.c ?? 0;
    return leaseCount + resCount;
  };

  const writeSlotRow = (db: Database, slot: PoolSlotRecord, options?: { readonly passiveDiscovery?: boolean }) => {
    const existing = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE agent_id = ?").get(slot.agentId);
    let effectiveState = slot.state;
    if (options?.passiveDiscovery && existing) {
      const hasActiveLease = (db.query<{ c: number }, [string]>(
        "SELECT COUNT(*) AS c FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NULL",
      ).get(existing.slot_id)?.c ?? 0) > 0;
      if (hasActiveLease || existing.state === "LEASED" || existing.state === "ARCHIVED" || existing.state === "DEAD") {
        if (existing.state === "ARCHIVED" || existing.state === "DEAD") {
          return rowToSlot(existing);
        }
        effectiveState = existing.state;
      }
    }
    const safeErr = slot.lastError !== undefined ? redact(slot.lastError) : null;
    const normalizedEphem = normalizeSlotEphemeralRoot(slot.platform, slot.ephemeralRoot);
    const enrolledBit = slot.enrolled === true ? 1 : (existing?.enrolled === 1 ? 1 : 0);
    db.query(`
      INSERT INTO pool_slots (
        slot_id, agent_id, vm_name, env_name, platform, hibernate_semantics, state,
        host, dns_name, ssh_user, ephemeral_root, repos_root, sync_driver, freeze_stage,
        vm_lease_expires_at_ms, idle_since_ms, last_probed_at_ms, last_error, last_affinity_key,
        enrolled, epoch_started_at_ms, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(agent_id) DO UPDATE SET
        vm_name = COALESCE(excluded.vm_name, pool_slots.vm_name),
        env_name = excluded.env_name,
        platform = excluded.platform,
        hibernate_semantics = excluded.hibernate_semantics,
        state = excluded.state,
        host = COALESCE(excluded.host, pool_slots.host),
        dns_name = COALESCE(excluded.dns_name, pool_slots.dns_name),
        ssh_user = excluded.ssh_user,
        ephemeral_root = excluded.ephemeral_root,
        repos_root = excluded.repos_root,
        sync_driver = excluded.sync_driver,
        freeze_stage = COALESCE(excluded.freeze_stage, pool_slots.freeze_stage),
        vm_lease_expires_at_ms = COALESCE(excluded.vm_lease_expires_at_ms, pool_slots.vm_lease_expires_at_ms),
        idle_since_ms = COALESCE(excluded.idle_since_ms, pool_slots.idle_since_ms),
        last_probed_at_ms = COALESCE(excluded.last_probed_at_ms, pool_slots.last_probed_at_ms),
        last_error = excluded.last_error,
        last_affinity_key = COALESCE(excluded.last_affinity_key, pool_slots.last_affinity_key),
        enrolled = MAX(pool_slots.enrolled, excluded.enrolled),
        epoch_started_at_ms = COALESCE(excluded.epoch_started_at_ms, pool_slots.epoch_started_at_ms),
        updated_at = excluded.updated_at
    `).run(
      existing?.slot_id ?? slot.slotId,
      slot.agentId,
      slot.vmName ?? null,
      slot.envName,
      slot.platform,
      slot.hibernateSemantics,
      effectiveState,
      slot.host ?? null,
      slot.dnsName ?? null,
      slot.sshUser,
      normalizedEphem,
      slot.reposRoot,
      slot.syncDriver,
      slot.freezeStage ?? null,
      slot.vmLeaseExpiresAtMs ?? null,
      slot.idleSinceMs ?? null,
      slot.lastProbedAtMs ?? null,
      safeErr,
      slot.lastAffinityKey ?? null,
      enrolledBit,
      slot.epochStartedAtMs ?? null,
      slot.updatedAt,
    );
    const saved = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE agent_id = ?").get(slot.agentId)!;
    return rowToSlot(saved);
  };
  const withNow = <A>(
    explicitNowMs: number | undefined,
    body: (db: Database, nowMs: number) => A,
  ): Effect.Effect<A, Fault> =>
    stateDb.usingAt(
      "Unable to read or update cursor-use warm-pool ledger.",
      "pool_v1",
      ensurePoolSchema,
      explicitNowMs,
      body,
    );

  return {
    stateDir: stateDb.stateDir,
    upsertSlot: (slot) => using((db) => db.transaction(() => writeSlotRow(db, slot)).immediate()),

    discoverSlot: ({ slot, externallyLeased }) => using((db) => db.transaction(() => {
      const existing = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE agent_id = ?").get(slot.agentId);
      if (!isPoolManagedVmName(slot.vmName ?? existing?.vm_name) && existing?.enrolled !== 1) {
        // Never draft bespoke user-named interactive VMs (`vm up --name <custom>`) into the shared warm pool
        return null;
      }
      if (!existing && externallyLeased) {
        // Never enroll an unleased/external VM with a live /tmp/cursor-use-lease.expires hold as claimable IDLE_WARM
        return null;
      }
      const discoveryState: PoolSlotState = externallyLeased
        ? (existing && (existing.state === "IDLE_WARM" || existing.state === "HOT_IDLE") ? "IDLE_WARM" : (existing?.state ?? "FROZEN"))
        : slot.state;
      return writeSlotRow(db, { ...slot, state: discoveryState }, { passiveDiscovery: true });
    }).immediate()),

    listSlots: (filter = {}) => withNow(filter.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);
      const clauses: string[] = [];
      const params: Array<string> = [];
      if (filter.envName) {
        clauses.push("env_name = ?");
        params.push(filter.envName);
      }
      if (filter.state) {
        clauses.push("state = ?");
        params.push(filter.state);
      }
      const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
      return db.query<SlotRow, string[]>(`SELECT * FROM pool_slots ${where} ORDER BY slot_id ASC`).all(...params).map(rowToSlot);
    }).immediate()),

    listActiveLeases: (ownerId, nowMs) => withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => {
      reapInline(db, resolvedNowMs);
      const rows = ownerId
        ? db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE released_at_ms IS NULL AND owner_id = ? ORDER BY acquired_at_ms ASC").all(ownerId)
        : db.query<LeaseRow, []>("SELECT * FROM pool_leases WHERE released_at_ms IS NULL ORDER BY acquired_at_ms ASC").all();
      return rows.map(rowToLease);
    }).immediate()),

    findLeaseById: (leaseId) => using((db) => {
      const row = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(leaseId);
      return row ? rowToLease(row) : undefined;
    }),

    claimWarmSlots: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);

      const explicitIds = input.requestIds ?? (() => {
        const count = input.count ?? 1;
        const prefix = input.requestIdPrefix ?? `pool_${nowMs.toString(36)}`;
        return deriveRemoteOrdinalRequestIds(prefix, count, false);
      })();

      const claimed: Array<ClaimedWarmSlotItem> = [];
      const unfilled: string[] = [];

      // 1. Check idempotency replay for each explicit remote request ID and bind to (ownerId, envName)
      for (const reqId of explicitIds) {
        const existingLease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE request_id = ?").get(reqId);
        if (existingLease) {
          if (existingLease.released_at_ms !== null || existingLease.expires_at_ms <= nowMs) {
            throw new Fault({
              code: "POOL_LEASE_CONFLICT",
              message: `Pool request ID "${reqId}" was already released or expired; supply a fresh --request-id.`,
            });
          }
          const slotRow = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(existingLease.slot_id);
          if (!slotRow || existingLease.owner_id !== input.ownerId || slotRow.env_name !== input.envName) {
            throw new Fault({
              code: "POOL_LEASE_CONFLICT",
              message: `Pool request ID "${reqId}" belongs to a different owner or environment ("${existingLease.owner_id}" / "${slotRow?.env_name ?? "unknown"}").`,
            });
          }
          claimed.push({
            slot: rowToSlot(slotRow),
            lease: rowToLease(existingLease),
            replayed: true,
            previousState: "LEASED",
          });
        } else {
          unfilled.push(reqId);
        }
      }

      let activeCloudLeases = countActiveCapacity(db, nowMs);
      const needed = unfilled.length;

      // 2. Cooperative micro-lease preemption when high-priority caller approaches maxActiveVms
      const preemptedLeaseIds: string[] = [];
      if (needed > 0 && input.priority === "high" && activeCloudLeases + needed > input.maxActiveVms) {
        const deficit = activeCloudLeases + needed - input.maxActiveVms;
        const ecoLeases = db.query<LeaseRow, [number]>(
          "SELECT * FROM pool_leases WHERE released_at_ms IS NULL AND priority = 'eco' AND preempted = 0 ORDER BY acquired_at_ms ASC LIMIT ?",
        ).all(deficit);
        for (const eco of ecoLeases) {
          db.query("UPDATE pool_leases SET preempted = 1 WHERE lease_id = ?").run(eco.lease_id);
          preemptedLeaseIds.push(eco.lease_id);
        }
      }

      const remainingUnfilled = [...unfilled];
      if (needed > 0 && activeCloudLeases < input.maxActiveVms) {
        // Stage A: reachable warm slots ('HOT_IDLE','IDLE_WARM') first, then Stage B: lower-priority 'FROZEN' slots
        const candidates = db.query<SlotRow, [string]>(
          "SELECT * FROM pool_slots WHERE env_name = ? AND state IN ('HOT_IDLE','IDLE_WARM','FROZEN')",
        ).all(input.envName)
          .map(rowToSlot)
          .filter((s) => !(input.excludeAgentIds?.has(s.agentId)))
          .map((s) => ({ slot: s, score: scoreWarmSlotCandidate(s, nowMs, input.affinityKey, input.ttlSeconds) }))
          .filter((x) => Number.isFinite(x.score))
          .sort(
            (a, b) =>
              b.score - a.score
              || (b.slot.lastProbedAtMs ?? b.slot.idleSinceMs ?? 0) - (a.slot.lastProbedAtMs ?? a.slot.idleSinceMs ?? 0)
              || a.slot.slotId.localeCompare(b.slot.slotId),
          );

        for (const cand of candidates) {
          if (remainingUnfilled.length === 0 || activeCloudLeases >= input.maxActiveVms) break;
          const claimNowMs = nowMs;
          const claimNowIso = formatIsoTimestamp(claimNowMs);
          const prevState = cand.slot.state;
          const upd = db.query(
            "UPDATE pool_slots SET state = 'LEASED', last_affinity_key = COALESCE(?, last_affinity_key), updated_at = ? WHERE slot_id = ? AND state IN ('HOT_IDLE','IDLE_WARM','FROZEN')",
          ).run(input.affinityKey ?? null, claimNowIso, cand.slot.slotId);
          if (upd.changes !== 1) continue;

          const reqId = remainingUnfilled.shift()!;
          const leaseId = `lease_${claimNowMs.toString(36)}_${randomBytes(4).toString("hex")}`;
          const expiresAtMs = claimNowMs + input.ttlSeconds * 1000;
          const expiresIso = formatIsoTimestamp(expiresAtMs);
          const hostVal = cand.slot.host ?? "";
          const ephemVal = normalizeSlotEphemeralRoot(cand.slot.platform, cand.slot.ephemeralRoot);
          const effectiveAffinity = input.affinityKey ?? cand.slot.lastAffinityKey;
          const workDirVal = resolvePoolRemoteWorkDir(cand.slot.platform, cand.slot.sshUser, effectiveAffinity);
          const desc = hostVal
            ? assertZeroKeyDescriptor({
                schema: "cursor-use.pool.descriptor.v1",
                slotId: cand.slot.slotId,
                agentId: cand.slot.agentId,
                requestId: reqId,
                leaseId,
                envName: cand.slot.envName,
                platform: cand.slot.platform,
                hibernateSemantics: cand.slot.hibernateSemantics,
                sshUser: cand.slot.sshUser,
                tailscaleHost: hostVal,
                host: hostVal,
                ...(cand.slot.dnsName ? { dnsName: cand.slot.dnsName } : {}),
                ephemeralRoot: ephemVal,
                reposRoot: cand.slot.reposRoot,
                workDir: workDirVal,
                expiresAt: expiresIso,
                leaseExpiresAt: expiresIso,
                syncDriver: cand.slot.syncDriver,
                selfCompute: false,
                preempted: false,
              })
            : undefined;

          db.query(`
            INSERT INTO pool_leases (
              lease_id, slot_id, agent_id, request_id, owner_id, affinity_key, purpose, priority, preempted,
              keep_warm_seconds, acquired_at_ms, expires_at_ms, descriptor_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
          `).run(
            leaseId,
            cand.slot.slotId,
            cand.slot.agentId,
            reqId,
            input.ownerId,
            effectiveAffinity ?? null,
            input.purpose ?? null,
            input.priority,
            input.keepWarmSeconds,
            claimNowMs,
            expiresAtMs,
            desc ? JSON.stringify(desc) : null,
          );
          const updatedSlot = rowToSlot(db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(cand.slot.slotId)!);
          const leaseRow = rowToLease(db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(leaseId)!);
          claimed.push({ slot: updatedSlot, lease: leaseRow, replayed: false, previousState: prevState });
          activeCloudLeases += 1;
        }
      }

      return { claimed, unfilledRequestIds: remainingUnfilled, activeCloudLeases, preemptedLeaseIds };
    }).immediate()).pipe(
      Effect.tap((result) =>
        Effect.forEach(
          result.preemptedLeaseIds,
          (leaseId) =>
            traceStore.recordBestEffort({
              eventType: "preempt_marked",
              leaseId,
              details: { priority: "eco", byPriority: input.priority },
            }),
          { discard: true },
        ),
      ),
    ),

    reserveColdLaunch: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);

      const existingLease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE request_id = ?").get(input.requestId);
      if (existingLease) {
        if (existingLease.released_at_ms !== null || existingLease.expires_at_ms <= nowMs) {
          throw new Fault({
            code: "POOL_LEASE_CONFLICT",
            message: `Pool request ID "${input.requestId}" was already released or expired; supply a fresh --request-id.`,
          });
        }
        const slotRow = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(existingLease.slot_id);
        if (!slotRow || existingLease.owner_id !== input.ownerId || slotRow.env_name !== input.envName) {
          throw new Fault({
            code: "POOL_LEASE_CONFLICT",
            message: `Pool request ID "${input.requestId}" belongs to a different owner or environment.`,
          });
        }
        return { status: "replayed" as const, slot: rowToSlot(slotRow), lease: rowToLease(existingLease) };
      }

      const existingRes = db.query<ReservationRow, [string]>("SELECT * FROM pool_reservations WHERE request_id = ?").get(input.requestId);
      if (existingRes) {
        if (existingRes.owner_id !== input.ownerId || existingRes.env_name !== input.envName) {
          throw new Fault({
            code: "POOL_LEASE_CONFLICT",
            message: `Cold-launch reservation "${input.requestId}" belongs to a different owner or environment.`,
          });
        }
        if (existingRes.uncertain === 1) {
          throw new Fault({
            code: "POOL_RESERVATION_UNCERTAIN",
            message: `Cold-launch reservation "${input.requestId}" had an uncertain provider outcome; reconcile receipts before retrying.`,
            uncertain: true,
            details: { requestId: input.requestId, vmName: existingRes.vm_name },
          });
        }
        const expMs = nowMs + (input.reservationTtlMs ?? 600_000);
        db.query("UPDATE pool_reservations SET expires_at_ms = ? WHERE request_id = ?").run(expMs, input.requestId);
        return { status: "reserved" as const, vmName: existingRes.vm_name, activeTotal: countActiveCapacity(db, nowMs) };
      }

      const activeTotal = countActiveCapacity(db, nowMs);
      if (activeTotal >= input.maxActiveVms) {
        return { status: "exhausted" as const, activeTotal };
      }
      const vmName = buildDeterministicPoolVmName(input.envName, input.requestId);
      const expMs = nowMs + (input.reservationTtlMs ?? 600_000);
      db.query(`
        INSERT INTO pool_reservations (request_id, owner_id, env_name, vm_name, created_at_ms, expires_at_ms, uncertain)
        VALUES (?, ?, ?, ?, ?, ?, 0)
      `).run(input.requestId, input.ownerId, input.envName, vmName, nowMs, expMs);
      return { status: "reserved" as const, vmName, activeTotal: activeTotal + 1 };
    }).immediate()),

    clearColdReservation: (requestId, markUncertain = false) => using((db) => db.transaction(() => {
      if (markUncertain) {
        db.query("UPDATE pool_reservations SET uncertain = 1 WHERE request_id = ?").run(requestId);
      } else {
        db.query("DELETE FROM pool_reservations WHERE request_id = ?").run(requestId);
      }
    }).immediate()),

    registerColdSlotLease: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      db.query("DELETE FROM pool_reservations WHERE request_id = ?").run(input.requestId);
      const checkedDesc = assertZeroKeyDescriptor(input.descriptor);
      const nowIso = formatIsoTimestamp(nowMs);
      const savedSlot = writeSlotRow(db, {
        ...input.slot,
        state: "LEASED",
        ...(input.affinityKey ? { lastAffinityKey: input.affinityKey } : {}),
        updatedAt: nowIso,
      });
      db.query("UPDATE pool_slots SET state = 'LEASED', updated_at = ? WHERE slot_id = ?").run(
        nowIso,
        savedSlot.slotId,
      );
      const leaseId = `lease_${nowMs.toString(36)}_${randomBytes(4).toString("hex")}`;
      const expiresAtMs = nowMs + input.ttlSeconds * 1000;
      const expiresIso = formatIsoTimestamp(expiresAtMs);
      const finalDesc = assertZeroKeyDescriptor({
        ...checkedDesc,
        slotId: savedSlot.slotId,
        leaseId,
        workDir: checkedDesc.workDir ?? resolvePoolRemoteWorkDir(savedSlot.platform, savedSlot.sshUser, input.affinityKey),
        expiresAt: expiresIso,
        leaseExpiresAt: expiresIso,
      });
      db.query(`
        INSERT INTO pool_leases (
          lease_id, slot_id, agent_id, request_id, owner_id, affinity_key, purpose, priority, preempted,
          keep_warm_seconds, acquired_at_ms, expires_at_ms, descriptor_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
      `).run(
        leaseId,
        savedSlot.slotId,
        savedSlot.agentId,
        input.requestId,
        input.ownerId,
        input.affinityKey ?? null,
        input.purpose ?? null,
        input.priority,
        input.keepWarmSeconds,
        nowMs,
        expiresAtMs,
        JSON.stringify(finalDesc),
      );
      const slotOut = rowToSlot(db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(savedSlot.slotId)!);
      const leaseOut = rowToLease(db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(leaseId)!);
      return { slot: slotOut, lease: leaseOut };
    }).immediate()),

    updateLeaseDescriptor: (leaseId, patch) => withNow(patch.nowMs, (db, nowMs) => db.transaction(() => {
      const checked = assertZeroKeyDescriptor(patch.descriptor);
      const lease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(leaseId);
      if (!lease || lease.released_at_ms !== null || lease.expires_at_ms <= nowMs) {
        throw new Fault({
          code: "POOL_LEASE_EXPIRED",
          message: `Pool lease "${leaseId}" is no longer active; refusing to publish stale READY descriptor.`,
        });
      }
      if (patch.expiresAtMs !== undefined) {
        db.query("UPDATE pool_leases SET descriptor_json = ?, expires_at_ms = ? WHERE lease_id = ?").run(
          JSON.stringify(checked),
          patch.expiresAtMs,
          leaseId,
        );
      } else {
        db.query("UPDATE pool_leases SET descriptor_json = ? WHERE lease_id = ?").run(JSON.stringify(checked), leaseId);
      }
      db.query(`
        UPDATE pool_slots
        SET host = ?,
            dns_name = COALESCE(?, dns_name),
            ssh_user = ?,
            ephemeral_root = COALESCE(?, ephemeral_root),
            sync_driver = COALESCE(?, sync_driver),
            vm_lease_expires_at_ms = COALESCE(?, vm_lease_expires_at_ms),
            epoch_started_at_ms = COALESCE(?, epoch_started_at_ms),
            last_probed_at_ms = ?,
            updated_at = ?
        WHERE slot_id = ? AND state = 'LEASED'
      `).run(
        patch.host,
        patch.dnsName ?? null,
        patch.sshUser,
        patch.ephemeralRoot ?? null,
        patch.syncDriver ?? null,
        patch.vmLeaseExpiresAtMs ?? null,
        (patch as { readonly epochStartedAtMs?: number | undefined }).epochStartedAtMs ?? null,
        nowMs,
        formatIsoTimestamp(nowMs),
        lease.slot_id,
      );
    }).immediate()),

    selectLeasesForRelease: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);
      const clauses = ["released_at_ms IS NULL"];
      const params: string[] = [];
      if (input.slotId) {
        clauses.push("slot_id = ?");
        params.push(input.slotId);
      }
      if (input.agentId) {
        clauses.push("agent_id = ?");
        params.push(input.agentId);
      }
      if (input.leaseId) {
        clauses.push("lease_id = ?");
        params.push(input.leaseId);
      }
      if (input.ownerId) {
        clauses.push("owner_id = ?");
        params.push(input.ownerId);
      }
      const active = db.query<LeaseRow, string[]>(
        `SELECT * FROM pool_leases WHERE ${clauses.join(" AND ")}`,
      ).all(...params);
      const selected: Array<{ lease: PoolLeaseRecord; slot: PoolSlotRecord }> = [];
      for (const row of active) {
        if (input.protectArchiveForSelf && input.excludeSelfAgentId && row.agent_id === input.excludeSelfAgentId) {
          continue;
        }
        const slotRow = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(row.slot_id);
        if (slotRow) {
          selected.push({ lease: rowToLease(row), slot: rowToSlot(slotRow) });
        }
      }
      return selected;
    }).immediate()),

    beginLeaseTeardown: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);
      const lease = db.query<LeaseRow, [string, number]>(
        "SELECT * FROM pool_leases WHERE lease_id = ? AND released_at_ms IS NULL AND expires_at_ms > ?",
      ).get(input.leaseId, nowMs);
      if (!lease) {
        return { claimed: false };
      }
      const holdUntilMs = Math.max(lease.expires_at_ms, nowMs + (input.holdDurationMs ?? 300_000));
      db.query("UPDATE pool_leases SET expires_at_ms = ? WHERE lease_id = ? AND released_at_ms IS NULL").run(
        holdUntilMs,
        input.leaseId,
      );
      db.query("UPDATE pool_slots SET state = 'LEASED', updated_at = ? WHERE slot_id = ?").run(
        formatIsoTimestamp(nowMs),
        lease.slot_id,
      );
      return { claimed: true, previousExpiresAtMs: lease.expires_at_ms };
    }).immediate()),

    abortLeaseTeardown: (input) => using((db) => db.transaction(() => {
      db.query("UPDATE pool_leases SET expires_at_ms = ? WHERE lease_id = ? AND released_at_ms IS NULL").run(
        input.restoreExpiresAtMs,
        input.leaseId,
      );
    }).immediate()),

    finalizeLeaseRelease: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      const nowIso = formatIsoTimestamp(nowMs);
      const lease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ? AND released_at_ms IS NULL").get(input.leaseId);
      if (!lease) return false;
      db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = ? WHERE lease_id = ?").run(
        nowMs,
        input.reason,
        input.leaseId,
      );
      const otherActive = db.query<{ c: number }, [string]>(
        "SELECT COUNT(*) AS c FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NULL",
      ).get(lease.slot_id)?.c ?? 0;
      if (otherActive === 0) {
        if (input.vmLeaseExpiresAtMs !== undefined) {
          db.query(
            "UPDATE pool_slots SET state = ?, idle_since_ms = ?, vm_lease_expires_at_ms = ?, updated_at = ? WHERE slot_id = ?",
          ).run(input.nextSlotState, nowMs, input.vmLeaseExpiresAtMs, nowIso, lease.slot_id);
        } else {
          db.query(
            "UPDATE pool_slots SET state = ?, idle_since_ms = ?, updated_at = ? WHERE slot_id = ?",
          ).run(input.nextSlotState, nowMs, nowIso, lease.slot_id);
        }
      }
      return true;
    }).immediate()),

    rollbackFailedAcquireLeases: (items, nowMs, unpreemptLeaseIds = []) => withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => {
      const nowIso = formatIsoTimestamp(resolvedNowMs);
      let count = 0;
      for (const item of items) {
        const lease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ? AND released_at_ms IS NULL").get(item.leaseId);
        if (!lease) continue;
        db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = 'acquire-rollback' WHERE lease_id = ?").run(resolvedNowMs, item.leaseId);
        const otherActive = db.query<{ c: number }, [string]>(
          "SELECT COUNT(*) AS c FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NULL",
        ).get(lease.slot_id)?.c ?? 0;
        if (otherActive === 0) {
          const safeRestore: PoolSlotState = item.restoreState === "LEASED" ? "HOT_IDLE" : item.restoreState;
          db.query("UPDATE pool_slots SET state = ?, updated_at = ? WHERE slot_id = ?").run(safeRestore, nowIso, lease.slot_id);
        }
        count += 1;
      }
      for (const preemptedId of unpreemptLeaseIds) {
        db.query("UPDATE pool_leases SET preempted = 0 WHERE lease_id = ? AND released_at_ms IS NULL").run(preemptedId);
      }
      return count;
    }).immediate()),

    releaseLeases: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      const nowIso = formatIsoTimestamp(nowMs);
      const clauses = ["released_at_ms IS NULL"];
      const params: string[] = [];
      if (input.slotId) {
        clauses.push("slot_id = ?");
        params.push(input.slotId);
      }
      if (input.agentId) {
        clauses.push("agent_id = ?");
        params.push(input.agentId);
      }
      if (input.leaseId) {
        clauses.push("lease_id = ?");
        params.push(input.leaseId);
      }
      if (input.ownerId) {
        clauses.push("owner_id = ?");
        params.push(input.ownerId);
      }
      const active = db.query<LeaseRow, string[]>(
        `SELECT * FROM pool_leases WHERE ${clauses.join(" AND ")}`,
      ).all(...params);

      const released: Array<{ lease: PoolLeaseRecord; slot: PoolSlotRecord }> = [];
      for (const row of active) {
        if (input.excludeSelfAgentId && row.agent_id === input.excludeSelfAgentId && input.nextSlotState === "ARCHIVED") {
          continue; // Hard Slot-0 anti-suicide guard
        }
        db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = ? WHERE lease_id = ?").run(
          nowMs,
          input.reason,
          row.lease_id,
        );
        db.query(
          "UPDATE pool_slots SET state = ?, idle_since_ms = ?, updated_at = ? WHERE slot_id = ?",
        ).run(input.nextSlotState, nowMs, nowIso, row.slot_id);
        const updatedLease = rowToLease(db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(row.lease_id)!);
        const updatedSlot = rowToSlot(db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(row.slot_id)!);
        released.push({ lease: updatedLease, slot: updatedSlot });
      }
      return released;
    }).immediate()),

    markArchivedByAgent: (agentId, nowMs) => withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => {
      const nowIso = formatIsoTimestamp(resolvedNowMs);
      db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = 'archived' WHERE agent_id = ? AND released_at_ms IS NULL").run(resolvedNowMs, agentId);
      const res = db.query("UPDATE pool_slots SET state = 'ARCHIVED', updated_at = ? WHERE agent_id = ?").run(nowIso, agentId);
      return res.changes;
    }).immediate()),

    markUnarchivedByAgent: (agentId, nowMs) => withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => {
      const nowIso = formatIsoTimestamp(resolvedNowMs);
      const res = db.query(
        "UPDATE pool_slots SET state = 'FROZEN', updated_at = ? WHERE agent_id = ? AND state = 'ARCHIVED'",
      ).run(nowIso, agentId);
      return res.changes;
    }).immediate()),

    reapExpiredLeases: (nowMs) => withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => reapInline(db, resolvedNowMs)).immediate()),

    renewLease: (input) => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      reapInline(db, nowMs);
      const clauses = ["released_at_ms IS NULL", "expires_at_ms > ?"];
      const params: Array<string | number> = [nowMs];
      if (input.leaseId) {
        clauses.push("lease_id = ?");
        params.push(input.leaseId);
      }
      if (input.slotId) {
        clauses.push("slot_id = ?");
        params.push(input.slotId);
      }
      if (input.agentId) {
        clauses.push("agent_id = ?");
        params.push(input.agentId);
      }
      const matches = db.query<LeaseRow, Array<string | number>>(
        `SELECT * FROM pool_leases WHERE ${clauses.join(" AND ")}`,
      ).all(...params);
      const owned = input.ownerId ? matches.filter((row) => row.owner_id === input.ownerId) : matches;
      if (matches.length > 0 && owned.length === 0 && input.enforceDelegatedOwner) {
        throw new Fault({
          code: "POOL_DELEGATION_FORBIDDEN",
          message: "Delegated pool clients may only renew leases owned by their own delegation.",
        });
      }
      if (owned.length === 0) {
        throw new Fault({ code: "NOT_FOUND", message: "No active pool lease matched the renew selector." });
      }
      if (owned.length > 1) {
        throw new Fault({
          code: "INVALID_INPUT",
          message: "Renew selector matched multiple active leases; pass --lease-id or --slot-id.",
        });
      }
      const row = owned[0]!;
      const expiresAtMs = nowMs + input.ttlSeconds * 1000;
      const nowIso = formatIsoTimestamp(nowMs);
      const sanitizedPurpose = normalizePoolPurpose(input.purpose);
      let descriptorJson = row.descriptor_json;
      if (descriptorJson) {
        try {
          const parsed = JSON.parse(descriptorJson) as PoolSlotDescriptor;
          const next = assertZeroKeyDescriptor({
            ...parsed,
            leaseId: parsed.leaseId ?? row.lease_id,
            expiresAt: formatIsoTimestamp(expiresAtMs),
            leaseExpiresAt: formatIsoTimestamp(expiresAtMs),
          });
          descriptorJson = JSON.stringify(next);
        } catch {
          descriptorJson = row.descriptor_json;
        }
      }
      if (sanitizedPurpose !== undefined) {
        db.query("UPDATE pool_leases SET expires_at_ms = ?, purpose = ?, descriptor_json = ? WHERE lease_id = ?").run(
          expiresAtMs,
          sanitizedPurpose,
          descriptorJson,
          row.lease_id,
        );
      } else {
        db.query("UPDATE pool_leases SET expires_at_ms = ?, descriptor_json = ? WHERE lease_id = ?").run(
          expiresAtMs,
          descriptorJson,
          row.lease_id,
        );
      }
      db.query("UPDATE pool_slots SET vm_lease_expires_at_ms = ?, updated_at = ? WHERE slot_id = ?").run(
        expiresAtMs,
        nowIso,
        row.slot_id,
      );
      const lease = rowToLease(db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(row.lease_id)!);
      const slot = rowToSlot(db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE slot_id = ?").get(row.slot_id)!);
      return { lease, slot };
    }).immediate()),
  };
}

export const PoolStoreLive: Layer.Layer<PoolStore> = Layer.effect(
  PoolStore,
  Effect.gen(function* () {
    const dbOpt = yield* Effect.serviceOption(StateDb);
    return makePoolStore(Option.isSome(dbOpt) ? dbOpt.value : defaultStateDir());
  }),
);

export function detectCloudSandboxSelf(
  envVars: Readonly<Record<string, string | undefined>> = process.env,
  options?: { readonly cursorOptExists?: boolean; readonly persistJsonPath?: string },
): {
  readonly inCloudSandbox: boolean;
  readonly agentId?: string | undefined;
  readonly host?: string | undefined;
  readonly identityVerified: boolean;
} {
  const explicitAgentId = envVars.CURSOR_AGENT_ID?.trim();
  const validExplicit = Boolean(explicitAgentId && /^bc-[A-Za-z0-9-]+$/.test(explicitAgentId));
  const hasOptCursor = options?.cursorOptExists ?? existsSync("/opt/cursor");
  const inSandbox = validExplicit || hasOptCursor;
  if (!inSandbox) return { inCloudSandbox: false, identityVerified: false };
  let resolvedId: string | undefined = validExplicit ? explicitAgentId : undefined;
  if (!resolvedId) {
    const persistPath = options?.persistJsonPath ?? join(envVars.HOME?.trim() || homedir(), ".cursor-use-vm.json");
    try {
      if (existsSync(persistPath)) {
        const parsed = JSON.parse(readFileSync(persistPath, "utf8")) as { agentId?: unknown };
        if (typeof parsed.agentId === "string" && /^bc-[A-Za-z0-9-]+$/.test(parsed.agentId)) {
          resolvedId = parsed.agentId;
        }
      }
    } catch {
      // fall through to unverified identity
    }
  }
  return {
    inCloudSandbox: true,
    ...(resolvedId ? { agentId: resolvedId } : {}),
    host: envVars.CURSOR_SELF_TAILSCALE_IP?.trim() || "127.0.0.1",
    identityVerified: Boolean(resolvedId),
  };
}

function writeDescriptorFileAtomic(filePath: string, payload: unknown): string {
  const target = resolve(filePath);
  mkdirSync(dirname(target), { recursive: true, mode: 0o700 });
  try {
    const st = lstatSync(target);
    if (st.isSymbolicLink()) {
      throw new Fault({ code: "OUTPUT_EXISTS", message: "Refusing to write pool descriptor through a symlink." });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
  }
  const tmp = `${target}.tmp-${process.pid}-${randomBytes(4).toString("hex")}`;
  try {
    writeFileSync(tmp, `${JSON.stringify(payload, null, 2)}\n`, { mode: 0o600 });
    chmodSync(tmp, 0o600);
    renameSync(tmp, target);
    return target;
  } catch (error) {
    try { rmSync(tmp, { force: true }); } catch { /* ignore */ }
    throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Failed writing descriptor output: ${String(error)}` });
  }
}

function isClusterTaggedVm(item: Pick<DiscoveredVm, "vmName" | "labels" | "target">): boolean {
  if (item.labels && typeof item.labels.cluster === "string" && item.labels.cluster.length > 0) return true;
  const hay = `${item.vmName ?? ""} ${item.target ?? ""}`;
  return hay.includes("[cursor-use-cluster:") || /(?:^|[\s,])cluster=/.test(hay);
}

function syncDiscoveredVmsToPool(envFilter?: string) {
  return Effect.gen(function* () {
    const poolStore = yield* PoolStore;
    yield* Effect.ignore(poolStore.reapExpiredLeases());
    const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
    const pinnedIds = new Set<string>(
      receiptOpt._tag === "Some"
        ? yield* Effect.orElseSucceed(receiptOpt.value.listActivePinnedVmIds(), () => [] as ReadonlyArray<string>)
        : [],
    );
    const listed = yield* Effect.result(listVms(envFilter ? { environmentName: envFilter } : {}));
    if (listed._tag === "Failure") return [] as ReadonlyArray<DiscoveredVm>;
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = formatIsoTimestamp(nowMs);
    for (const item of listed.success.items) {
      if (!item.agentId) continue;
      if (pinnedIds.has(item.agentId)) continue;
      if (isClusterTaggedVm(item)) continue;
      const envName = item.environmentName ?? item.target ?? envFilter;
      if (!envName) continue;
      if (isWindowsEnvName(envName)) continue;
      const meta = inferPlatformFromEnvOrUser(envName, item.sshUser);
      const unleasedState: PoolSlotState = item.online && item.sshReachable ? "HOT_IDLE" : "FROZEN";
      const discoveredVmLeaseExpiresAtMs =
        item.remainingSeconds > 0
          ? nowMs + item.remainingSeconds * 1000
          : item.online && !item.leased
            ? (item.idleSinceEpoch ? item.idleSinceEpoch * 1000 : nowMs)
            : undefined;
      yield* poolStore.discoverSlot({
        externallyLeased: item.leased,
        slot: {
          slotId: `slot-${item.agentId.slice(3, 11)}`,
          agentId: item.agentId,
          ...(item.vmName ? { vmName: item.vmName } : {}),
          envName,
          platform: meta.platform,
          hibernateSemantics: meta.hibernateSemantics,
          state: unleasedState,
          ...(item.host ? { host: item.host } : {}),
          ...(item.dnsName ? { dnsName: item.dnsName } : {}),
          sshUser: item.sshUser === "lume" ? "lume" : meta.sshUser,
          ephemeralRoot: meta.ephemeralRoot,
          reposRoot: meta.reposRoot,
          syncDriver: item.syncDriver ?? "rsync",
          freezeStage: item.freezeStage,
          ...(discoveredVmLeaseExpiresAtMs !== undefined ? { vmLeaseExpiresAtMs: discoveredVmLeaseExpiresAtMs } : {}),
          ...(item.idleSinceEpoch ? { idleSinceMs: item.idleSinceEpoch * 1000 } : {}),
          ...(item.startedAtEpoch ? { epochStartedAtMs: item.startedAtEpoch * 1000 } : {}),
          ...(item.sshReachable ? { lastProbedAtMs: nowMs } : {}),
          updatedAt: nowIso,
        },
      });
    }
    return listed.success.items;
  });
}

const REMOTE_LOCK_GUARD_ACQUIRE_LINES = [
  'mkdir -p -m 0700 "$HOME/.cursor-use"',
  '_CU_GUARD="$HOME/.cursor-use/.lock.guard"',
  "_cu_tries=0",
  'while ! mkdir "$_CU_GUARD" 2>/dev/null; do',
  "  _cu_tries=$((_cu_tries + 1))",
  '  if [ "$_cu_tries" -ge 30 ]; then',
  '    rmdir "$_CU_GUARD" 2>/dev/null || rm -rf "$_CU_GUARD" 2>/dev/null || true',
  '    mkdir "$_CU_GUARD" 2>/dev/null || true',
  "    break",
  "  fi",
  "  sleep 0.05 2>/dev/null || sleep 1",
  "done",
  'trap \'rmdir "$HOME/.cursor-use/.lock.guard" 2>/dev/null || true\' EXIT INT TERM',
] as const;
const REMOTE_LOCK_GUARD_RELEASE_LINE = 'rmdir "$HOME/.cursor-use/.lock.guard" 2>/dev/null || true';

export function buildPoolSlotHealScript(options: {
  readonly platform: PoolPlatform;
  readonly ephemeralRoot: string;
  readonly leaseId: string;
  readonly ownerId: string;
  readonly expiresAtMs: number;
  readonly keepSimulator?: boolean | undefined;
  readonly workDirSlug?: string | undefined;
}): string {
  const ephemRoot = normalizeSlotEphemeralRoot(options.platform, options.ephemeralRoot);
  const keepSimExport = options.keepSimulator ? "export MACOS_KEEP_SIMULATOR=1; " : "";
  const safeWorkSlug = derivePoolWorkDirSlug(options.workDirSlug);
  const expSec = Math.floor(options.expiresAtMs / 1000);
  const platformCheck = options.platform === "macos"
    ? [
        `if [ ! -d ${shellQuote(ephemRoot)} ] || [ -L ${shellQuote(ephemRoot)} ] || [ ! -S /var/run/tailscaled.socket ]; then`,
        `  WAKE_HOOK="\${CURSOR_USE_WAKE_HOOK:-\${HOME:-/nonexistent}/.config/cursor-use/hooks/on-wake}"`,
        `  if [ -x "$WAKE_HOOK" ]; then ${keepSimExport}"$WAKE_HOOK" >/dev/null 2>&1 || true; fi`,
        "fi",
        `mkdir -p -m 0700 ${shellQuote(ephemRoot)} 2>/dev/null || true`,
        `test -d ${shellQuote(ephemRoot)} && test ! -L ${shellQuote(ephemRoot)}`,
        `chmod 0700 ${shellQuote(ephemRoot)}`,
        `MODE=$(stat -f '%Lp' ${shellQuote(ephemRoot)} 2>/dev/null || stat -c '%a' ${shellQuote(ephemRoot)})`,
        '[ "$MODE" = "700" ]',
      ]
    : [
        "test -d /dev/shm && test ! -L /dev/shm",
        `mkdir -p -m 0700 ${shellQuote(ephemRoot)}`,
        `test -d ${shellQuote(ephemRoot)} && test ! -L ${shellQuote(ephemRoot)}`,
        `chmod 0700 ${shellQuote(ephemRoot)}`,
        `MODE=$(stat -c '%a' ${shellQuote(ephemRoot)} 2>/dev/null || stat -f '%Lp' ${shellQuote(ephemRoot)})`,
        '[ "$MODE" = "700" ]',
        `FSTYPE=$(stat -f -c '%T' ${shellQuote(ephemRoot)} 2>/dev/null || df -T ${shellQuote(ephemRoot)} 2>/dev/null | awk 'NR==2{print $2}')`,
        '[ "$FSTYPE" = "tmpfs" ]',
      ];

  const fencedLock = [
    "NOW_EPOCH=$(date +%s)",
    `if [ "$NOW_EPOCH" -ge "${expSec}" ]; then exit 16; fi`,
    'if [ -f /tmp/cursor-vm-pin.lock ] || [ -f "$HOME/.cursor-use/pin.lock" ]; then exit 18; fi',
    ...REMOTE_LOCK_GUARD_ACQUIRE_LINES,
    'if [ -f "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    '  CUR_EXP=$(sed -n \'s/.*"expiresAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ -n "$CUR_LEASE" ] && [ "$CUR_LEASE" != ${shellQuote(options.leaseId)} ] && [ -n "$CUR_EXP" ] && [ "$CUR_EXP" -gt "$NOW_EPOCH" ]; then exit 17; fi`,
    "fi",
    `printf '{"leaseId":%s,"owner":%s,"expiresAtEpoch":%s}\\n' ${shellQuote(JSON.stringify(options.leaseId))} ${shellQuote(JSON.stringify(options.ownerId))} "${expSec}" > "$HOME/.cursor-use/lock.tmp.$$"`,
    'mv -f "$HOME/.cursor-use/lock.tmp.$$" "$HOME/.cursor-use/lock"',
    REMOTE_LOCK_GUARD_RELEASE_LINE,
    'HOLD_STATUS="HOLD_ABSENT"',
    "if [ -f /tmp/cursor-use-lease.expires ] && [ ! -L /tmp/cursor-use-lease.expires ]; then",
    "  OLD_EXP=$(tr -dc '0-9' < /tmp/cursor-use-lease.expires 2>/dev/null || true)",
    '  if [ -n "$OLD_EXP" ] && [ "$OLD_EXP" -gt "$((NOW_EPOCH + 5))" ]; then',
    `    NEW_EXP="${expSec}"`,
    '    if [ "$OLD_EXP" -gt "$NEW_EXP" ]; then NEW_EXP="$OLD_EXP"; fi',
    '    TMP_HOLD=$(mktemp /tmp/cursor-use-lease.expires.tmp.XXXXXX)',
    '    chmod 0600 "$TMP_HOLD"',
    '    printf \'%s\\n\' "$NEW_EXP" > "$TMP_HOLD"',
    '    mv -f "$TMP_HOLD" /tmp/cursor-use-lease.expires',
    '    HOLD_STATUS="HOLD_EXTENDED"',
    "  else",
    '    HOLD_STATUS="HOLD_EXPIRED"',
    "  fi",
    "fi",
  ];
  return [
    "set -e",
    ...fencedLock.slice(0, 2),
    ...platformCheck,
    `mkdir -p -m 0755 "$HOME/work/${safeWorkSlug}" 2>/dev/null || true`,
    ...fencedLock.slice(2),
    'printf \'POOL_SLOT_READY %s\\n\' "$HOLD_STATUS"',
  ].join("\n");
}

export function buildFencedLeaseLockClearScript(leaseId: string): string {
  return [
    "set -e",
    ...REMOTE_LOCK_GUARD_ACQUIRE_LINES,
    'if [ -f "$HOME/.cursor-use/lock" ] && [ ! -L "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ "$CUR_LEASE" = ${shellQuote(leaseId)} ]; then`,
    '    rm -f "$HOME/.cursor-use/lock"',
    "  fi",
    "fi",
    REMOTE_LOCK_GUARD_RELEASE_LINE,
  ].join("\n");
}

export function buildFencedTeardownPrecheckScript(leaseId: string): string {
  return [
    "set -e",
    "NOW_EPOCH=$(date +%s)",
    ...REMOTE_LOCK_GUARD_ACQUIRE_LINES,
    'if [ -f "$HOME/.cursor-use/lock" ] && [ ! -L "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    '  CUR_EXP=$(sed -n \'s/.*"expiresAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ -n "$CUR_LEASE" ] && [ "$CUR_LEASE" != ${shellQuote(leaseId)} ] && [ -n "$CUR_EXP" ] && [ "$CUR_EXP" -gt "$NOW_EPOCH" ]; then`,
    `    ${REMOTE_LOCK_GUARD_RELEASE_LINE}`,
    "    printf 'LOCK_OWNED_BY_OTHER\\n'",
    "    exit 0",
    "  fi",
    '  rm -f "$HOME/.cursor-use/lock"',
    "fi",
    REMOTE_LOCK_GUARD_RELEASE_LINE,
    "printf 'LOCK_CLEAR\\n'",
  ].join("\n");
}

function verifyAndHealWarmSlot(
  slot: PoolSlotRecord,
  lease: PoolLeaseRecord,
  options: {
    readonly ttlSeconds: number;
    readonly keepSimulator?: boolean | undefined;
    readonly onRemoteLockWritten?: ((target: { readonly host: string; readonly sshUser: string }) => Effect.Effect<void>) | undefined;
  },
) {
  return Effect.gen(function* () {
    const transport = yield* VmTransport;
    const poolStore = yield* PoolStore;
    let host = slot.host;
    let dnsName = slot.dnsName;
    let sshUser = slot.sshUser;
    let syncDriver = slot.syncDriver;
    const publishedEphemRoot = normalizeSlotEphemeralRoot(slot.platform, slot.ephemeralRoot);

    const checkNowMs = yield* Clock.currentTimeMillis;
    if (lease.expiresAtMs <= checkNowMs) {
      return yield* Effect.fail(new Fault({
        code: "POOL_LEASE_EXPIRED",
        message: `Pool lease "${lease.leaseId}" on slot "${slot.slotId}" expired before SSH verification began.`,
      }));
    }
    const hasTrackedHold = slot.vmLeaseExpiresAtMs !== undefined;
    const holdExpiredInLedger = hasTrackedHold && slot.vmLeaseExpiresAtMs! <= checkNowMs + POOL_HOLD_SAFETY_MARGIN_MS;
    let effectiveExpiresAtMs = lease.expiresAtMs;
    let wokeOrExtendedViaVmUp = false;
    let probeExtendedHold = false;

    const tryProbeHost = (candidateHost: string, targetExpiresAtMs = effectiveExpiresAtMs) =>
      Effect.gen(function* () {
        const probeRes = yield* Effect.result(transport.sshExec({
          host: candidateHost,
          user: sshUser,
          remoteCommand: buildPoolSlotHealScript({
            platform: slot.platform,
            ephemeralRoot: publishedEphemRoot,
            leaseId: lease.leaseId,
            ownerId: lease.ownerId,
            expiresAtMs: targetExpiresAtMs,
            keepSimulator: options.keepSimulator,
            workDirSlug: lease.affinity ?? slot.lastAffinityKey,
          }),
          connectTimeoutSeconds: 5,
          timeoutSeconds: 20,
        }));
        // Record the probed host/user once the SSH attempt settles (even on timeout/nonzero exit)
        // so rollback cleans up any lock written right before a late failure.
        if (options.onRemoteLockWritten) {
          yield* options.onRemoteLockWritten({ host: candidateHost, sshUser });
        }
        return probeRes;
      });

    const isAcceptablePreWakeProbe = (stdout: string): boolean => {
      if (!stdout.includes("POOL_SLOT_READY")) return false;
      if (stdout.includes("HOLD_EXTENDED")) {
        probeExtendedHold = true;
        return true;
      }
      if (hasTrackedHold && (stdout.includes("HOLD_ABSENT") || stdout.includes("HOLD_EXPIRED"))) {
        return false;
      }
      return true;
    };

    let ready = false;
    if (host && slot.state !== "FROZEN" && !holdExpiredInLedger) {
      const first = yield* tryProbeHost(host);
      if (first._tag === "Success" && first.success.exitCode === 0 && isAcceptablePreWakeProbe(first.success.stdout)) {
        ready = true;
      }
    }

    // Re-resolve rotated Tailscale IP on wake before falling back to vmUp follow-up
    if (!ready && !holdExpiredInLedger) {
      const peers = yield* Effect.result(transport.tailscalePeers());
      if (peers._tag === "Success") {
        const match = peers.success.find((p) =>
          p.online && (
            (slot.dnsName && p.dnsName === slot.dnsName)
            || (slot.vmName && p.hostName.toLowerCase().includes(slot.vmName.toLowerCase()))
          ),
        );
        if (match && (match.ip !== host || slot.state === "FROZEN")) {
          const retry = yield* tryProbeHost(match.ip);
          if (retry._tag === "Success" && retry.success.exitCode === 0 && isAcceptablePreWakeProbe(retry.success.stdout)) {
            host = match.ip;
            dnsName = match.dnsName ?? dnsName;
            ready = true;
          }
        }
      }
    }

    // Frozen VM or unheld post-vmLeaseExpiresAtMs 15m-31m cliff VM -> re-lock/wake same agentId via vmUp
    if (!ready) {
      const woken = yield* vmUp({
        agentId: slot.agentId,
        ttlSeconds: options.ttlSeconds,
        verifyAgent: true,
        skipDuplicateNameCheck: true,
        waitForUnleasedWindDown: true,
      });
      if (!woken.host) {
        return yield* Effect.fail(new Fault({
          code: "POOL_WAKE_FAILED",
          message: `Woke slot "${slot.slotId}" (${slot.agentId}) but no reachable Tailscale host was established.`,
        }));
      }
      wokeOrExtendedViaVmUp = true;
      effectiveExpiresAtMs = Math.max(effectiveExpiresAtMs, woken.expiresAtEpoch * 1000);
      host = woken.host;
      sshUser = woken.sshUser === "lume" ? "lume" : slot.sshUser;
      syncDriver = woken.syncDriver ?? syncDriver;
      const checkAfterWake = yield* tryProbeHost(host, effectiveExpiresAtMs);
      if (
        checkAfterWake._tag === "Failure"
        || checkAfterWake.success.exitCode !== 0
        || !checkAfterWake.success.stdout.includes("POOL_SLOT_READY")
        || checkAfterWake.success.stdout.includes("HOLD_ABSENT")
        || checkAfterWake.success.stdout.includes("HOLD_EXPIRED")
      ) {
        return yield* Effect.fail(new Fault({
          code: "POOL_WAKE_FAILED",
          message: `Post-wake ephemeral root / tmpfs verification failed on "${slot.slotId}" (${host}).`,
        }));
      }
    }

    if (options.onRemoteLockWritten) {
      yield* options.onRemoteLockWritten({ host: host!, sshUser });
    }

    const finalizeNowMs = yield* Clock.currentTimeMillis;
    const expiresIso = formatIsoTimestamp(effectiveExpiresAtMs);
    const workDir = resolvePoolRemoteWorkDir(slot.platform, sshUser, lease.affinity ?? slot.lastAffinityKey);
    const descriptor = assertZeroKeyDescriptor({
      schema: "cursor-use.pool.descriptor.v1",
      slotId: slot.slotId,
      agentId: slot.agentId,
      requestId: lease.requestId,
      leaseId: lease.leaseId,
      envName: slot.envName,
      platform: slot.platform,
      hibernateSemantics: slot.hibernateSemantics,
      sshUser,
      tailscaleHost: host!,
      host: host!,
      ...(dnsName ? { dnsName } : {}),
      ephemeralRoot: publishedEphemRoot,
      reposRoot: slot.reposRoot,
      workDir,
      expiresAt: expiresIso,
      leaseExpiresAt: expiresIso,
      syncDriver,
      selfCompute: false,
      preempted: lease.preempted,
    });
    const nextVmLeaseExpiresAtMs =
      wokeOrExtendedViaVmUp || probeExtendedHold || hasTrackedHold
        ? Math.max(slot.vmLeaseExpiresAtMs ?? 0, effectiveExpiresAtMs)
        : undefined;
    yield* poolStore.updateLeaseDescriptor(lease.leaseId, {
      host: host!,
      dnsName,
      sshUser,
      ephemeralRoot: publishedEphemRoot,
      syncDriver,
      descriptor,
      ...(effectiveExpiresAtMs !== lease.expiresAtMs ? { expiresAtMs: effectiveExpiresAtMs } : {}),
      ...(nextVmLeaseExpiresAtMs !== undefined ? { vmLeaseExpiresAtMs: nextVmLeaseExpiresAtMs } : {}),
      ...(wokeOrExtendedViaVmUp && slot.state === "FROZEN" ? { epochStartedAtMs: finalizeNowMs } : {}),
      nowMs: finalizeNowMs,
    } as Parameters<typeof poolStore.updateLeaseDescriptor>[1] & { readonly epochStartedAtMs?: number | undefined });
    return descriptor;
  });
}

export type PoolAcquireOptions = {
  readonly env: string;
  readonly min?: number | undefined;
  readonly max?: number | undefined;
  readonly keepWarm?: string | number | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly tier?: string | undefined;
  readonly includeSelf?: boolean | undefined;
  readonly allowHostSlot0?: boolean | undefined;
  readonly ownerId?: string | undefined;
  readonly affinity?: string | undefined;
  readonly purpose?: string | undefined;
  readonly priority?: PoolPriority | undefined;
  readonly maxActiveVms?: number | undefined;
  readonly keepSimulator?: boolean | undefined;
  readonly requestId?: string | undefined;
  readonly exportDescriptor?: boolean | undefined;
  readonly descriptorOut?: string | undefined;
  readonly dryRun?: boolean | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly delegatePool?: number | undefined;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
  readonly noAutoPin?: boolean | undefined;
  readonly maxHours?: number | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly callerKeyLabel?: string | undefined;
  readonly callerKeyTtlSeconds?: number | undefined;
  readonly callerKeyHelper?: string | undefined;
  readonly delegationEphemeralRoot?: string | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
  readonly __detectEndpoint?: (() => string | undefined) | undefined;
};

export type PoolAcquireResult = {
  readonly schema: "v1";
  readonly dryRun: boolean;
  readonly envName: string;
  readonly ownerId?: string | undefined;
  readonly priority?: PoolPriority | undefined;
  readonly acquiredCount?: number | undefined;
  readonly warmedCount?: number | undefined;
  readonly coldLaunchedCount?: number | undefined;
  readonly preemptedLeaseIds?: ReadonlyArray<string> | undefined;
  readonly descriptorOutPath?: string | undefined;
  readonly requestedMin?: number | undefined;
  readonly requestedMax?: number | undefined;
  readonly selfIncluded?: boolean | undefined;
  readonly slots: ReadonlyArray<PoolSlotDescriptor>;
  readonly descriptor?: PoolSlotDescriptor | undefined;
  readonly delegation?: DelegationPublicInfo | undefined;
  readonly events: ReadonlyArray<PoolLifecycleEvent>;
};

type PoolRuntimeEnv = CursorApi | ReceiptStore | VmTransport | ArtifactDownloader;

export const poolAcquire: (
  options: PoolAcquireOptions,
) => Effect.Effect<PoolAcquireResult, Fault, PoolStore | PoolRuntimeEnv> = Effect.fn("pool.acquire")(function* (
  options: PoolAcquireOptions,
) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (options.delegatePool !== undefined && isDelegationProxyEnvActive(proxyEnv)) {
      return yield* Effect.fail(new Fault({
        code: "POOL_DELEGATION_FORBIDDEN",
        message: "Nested --delegate-pool inside a delegated VM is forbidden (depth=1 invariant).",
      }));
    }
    if (options.delegatePool !== undefined) {
      const meta = inferPlatformFromEnvOrUser(options.env, undefined);
      yield* operations.validate(() => assertDelegatedLinuxMaster({
        windows: isWindowsEnvName(options.env),
        macos: meta.platform === "macos" || meta.sshUser === "lume",
      }));
    }
    if (!options.__bypassDelegationProxy && !options.dryRun && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const token = creds.token;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      const remoteData = yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token,
        method: "acquire",
        params: {
          env: options.env,
          ...(options.min !== undefined ? { min: options.min } : {}),
          ...(options.max !== undefined ? { max: options.max } : {}),
          ...(options.keepWarm !== undefined ? { keepWarm: options.keepWarm } : {}),
          ...(options.ttlSeconds !== undefined ? { ttlSeconds: options.ttlSeconds } : {}),
          ...(options.tier !== undefined ? { tier: options.tier } : {}),
          ...(options.priority !== undefined ? { priority: options.priority } : {}),
          ...(options.affinity !== undefined ? { affinity: options.affinity } : {}),
          ...(options.purpose !== undefined ? { purpose: options.purpose } : {}),
          ...(options.keepSimulator !== undefined ? { keepSimulator: options.keepSimulator } : {}),
          ...(options.requestId !== undefined ? { requestId: options.requestId } : {}),
          ...(options.exportDescriptor !== undefined ? { exportDescriptor: options.exportDescriptor } : {}),
        },
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir))
          : undefined,
      });
      const result = remoteData as PoolAcquireResult;
      if (options.descriptorOut && Array.isArray(result.slots)) {
        const verified = result.slots.map((d) => assertZeroKeyDescriptor(d));
        const outPath = yield* operations.validate(() => writeDescriptorFileAtomic(
          options.descriptorOut!,
          verified.length === 1 ? verified[0] : { schema: "cursor-use.pool.descriptors.v1", slots: verified },
        ));
        return { ...result, slots: verified, descriptorOutPath: outPath };
      }
      return result;
    }

    const poolStore = yield* PoolStore;
    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = new Date(nowMs).toISOString();

    const delegationSpec = options.delegatePool !== undefined
      ? yield* operations.validate(() => validateDelegatePoolOptions({
          delegatePool: options.delegatePool!,
          delegateEnvs: options.delegateEnvs,
          delegateEndpoint: options.delegateEndpoint,
          defaultEnv: options.env,
          env: proxyEnv,
          defaultToReverseBridge: options.__detectEndpoint === undefined,
          ...(options.__detectEndpoint ? { detectEndpoint: options.__detectEndpoint } : {}),
        }))
      : undefined;

    const validated = yield* operations.validate(() => {
      assertInput(options.env.trim().length > 0, "--env is required for `pool acquire`.");
      const min = options.min ?? 1;
      const max = options.max ?? min;
      assertInput(Number.isInteger(min) && min >= 1 && min <= MAX_POOL_ACTIVE_VMS, `--min must be an integer between 1 and ${MAX_POOL_ACTIVE_VMS}.`);
      assertInput(Number.isInteger(max) && max >= min && max <= MAX_POOL_ACTIVE_VMS, `--max must be an integer >= --min and <= ${MAX_POOL_ACTIVE_VMS}.`);
      const keepWarmSeconds = parsePoolDurationSeconds(options.keepWarm, DEFAULT_POOL_KEEP_WARM_SECONDS, "--keep-warm");
      const ttlSeconds = options.ttlSeconds ?? Math.max(DEFAULT_POOL_LEASE_TTL_SECONDS, keepWarmSeconds);
      assertInput(Number.isInteger(ttlSeconds) && ttlSeconds >= 60 && ttlSeconds <= 86_400, "--ttl must be 60..86400 seconds.");
      const priority: PoolPriority = options.priority ?? "normal";
      assertInput((POOL_PRIORITIES as ReadonlyArray<string>).includes(priority), "--priority must be high | normal | eco.");
      const maxActiveVms = options.maxActiveVms ?? DEFAULT_POOL_MAX_ACTIVE_VMS;
      assertInput(Number.isInteger(maxActiveVms) && maxActiveVms >= 1 && maxActiveVms <= MAX_POOL_ACTIVE_VMS, `--max-active-vms must be 1..${MAX_POOL_ACTIVE_VMS}.`);
      const tier = options.tier ?? "cheap";
      assertInput(["cheap", "tiny", "auto"].includes(tier), '--tier must be "cheap", "tiny", or "auto".');
      const ownerId = (options.ownerId ?? "local-controller").trim();
      const affinityKey = normalizePoolAffinityKey(options.affinity);
      const purpose = normalizePoolPurpose(options.purpose);
      const requestIdPrefix = options.requestId ?? `pool_${nowMs.toString(36)}_${randomBytes(3).toString("hex")}`;
      return { min, max, keepWarmSeconds, ttlSeconds, priority, maxActiveVms, tier, ownerId, affinityKey, purpose, requestIdPrefix };
    });

    const poolCfg = tryLoadUserConfigSync();
    const cfgCaps = resolveEnvironmentCapabilities(options.env, poolCfg);
    const resolvedPoolPlatform: "linux" | "macos" | "windows" | undefined =
      cfgCaps.platform !== "unknown" ? cfgCaps.platform : undefined;
    const poolInboundSsh = poolCfg?.environments?.[options.env]?.inboundSsh !== undefined
      ? cfgCaps.inboundSsh
      : !isWindowsEnvName(options.env, poolCfg);
    if (!poolInboundSsh || resolvedPoolPlatform === "windows") {
      return yield* Effect.fail(new Fault({
        code: "UNSUPPORTED",
        message: `Windows environment "${options.env}" does not support inbound SSH required for \`pool acquire\`.`,
        nextStep: "use-run-or-job-submit",
        details: {
          platform: "windows",
          env: options.env,
          nextCommand: `cursor-use run --env ${options.env} --cmd "..." --json`,
        },
      }));
    }

    const selfInfo = detectCloudSandboxSelf(options.selfEnv);
    const descriptors: PoolSlotDescriptor[] = [];
    const events: PoolLifecycleEvent[] = [];
    const excludeAgents = new Set<string>();
    const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
    if (receiptOpt._tag === "Some") {
      const pinnedIds = yield* Effect.orElseSucceed(
        receiptOpt.value.listActivePinnedVmIds(),
        () => [] as ReadonlyArray<string>,
      );
      for (const id of pinnedIds) excludeAgents.add(id);
    }

    // 1. Slot-0 self-compute registration inside Cloud VM when --include-self is passed
    if (options.includeSelf && (selfInfo.inCloudSandbox || options.allowHostSlot0)) {
      if (selfInfo.inCloudSandbox && !selfInfo.identityVerified && !options.allowHostSlot0) {
        return yield* Effect.fail(new Fault({
          code: "POOL_SELF_IDENTITY_UNKNOWN",
          message: "Running inside a Cloud VM without a verified CURSOR_AGENT_ID; cannot establish safe Slot-0 identity.",
        }));
      }
      const selfAgent = selfInfo.agentId ?? "bc-host-self";
      const meta = inferPlatformFromEnvOrUser(options.env, undefined, resolvedPoolPlatform);
      const expIso = new Date(nowMs + validated.ttlSeconds * 1000).toISOString();
      if (selfInfo.inCloudSandbox) excludeAgents.add(selfAgent);
      const slot0Desc = assertZeroKeyDescriptor({
        schema: "cursor-use.pool.descriptor.v1",
        slotId: "slot-0",
        agentId: selfAgent,
        requestId: `${validated.requestIdPrefix}-slot0`,
        envName: options.env,
        platform: meta.platform,
        hibernateSemantics: meta.hibernateSemantics,
        sshUser: meta.sshUser,
        tailscaleHost: selfInfo.host ?? "127.0.0.1",
        host: selfInfo.host ?? "127.0.0.1",
        ephemeralRoot: meta.ephemeralRoot,
        reposRoot: meta.reposRoot,
        workDir: resolvePoolRemoteWorkDir(meta.platform, meta.sshUser, validated.affinityKey),
        expiresAt: expIso,
        leaseExpiresAt: expIso,
        syncDriver: "rsync",
        selfCompute: true,
        preempted: false,
      });
      descriptors.push(slot0Desc);
      events.push({
        schema: "v1",
        type: "READY",
        observedAt: nowIso,
        slotId: "slot-0",
        agentId: selfAgent,
        envName: options.env,
        platform: meta.platform,
        selfCompute: true,
        preempted: false,
        descriptor: slot0Desc,
        reason: "local-self",
      });
    }

    if (options.dryRun) {
      return {
        schema: "v1" as const,
        dryRun: true as const,
        envName: options.env,
        requestedMin: validated.min,
        requestedMax: validated.max,
        selfIncluded: descriptors.length > 0,
        slots: descriptors,
        events,
      };
    }

    // 2. Sync live Tailscale warm peers into pool_slots before atomic SQLite claim
    yield* syncDiscoveredVmsToPool(options.env);

    const hasSlot0 = descriptors.length > 0;
    const remoteNeededMax = Math.max(0, validated.max - descriptors.length);
    const remoteRequestIds = deriveRemoteOrdinalRequestIds(validated.requestIdPrefix, remoteNeededMax, hasSlot0);
    let warmedCount = 0;
    let coldLaunchedCount = 0;
    let preemptedLeaseIds: ReadonlyArray<string> = [];
    type RollbackLeaseItem = {
      readonly leaseId: string;
      readonly restoreState: PoolSlotState;
      readonly host?: string | undefined;
      readonly sshUser?: string | undefined;
    };
    const cleanupRemoteLeaseLocks = (items: ReadonlyArray<RollbackLeaseItem>) =>
      Effect.gen(function* () {
        const transportOpt = yield* Effect.serviceOption(VmTransport);
        if (transportOpt._tag !== "Some") return;
        yield* Effect.forEach(
          items.filter((item): item is RollbackLeaseItem & { readonly host: string; readonly sshUser: string } =>
            Boolean(item.host && item.sshUser),
          ),
          (item) =>
            Effect.ignore(
              transportOpt.value.sshExec({
                host: item.host,
                user: item.sshUser,
                remoteCommand: buildFencedLeaseLockClearScript(item.leaseId),
                connectTimeoutSeconds: 2,
                timeoutSeconds: 4,
              }),
            ),
          { concurrency: 4, discard: true },
        );
      });
    const rollbackStateRef = yield* SynchronizedRef.make<{
      readonly newlyCreatedLeases: ReadonlyArray<RollbackLeaseItem>;
      readonly pendingColdReservations: ReadonlyArray<string>;
      readonly preemptedLeaseIds: ReadonlyArray<string>;
      readonly mintedDelegationId?: string | undefined;
    }>({
      newlyCreatedLeases: [],
      pendingColdReservations: [],
      preemptedLeaseIds: [],
    });

    const runRemoteAllocation = Effect.gen(function* () {
      let lastWarmHealFailure: Fault | undefined;
      let attemptedColdCount = 0;
      if (remoteNeededMax > 0) {
        const claimNowMs = yield* Clock.currentTimeMillis;
        const warmClaim = yield* poolStore.claimWarmSlots({
          envName: options.env,
          requestIds: remoteRequestIds,
          ownerId: validated.ownerId,
          priority: validated.priority,
          ttlSeconds: validated.ttlSeconds,
          keepWarmSeconds: validated.keepWarmSeconds,
          maxActiveVms: validated.maxActiveVms,
          affinityKey: validated.affinityKey,
          purpose: validated.purpose,
          excludeAgentIds: excludeAgents,
          nowMs: claimNowMs,
        });
        preemptedLeaseIds = warmClaim.preemptedLeaseIds;
        const claimedFresh: Array<{ readonly leaseId: string; readonly restoreState: PoolSlotState }> = [];
        for (const item of warmClaim.claimed) {
          if (!item.replayed) {
            claimedFresh.push({ leaseId: item.lease.leaseId, restoreState: item.previousState });
          }
        }
        yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
          ...cur,
          newlyCreatedLeases: [...cur.newlyCreatedLeases, ...claimedFresh],
          preemptedLeaseIds: warmClaim.preemptedLeaseIds,
        }));

        const healOutcomes = yield* Effect.forEach(
          warmClaim.claimed,
          (item) =>
            Effect.result(
              verifyAndHealWarmSlot(item.slot, item.lease, {
                ttlSeconds: validated.ttlSeconds,
                keepSimulator: options.keepSimulator,
                onRemoteLockWritten: !item.replayed
                  ? ({ host, sshUser }) =>
                      SynchronizedRef.update(rollbackStateRef, (cur) => ({
                        ...cur,
                        newlyCreatedLeases: cur.newlyCreatedLeases.map((entry) =>
                          entry.leaseId === item.lease.leaseId ? { ...entry, host, sshUser } : entry,
                        ),
                      }))
                  : undefined,
              }),
            ).pipe(Effect.map((outcome) => ({ item, outcome }))),
          { concurrency: 6 },
        );

        const replacementColdIds: string[] = [];
        for (const { item, outcome } of healOutcomes) {
          if (outcome._tag === "Failure") {
            lastWarmHealFailure = outcome.failure;
            yield* Effect.uninterruptible(
              Effect.gen(function* () {
                yield* Effect.ignore(
                  poolStore.finalizeLeaseRelease({
                    leaseId: item.lease.leaseId,
                    nextSlotState: "ARCHIVED",
                    reason: "wake-failed",
                  }),
                );
                const curRollback = yield* SynchronizedRef.get(rollbackStateRef);
                const entry = curRollback.newlyCreatedLeases.find((e) => e.leaseId === item.lease.leaseId);
                if (entry) {
                  if (entry.host) {
                    yield* cleanupRemoteLeaseLocks([entry]);
                  }
                  yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
                    ...cur,
                    newlyCreatedLeases: cur.newlyCreatedLeases.filter((e) => e.leaseId !== item.lease.leaseId),
                  }));
                }
              }),
            );
            replacementColdIds.push(`${item.lease.requestId}_cb`);
            continue;
          }
          const healedDesc = outcome.success;
          descriptors.push(healedDesc);
          warmedCount += 1;
          events.push({
            schema: "v1",
            type: "READY",
            observedAt: yield* currentIsoTimestamp,
            slotId: healedDesc.slotId,
            agentId: healedDesc.agentId,
            envName: healedDesc.envName,
            platform: healedDesc.platform,
            selfCompute: false,
            preempted: healedDesc.preempted,
            descriptor: healedDesc,
            reason: item.replayed ? "replayed" : "warm-pool-pickup",
          });
        }

        // 3. Cold-boot remaining unfilled remote request IDs up to `max` while respecting quota bars & ledger reservations
        const coldQueue = [
          ...warmClaim.unfilledRequestIds,
          ...(descriptors.length + warmClaim.unfilledRequestIds.length < validated.min
            ? replacementColdIds.slice(0, validated.min - (descriptors.length + warmClaim.unfilledRequestIds.length))
            : []),
        ];
        attemptedColdCount = coldQueue.length;
        for (const coldReqId of coldQueue) {
          if (descriptors.length >= validated.max) break;

          if (quotaOpt._tag === "Some" && (validated.tier === "cheap" || validated.tier === "tiny")) {
            const q = yield* quotaOpt.value.inspect();
            const bar1Ok = validated.tier === "cheap" && q.bars.bar1.status === "healthy";
            const bar2Ok = q.bars.bar2.status === "healthy";
            if (!bar1Ok && !bar2Ok) {
              yield* emitLifecycleEventBestEffort(
                {
                  eventType: "quota_bar_trip",
                  details: {
                    tier: validated.tier,
                    bar1: q.bars.bar1.status,
                    bar2: q.bars.bar2.status,
                  },
                },
                poolStore.stateDir,
              );
              if (descriptors.length >= validated.min) break;
              return yield* Effect.fail(new Fault({
                code: "QUOTA_EXHAUSTED",
                message: `Low-cost quota bars for --tier ${validated.tier} are tripped; refusing to escalate pool VMs to @worker.`,
                status: 402,
                retryAfterSeconds: Math.max(q.bars.bar1.cooldownRemainingSec, q.bars.bar2.cooldownRemainingSec, 60),
              }));
            }
          }

          const reservation = yield* poolStore.reserveColdLaunch({
            requestId: coldReqId,
            ownerId: validated.ownerId,
            envName: options.env,
            maxActiveVms: validated.maxActiveVms,
          });
          if (reservation.status === "exhausted") {
            break;
          }
          if (reservation.status === "replayed") {
            const healedReplay = yield* verifyAndHealWarmSlot(reservation.slot, reservation.lease, {
              ttlSeconds: validated.ttlSeconds,
              keepSimulator: options.keepSimulator,
            });
            descriptors.push(healedReplay);
            warmedCount += 1;
            events.push({
              schema: "v1",
              type: "READY",
              observedAt: yield* currentIsoTimestamp,
              slotId: healedReplay.slotId,
              agentId: healedReplay.agentId,
              envName: healedReplay.envName,
              platform: healedReplay.platform,
              selfCompute: false,
              preempted: healedReplay.preempted,
              descriptor: healedReplay,
              reason: "replayed",
            });
            continue;
          }
          yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
            ...cur,
            pendingColdReservations: [...cur.pendingColdReservations, coldReqId],
          }));

          const vmName = reservation.vmName;
          const upRes = yield* Effect.result(vmUp({
            name: vmName,
            env: options.env,
            tier: validated.tier,
            ttlSeconds: Math.max(validated.ttlSeconds, validated.keepWarmSeconds),
            requestId: coldReqId,
          }));
          if (upRes._tag === "Failure") {
            yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
              ...cur,
              pendingColdReservations: cur.pendingColdReservations.filter((id) => id !== coldReqId),
            }));
            yield* poolStore.clearColdReservation(coldReqId, upRes.failure.uncertain === true);
            if (!upRes.failure.uncertain && descriptors.length >= validated.min) break;
            return yield* Effect.fail(upRes.failure);
          }
          const up = upRes.success;
          if (!up.host || !up.agentId) {
            yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
              ...cur,
              pendingColdReservations: cur.pendingColdReservations.filter((id) => id !== coldReqId),
            }));
            yield* poolStore.clearColdReservation(coldReqId, true);
            return yield* Effect.fail(new Fault({
              code: "POOL_WAKE_FAILED",
              message: `Cold-launched pool VM "${up.agentId ?? "unknown"}" did not establish a Tailscale SSH address.`,
            }));
          }
          const meta = inferPlatformFromEnvOrUser(options.env, up.sshUser, resolvedPoolPlatform);
          const confirmedSyncDriver = up.syncDriver ?? "rsync";
          const slotId = `slot-${up.agentId.slice(3, 11)}`;
          const regNowMs = yield* Clock.currentTimeMillis;
          const expIso = formatIsoTimestamp(regNowMs + validated.ttlSeconds * 1000);
          const coldSshUser = up.sshUser === "lume" ? "lume" : meta.sshUser;
          const rawDesc = assertZeroKeyDescriptor({
            schema: "cursor-use.pool.descriptor.v1",
            slotId,
            agentId: up.agentId,
            requestId: coldReqId,
            envName: options.env,
            platform: meta.platform,
            hibernateSemantics: meta.hibernateSemantics,
            sshUser: coldSshUser,
            tailscaleHost: up.host,
            host: up.host,
            ...(up.hostname ? { dnsName: up.hostname } : {}),
            ephemeralRoot: meta.ephemeralRoot,
            reposRoot: meta.reposRoot,
            workDir: resolvePoolRemoteWorkDir(meta.platform, coldSshUser, validated.affinityKey),
            expiresAt: expIso,
            leaseExpiresAt: expIso,
            syncDriver: confirmedSyncDriver,
            selfCompute: false,
            preempted: false,
          });
          const registered = yield* poolStore.registerColdSlotLease({
            slot: {
              slotId,
              agentId: up.agentId,
              vmName,
              envName: options.env,
              platform: meta.platform,
              hibernateSemantics: meta.hibernateSemantics,
              state: "LEASED",
              host: up.host,
              ...(up.hostname ? { dnsName: up.hostname } : {}),
              sshUser: rawDesc.sshUser,
              ephemeralRoot: meta.ephemeralRoot,
              reposRoot: meta.reposRoot,
              syncDriver: confirmedSyncDriver,
              vmLeaseExpiresAtMs: regNowMs + validated.ttlSeconds * 1000,
              epochStartedAtMs: regNowMs,
              lastProbedAtMs: regNowMs,
              updatedAt: formatIsoTimestamp(regNowMs),
            },
            requestId: coldReqId,
            ownerId: validated.ownerId,
            priority: validated.priority,
            ttlSeconds: validated.ttlSeconds,
            keepWarmSeconds: validated.keepWarmSeconds,
            descriptor: rawDesc,
            affinityKey: validated.affinityKey,
            purpose: validated.purpose,
            nowMs: regNowMs,
          });
          yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
            ...cur,
            pendingColdReservations: cur.pendingColdReservations.filter((id) => id !== coldReqId),
            newlyCreatedLeases: [
              ...cur.newlyCreatedLeases,
              { leaseId: registered.lease.leaseId, restoreState: "HOT_IDLE" as const },
            ],
          }));
          const verifiedDesc = yield* verifyAndHealWarmSlot(registered.slot, registered.lease, {
            ttlSeconds: validated.ttlSeconds,
            keepSimulator: options.keepSimulator,
            onRemoteLockWritten: ({ host, sshUser }) =>
              SynchronizedRef.update(rollbackStateRef, (cur) => ({
                ...cur,
                newlyCreatedLeases: cur.newlyCreatedLeases.map((entry) =>
                  entry.leaseId === registered.lease.leaseId ? { ...entry, host, sshUser } : entry,
                ),
              })),
          });
          descriptors.push(verifiedDesc);
          coldLaunchedCount += 1;
          events.push({
            schema: "v1",
            type: "READY",
            observedAt: yield* currentIsoTimestamp,
            slotId: verifiedDesc.slotId,
            agentId: verifiedDesc.agentId,
            envName: verifiedDesc.envName,
            platform: verifiedDesc.platform,
            selfCompute: false,
            preempted: false,
            descriptor: verifiedDesc,
            reason: "cold-launch",
          });
        }
      }

      if (descriptors.length < validated.min) {
        if (lastWarmHealFailure && descriptors.length === 0 && attemptedColdCount === 0) {
          return yield* Effect.fail(lastWarmHealFailure);
        }
        return yield* Effect.fail(new Fault({
          code: "POOL_CAPACITY_EXHAUSTED",
          message: `Acquired ${descriptors.length}/${validated.min} minimum required pool slot(s) within maxActiveVms=${validated.maxActiveVms}.`,
          retryAfterSeconds: 15,
          details: { acquired: descriptors.length, requestedMin: validated.min, maxActiveVms: validated.maxActiveVms },
        }));
      }

      const verifiedDescriptors = descriptors.map((d) => assertZeroKeyDescriptor(d));
      let descriptorOutPath: string | null = null;
      if (options.descriptorOut) {
        descriptorOutPath = yield* operations.validate(() => writeDescriptorFileAtomic(
          options.descriptorOut!,
          verifiedDescriptors.length === 1 ? verifiedDescriptors[0] : { schema: "cursor-use.pool.descriptors.v1", slots: verifiedDescriptors },
        ));
      }
      return { verifiedDescriptors, descriptorOutPath };
    }).pipe(
      Effect.onExit((exit) => {
        if (Exit.isSuccess(exit)) return Effect.void;
        const wasInterrupted = Exit.hasInterrupts(exit);
        const errOpt = Cause.findErrorOption(exit.cause);
        const keepPreemptDrainSignal =
          !wasInterrupted
          && Option.isSome(errOpt)
          && errOpt.value instanceof Fault
          && errOpt.value.code === "POOL_CAPACITY_EXHAUSTED";
        return Effect.uninterruptible(
          Effect.gen(function* () {
            const st = yield* SynchronizedRef.get(rollbackStateRef);
            for (const reqId of st.pendingColdReservations) {
              yield* Effect.ignore(poolStore.clearColdReservation(reqId, true));
            }
            const unpreemptIds = keepPreemptDrainSignal ? [] : st.preemptedLeaseIds;
            if (st.newlyCreatedLeases.length > 0) {
              yield* cleanupRemoteLeaseLocks(st.newlyCreatedLeases);
            }
            if (st.newlyCreatedLeases.length > 0 || unpreemptIds.length > 0) {
              yield* Effect.ignore(
                poolStore.rollbackFailedAcquireLeases(
                  st.newlyCreatedLeases,
                  undefined,
                  unpreemptIds,
                ),
              );
            }
          }),
        );
      }),
    );

    const { verifiedDescriptors, descriptorOutPath } = yield* runRemoteAllocation;

    let delegationInfo: DelegationPublicInfo | undefined;
    if (delegationSpec && verifiedDescriptors.length > 0) {
      const parentDesc = verifiedDescriptors.find((d) => !d.selfCompute) ?? verifiedDescriptors[0]!;
      const activeLeases = yield* poolStore.listActiveLeases(validated.ownerId);
      const parentLease = activeLeases.find((l) => l.agentId === parentDesc.agentId && l.slotId === parentDesc.slotId);
      const effectiveStateDir = poolStore.stateDir ?? defaultStateDir();
      const dlgStore = yield* resolvePoolDelegationStore(poolStore.stateDir);
      delegationInfo = yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const minted = yield* dlgStore.mint({
            endpoint: delegationSpec.endpoint,
            maxVms: delegationSpec.maxVms,
            allowedEnvs: delegationSpec.allowedEnvs,
            parentAgentId: parentDesc.agentId,
            parentLeaseId: parentLease?.leaseId,
            slidingTtlSeconds: delegationSpec.slidingTtlSeconds,
            parentTtlSeconds: validated.ttlSeconds,
          });
          yield* SynchronizedRef.update(rollbackStateRef, (cur) => ({
            ...cur,
            mintedDelegationId: minted.info.delegationId,
          }));
          const revokeMinted = Effect.gen(function* () {
            yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
            const st = yield* SynchronizedRef.get(rollbackStateRef);
            if (st.newlyCreatedLeases.length > 0) {
              yield* cleanupRemoteLeaseLocks(st.newlyCreatedLeases);
            }
            if (st.newlyCreatedLeases.length > 0 || st.preemptedLeaseIds.length > 0) {
              yield* Effect.ignore(
                poolStore.rollbackFailedAcquireLeases(st.newlyCreatedLeases, undefined, st.preemptedLeaseIds),
              );
            }
          });
          let effectiveEndpoint = delegationSpec.endpoint;
          if (parentDesc.host && !parentDesc.selfCompute) {
            if (effectiveEndpoint === "reverse") {
              const bridgeRes = yield* Effect.result(
                restore(
                  startReversePoolBridge({
                    stateDir: effectiveStateDir,
                    delegationId: minted.info.delegationId,
                    vmHost: parentDesc.host,
                    sshUser: parentDesc.sshUser,
                    agentId: parentDesc.agentId,
                  }),
                ).pipe(Effect.onInterrupt(() => revokeMinted)),
              );
              if (bridgeRes._tag === "Failure") {
                yield* revokeMinted;
                return yield* Effect.fail(bridgeRes.failure);
              }
              effectiveEndpoint = bridgeRes.success.endpoint;
              yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
            }
            const transport = yield* VmTransport;
            const injectRes = yield* Effect.result(
              restore(
                transport.sshExec({
                  host: parentDesc.host,
                  user: parentDesc.sshUser,
                  remoteCommand: buildPoolDelegationInjectScript({
                    rawToken: minted.rawToken,
                    endpoint: effectiveEndpoint,
                    ephemeralRoot: parentDesc.ephemeralRoot,
                  }),
                  connectTimeoutSeconds: 5,
                  timeoutSeconds: 20,
                }),
              ).pipe(Effect.onInterrupt(() => revokeMinted)),
            );
            if (injectRes._tag === "Failure" || injectRes.success.exitCode !== 0) {
              yield* revokeMinted;
              return yield* Effect.fail(
                new Fault({
                  code: "POOL_DELEGATION_INJECT_FAILED",
                  message: `Failed to inject delegated pool credentials into parent VM "${parentDesc.agentId}".`,
                }),
              );
            }
          }
          if (effectiveEndpoint !== delegationSpec.endpoint) {
            yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
          }
          if (!options.noAutoPin && parentDesc.host && !parentDesc.selfCompute) {
            yield* Effect.ignore(
              upsertDelegatedMasterPin({
                agentId: parentDesc.agentId,
                vmName: parentDesc.agentId,
                host: parentDesc.host,
                sshUser: parentDesc.sshUser,
                envName: parentDesc.envName,
                requestId: parentDesc.requestId,
                ttlSeconds: validated.ttlSeconds,
                maxHours: options.maxHours ?? 48,
                rolloverAfterSeconds: options.rolloverAfterSeconds,
                callerKeyLabel: options.callerKeyLabel,
                callerKeyTtlSeconds: options.callerKeyTtlSeconds,
                callerKeyHelper: options.callerKeyHelper,
                delegationEphemeralRoot: options.delegationEphemeralRoot ?? parentDesc.ephemeralRoot,
              }),
            );
          }
          return { ...minted.info, endpoint: effectiveEndpoint };
        }),
      );
    }

    for (const event of events) {
      if (event.reason === "warm-pool-pickup" || event.reason === "cold-launch" || event.reason === "local-self") {
        yield* emitLifecycleEventBestEffort(
          {
            eventType: "lease_acquire",
            agentId: event.agentId,
            slotId: event.slotId,
            requestId: event.descriptor?.requestId,
            vmName: event.descriptor?.host,
            details: { reason: event.reason, envName: event.envName },
          },
          poolStore.stateDir,
        );
      }
    }

    return {
      schema: "v1" as const,
      dryRun: false as const,
      envName: options.env,
      ownerId: validated.ownerId,
      priority: validated.priority,
      acquiredCount: verifiedDescriptors.length,
      warmedCount,
      coldLaunchedCount,
      preemptedLeaseIds,
      ...(descriptorOutPath ? { descriptorOutPath } : {}),
      slots: verifiedDescriptors,
      ...(options.exportDescriptor && verifiedDescriptors.length === 1 ? { descriptor: verifiedDescriptors[0] } : {}),
      ...(delegationInfo ? { delegation: delegationInfo } : {}),
      events,
    };
});

export function buildFencedWarmReleaseScript(leaseId: string, expEpoch: number): string {
  const safeLease = leaseId.replace(/[^a-zA-Z0-9._-]/g, "_");
  return [
    "set -e",
    "NOW_EPOCH=$(date +%s)",
    ...REMOTE_LOCK_GUARD_ACQUIRE_LINES,
    'if [ -f "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    '  CUR_EXP=$(sed -n \'s/.*"expiresAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ -n "$CUR_LEASE" ] && [ "$CUR_LEASE" != ${shellQuote(leaseId)} ] && [ -n "$CUR_EXP" ] && [ "$CUR_EXP" -gt "$NOW_EPOCH" ]; then`,
    `    ${REMOTE_LOCK_GUARD_RELEASE_LINE}`,
    "    printf 'LOCK_OWNED_BY_OTHER\\n'",
    "    exit 0",
    "  fi",
    '  rm -f "$HOME/.cursor-use/lock"',
    "fi",
    REMOTE_LOCK_GUARD_RELEASE_LINE,
    'if [ -e /tmp/.cursor-use-tainted ] || [ -L /tmp/.cursor-use-tainted ] || [ -e "$HOME/.cursor-use/tainted" ] || [ -L "$HOME/.cursor-use/tainted" ]; then',
    "  printf 'SLOT_TAINTED:marker\\n'",
    "  exit 0",
    "fi",
    'if [ "${CURSOR_USE_SKIP_PROC_HYGIENE:-0}" != "1" ]; then',
    '  if [ -d /proc ] && [ -e "/proc/$$/cwd" ]; then',
    "    for _pdir in /proc/[0-9]*; do",
    '      [ -O "$_pdir" ] || continue',
    '      _pid="${_pdir#/proc/}"',
    '      [ "$_pid" = "$$" ] || [ "$_pid" = "$PPID" ] && continue',
    '      _pcwd=$(readlink "$_pdir/cwd" 2>/dev/null || true)',
    '      _pcmd=$(tr "\\000" " " < "$_pdir/cmdline" 2>/dev/null || true)',
    '      case "$_pcmd" in',
    '        *cursor-use-lease*|*tailscale*|*cb_bridge*|*pod-daemon*|*anyrun*|*sshd*|*sccache*) continue ;;',
    "      esac",
    '      case "$_pcwd $_pcmd" in',
    '        *"$HOME/work/"*|*"/tmp/cursor-burst"*) kill -TERM "$_pid" 2>/dev/null || true ;;',
    "      esac",
    "    done",
    "  elif command -v ps >/dev/null 2>&1; then",
    '    ps -u "$(id -u)" -o pid=,command= 2>/dev/null | while read -r _pid _pcmd; do',
    '      [ -n "$_pid" ] || continue',
    '      [ "$_pid" = "$$" ] || [ "$_pid" = "$PPID" ] && continue',
    '      case "$_pcmd" in',
    '        *cursor-use-lease*|*tailscale*|*cb_bridge*|*pod-daemon*|*anyrun*|*sshd*|*sccache*) continue ;;',
    '        *"$HOME/work/"*|*"/tmp/cursor-burst"*) kill -TERM "$_pid" 2>/dev/null || true ;;',
    "      esac",
    "    done",
    "  fi",
    "fi",
    "rm -rf /tmp/cursor-burst /tmp/cursor-burst-* 2>/dev/null || true",
    'if [ -d "$HOME/work" ]; then',
    `  REL_DEST="$HOME/.cursor-use-released/${safeLease}-$NOW_EPOCH"`,
    '  for _entry in "$HOME/work"/* "$HOME/work"/.[!.]* "$HOME/work"/..?*; do',
    '    [ -e "$_entry" ] || [ -L "$_entry" ] || continue',
    '    if [ -d "$_entry" ] && [ ! -L "$_entry" ]; then',
    "      continue",
    "    fi",
    '    mkdir -p -m 0700 "$REL_DEST"',
    '    mv "$_entry" "$REL_DEST/" 2>/dev/null || true',
    "  done",
    "fi",
    'if [ -d "$HOME/.cursor-use-released" ]; then',
    '  ls -1dt "$HOME/.cursor-use-released"/* 2>/dev/null | tail -n +4 | while IFS= read -r _old; do',
    '    [ -n "$_old" ] && rm -rf "$_old" 2>/dev/null || true',
    "  done",
    "fi",
    '_MIN_ROOT_KB="${CURSOR_USE_MIN_FREE_KB:-5242880}"',
    '_ROOT_FREE_KB=$(df -Pk "$HOME" 2>/dev/null | awk \'NR==2 {print $4}\' || true)',
    'case "$_ROOT_FREE_KB" in',
    '  ""|*[!0-9]*) ;;',
    '  *) if [ "$_ROOT_FREE_KB" -lt "$_MIN_ROOT_KB" ]; then printf \'SLOT_TAINTED:low-disk\\n\'; exit 0; fi ;;',
    "esac",
    "if [ -d /dev/shm ]; then",
    '  _MIN_SHM_KB="${CURSOR_USE_MIN_SHM_KB:-262144}"',
    '  _SHM_FREE_KB=$(df -Pk /dev/shm 2>/dev/null | awk \'NR==2 {print $4}\' || true)',
    '  case "$_SHM_FREE_KB" in',
    '    ""|*[!0-9]*) ;;',
    '    *) if [ "$_SHM_FREE_KB" -lt "$_MIN_SHM_KB" ]; then printf \'SLOT_TAINTED:low-shm\\n\'; exit 0; fi ;;',
    "  esac",
    "fi",
    "if [ -f /tmp/cursor-use-lease.expires ] && [ ! -L /tmp/cursor-use-lease.expires ]; then",
    "  OLD_EXP=$(tr -dc '0-9' < /tmp/cursor-use-lease.expires 2>/dev/null || true)",
    '  if [ -n "$OLD_EXP" ] && [ "$OLD_EXP" -gt "$NOW_EPOCH" ]; then',
    '    TMP_HOLD=$(mktemp /tmp/cursor-use-lease.expires.tmp.XXXXXX)',
    '    chmod 0600 "$TMP_HOLD"',
    `    printf '%s\\n' "${expEpoch}" > "$TMP_HOLD"`,
    '    mv -f "$TMP_HOLD" /tmp/cursor-use-lease.expires',
    "    printf 'HOLD_CONFIRMED\\n'",
    "    exit 0",
    "  fi",
    "fi",
    "printf 'HOLD_MISSING\\n'",
  ].join("\n");
}

export type PoolReleaseResult = {
  readonly schema: "v1";
  readonly releasedCount: number;
  readonly selfProtected: boolean;
  readonly archivedCount: number;
  readonly keepWarmSeconds?: number | undefined;
  readonly revokedDelegationIds?: ReadonlyArray<string> | undefined;
  readonly cascadeReleasedChildCount?: number | undefined;
  readonly items: ReadonlyArray<{
    readonly slotId: string;
    readonly agentId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly action: string;
    readonly archived: boolean;
    readonly keepWarmSeconds?: number | undefined;
  }>;
};

export const poolRelease: (options: {
  readonly slotId?: string | undefined;
  readonly agentId?: string | undefined;
  readonly leaseId?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly keepWarm?: string | number | undefined;
  readonly archive?: boolean | undefined;
  readonly saveBundleDir?: string | undefined;
  readonly savePatchDir?: string | undefined;
  readonly allowDirty?: boolean | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly selfOptions?: { readonly cursorOptExists?: boolean; readonly persistJsonPath?: string } | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}) => Effect.Effect<PoolReleaseResult, Fault, PoolStore | PoolRuntimeEnv> = Effect.fn("pool.release")(function* (
  options,
) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (!options.__bypassDelegationProxy && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const token = creds.token;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      const remoteData = yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token,
        method: "release",
        params: {
          ...(options.slotId ? { slotId: options.slotId } : {}),
          ...(options.agentId ? { agentId: options.agentId } : {}),
          ...(options.leaseId ? { leaseId: options.leaseId } : {}),
          ...(options.ownerId ? { ownerId: options.ownerId } : {}),
          ...(options.keepWarm !== undefined ? { keepWarm: options.keepWarm } : {}),
          ...(options.archive !== undefined ? { archive: options.archive } : {}),
        },
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir))
          : undefined,
      });
      return remoteData as PoolReleaseResult;
    }

    const poolStore = yield* PoolStore;
    const transport = yield* VmTransport;
    const explicitKeepWarmSeconds = yield* operations.validate(() => {
      assertInput(
        Boolean(options.slotId || options.agentId || options.leaseId || options.ownerId),
        "Provide at least one selector (--slot-id, --agent-id, --lease-id, or --owner-id) for `pool release`.",
      );
      if (options.keepWarm === undefined) return undefined;
      return parsePoolDurationSeconds(options.keepWarm, DEFAULT_POOL_KEEP_WARM_SECONDS, "--keep-warm");
    });

    const selfInfo = detectCloudSandboxSelf(options.selfEnv, options.selfOptions);
    if (options.slotId === "slot-0") {
      return {
        schema: "v1" as const,
        releasedCount: 1,
        selfProtected: true,
        archivedCount: 0,
        ...(explicitKeepWarmSeconds !== undefined ? { keepWarmSeconds: explicitKeepWarmSeconds } : {}),
        items: [{ slotId: "slot-0", action: "noop-local-self", archived: false }],
      };
    }

    if (options.archive && selfInfo.inCloudSandbox && !selfInfo.identityVerified) {
      return yield* Effect.fail(new Fault({
        code: "POOL_SELF_IDENTITY_UNKNOWN",
        message: "Running inside a Cloud VM without a verified CURSOR_AGENT_ID; refusing `pool release --archive` to prevent self-archiving.",
      }));
    }

    const nowMs = yield* Clock.currentTimeMillis;
    const selectedRows = yield* poolStore.selectLeasesForRelease({
      slotId: options.slotId,
      agentId: options.agentId,
      leaseId: options.leaseId,
      ownerId: options.ownerId,
      excludeSelfAgentId: selfInfo.inCloudSandbox ? selfInfo.agentId : undefined,
      protectArchiveForSelf: Boolean(options.archive),
      nowMs,
    });

    const items: Array<{
      readonly slotId: string;
      readonly agentId: string;
      readonly leaseId: string;
      readonly action: string;
      readonly archived: boolean;
      readonly keepWarmSeconds: number;
    }> = [];
    const failures: Array<{ readonly slotId: string; readonly agentId: string; readonly error: string }> = [];
    let archivedCount = 0;
    const nowSec = Math.floor(nowMs / 1000);

    for (const { lease, slot } of selectedRows) {
      const effectiveKeepWarm = explicitKeepWarmSeconds ?? lease.keepWarmSeconds;
      const downHooks = {
        cascadeRevokeParent: ({ parentAgentId, stateDir }: { readonly parentAgentId: string; readonly stateDir: string }) =>
          cascadeRevokeDelegationsForParent({ parentAgentId, stateDir }),
      };
      if (options.archive) {
        const claim = yield* poolStore.beginLeaseTeardown({ leaseId: lease.leaseId });
        if (!claim.claimed) {
          continue;
        }
        if (slot.host) {
          const precheck = yield* Effect.result(transport.sshExec({
            host: slot.host,
            user: slot.sshUser,
            remoteCommand: buildFencedTeardownPrecheckScript(lease.leaseId),
            connectTimeoutSeconds: 4,
            timeoutSeconds: 8,
          }));
          if (precheck._tag === "Success" && precheck.success.stdout.includes("LOCK_OWNED_BY_OTHER")) {
            yield* poolStore.abortLeaseTeardown({
              leaseId: lease.leaseId,
              restoreExpiresAtMs: claim.previousExpiresAtMs!,
            });
            failures.push({
              slotId: slot.slotId,
              agentId: slot.agentId,
              error: "Remote slot lock is owned by a newer active lease; refusing to archive replacement owner.",
            });
            continue;
          }
        }
        const downRes = yield* Effect.result(vmDownCore({
          agentId: slot.agentId,
          archive: true,
          saveBundleDir: options.saveBundleDir,
          savePatchDir: options.savePatchDir,
          allowDirty: options.allowDirty ?? (!options.saveBundleDir && !options.savePatchDir),
        }, downHooks));
        if (downRes._tag === "Failure") {
          yield* poolStore.abortLeaseTeardown({
            leaseId: lease.leaseId,
            restoreExpiresAtMs: claim.previousExpiresAtMs!,
          });
          failures.push({ slotId: slot.slotId, agentId: slot.agentId, error: downRes.failure.message });
          continue;
        }
        yield* poolStore.finalizeLeaseRelease({
          leaseId: lease.leaseId,
          nextSlotState: "ARCHIVED",
          reason: "archived",
        });
        archivedCount += 1;
        items.push({
          slotId: slot.slotId,
          agentId: slot.agentId,
          leaseId: lease.leaseId,
          action: "archived",
          archived: true,
          keepWarmSeconds: 0,
        });
        continue;
      }
      if (effectiveKeepWarm === 0) {
        const claim = yield* poolStore.beginLeaseTeardown({ leaseId: lease.leaseId });
        if (!claim.claimed) {
          continue;
        }
        if (slot.host) {
          const precheck = yield* Effect.result(transport.sshExec({
            host: slot.host,
            user: slot.sshUser,
            remoteCommand: buildFencedTeardownPrecheckScript(lease.leaseId),
            connectTimeoutSeconds: 4,
            timeoutSeconds: 8,
          }));
          if (precheck._tag === "Success" && precheck.success.stdout.includes("LOCK_OWNED_BY_OTHER")) {
            yield* poolStore.abortLeaseTeardown({
              leaseId: lease.leaseId,
              restoreExpiresAtMs: claim.previousExpiresAtMs!,
            });
            failures.push({
              slotId: slot.slotId,
              agentId: slot.agentId,
              error: "Remote slot lock is owned by a newer active lease; refusing to tear down replacement owner.",
            });
            continue;
          }
        }
        const downRes = yield* Effect.result(vmDownCore({
          agentId: slot.agentId,
          archive: false,
          saveBundleDir: options.saveBundleDir,
          savePatchDir: options.savePatchDir,
          allowDirty: options.allowDirty,
          preResolvedTarget: {
            agentId: slot.agentId,
            ...(slot.vmName ? { vmName: slot.vmName } : {}),
            ...(slot.host ? { host: slot.host } : {}),
            sshUser: slot.sshUser,
            sshReachable: Boolean(slot.host),
            syncDriver: slot.syncDriver,
            leased: true,
            remainingSeconds: 0,
            target: slot.envName,
            environmentName: slot.envName,
          },
        }, downHooks));
        if (downRes._tag === "Failure" && !options.allowDirty) {
          yield* poolStore.abortLeaseTeardown({
            leaseId: lease.leaseId,
            restoreExpiresAtMs: claim.previousExpiresAtMs!,
          });
          failures.push({ slotId: slot.slotId, agentId: slot.agentId, error: downRes.failure.message });
          continue;
        }
        yield* poolStore.finalizeLeaseRelease({
          leaseId: lease.leaseId,
          nextSlotState: "FROZEN",
          reason: downRes._tag === "Failure" ? "quarantined" : "released",
          ...(slot.vmLeaseExpiresAtMs !== undefined ? { vmLeaseExpiresAtMs: nowMs } : {}),
        });
        items.push({
          slotId: slot.slotId,
          agentId: slot.agentId,
          leaseId: lease.leaseId,
          action: "warm-sleep",
          archived: false,
          keepWarmSeconds: 0,
        });
        continue;
      }
      // effectiveKeepWarm > 0: keep active lease unclaimable until fenced remote cleanup succeeds
      let holdConfirmed = false;
      const expEpoch = nowSec + effectiveKeepWarm;
      if (slot.host) {
        const sshRes = yield* Effect.result(transport.sshExec({
          host: slot.host,
          user: slot.sshUser,
          remoteCommand: buildFencedWarmReleaseScript(lease.leaseId, expEpoch),
          connectTimeoutSeconds: 4,
          timeoutSeconds: 10,
        }));
        if (sshRes._tag === "Failure" || sshRes.success.exitCode !== 0) {
          const errMsg = sshRes._tag === "Failure"
            ? sshRes.failure.message
            : (sshRes.success.stderr.trim() || `SSH exit code ${sshRes.success.exitCode}`);
          failures.push({ slotId: slot.slotId, agentId: slot.agentId, error: errMsg });
          continue;
        }
        if (sshRes.success.stdout.includes("LOCK_OWNED_BY_OTHER")) {
          failures.push({
            slotId: slot.slotId,
            agentId: slot.agentId,
            error: "Remote slot lock is owned by a newer active lease; refusing to clobber replacement owner.",
          });
          continue;
        }
        if (sshRes.success.stdout.includes("SLOT_TAINTED")) {
          const claim = yield* poolStore.beginLeaseTeardown({ leaseId: lease.leaseId });
          if (!claim.claimed) {
            continue;
          }
          yield* Effect.ignore(vmDownCore({
            agentId: slot.agentId,
            archive: true,
            allowDirty: true,
          }, downHooks));
          yield* poolStore.finalizeLeaseRelease({
            leaseId: lease.leaseId,
            nextSlotState: "ARCHIVED",
            reason: "hygiene-tainted",
          });
          archivedCount += 1;
          items.push({
            slotId: slot.slotId,
            agentId: slot.agentId,
            leaseId: lease.leaseId,
            action: "archived-tainted",
            archived: true,
            keepWarmSeconds: 0,
          });
          continue;
        }
        holdConfirmed = sshRes.success.stdout.includes("HOLD_CONFIRMED");
      }
      const nextState: PoolSlotState = holdConfirmed ? "IDLE_WARM" : "HOT_IDLE";
      const actionLabel = slot.platform === "macos"
        ? (holdConfirmed ? "idle-warm-hold" : "hot-idle-unconfirmed-hold")
        : (holdConfirmed ? "hot-idle-warm" : "hot-idle-unconfirmed-hold");
      const releaseVmLeaseExpiresAtMs = slot.host ? (holdConfirmed ? expEpoch * 1000 : nowMs) : undefined;
      yield* poolStore.finalizeLeaseRelease({
        leaseId: lease.leaseId,
        nextSlotState: nextState,
        reason: "keep-warm",
        ...(releaseVmLeaseExpiresAtMs !== undefined ? { vmLeaseExpiresAtMs: releaseVmLeaseExpiresAtMs } : {}),
      });
      items.push({
        slotId: slot.slotId,
        agentId: slot.agentId,
        leaseId: lease.leaseId,
        action: actionLabel,
        archived: false,
        keepWarmSeconds: effectiveKeepWarm,
      });
    }

    if (failures.length > 0) {
      return yield* Effect.fail(new Fault({
        code: "POOL_RELEASE_FAILED",
        message: `Failed to confirm remote release on ${failures.length} pool slot(s); unconfirmed leases remain active for retry.`,
        details: { releasedCount: items.length, archivedCount, items, failures },
      }));
    }

    const revokedDelegationIds: string[] = [];
    let cascadeReleasedChildCount = 0;
    const parentPairs: Array<{ parentAgentId?: string | undefined; parentLeaseId?: string | undefined }> = selectedRows.map(({ lease, slot }) => ({
      parentAgentId: slot.agentId,
      parentLeaseId: lease.leaseId,
    }));
    if (options.agentId && !options.leaseId && !options.ownerId && !parentPairs.some((p) => p.parentAgentId === options.agentId)) {
      parentPairs.push({ parentAgentId: options.agentId });
    }
    for (const pair of parentPairs) {
      const cascaded = yield* cascadeRevokeDelegationsForParent({
        parentAgentId: pair.parentAgentId,
        parentLeaseId: pair.parentLeaseId,
        stateDir: poolStore.stateDir ?? defaultStateDir(),
      });
      revokedDelegationIds.push(...cascaded.revokedDelegationIds);
      cascadeReleasedChildCount += cascaded.releasedChildCount;
    }

    return {
      schema: "v1" as const,
      releasedCount: items.length,
      selfProtected: Boolean(selfInfo.inCloudSandbox && options.archive),
      archivedCount,
      keepWarmSeconds: explicitKeepWarmSeconds ?? (items[0]?.keepWarmSeconds ?? DEFAULT_POOL_KEEP_WARM_SECONDS),
      ...(revokedDelegationIds.length > 0 ? { revokedDelegationIds } : {}),
      ...(cascadeReleasedChildCount > 0 ? { cascadeReleasedChildCount } : {}),
      items,
    };
});

export const poolStatus: (options?: {
  readonly env?: string | undefined;
  readonly state?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly syncLive?: boolean | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}) => Effect.Effect<any, Fault, PoolStore | PoolRuntimeEnv> = Effect.fn("pool.status")(function* (options = {}) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (!options.__bypassDelegationProxy && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const token = creds.token;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      return yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token,
        method: "status",
        params: {
          ...(options.env ? { env: options.env } : {}),
          ...(options.state ? { state: options.state } : {}),
        },
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir))
          : undefined,
      });
    }

    const poolStore = yield* PoolStore;
    const stateFilter = yield* operations.validate(() => {
      if (options.state === undefined) return undefined;
      assertInput(
        (POOL_SLOT_STATES as ReadonlyArray<string>).includes(options.state),
        `--state must be one of: ${POOL_SLOT_STATES.join(", ")}.`,
      );
      return options.state as PoolSlotState;
    });
    if (options.syncLive !== false) {
      yield* syncDiscoveredVmsToPool(options.env);
    }
    const nowMs = yield* Clock.currentTimeMillis;
    const allSlots = yield* poolStore.listSlots({ nowMs });
    const slotById = new Map(allSlots.map((s) => [s.slotId, s]));
    const slots = allSlots.filter((s) =>
      (!options.env || s.envName === options.env)
      && (!stateFilter || s.state === stateFilter),
    );
    const scopedSlotIds = new Set(slots.map((s) => s.slotId));
    const hasSlotScopeFilter = options.env !== undefined || stateFilter !== undefined;
    const rawActiveLeases = yield* poolStore.listActiveLeases(options.ownerId, nowMs);
    const activeLeases = hasSlotScopeFilter
      ? rawActiveLeases.filter((l) => scopedSlotIds.has(l.slotId))
      : rawActiveLeases;
    const nowIso = new Date(nowMs).toISOString();
    const events: PoolLifecycleEvent[] = activeLeases.map((l) => ({
      schema: "v1",
      type: l.preempted ? "DRAINING" : "HEARTBEAT",
      observedAt: nowIso,
      slotId: l.slotId,
      agentId: l.agentId,
      envName: l.descriptor?.envName ?? slotById.get(l.slotId)?.envName ?? options.env ?? "unknown",
      platform: l.descriptor?.platform ?? slotById.get(l.slotId)?.platform ?? "linux",
      selfCompute: false,
      preempted: l.preempted,
      ...(l.descriptor ? { descriptor: l.descriptor } : {}),
      ...(l.preempted ? { reason: "preempted-by-high-priority" } : {}),
    }));
    return {
      schema: "v1" as const,
      observedAt: nowIso,
      totalSlots: slots.length,
      activeLeaseCount: activeLeases.length,
      preemptedLeaseCount: activeLeases.filter((l) => l.preempted).length,
      slots,
      activeLeases,
      events,
    };
});

export const DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS = 79_200;

export function buildPoolLeaseExpiresStampScript(expiresEpoch: number): string {
  return [
    "set -e",
    "umask 077",
    'if [ -L /tmp/cursor-use-lease.expires ]; then echo "refusing symlink" >&2; exit 2; fi',
    "TMP=$(mktemp /tmp/cursor-use-lease.expires.tmp.XXXXXX)",
    "chmod 0600 \"$TMP\"",
    `printf '%s\\n' ${expiresEpoch} > \"$TMP\"`,
    'mv -f "$TMP" /tmp/cursor-use-lease.expires',
  ].join("\n");
}

function recommendRolloverThreshold(explicit?: number): number {
  if (explicit !== undefined) return explicit;
  return Option.getOrElse(
    readCursorUseEnvSync().recommendRolloverAfterSeconds,
    () => DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS,
  );
}

export type PoolRenewResult = {
  readonly leaseId: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly purpose?: string | undefined;
  readonly expiresAt: string;
  readonly expiresAtEpoch: number;
  readonly ttlSeconds: number;
  readonly preempted: boolean;
  readonly runAgeSeconds: number;
  readonly rolloverRecommended: boolean;
  readonly reason?: "tier_preempted_by_high" | undefined;
};

export const poolRenew: (options: {
  readonly slotId?: string | undefined;
  readonly agentId?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly leaseId?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly purpose?: string | undefined;
  readonly recommendRolloverAfterSeconds?: number | undefined;
  readonly enforceDelegatedOwner?: boolean | undefined;
  readonly nowMs?: number | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}) => Effect.Effect<PoolRenewResult, Fault, PoolStore | PoolRuntimeEnv> = Effect.fn("pool.renew")(function* (
  options,
) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (!options.__bypassDelegationProxy && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      const remote = yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token: creds.token,
        method: "renew",
        params: {
          ...(options.slotId ? { slotId: options.slotId } : {}),
          ...(options.agentId ? { agentId: options.agentId } : {}),
          ...(options.ownerId ? { ownerId: options.ownerId } : {}),
          ...(options.leaseId ? { leaseId: options.leaseId } : {}),
          ...(options.ttlSeconds !== undefined ? { ttlSeconds: options.ttlSeconds } : {}),
          ...(options.purpose !== undefined ? { purpose: options.purpose } : {}),
          ...(options.recommendRolloverAfterSeconds !== undefined
            ? { recommendRolloverAfterSeconds: options.recommendRolloverAfterSeconds }
            : {}),
        },
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir, { nowMs: options.nowMs }))
          : undefined,
      });
      return remote as PoolRenewResult;
    }

    const poolStore = yield* PoolStore;
    const nowMs = options.nowMs ?? (yield* Clock.currentTimeMillis);
    const nowEpoch = Math.floor(nowMs / 1000);
    const requestedTtl = options.ttlSeconds ?? DEFAULT_POOL_LEASE_TTL_SECONDS;
    yield* operations.validate(() => {
      assertInput(
        options.slotId !== undefined || options.agentId !== undefined || options.ownerId !== undefined || options.leaseId !== undefined,
        "pool renew requires --slot-id, --agent-id, --owner-id, or --lease-id.",
      );
      assertInput(Number.isInteger(requestedTtl) && requestedTtl >= 60 && requestedTtl <= 86_400, "--ttl must be 60..86400 seconds.");
    });

    const preview = yield* poolStore.listActiveLeases(options.enforceDelegatedOwner ? options.ownerId : undefined, nowMs);
    const hinted = preview.find((lease) =>
      (options.leaseId === undefined || lease.leaseId === options.leaseId)
      && (options.slotId === undefined || lease.slotId === options.slotId)
      && (options.agentId === undefined || lease.agentId === options.agentId)
      && (options.ownerId === undefined || lease.ownerId === options.ownerId),
    );
    let startedAtEpoch: number | undefined;
    const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
    if (receiptOpt._tag === "Some" && hinted) {
      const receipts = yield* Effect.orElseSucceed(receiptOpt.value.list(), () => [] as const);
      const match = receipts.find((receipt) => receipt.agentId === hinted.agentId && receipt.vm?.startedAtEpoch);
      if (match?.vm?.startedAtEpoch && match.vm.startedAtEpoch > 0) startedAtEpoch = Math.floor(match.vm.startedAtEpoch);
    }
    const slots = yield* poolStore.listSlots({ nowMs });
    const slot = hinted ? slots.find((item) => item.slotId === hinted.slotId) : undefined;
    if (startedAtEpoch === undefined && slot?.host) {
      const transportOpt = yield* Effect.serviceOption(VmTransport);
      if (transportOpt._tag === "Some") {
        const probed = yield* Effect.result(transportOpt.value.sshExec({
          host: slot.host,
          user: slot.sshUser,
          remoteCommand: 'if [ -f /tmp/cursor-use-lease.json ] && [ ! -L /tmp/cursor-use-lease.json ]; then sed -n \'s/.*"startedAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' /tmp/cursor-use-lease.json | head -n 1; fi',
          connectTimeoutSeconds: 4,
          timeoutSeconds: 8,
        }));
        if (probed._tag === "Success" && probed.success.exitCode === 0) {
          const parsed = Number.parseInt(probed.success.stdout.trim(), 10);
          if (Number.isInteger(parsed) && parsed > 0) startedAtEpoch = parsed;
        }
      }
    }
    const runAgeSeconds = startedAtEpoch !== undefined ? Math.max(0, nowEpoch - startedAtEpoch) : 0;
    let ttlSeconds = requestedTtl;
    if (startedAtEpoch !== undefined) {
      const maxRemaining = VM_MAX_RUN_HARD_TIMEOUT_SECONDS - runAgeSeconds;
      ttlSeconds = maxRemaining > 0 ? Math.min(requestedTtl, maxRemaining) : 1;
    }
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const renewed = yield* poolStore.renewLease({
          slotId: options.slotId,
          agentId: options.agentId,
          ownerId: options.ownerId,
          leaseId: options.leaseId,
          ttlSeconds,
          purpose: options.purpose,
          enforceDelegatedOwner: options.enforceDelegatedOwner,
          nowMs,
        });
        const expiresAtEpoch = Math.floor(renewed.lease.expiresAtMs / 1000);
        if (renewed.slot.host) {
          const transportOpt = yield* Effect.serviceOption(VmTransport);
          if (transportOpt._tag === "Some") {
            yield* Effect.ignore(
              restore(
                transportOpt.value.sshExec({
                  host: renewed.slot.host,
                  user: renewed.slot.sshUser,
                  remoteCommand: buildPoolLeaseExpiresStampScript(expiresAtEpoch),
                  connectTimeoutSeconds: 4,
                  timeoutSeconds: 8,
                }),
              ),
            );
          }
        }
        const threshold = recommendRolloverThreshold(options.recommendRolloverAfterSeconds);
        const result: PoolRenewResult = {
          leaseId: renewed.lease.leaseId,
          slotId: renewed.lease.slotId,
          agentId: renewed.lease.agentId,
          ...(renewed.lease.purpose ? { purpose: renewed.lease.purpose } : {}),
          expiresAt: formatIsoTimestamp(renewed.lease.expiresAtMs),
          expiresAtEpoch,
          ttlSeconds,
          preempted: renewed.lease.preempted,
          runAgeSeconds,
          rolloverRecommended: runAgeSeconds >= threshold,
          ...(renewed.lease.preempted ? { reason: "tier_preempted_by_high" as const } : {}),
        };
        yield* emitLifecycleEventBestEffort(
          {
            eventType: "lease_renew",
            createdAtMs: nowMs,
            agentId: result.agentId,
            slotId: result.slotId,
            leaseId: result.leaseId,
            requestId: renewed.lease.requestId,
            details: {
              ttlSeconds,
              expiresAtEpoch,
              runAgeSeconds,
              rolloverRecommended: result.rolloverRecommended,
              preempted: result.preempted,
            },
          },
          poolStore.stateDir,
        );
        return result;
      }),
    );
});

export const poolHeartbeat: (options?: {
  readonly pid?: number | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}) => Effect.Effect<unknown, Fault, PoolRuntimeEnv> = Effect.fn("pool.heartbeat")(function* (options = {}) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (!options.__bypassDelegationProxy && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      return yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token: creds.token,
        method: "heartbeat",
        params: options.pid !== undefined ? { pid: options.pid } : {},
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir))
          : undefined,
      });
    }
    yield* emitLifecycleEventBestEffort({
      eventType: "liveness_intent",
      details: { state: "heartbeat", ...(options.pid !== undefined ? { pid: options.pid } : {}), local: true },
    });
    return { schema: "v1" as const, renewed: false, local: true, ...(options.pid !== undefined ? { pid: options.pid } : {}) };
});

function releaseWarmChildRemoteLocks(
  released: ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }>,
  nowMs: number,
) {
  return Effect.gen(function* () {
    const transportOpt = yield* Effect.serviceOption(VmTransport);
    if (transportOpt._tag !== "Some") return;
    const expEpoch = Math.floor(nowMs / 1000) + DEFAULT_POOL_KEEP_WARM_SECONDS;
    for (const item of released) {
      if (!item.slot.host) continue;
      yield* Effect.ignore(transportOpt.value.sshExec({
        host: item.slot.host,
        user: item.slot.sshUser,
        remoteCommand: buildFencedWarmReleaseScript(item.lease.leaseId, expEpoch),
        connectTimeoutSeconds: 4,
        timeoutSeconds: 10,
      }));
    }
  });
}

export const poolComplete: (options?: {
  readonly pid?: number | undefined;
  readonly delegationId?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly parentAgentId?: string | undefined;
  readonly stateDir?: string | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}) => Effect.Effect<{
  readonly schema: "v1";
  readonly completed: true;
  readonly releasedChildCount: number;
  readonly revokedDelegationIds: ReadonlyArray<string>;
  readonly unpinned: boolean;
}, Fault, PoolRuntimeEnv> = Effect.fn("pool.complete")(function* (options = {}) {
    const proxyEnv = options.selfEnv ?? process.env;
    if (!options.__bypassDelegationProxy && !options.delegationId && isDelegationProxyEnvActive(proxyEnv)) {
      const creds = readActiveDelegationCredentials(proxyEnv)!;
      const endpoint = creds.endpoint;
      const localStateDir = endpoint.startsWith("local://") ? endpoint.slice("local://".length) : undefined;
      const remote = yield* callDelegatedPoolRpc<PoolRuntimeEnv>({
        endpoint,
        token: creds.token,
        method: "complete",
        params: options.pid !== undefined ? { pid: options.pid } : {},
        rpcTransport: options.__rpcTransport,
        localHandler: localStateDir
          ? (rawJson) => handlePoolRpcRequest(rawJson, buildPoolServeDeps(localStateDir))
          : undefined,
      });
      return remote as {
        schema: "v1";
        completed: true;
        releasedChildCount: number;
        revokedDelegationIds: ReadonlyArray<string>;
        unpinned: boolean;
      };
    }

    const poolStoreOpt = yield* Effect.serviceOption(PoolStore);
    const effectiveStateDir = options.stateDir
      ?? (poolStoreOpt._tag === "Some" ? poolStoreOpt.value.stateDir : undefined)
      ?? defaultStateDir();
    const poolStore = poolStoreOpt._tag === "Some" ? poolStoreOpt.value : makePoolStore(effectiveStateDir);
    const traceFallbackDir = options.stateDir ?? poolStore.stateDir;
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const nowMs = yield* Clock.currentTimeMillis;
        yield* emitLifecycleEventBestEffort(
          {
            eventType: "liveness_intent",
            createdAtMs: nowMs,
            delegationId: options.delegationId,
            agentId: options.parentAgentId,
            details: { state: "complete", ...(options.pid !== undefined ? { pid: options.pid } : {}) },
          },
          traceFallbackDir,
        );

        const dlgStore = yield* resolvePoolDelegationStore(traceFallbackDir);
        const allMatchingDelegations = (options.delegationId || options.parentAgentId)
          ? yield* Effect.orElseSucceed(
              dlgStore.listActiveForParent({
                parentAgentId: options.parentAgentId,
                delegationId: options.delegationId,
                includeExpired: true,
                includeRevoked: true,
              }),
              () => [],
            )
          : [];
        const bridgeIds = new Set<string>();
        if (options.delegationId) bridgeIds.add(options.delegationId);
        for (const row of allMatchingDelegations) bridgeIds.add(row.delegationId);
        for (const bridgeId of bridgeIds) stopReversePoolBridge(dlgStore.stateDir, bridgeId);
        // Revoke delegations BEFORE scanning/releasing child leases so any concurrent in-flight
        // acquire observes `revoked_at_ms !== null` and rolls back instead of leaving an orphan lease.
        const revoked = options.delegationId || options.parentAgentId
          ? yield* dlgStore.revokeForParent({
              delegationId: options.delegationId,
              parentAgentId: options.parentAgentId,
              nowMs,
            })
          : [];

        const targetOwnerIds = new Set<string>();
        if (options.ownerId) targetOwnerIds.add(options.ownerId);
        for (const row of revoked) targetOwnerIds.add(row.ownerId);
        for (const row of allMatchingDelegations) targetOwnerIds.add(row.ownerId);

        const releasedItemsMut: Array<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }> = [];
        for (const childOwnerId of targetOwnerIds) {
          const batch = yield* poolStore.releaseLeases({
            ownerId: childOwnerId,
            nextSlotState: "HOT_IDLE",
            reason: "workload-complete",
            nowMs,
          });
          releasedItemsMut.push(...batch);
        }
        const releasedItems: ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }> = releasedItemsMut;
        const releasedChildCount = releasedItems.length;
        if (releasedItems.length > 0) {
          yield* emitLifecycleEventBestEffort(
            {
              eventType: "cascade_reap",
              createdAtMs: nowMs,
              delegationId: options.delegationId ?? revoked[0]?.delegationId,
              agentId: options.parentAgentId,
              details: {
                releasedChildCount,
                leaseIds: releasedItems.map((item) => item.lease.leaseId),
                reason: "workload-complete",
              },
            },
            traceFallbackDir,
          );
        }

        let unpinned = false;
        let pinRemoteClear: { readonly host: string; readonly sshUser: string } | undefined;
        if (options.parentAgentId) {
          const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
          if (receiptOpt._tag === "Some") {
            const pin = yield* Effect.orElseSucceed(receiptOpt.value.getPin(options.parentAgentId), () => undefined);
            if (pin) {
              revokePinCallerKeys(pin);
              if (pin.host && pin.sshUser) {
                pinRemoteClear = { host: pin.host, sshUser: pin.sshUser };
              }
            }
            const unpinnedRows = yield* receiptOpt.value.unpin({
              agentId: options.parentAgentId,
              reason: "workload-complete",
            });
            unpinned = unpinnedRows.length > 0;
          }
        }

        if (releasedChildCount === 0 && (revoked.length > 0 || unpinned)) {
          yield* emitLifecycleEventBestEffort(
            {
              eventType: "cascade_reap",
              createdAtMs: nowMs,
              delegationId: options.delegationId ?? revoked[0]?.delegationId,
              agentId: options.parentAgentId,
              details: {
                releasedChildCount: 0,
                reason: "workload-complete",
                ...(options.pid !== undefined ? { pid: options.pid } : {}),
              },
            },
            traceFallbackDir,
          );
        }

        if (releasedItems.length > 0) {
          yield* Effect.ignore(restore(releaseWarmChildRemoteLocks(releasedItems, nowMs)));
        }
        if (pinRemoteClear) {
          const transportOpt = yield* Effect.serviceOption(VmTransport);
          if (transportOpt._tag === "Some") {
            yield* Effect.ignore(
              restore(
                transportOpt.value.sshExec({
                  host: pinRemoteClear.host,
                  user: pinRemoteClear.sshUser,
                  remoteCommand: "rm -f /tmp/cursor-use-lease.expires",
                  connectTimeoutSeconds: 4,
                  timeoutSeconds: 8,
                }),
              ),
            );
          }
        }

        return {
          schema: "v1" as const,
          completed: true as const,
          releasedChildCount,
          revokedDelegationIds: revoked.map((row) => row.delegationId),
          unpinned,
        };
      }),
    );
});

export function cascadeRevokeDelegationsForParent(input: {
  readonly parentAgentId?: string | undefined;
  readonly parentLeaseId?: string | undefined;
  readonly delegationId?: string | undefined;
  readonly stateDir?: string | undefined;
  readonly keepWarm?: string | number | undefined;
  readonly nowMs?: number | undefined;
}): Effect.Effect<{
  readonly revokedDelegationIds: ReadonlyArray<string>;
  readonly releasedChildCount: number;
}, never, PoolRuntimeEnv> {
  return Effect.gen(function* () {
    if (!input.parentAgentId && !input.parentLeaseId && !input.delegationId) {
      return { revokedDelegationIds: [], releasedChildCount: 0 };
    }
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const poolStoreOpt = yield* Effect.serviceOption(PoolStore);
        const traceFallbackDir = input.stateDir
          ?? (poolStoreOpt._tag === "Some" ? poolStoreOpt.value.stateDir : undefined);
        const dlgStore = yield* resolvePoolDelegationStore(traceFallbackDir);
        const revokedRes = yield* Effect.result(
          dlgStore.revokeForParent({
            parentAgentId: input.parentAgentId,
            parentLeaseId: input.parentLeaseId,
            delegationId: input.delegationId,
            nowMs: input.nowMs,
          }),
        );
        if (revokedRes._tag === "Failure" || revokedRes.success.length === 0) {
          return { revokedDelegationIds: [], releasedChildCount: 0 };
        }
        const revokedDelegationIds = revokedRes.success.map((r) => r.delegationId);
        const poolStore = poolStoreOpt._tag === "Some"
          ? poolStoreOpt.value
          : makePoolStore(traceFallbackDir ?? defaultStateDir());
        let releasedChildCount = 0;

        for (const rec of revokedRes.success) {
          const childLeasesRes = yield* Effect.result(poolStore.listActiveLeases(rec.ownerId, input.nowMs));
          if (childLeasesRes._tag === "Failure" || childLeasesRes.success.length === 0) continue;
          const releaseRes = yield* Effect.result(
            restore(
              poolRelease({
                ownerId: rec.ownerId,
                keepWarm: input.keepWarm ?? "15m",
                allowDirty: true,
                __bypassDelegationProxy: true,
              }).pipe(Effect.provideService(PoolStore, poolStore)),
            ).pipe(
              Effect.onInterrupt(() =>
                Effect.ignore(
                  poolStore.releaseLeases({
                    ownerId: rec.ownerId,
                    nextSlotState: "HOT_IDLE",
                    reason: "parent-delegation-revoked",
                    nowMs: input.nowMs,
                  }),
                ),
              ),
            ),
          );
          if (releaseRes._tag === "Success") {
            releasedChildCount += releaseRes.success.releasedCount;
            yield* emitLifecycleEventBestEffort(
              {
                eventType: "cascade_reap",
                delegationId: rec.delegationId,
                agentId: input.parentAgentId,
                details: { releasedChildCount: releaseRes.success.releasedCount, reason: "parent-delegation-revoked" },
              },
              traceFallbackDir,
            );
          } else {
            // Fallback: ensure SQLite child leases are released to HOT_IDLE even if SSH teardown or cancellation occurred
            const fallback = yield* Effect.result(
              poolStore.releaseLeases({
                ownerId: rec.ownerId,
                nextSlotState: "HOT_IDLE",
                reason: "parent-delegation-revoked",
                nowMs: input.nowMs,
              }),
            );
            if (fallback._tag === "Success") {
              releasedChildCount += fallback.success.length;
              const fenceNowMs = input.nowMs ?? (yield* Clock.currentTimeMillis);
              yield* Effect.ignore(restore(releaseWarmChildRemoteLocks(fallback.success, fenceNowMs)));
              yield* emitLifecycleEventBestEffort(
                {
                  eventType: "cascade_reap",
                  delegationId: rec.delegationId,
                  agentId: input.parentAgentId,
                  details: { releasedChildCount: fallback.success.length, reason: "parent-delegation-revoked" },
                },
                traceFallbackDir,
              );
            }
          }
        }
        return { revokedDelegationIds, releasedChildCount };
      }),
    );
  });
}

export function buildPoolServeDeps(
  stateDir: string = defaultStateDir(),
  overrides?: {
    readonly nowMs?: number | undefined;
  },
): PoolServeDeps<PoolRuntimeEnv> {
  let fallbackStore: typeof PoolStore.Service | undefined;
  const getFallbackStore = () => {
    fallbackStore ??= makePoolStore(stateDir);
    return fallbackStore;
  };
  const withResolvedPoolStore = <A, E, R>(eff: Effect.Effect<A, E, R | PoolStore>): Effect.Effect<A, E, Exclude<R, PoolStore>> =>
    Effect.gen(function* () {
      const opt = yield* Effect.serviceOption(PoolStore);
      const store = Option.isSome(opt) && (opt.value.stateDir === undefined || opt.value.stateDir === stateDir)
        ? opt.value
        : getFallbackStore();
      return yield* eff.pipe(Effect.provideService(PoolStore, store));
    }) as Effect.Effect<A, E, Exclude<R, PoolStore>>;

  return {
    stateDir,
    nowMs: overrides?.nowMs,
    acquire: (params) => withResolvedPoolStore(poolAcquire({
      env: params.env,
      min: params.min,
      max: params.max,
      ownerId: params.ownerId,
      keepWarm: params.keepWarm,
      ttlSeconds: params.ttlSeconds,
      tier: params.tier,
      priority: params.priority,
      affinity: params.affinity,
      purpose: params.purpose,
      keepSimulator: params.keepSimulator,
      requestId: params.requestId,
      includeSelf: false,
      allowHostSlot0: false,
      __bypassDelegationProxy: true,
    })),
    release: (params) => withResolvedPoolStore(poolRelease({
      slotId: params.slotId,
      agentId: params.agentId,
      leaseId: params.leaseId,
      ownerId: params.ownerId,
      keepWarm: params.keepWarm,
      archive: false,
      allowDirty: true,
      __bypassDelegationProxy: true,
    })),
    forceReleaseRevokedOwner: (ownerId, nowMs) =>
      withResolvedPoolStore(
        Effect.gen(function* () {
          const s = yield* PoolStore;
          const fenceNowMs = nowMs ?? (yield* Clock.currentTimeMillis);
          const released = yield* s.releaseLeases({
            ownerId,
            nextSlotState: "HOT_IDLE",
            reason: "delegation-revoked-rollback",
            nowMs: fenceNowMs,
          });
          if (released.length > 0) {
            yield* Effect.ignore(releaseWarmChildRemoteLocks(released, fenceNowMs));
          }
        }),
      ),
    listActiveLeases: (ownerId, nowMs) =>
      withResolvedPoolStore(Effect.flatMap(PoolStore, (s) => s.listActiveLeases(ownerId, nowMs))),
    findLeaseById: (leaseId) =>
      withResolvedPoolStore(Effect.flatMap(PoolStore, (s) => s.findLeaseById(leaseId))),
    listSlots: (nowMs) =>
      withResolvedPoolStore(Effect.flatMap(PoolStore, (s) => s.listSlots({ nowMs }))),
    renew: (params) => withResolvedPoolStore(poolRenew({
      slotId: params.slotId,
      agentId: params.agentId,
      ownerId: params.ownerId,
      leaseId: params.leaseId,
      ttlSeconds: params.ttlSeconds,
      purpose: params.purpose,
      recommendRolloverAfterSeconds: params.recommendRolloverAfterSeconds,
      enforceDelegatedOwner: true,
      nowMs: overrides?.nowMs,
      __bypassDelegationProxy: true,
    })),
    complete: (params) => withResolvedPoolStore(poolComplete({
      delegationId: params.delegationId,
      ownerId: params.ownerId,
      parentAgentId: params.parentAgentId,
      pid: params.pid,
      stateDir,
      __bypassDelegationProxy: true,
    })),
  };
}

export function poolServe(options?: {
  readonly stateDir?: string | undefined;
  readonly stdin?: NodeJS.ReadableStream | undefined;
  readonly writeLine?: ((line: string) => void) | undefined;
  readonly bridgeHost?: string | undefined;
  readonly bridgeUser?: string | undefined;
  readonly delegationId?: string | undefined;
  readonly readyFile?: string | undefined;
  readonly sshBin?: string | undefined;
}): Effect.Effect<void, never, PoolRuntimeEnv> {
  return Effect.gen(function* () {
    const poolStoreOpt = yield* Effect.serviceOption(PoolStore);
    const effectiveStateDir = options?.stateDir
      ?? (poolStoreOpt._tag === "Some" ? poolStoreOpt.value.stateDir : undefined)
      ?? defaultStateDir();
    const deps = buildPoolServeDeps(effectiveStateDir);
    if (options?.bridgeHost && options?.delegationId) {
      yield* servePoolReverseBridge(deps, {
        stateDir: effectiveStateDir,
        delegationId: options.delegationId,
        vmHost: options.bridgeHost,
        sshUser: options.bridgeUser ?? "ubuntu",
        ...(options.readyFile ? { readyFile: options.readyFile } : {}),
        ...(options.sshBin ? { sshBin: options.sshBin } : {}),
      });
      return;
    }
    yield* servePoolStdio(deps, {
      ...(options?.stdin ? { stdin: options.stdin } : {}),
      ...(options?.writeLine ? { writeLine: options.writeLine } : {}),
    });
  });
}

export function handleLocalPoolRpc(
  rawJson: string,
  stateDir: string = defaultStateDir(),
  nowMs?: number,
): Effect.Effect<PoolRpcResponse, never, PoolRuntimeEnv> {
  return handlePoolRpcRequest(rawJson, buildPoolServeDeps(stateDir, { nowMs }));
}
