import { Database } from "bun:sqlite";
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
import { Clock, Context, Effect, Layer, Schedule, Schema } from "effect";
import { tryLoadUserConfigSync } from "./config.ts";
import type { ArtifactDownloader } from "./artifact-download.ts";
import type { CursorApi } from "./cursor-api.ts";
import { resolveEnvironmentCapabilities } from "./environments.ts";
import { assertInput, Fault, redact } from "./errors.ts";
import * as operations from "./operations.ts";
import { defaultStateDir, QuotaStore } from "./quota.ts";
import { ReceiptStore } from "./receipts.ts";
import {
  isWindowsEnvName,
  listVms,
  revokePinCallerKeys,
  shellQuote,
  upsertDelegatedMasterPin,
  VM_HOT_IDLE_WINDOW_SECONDS,
  VM_MAX_RUN_HARD_TIMEOUT_SECONDS,
  vmDown,
  VmTransport,
  vmUp,
  type DiscoveredVm,
} from "./vm.ts";
import {
  assertDelegatedLinuxMaster,
  buildPoolDelegationInjectScript,
  callDelegatedPoolRpc,
  handlePoolRpcRequest,
  isDelegationProxyEnvActive,
  makePoolDelegationStore,
  readActiveDelegationCredentials,
  servePoolReverseBridge,
  servePoolStdio,
  startReversePoolBridge,
  stopReversePoolBridge,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
  type PoolDelegationRpcTransport,
  type PoolRpcResponse,
  type PoolServeDeps,
} from "./pool-delegation.ts";
import { recordLifecycleEventBestEffort } from "./trace.ts";

export const POOL_PLATFORMS = ["linux", "macos"] as const;
export type PoolPlatform = (typeof POOL_PLATFORMS)[number];

export const POOL_HIBERNATE_MODES = ["ram_and_disk", "disk_only"] as const;
export type PoolHibernateSemantics = (typeof POOL_HIBERNATE_MODES)[number];

export const POOL_SLOT_STATES = [
  "HOT_IDLE",
  "IDLE_WARM",
  "LEASED",
  "FROZEN",
  "ARCHIVED",
  "DEAD",
] as const;
export type PoolSlotState = (typeof POOL_SLOT_STATES)[number];

export const POOL_PRIORITIES = ["high", "normal", "eco"] as const;
export type PoolPriority = (typeof POOL_PRIORITIES)[number];

export const DEFAULT_POOL_MAX_ACTIVE_VMS = 24;
export const DEFAULT_POOL_KEEP_WARM_SECONDS = 900; // 15m
export const DEFAULT_POOL_LEASE_TTL_SECONDS = 1800; // 30m

export const PoolSlotDescriptorSchema = Schema.Struct({
  schema: Schema.Literal("cursor-use.pool.descriptor.v1"),
  slotId: Schema.String,
  agentId: Schema.String,
  requestId: Schema.String,
  envName: Schema.String,
  platform: Schema.Literals(POOL_PLATFORMS),
  hibernateSemantics: Schema.Literals(POOL_HIBERNATE_MODES),
  sshUser: Schema.String,
  tailscaleHost: Schema.String,
  host: Schema.String,
  dnsName: Schema.optional(Schema.String),
  ephemeralRoot: Schema.String,
  reposRoot: Schema.String,
  expiresAt: Schema.String,
  leaseExpiresAt: Schema.String,
  syncDriver: Schema.Literals(["rsync", "scp", "artifacts"]),
  selfCompute: Schema.Boolean,
  preempted: Schema.Boolean,
});
export type PoolSlotDescriptor = typeof PoolSlotDescriptorSchema.Type;

export type PoolLifecycleEvent = {
  readonly schema: "v1";
  readonly type: "READY" | "DRAINING" | "LOST" | "HEARTBEAT";
  readonly observedAt: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly envName: string;
  readonly platform: PoolPlatform;
  readonly selfCompute: boolean;
  readonly preempted: boolean;
  readonly descriptor?: PoolSlotDescriptor | undefined;
  readonly reason?: string | undefined;
};

export type PoolSlotRecord = {
  readonly slotId: string;
  readonly agentId: string;
  readonly vmName?: string | undefined;
  readonly envName: string;
  readonly platform: PoolPlatform;
  readonly hibernateSemantics: PoolHibernateSemantics;
  readonly state: PoolSlotState;
  readonly host?: string | undefined;
  readonly dnsName?: string | undefined;
  readonly sshUser: string;
  readonly ephemeralRoot: string;
  readonly reposRoot: string;
  readonly syncDriver: "rsync" | "scp" | "artifacts";
  readonly freezeStage?: string | undefined;
  readonly vmLeaseExpiresAtMs?: number | undefined;
  readonly idleSinceMs?: number | undefined;
  readonly lastProbedAtMs?: number | undefined;
  readonly lastError?: string | undefined;
  readonly updatedAt: string;
};

export type PoolLeaseRecord = {
  readonly leaseId: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly requestId: string;
  readonly ownerId: string;
  readonly priority: PoolPriority;
  readonly preempted: boolean;
  readonly keepWarmSeconds: number;
  readonly acquiredAtMs: number;
  readonly expiresAtMs: number;
  readonly releasedAtMs?: number | undefined;
  readonly releaseReason?: string | undefined;
  readonly descriptor?: PoolSlotDescriptor | undefined;
};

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
export function assertZeroKeyDescriptor(descriptor: PoolSlotDescriptor, secretKey = process.env.CURSOR_API_KEY): PoolSlotDescriptor {
  const validated = Schema.decodeUnknownSync(PoolSlotDescriptorSchema, { onExcessProperty: "error" })(descriptor);
  const trimmedSecret = secretKey?.trim();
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

export function scoreWarmSlotCandidate(slot: PoolSlotRecord, nowMs: number): number {
  if (slot.state === "FROZEN") return -10;
  if (slot.state !== "HOT_IDLE" && slot.state !== "IDLE_WARM") return Number.NEGATIVE_INFINITY;
  let score = 0;
  if (slot.state === "IDLE_WARM" && (slot.vmLeaseExpiresAtMs ?? 0) > nowMs) {
    score += 120;
  } else if (slot.freezeStage === "HOT_IDLE") {
    score += 100;
  }
  if (slot.hibernateSemantics === "ram_and_disk" && slot.host) score += 60;
  if (slot.syncDriver === "rsync") score += 40;
  if (slot.lastProbedAtMs && nowMs - slot.lastProbedAtMs <= 120_000) score += 30;
  if (slot.vmLeaseExpiresAtMs && slot.vmLeaseExpiresAtMs > nowMs) {
    const remSec = Math.min(VM_HOT_IDLE_WINDOW_SECONDS, Math.floor((slot.vmLeaseExpiresAtMs - nowMs) / 1000));
    score += Math.round((remSec / VM_HOT_IDLE_WINDOW_SECONDS) * 25);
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
  updated_at: string;
};

type LeaseRow = {
  lease_id: string;
  slot_id: string;
  agent_id: string;
  request_id: string;
  owner_id: string;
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

export type ClaimedWarmSlotItem = {
  readonly slot: PoolSlotRecord;
  readonly lease: PoolLeaseRecord;
  readonly replayed: boolean;
  readonly previousState: PoolSlotState;
};

export class PoolStore extends Context.Service<PoolStore, {
  readonly stateDir?: string | undefined;
  readonly upsertSlot: (slot: PoolSlotRecord) => Effect.Effect<PoolSlotRecord, Fault>;
  readonly discoverSlot: (input: {
    readonly slot: PoolSlotRecord;
    readonly externallyLeased: boolean;
  }) => Effect.Effect<PoolSlotRecord | null, Fault>;
  readonly listSlots: (filter?: {
    readonly envName?: string | undefined;
    readonly state?: PoolSlotState | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<PoolSlotRecord>, Fault>;
  readonly listActiveLeases: (ownerId?: string, nowMs?: number) => Effect.Effect<ReadonlyArray<PoolLeaseRecord>, Fault>;
  readonly claimWarmSlots: (input: {
    readonly envName: string;
    readonly count?: number | undefined;
    readonly requestIdPrefix?: string | undefined;
    readonly requestIds?: ReadonlyArray<string> | undefined;
    readonly ownerId: string;
    readonly priority: PoolPriority;
    readonly ttlSeconds: number;
    readonly keepWarmSeconds: number;
    readonly maxActiveVms: number;
    readonly excludeAgentIds?: ReadonlySet<string> | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{
    readonly claimed: ReadonlyArray<ClaimedWarmSlotItem>;
    readonly unfilledRequestIds: ReadonlyArray<string>;
    readonly activeCloudLeases: number;
    readonly preemptedLeaseIds: ReadonlyArray<string>;
  }, Fault>;
  readonly reserveColdLaunch: (input: {
    readonly requestId: string;
    readonly ownerId: string;
    readonly envName: string;
    readonly maxActiveVms: number;
    readonly reservationTtlMs?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<
    | { readonly status: "replayed"; readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }
    | { readonly status: "reserved"; readonly vmName: string; readonly activeTotal: number }
    | { readonly status: "exhausted"; readonly activeTotal: number },
    Fault
  >;
  readonly clearColdReservation: (requestId: string, markUncertain?: boolean) => Effect.Effect<void, Fault>;
  readonly registerColdSlotLease: (input: {
    readonly slot: PoolSlotRecord;
    readonly requestId: string;
    readonly ownerId: string;
    readonly priority: PoolPriority;
    readonly ttlSeconds: number;
    readonly keepWarmSeconds: number;
    readonly descriptor: PoolSlotDescriptor;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }, Fault>;
  readonly updateLeaseDescriptor: (leaseId: string, patch: {
    readonly host: string;
    readonly dnsName?: string | undefined;
    readonly sshUser: string;
    readonly ephemeralRoot?: string | undefined;
    readonly syncDriver?: "rsync" | "scp" | "artifacts" | undefined;
    readonly descriptor: PoolSlotDescriptor;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<void, Fault>;
  readonly selectLeasesForRelease: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly excludeSelfAgentId?: string | undefined;
    readonly protectArchiveForSelf?: boolean | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }>, Fault>;
  readonly finalizeLeaseRelease: (input: {
    readonly leaseId: string;
    readonly nextSlotState: PoolSlotState;
    readonly reason: string;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<boolean, Fault>;
  readonly rollbackFailedAcquireLeases: (items: ReadonlyArray<{
    readonly leaseId: string;
    readonly restoreState: PoolSlotState;
  }>, nowMs?: number) => Effect.Effect<number, Fault>;
  readonly releaseLeases: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly nextSlotState: PoolSlotState;
    readonly reason: string;
    readonly excludeSelfAgentId?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }>, Fault>;
  readonly markArchivedByAgent: (agentId: string, nowMs?: number) => Effect.Effect<number, Fault>;
  readonly markUnarchivedByAgent: (agentId: string, nowMs?: number) => Effect.Effect<number, Fault>;
  readonly reapExpiredLeases: (nowMs?: number) => Effect.Effect<number, Fault>;
  readonly renewLease: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ttlSeconds: number;
    readonly enforceDelegatedOwner?: boolean | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }, Fault>;
}>()("cursor-use/PoolStore") {}

export function makePoolStore(directory: string): typeof PoolStore.Service {
  const databasePath = join(directory, "state.sqlite");

  const storageFault = (error: unknown) => {
    if (error instanceof Fault) return error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "UNKNOWN";
    return new Fault({
      code: code.startsWith("SQLITE_BUSY") || code === "SQLITE_LOCKED" ? "LOCAL_STORE_BUSY" : "LOCAL_STORE_ERROR",
      message: "Unable to read or update cursor-use warm-pool ledger.",
      uncertain: false,
      details: { storageCode: code },
    });
  };

  const using = <A>(body: (db: Database) => A): Effect.Effect<A, Fault> => Effect.acquireUseRelease(
    Effect.try({
      try: () => {
        mkdirSync(directory, { recursive: true, mode: 0o700 });
        const db = new Database(databasePath, { create: true });
        try {
          chmodSync(databasePath, 0o600);
          db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;");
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
          return db;
        } catch (error) {
          db.close();
          throw error;
        }
      },
      catch: storageFault,
    }),
    (db) => Effect.try({ try: () => body(db), catch: storageFault }),
    (db) => Effect.sync(() => db.close()),
  ).pipe(Effect.retry({ times: 4, while: (e) => e.code === "LOCAL_STORE_BUSY", schedule: Schedule.spaced("50 millis") }));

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
    updatedAt: r.updated_at,
  });

  const rowToLease = (r: LeaseRow): PoolLeaseRecord => ({
    leaseId: r.lease_id,
    slotId: r.slot_id,
    agentId: r.agent_id,
    requestId: r.request_id,
    ownerId: r.owner_id,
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
    db.query("DELETE FROM pool_reservations WHERE uncertain = 0 AND expires_at_ms <= ?").run(nowMs);
    const expired = db.query<LeaseRow, [number]>(
      "SELECT * FROM pool_leases WHERE released_at_ms IS NULL AND expires_at_ms <= ?",
    ).all(nowMs);
    const nowIso = new Date(nowMs).toISOString();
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
    return expired.length;
  };

  const countActiveCapacity = (db: Database, nowMs: number): number => {
    const leaseCount = db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM pool_leases WHERE released_at_ms IS NULL").get()?.c ?? 0;
    const resCount = db.query<{ c: number }, [number]>(
      "SELECT COUNT(*) AS c FROM pool_reservations WHERE uncertain = 1 OR expires_at_ms > ?",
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
    db.query(`
      INSERT INTO pool_slots (
        slot_id, agent_id, vm_name, env_name, platform, hibernate_semantics, state,
        host, dns_name, ssh_user, ephemeral_root, repos_root, sync_driver, freeze_stage,
        vm_lease_expires_at_ms, idle_since_ms, last_probed_at_ms, last_error, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
      slot.updatedAt,
    );
    const saved = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE agent_id = ?").get(slot.agentId)!;
    return rowToSlot(saved);
  };

  return {
    stateDir: directory,
    upsertSlot: (slot) => using((db) => db.transaction(() => writeSlotRow(db, slot)).immediate()),

    discoverSlot: ({ slot, externallyLeased }) => using((db) => db.transaction(() => {
      const existing = db.query<SlotRow, [string]>("SELECT * FROM pool_slots WHERE agent_id = ?").get(slot.agentId);
      if (!existing && externallyLeased) {
        // Never enroll an unleased/external VM with a live /tmp/cursor-use-lease.expires hold as claimable IDLE_WARM
        return null;
      }
      const discoveryState: PoolSlotState = externallyLeased
        ? (existing && (existing.state === "IDLE_WARM" || existing.state === "HOT_IDLE") ? "IDLE_WARM" : (existing?.state ?? "FROZEN"))
        : slot.state;
      return writeSlotRow(db, { ...slot, state: discoveryState }, { passiveDiscovery: true });
    }).immediate()),

    listSlots: (filter = {}) => using((db) => db.transaction(() => {
      reapInline(db, filter.nowMs ?? Date.now());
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

    listActiveLeases: (ownerId, nowMs) => using((db) => db.transaction(() => {
      reapInline(db, nowMs ?? Date.now());
      const rows = ownerId
        ? db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE released_at_ms IS NULL AND owner_id = ? ORDER BY acquired_at_ms ASC").all(ownerId)
        : db.query<LeaseRow, []>("SELECT * FROM pool_leases WHERE released_at_ms IS NULL ORDER BY acquired_at_ms ASC").all();
      return rows.map(rowToLease);
    }).immediate()),

    claimWarmSlots: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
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
          .map((s) => ({ slot: s, score: scoreWarmSlotCandidate(s, nowMs) }))
          .filter((x) => Number.isFinite(x.score))
          .sort((a, b) => b.score - a.score || a.slot.slotId.localeCompare(b.slot.slotId));

        for (const cand of candidates) {
          if (remainingUnfilled.length === 0 || activeCloudLeases >= input.maxActiveVms) break;
          const claimNowMs = input.nowMs ?? Date.now();
          const claimNowIso = new Date(claimNowMs).toISOString();
          const prevState = cand.slot.state;
          const upd = db.query(
            "UPDATE pool_slots SET state = 'LEASED', updated_at = ? WHERE slot_id = ? AND state IN ('HOT_IDLE','IDLE_WARM','FROZEN')",
          ).run(claimNowIso, cand.slot.slotId);
          if (upd.changes !== 1) continue;

          const reqId = remainingUnfilled.shift()!;
          const leaseId = `lease_${claimNowMs.toString(36)}_${randomBytes(4).toString("hex")}`;
          const expiresAtMs = claimNowMs + input.ttlSeconds * 1000;
          const expiresIso = new Date(expiresAtMs).toISOString();
          const hostVal = cand.slot.host ?? "";
          const ephemVal = normalizeSlotEphemeralRoot(cand.slot.platform, cand.slot.ephemeralRoot);
          const desc = hostVal
            ? assertZeroKeyDescriptor({
                schema: "cursor-use.pool.descriptor.v1",
                slotId: cand.slot.slotId,
                agentId: cand.slot.agentId,
                requestId: reqId,
                envName: cand.slot.envName,
                platform: cand.slot.platform,
                hibernateSemantics: cand.slot.hibernateSemantics,
                sshUser: cand.slot.sshUser,
                tailscaleHost: hostVal,
                host: hostVal,
                ...(cand.slot.dnsName ? { dnsName: cand.slot.dnsName } : {}),
                ephemeralRoot: ephemVal,
                reposRoot: cand.slot.reposRoot,
                expiresAt: expiresIso,
                leaseExpiresAt: expiresIso,
                syncDriver: cand.slot.syncDriver,
                selfCompute: false,
                preempted: false,
              })
            : undefined;

          db.query(`
            INSERT INTO pool_leases (
              lease_id, slot_id, agent_id, request_id, owner_id, priority, preempted,
              keep_warm_seconds, acquired_at_ms, expires_at_ms, descriptor_json
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
          `).run(
            leaseId,
            cand.slot.slotId,
            cand.slot.agentId,
            reqId,
            input.ownerId,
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
    }).immediate()).pipe(Effect.tap((result) => Effect.sync(() => {
      for (const leaseId of result.preemptedLeaseIds) {
        recordLifecycleEventBestEffort(directory, {
          eventType: "preempt_marked",
          leaseId,
          details: { priority: "eco", byPriority: input.priority },
        });
      }
    }))),

    reserveColdLaunch: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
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

    registerColdSlotLease: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
      db.query("DELETE FROM pool_reservations WHERE request_id = ?").run(input.requestId);
      const checkedDesc = assertZeroKeyDescriptor(input.descriptor);
      const savedSlot = writeSlotRow(db, { ...input.slot, state: "LEASED", updatedAt: new Date(nowMs).toISOString() });
      db.query("UPDATE pool_slots SET state = 'LEASED', updated_at = ? WHERE slot_id = ?").run(
        new Date(nowMs).toISOString(),
        savedSlot.slotId,
      );
      const leaseId = `lease_${nowMs.toString(36)}_${randomBytes(4).toString("hex")}`;
      const expiresAtMs = nowMs + input.ttlSeconds * 1000;
      const finalDesc = assertZeroKeyDescriptor({
        ...checkedDesc,
        slotId: savedSlot.slotId,
        expiresAt: new Date(expiresAtMs).toISOString(),
        leaseExpiresAt: new Date(expiresAtMs).toISOString(),
      });
      db.query(`
        INSERT INTO pool_leases (
          lease_id, slot_id, agent_id, request_id, owner_id, priority, preempted,
          keep_warm_seconds, acquired_at_ms, expires_at_ms, descriptor_json
        ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
      `).run(
        leaseId,
        savedSlot.slotId,
        savedSlot.agentId,
        input.requestId,
        input.ownerId,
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

    updateLeaseDescriptor: (leaseId, patch) => using((db) => db.transaction(() => {
      const nowMs = patch.nowMs ?? Date.now();
      const checked = assertZeroKeyDescriptor(patch.descriptor);
      const lease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ?").get(leaseId);
      if (!lease || lease.released_at_ms !== null || lease.expires_at_ms <= nowMs) {
        throw new Fault({
          code: "POOL_LEASE_EXPIRED",
          message: `Pool lease "${leaseId}" is no longer active; refusing to publish stale READY descriptor.`,
        });
      }
      db.query("UPDATE pool_leases SET descriptor_json = ? WHERE lease_id = ?").run(JSON.stringify(checked), leaseId);
      db.query(`
        UPDATE pool_slots
        SET host = ?,
            dns_name = COALESCE(?, dns_name),
            ssh_user = ?,
            ephemeral_root = COALESCE(?, ephemeral_root),
            sync_driver = COALESCE(?, sync_driver),
            last_probed_at_ms = ?,
            updated_at = ?
        WHERE slot_id = ? AND state = 'LEASED'
      `).run(
        patch.host,
        patch.dnsName ?? null,
        patch.sshUser,
        patch.ephemeralRoot ?? null,
        patch.syncDriver ?? null,
        nowMs,
        new Date(nowMs).toISOString(),
        lease.slot_id,
      );
    }).immediate()),

    selectLeasesForRelease: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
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

    finalizeLeaseRelease: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
      const nowIso = new Date(nowMs).toISOString();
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
        db.query(
          "UPDATE pool_slots SET state = ?, idle_since_ms = ?, updated_at = ? WHERE slot_id = ?",
        ).run(input.nextSlotState, nowMs, nowIso, lease.slot_id);
      }
      return true;
    }).immediate()),

    rollbackFailedAcquireLeases: (items, nowMs = Date.now()) => using((db) => db.transaction(() => {
      const nowIso = new Date(nowMs).toISOString();
      let count = 0;
      for (const item of items) {
        const lease = db.query<LeaseRow, [string]>("SELECT * FROM pool_leases WHERE lease_id = ? AND released_at_ms IS NULL").get(item.leaseId);
        if (!lease) continue;
        db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = 'acquire-rollback' WHERE lease_id = ?").run(nowMs, item.leaseId);
        const otherActive = db.query<{ c: number }, [string]>(
          "SELECT COUNT(*) AS c FROM pool_leases WHERE slot_id = ? AND released_at_ms IS NULL",
        ).get(lease.slot_id)?.c ?? 0;
        if (otherActive === 0) {
          const safeRestore: PoolSlotState = item.restoreState === "LEASED" ? "HOT_IDLE" : item.restoreState;
          db.query("UPDATE pool_slots SET state = ?, updated_at = ? WHERE slot_id = ?").run(safeRestore, nowIso, lease.slot_id);
        }
        count += 1;
      }
      return count;
    }).immediate()),

    releaseLeases: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
      const nowIso = new Date(nowMs).toISOString();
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

    markArchivedByAgent: (agentId, nowMs = Date.now()) => using((db) => db.transaction(() => {
      const nowIso = new Date(nowMs).toISOString();
      db.query("UPDATE pool_leases SET released_at_ms = ?, release_reason = 'archived' WHERE agent_id = ? AND released_at_ms IS NULL").run(nowMs, agentId);
      const res = db.query("UPDATE pool_slots SET state = 'ARCHIVED', updated_at = ? WHERE agent_id = ?").run(nowIso, agentId);
      return res.changes;
    }).immediate()),

    markUnarchivedByAgent: (agentId, nowMs = Date.now()) => using((db) => db.transaction(() => {
      const nowIso = new Date(nowMs).toISOString();
      const res = db.query(
        "UPDATE pool_slots SET state = 'FROZEN', updated_at = ? WHERE agent_id = ? AND state = 'ARCHIVED'",
      ).run(nowIso, agentId);
      return res.changes;
    }).immediate()),

    reapExpiredLeases: (nowMs = Date.now()) => using((db) => db.transaction(() => reapInline(db, nowMs)).immediate()),

    renewLease: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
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
      const nowIso = new Date(nowMs).toISOString();
      let descriptorJson = row.descriptor_json;
      if (descriptorJson) {
        try {
          const parsed = JSON.parse(descriptorJson) as PoolSlotDescriptor;
          const next = assertZeroKeyDescriptor({
            ...parsed,
            expiresAt: new Date(expiresAtMs).toISOString(),
            leaseExpiresAt: new Date(expiresAtMs).toISOString(),
          });
          descriptorJson = JSON.stringify(next);
        } catch {
          descriptorJson = row.descriptor_json;
        }
      }
      db.query("UPDATE pool_leases SET expires_at_ms = ?, descriptor_json = ? WHERE lease_id = ?").run(
        expiresAtMs,
        descriptorJson,
        row.lease_id,
      );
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

export const PoolStoreLive = Layer.sync(PoolStore, () => makePoolStore(defaultStateDir()));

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
    const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
    const pinnedIds = new Set<string>(
      receiptOpt._tag === "Some"
        ? yield* Effect.orElseSucceed(receiptOpt.value.listActivePinnedVmIds(), () => [] as ReadonlyArray<string>)
        : [],
    );
    const listed = yield* Effect.result(listVms(envFilter ? { environmentName: envFilter } : {}));
    if (listed._tag === "Failure") return [] as ReadonlyArray<DiscoveredVm>;
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = new Date(nowMs).toISOString();
    for (const item of listed.success.items) {
      if (!item.agentId) continue;
      if (pinnedIds.has(item.agentId)) continue;
      if (isClusterTaggedVm(item)) continue;
      const envName = item.environmentName ?? item.target ?? envFilter;
      if (!envName) continue;
      if (isWindowsEnvName(envName)) continue;
      const meta = inferPlatformFromEnvOrUser(envName, item.sshUser);
      const unleasedState: PoolSlotState = item.online && item.sshReachable ? "HOT_IDLE" : "FROZEN";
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
          ...(item.remainingSeconds > 0 ? { vmLeaseExpiresAtMs: nowMs + item.remainingSeconds * 1000 } : {}),
          ...(item.idleSinceEpoch ? { idleSinceMs: item.idleSinceEpoch * 1000 } : {}),
          ...(item.sshReachable ? { lastProbedAtMs: nowMs } : {}),
          updatedAt: nowIso,
        },
      });
    }
    return listed.success.items;
  });
}

export function buildPoolSlotHealScript(options: {
  readonly platform: PoolPlatform;
  readonly ephemeralRoot: string;
  readonly leaseId: string;
  readonly ownerId: string;
  readonly expiresAtMs: number;
  readonly keepSimulator?: boolean | undefined;
}): string {
  const ephemRoot = normalizeSlotEphemeralRoot(options.platform, options.ephemeralRoot);
  const keepSimExport = options.keepSimulator ? "export MACOS_KEEP_SIMULATOR=1; " : "";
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
    'mkdir -p -m 0700 "$HOME/.cursor-use"',
    'if [ -f "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    '  CUR_EXP=$(sed -n \'s/.*"expiresAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ -n "$CUR_LEASE" ] && [ "$CUR_LEASE" != ${shellQuote(options.leaseId)} ] && [ -n "$CUR_EXP" ] && [ "$CUR_EXP" -gt "$NOW_EPOCH" ]; then exit 17; fi`,
    "fi",
    `printf '{"leaseId":%s,"owner":%s,"expiresAtEpoch":%s}\\n' ${shellQuote(JSON.stringify(options.leaseId))} ${shellQuote(JSON.stringify(options.ownerId))} "${expSec}" > "$HOME/.cursor-use/lock.tmp.$$"`,
    'mv -f "$HOME/.cursor-use/lock.tmp.$$" "$HOME/.cursor-use/lock"',
    "if [ -f /tmp/cursor-use-lease.expires ] && [ ! -L /tmp/cursor-use-lease.expires ]; then",
    '  TMP_HOLD=$(mktemp /tmp/cursor-use-lease.expires.tmp.XXXXXX)',
    '  chmod 0600 "$TMP_HOLD"',
    `  printf '%s\\n' "${expSec}" > "$TMP_HOLD"`,
    '  mv -f "$TMP_HOLD" /tmp/cursor-use-lease.expires',
    "fi",
  ];
  return ["set -e", ...fencedLock.slice(0, 2), ...platformCheck, ...fencedLock.slice(2), "printf 'POOL_SLOT_READY\\n'"].join("\n");
}

function verifyAndHealWarmSlot(
  slot: PoolSlotRecord,
  lease: PoolLeaseRecord,
  options: { readonly ttlSeconds: number; readonly keepSimulator?: boolean | undefined },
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

    const tryProbeHost = (candidateHost: string) =>
      Effect.result(transport.sshExec({
        host: candidateHost,
        user: sshUser,
        remoteCommand: buildPoolSlotHealScript({
          platform: slot.platform,
          ephemeralRoot: publishedEphemRoot,
          leaseId: lease.leaseId,
          ownerId: lease.ownerId,
          expiresAtMs: lease.expiresAtMs,
          keepSimulator: options.keepSimulator,
        }),
        connectTimeoutSeconds: 5,
        timeoutSeconds: 20,
      }));

    let ready = false;
    if (host && slot.state !== "FROZEN") {
      const first = yield* tryProbeHost(host);
      if (first._tag === "Success" && first.success.exitCode === 0 && first.success.stdout.includes("POOL_SLOT_READY")) {
        ready = true;
      }
    }

    // Re-resolve rotated Tailscale IP on wake before falling back to vmUp follow-up
    if (!ready) {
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
          if (retry._tag === "Success" && retry.success.exitCode === 0 && retry.success.stdout.includes("POOL_SLOT_READY")) {
            host = match.ip;
            dnsName = match.dnsName ?? dnsName;
            ready = true;
          }
        }
      }
    }

    // Disk-only frozen macOS or frozen Linux VM -> wake same agentId via vmUp without minting a new bc-* agent
    if (!ready) {
      const woken = yield* vmUp({
        agentId: slot.agentId,
        ttlSeconds: options.ttlSeconds,
      });
      if (!woken.host) {
        return yield* Effect.fail(new Fault({
          code: "POOL_WAKE_FAILED",
          message: `Woke slot "${slot.slotId}" (${slot.agentId}) but no reachable Tailscale host was established.`,
        }));
      }
      host = woken.host;
      sshUser = woken.sshUser === "lume" ? "lume" : slot.sshUser;
      syncDriver = woken.syncDriver ?? syncDriver;
      const checkAfterWake = yield* tryProbeHost(host);
      if (checkAfterWake._tag === "Failure" || checkAfterWake.success.exitCode !== 0) {
        return yield* Effect.fail(new Fault({
          code: "POOL_WAKE_FAILED",
          message: `Post-wake ephemeral root / tmpfs verification failed on "${slot.slotId}" (${host}).`,
        }));
      }
    }

    const finalizeNowMs = yield* Clock.currentTimeMillis;
    const expiresIso = new Date(lease.expiresAtMs).toISOString();
    const descriptor = assertZeroKeyDescriptor({
      schema: "cursor-use.pool.descriptor.v1",
      slotId: slot.slotId,
      agentId: slot.agentId,
      requestId: lease.requestId,
      envName: slot.envName,
      platform: slot.platform,
      hibernateSemantics: slot.hibernateSemantics,
      sshUser,
      tailscaleHost: host!,
      host: host!,
      ...(dnsName ? { dnsName } : {}),
      ephemeralRoot: publishedEphemRoot,
      reposRoot: slot.reposRoot,
      expiresAt: expiresIso,
      leaseExpiresAt: expiresIso,
      syncDriver,
      selfCompute: false,
      preempted: lease.preempted,
    });
    yield* poolStore.updateLeaseDescriptor(lease.leaseId, {
      host: host!,
      dnsName,
      sshUser,
      ephemeralRoot: publishedEphemRoot,
      syncDriver,
      descriptor,
      nowMs: finalizeNowMs,
    });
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

export function poolAcquire(options: PoolAcquireOptions): Effect.Effect<PoolAcquireResult, Fault, PoolStore | PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
      assertInput(Number.isInteger(min) && min >= 1 && min <= 50, "--min must be an integer between 1 and 50.");
      assertInput(Number.isInteger(max) && max >= min && max <= 50, "--max must be an integer >= --min and <= 50.");
      const keepWarmSeconds = parsePoolDurationSeconds(options.keepWarm, DEFAULT_POOL_KEEP_WARM_SECONDS, "--keep-warm");
      const ttlSeconds = options.ttlSeconds ?? Math.max(DEFAULT_POOL_LEASE_TTL_SECONDS, keepWarmSeconds);
      assertInput(Number.isInteger(ttlSeconds) && ttlSeconds >= 60 && ttlSeconds <= 86_400, "--ttl must be 60..86400 seconds.");
      const priority: PoolPriority = options.priority ?? "normal";
      assertInput((POOL_PRIORITIES as ReadonlyArray<string>).includes(priority), "--priority must be high | normal | eco.");
      const maxActiveVms = options.maxActiveVms ?? DEFAULT_POOL_MAX_ACTIVE_VMS;
      assertInput(Number.isInteger(maxActiveVms) && maxActiveVms >= 1 && maxActiveVms <= 50, "--max-active-vms must be 1..50.");
      const tier = options.tier ?? "cheap";
      assertInput(["cheap", "tiny", "auto"].includes(tier), '--tier must be "cheap", "tiny", or "auto".');
      const ownerId = (options.ownerId ?? "local-controller").trim();
      const requestIdPrefix = options.requestId ?? `pool_${nowMs.toString(36)}_${randomBytes(3).toString("hex")}`;
      return { min, max, keepWarmSeconds, ttlSeconds, priority, maxActiveVms, tier, ownerId, requestIdPrefix };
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
    const newlyCreatedLeases: Array<{ leaseId: string; restoreState: PoolSlotState }> = [];

    const runRemoteAllocation = Effect.gen(function* () {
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
          excludeAgentIds: excludeAgents,
          nowMs: claimNowMs,
        });
        preemptedLeaseIds = warmClaim.preemptedLeaseIds;
        for (const item of warmClaim.claimed) {
          if (!item.replayed) {
            newlyCreatedLeases.push({ leaseId: item.lease.leaseId, restoreState: item.previousState });
          }
        }

        for (const item of warmClaim.claimed) {
          const healedDesc = yield* verifyAndHealWarmSlot(item.slot, item.lease, {
            ttlSeconds: validated.ttlSeconds,
            keepSimulator: options.keepSimulator,
          });
          descriptors.push(healedDesc);
          warmedCount += 1;
          events.push({
            schema: "v1",
            type: "READY",
            observedAt: new Date().toISOString(),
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
        for (const coldReqId of warmClaim.unfilledRequestIds) {
          if (descriptors.length >= validated.max) break;

          if (quotaOpt._tag === "Some" && (validated.tier === "cheap" || validated.tier === "tiny")) {
            const q = yield* quotaOpt.value.inspect();
            const bar1Ok = validated.tier === "cheap" && q.bars.bar1.status === "healthy";
            const bar2Ok = q.bars.bar2.status === "healthy";
            if (!bar1Ok && !bar2Ok) {
              recordLifecycleEventBestEffort(poolStore.stateDir, {
                eventType: "quota_bar_trip",
                details: {
                  tier: validated.tier,
                  bar1: q.bars.bar1.status,
                  bar2: q.bars.bar2.status,
                },
              });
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
              observedAt: new Date().toISOString(),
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

          const vmName = reservation.vmName;
          const upRes = yield* Effect.result(vmUp({
            name: vmName,
            env: options.env,
            tier: validated.tier,
            ttlSeconds: Math.max(validated.ttlSeconds, validated.keepWarmSeconds),
            requestId: coldReqId,
          }));
          if (upRes._tag === "Failure") {
            yield* poolStore.clearColdReservation(coldReqId, upRes.failure.uncertain === true);
            if (!upRes.failure.uncertain && descriptors.length >= validated.min) break;
            return yield* Effect.fail(upRes.failure);
          }
          const up = upRes.success;
          if (!up.host || !up.agentId) {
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
          const expIso = new Date(regNowMs + validated.ttlSeconds * 1000).toISOString();
          const rawDesc = assertZeroKeyDescriptor({
            schema: "cursor-use.pool.descriptor.v1",
            slotId,
            agentId: up.agentId,
            requestId: coldReqId,
            envName: options.env,
            platform: meta.platform,
            hibernateSemantics: meta.hibernateSemantics,
            sshUser: up.sshUser === "lume" ? "lume" : meta.sshUser,
            tailscaleHost: up.host,
            host: up.host,
            ...(up.hostname ? { dnsName: up.hostname } : {}),
            ephemeralRoot: meta.ephemeralRoot,
            reposRoot: meta.reposRoot,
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
              lastProbedAtMs: regNowMs,
              updatedAt: new Date(regNowMs).toISOString(),
            },
            requestId: coldReqId,
            ownerId: validated.ownerId,
            priority: validated.priority,
            ttlSeconds: validated.ttlSeconds,
            keepWarmSeconds: validated.keepWarmSeconds,
            descriptor: rawDesc,
            nowMs: regNowMs,
          });
          newlyCreatedLeases.push({ leaseId: registered.lease.leaseId, restoreState: "HOT_IDLE" });
          const verifiedDesc = yield* verifyAndHealWarmSlot(registered.slot, registered.lease, {
            ttlSeconds: validated.ttlSeconds,
            keepSimulator: options.keepSimulator,
          });
          descriptors.push(verifiedDesc);
          coldLaunchedCount += 1;
          events.push({
            schema: "v1",
            type: "READY",
            observedAt: new Date().toISOString(),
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
    });

    const allocated = yield* Effect.result(runRemoteAllocation);
    if (allocated._tag === "Failure") {
      if (newlyCreatedLeases.length > 0) {
        yield* Effect.ignore(poolStore.rollbackFailedAcquireLeases(newlyCreatedLeases));
      }
      return yield* Effect.fail(allocated.failure);
    }
    const { verifiedDescriptors, descriptorOutPath } = allocated.success;

    let delegationInfo: DelegationPublicInfo | undefined;
    if (delegationSpec && verifiedDescriptors.length > 0) {
      const parentDesc = verifiedDescriptors.find((d) => !d.selfCompute) ?? verifiedDescriptors[0]!;
      const activeLeases = yield* poolStore.listActiveLeases(validated.ownerId);
      const parentLease = activeLeases.find((l) => l.agentId === parentDesc.agentId && l.slotId === parentDesc.slotId);
      const effectiveStateDir = poolStore.stateDir ?? defaultStateDir();
      const dlgStore = makePoolDelegationStore(effectiveStateDir);
      const minted = yield* dlgStore.mint({
        endpoint: delegationSpec.endpoint,
        maxVms: delegationSpec.maxVms,
        allowedEnvs: delegationSpec.allowedEnvs,
        parentAgentId: parentDesc.agentId,
        parentLeaseId: parentLease?.leaseId,
        slidingTtlSeconds: delegationSpec.slidingTtlSeconds,
        parentTtlSeconds: validated.ttlSeconds,
      });
      let effectiveEndpoint = delegationSpec.endpoint;
      if (parentDesc.host && !parentDesc.selfCompute) {
        if (effectiveEndpoint === "reverse") {
          const bridgeRes = yield* Effect.result(startReversePoolBridge({
            stateDir: effectiveStateDir,
            delegationId: minted.info.delegationId,
            vmHost: parentDesc.host,
            sshUser: parentDesc.sshUser,
            agentId: parentDesc.agentId,
          }));
          if (bridgeRes._tag === "Failure") {
            yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
            return yield* Effect.fail(bridgeRes.failure);
          }
          effectiveEndpoint = bridgeRes.success.endpoint;
          yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
        }
        const transport = yield* VmTransport;
        const injectRes = yield* Effect.result(transport.sshExec({
          host: parentDesc.host,
          user: parentDesc.sshUser,
          remoteCommand: buildPoolDelegationInjectScript({
            rawToken: minted.rawToken,
            endpoint: effectiveEndpoint,
            ephemeralRoot: parentDesc.ephemeralRoot,
          }),
          connectTimeoutSeconds: 5,
          timeoutSeconds: 20,
        }));
        if (injectRes._tag === "Failure" || injectRes.success.exitCode !== 0) {
          yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
          return yield* Effect.fail(new Fault({
            code: "POOL_DELEGATION_INJECT_FAILED",
            message: `Failed to inject delegated pool credentials into parent VM "${parentDesc.agentId}".`,
          }));
        }
      }
      delegationInfo = { ...minted.info, endpoint: effectiveEndpoint };
      if (effectiveEndpoint !== delegationSpec.endpoint) {
        yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
      }
      if (!options.noAutoPin && parentDesc.host && !parentDesc.selfCompute) {
        yield* Effect.ignore(upsertDelegatedMasterPin({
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
        }));
      }
    }

    for (const event of events) {
      if (event.reason === "warm-pool-pickup" || event.reason === "cold-launch" || event.reason === "local-self") {
        recordLifecycleEventBestEffort(poolStore.stateDir, {
          eventType: "lease_acquire",
          agentId: event.agentId,
          slotId: event.slotId,
          requestId: event.descriptor?.requestId,
          vmName: event.descriptor?.host,
          details: { reason: event.reason, envName: event.envName },
        });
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
}

export function buildFencedWarmReleaseScript(leaseId: string, expEpoch: number): string {
  return [
    "set -e",
    "NOW_EPOCH=$(date +%s)",
    'if [ -f "$HOME/.cursor-use/lock" ]; then',
    '  CUR_LEASE=$(sed -n \'s/.*"leaseId":"\\([^"]*\\)".*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    '  CUR_EXP=$(sed -n \'s/.*"expiresAtEpoch":\\([0-9][0-9]*\\).*/\\1/p\' "$HOME/.cursor-use/lock" 2>/dev/null || true)',
    `  if [ -n "$CUR_LEASE" ] && [ "$CUR_LEASE" != ${shellQuote(leaseId)} ] && [ -n "$CUR_EXP" ] && [ "$CUR_EXP" -gt "$NOW_EPOCH" ]; then`,
    "    printf 'LOCK_OWNED_BY_OTHER\\n'",
    "    exit 0",
    "  fi",
    '  rm -f "$HOME/.cursor-use/lock"',
    "fi",
    'if [ -d "$HOME/work" ] && [ -n "$(ls -A "$HOME/work" 2>/dev/null || true)" ]; then',
    `  REL_DEST="$HOME/.cursor-use-released/${leaseId.replace(/[^a-zA-Z0-9._-]/g, "_")}-$NOW_EPOCH"`,
    '  mkdir -p -m 0700 "$REL_DEST"',
    '  for _entry in "$HOME/work"/* "$HOME/work"/.[!.]* "$HOME/work"/..?*; do',
    '    [ -e "$_entry" ] || continue',
    '    mv "$_entry" "$REL_DEST/" 2>/dev/null || true',
    "  done",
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
    readonly action: string;
    readonly archived: boolean;
    readonly keepWarmSeconds?: number | undefined;
  }>;
};

export function poolRelease(options: {
  readonly slotId?: string | undefined;
  readonly agentId?: string | undefined;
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
}): Effect.Effect<PoolReleaseResult, Fault, PoolStore | PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
        Boolean(options.slotId || options.agentId || options.ownerId),
        "Provide at least one selector (--slot-id, --agent-id, or --owner-id) for `pool release`.",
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
      ownerId: options.ownerId,
      excludeSelfAgentId: selfInfo.inCloudSandbox ? selfInfo.agentId : undefined,
      protectArchiveForSelf: Boolean(options.archive),
      nowMs,
    });

    const items: Array<{
      readonly slotId: string;
      readonly agentId: string;
      readonly action: string;
      readonly archived: boolean;
      readonly keepWarmSeconds: number;
    }> = [];
    const failures: Array<{ readonly slotId: string; readonly agentId: string; readonly error: string }> = [];
    let archivedCount = 0;
    const nowSec = Math.floor(nowMs / 1000);

    for (const { lease, slot } of selectedRows) {
      const effectiveKeepWarm = explicitKeepWarmSeconds ?? lease.keepWarmSeconds;
      if (options.archive) {
        const downRes = yield* Effect.result(vmDown({
          agentId: slot.agentId,
          archive: true,
          saveBundleDir: options.saveBundleDir,
          savePatchDir: options.savePatchDir,
          allowDirty: options.allowDirty,
        }));
        if (downRes._tag === "Failure") {
          failures.push({ slotId: slot.slotId, agentId: slot.agentId, error: downRes.failure.message });
          continue;
        }
        yield* poolStore.finalizeLeaseRelease({
          leaseId: lease.leaseId,
          nextSlotState: "ARCHIVED",
          reason: "archived",
        });
        archivedCount += 1;
        items.push({ slotId: slot.slotId, agentId: slot.agentId, action: "archived", archived: true, keepWarmSeconds: 0 });
        continue;
      }
      if (effectiveKeepWarm === 0) {
        const downRes = yield* Effect.result(vmDown({
          agentId: slot.agentId,
          archive: false,
          saveBundleDir: options.saveBundleDir,
          savePatchDir: options.savePatchDir,
          allowDirty: options.allowDirty,
        }));
        if (downRes._tag === "Failure") {
          failures.push({ slotId: slot.slotId, agentId: slot.agentId, error: downRes.failure.message });
          continue;
        }
        yield* poolStore.finalizeLeaseRelease({
          leaseId: lease.leaseId,
          nextSlotState: "FROZEN",
          reason: "released",
        });
        items.push({ slotId: slot.slotId, agentId: slot.agentId, action: "warm-sleep", archived: false, keepWarmSeconds: 0 });
        continue;
      }
      // effectiveKeepWarm > 0: keep active lease unclaimable until fenced remote cleanup succeeds
      let holdConfirmed = false;
      if (slot.host) {
        const expEpoch = nowSec + effectiveKeepWarm;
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
        holdConfirmed = sshRes.success.stdout.includes("HOLD_CONFIRMED");
      }
      const nextState: PoolSlotState = slot.platform === "macos"
        ? (holdConfirmed ? "IDLE_WARM" : "HOT_IDLE")
        : "IDLE_WARM";
      const actionLabel = slot.platform === "macos"
        ? (holdConfirmed ? "idle-warm-hold" : "hot-idle-unconfirmed-hold")
        : "hot-idle-warm";
      yield* poolStore.finalizeLeaseRelease({
        leaseId: lease.leaseId,
        nextSlotState: nextState,
        reason: "keep-warm",
      });
      items.push({
        slotId: slot.slotId,
        agentId: slot.agentId,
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
    if (options.agentId && !parentPairs.some((p) => p.parentAgentId === options.agentId)) {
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
}

export function poolStatus(options: {
  readonly env?: string | undefined;
  readonly state?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly syncLive?: boolean | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
} = {}): Effect.Effect<any, Fault, PoolStore | PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
}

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
  const fromEnv = Number.parseInt(process.env.CURSOR_USE_RECOMMEND_ROLLOVER_AFTER_SEC ?? "", 10);
  if (Number.isInteger(fromEnv) && fromEnv >= 60 && fromEnv <= 86_400) return fromEnv;
  return DEFAULT_RECOMMEND_ROLLOVER_AFTER_SECONDS;
}

export type PoolRenewResult = {
  readonly leaseId: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly expiresAt: string;
  readonly expiresAtEpoch: number;
  readonly ttlSeconds: number;
  readonly preempted: boolean;
  readonly runAgeSeconds: number;
  readonly rolloverRecommended: boolean;
  readonly reason?: "tier_preempted_by_high" | undefined;
};

export function poolRenew(options: {
  readonly slotId?: string | undefined;
  readonly agentId?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly leaseId?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly recommendRolloverAfterSeconds?: number | undefined;
  readonly enforceDelegatedOwner?: boolean | undefined;
  readonly nowMs?: number | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
}): Effect.Effect<PoolRenewResult, Fault, PoolStore | PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
    const renewed = yield* poolStore.renewLease({
      slotId: options.slotId,
      agentId: options.agentId,
      ownerId: options.ownerId,
      leaseId: options.leaseId,
      ttlSeconds,
      enforceDelegatedOwner: options.enforceDelegatedOwner,
      nowMs,
    });
    const expiresAtEpoch = Math.floor(renewed.lease.expiresAtMs / 1000);
    if (renewed.slot.host) {
      const transportOpt = yield* Effect.serviceOption(VmTransport);
      if (transportOpt._tag === "Some") {
        yield* Effect.ignore(transportOpt.value.sshExec({
          host: renewed.slot.host,
          user: renewed.slot.sshUser,
          remoteCommand: buildPoolLeaseExpiresStampScript(expiresAtEpoch),
          connectTimeoutSeconds: 4,
          timeoutSeconds: 8,
        }));
      }
    }
    const threshold = recommendRolloverThreshold(options.recommendRolloverAfterSeconds);
    const result: PoolRenewResult = {
      leaseId: renewed.lease.leaseId,
      slotId: renewed.lease.slotId,
      agentId: renewed.lease.agentId,
      expiresAt: new Date(renewed.lease.expiresAtMs).toISOString(),
      expiresAtEpoch,
      ttlSeconds,
      preempted: renewed.lease.preempted,
      runAgeSeconds,
      rolloverRecommended: runAgeSeconds >= threshold,
      ...(renewed.lease.preempted ? { reason: "tier_preempted_by_high" as const } : {}),
    };
    recordLifecycleEventBestEffort(poolStore.stateDir, {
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
    });
    return result;
  });
}

export function poolHeartbeat(options: {
  readonly pid?: number | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
} = {}): Effect.Effect<unknown, Fault, PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
    recordLifecycleEventBestEffort(undefined, {
      eventType: "liveness_intent",
      details: { state: "heartbeat", ...(options.pid !== undefined ? { pid: options.pid } : {}), local: true },
    });
    return { schema: "v1" as const, renewed: false, local: true, ...(options.pid !== undefined ? { pid: options.pid } : {}) };
  });
}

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

export function poolComplete(options: {
  readonly pid?: number | undefined;
  readonly delegationId?: string | undefined;
  readonly ownerId?: string | undefined;
  readonly parentAgentId?: string | undefined;
  readonly stateDir?: string | undefined;
  readonly selfEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly __bypassDelegationProxy?: boolean | undefined;
  readonly __rpcTransport?: PoolDelegationRpcTransport | undefined;
} = {}): Effect.Effect<{
  readonly schema: "v1";
  readonly completed: true;
  readonly releasedChildCount: number;
  readonly revokedDelegationIds: ReadonlyArray<string>;
  readonly unpinned: boolean;
}, Fault, PoolRuntimeEnv> {
  return Effect.gen(function* () {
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
    const nowMs = yield* Clock.currentTimeMillis;
    recordLifecycleEventBestEffort(effectiveStateDir, {
      eventType: "liveness_intent",
      createdAtMs: nowMs,
      delegationId: options.delegationId,
      agentId: options.parentAgentId,
      details: { state: "complete", ...(options.pid !== undefined ? { pid: options.pid } : {}) },
    });

    let releasedChildCount = 0;
    if (options.ownerId) {
      const released = yield* poolStore.releaseLeases({
        ownerId: options.ownerId,
        nextSlotState: "HOT_IDLE",
        reason: "workload-complete",
        nowMs,
      });
      releasedChildCount = released.length;
      yield* releaseWarmChildRemoteLocks(released, nowMs);
      if (released.length > 0) {
        recordLifecycleEventBestEffort(effectiveStateDir, {
          eventType: "cascade_reap",
          createdAtMs: nowMs,
          delegationId: options.delegationId,
          agentId: options.parentAgentId,
          details: {
            releasedChildCount,
            leaseIds: released.map((item) => item.lease.leaseId),
            reason: "workload-complete",
          },
        });
      }
    }

    const dlgStore = makePoolDelegationStore(effectiveStateDir);
    const bridgeIds = new Set<string>();
    if (options.delegationId) bridgeIds.add(options.delegationId);
    if (options.parentAgentId) {
      const parentRows = yield* Effect.orElseSucceed(
        dlgStore.listActiveForParent({ parentAgentId: options.parentAgentId, includeExpired: true }),
        () => [],
      );
      for (const row of parentRows) bridgeIds.add(row.delegationId);
    }
    for (const bridgeId of bridgeIds) stopReversePoolBridge(effectiveStateDir, bridgeId);
    const revoked = options.delegationId || options.parentAgentId
      ? yield* dlgStore.revokeForParent({
        delegationId: options.delegationId,
        parentAgentId: options.parentAgentId,
        nowMs,
      })
      : [];

    let unpinned = false;
    if (options.parentAgentId) {
      const receiptOpt = yield* Effect.serviceOption(ReceiptStore);
      if (receiptOpt._tag === "Some") {
        const pin = yield* Effect.orElseSucceed(receiptOpt.value.getPin(options.parentAgentId), () => undefined);
        if (pin) {
          revokePinCallerKeys(pin);
          const transportOpt = yield* Effect.serviceOption(VmTransport);
          if (transportOpt._tag === "Some" && pin.host && pin.sshUser) {
            yield* Effect.ignore(transportOpt.value.sshExec({
              host: pin.host,
              user: pin.sshUser,
              remoteCommand: "rm -f /tmp/cursor-use-lease.expires",
              connectTimeoutSeconds: 4,
              timeoutSeconds: 8,
            }));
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
      recordLifecycleEventBestEffort(effectiveStateDir, {
        eventType: "cascade_reap",
        createdAtMs: nowMs,
        delegationId: options.delegationId ?? revoked[0]?.delegationId,
        agentId: options.parentAgentId,
        details: {
          releasedChildCount: 0,
          reason: "workload-complete",
          ...(options.pid !== undefined ? { pid: options.pid } : {}),
        },
      });
    }

    return {
      schema: "v1" as const,
      completed: true as const,
      releasedChildCount,
      revokedDelegationIds: revoked.map((row) => row.delegationId),
      unpinned,
    };
  });
}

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
    const poolStoreOpt = yield* Effect.serviceOption(PoolStore);
    const effectiveStateDir = input.stateDir
      ?? (poolStoreOpt._tag === "Some" ? poolStoreOpt.value.stateDir : undefined)
      ?? defaultStateDir();
    const dlgStore = makePoolDelegationStore(effectiveStateDir);
    const revokedRes = yield* Effect.result(dlgStore.revokeForParent({
      parentAgentId: input.parentAgentId,
      parentLeaseId: input.parentLeaseId,
      delegationId: input.delegationId,
      nowMs: input.nowMs,
    }));
    if (revokedRes._tag === "Failure" || revokedRes.success.length === 0) {
      return { revokedDelegationIds: [], releasedChildCount: 0 };
    }
    const revokedDelegationIds = revokedRes.success.map((r) => r.delegationId);
    const poolStore = poolStoreOpt._tag === "Some" ? poolStoreOpt.value : makePoolStore(effectiveStateDir);
    let releasedChildCount = 0;

    for (const rec of revokedRes.success) {
      const childLeasesRes = yield* Effect.result(poolStore.listActiveLeases(rec.ownerId, input.nowMs));
      if (childLeasesRes._tag === "Failure" || childLeasesRes.success.length === 0) continue;
      const releaseRes = yield* Effect.result(poolRelease({
        ownerId: rec.ownerId,
        keepWarm: input.keepWarm ?? "15m",
        allowDirty: true,
        __bypassDelegationProxy: true,
      }).pipe(Effect.provideService(PoolStore, poolStore)));
      if (releaseRes._tag === "Success") {
        releasedChildCount += releaseRes.success.releasedCount;
        recordLifecycleEventBestEffort(effectiveStateDir, {
          eventType: "cascade_reap",
          delegationId: rec.delegationId,
          agentId: input.parentAgentId,
          details: { releasedChildCount: releaseRes.success.releasedCount, reason: "parent-delegation-revoked" },
        });
      } else {
        // Fallback: ensure SQLite child leases are released to HOT_IDLE even if SSH teardown is unreachable
        const fallback = yield* Effect.result(poolStore.releaseLeases({
          ownerId: rec.ownerId,
          nextSlotState: "HOT_IDLE",
          reason: "parent-delegation-revoked",
          nowMs: input.nowMs,
        }));
        if (fallback._tag === "Success") {
          releasedChildCount += fallback.success.length;
          const fenceNowMs = input.nowMs ?? (yield* Clock.currentTimeMillis);
          yield* releaseWarmChildRemoteLocks(fallback.success, fenceNowMs);
        }
      }
    }
    return { revokedDelegationIds, releasedChildCount };
  });
}

export function buildPoolServeDeps(
  stateDir: string = defaultStateDir(),
  overrides?: {
    readonly nowMs?: number | undefined;
  },
): PoolServeDeps<PoolRuntimeEnv> {
  const poolStore = makePoolStore(stateDir);
  return {
    stateDir,
    nowMs: overrides?.nowMs,
    acquire: (params) => poolAcquire({
      env: params.env,
      min: params.min,
      max: params.max,
      ownerId: params.ownerId,
      keepWarm: params.keepWarm,
      ttlSeconds: params.ttlSeconds,
      tier: params.tier,
      priority: params.priority,
      keepSimulator: params.keepSimulator,
      requestId: params.requestId,
      includeSelf: false,
      allowHostSlot0: false,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provideService(PoolStore, poolStore)),
    release: (params) => poolRelease({
      slotId: params.slotId,
      agentId: params.agentId,
      ownerId: params.ownerId,
      keepWarm: params.keepWarm,
      archive: false,
      allowDirty: true,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provideService(PoolStore, poolStore)),
    listActiveLeases: (ownerId, nowMs) => poolStore.listActiveLeases(ownerId, nowMs),
    listSlots: (nowMs) => poolStore.listSlots({ nowMs }),
    renew: (params) => poolRenew({
      slotId: params.slotId,
      agentId: params.agentId,
      ownerId: params.ownerId,
      leaseId: params.leaseId,
      ttlSeconds: params.ttlSeconds,
      recommendRolloverAfterSeconds: params.recommendRolloverAfterSeconds,
      enforceDelegatedOwner: true,
      nowMs: overrides?.nowMs,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provideService(PoolStore, poolStore)),
    complete: (params) => poolComplete({
      delegationId: params.delegationId,
      ownerId: params.ownerId,
      parentAgentId: params.parentAgentId,
      pid: params.pid,
      stateDir,
      __bypassDelegationProxy: true,
    }).pipe(Effect.provideService(PoolStore, poolStore)),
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
