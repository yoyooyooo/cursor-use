import type { Database } from "bun:sqlite";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomInt, timingSafeEqual } from "node:crypto";
import { accessSync, chmodSync, constants, existsSync, lstatSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { createConnection, createServer, type AddressInfo, type Server, type Socket } from "node:net";
import { homedir, userInfo } from "node:os";
import { join } from "node:path";
import { Clock, Context, Effect, Exit, FiberMap, Latch, Layer, Option, Redacted, Schedule, Stream, SynchronizedRef } from "effect";
import { Ndjson } from "effect/encoding";
import { formatIsoTimestamp, resolveNowMillis } from "../../kernel/clock.ts";
import { assertInput, Fault, redact, type SecretInput, unwrapSecret } from "../../kernel/errors.ts";
import { loadCursorUseEnv } from "../../platform/env-config.ts";
import { defaultStateDir } from "../../platform/quota.ts";
import { resolveStateDbTarget, StateDb, type StateDbService } from "../../platform/sqlite.ts";
import { runScopedCommand } from "../../platform/subprocess.ts";
import { emitLifecycleEventBestEffort } from "../../platform/trace.ts";

export const POOL_RPC_SCHEMA = "cursor-use.pool.rpc.v1" as const;
export const POOL_RPC_MAX_REQUEST_BYTES = 64 * 1024;
export const DEFAULT_DELEGATION_SLIDING_TTL_SECONDS = 900; // 15m
export const MIN_DELEGATION_SLIDING_TTL_SECONDS = 120; // 2m
export const MAX_DELEGATION_SLIDING_TTL_SECONDS = 86_400; // 24h
export const DEFAULT_DELEGATION_HARD_CEILING_SECONDS = 86_400; // 24h
export const DEFAULT_HARD_TTL_MS = DEFAULT_DELEGATION_HARD_CEILING_SECONDS * 1000;
export const MIN_DELEGATION_MAX_VMS = 1;
export const MAX_DELEGATION_MAX_VMS = 32;
export const DELEGATION_TOKEN_PREFIX = "cupd_";
export const DELEGATION_ID_PREFIX = "dlg_";
export const DELEGATION_OWNER_PREFIX = "delegated:";

export const POOL_RPC_METHODS = ["acquire", "release", "status", "ls", "heartbeat", "renew", "complete"] as const;
export type PoolRpcMethod = (typeof POOL_RPC_METHODS)[number];

export type PoolDelegationRecord = {
  readonly delegationId: string;
  readonly tokenHash: string;
  readonly parentAgentId?: string | undefined;
  readonly parentLeaseId?: string | undefined;
  readonly ownerId: string;
  readonly maxVms: number;
  readonly allowedEnvs: ReadonlyArray<string>;
  readonly slidingTtlSeconds: number;
  readonly hardExpiresAtMs: number;
  readonly expiresAtMs: number;
  readonly revokedAtMs?: number | undefined;
  readonly lastRenewedAtMs: number;
  readonly createdAt: string;
  readonly endpoint?: string | undefined;
};

export type DelegationPublicInfo = {
  readonly delegationId: string;
  readonly endpoint: string;
  readonly maxVms: number;
  readonly allowedEnvs: ReadonlyArray<string>;
  readonly slidingTtlSeconds: number;
  readonly expiresAt: string;
  readonly hardExpiresAt: string;
};

export type MintedDelegation = {
  readonly info: DelegationPublicInfo;
  readonly rawToken: string;
  readonly token: Redacted.Redacted<string>;
  readonly ownerId: string;
  readonly toJSON?: () => {
    readonly info: DelegationPublicInfo;
    readonly token: Redacted.Redacted<string>;
    readonly ownerId: string;
  };
};

export type PoolRpcRequest = {
  readonly schema: typeof POOL_RPC_SCHEMA;
  readonly token: string;
  readonly method: PoolRpcMethod;
  readonly params?: Record<string, unknown> | undefined;
};

export type PoolRpcResponse =
  | { readonly ok: true; readonly data: unknown }
  | { readonly ok: false; readonly error: { readonly code: string; readonly message: string; readonly details?: unknown } };

export type PoolDelegationCliOptions = {
  readonly delegatePool?: number | undefined;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
};

export type ValidatedDelegationSpec = {
  readonly maxVms: number;
  readonly allowedEnvs: ReadonlyArray<string>;
  readonly endpoint: string;
  readonly slidingTtlSeconds: number;
};

export type PoolDelegationRpcTransport = (input: {
  readonly endpoint: string;
  readonly requestJson: string;
  readonly timeoutMs?: number | undefined;
}) => Promise<string>;

export class PoolBridgeRpcTransport extends Context.Service<
  PoolBridgeRpcTransport,
  { readonly call: PoolDelegationRpcTransport }
>()("cursor-use/PoolBridgeRpcTransport") {}

const fallbackRpcTransportBox: { current: PoolDelegationRpcTransport | undefined } = { current: undefined };

export function setPoolDelegationRpcTransport(transport: PoolDelegationRpcTransport | undefined): void {
  fallbackRpcTransportBox.current = transport;
}

export interface PoolBridgeRegistryService {
  readonly register: (delegationId: string, latch: Latch.Latch) => Effect.Effect<void>;
  readonly unregister: (delegationId: string, latch: Latch.Latch) => Effect.Effect<void>;
  readonly signalStop: (delegationId: string) => Effect.Effect<boolean>;
  readonly signalStopSync: (delegationId: string) => boolean;
  readonly activeCount: Effect.Effect<number>;
}

export class PoolBridgeRegistry extends Context.Service<PoolBridgeRegistry, PoolBridgeRegistryService>()(
  "cursor-use/PoolBridgeRegistry",
) {}

export function makePoolBridgeRegistry(): PoolBridgeRegistryService {
  const mapRef = SynchronizedRef.makeUnsafe<ReadonlyMap<string, Latch.Latch>>(new Map());
  return {
    register: (delegationId, latch) =>
      SynchronizedRef.update(mapRef, (cur) => {
        const next = new Map(cur);
        next.set(delegationId, latch);
        return next;
      }),
    unregister: (delegationId, latch) =>
      SynchronizedRef.update(mapRef, (cur) => {
        if (cur.get(delegationId) !== latch) return cur;
        const next = new Map(cur);
        next.delete(delegationId);
        return next;
      }),
    signalStop: (delegationId) =>
      SynchronizedRef.modifyEffect(mapRef, (cur) => {
        const latch = cur.get(delegationId);
        if (!latch) return Effect.succeed([false, cur] as const);
        const next = new Map(cur);
        next.delete(delegationId);
        return latch.open.pipe(Effect.as([true, next] as const));
      }),
    signalStopSync: (delegationId) => {
      const cur = SynchronizedRef.getUnsafe(mapRef);
      const latch = cur.get(delegationId);
      if (!latch) return false;
      Latch.openUnsafe(latch);
      return true;
    },
    activeCount: Effect.map(SynchronizedRef.get(mapRef), (m) => m.size),
  };
}

const defaultPoolBridgeRegistry = makePoolBridgeRegistry();

export const PoolBridgeRegistryLive: Layer.Layer<PoolBridgeRegistry> = Layer.succeed(
  PoolBridgeRegistry,
  defaultPoolBridgeRegistry,
);

export function makePoolBridgeRegistryTestLayer(): Layer.Layer<PoolBridgeRegistry> {
  return Layer.sync(PoolBridgeRegistry, () => makePoolBridgeRegistry());
}

export function sha256Hex(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

export function constantTimeHashEqual(aHex: string, bHex: string): boolean {
  if (!/^[0-9a-f]{64}$/i.test(aHex) || !/^[0-9a-f]{64}$/i.test(bHex)) return false;
  const a = Buffer.from(aHex.toLowerCase(), "hex");
  const b = Buffer.from(bHex.toLowerCase(), "hex");
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

export function mintDelegationToken(): string {
  return `${DELEGATION_TOKEN_PREFIX}${randomBytes(24).toString("hex")}`;
}

export function mintDelegationId(): string {
  return `${DELEGATION_ID_PREFIX}${randomBytes(8).toString("hex")}`;
}

const DELEGATION_ENV_FALLBACK_PATHS = [
  "/dev/shm/cursor-slot/pool-delegation.env",
  "/tmp/cursor-use-delegation/pool-delegation.env",
] as const;

function parseDelegationEnvText(text: string): { readonly token?: string | undefined; readonly endpoint?: string | undefined } {
  let token: string | undefined;
  let endpoint: string | undefined;
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    const matched = line.match(/^(?:export\s+)?(CURSOR_USE_POOL_TOKEN|CURSOR_USE_POOL_ENDPOINT)=(.+)$/);
    if (!matched) continue;
    let value = matched[2]!.trim();
    if ((value.startsWith("'") && value.endsWith("'")) || (value.startsWith('"') && value.endsWith('"'))) {
      value = value.slice(1, -1);
    }
    if (matched[1] === "CURSOR_USE_POOL_TOKEN" && value.length > 0) token = value;
    if (matched[1] === "CURSOR_USE_POOL_ENDPOINT" && value.length > 0) endpoint = value;
  }
  return {
    ...(token ? { token } : {}),
    ...(endpoint ? { endpoint } : {}),
  };
}

function readRegularDelegationEnvFile(path: string): { readonly token?: string | undefined; readonly endpoint?: string | undefined } | undefined {
  try {
    const st = lstatSync(path);
    if (st.isSymbolicLink() || !st.isFile()) return undefined;
    accessSync(path, constants.R_OK);
    return parseDelegationEnvText(readFileSync(path, "utf8"));
  } catch {
    return undefined;
  }
}

/**
 * Prefer the on-disk pool-delegation.env (healed reverse-bridge port) over a stale process.env.
 * Explicit CURSOR_USE_POOL_ENV_FILE wins, then the well-known ephemeral paths, then process env.
 */
export function resolveDelegationEnvCredentials(
  env: Readonly<Record<string, string | undefined>> = process.env,
): {
  readonly token?: string | undefined;
  readonly endpoint?: string | undefined;
  readonly source: "file" | "env";
  readonly envFile?: string | undefined;
} {
  const candidates: string[] = [];
  const explicit = env.CURSOR_USE_POOL_ENV_FILE?.trim();
  if (explicit) candidates.push(explicit);
  for (const fallback of DELEGATION_ENV_FALLBACK_PATHS) {
    if (!candidates.includes(fallback)) candidates.push(fallback);
  }
  for (const path of candidates) {
    const parsed = readRegularDelegationEnvFile(path);
    if (!parsed) continue;
    const token = parsed.token || env.CURSOR_USE_POOL_TOKEN?.trim() || undefined;
    const endpoint = parsed.endpoint || env.CURSOR_USE_POOL_ENDPOINT?.trim() || undefined;
    if (!token && !endpoint) continue;
    return {
      ...(token ? { token } : {}),
      ...(endpoint ? { endpoint } : {}),
      source: "file",
      envFile: path,
    };
  }
  const token = env.CURSOR_USE_POOL_TOKEN?.trim() || undefined;
  const endpoint = env.CURSOR_USE_POOL_ENDPOINT?.trim() || undefined;
  return {
    ...(token ? { token } : {}),
    ...(endpoint ? { endpoint } : {}),
    source: "env",
  };
}

export function isDelegationProxyEnvActive(env: Readonly<Record<string, string | undefined>> = process.env): boolean {
  const creds = resolveDelegationEnvCredentials(env);
  return Boolean(creds.token && creds.endpoint);
}

export function readActiveDelegationCredentials(
  env: Readonly<Record<string, string | undefined>> = process.env,
): { readonly token: string; readonly endpoint: string } | undefined {
  const creds = resolveDelegationEnvCredentials(env);
  if (!creds.token || !creds.endpoint) return undefined;
  return { token: creds.token, endpoint: creds.endpoint };
}

export function shellQuoteDelegation(value: string): string {
  return `'${value.replace(/'/g, `'\\''`)}'`;
}

export function parseAllowedEnvs(
  raw: string | ReadonlyArray<string> | undefined,
  defaultEnv?: string | undefined,
): ReadonlyArray<string> {
  const list: string[] = [];
  if (typeof raw === "string") {
    for (const part of raw.split(",")) {
      const trimmed = part.trim();
      if (trimmed.length > 0 && !list.includes(trimmed)) list.push(trimmed);
    }
  } else if (Array.isArray(raw)) {
    for (const item of raw) {
      for (const part of String(item).split(",")) {
        const trimmed = part.trim();
        if (trimmed.length > 0 && !list.includes(trimmed)) list.push(trimmed);
      }
    }
  }
  if (list.length === 0 && defaultEnv && defaultEnv.trim().length > 0) {
    list.push(defaultEnv.trim());
  }
  return list;
}

export function detectTailscaleSshEndpoint(options?: {
  readonly runTailscaleStatus?: () => string | null;
  readonly currentUser?: string | undefined;
}): string | undefined {
  let rawJson: string | null = null;
  if (options?.runTailscaleStatus) {
    rawJson = options.runTailscaleStatus();
  } else {
    try {
      const res = Bun.spawnSync(["tailscale", "status", "--json"], {
        stdout: "pipe",
        stderr: "pipe",
      });
      if (res.exitCode === 0) {
        rawJson = res.stdout.toString("utf8");
      }
    } catch {
      return undefined;
    }
  }
  if (!rawJson) return undefined;
  try {
    const parsed = JSON.parse(rawJson) as {
      Self?: { DNSName?: unknown; TailscaleIPs?: unknown };
    };
    const rawDns = typeof parsed?.Self?.DNSName === "string"
      ? parsed.Self.DNSName.trim().replace(/\.$/, "")
      : "";
    const ips = Array.isArray(parsed?.Self?.TailscaleIPs) ? parsed.Self!.TailscaleIPs : [];
    const firstIp = typeof ips[0] === "string" ? ips[0].trim() : "";
    const host = rawDns || firstIp;
    if (!host) return undefined;
    const user = options?.currentUser?.trim()
      || (() => {
        try {
          return userInfo().username;
        } catch {
          return process.env.USER?.trim() || "ubuntu";
        }
      })();
    return `ssh://${user}@${host}`;
  } catch {
    return undefined;
  }
}

export function validatePoolDelegationEndpoint(endpoint: string): string {
  const trimmed = endpoint.trim();
  assertInput(trimmed.length > 0, "Pool delegation endpoint cannot be empty.");
  if (trimmed === "reverse") {
    return "reverse";
  }
  if (trimmed.startsWith("local://")) {
    const localPath = trimmed.slice("local://".length);
    assertInput(localPath.length > 0, "local:// delegation endpoint must specify a state directory path.");
    return trimmed;
  }
  if (trimmed.startsWith("tcp://")) {
    parseLoopbackTcpEndpoint(trimmed);
    return trimmed;
  }
  if (trimmed.startsWith("ssh://")) {
    const parsed = parseSshEndpoint(trimmed);
    assertInput(Boolean(parsed.host), "ssh:// delegation endpoint must include a host.");
    return trimmed;
  }
  throw new Fault({
    code: "INVALID_INPUT",
    message: `Invalid pool delegation endpoint "${trimmed}". Expected "reverse", tcp://127.0.0.1:<port>, ssh://[user@]host[:port], or local://<stateDir>.`,
  });
}

export function parseLoopbackTcpEndpoint(endpoint: string): {
  readonly host: "127.0.0.1" | "localhost";
  readonly port: number;
} {
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Invalid TCP delegation endpoint "${endpoint}". Expected tcp://127.0.0.1:<port>.`,
    });
  }
  assertInput(url.protocol === "tcp:", `Expected tcp:// endpoint protocol, got "${url.protocol}".`);
  assertInput(!url.username && !url.password, "tcp:// delegation endpoint must not contain userinfo.");
  const host = url.hostname.trim().toLowerCase();
  if (host !== "127.0.0.1" && host !== "localhost") {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Refusing non-loopback tcp:// delegation endpoint host "${url.hostname}"; only 127.0.0.1 or localhost is permitted.`,
    });
  }
  const port = url.port ? Number.parseInt(url.port, 10) : Number.NaN;
  assertInput(Number.isInteger(port) && port >= 1 && port <= 65535, "tcp:// delegation endpoint requires a valid port (1-65535).");
  return { host, port };
}

export function parseSshEndpoint(endpoint: string): {
  readonly user?: string | undefined;
  readonly host: string;
  readonly port?: number | undefined;
} {
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Invalid SSH endpoint URL "${endpoint}". Expected ssh://[user@]host[:port].`,
    });
  }
  assertInput(url.protocol === "ssh:", `Expected ssh:// endpoint protocol, got "${url.protocol}".`);
  const host = url.hostname.trim();
  assertInput(host.length > 0 && !/[\s\0\r\n]/.test(host), "Invalid host in SSH endpoint URL.");
  const user = url.username ? decodeURIComponent(url.username) : undefined;
  if (user !== undefined) {
    assertInput(/^[A-Za-z0-9._-]+$/.test(user), "Invalid user in SSH endpoint URL.");
  }
  const port = url.port ? Number.parseInt(url.port, 10) : undefined;
  if (port !== undefined) {
    assertInput(Number.isInteger(port) && port >= 1 && port <= 65535, "Invalid port in SSH endpoint URL.");
  }
  return { ...(user ? { user } : {}), host, ...(port !== undefined ? { port } : {}) };
}

export function assertDelegatedLinuxMaster(input: { readonly windows: boolean; readonly macos: boolean }): void {
  if (input.windows || input.macos) {
    throw new Fault({
      code: "UNSUPPORTED_DELEGATION_PLATFORM",
      message: "Cross-day --delegate-pool Slot-0 masters are only supported on Linux environments.",
    });
  }
}

export function delegationParamsIncludeNestedPool(value: unknown): boolean {
  return value === true
    || (typeof value === "number" && value > 0)
    || (typeof value === "string" && value.trim().length > 0 && value.trim() !== "0");
}

export function validateDelegatePoolOptions(input: {
  readonly delegatePool: number;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
  readonly defaultEnv?: string | undefined;
  readonly slidingTtlSeconds?: number | undefined;
  readonly env?: Readonly<Record<string, string | undefined>> | undefined;
  readonly detectEndpoint?: (() => string | undefined) | undefined;
  readonly defaultToReverseBridge?: boolean | undefined;
}): ValidatedDelegationSpec {
  const maxVms = input.delegatePool;
  assertInput(
    Number.isInteger(maxVms) && maxVms >= MIN_DELEGATION_MAX_VMS && maxVms <= MAX_DELEGATION_MAX_VMS,
    `--delegate-pool must be an integer between ${MIN_DELEGATION_MAX_VMS} and ${MAX_DELEGATION_MAX_VMS}.`,
  );
  const slidingTtlSeconds = input.slidingTtlSeconds ?? DEFAULT_DELEGATION_SLIDING_TTL_SECONDS;
  assertInput(
    Number.isInteger(slidingTtlSeconds)
      && slidingTtlSeconds >= MIN_DELEGATION_SLIDING_TTL_SECONDS
      && slidingTtlSeconds <= MAX_DELEGATION_SLIDING_TTL_SECONDS,
    `slidingTtlSeconds must be an integer between ${MIN_DELEGATION_SLIDING_TTL_SECONDS} and ${MAX_DELEGATION_SLIDING_TTL_SECONDS}.`,
  );
  const allowedEnvs = parseAllowedEnvs(input.delegateEnvs, input.defaultEnv);
  assertInput(
    allowedEnvs.length > 0,
    "--delegate-pool requires at least one allowed environment (pass --env or --delegate-envs a,b).",
  );
  const envVars = input.env ?? process.env;
  const candidateEndpoint = input.delegateEndpoint?.trim()
    || envVars.CURSOR_USE_POOL_ENDPOINT?.trim()
    || (input.defaultToReverseBridge ? "reverse" : undefined)
    || (input.detectEndpoint ?? detectTailscaleSshEndpoint)();
  if (!candidateEndpoint) {
    throw new Fault({
      code: "INVALID_INPUT",
      message: "Unable to auto-detect control-plane Tailscale endpoint for --delegate-pool. Pass --delegate-endpoint ssh://user@host explicitly.",
    });
  }
  const endpoint = validatePoolDelegationEndpoint(candidateEndpoint);
  return { maxVms, allowedEnvs, endpoint, slidingTtlSeconds };
}

type DelegationRow = {
  delegation_id: string;
  token_hash: string;
  parent_agent_id: string | null;
  parent_lease_id: string | null;
  owner_id: string;
  max_vms: number;
  allowed_envs_json: string;
  sliding_ttl_seconds: number;
  hard_expires_at_ms: number;
  expires_at_ms: number;
  revoked_at_ms: number | null;
  last_renewed_at_ms: number;
  created_at: string;
  endpoint: string | null;
  hard_ttl_ms: number;
};

function rowToDelegation(row: DelegationRow): PoolDelegationRecord {
  let allowedEnvs: string[] = [];
  try {
    const parsed = JSON.parse(row.allowed_envs_json);
    if (Array.isArray(parsed)) {
      allowedEnvs = parsed.filter((x): x is string => typeof x === "string" && x.length > 0);
    }
  } catch {
    allowedEnvs = [];
  }
  return {
    delegationId: row.delegation_id,
    tokenHash: row.token_hash,
    ...(row.parent_agent_id ? { parentAgentId: row.parent_agent_id } : {}),
    ...(row.parent_lease_id ? { parentLeaseId: row.parent_lease_id } : {}),
    ownerId: row.owner_id,
    maxVms: row.max_vms,
    allowedEnvs,
    slidingTtlSeconds: row.sliding_ttl_seconds,
    hardExpiresAtMs: row.hard_expires_at_ms,
    expiresAtMs: row.expires_at_ms,
    ...(row.revoked_at_ms !== null ? { revokedAtMs: row.revoked_at_ms } : {}),
    lastRenewedAtMs: row.last_renewed_at_ms,
    createdAt: row.created_at,
    ...(row.endpoint ? { endpoint: row.endpoint } : {}),
  };
}

export function toDelegationPublicInfo(record: PoolDelegationRecord, endpoint: string): DelegationPublicInfo {
  return {
    delegationId: record.delegationId,
    endpoint,
    maxVms: record.maxVms,
    allowedEnvs: record.allowedEnvs,
    slidingTtlSeconds: record.slidingTtlSeconds,
    expiresAt: new Date(record.expiresAtMs).toISOString(),
    hardExpiresAt: new Date(record.hardExpiresAtMs).toISOString(),
  };
}

function ensurePoolDelegationsSchema(db: Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS pool_delegations (
      delegation_id TEXT PRIMARY KEY,
      token_hash TEXT NOT NULL UNIQUE,
      parent_agent_id TEXT,
      parent_lease_id TEXT,
      owner_id TEXT NOT NULL,
      max_vms INTEGER NOT NULL CHECK (max_vms >= 1 AND max_vms <= 32),
      allowed_envs_json TEXT NOT NULL,
      sliding_ttl_seconds INTEGER NOT NULL CHECK (sliding_ttl_seconds >= 120 AND sliding_ttl_seconds <= 86400),
      hard_ttl_ms INTEGER NOT NULL DEFAULT 86400000,
      hard_expires_at_ms INTEGER NOT NULL,
      expires_at_ms INTEGER NOT NULL,
      revoked_at_ms INTEGER,
      last_renewed_at_ms INTEGER NOT NULL,
      created_at TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_pool_delegations_parent_agent
      ON pool_delegations(parent_agent_id) WHERE revoked_at_ms IS NULL;
    CREATE INDEX IF NOT EXISTS idx_pool_delegations_parent_lease
      ON pool_delegations(parent_lease_id) WHERE revoked_at_ms IS NULL;
    CREATE TABLE IF NOT EXISTS pool_delegation_reservations (
      reservation_id TEXT PRIMARY KEY,
      delegation_id TEXT NOT NULL,
      reserved_count INTEGER NOT NULL CHECK (reserved_count >= 1),
      expires_at_ms INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_pool_delegation_res_dlg
      ON pool_delegation_reservations(delegation_id, expires_at_ms);
  `);
  const columns = db.query<{ name: string }, []>("PRAGMA table_info(pool_delegations)").all();
  if (!columns.some((column) => column.name === "endpoint")) {
    try { db.exec("ALTER TABLE pool_delegations ADD COLUMN endpoint TEXT"); }
    catch (e) { if (!String(e).toLowerCase().includes("duplicate column")) throw e; }
  }
  if (!columns.some((column) => column.name === "hard_ttl_ms")) {
    try { db.exec("ALTER TABLE pool_delegations ADD COLUMN hard_ttl_ms INTEGER NOT NULL DEFAULT 86400000"); }
    catch (e) { if (!String(e).toLowerCase().includes("duplicate column")) throw e; }
  }
}

export function makePoolDelegationStore(target: string | StateDbService = defaultStateDir()) {
  const stateDb = resolveStateDbTarget(target);
  const using = <A>(body: (db: Database) => A): Effect.Effect<A, Fault> =>
    stateDb.using(
      "Unable to read or update cursor-use pool delegations ledger.",
      "pool_delegations_v1",
      ensurePoolDelegationsSchema,
      body,
    );
  const withNow = <A>(
    explicitNowMs: number | undefined,
    body: (db: Database, nowMs: number) => A,
  ): Effect.Effect<A, Fault> =>
    stateDb.usingAt(
      "Unable to read or update cursor-use pool delegations ledger.",
      "pool_delegations_v1",
      ensurePoolDelegationsSchema,
      explicitNowMs,
      body,
    );

  return {
    stateDir: stateDb.stateDir,
    databasePath: stateDb.databasePath,

    mint: (input: {
      readonly endpoint: string;
      readonly maxVms: number;
      readonly allowedEnvs: ReadonlyArray<string>;
      readonly parentAgentId?: string | undefined;
      readonly parentLeaseId?: string | undefined;
      readonly slidingTtlSeconds?: number | undefined;
      readonly parentTtlSeconds?: number | undefined;
      readonly hardTtlMs?: number | undefined;
      readonly nowMs?: number | undefined;
    }): Effect.Effect<MintedDelegation, Fault> => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      assertInput(
        Number.isInteger(input.maxVms) && input.maxVms >= MIN_DELEGATION_MAX_VMS && input.maxVms <= MAX_DELEGATION_MAX_VMS,
        `maxVms must be ${MIN_DELEGATION_MAX_VMS}..${MAX_DELEGATION_MAX_VMS}.`,
      );
      assertInput(input.allowedEnvs.length > 0, "allowedEnvs must be non-empty.");
      const slidingTtlSeconds = input.slidingTtlSeconds ?? DEFAULT_DELEGATION_SLIDING_TTL_SECONDS;
      assertInput(
        Number.isInteger(slidingTtlSeconds)
          && slidingTtlSeconds >= MIN_DELEGATION_SLIDING_TTL_SECONDS
          && slidingTtlSeconds <= MAX_DELEGATION_SLIDING_TTL_SECONDS,
        `slidingTtlSeconds must be ${MIN_DELEGATION_SLIDING_TTL_SECONDS}..${MAX_DELEGATION_SLIDING_TTL_SECONDS}.`,
      );
      const hardTtlMs = input.hardTtlMs ?? DEFAULT_HARD_TTL_MS;
      assertInput(
        Number.isInteger(hardTtlMs) && hardTtlMs >= 60_000 && hardTtlMs <= 86_400 * 30 * 1000,
        "hardTtlMs must be an integer between 60000 and 2592000000.",
      );
      const hardExpiresAtMs = nowMs + hardTtlMs;
      const expiresAtMs = Math.min(hardExpiresAtMs, nowMs + slidingTtlSeconds * 1000);
      const delegationId = mintDelegationId();
      const rawToken = mintDelegationToken();
      const tokenHash = sha256Hex(rawToken);
      const ownerId = `${DELEGATION_OWNER_PREFIX}${delegationId}`;
      const createdAt = formatIsoTimestamp(nowMs);

      db.query(`
        INSERT INTO pool_delegations (
          delegation_id, token_hash, parent_agent_id, parent_lease_id, owner_id,
          max_vms, allowed_envs_json, sliding_ttl_seconds, hard_ttl_ms, hard_expires_at_ms,
          expires_at_ms, revoked_at_ms, last_renewed_at_ms, created_at, endpoint
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
      `).run(
        delegationId,
        tokenHash,
        input.parentAgentId ?? null,
        input.parentLeaseId ?? null,
        ownerId,
        input.maxVms,
        JSON.stringify(input.allowedEnvs),
        slidingTtlSeconds,
        hardTtlMs,
        hardExpiresAtMs,
        expiresAtMs,
        nowMs,
        createdAt,
        input.endpoint,
      );

      const saved = rowToDelegation(
        db.query<DelegationRow, [string]>("SELECT * FROM pool_delegations WHERE delegation_id = ?").get(delegationId)!,
      );
      const info = toDelegationPublicInfo(saved, input.endpoint);
      const token = Redacted.make(rawToken);
      return {
        info,
        rawToken,
        token,
        ownerId,
        toJSON: () => ({ info, token, ownerId }),
      };
    }).immediate()),

    authenticateAndSlide: (rawToken: SecretInput, nowMs?: number | undefined): Effect.Effect<PoolDelegationRecord, Fault> =>
      withNow(nowMs, (db, resolvedNowMs) => db.transaction(() => {
        const trimmed = (unwrapSecret(rawToken) ?? "").trim();
        if (!trimmed || !trimmed.startsWith(DELEGATION_TOKEN_PREFIX)) {
          throw new Fault({
            code: "POOL_DELEGATION_UNAUTHORIZED",
            message: "Missing or malformed pool delegation token.",
          });
        }
        const computedHash = sha256Hex(trimmed);
        const row = db.query<DelegationRow, [string]>(
          "SELECT * FROM pool_delegations WHERE token_hash = ?",
        ).get(computedHash);
        if (!row || !constantTimeHashEqual(row.token_hash, computedHash)) {
          throw new Fault({
            code: "POOL_DELEGATION_UNAUTHORIZED",
            message: "Invalid pool delegation token.",
          });
        }
        if (row.revoked_at_ms !== null) {
          throw new Fault({
            code: "POOL_DELEGATION_UNAUTHORIZED",
            message: `Pool delegation "${row.delegation_id}" has been revoked.`,
          });
        }
        if (resolvedNowMs >= row.expires_at_ms || resolvedNowMs >= row.hard_expires_at_ms) {
          throw new Fault({
            code: "POOL_DELEGATION_EXPIRED",
            message: `Pool delegation "${row.delegation_id}" has expired.`,
          });
        }
        const nextExpiresAtMs = Math.min(row.hard_expires_at_ms, resolvedNowMs + row.sliding_ttl_seconds * 1000);
        db.query(
          "UPDATE pool_delegations SET expires_at_ms = ?, last_renewed_at_ms = ? WHERE delegation_id = ?",
        ).run(nextExpiresAtMs, resolvedNowMs, row.delegation_id);
        return rowToDelegation({
          ...row,
          expires_at_ms: nextExpiresAtMs,
          last_renewed_at_ms: resolvedNowMs,
        });
      }).immediate()),

    renewForParent: (input: {
      readonly parentAgentId?: string | undefined;
      readonly parentLeaseId?: string | undefined;
      readonly extendHardCeilingSeconds?: number | undefined;
      readonly extendMs?: number | undefined;
      readonly allowExpiredIfNotRevoked?: boolean | undefined;
      readonly nowMs?: number | undefined;
    }): Effect.Effect<ReadonlyArray<PoolDelegationRecord>, Fault> => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      if (!input.parentAgentId && !input.parentLeaseId) return [];
      const clauses = ["revoked_at_ms IS NULL"];
      const params: Array<string | number> = [];
      if (!input.allowExpiredIfNotRevoked) {
        clauses.push("expires_at_ms > ?");
        params.push(nowMs);
      }
      if (input.parentAgentId && input.parentLeaseId) {
        clauses.push("(parent_agent_id = ? OR parent_lease_id = ?)");
        params.push(input.parentAgentId, input.parentLeaseId);
      } else if (input.parentAgentId) {
        clauses.push("parent_agent_id = ?");
        params.push(input.parentAgentId);
      } else if (input.parentLeaseId) {
        clauses.push("parent_lease_id = ?");
        params.push(input.parentLeaseId);
      }
      const rows = db.query<DelegationRow, Array<string | number>>(
        `SELECT * FROM pool_delegations WHERE ${clauses.join(" AND ")}`,
      ).all(...params);
      const updated: PoolDelegationRecord[] = [];
      for (const row of rows) {
        const storedHardTtlMs = Number.isInteger(row.hard_ttl_ms) && row.hard_ttl_ms >= 60_000
          ? row.hard_ttl_ms
          : DEFAULT_HARD_TTL_MS;
        const extendByMs = input.extendMs
          ?? (input.extendHardCeilingSeconds !== undefined
            ? input.extendHardCeilingSeconds * 1000
            : storedHardTtlMs);
        const nextHardMs = Math.max(row.hard_expires_at_ms, nowMs + extendByMs);
        const nextExpiresAtMs = Math.min(nextHardMs, nowMs + row.sliding_ttl_seconds * 1000);
        db.query(
          "UPDATE pool_delegations SET hard_expires_at_ms = ?, expires_at_ms = ?, last_renewed_at_ms = ? WHERE delegation_id = ?",
        ).run(nextHardMs, nextExpiresAtMs, nowMs, row.delegation_id);
        updated.push(rowToDelegation({
          ...row,
          hard_expires_at_ms: nextHardMs,
          expires_at_ms: nextExpiresAtMs,
          last_renewed_at_ms: nowMs,
        }));
      }
      return updated;
    }).immediate()),

    revokeForParent: (input: {
      readonly parentAgentId?: string | undefined;
      readonly parentLeaseId?: string | undefined;
      readonly delegationId?: string | undefined;
      readonly nowMs?: number | undefined;
    }): Effect.Effect<ReadonlyArray<PoolDelegationRecord>, Fault> => withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
      if (!input.parentAgentId && !input.parentLeaseId && !input.delegationId) return [];
      const orClauses: string[] = [];
      const params: string[] = [];
      if (input.parentAgentId) {
        orClauses.push("parent_agent_id = ?");
        params.push(input.parentAgentId);
      }
      if (input.parentLeaseId) {
        orClauses.push("parent_lease_id = ?");
        params.push(input.parentLeaseId);
      }
      if (input.delegationId) {
        orClauses.push("delegation_id = ?");
        params.push(input.delegationId);
      }
      const rows = db.query<DelegationRow, string[]>(
        `SELECT * FROM pool_delegations WHERE revoked_at_ms IS NULL AND (${orClauses.join(" OR ")})`,
      ).all(...params);
      const revoked: PoolDelegationRecord[] = [];
      for (const row of rows) {
        db.query(
          "UPDATE pool_delegations SET revoked_at_ms = ? WHERE delegation_id = ? AND revoked_at_ms IS NULL",
        ).run(nowMs, row.delegation_id);
        stopReversePoolBridge(stateDb.stateDir, row.delegation_id);
        revoked.push(rowToDelegation({ ...row, revoked_at_ms: nowMs }));
      }
      return revoked;
    }).immediate()).pipe(
      Effect.tap((revoked) =>
        Effect.gen(function* () {
          if (revoked.length === 0) return;
          const regOpt = yield* Effect.serviceOption(PoolBridgeRegistry);
          if (Option.isSome(regOpt)) {
            for (const row of revoked) {
              yield* regOpt.value.signalStop(row.delegationId);
            }
          }
        }),
      ),
    ),

    listActiveForParent: (input: {
      readonly parentAgentId?: string | undefined;
      readonly parentLeaseId?: string | undefined;
      readonly delegationId?: string | undefined;
      readonly nowMs?: number | undefined;
      readonly includeExpired?: boolean | undefined;
      readonly includeRevoked?: boolean | undefined;
    } | string): Effect.Effect<ReadonlyArray<PoolDelegationRecord>, Fault> => {
      const normalized = typeof input === "string" ? { parentAgentId: input } : input;
      return withNow(normalized.nowMs, (db, nowMs) => db.transaction(() => {
        if (!normalized.parentAgentId && !normalized.parentLeaseId && !normalized.delegationId) return [];
        const orClauses: string[] = [];
        const params: Array<string | number> = [];
        if (normalized.parentAgentId) {
          orClauses.push("parent_agent_id = ?");
          params.push(normalized.parentAgentId);
        }
        if (normalized.parentLeaseId) {
          orClauses.push("parent_lease_id = ?");
          params.push(normalized.parentLeaseId);
        }
        if (normalized.delegationId) {
          orClauses.push("delegation_id = ?");
          params.push(normalized.delegationId);
        }
        const revokedSql = normalized.includeRevoked ? "" : "revoked_at_ms IS NULL AND ";
        const expirySql = normalized.includeExpired ? "" : " AND expires_at_ms > ?";
        if (!normalized.includeExpired) params.push(nowMs);
        return db.query<DelegationRow, Array<string | number>>(
          `SELECT * FROM pool_delegations WHERE ${revokedSql}(${orClauses.join(" OR ")})${expirySql}`,
        ).all(...params).map(rowToDelegation);
      }).immediate());
    },

    updateEndpoint: (delegationId: string, endpoint: string): Effect.Effect<void, Fault> => using((db) => db.transaction(() => {
      const validated = validatePoolDelegationEndpoint(endpoint);
      db.query("UPDATE pool_delegations SET endpoint = ? WHERE delegation_id = ?").run(validated, delegationId);
    }).immediate()),

    bindParent: (input: {
      readonly delegationId: string;
      readonly parentAgentId?: string | undefined;
      readonly parentLeaseId?: string | undefined;
    }): Effect.Effect<void, Fault> => using((db) => db.transaction(() => {
      db.query(
        `UPDATE pool_delegations
         SET parent_agent_id = COALESCE(?, parent_agent_id),
             parent_lease_id = COALESCE(?, parent_lease_id)
         WHERE delegation_id = ?`,
      ).run(input.parentAgentId ?? null, input.parentLeaseId ?? null, input.delegationId);
    }).immediate()),

    reserveQuota: (input: {
      readonly delegationId: string;
      readonly ownerId: string;
      readonly maxVms: number;
      readonly requestedMin: number;
      readonly requestedMax: number;
      readonly observedActiveCount: number;
      readonly nowMs?: number | undefined;
      readonly reservationTtlMs?: number | undefined;
    }): Effect.Effect<{ readonly reservationId: string; readonly effectiveMax: number }, Fault> =>
      withNow(input.nowMs, (db, nowMs) => db.transaction(() => {
        const dlgRow = db.query<{ revoked_at_ms: number | null; expires_at_ms: number; hard_expires_at_ms: number }, [string]>(
          "SELECT revoked_at_ms, expires_at_ms, hard_expires_at_ms FROM pool_delegations WHERE delegation_id = ?",
        ).get(input.delegationId);
        if (!dlgRow || dlgRow.revoked_at_ms !== null) {
          throw new Fault({
            code: "POOL_DELEGATION_UNAUTHORIZED",
            message: `Pool delegation "${input.delegationId}" has been revoked.`,
          });
        }
        if (nowMs >= Math.min(dlgRow.expires_at_ms, dlgRow.hard_expires_at_ms)) {
          throw new Fault({
            code: "POOL_DELEGATION_EXPIRED",
            message: `Pool delegation "${input.delegationId}" has expired.`,
          });
        }
        const ttlMs = input.reservationTtlMs ?? 120_000;
        db.query("DELETE FROM pool_delegation_reservations WHERE expires_at_ms <= ?").run(nowMs);

        let sqlActive = 0;
        const hasLeasesTbl = db.query<{ name: string }, []>(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'pool_leases'",
        ).get();
        if (hasLeasesTbl) {
          const row = db.query<{ cnt: number }, [string, number]>(
            "SELECT COUNT(*) AS cnt FROM pool_leases WHERE owner_id = ? AND released_at_ms IS NULL AND expires_at_ms > ?",
          ).get(input.ownerId, nowMs);
          sqlActive = row?.cnt ?? 0;
        }
        const activeCount = Math.max(sqlActive, input.observedActiveCount);
        const resRow = db.query<{ total: number | null }, [string, number]>(
          "SELECT SUM(reserved_count) AS total FROM pool_delegation_reservations WHERE delegation_id = ? AND expires_at_ms > ?",
        ).get(input.delegationId, nowMs);
        const reservedCount = resRow?.total ?? 0;
        const usedTotal = activeCount + reservedCount;
        const remaining = Math.max(0, input.maxVms - usedTotal);
        if (usedTotal + input.requestedMin > input.maxVms) {
          throw new Fault({
            code: "POOL_DELEGATION_QUOTA_EXCEEDED",
            message: `Delegation "${input.delegationId}" quota exceeded: active=${activeCount}, reserved=${reservedCount}, requestedMin=${input.requestedMin}, maxVms=${input.maxVms}.`,
            details: {
              activeLeases: activeCount,
              reservedVms: reservedCount,
              remainingVms: remaining,
              maxVms: input.maxVms,
              requestedMin: input.requestedMin,
            },
          });
        }
        const effectiveMax = Math.min(input.requestedMax, remaining);
        const reservationId = `rsv_${randomBytes(12).toString("hex")}`;
        db.query(
          "INSERT INTO pool_delegation_reservations (reservation_id, delegation_id, reserved_count, expires_at_ms) VALUES (?, ?, ?, ?)",
        ).run(reservationId, input.delegationId, effectiveMax, nowMs + ttlMs);
        return { reservationId, effectiveMax };
      }).immediate()),

    releaseQuotaReservation: (reservationId: string): Effect.Effect<void, Fault> =>
      using((db) => db.transaction(() => {
        db.query("DELETE FROM pool_delegation_reservations WHERE reservation_id = ?").run(reservationId);
      }).immediate()),

    isDelegationRevoked: (delegationId: string): Effect.Effect<boolean, Fault> =>
      using((db) => {
        const row = db.query<{ revoked_at_ms: number | null }, [string]>(
          "SELECT revoked_at_ms FROM pool_delegations WHERE delegation_id = ?",
        ).get(delegationId);
        return !row || row.revoked_at_ms !== null;
      }),

    isDelegationLive: (delegationId: string, nowMs?: number | undefined): Effect.Effect<boolean, Fault> =>
      withNow(nowMs, (db, resolvedNowMs) => {
        const row = db.query<{ revoked_at_ms: number | null; expires_at_ms: number; hard_expires_at_ms: number }, [string]>(
          "SELECT revoked_at_ms, expires_at_ms, hard_expires_at_ms FROM pool_delegations WHERE delegation_id = ?",
        ).get(delegationId);
        if (!row || row.revoked_at_ms !== null) return false;
        return resolvedNowMs < Math.min(row.expires_at_ms, row.hard_expires_at_ms);
      }),
  };
}

export type PoolDelegationStoreService = ReturnType<typeof makePoolDelegationStore>;

export class PoolDelegationStore extends Context.Service<PoolDelegationStore, PoolDelegationStoreService>()(
  "cursor-use/PoolDelegationStore",
) {}
export const PoolDelegationStoreTag = PoolDelegationStore;

export const PoolDelegationStoreLive: Layer.Layer<PoolDelegationStore> = Layer.effect(
  PoolDelegationStore,
  Effect.gen(function* () {
    const dbOpt = yield* Effect.serviceOption(StateDb);
    return makePoolDelegationStore(Option.isSome(dbOpt) ? dbOpt.value : defaultStateDir());
  }),
);

export function resolvePoolDelegationStore(
  explicitDir?: string | undefined,
): Effect.Effect<PoolDelegationStoreService> {
  return Effect.gen(function* () {
    const svcOpt = yield* Effect.serviceOption(PoolDelegationStore);
    if (
      Option.isSome(svcOpt)
      && (explicitDir === undefined || svcOpt.value.stateDir === undefined || svcOpt.value.stateDir === explicitDir)
    ) {
      return svcOpt.value;
    }
    return makePoolDelegationStore(explicitDir);
  });
}

/** Mint a delegation. `hardTtlMs` defaults to 24h and is replayed by `renewForParent`. */
export function createPoolDelegation(
  store: PoolDelegationStoreService,
  input: Parameters<PoolDelegationStoreService["mint"]>[0],
) {
  return store.mint(input);
}

export function buildDelegationEndpointHealScript(ephemeralRoot: string, endpoint: string): string {
  const root = shellQuoteDelegation(ephemeralRoot);
  const quotedEndpoint = shellQuoteDelegation(endpoint);
  return [
    "set -eu",
    "umask 077",
    `EPHEM=${root}`,
    'if [ -L "$EPHEM" ]; then echo "refusing symlinked ephemeral root" >&2; exit 2; fi',
    'mkdir -p -m 0700 "$EPHEM"',
    'ENV_FILE="$EPHEM/pool-delegation.env"',
    'if [ -L "$ENV_FILE" ]; then echo "refusing symlinked pool-delegation.env" >&2; exit 2; fi',
    'TOKEN=""',
    'if [ -f "$ENV_FILE" ]; then',
    "  TOKEN=$(sed -n 's/^export CURSOR_USE_POOL_TOKEN=//p; s/^CURSOR_USE_POOL_TOKEN=//p' \"$ENV_FILE\" | tail -n 1 | tr -d \"'\\\"\")",
    "fi",
    'TMP="$ENV_FILE.tmp.$$"',
    "{",
    "  printf 'unset CURSOR_API_KEY\\n'",
    '  if [ -n "$TOKEN" ]; then printf \'export CURSOR_USE_POOL_TOKEN=%s\\n\' "$TOKEN"; fi',
    `  printf 'export CURSOR_USE_POOL_ENDPOINT=%s\\n' ${quotedEndpoint}`,
    "  printf 'export CURSOR_USE_POOL_ENV_FILE=%s\\n' \"$ENV_FILE\"",
    '} > "$TMP"',
    'chmod 0600 "$TMP"',
    'mv -f "$TMP" "$ENV_FILE"',
  ].join("\n");
}

export function buildPoolDelegationInjectScript(options: {
  readonly rawToken: SecretInput;
  readonly endpoint: string;
  readonly ephemeralRoot?: string | undefined;
  readonly startHeartbeat?: boolean | undefined;
  readonly heartbeatIntervalSeconds?: number | undefined;
  readonly watchPid?: number | undefined;
}): string {
  const tokenValue = unwrapSecret(options.rawToken) ?? "";
  const ephemExpr = options.ephemeralRoot
    ? shellQuoteDelegation(options.ephemeralRoot)
    : `"\${CURSOR_USE_EPHEM_ROOT:-/dev/shm/cursor-slot}"`;
  const intervalSec = Math.max(5, Math.min(600, options.heartbeatIntervalSeconds ?? 60));
  const lines = [
    "set -e",
    "umask 077",
    `EPHEM_DIR=${ephemExpr}`,
    'if [ ! -d "$EPHEM_DIR" ]; then',
    '  mkdir -p -m 0700 "$EPHEM_DIR" 2>/dev/null || EPHEM_DIR="/tmp/cursor-use-delegation"',
    '  mkdir -p -m 0700 "$EPHEM_DIR"',
    "fi",
    'chmod 0700 "$EPHEM_DIR"',
    'ENV_FILE="$EPHEM_DIR/pool-delegation.env"',
    'TMP_FILE="${ENV_FILE}.tmp.$$"',
    "{",
    "  printf 'unset CURSOR_API_KEY\\n'",
    `  printf 'export CURSOR_USE_POOL_TOKEN=%s\\n' ${shellQuoteDelegation(tokenValue)}`,
    `  printf 'export CURSOR_USE_POOL_ENDPOINT=%s\\n' ${shellQuoteDelegation(options.endpoint)}`,
    "  printf 'export CURSOR_USE_POOL_ENV_FILE=%s\\n' \"$ENV_FILE\"",
    '} > "$TMP_FILE"',
    'chmod 0600 "$TMP_FILE"',
    'mv -f "$TMP_FILE" "$ENV_FILE"',
    'mkdir -p -m 0700 "$HOME/.config/cursor-use"',
    'CFG_ENV="$HOME/.config/cursor-use/env.sh"',
    'touch "$CFG_ENV"',
    'chmod 0600 "$CFG_ENV"',
    'ESCAPED_ENV=$(printf "\x27%s\x27" "$(printf \"%s\" \"$ENV_FILE\" | sed \"s/\x27/\x27\\\\\x27\x27/g\")")',
    'SOURCE_LINE="[ -f $ESCAPED_ENV ] && . $ESCAPED_ENV"',
    'if ! grep -Fq "pool-delegation.env" "$CFG_ENV" 2>/dev/null; then',
    '  printf \'\\n%s\\n\' "$SOURCE_LINE" >> "$CFG_ENV"',
    "fi",
  ];
  if (options.watchPid !== undefined && Number.isInteger(options.watchPid) && options.watchPid > 1) {
    lines.push(
      `printf '%s\\n' ${shellQuoteDelegation(String(options.watchPid))} > "$EPHEM_DIR/workload.pid"`,
      'chmod 0600 "$EPHEM_DIR/workload.pid"',
    );
  }
  if (options.startHeartbeat !== false && (options.endpoint.startsWith("ssh://") || options.endpoint.startsWith("tcp://"))) {
    lines.push(
      'HB_PID_FILE="$EPHEM_DIR/pool-heartbeat.pid"',
      'if [ -f "$HB_PID_FILE" ]; then',
      '  OLD_PID=$(cat "$HB_PID_FILE" 2>/dev/null || true)',
      '  if [ -n "$OLD_PID" ]; then kill "$OLD_PID" 2>/dev/null || true; fi',
      "fi",
      'HB_SCRIPT="$EPHEM_DIR/pool-heartbeat.sh"',
      'cat > "$HB_SCRIPT" << \'__CU_HB_EOF__\'',
      "#!/bin/sh",
      'PATH="${PATH:-/usr/bin:/bin}:/opt/homebrew/bin:/usr/local/bin:${HOME:-/tmp}/.local/bin:${HOME:-/tmp}/.bun/bin"',
      "export PATH",
      `INTERVAL=${intervalSec}`,
      'ENV_FILE="$1"',
      'EPHEM_DIR=$(dirname "$ENV_FILE")',
      'while [ -f "$ENV_FILE" ]; do',
      '  if [ -f "$EPHEM_DIR/rollover-in-progress" ]; then',
      '    sleep "$INTERVAL" || exit 0',
      "    continue",
      "  fi",
      '  . "$ENV_FILE"',
      '  if [ -z "${CURSOR_USE_POOL_TOKEN:-}" ] || [ -z "${CURSOR_USE_POOL_ENDPOINT:-}" ]; then exit 0; fi',
      '  WATCH_PID=""',
      '  if [ -f "$EPHEM_DIR/workload.pid" ]; then',
      '    WATCH_PID=$(tr -dc "0-9" < "$EPHEM_DIR/workload.pid" 2>/dev/null || true)',
      "  fi",
      '  if [ -n "$WATCH_PID" ]; then',
      '    if ! kill -0 "$WATCH_PID" 2>/dev/null; then',
      '      cursor-use pool complete --pid "$WATCH_PID" --json >/dev/null 2>&1 || true',
      '      rm -f "$ENV_FILE" "$EPHEM_DIR/workload.pid"',
      "      exit 0",
      "    fi",
      "  fi",
      '  cursor-use pool heartbeat --pid "${WATCH_PID:-}" --json >/dev/null 2>&1 || cursor-use pool status --no-sync --json >/dev/null 2>&1 || true',
      '  if [ -f /tmp/cursor-use-lease.expires ] && [ ! -L /tmp/cursor-use-lease.expires ]; then',
      '    STARTED_AT=0',
      '    if [ -f /tmp/cursor-use-lease.json ] && [ ! -L /tmp/cursor-use-lease.json ]; then',
      '      if command -v python3 >/dev/null 2>&1; then',
      "        STARTED_AT=$(python3 -c 'import json; print(int(json.load(open(\"/tmp/cursor-use-lease.json\")).get(\"startedAtEpoch\") or 0))' 2>/dev/null || echo 0)",
      "      else",
      `        STARTED_AT=$(sed -n 's/.*"startedAtEpoch":\\([0-9][0-9]*\\).*/\\1/p' /tmp/cursor-use-lease.json 2>/dev/null | head -n 1)`,
      "      fi",
      "    fi",
      '    if ! printf "%s" "$STARTED_AT" | grep -Eq "^[0-9]+$"; then STARTED_AT=0; fi',
      '    NOW=$(date +%s)',
      '    CAND_EXP=$((NOW + 1800))',
      '    if [ "$STARTED_AT" -gt 0 ]; then',
      '      MAX_EXP=$((STARTED_AT + 84300))',
      '      if [ "$CAND_EXP" -gt "$MAX_EXP" ]; then CAND_EXP=$MAX_EXP; fi',
      "    fi",
      '    if [ -f "$EPHEM_DIR/rollover-cap.epoch" ] && [ ! -L "$EPHEM_DIR/rollover-cap.epoch" ]; then',
      '      CAP=$(tr -dc "0-9" < "$EPHEM_DIR/rollover-cap.epoch" 2>/dev/null || true)',
      '      if [ -n "$CAP" ] && [ "$CAND_EXP" -gt "$CAP" ]; then CAND_EXP=$CAP; fi',
      "    fi",
      '    CUR=$(tr -dc "0-9" < /tmp/cursor-use-lease.expires 2>/dev/null || true)',
      '    if [ -n "$CUR" ] && [ "$CAND_EXP" -gt "$CUR" ]; then',
      '      TMP_EXP="/tmp/cursor-use-lease.expires.tmp.$$"',
      '      umask 077',
      '      printf \'%s\\n\' "$CAND_EXP" > "$TMP_EXP"',
      '      chmod 0600 "$TMP_EXP"',
      '      # Re-check after the heartbeat RPC so a 60-90s compressed rollover delete cannot lose the race to this mv.',
      '      if [ ! -f "$EPHEM_DIR/rollover-in-progress" ]; then',
      '        mv -f "$TMP_EXP" /tmp/cursor-use-lease.expires',
      '      else',
      '        rm -f "$TMP_EXP"',
      '      fi',
      "    fi",
      "  fi",
      '  sleep "$INTERVAL" || exit 0',
      "done",
      "__CU_HB_EOF__",
      'chmod 0700 "$HB_SCRIPT"',
      'if command -v python3 >/dev/null 2>&1; then',
      '  python3 -c \'import subprocess, sys; p = subprocess.Popen(["/bin/sh", sys.argv[1], sys.argv[2]], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True, start_new_session=True); print(p.pid)\' "$HB_SCRIPT" "$ENV_FILE" > "$HB_PID_FILE"',
      "else",
      '  (nohup /bin/sh "$HB_SCRIPT" "$ENV_FILE" </dev/null >/dev/null 2>&1 3>&- 4>&- 5>&- 6>&- 7>&- 8>&- 9>&- & printf \'%s\\n\' "$!" > "$HB_PID_FILE")',
      "fi",
      'chmod 0600 "$HB_PID_FILE"',
    );
  }
  lines.push("printf 'POOL_DELEGATION_INJECTED\\n'");
  return lines.join("\n");
}

function buildSshArgsForEndpoint(endpoint: string): {
  readonly args: ReadonlyArray<string>;
} {
  const parsed = parseSshEndpoint(endpoint);
  const target = parsed.user ? `${parsed.user}@${parsed.host}` : parsed.host;
  const args: string[] = [
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=10",
    "-o", "StrictHostKeyChecking=accept-new",
  ];
  if (parsed.port !== undefined) {
    args.push("-p", String(parsed.port));
  }
  args.push(target, 'if [ -r "$HOME/.config/cursor-use/env.sh" ] && [ ! -L "$HOME/.config/cursor-use/env.sh" ]; then . "$HOME/.config/cursor-use/env.sh"; fi; cursor-use --local pool serve');
  return { args };
}

export function callDelegatedPoolRpc<R = never>(input: {
  readonly endpoint: string;
  readonly token: string;
  readonly method: PoolRpcMethod;
  readonly params?: Record<string, unknown> | undefined;
  readonly localHandler?: ((rawJson: string) => Effect.Effect<PoolRpcResponse, never, R>) | undefined;
  readonly timeoutMs?: number | undefined;
  readonly rpcTransport?: PoolDelegationRpcTransport | undefined;
}): Effect.Effect<unknown, Fault, R> {
  return Effect.gen(function* () {
    const req: PoolRpcRequest = {
      schema: POOL_RPC_SCHEMA,
      token: input.token,
      method: input.method,
      ...(input.params ? { params: input.params } : {}),
    };
    const reqJson = JSON.stringify(req);
    const reqBytes = Buffer.byteLength(reqJson, "utf8");
    if (reqBytes > POOL_RPC_MAX_REQUEST_BYTES) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: `Pool RPC request exceeds ${POOL_RPC_MAX_REQUEST_BYTES} bytes.`,
      }));
    }

    const svcTransportOpt = yield* Effect.serviceOption(PoolBridgeRpcTransport);
    const transport = input.rpcTransport
      ?? (Option.isSome(svcTransportOpt) ? svcTransportOpt.value.call : undefined)
      ?? fallbackRpcTransportBox.current;
    let rawResp: string;

    if (transport) {
      rawResp = yield* Effect.tryPromise({
        try: () => transport({ endpoint: input.endpoint, requestJson: reqJson, timeoutMs: input.timeoutMs }),
        catch: (err) => new Fault({
          code: "POOL_RPC_ERROR",
          message: `Delegated pool RPC transport failed: ${redact(String(err), input.token)}`,
        }),
      });
    } else if (input.endpoint.startsWith("local://")) {
      if (!input.localHandler) {
        return yield* Effect.fail(new Fault({
          code: "POOL_RPC_ERROR",
          message: "Local pool RPC handler was not configured.",
        }));
      }
      const direct = yield* input.localHandler(reqJson);
      if (!direct.ok) {
        return yield* Effect.fail(new Fault({
          code: direct.error.code,
          message: direct.error.message,
          details: direct.error.details,
        }));
      }
      return direct.data;
    } else if (input.endpoint.startsWith("tcp://")) {
      const { host, port } = parseLoopbackTcpEndpoint(input.endpoint);
      const timeoutMs = input.timeoutMs ?? 300_000;
      rawResp = yield* Effect.callback<string, Fault>((resume) => {
        const sock = createConnection({ host, port });
        let buf = "";
        let settled = false;
        const finishOk = (line: string) => {
          if (settled) return;
          settled = true;
          resume(Effect.succeed(line));
        };
        const finishErr = (err: unknown) => {
          if (settled) return;
          settled = true;
          try { sock.destroy(); } catch { /* ignore */ }
          resume(Effect.fail(new Fault({
            code: "POOL_RPC_ERROR",
            message: `Delegated pool loopback TCP RPC failed: ${redact(String(err), input.token)}`,
          })));
        };
        sock.on("connect", () => {
          sock.write(`${reqJson}\n`);
        });
        sock.on("data", (chunk: Buffer) => {
          buf += chunk.toString("utf8");
          const nl = buf.indexOf("\n");
          if (nl !== -1 && !settled) {
            const line = buf.slice(0, nl);
            sock.end();
            finishOk(line);
          }
        });
        sock.on("error", finishErr);
        sock.on("close", () => {
          if (settled) return;
          const trimmed = buf.trim();
          if (trimmed.length > 0) {
            finishOk(trimmed);
          } else {
            finishErr(new Error(`Delegated pool loopback TCP bridge closed without response on ${host}:${port}.`));
          }
        });
        return Effect.sync(() => {
          settled = true;
          try { sock.destroy(); } catch { /* ignore */ }
        });
      }).pipe(
        Effect.timeoutOrElse({
          duration: timeoutMs,
          orElse: () =>
            Effect.fail(new Fault({
              code: "POOL_RPC_ERROR",
              message: `Delegated pool loopback TCP RPC failed: Delegated pool loopback TCP RPC timed out after ${timeoutMs}ms.`,
            })),
        }),
      );
    } else {
      const { args } = buildSshArgsForEndpoint(input.endpoint);
      const timeoutMs = input.timeoutMs ?? 300_000;
      const sshRes = yield* runScopedCommand(["ssh", ...args], {
        stdin: Buffer.from(`${reqJson}\n`, "utf8"),
        timeoutMs,
        timeoutCode: "POOL_RPC_ERROR",
        timeoutMessage: `Delegated pool SSH RPC failed: Delegated pool SSH RPC timed out after ${timeoutMs}ms.`,
        errorCode: "POOL_RPC_ERROR",
      }).pipe(
        Effect.mapError((err) =>
          new Fault({
            code: "POOL_RPC_ERROR",
            message: err.message.startsWith("Delegated pool SSH RPC failed:")
              ? redact(err.message, input.token)
              : `Delegated pool SSH RPC failed: ${redact(err.message, input.token)}`,
          }),
        ),
      );
      const trimmedOut = sshRes.stdout.trim();
      const firstLine = trimmedOut.length > 0 ? trimmedOut.split(/\r?\n/)[0]! : "";
      if (firstLine.startsWith("{")) {
        rawResp = firstLine;
      } else if (sshRes.exitCode !== 0) {
        return yield* Effect.fail(new Fault({
          code: "POOL_RPC_ERROR",
          message: `Delegated pool SSH RPC failed: ${redact(`SSH pool serve exited with ${sshRes.exitCode}: ${sshRes.stderr.trim() || trimmedOut}`, input.token)}`,
        }));
      } else {
        rawResp = trimmedOut;
      }
    }

    let parsed: PoolRpcResponse;
    try {
      const line = rawResp.trim().split(/\r?\n/).find((l) => l.trim().startsWith("{")) ?? rawResp.trim();
      parsed = JSON.parse(line) as PoolRpcResponse;
    } catch {
      return yield* Effect.fail(new Fault({
        code: "POOL_RPC_ERROR",
        message: "Received invalid JSON response from `cursor-use pool serve`.",
      }));
    }

    if (!parsed || typeof parsed !== "object" || !("ok" in parsed)) {
      return yield* Effect.fail(new Fault({
        code: "POOL_RPC_ERROR",
        message: "Malformed RPC envelope from `cursor-use pool serve`.",
      }));
    }
    if (!parsed.ok) {
      return yield* Effect.fail(new Fault({
        code: parsed.error?.code || "POOL_RPC_ERROR",
        message: redact(parsed.error?.message || "Delegated pool RPC failed.", input.token),
        details: parsed.error?.details,
      }));
    }
    return parsed.data;
  });
}

export type PoolServeDeps<R = never> = {
  readonly stateDir: string;
  readonly nowMs?: number | undefined;
  readonly acquire: (params: {
    readonly env: string;
    readonly min: number;
    readonly max: number;
    readonly ownerId: string;
    readonly keepWarm?: string | number | undefined;
    readonly ttlSeconds?: number | undefined;
    readonly tier?: string | undefined;
    readonly priority?: "high" | "normal" | "eco" | undefined;
    readonly affinity?: string | undefined;
    readonly purpose?: string | undefined;
    readonly keepSimulator?: boolean | undefined;
    readonly requestId?: string | undefined;
  }) => Effect.Effect<unknown, Fault, R>;
  readonly release: (params: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ownerId: string;
    readonly keepWarm?: string | number | undefined;
  }) => Effect.Effect<unknown, Fault, R>;
  readonly forceReleaseRevokedOwner?: ((ownerId: string, nowMs?: number) => Effect.Effect<void, Fault, R>) | undefined;
  readonly findLeaseById?: ((leaseId: string) => Effect.Effect<{
    readonly leaseId: string;
    readonly slotId: string;
    readonly agentId: string;
    readonly ownerId: string;
  } | undefined, Fault>) | undefined;
  readonly listActiveLeases: (ownerId?: string, nowMs?: number) => Effect.Effect<ReadonlyArray<{
    readonly leaseId: string;
    readonly slotId: string;
    readonly agentId: string;
    readonly ownerId: string;
    readonly requestId: string;
    readonly expiresAtMs: number;
    readonly descriptor?: unknown;
  }>, Fault>;
  readonly listSlots: (nowMs?: number) => Effect.Effect<ReadonlyArray<{
    readonly slotId: string;
    readonly agentId: string;
    readonly envName: string;
    readonly platform: string;
    readonly state: string;
    readonly host?: string | undefined;
    readonly dnsName?: string | undefined;
  }>, Fault>;
  readonly renew?: ((params: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly ownerId: string;
    readonly leaseId?: string | undefined;
    readonly ttlSeconds?: number | undefined;
    readonly purpose?: string | undefined;
    readonly recommendRolloverAfterSeconds?: number | undefined;
    readonly enforceDelegatedOwner: true;
  }) => Effect.Effect<unknown, Fault, R>) | undefined;
  readonly complete?: ((params: {
    readonly delegationId: string;
    readonly ownerId: string;
    readonly parentAgentId?: string | undefined;
    readonly pid?: number | undefined;
  }) => Effect.Effect<unknown, Fault, R>) | undefined;
};

export function handlePoolRpcRequest<R = never>(
  rawInput: string,
  deps: PoolServeDeps<R>,
): Effect.Effect<PoolRpcResponse, never, R> {
  return Effect.gen(function* () {
    const byteLen = Buffer.byteLength(rawInput, "utf8");
    if (byteLen === 0) {
      return { ok: false, error: { code: "INVALID_INPUT", message: "Empty pool RPC request." } } satisfies PoolRpcResponse;
    }
    if (byteLen > POOL_RPC_MAX_REQUEST_BYTES) {
      return {
        ok: false,
        error: { code: "INVALID_INPUT", message: `Pool RPC request exceeds ${POOL_RPC_MAX_REQUEST_BYTES} bytes.` },
      } satisfies PoolRpcResponse;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(rawInput);
    } catch {
      return { ok: false, error: { code: "INVALID_INPUT", message: "Invalid JSON in pool RPC request." } } satisfies PoolRpcResponse;
    }

    if (typeof parsed !== "object" || parsed === null) {
      return { ok: false, error: { code: "INVALID_INPUT", message: "Pool RPC request must be a JSON object." } } satisfies PoolRpcResponse;
    }

    const req = parsed as Record<string, unknown>;
    if (req.schema !== POOL_RPC_SCHEMA) {
      return {
        ok: false,
        error: { code: "INVALID_INPUT", message: `Unsupported RPC schema; expected "${POOL_RPC_SCHEMA}".` },
      } satisfies PoolRpcResponse;
    }
    if (typeof req.token !== "string" || req.token.trim().length === 0) {
      return {
        ok: false,
        error: { code: "POOL_DELEGATION_UNAUTHORIZED", message: "Missing pool delegation token." },
      } satisfies PoolRpcResponse;
    }
    const method = req.method;
    if (typeof method !== "string" || !(POOL_RPC_METHODS as ReadonlyArray<string>).includes(method)) {
      return {
        ok: false,
        error: { code: "INVALID_INPUT", message: `Unsupported pool RPC method "${String(method)}".` },
      } satisfies PoolRpcResponse;
    }
    const params = (typeof req.params === "object" && req.params !== null ? req.params : {}) as Record<string, unknown>;
    const nowMs = yield* resolveNowMillis(deps.nowMs);
    const dlgStore = yield* resolvePoolDelegationStore(deps.stateDir);

    const authRes = yield* Effect.result(dlgStore.authenticateAndSlide(req.token, nowMs));
    if (authRes._tag === "Failure") {
      return {
        ok: false,
        error: {
          code: authRes.failure.code,
          message: authRes.failure.message,
          ...(authRes.failure.details !== undefined ? { details: authRes.failure.details } : {}),
        },
      } satisfies PoolRpcResponse;
    }
    const delegation = authRes.success;

    if (method === "heartbeat") {
      const pid = typeof params.pid === "number" && Number.isInteger(params.pid) ? params.pid : undefined;
      yield* emitLifecycleEventBestEffort(
        {
          eventType: "liveness_intent",
          createdAtMs: nowMs,
          delegationId: delegation.delegationId,
          agentId: delegation.parentAgentId,
          details: { state: "heartbeat", ...(pid !== undefined ? { pid } : {}), renewed: true },
        },
        deps.stateDir,
      );
      return {
        ok: true,
        data: {
          schema: "v1",
          delegationId: delegation.delegationId,
          maxVms: delegation.maxVms,
          allowedEnvs: delegation.allowedEnvs,
          slidingTtlSeconds: delegation.slidingTtlSeconds,
          expiresAt: new Date(delegation.expiresAtMs).toISOString(),
          hardExpiresAt: new Date(delegation.hardExpiresAtMs).toISOString(),
          renewed: true,
          ...(pid !== undefined ? { pid } : {}),
        },
      } satisfies PoolRpcResponse;
    }

    if (method === "renew") {
      if (!deps.renew) {
        return { ok: false, error: { code: "INVALID_INPUT", message: "pool.renew is not available on this server." } } satisfies PoolRpcResponse;
      }
      const requestedOwner = typeof params.ownerId === "string" ? params.ownerId.trim() : undefined;
      if (requestedOwner && requestedOwner !== delegation.ownerId) {
        return {
          ok: false,
          error: {
            code: "POOL_DELEGATION_FORBIDDEN",
            message: "Delegated pool clients may only renew leases owned by their own delegation.",
          },
        } satisfies PoolRpcResponse;
      }
      const renewRes = yield* Effect.result(deps.renew({
        slotId: typeof params.slotId === "string" ? params.slotId : undefined,
        agentId: typeof params.agentId === "string" ? params.agentId : undefined,
        leaseId: typeof params.leaseId === "string" ? params.leaseId : undefined,
        ownerId: delegation.ownerId,
        ttlSeconds: typeof params.ttlSeconds === "number" ? params.ttlSeconds : undefined,
        purpose: typeof params.purpose === "string" ? params.purpose : undefined,
        recommendRolloverAfterSeconds: typeof params.recommendRolloverAfterSeconds === "number"
          ? params.recommendRolloverAfterSeconds
          : undefined,
        enforceDelegatedOwner: true,
      }));
      if (renewRes._tag === "Failure") {
        return {
          ok: false,
          error: { code: renewRes.failure.code, message: renewRes.failure.message },
        } satisfies PoolRpcResponse;
      }
      if (delegation.parentAgentId) {
        yield* emitLifecycleEventBestEffort(
          {
            eventType: "lease_renew",
            createdAtMs: nowMs,
            agentId: delegation.parentAgentId,
            delegationId: delegation.delegationId,
            details: { via: "delegated-rpc" },
          },
          deps.stateDir,
        );
      }
      const renewed = renewRes.success;
      const renewedRecord = renewed !== null && typeof renewed === "object" ? renewed as Record<string, unknown> : {};
      return {
        ok: true,
        data: {
          ...renewedRecord,
          hardExpiresAt: new Date(delegation.hardExpiresAtMs).toISOString(),
        },
      } satisfies PoolRpcResponse;
    }

    if (method === "complete") {
      if (!deps.complete) {
        return { ok: false, error: { code: "INVALID_INPUT", message: "pool.complete is not available on this server." } } satisfies PoolRpcResponse;
      }
      const pid = typeof params.pid === "number" && Number.isInteger(params.pid) ? params.pid : undefined;
      const doneRes = yield* Effect.result(deps.complete({
        delegationId: delegation.delegationId,
        ownerId: delegation.ownerId,
        parentAgentId: delegation.parentAgentId,
        pid,
      }));
      if (doneRes._tag === "Failure") {
        return {
          ok: false,
          error: { code: doneRes.failure.code, message: doneRes.failure.message },
        } satisfies PoolRpcResponse;
      }
      return { ok: true, data: doneRes.success } satisfies PoolRpcResponse;
    }

    if (method === "status" || method === "ls") {
      const leasesRes = yield* Effect.result(deps.listActiveLeases(delegation.ownerId, nowMs));
      if (leasesRes._tag === "Failure") {
        return { ok: false, error: { code: leasesRes.failure.code, message: leasesRes.failure.message } } satisfies PoolRpcResponse;
      }
      const slotsRes = yield* Effect.result(deps.listSlots(nowMs));
      if (slotsRes._tag === "Failure") {
        return { ok: false, error: { code: slotsRes.failure.code, message: slotsRes.failure.message } } satisfies PoolRpcResponse;
      }
      const ownedSlotIds = new Set(leasesRes.success.map((l) => l.slotId));
      const ownedSlots = slotsRes.success.filter((s) => ownedSlotIds.has(s.slotId));
      return {
        ok: true,
        data: {
          schema: "v1",
          observedAt: new Date(nowMs).toISOString(),
          delegationId: delegation.delegationId,
          ownerId: delegation.ownerId,
          maxVms: delegation.maxVms,
          activeLeaseCount: leasesRes.success.length,
          remainingVms: Math.max(0, delegation.maxVms - leasesRes.success.length),
          allowedEnvs: delegation.allowedEnvs,
          expiresAt: new Date(delegation.expiresAtMs).toISOString(),
          hardExpiresAt: new Date(delegation.hardExpiresAtMs).toISOString(),
          totalSlots: ownedSlots.length,
          slots: ownedSlots,
          activeLeases: leasesRes.success,
        },
      } satisfies PoolRpcResponse;
    }

    if (method === "acquire") {
      if (delegationParamsIncludeNestedPool(params.delegatePool)) {
        return {
          ok: false,
          error: {
            code: "POOL_DELEGATION_FORBIDDEN",
            message: "Nested --delegate-pool inside a delegated VM is forbidden (depth=1 invariant).",
          },
        } satisfies PoolRpcResponse;
      }
      const envName = typeof params.env === "string" ? params.env.trim() : "";
      if (!envName) {
        return { ok: false, error: { code: "INVALID_INPUT", message: "pool.acquire requires params.env." } } satisfies PoolRpcResponse;
      }
      if (!delegation.allowedEnvs.includes(envName)) {
        return {
          ok: false,
          error: {
            code: "POOL_DELEGATION_FORBIDDEN",
            message: `Delegation "${delegation.delegationId}" is not authorized for environment "${envName}".`,
            details: { allowedEnvs: delegation.allowedEnvs },
          },
        } satisfies PoolRpcResponse;
      }
      if (params.min !== undefined && (typeof params.min !== "number" || !Number.isInteger(params.min) || params.min < 1)) {
        return {
          ok: false,
          error: { code: "INVALID_INPUT", message: "pool.acquire requires integer min >= 1." },
        } satisfies PoolRpcResponse;
      }
      const requestedMin = typeof params.min === "number" ? params.min : 1;
      if (params.max !== undefined && (typeof params.max !== "number" || !Number.isInteger(params.max) || params.max < requestedMin)) {
        return {
          ok: false,
          error: { code: "INVALID_INPUT", message: "pool.acquire requires integer max >= min." },
        } satisfies PoolRpcResponse;
      }
      const requestedMax = typeof params.max === "number" ? params.max : requestedMin;

      const activeRes = yield* Effect.result(deps.listActiveLeases(delegation.ownerId, nowMs));
      if (activeRes._tag === "Failure") {
        return { ok: false, error: { code: activeRes.failure.code, message: activeRes.failure.message } } satisfies PoolRpcResponse;
      }
      const rsvRes = yield* Effect.result(dlgStore.reserveQuota({
        delegationId: delegation.delegationId,
        ownerId: delegation.ownerId,
        maxVms: delegation.maxVms,
        requestedMin,
        requestedMax,
        observedActiveCount: activeRes.success.length,
        nowMs,
      }));
      if (rsvRes._tag === "Failure") {
        return {
          ok: false,
          error: {
            code: rsvRes.failure.code,
            message: rsvRes.failure.message,
            ...(rsvRes.failure.details !== undefined ? { details: rsvRes.failure.details } : {}),
          },
        } satisfies PoolRpcResponse;
      }
      const { reservationId, effectiveMax } = rsvRes.success;
      const keepWarmParam = typeof params.keepWarm === "string" || typeof params.keepWarm === "number" ? params.keepWarm : undefined;
      const rollbackRevokedChildLeases = Effect.gen(function* () {
        const relAttempt = yield* Effect.result(
          deps.release({
            ownerId: delegation.ownerId,
            keepWarm: keepWarmParam,
          }),
        );
        if (relAttempt._tag === "Failure" && deps.forceReleaseRevokedOwner) {
          yield* Effect.ignore(deps.forceReleaseRevokedOwner(delegation.ownerId));
        }
      });
      const rollbackIfRevokedOnInterrupt = Effect.gen(function* () {
        const revCheck = yield* Effect.result(dlgStore.isDelegationRevoked(delegation.delegationId));
        if (revCheck._tag === "Success" && revCheck.success) {
          yield* rollbackRevokedChildLeases;
        }
      });
      const rollbackSpecificAcquiredSlots = (acquiredData: unknown) =>
        Effect.gen(function* () {
          const slots =
            typeof acquiredData === "object" && acquiredData !== null && Array.isArray((acquiredData as { slots?: unknown }).slots)
              ? ((acquiredData as { slots: ReadonlyArray<{ readonly slotId?: unknown; readonly leaseId?: unknown }> }).slots)
              : [];
          for (const slot of slots) {
            const leaseId = typeof slot?.leaseId === "string" && slot.leaseId ? slot.leaseId : undefined;
            const slotId = typeof slot?.slotId === "string" && slot.slotId ? slot.slotId : undefined;
            if (!leaseId && !slotId) continue;
            yield* Effect.ignore(
              deps.release({
                ...(leaseId ? { leaseId } : {}),
                ...(slotId ? { slotId } : {}),
                ownerId: delegation.ownerId,
                keepWarm: keepWarmParam,
              }),
            );
          }
        });
      const acqRes = yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const inner = yield* Effect.result(
            restore(
              deps.acquire({
                env: envName,
                min: requestedMin,
                max: effectiveMax,
                ownerId: delegation.ownerId,
                keepWarm: keepWarmParam,
                ttlSeconds: typeof params.ttlSeconds === "number" ? params.ttlSeconds : undefined,
                tier: typeof params.tier === "string" ? params.tier : undefined,
                priority: params.priority === "high" || params.priority === "normal" || params.priority === "eco" ? params.priority : undefined,
                affinity: typeof params.affinity === "string" ? params.affinity : undefined,
                purpose: typeof params.purpose === "string" ? params.purpose : undefined,
                keepSimulator: params.keepSimulator === true,
                requestId: typeof params.requestId === "string" ? params.requestId : undefined,
              }),
            ).pipe(
              Effect.onInterrupt(() => rollbackIfRevokedOnInterrupt),
            ),
          ).pipe(
            Effect.ensuring(Effect.ignore(dlgStore.releaseQuotaReservation(reservationId))),
          );
          if (inner._tag === "Failure") {
            return inner;
          }
          const revCheck = yield* Effect.result(dlgStore.isDelegationRevoked(delegation.delegationId));
          if (revCheck._tag === "Failure") {
            yield* rollbackSpecificAcquiredSlots(inner.success);
            return revCheck;
          }
          if (revCheck.success) {
            yield* rollbackRevokedChildLeases;
            return {
              _tag: "Failure" as const,
              failure: new Fault({
                code: "POOL_DELEGATION_UNAUTHORIZED",
                message: `Pool delegation "${delegation.delegationId}" was revoked while acquire was in flight; rolled back child lease.`,
              }),
            };
          }
          return inner;
        }),
      );
      if (acqRes._tag === "Failure") {
        return {
          ok: false,
          error: {
            code: acqRes.failure.code,
            message: acqRes.failure.message,
            ...(acqRes.failure.details !== undefined ? { details: acqRes.failure.details } : {}),
          },
        } satisfies PoolRpcResponse;
      }
      if (delegation.parentAgentId) {
        yield* emitLifecycleEventBestEffort(
          {
            eventType: "lease_acquire",
            createdAtMs: nowMs,
            agentId: delegation.parentAgentId,
            delegationId: delegation.delegationId,
            details: { via: "delegated-rpc" },
          },
          deps.stateDir,
        );
      }
      return { ok: true, data: acqRes.success } satisfies PoolRpcResponse;
    }

    // method === "release"
    if (params.archive === true) {
      return {
        ok: false,
        error: {
          code: "POOL_DELEGATION_FORBIDDEN",
          message: "Delegated pool clients are not permitted to archive VMs; release returns child VMs to the warm pool.",
        },
      } satisfies PoolRpcResponse;
    }
    const requestedOwner = typeof params.ownerId === "string" ? params.ownerId.trim() : undefined;
    if (requestedOwner && requestedOwner !== delegation.ownerId) {
      return {
        ok: false,
        error: {
          code: "POOL_DELEGATION_FORBIDDEN",
          message: "Delegated pool clients may only release leases owned by their own delegation.",
        },
      } satisfies PoolRpcResponse;
    }
    const slotId = typeof params.slotId === "string" && params.slotId.trim() ? params.slotId.trim() : undefined;
    const agentId = typeof params.agentId === "string" && params.agentId.trim() ? params.agentId.trim() : undefined;
    const leaseId = typeof params.leaseId === "string" && params.leaseId.trim() ? params.leaseId.trim() : undefined;

    if (slotId || agentId || leaseId) {
      const ownedRes = yield* Effect.result(deps.listActiveLeases(delegation.ownerId, nowMs));
      if (ownedRes._tag === "Failure") {
        return { ok: false, error: { code: ownedRes.failure.code, message: ownedRes.failure.message } } satisfies PoolRpcResponse;
      }
      const match = ownedRes.success.find((l) =>
        (slotId ? l.slotId === slotId : true)
        && (agentId ? l.agentId === agentId : true)
        && (leaseId ? l.leaseId === leaseId : true),
      );
      if (!match) {
        if (!leaseId) {
          return {
            ok: false,
            error: {
              code: "POOL_DELEGATION_FORBIDDEN",
              message: "Requested slot/agent is not an active lease owned by this delegation.",
            },
          } satisfies PoolRpcResponse;
        }
        if (!deps.findLeaseById) {
          return {
            ok: false,
            error: {
              code: "POOL_DELEGATION_FORBIDDEN",
              message: "Requested lease is not an active lease owned by this delegation.",
            },
          } satisfies PoolRpcResponse;
        }
        const historicalRes = yield* Effect.result(deps.findLeaseById(leaseId));
        if (historicalRes._tag === "Failure") {
          return { ok: false, error: { code: historicalRes.failure.code, message: historicalRes.failure.message } } satisfies PoolRpcResponse;
        }
        const historical = historicalRes.success;
        const ownsHistoricalLease =
          historical !== undefined
          && historical.ownerId === delegation.ownerId
          && (slotId === undefined || historical.slotId === slotId)
          && (agentId === undefined || historical.agentId === agentId);
        if (!ownsHistoricalLease) {
          return {
            ok: false,
            error: {
              code: "POOL_DELEGATION_FORBIDDEN",
              message: "Requested lease/slot/agent does not belong to this delegation.",
            },
          } satisfies PoolRpcResponse;
        }
      }
    }

    const relRes = yield* Effect.result(deps.release({
      slotId,
      agentId,
      leaseId,
      ownerId: delegation.ownerId,
      keepWarm: typeof params.keepWarm === "string" || typeof params.keepWarm === "number" ? params.keepWarm : undefined,
    }));
    if (relRes._tag === "Failure") {
      return {
        ok: false,
        error: {
          code: relRes.failure.code,
          message: relRes.failure.message,
          ...(relRes.failure.details !== undefined ? { details: relRes.failure.details } : {}),
        },
      } satisfies PoolRpcResponse;
    }
    return { ok: true, data: relRes.success } satisfies PoolRpcResponse;
  });
}

export function servePoolStdio<R = never>(
  deps: PoolServeDeps<R>,
  io?: {
    readonly stdin?: NodeJS.ReadableStream | undefined;
    readonly writeLine?: ((line: string) => void) | undefined;
  },
): Effect.Effect<void, never, R> {
  return Effect.gen(function* () {
    const inputReadable = (io?.stdin ?? process.stdin) as AsyncIterable<Uint8Array | string>;
    const writeLine = io?.writeLine ?? ((line: string) => {
      process.stdout.write(`${line}\n`);
    });
    const encoder = new TextEncoder();

    const framedLines = Stream.suspend(() => {
      let buffer = "";
      let oversized = false;
      return Stream.fromAsyncIterable(inputReadable, () => "stdin_error" as const).pipe(
        Stream.catch(() => Stream.empty),
        Stream.map((chunk) => (typeof chunk === "string" ? encoder.encode(chunk) : chunk)),
        Stream.decodeText(),
        Stream.concat(Stream.make("\n")),
        Stream.flatMap((str) => {
          const frames: Array<{ readonly oversized: false; readonly line: string } | { readonly oversized: true }> = [];
          let pos = 0;
          while (pos < str.length) {
            const nl = str.indexOf("\n", pos);
            if (nl === -1) {
              if (!oversized) {
                buffer += str.slice(pos);
                if (Buffer.byteLength(buffer, "utf8") > POOL_RPC_MAX_REQUEST_BYTES) {
                  oversized = true;
                  buffer = "";
                }
              }
              break;
            }
            if (!oversized) {
              buffer += str.slice(pos, nl);
              if (Buffer.byteLength(buffer, "utf8") > POOL_RPC_MAX_REQUEST_BYTES) {
                oversized = true;
                buffer = "";
              }
            }
            pos = nl + 1;
            if (oversized) {
              frames.push({ oversized: true });
            } else {
              const trimmed = buffer.trim();
              if (trimmed.length > 0) {
                frames.push({ oversized: false, line: trimmed });
              }
            }
            buffer = "";
            oversized = false;
          }
          return Stream.fromIterable(frames);
        }),
      );
    });

    yield* framedLines.pipe(
      Stream.mapEffect((frame): Effect.Effect<PoolRpcResponse, never, R> =>
        frame.oversized
          ? Effect.succeed<PoolRpcResponse>({
              ok: false,
              error: {
                code: "INVALID_INPUT",
                message: `Pool RPC request exceeds ${POOL_RPC_MAX_REQUEST_BYTES} bytes.`,
              },
            })
          : handlePoolRpcRequest(frame.line, deps),
      ),
      Stream.pipeThroughChannel(Ndjson.encodeString()),
      Stream.catch(() => Stream.empty),
      Stream.runForEach((ndjsonChunk) =>
        Effect.sync(() => {
          for (const line of ndjsonChunk.split("\n")) {
            if (line.length > 0) writeLine(line);
          }
        }),
      ),
    );
  });
}

export function buildDelegationEnvSnippetForPrompt(rawToken: SecretInput, endpoint: string): string {
  const tokenValue = unwrapSecret(rawToken) ?? "";
  return [
    "umask 077",
    `DELEG_ENV="\${CURSOR_USE_EPHEM_ROOT:-/tmp/cursor-use-delegation}/pool-delegation.env"`,
    'mkdir -p -m 0700 "$(dirname "$DELEG_ENV")"',
    "{",
    "  printf 'unset CURSOR_API_KEY\\n'",
    `  printf 'export CURSOR_USE_POOL_TOKEN=%s\\n' ${shellQuoteDelegation(tokenValue)}`,
    `  printf 'export CURSOR_USE_POOL_ENDPOINT=%s\\n' ${shellQuoteDelegation(endpoint)}`,
    "  printf 'export CURSOR_USE_POOL_ENV_FILE=%s\\n' \"$DELEG_ENV\"",
    '} > "$DELEG_ENV"',
    'chmod 0600 "$DELEG_ENV"',
    '. "$DELEG_ENV"',
    "unset CURSOR_API_KEY",
  ].join("\n");
}

export function defaultDelegationHomeEnvPath(): string {
  return join(homedir(), ".config", "cursor-use", "env.sh");
}

type ReverseBridgeMetadata = {
  readonly ok: boolean;
  readonly delegationId: string;
  readonly bridgePid?: number | undefined;
  readonly sshPid?: number | undefined;
  readonly localPort?: number | undefined;
  readonly remotePort?: number | undefined;
  readonly endpoint?: string | undefined;
  readonly error?: string | undefined;
};

export function isPidAlive(pid: number | undefined): boolean {
  if (pid === undefined || !Number.isInteger(pid) || pid <= 1) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

export function probeLoopbackTcpEffect(port: number, timeoutMs = 250): Effect.Effect<boolean> {
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    return Effect.succeed(false);
  }
  return Effect.callback<boolean>((resume) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    let settled = false;
    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      try { socket.destroy(); } catch { /* ignore */ }
      resume(Effect.succeed(ok));
    };
    socket.once("connect", () => finish(true));
    socket.once("error", () => finish(false));
    socket.once("close", () => finish(false));
    return Effect.sync(() => {
      settled = true;
      try { socket.destroy(); } catch { /* ignore */ }
    });
  }).pipe(
    Effect.timeoutOrElse({
      duration: timeoutMs,
      orElse: () => Effect.succeed(false),
    }),
  );
}

export function probeLoopbackTcp(port: number, timeoutMs = 250): Promise<boolean> {
  return Effect.runPromise(probeLoopbackTcpEffect(port, timeoutMs));
}

export function readReverseBridgeMetadata(stateDir: string, delegationId: string): ReverseBridgeMetadata | undefined {
  if (!/^dlg_[a-f0-9]{8,64}$/.test(delegationId)) return undefined;
  const metaPath = join(stateDir, "bridges", `${delegationId}.json`);
  try {
    if (!existsSync(metaPath) || lstatSync(metaPath).isSymbolicLink()) return undefined;
    return JSON.parse(readFileSync(metaPath, "utf8")) as ReverseBridgeMetadata;
  } catch {
    return undefined;
  }
}

/** A bridge is healthy only when both the daemon and the ssh -R child are alive and the local port accepts. */
export function isReverseBridgeHealthyEffect(meta: ReverseBridgeMetadata | undefined): Effect.Effect<boolean> {
  if (!meta?.ok) return Effect.succeed(false);
  if (!isPidAlive(meta.bridgePid) || !isPidAlive(meta.sshPid)) return Effect.succeed(false);
  if (typeof meta.localPort !== "number") return Effect.succeed(false);
  return probeLoopbackTcpEffect(meta.localPort);
}

export function isReverseBridgeHealthy(meta: ReverseBridgeMetadata | undefined): Promise<boolean> {
  return Effect.runPromise(isReverseBridgeHealthyEffect(meta));
}

function ensureSafeBridgesDir(stateDir: string): string {
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const dir = join(stateDir, "bridges");
  if (existsSync(dir)) {
    const st = lstatSync(dir);
    assertInput(!st.isSymbolicLink() && st.isDirectory(), `Refusing unsafe bridges directory at ${dir}`);
  } else {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
  }
  try { chmodSync(dir, 0o700); } catch { /* best-effort */ }
  return dir;
}

function resolveBridgeMetaPath(stateDir: string, delegationId: string): string {
  assertInput(/^dlg_[a-f0-9]{8,64}$/.test(delegationId), `Invalid delegationId "${delegationId}".`);
  return join(ensureSafeBridgesDir(stateDir), `${delegationId}.json`);
}

function writeAtomicJson0600(targetPath: string, data: unknown): void {
  const tmpPath = `${targetPath}.tmp.${process.pid}.${randomBytes(4).toString("hex")}`;
  writeFileSync(tmpPath, `${JSON.stringify(data)}\n`, { encoding: "utf8", mode: 0o600 });
  try { chmodSync(tmpPath, 0o600); } catch { /* best-effort */ }
  renameSync(tmpPath, targetPath);
}

export function stopReversePoolBridge(stateDir: string | undefined, delegationId: string): void {
  if (!/^dlg_[a-f0-9]{8,64}$/.test(delegationId)) return;
  defaultPoolBridgeRegistry.signalStopSync(delegationId);
  if (!stateDir) return;
  const metaPath = join(stateDir, "bridges", `${delegationId}.json`);
  try {
    if (!existsSync(metaPath) || lstatSync(metaPath).isSymbolicLink()) return;
    const meta = JSON.parse(readFileSync(metaPath, "utf8")) as ReverseBridgeMetadata;
    if (typeof meta.sshPid === "number" && meta.sshPid > 1) {
      try { process.kill(meta.sshPid, "SIGTERM"); } catch { /* already exited */ }
    }
    if (typeof meta.bridgePid === "number" && meta.bridgePid > 1 && meta.bridgePid !== process.pid) {
      try { process.kill(meta.bridgePid, "SIGTERM"); } catch { /* already exited */ }
    }
    rmSync(metaPath, { force: true });
  } catch {
    try { rmSync(metaPath, { force: true }); } catch { /* ignore */ }
  }
}

function resolveSelfCliArgv(): ReadonlyArray<string> {
  const arg1 = process.argv[1] ?? "";
  if (!arg1 || arg1.startsWith("/$bunfs/") || arg1 === process.execPath) {
    return [process.execPath];
  }
  return [process.execPath, arg1];
}

export function startReversePoolBridge(input: {
  readonly stateDir: string;
  readonly delegationId: string;
  readonly vmHost: string;
  readonly sshUser: string;
  readonly agentId?: string | undefined;
  readonly timeoutMs?: number | undefined;
  readonly sshBin?: string | undefined;
}): Effect.Effect<{ readonly endpoint: string; readonly bridgePid: number }, Fault> {
  const wrapErr = (err: unknown) =>
    new Fault({
      code: "POOL_DELEGATION_BRIDGE_FAILED",
      message: `Failed to start reverse loopback pool RPC bridge to ${input.sshUser}@${input.vmHost}: ${err instanceof Error ? err.message : String(err)}`,
    });

  return Effect.gen(function* () {
    const setup = yield* Effect.try({
      try: () => {
        const bridgesDir = ensureSafeBridgesDir(input.stateDir);
        const readyFile = join(bridgesDir, `.ready-${input.delegationId}-${process.pid}-${randomBytes(4).toString("hex")}.json`);
        const selfArgv = resolveSelfCliArgv();
        const childEnv: NodeJS.ProcessEnv = {
          ...process.env,
          ...(input.sshBin ? { CURSOR_USE_SSH_BIN: input.sshBin } : {}),
        };
        const daemonArgs = [
          ...selfArgv.slice(1),
          "--local",
          "pool",
          "serve",
          "--bridge-host",
          input.vmHost,
          "--bridge-user",
          input.sshUser,
          "--delegation-id",
          input.delegationId,
          "--state-dir",
          input.stateDir,
          "--ready-file",
          readyFile,
        ];
        const child = spawn(selfArgv[0]!, daemonArgs, {
          detached: true,
          stdio: "ignore",
          env: childEnv,
        });
        child.unref();
        return { readyFile, child };
      },
      catch: wrapErr,
    });

    const { readyFile, child } = setup;
    let succeeded = false;
    return yield* Effect.gen(function* () {
      const startMs = yield* Clock.currentTimeMillis;
      const deadline = startMs + (input.timeoutMs ?? 25_000);
      while ((yield* Clock.currentTimeMillis) < deadline) {
        if (existsSync(readyFile)) {
          const parsed = yield* Effect.try({
            try: () => JSON.parse(readFileSync(readyFile, "utf8")) as ReverseBridgeMetadata,
            catch: wrapErr,
          });
          if (!parsed.ok || !parsed.endpoint) {
            return yield* Effect.fail(
              wrapErr(new Error(parsed.error || "Reverse loopback pool bridge failed to establish SSH -R forward.")),
            );
          }
          const bridgePid = parsed.bridgePid ?? child.pid ?? 0;
          yield* emitLifecycleEventBestEffort(
            {
              eventType: "bridge_spawn",
              delegationId: input.delegationId,
              ...(input.agentId ? { agentId: input.agentId } : {}),
              details: {
                endpoint: parsed.endpoint,
                bridgePid,
                sshPid: parsed.sshPid,
                localPort: parsed.localPort,
                remotePort: parsed.remotePort,
              },
            },
            input.stateDir,
          );
          succeeded = true;
          return {
            endpoint: parsed.endpoint,
            bridgePid,
          };
        }
        if (child.exitCode !== null) {
          return yield* Effect.fail(
            wrapErr(new Error(`Reverse loopback pool bridge daemon exited early with code ${child.exitCode}.`)),
          );
        }
        yield* Effect.sleep("80 millis");
      }
      return yield* Effect.fail(wrapErr(new Error("Timed out waiting for reverse loopback pool bridge readiness.")));
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (!succeeded && child.pid) {
            try { process.kill(child.pid, "SIGTERM"); } catch { /* ignore */ }
          }
          try { rmSync(readyFile, { force: true }); } catch { /* ignore */ }
        }),
      ),
    );
  });
}

export function servePoolReverseBridge<R = never>(
  deps: PoolServeDeps<R>,
  options: {
    readonly stateDir: string;
    readonly delegationId: string;
    readonly vmHost: string;
    readonly sshUser: string;
    readonly readyFile?: string | undefined;
    readonly sshBin?: string | undefined;
  },
): Effect.Effect<void, never, R> {
  return Effect.scoped(
    Effect.gen(function* () {
      const shutdownLatch = yield* Latch.make(false);
      const fiberMap = yield* FiberMap.make<string>();
      const runSupervised = yield* FiberMap.runtime(fiberMap)<R>();
      const regOpt = yield* Effect.serviceOption(PoolBridgeRegistry);
      const registry = Option.isSome(regOpt) ? regOpt.value : defaultPoolBridgeRegistry;

      yield* Effect.acquireRelease(
        Effect.gen(function* () {
          yield* registry.register(options.delegationId, shutdownLatch);
          if (registry !== defaultPoolBridgeRegistry) {
            yield* defaultPoolBridgeRegistry.register(options.delegationId, shutdownLatch);
          }
        }),
        () =>
          Effect.gen(function* () {
            yield* registry.unregister(options.delegationId, shutdownLatch);
            if (registry !== defaultPoolBridgeRegistry) {
              yield* defaultPoolBridgeRegistry.unregister(options.delegationId, shutdownLatch);
            }
          }),
      );

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          const onSignal = () => {
            Latch.openUnsafe(shutdownLatch);
          };
          process.once("SIGTERM", onSignal);
          process.once("SIGINT", onSignal);
          return onSignal;
        }),
        (onSignal) =>
          Effect.sync(() => {
            process.off("SIGTERM", onSignal);
            process.off("SIGINT", onSignal);
          }),
      );

      const writeReadyFailure = (errorMessage: string) => {
        if (!options.readyFile) return;
        try {
          writeAtomicJson0600(options.readyFile, {
            ok: false,
            delegationId: options.delegationId,
            error: errorMessage,
          } satisfies ReverseBridgeMetadata);
        } catch {
          /* ignore */
        }
      };

      const metaPath = options.stateDir
        ? resolveBridgeMetaPath(options.stateDir, options.delegationId)
        : undefined;

      let connSeq = 0;
      const listenResult = yield* Effect.result(
        Effect.acquireRelease(
          Effect.tryPromise({
            try: () =>
              new Promise<{ readonly server: Server; readonly sockets: Set<Socket>; readonly localPort: number }>(
                (resolveListen, rejectListen) => {
                  const sockets = new Set<Socket>();
                  const server = createServer((socket) => {
                    sockets.add(socket);
                    const idleKey = `idle-${++connSeq}`;
                    const armIdleTimeout = () => {
                      void runSupervised(
                        idleKey,
                        Effect.sleep("300 seconds").pipe(
                          Effect.andThen(
                            Effect.sync(() => {
                              if (!socket.destroyed) {
                                socket.destroy();
                              }
                            }),
                          ),
                        ),
                      );
                    };
                    armIdleTimeout();
                    socket.once("close", () => {
                      sockets.delete(socket);
                      Effect.runFork(FiberMap.remove(fiberMap, idleKey));
                    });
                    let buffer = "";
                    let bufferBytes = 0;
                    let handled = false;
                    socket.on("data", (chunk: Buffer) => {
                      if (handled) return;
                      armIdleTimeout();
                      bufferBytes += chunk.byteLength;
                      const nlInChunk = chunk.indexOf(0x0a);
                      if (nlInChunk === -1 && bufferBytes > POOL_RPC_MAX_REQUEST_BYTES) {
                        handled = true;
                        buffer = "";
                        socket.end(
                          `${JSON.stringify({
                            ok: false,
                            error: {
                              code: "INVALID_INPUT",
                              message: `Pool RPC request exceeds ${POOL_RPC_MAX_REQUEST_BYTES} bytes.`,
                            },
                          })}\n`,
                        );
                        return;
                      }
                      buffer += chunk.toString("utf8");
                      const nl = buffer.indexOf("\n");
                      if (nl === -1) return;
                      handled = true;
                      const rawLine = buffer.slice(0, nl);
                      buffer = "";
                      if (Buffer.byteLength(rawLine, "utf8") > POOL_RPC_MAX_REQUEST_BYTES) {
                        socket.end(
                          `${JSON.stringify({
                            ok: false,
                            error: {
                              code: "INVALID_INPUT",
                              message: `Pool RPC request exceeds ${POOL_RPC_MAX_REQUEST_BYTES} bytes.`,
                            },
                          })}\n`,
                        );
                        return;
                      }
                      const line = rawLine.trim();
                      const rpcKey = `rpc-${++connSeq}`;
                      const fiber = runSupervised(rpcKey, handlePoolRpcRequest(line, deps));
                      fiber.addObserver((exit) => {
                        if (socket.destroyed) return;
                        if (Exit.isSuccess(exit)) {
                          socket.end(`${JSON.stringify(exit.value)}\n`);
                          return;
                        }
                        if (Exit.hasInterrupts(exit)) {
                          socket.destroy();
                          return;
                        }
                        const safeMsg = String(exit.cause).replace(/cupd_[A-Za-z0-9_-]+/g, "cupd_[REDACTED]");
                        socket.end(
                          `${JSON.stringify({
                            ok: false,
                            error: { code: "POOL_RPC_ERROR", message: safeMsg },
                          })}\n`,
                        );
                      });
                    });
                    socket.on("error", () => {
                      socket.destroy();
                    });
                  });

                  const onListenError = (err: Error) => {
                    rejectListen(err);
                  };
                  server.once("error", onListenError);
                  server.listen(0, "127.0.0.1", () => {
                    server.off("error", onListenError);
                    server.on("error", () => {
                      Latch.openUnsafe(shutdownLatch);
                    });
                    const addr = server.address() as AddressInfo | null;
                    resolveListen({
                      server,
                      sockets,
                      localPort: addr?.port ?? 0,
                    });
                  });
                },
              ),
            catch: (err) => (err instanceof Error ? err.message : String(err)),
          }),
          ({ server, sockets }) =>
            Effect.sync(() => {
              for (const sock of sockets) {
                try {
                  sock.destroy();
                } catch {
                  /* ignore */
                }
              }
              try {
                server.close();
              } catch {
                /* ignore */
              }
              if (metaPath) {
                try {
                  if (existsSync(metaPath)) {
                    const cur = JSON.parse(readFileSync(metaPath, "utf8")) as ReverseBridgeMetadata;
                    if (!cur.bridgePid || cur.bridgePid === process.pid) {
                      rmSync(metaPath, { force: true });
                    }
                  }
                } catch {
                  /* ignore */
                }
              }
            }),
        ),
      );

      if (listenResult._tag === "Failure") {
        writeReadyFailure(`Local loopback listen failed: ${listenResult.failure}`);
        return;
      }

      const { localPort } = listenResult.success;
      const envCfg = yield* loadCursorUseEnv;
      const sshBin = options.sshBin ?? envCfg.sshBin;

      const terminateChildEffect = (child: ChildProcess): Effect.Effect<void> =>
        Effect.gen(function* () {
          if (child.exitCode !== null) return;
          try {
            child.stdin?.end();
          } catch {
            /* ignore */
          }
          try {
            child.kill("SIGTERM");
          } catch {
            /* ignore */
          }
          for (let i = 0; i < 10 && child.exitCode === null; i += 1) {
            yield* Effect.sleep("20 millis");
          }
          if (child.exitCode === null) {
            try {
              child.kill("SIGKILL");
            } catch {
              /* ignore */
            }
          }
          try { child.stdout?.destroy(); } catch { /* ignore */ }
          try { child.stderr?.destroy(); } catch { /* ignore */ }
        });

      const tunnelResult = yield* Effect.result(
        Effect.acquireRelease(
          Effect.gen(function* () {
            let lastErr = "Unable to bind remote loopback port over SSH.";
            for (let attempt = 0; attempt < 6; attempt += 1) {
              if (Latch.isOpen(shutdownLatch)) {
                return yield* Effect.fail("Reverse loopback pool bridge was stopped during startup.");
              }
              const candidatePort = 24_000 + randomInt(32_000);
              const sshArgs = [
                "-T",
                "-o", "BatchMode=yes",
                "-o", "ControlMaster=no",
                "-o", "ControlPath=none",
                "-o", "ExitOnForwardFailure=yes",
                "-o", "ConnectTimeout=10",
                "-o", "ServerAliveInterval=20",
                "-o", "ServerAliveCountMax=3",
                "-o", "StrictHostKeyChecking=accept-new",
                "-R", `127.0.0.1:${candidatePort}:127.0.0.1:${localPort}`,
                `${options.sshUser}@${options.vmHost}`,
                'printf "CU_BRIDGE_READY\\n"; cat >/dev/null',
              ];
              let spawnedChild: ChildProcess | undefined;
              let errOut = "";
              const attemptRes = yield* Effect.callback<
                { readonly ok: true; readonly child: ChildProcess } | { readonly ok: false; readonly err: string }
              >((resume) => {
                const child = spawn(sshBin, sshArgs, { stdio: ["pipe", "pipe", "pipe"] });
                spawnedChild = child;
                child.stdin?.on("error", () => { /* ignore EPIPE on teardown */ });
                let out = "";
                let settled = false;
                const finish = (
                  val: { readonly ok: true; readonly child: ChildProcess } | { readonly ok: false; readonly err: string },
                ) => {
                  if (settled) return;
                  settled = true;
                  resume(Effect.succeed(val));
                };
                child.stdout?.on("data", (c: Buffer) => {
                  out += c.toString("utf8");
                  if (!settled && out.includes("CU_BRIDGE_READY")) {
                    finish({ ok: true, child });
                  }
                });
                child.stderr?.on("data", (c: Buffer) => {
                  errOut += c.toString("utf8");
                });
                child.on("error", (e) => {
                  finish({ ok: false, err: e.message });
                });
                child.on("close", (code) => {
                  finish({ ok: false, err: `SSH exited ${code}: ${errOut.trim()}` });
                });
                return Effect.sync(() => {
                  if (!settled) {
                    settled = true;
                    try { child.stdin?.end(); } catch { /* ignore */ }
                    try { child.kill("SIGTERM"); } catch { /* ignore */ }
                  }
                });
              }).pipe(
                Effect.timeoutOrElse({
                  duration: "15 seconds",
                  orElse: () =>
                    Effect.gen(function* () {
                      if (spawnedChild) {
                        yield* terminateChildEffect(spawnedChild);
                      }
                      return {
                        ok: false as const,
                        err: `SSH -R timed out waiting for CU_BRIDGE_READY (${errOut.trim()})`,
                      };
                    }),
                }),
              );

              if (attemptRes.ok) {
                return { child: attemptRes.child, boundPort: candidatePort };
              }
              lastErr = attemptRes.err;
            }
            return yield* Effect.fail(lastErr);
          }),
          ({ child }) => terminateChildEffect(child),
        ),
      );

      if (tunnelResult._tag === "Failure") {
        writeReadyFailure(tunnelResult.failure);
        return;
      }

      const { child: sshChild, boundPort } = tunnelResult.success;
      sshChild.once("close", () => {
        Latch.openUnsafe(shutdownLatch);
      });
      if (sshChild.exitCode !== null) {
        Latch.openUnsafe(shutdownLatch);
      }
      const endpoint = `tcp://127.0.0.1:${boundPort}`;
      const meta: ReverseBridgeMetadata = {
        ok: true,
        delegationId: options.delegationId,
        bridgePid: process.pid,
        sshPid: sshChild.pid,
        localPort,
        remotePort: boundPort,
        endpoint,
      };

      const wroteMeta = yield* Effect.result(
        Effect.try({
          try: () => {
            if (metaPath) {
              writeAtomicJson0600(metaPath, meta);
            }
            if (options.readyFile) {
              writeAtomicJson0600(options.readyFile, meta);
            }
          },
          catch: (err) => String(err),
        }),
      );
      if (wroteMeta._tag === "Failure") {
        writeReadyFailure(wroteMeta.failure);
        return;
      }

      const dlgStore = yield* resolvePoolDelegationStore(options.stateDir || undefined);
      const watchdogProbe = Effect.gen(function* () {
        if (options.stateDir && !dlgStore.stateDir) {
          // In-memory store injected via Test Layer: skip filesystem dbPath check.
        } else if (options.stateDir && !existsSync(join(options.stateDir, "state.sqlite"))) {
          yield* shutdownLatch.open;
          return;
        }
        const liveRes = yield* Effect.result(dlgStore.isDelegationLive(options.delegationId));
        if (liveRes._tag === "Success" && !liveRes.success) {
          yield* shutdownLatch.open;
        }
      }).pipe(Effect.repeat(Schedule.spaced("2 seconds")));

      void runSupervised("watchdog", watchdogProbe);
      yield* shutdownLatch.await;
    }),
  );
}
