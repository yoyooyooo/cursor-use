import { Database } from "bun:sqlite";
import { chmodSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { Context, Effect, Layer, Option } from "effect";
import { liveClockMillisSync, resolveNowMillis } from "../kernel/clock.ts";
import { loadCursorUseEnv, readCursorUseEnvSync } from "./env-config.ts";
import { Fault, type SecretInput, unwrapSecret } from "../kernel/errors.ts";
import { resolveStateDbTarget, StateDb, type StateDbService } from "./sqlite.ts";

export const LIFECYCLE_RETENTION_MS = 30 * 86_400_000;

export const LIFECYCLE_EVENT_TYPES = [
  "lease_acquire",
  "lease_renew",
  "liveness_intent",
  "bridge_spawn",
  "bridge_heal",
  "rollover_start",
  "rollover_done",
  "rollover_fail",
  "api_retry_429",
  "quota_bar_trip",
  "preempt_marked",
  "dirty_blocked",
  "cascade_reap",
  "caller_key_rotate",
] as const;
export type LifecycleEventType = (typeof LIFECYCLE_EVENT_TYPES)[number];

export type LifecycleEventInput = {
  readonly eventType: LifecycleEventType | string;
  readonly createdAtMs?: number | undefined;
  readonly agentId?: string | undefined;
  readonly vmName?: string | undefined;
  readonly slotId?: string | undefined;
  readonly leaseId?: string | undefined;
  readonly jobId?: string | undefined;
  readonly delegationId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly details?: unknown;
};

export type LifecycleEventRecord = {
  readonly eventId: number;
  readonly createdAtMs: number;
  readonly eventType: string;
  readonly agentId?: string | undefined;
  readonly vmName?: string | undefined;
  readonly slotId?: string | undefined;
  readonly leaseId?: string | undefined;
  readonly jobId?: string | undefined;
  readonly delegationId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly details: unknown;
};

export interface TraceStoreService {
  readonly stateDir?: string | undefined;
  readonly record: (event: LifecycleEventInput) => Effect.Effect<number, Fault>;
  readonly recordBestEffort: (event: LifecycleEventInput) => Effect.Effect<void>;
  readonly query: (input: {
    readonly selector: string;
    readonly limit?: number | undefined;
    readonly eventType?: string | undefined;
  }) => Effect.Effect<ReadonlyArray<LifecycleEventRecord>, Fault>;
}

export class TraceStore extends Context.Service<TraceStore, TraceStoreService>()("cursor-use/TraceStore") {}

const SECRET_PATTERNS: ReadonlyArray<readonly [RegExp, string]> = [
  [/crsr_[A-Za-z0-9_-]+/g, "[REDACTED]"],
  [/cupd_[A-Za-z0-9_-]+/g, "[REDACTED]"],
  [/mk_ephem_[A-Za-z0-9_-]+/g, "[REDACTED]"],
  [/\bkey_[A-Za-z0-9_-]+/g, "[REDACTED]"],
  [/Bearer\s+[A-Za-z0-9._~+/=-]+/gi, "Bearer [REDACTED]"],
  [/(CURSOR_API_KEY\s*[=:]\s*)("[^"]*"|'[^']*'|\S+)/g, "$1[REDACTED]"],
  [/(CURSOR_USE_POOL_TOKEN\s*[=:]\s*)("[^"]*"|'[^']*'|\S+)/g, "$1[REDACTED]"],
];

export function redactLifecycleText(text: string, extraSecrets: ReadonlyArray<SecretInput> = []): string {
  let out = text;
  const envCfg = readCursorUseEnvSync();
  const candidates: Array<SecretInput> = [
    Option.getOrUndefined(envCfg.apiKey),
    Option.getOrUndefined(envCfg.poolToken),
    ...extraSecrets,
  ];
  for (const candidate of candidates) {
    const raw = unwrapSecret(candidate)?.trim();
    if (raw && raw.length >= 6) {
      out = out.split(raw).join("[REDACTED]");
    }
  }
  for (const [pattern, replacement] of SECRET_PATTERNS) {
    out = out.replace(pattern, replacement);
  }
  return out;
}

export function redactLifecycleValue(value: unknown, extraSecrets: ReadonlyArray<SecretInput> = []): unknown {
  try {
    return JSON.parse(redactLifecycleText(JSON.stringify(value ?? {}), extraSecrets)) as unknown;
  } catch {
    return {};
  }
}

export function resolveTraceStateDir(explicit?: string | undefined): string {
  return explicit?.trim() || readCursorUseEnvSync().stateDir;
}

function ensureLifecycleSchema(db: Database): void {
  db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;");
  db.exec(`
    CREATE TABLE IF NOT EXISTS lifecycle_events (
      event_id INTEGER PRIMARY KEY AUTOINCREMENT,
      created_at_ms INTEGER NOT NULL,
      event_type TEXT NOT NULL,
      agent_id TEXT,
      vm_name TEXT,
      slot_id TEXT,
      lease_id TEXT,
      job_id TEXT,
      delegation_id TEXT,
      request_id TEXT,
      details_json TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_lifecycle_agent_time ON lifecycle_events(agent_id, created_at_ms);
    CREATE INDEX IF NOT EXISTS idx_lifecycle_delegation_time ON lifecycle_events(delegation_id, created_at_ms);
    CREATE INDEX IF NOT EXISTS idx_lifecycle_slot_time ON lifecycle_events(slot_id, created_at_ms);
    CREATE INDEX IF NOT EXISTS idx_lifecycle_job_time ON lifecycle_events(job_id, created_at_ms);
    CREATE INDEX IF NOT EXISTS idx_lifecycle_request_time ON lifecycle_events(request_id, created_at_ms);
    CREATE INDEX IF NOT EXISTS idx_lifecycle_created ON lifecycle_events(created_at_ms);
  `);
}

function openTraceDb(stateDir: string): Database {
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const databasePath = join(stateDir, "state.sqlite");
  const db = new Database(databasePath, { create: true });
  try {
    chmodSync(databasePath, 0o600);
    ensureLifecycleSchema(db);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

type EventRow = {
  event_id: number;
  created_at_ms: number;
  event_type: string;
  agent_id: string | null;
  vm_name: string | null;
  slot_id: string | null;
  lease_id: string | null;
  job_id: string | null;
  delegation_id: string | null;
  request_id: string | null;
  details_json: string;
};

function rowToEvent(row: EventRow): LifecycleEventRecord {
  let details: unknown = {};
  try {
    details = JSON.parse(row.details_json);
  } catch {
    details = {};
  }
  return {
    eventId: row.event_id,
    createdAtMs: row.created_at_ms,
    eventType: row.event_type,
    ...(row.agent_id ? { agentId: row.agent_id } : {}),
    ...(row.vm_name ? { vmName: row.vm_name } : {}),
    ...(row.slot_id ? { slotId: row.slot_id } : {}),
    ...(row.lease_id ? { leaseId: row.lease_id } : {}),
    ...(row.job_id ? { jobId: row.job_id } : {}),
    ...(row.delegation_id ? { delegationId: row.delegation_id } : {}),
    ...(row.request_id ? { requestId: row.request_id } : {}),
    details,
  };
}

function insertLifecycleEventOnDb(
  db: Database,
  event: LifecycleEventInput,
  extraSecrets: ReadonlyArray<SecretInput> = [],
): number {
  const createdAtMs = event.createdAtMs ?? liveClockMillisSync();
  const detailsJson = redactLifecycleText(
    JSON.stringify(redactLifecycleValue(event.details ?? {}, extraSecrets)),
    extraSecrets,
  );
  db.query("DELETE FROM lifecycle_events WHERE created_at_ms < ?").run(createdAtMs - LIFECYCLE_RETENTION_MS);
  const result = db.query(`
    INSERT INTO lifecycle_events (
      created_at_ms, event_type, agent_id, vm_name, slot_id, lease_id, job_id, delegation_id, request_id, details_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    createdAtMs,
    redactLifecycleText(event.eventType, extraSecrets),
    event.agentId ? redactLifecycleText(event.agentId, extraSecrets) : null,
    event.vmName ? redactLifecycleText(event.vmName, extraSecrets) : null,
    event.slotId ? redactLifecycleText(event.slotId, extraSecrets) : null,
    event.leaseId ? redactLifecycleText(event.leaseId, extraSecrets) : null,
    event.jobId ? redactLifecycleText(event.jobId, extraSecrets) : null,
    event.delegationId ? redactLifecycleText(event.delegationId, extraSecrets) : null,
    event.requestId ? redactLifecycleText(event.requestId, extraSecrets) : null,
    detailsJson,
  );
  return Number(result.lastInsertRowid);
}

function queryLifecycleEventsOnDb(
  db: Database,
  input: {
    readonly selector: string;
    readonly limit?: number | undefined;
    readonly eventType?: string | undefined;
  },
): LifecycleEventRecord[] {
  const selector = input.selector.trim();
  if (!selector) {
    throw new Fault({ code: "INVALID_INPUT", message: "trace requires a non-empty selector." });
  }
  const limit = input.limit ?? 200;
  if (!Number.isInteger(limit) || limit < 1 || limit > 5_000) {
    throw new Fault({ code: "INVALID_INPUT", message: "--limit must be an integer between 1 and 5000." });
  }
  const clauses = [
    "(agent_id = ? OR vm_name = ? OR job_id = ? OR delegation_id = ? OR request_id = ? OR slot_id = ? OR lease_id = ?)",
  ];
  const params: Array<string | number> = [selector, selector, selector, selector, selector, selector, selector];
  if (input.eventType && input.eventType.trim().length > 0) {
    clauses.push("event_type = ?");
    params.push(input.eventType.trim());
  }
  params.push(limit);
  return db.query<EventRow, Array<string | number>>(`
    SELECT event_id, created_at_ms, event_type, agent_id, vm_name, slot_id, lease_id, job_id, delegation_id, request_id, details_json
    FROM lifecycle_events
    WHERE ${clauses.join(" AND ")}
    ORDER BY created_at_ms ASC, event_id ASC
    LIMIT ?
  `).all(...params).map(rowToEvent);
}

export function makeTraceStore(target?: string | StateDbService | undefined): TraceStoreService {
  const stateDb = resolveStateDbTarget(target);
  const record = (event: LifecycleEventInput): Effect.Effect<number, Fault> =>
    Effect.gen(function* () {
      const createdAtMs = yield* resolveNowMillis(event.createdAtMs);
      const envCfg = yield* loadCursorUseEnv;
      const secrets: ReadonlyArray<SecretInput> = [
        Option.getOrUndefined(envCfg.apiKey),
        Option.getOrUndefined(envCfg.poolToken),
      ];
      return yield* stateDb.writeTx(
        "Unable to append cursor-use lifecycle trace.",
        "trace_v1",
        ensureLifecycleSchema,
        (db) => insertLifecycleEventOnDb(db, { ...event, createdAtMs }, secrets),
      );
    });
  return {
    stateDir: stateDb.stateDir,
    record,
    recordBestEffort: (event) => Effect.ignore(record(event)),
    query: (input) =>
      stateDb.using(
        "Unable to read cursor-use lifecycle trace.",
        "trace_v1",
        ensureLifecycleSchema,
        (db) => queryLifecycleEventsOnDb(db, input),
      ),
  };
}

export const TraceStoreLive: Layer.Layer<TraceStore> = Layer.effect(
  TraceStore,
  Effect.gen(function* () {
    const dbOpt = yield* Effect.serviceOption(StateDb);
    const envCfg = yield* loadCursorUseEnv;
    return makeTraceStore(Option.isSome(dbOpt) ? dbOpt.value : envCfg.stateDir);
  }),
);

function insertLifecycleEvent(stateDir: string, event: LifecycleEventInput): number {
  const db = openTraceDb(stateDir);
  try {
    return db.transaction(() => insertLifecycleEventOnDb(db, event)).immediate();
  } finally {
    db.close();
  }
}

/** Telemetry must never crash a business path. */
export function recordLifecycleEventBestEffort(
  stateDir: string | undefined,
  event: LifecycleEventInput,
): void {
  try {
    insertLifecycleEvent(resolveTraceStateDir(stateDir), event);
  } catch {
    // append-only telemetry is best-effort
  }
}

export function emitLifecycleEventBestEffort(
  event: LifecycleEventInput,
  fallbackStateDir?: string | undefined,
): Effect.Effect<void> {
  return Effect.gen(function* () {
    const traceOpt = yield* Effect.serviceOption(TraceStore);
    if (Option.isSome(traceOpt)) {
      const activeDir = traceOpt.value.stateDir;
      if (activeDir === undefined || fallbackStateDir === undefined || activeDir === fallbackStateDir) {
        yield* traceOpt.value.recordBestEffort(event);
        return;
      }
    }
    yield* makeTraceStore(fallbackStateDir).recordBestEffort(event);
  });
}

export function queryLifecycleEvents(input: {
  readonly stateDir?: string | undefined;
  readonly selector: string;
  readonly limit?: number | undefined;
  readonly eventType?: string | undefined;
}): LifecycleEventRecord[] {
  const selector = input.selector.trim();
  if (!selector) {
    throw new Fault({ code: "INVALID_INPUT", message: "trace requires a non-empty selector." });
  }
  const limit = input.limit ?? 200;
  if (!Number.isInteger(limit) || limit < 1 || limit > 5_000) {
    throw new Fault({ code: "INVALID_INPUT", message: "--limit must be an integer between 1 and 5000." });
  }
  const db = openTraceDb(resolveTraceStateDir(input.stateDir));
  try {
    return queryLifecycleEventsOnDb(db, input);
  } finally {
    db.close();
  }
}

export const traceEvents: (input: {
  readonly selector: string;
  readonly limit?: number | undefined;
  readonly eventType?: string | undefined;
  readonly stateDir?: string | undefined;
}) => Effect.Effect<{ readonly schema: "v1"; readonly selector: string; readonly events: ReadonlyArray<LifecycleEventRecord> }, Fault> =
  Effect.fn("trace.query")(function* (input) {
    const traceOpt = yield* Effect.serviceOption(TraceStore);
    if (input.stateDir === undefined && Option.isSome(traceOpt)) {
      const events = yield* traceOpt.value.query(input);
      return { schema: "v1" as const, selector: input.selector.trim(), events };
    }
    const events = yield* makeTraceStore(input.stateDir).query(input);
    return { schema: "v1" as const, selector: input.selector.trim(), events };
  });
