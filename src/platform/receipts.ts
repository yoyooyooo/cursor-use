import { Database } from "bun:sqlite";
import { chmodSync, mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Context, Effect, Layer, Schedule, Schema } from "effect";
import { Fault } from "../kernel/errors.ts";

export const ReceiptUsageSchema = Schema.Struct({
  inputTokens: Schema.optional(Schema.Number),
  outputTokens: Schema.optional(Schema.Number),
  cacheWriteTokens: Schema.optional(Schema.Number),
  cacheReadTokens: Schema.optional(Schema.Number),
  totalTokens: Schema.optional(Schema.Number),
  rawCostCents: Schema.optional(Schema.Number),
  chargedCents: Schema.optional(Schema.Number),
});
export type ReceiptUsage = typeof ReceiptUsageSchema.Type;

export const ReceiptVmSchema = Schema.Struct({
  host: Schema.optional(Schema.String),
  hostname: Schema.optional(Schema.String),
  sshUser: Schema.optional(Schema.String),
  transport: Schema.optional(Schema.Literals(["ssh", "control-plane-only"])),
  syncDriver: Schema.optional(Schema.Literals(["rsync", "scp", "artifacts"])),
  vmName: Schema.optional(Schema.String),
  labels: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  startedAtEpoch: Schema.optional(Schema.Number),
  startedAt: Schema.optional(Schema.String),
  idleSinceEpoch: Schema.optional(Schema.Number),
  expiresAtEpoch: Schema.optional(Schema.Number),
  leaseRunId: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
});
export type ReceiptVm = typeof ReceiptVmSchema.Type;

export const ReceiptSchema = Schema.Struct({
  requestId: Schema.String,
  operation: Schema.Literals(["launch", "follow-up", "steer"]),
  account: Schema.String,
  fingerprint: Schema.String,
  agentId: Schema.String,
  runId: Schema.optional(Schema.String),
  runAttribution: Schema.optional(Schema.Literals(["confirmed", "latest-observed", "operator-selected"])),
  baselineRunId: Schema.optional(Schema.String),
  state: Schema.Literals(["prepared", "dispatching", "submitted", "unknown", "rejected"]),
  createdAt: Schema.String,
  updatedAt: Schema.String,
  target: Schema.optional(Schema.String),
  environmentName: Schema.optional(Schema.String),
  expectedRepos: Schema.optional(Schema.Array(Schema.Struct({
    url: Schema.String,
    startingRef: Schema.optional(Schema.String),
    prUrl: Schema.optional(Schema.String),
  }))),
  scratch: Schema.optional(Schema.Boolean),
  resolvedModel: Schema.optional(Schema.String),
  terminalStatus: Schema.optional(Schema.String),
  archived: Schema.optional(Schema.Boolean),
  usage: Schema.optional(ReceiptUsageSchema),
  vm: Schema.optional(ReceiptVmSchema),
  delivery: Schema.optional(Schema.Literals(["steered", "queued"])),
  error: Schema.optional(Schema.String),
});
export type Receipt = typeof ReceiptSchema.Type;

export type ReceiptTelemetryPatch = Partial<Pick<Receipt, "terminalStatus" | "archived" | "usage" | "resolvedModel">>;

export const VmPinSchema = Schema.Struct({
  agentId: Schema.String,
  vmName: Schema.optional(Schema.String),
  labels: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  requestId: Schema.optional(Schema.String),
  environmentName: Schema.optional(Schema.String),
  target: Schema.optional(Schema.String),
  host: Schema.optional(Schema.String),
  sshUser: Schema.optional(Schema.String),
  tailscaleTag: Schema.optional(Schema.String),
  ttlSeconds: Schema.Number,
  maxHours: Schema.Number,
  rolloverAfterSeconds: Schema.Number,
  rolloverJitterSeconds: Schema.optional(Schema.Number),
  effectiveRolloverAfterSeconds: Schema.optional(Schema.Number),
  status: Schema.Literals(["active", "unpinned", "expired"]),
  pinnedAt: Schema.String,
  pinnedAtEpoch: Schema.Number,
  maxExpiresAt: Schema.String,
  maxExpiresAtEpoch: Schema.Number,
  updatedAt: Schema.String,
  lastReconciledAt: Schema.optional(Schema.String),
  lastAction: Schema.optional(Schema.String),
  rolloverCount: Schema.optional(Schema.Number),
  unpinReason: Schema.optional(Schema.String),
  callerKeyLabel: Schema.optional(Schema.String),
  callerKeyTtlSeconds: Schema.optional(Schema.Number),
  callerKeyExpiresAtEpoch: Schema.optional(Schema.Number),
  callerKeyActiveLabel: Schema.optional(Schema.String),
  previousCallerKeyLabel: Schema.optional(Schema.String),
  previousCallerKeyRevokeAfterEpoch: Schema.optional(Schema.Number),
  callerKeyHelper: Schema.optional(Schema.String),
  delegationEphemeralRoot: Schema.optional(Schema.String),
});
export type VmPin = typeof VmPinSchema.Type;

export type VmUnpinSelector = {
  readonly agentId?: string | undefined;
  readonly vmName?: string | undefined;
  readonly all?: boolean | undefined;
  readonly reason?: string | undefined;
  readonly status?: "unpinned" | "expired" | undefined;
};

export class ReceiptStore extends Context.Service<ReceiptStore, {
  readonly prepare: (receipt: Receipt) => Effect.Effect<Receipt, Fault>;
  readonly get: (requestId: string) => Effect.Effect<Receipt, Fault>;
  readonly claim: (requestId: string) => Effect.Effect<boolean, Fault>;
  readonly update: (requestId: string, patch: Pick<Receipt, "state"> & Partial<Pick<Receipt, "agentId" | "runId" | "error" | "runAttribution" | "resolvedModel" | "delivery" | "terminalStatus" | "archived" | "usage" | "vm">>) => Effect.Effect<Receipt, Fault>;
  readonly recordTelemetryByAgent: (agentId: string, runId: string | undefined, patch: ReceiptTelemetryPatch) => Effect.Effect<number, Fault>;
  readonly recordVmByAgent: (agentId: string, vm: ReceiptVm) => Effect.Effect<number, Fault>;
  readonly list: () => Effect.Effect<ReadonlyArray<Receipt>, Fault>;
  readonly upsertPin: (pin: VmPin) => Effect.Effect<VmPin, Fault>;
  readonly getPin: (agentId: string) => Effect.Effect<VmPin | undefined, Fault>;
  readonly listPins: (options?: { readonly activeOnly?: boolean | undefined }) => Effect.Effect<ReadonlyArray<VmPin>, Fault>;
  readonly listActivePinnedVmIds: () => Effect.Effect<ReadonlyArray<string>, Fault>;
  readonly unpin: (selector: VmUnpinSelector) => Effect.Effect<ReadonlyArray<VmPin>, Fault>;
}>()("cursor-use/ReceiptStore") {}

export function makeReceiptStore(directory: string): typeof ReceiptStore.Service {
  const databasePath = join(directory, "state.sqlite");
  const storageFault = (error: unknown) => {
    if (error instanceof Fault) return error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "UNKNOWN";
    return new Fault({ code: code.startsWith("SQLITE_BUSY") || code === "SQLITE_LOCKED" ? "LOCAL_STORE_BUSY" : "LOCAL_STORE_ERROR", message: "Unable to read or update cursor-use state.", details: { storageCode: code } });
  };
  const using = <A>(body: (db: Database) => A): Effect.Effect<A, Fault> => Effect.acquireUseRelease(
    Effect.try({
      try: () => {
        mkdirSync(directory, { recursive: true, mode: 0o700 });
        const db = new Database(databasePath, { create: true });
        try {
          chmodSync(databasePath, 0o600);
          db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;");
          db.exec("CREATE TABLE IF NOT EXISTS receipts (request_id TEXT PRIMARY KEY, account TEXT NOT NULL, fingerprint TEXT NOT NULL, state TEXT NOT NULL, data TEXT NOT NULL);");
          db.exec("CREATE TABLE IF NOT EXISTS vm_pins (agent_id TEXT PRIMARY KEY, vm_name TEXT, status TEXT NOT NULL, data TEXT NOT NULL);");
          return db;
        } catch (error) { db.close(); throw error; }
      },
      catch: storageFault,
    }),
    (db) => Effect.try({ try: () => body(db), catch: storageFault }),
    (db) => Effect.sync(() => db.close()),
  ).pipe(Effect.retry({ times: 4, while: (error) => error.code === "LOCAL_STORE_BUSY", schedule: Schedule.spaced("50 millis") }));
  const parse = (row: { data: string }) => Schema.decodeUnknownSync(ReceiptSchema)(JSON.parse(row.data));
  const parsePin = (row: { data: string }) => Schema.decodeUnknownSync(VmPinSchema)(JSON.parse(row.data));
  const queryPins = (db: Database, activeOnly?: boolean) =>
    db.query<{ data: string }, []>(
      `SELECT data FROM vm_pins${activeOnly ? " WHERE status = 'active'" : ""} ORDER BY rowid ASC`,
    ).all().map(parsePin);
  const writePin = (db: Database, pin: VmPin): VmPin => {
    const validated = Schema.decodeUnknownSync(VmPinSchema)(pin);
    db.query(
      "INSERT INTO vm_pins (agent_id, vm_name, status, data) VALUES (?, ?, ?, ?) ON CONFLICT(agent_id) DO UPDATE SET vm_name = excluded.vm_name, status = excluded.status, data = excluded.data",
    ).run(validated.agentId, validated.vmName ?? null, validated.status, JSON.stringify(validated));
    return validated;
  };
  const get = (db: Database, id: string) => {
    const row = db.query<{ data: string }, [string]>("SELECT data FROM receipts WHERE request_id = ?").get(id);
    if (!row) throw new Fault({ code: "NOT_FOUND", message: "Local request receipt not found.", details: { requestId: id } });
    return parse(row);
  };
  const save = (db: Database, receipt: Receipt) => {
    db.query("UPDATE receipts SET state = ?, data = ? WHERE request_id = ?").run(receipt.state, JSON.stringify(receipt), receipt.requestId);
    return receipt;
  };

  return {
    prepare: (receipt) => using((db) => db.transaction(() => {
      db.query("INSERT INTO receipts (request_id, account, fingerprint, state, data) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING").run(receipt.requestId, receipt.account, receipt.fingerprint, receipt.state, JSON.stringify(receipt));
      const existing = get(db, receipt.requestId);
      if (existing.account !== receipt.account || existing.fingerprint !== receipt.fingerprint) {
        throw new Fault({ code: "REQUEST_CONFLICT", message: "This request ID belongs to a different account or task. No cloud operation was sent." });
      }
      return existing;
    }).immediate()),
    get: (id) => using((db) => get(db, id)),
    claim: (id) => using((db) => db.transaction(() => {
      const receipt = get(db, id);
      if (receipt.state !== "prepared") return false;
      save(db, { ...receipt, state: "dispatching", updatedAt: new Date().toISOString() });
      return true;
    }).immediate()),
    update: (id, patch) => using((db) => db.transaction(() => {
      const current = get(db, id);
      // A late timeout or a weaker observation cannot erase an accepted submission.
      if (current.state === "submitted") {
        if (patch.agentId && patch.agentId !== current.agentId) {
          throw new Fault({ code: "RECEIPT_CONFLICT", message: "A submitted receipt cannot change its agent ID." });
        }
        if (patch.state !== "submitted") return current;
        const rank = (attribution: Receipt["runAttribution"]) => attribution === "latest-observed" ? 1 : attribution === "operator-selected" ? 2 : 3;
        if (patch.runAttribution && rank(patch.runAttribution) < rank(current.runAttribution)) return current;
        if (current.runId && patch.runId && current.runId !== patch.runId) {
          if (rank(current.runAttribution) === 3) throw new Fault({ code: "RECEIPT_CONFLICT", message: "A confirmed run cannot be replaced by a different run." });
          if (rank(patch.runAttribution) <= rank(current.runAttribution)) return current;
        }
      }
      return save(db, { ...current, ...patch, updatedAt: new Date().toISOString() });
    }).immediate()),
    recordTelemetryByAgent: (agentId, runId, patch) => using((db) => db.transaction(() => {
      const rows = db.query<{ data: string }, []>("SELECT data FROM receipts WHERE state = 'submitted' ORDER BY rowid DESC").all();
      let updatedCount = 0;
      const now = new Date().toISOString();
      for (const row of rows) {
        const current = parse(row);
        if (current.agentId !== agentId) continue;
        if (runId !== undefined && current.runId !== undefined && current.runId !== runId) {
          if (patch.archived !== undefined) {
            save(db, { ...current, archived: patch.archived, updatedAt: now });
            updatedCount++;
          }
          continue;
        }
        save(db, {
          ...current,
          ...(patch.terminalStatus !== undefined ? { terminalStatus: patch.terminalStatus } : {}),
          ...(patch.archived !== undefined ? { archived: patch.archived } : {}),
          ...(patch.resolvedModel !== undefined ? { resolvedModel: patch.resolvedModel } : {}),
          ...(patch.usage !== undefined ? { usage: { ...current.usage, ...patch.usage } } : {}),
          updatedAt: now,
        });
        updatedCount++;
      }
      return updatedCount;
    }).immediate()),
    recordVmByAgent: (agentId, vm) => using((db) => db.transaction(() => {
      const rows = db.query<{ data: string }, []>("SELECT data FROM receipts WHERE state = 'submitted' ORDER BY rowid DESC").all();
      let updatedCount = 0;
      const now = new Date().toISOString();
      for (const row of rows) {
        const current = parse(row);
        if (current.agentId !== agentId) continue;
        const mergedVm: ReceiptVm = {
          ...current.vm,
          ...vm,
          ...(current.vm?.labels || vm.labels ? { labels: { ...(current.vm?.labels ?? {}), ...(vm.labels ?? {}) } } : {}),
          updatedAt: vm.updatedAt ?? now,
        };
        if ("leaseRunId" in vm && vm.leaseRunId === undefined) {
          delete (mergedVm as { leaseRunId?: string }).leaseRunId;
        }
        if ("idleSinceEpoch" in vm && vm.idleSinceEpoch === undefined) {
          delete (mergedVm as { idleSinceEpoch?: number }).idleSinceEpoch;
        }
        save(db, {
          ...current,
          vm: mergedVm,
          updatedAt: now,
        });
        updatedCount++;
      }
      return updatedCount;
    }).immediate()),
    list: () => using((db) => db.query<{ data: string }, []>("SELECT data FROM receipts ORDER BY rowid DESC").all().map(parse)),
    upsertPin: (pin) => using((db) => db.transaction(() => {
      if (pin.status === "active" && pin.vmName) {
        const now = new Date().toISOString();
        for (const existing of queryPins(db, true)) {
          if (existing.vmName === pin.vmName && existing.agentId !== pin.agentId) {
            writePin(db, {
              ...existing,
              status: "unpinned",
              unpinReason: "superseded-by-name",
              updatedAt: now,
            });
          }
        }
      }
      return writePin(db, pin);
    }).immediate()),
    getPin: (agentId) => using((db) => {
      const row = db.query<{ data: string }, [string]>("SELECT data FROM vm_pins WHERE agent_id = ?").get(agentId);
      return row ? parsePin(row) : undefined;
    }),
    listPins: (options) => using((db) => queryPins(db, options?.activeOnly)),
    listActivePinnedVmIds: () => using((db) =>
      db.query<{ agent_id: string }, []>("SELECT agent_id FROM vm_pins WHERE status = 'active' ORDER BY rowid ASC").all().map((row) => row.agent_id),
    ),
    unpin: (selector) => using((db) => db.transaction(() => {
      const now = new Date().toISOString();
      const targetStatus = selector.status ?? "unpinned";
      return queryPins(db, true)
        .filter((pin) => {
          if (selector.all === true) return true;
          if (selector.agentId !== undefined && selector.vmName !== undefined) {
            return pin.agentId === selector.agentId && pin.vmName === selector.vmName;
          }
          if (selector.agentId !== undefined) return pin.agentId === selector.agentId;
          if (selector.vmName !== undefined) return pin.vmName === selector.vmName;
          return false;
        })
        .map((pin) => writePin(db, {
          ...pin,
          status: targetStatus,
          updatedAt: now,
          ...(selector.reason ? { unpinReason: selector.reason } : {}),
        }));
    }).immediate()),
  };
}

export const ReceiptStoreLive = Layer.sync(ReceiptStore, () => makeReceiptStore(
  process.env.CURSOR_USE_STATE_DIR ?? join(homedir(), ".local", "state", "cursor-use"),
));
