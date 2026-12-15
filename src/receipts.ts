import { createHash } from "node:crypto";
import { Database } from "bun:sqlite";
import { chmodSync, mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Context, Effect, Layer, Schedule, Schema } from "effect";
import { Fault } from "./errors.ts";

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
  expiresAtEpoch: Schema.optional(Schema.Number),
  leaseRunId: Schema.optional(Schema.String),
  vmName: Schema.optional(Schema.String),
  labels: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  startedAtEpoch: Schema.optional(Schema.Number),
  startedAt: Schema.optional(Schema.String),
  idleSinceEpoch: Schema.optional(Schema.Number),
  updatedAt: Schema.optional(Schema.String),
});
export type ReceiptVm = typeof ReceiptVmSchema.Type;
export type VmReceiptInfo = ReceiptVm;
export type VmIdent = Pick<ReceiptVm, "vmName" | "labels" | "startedAtEpoch" | "startedAt" | "idleSinceEpoch">;

const N_RE = /^[a-z0-9](?:[a-z0-9._-]{0,61}[a-z0-9])?$/, LV_RE = /^[A-Za-z0-9._:/@-]{1,128}$/;
export const reqNonce = (reqId?: string): string | undefined => {
  if (!reqId) return undefined;
  const h = createHash("sha256").update(`vm-lease:${reqId}`).digest("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
};
export const PERSIST_SH = 'PERSIST_JSON_PATH="${HOME:-/home/ubuntu}/.cursor-use-vm.json"';
const inv = (message: string) => new Fault({ code: "INVALID_INPUT", message });
export const checkVmName = (n: string): string => {
  if (typeof n !== "string" || !N_RE.test(n)) throw inv(`Invalid VM name '${String(n)}'.`);
  return n;
};
export function checkVmLabels(es?: ReadonlyArray<string>): Record<string, string> {
  const o: Record<string, string> = {};
  for (const e of es ?? []) {
    if (typeof e !== "string" || !e) throw inv("Invalid --label entry.");
    for (const s of e.split(",")) {
      const i = s.indexOf("=");
      if (i <= 0 || !N_RE.test(s.slice(0, i)) || !LV_RE.test(s.slice(i + 1))) throw inv(`Invalid --label '${s}'.`);
      o[s.slice(0, i)] = s.slice(i + 1);
    }
  }
  return o;
}
export const validateVmName = (n: string): Effect.Effect<string, Fault> =>
  Effect.try({ try: () => checkVmName(n), catch: (e) => (e instanceof Fault ? e : inv("Invalid VM name.")) });
export const parseVmLabels = (e: ReadonlyArray<string>): Effect.Effect<Record<string, string>, Fault> =>
  Effect.try({ try: () => checkVmLabels(e), catch: (err) => (err instanceof Fault ? err : inv("Invalid --label.")) });
export const okVmEpoch = (x: unknown): number =>
  typeof x === "number" && Number.isFinite(x) && x > 0 && x <= 8_640_000_000_000 ? Math.floor(x) : 0;
export const mergeVmLabels = (a?: Readonly<Record<string, string>>, b?: Readonly<Record<string, string>>) => {
  const m = { ...(a ?? {}), ...(b ?? {}) };
  return Object.keys(m).length ? m : undefined;
};
export const vmNameLabels = (vmName?: string, labels?: Readonly<Record<string, string>>) => ({
  ...(vmName ? { vmName } : {}),
  ...(labels && Object.keys(labels).length ? { labels } : {}),
});
export function extractVmIdent(p?: Record<string, unknown>): VmIdent {
  if (!p) return {};
  const l: Record<string, string> = {}, ep = okVmEpoch(p.startedAtEpoch), id = okVmEpoch(p.idleSinceEpoch);
  if (p.labels && typeof p.labels === "object" && !Array.isArray(p.labels)) {
    for (const [k, v] of Object.entries(p.labels)) if (typeof v === "string" && N_RE.test(k) && LV_RE.test(v)) l[k] = v;
  }
  const sa = ep ? new Date(ep * 1000).toISOString() : (typeof p.startedAt === "string" && p.startedAt ? p.startedAt : "");
  return { ...vmNameLabels(typeof p.vmName === "string" && N_RE.test(p.vmName) ? p.vmName : "", l), ...(ep ? { startedAtEpoch: ep } : {}), ...(sa ? { startedAt: sa } : {}), ...(id ? { idleSinceEpoch: id } : {}) };
}
export const mergeVmIdent = (a?: VmIdent, b?: VmIdent, act?: boolean): VmIdent => extractVmIdent({
  vmName: b?.vmName ?? a?.vmName,
  labels: mergeVmLabels(a?.labels, b?.labels),
  startedAtEpoch: b?.startedAtEpoch ?? a?.startedAtEpoch,
  idleSinceEpoch: act ? undefined : (b?.idleSinceEpoch ?? a?.idleSinceEpoch),
});
export function parseVmMetaJson<T extends VmIdent>(raw: string): T | undefined {
  try {
    const p = JSON.parse(raw.trim() || "{}") as Record<string, unknown>, o: Record<string, unknown> = {};
    if (!p || typeof p !== "object" || Array.isArray(p)) return;
    for (const [k, v] of Object.entries(p)) {
      if ((typeof v === "string" && v && !["vmName", "startedAt"].includes(k)) || (typeof v === "number" && Number.isFinite(v) && ["version", "expiresAtEpoch", "ttlSeconds"].includes(k))) o[k] = v;
    }
    const id = extractVmIdent(p);
    return Object.keys(o).length || Object.keys(id).length ? ({ version: 1, ...o, ...id } as unknown as T) : undefined;
  } catch { return; }
}
export const probeMetaCache = new Map<string, VmIdent & Record<string, unknown>>();
export function mergeProbeMeta<T extends VmIdent>(host: string, raw: string, act: boolean): T | undefined {
  const [jT = "{}", pT = "{}"] = raw.split("---CURSOR_USE_PERSIST_JSON---"), lm = parseVmMetaJson<T>(jT), pm = parseVmMetaJson<T>(pT);
  const m = pm || lm ? ({ ...pm, ...lm, version: 1, ...mergeVmIdent(pm, lm, act), ...(act ? { idleSinceEpoch: undefined } : {}) } as unknown as T) : undefined;
  if (m) probeMetaCache.set(host, m as VmIdent & Record<string, unknown>); else probeMetaCache.delete(host);
  return m;
}
export const atomicWriteSh = (d: string, v: string): ReadonlyArray<string> => [
  `[ ! -L ${d} ] && [ ! -L ${d}.tmp.$$ ] || exit 4`,
  `printf '%s\\n' "${v}" > ${d}.tmp.$$`,
  `if [ -L ${d} ]; then rm -f ${d}.tmp.$$; exit 4; fi`,
  `mv -f ${d}.tmp.$$ ${d}`,
];
export function buildIdlePersistLines(t: VmIdent & { leased?: boolean } & Record<string, unknown>, user: string, expPath: string): string {
  const { agentId, runId, requestId, environmentName, target, vmName, labels, host, startedAtEpoch, idleSinceEpoch, leased } = t;
  const st = okVmEpoch(startedAtEpoch) || undefined, kp = !leased ? okVmEpoch(idleSinceEpoch) || undefined : undefined;
  const b = Buffer.from(JSON.stringify({ version: 1, agentId, runId, requestId, environmentName, target, ...vmNameLabels(vmName, labels), host, user, startedAtEpoch: st })).toString("base64");
  return ["set -eu; umask 077", `rm -f ${expPath}; NOW=$(date +%s); IDLE=${kp ?? "$NOW"}; ${PERSIST_SH}`, `B=$(printf %s ${b} | base64 -d); J="\${B%\\}}${st ? "" : ',\\"startedAtEpoch\\":$NOW'},\\"idleSinceEpoch\\":$IDLE}"`, ...atomicWriteSh('"$PERSIST_JSON_PATH"', "$J"), 'printf "%s\\n" "$IDLE"'].join("\n");
}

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

export function activeReceiptsByAgent(receipts: ReadonlyArray<Receipt>): Map<string, Receipt> {
  const del = new Set(receipts.filter((r) => r.terminalStatus === "DELETED").map((r) => r.agentId)), m = new Map<string, Receipt>();
  for (const r of receipts) {
    if (r.state !== "submitted" || !r.agentId || del.has(r.agentId)) continue;
    const c = m.get(r.agentId);
    if (!c) { m.set(r.agentId, r); continue; }
    const vm = r.vm || c.vm ? { ...r.vm, ...c.vm, ...(r.vm?.labels || c.vm?.labels ? { labels: { ...r.vm?.labels, ...c.vm?.labels } } : {}) } : undefined;
    if (vm && c.vm && c.vm.idleSinceEpoch === undefined && (c.vm.expiresAtEpoch ?? 0) > 0) delete (vm as { idleSinceEpoch?: number }).idleSinceEpoch;
    const e = c.environmentName ?? r.environmentName, t = c.target ?? r.target;
    m.set(r.agentId, { ...c, ...(e ? { environmentName: e } : {}), ...(t ? { target: t } : {}), ...(vm ? { vm } : {}) });
  }
  return m;
}

export const recordVmIdle = (
  s: { readonly recordVmByAgent: (agentId: string, vm: ReceiptVm) => Effect.Effect<number, Fault> },
  t: VmIdent & { readonly agentId?: string | undefined; readonly leased?: boolean },
  out = "",
) => t.agentId ? Effect.ignore(s.recordVmByAgent(t.agentId, { expiresAtEpoch: 0, leaseRunId: undefined, idleSinceEpoch: okVmEpoch(Number(out.trim())) || (!t.leased ? okVmEpoch(t.idleSinceEpoch) : 0) || Math.floor(Date.now() / 1000) })) : Effect.void;

export class ReceiptStore extends Context.Service<ReceiptStore, {
  readonly prepare: (receipt: Receipt) => Effect.Effect<Receipt, Fault>;
  readonly get: (requestId: string) => Effect.Effect<Receipt, Fault>;
  readonly claim: (requestId: string) => Effect.Effect<boolean, Fault>;
  readonly update: (requestId: string, patch: Pick<Receipt, "state"> & Partial<Pick<Receipt, "agentId" | "runId" | "error" | "runAttribution" | "resolvedModel" | "delivery" | "terminalStatus" | "archived" | "usage" | "vm">>) => Effect.Effect<Receipt, Fault>;
  readonly recordTelemetryByAgent: (agentId: string, runId: string | undefined, patch: ReceiptTelemetryPatch) => Effect.Effect<number, Fault>;
  readonly recordVmByAgent: (agentId: string, vm: ReceiptVm) => Effect.Effect<number, Fault>;
  readonly list: () => Effect.Effect<ReadonlyArray<Receipt>, Fault>;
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
          return db;
        } catch (error) { db.close(); throw error; }
      },
      catch: storageFault,
    }),
    (db) => Effect.try({ try: () => body(db), catch: storageFault }),
    (db) => Effect.sync(() => db.close()),
  ).pipe(Effect.retry({ times: 4, while: (error) => error.code === "LOCAL_STORE_BUSY", schedule: Schedule.spaced("50 millis") }));
  const parse = (row: { data: string }) => Schema.decodeUnknownSync(ReceiptSchema)(JSON.parse(row.data));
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
  };
}

export const ReceiptStoreLive = Layer.sync(ReceiptStore, () => makeReceiptStore(
  process.env.CURSOR_USE_STATE_DIR ?? join(homedir(), ".local", "state", "cursor-use"),
));

export const fmtVmPromptExt = (vmName?: string, labels?: Readonly<Record<string, string>>): string => {
  const vn = vmName !== undefined ? checkVmName(vmName) : undefined;
  const vl = labels && Object.keys(labels).length ? checkVmLabels(Object.entries(labels).map(([k, v]) => (typeof v === "string" ? `${k}=${v}` : "!"))) : undefined;
  return `${vn ? `,"vmName":${JSON.stringify(vn)}` : ""}${vl ? `,"labels":${JSON.stringify(vl)}` : ""}`;
};
export { activeReceiptsByAgent as aRecs, atomicWriteSh as atSh, checkVmLabels as chkL, checkVmName as chkN, extractVmIdent as idOf, mergeVmIdent as mrgId, mergeVmLabels as mrgL, okVmEpoch as okE, PERSIST_SH as P_SH, probeMetaCache as pCache, recordVmIdle as recIdle, vmNameLabels as nmL };
