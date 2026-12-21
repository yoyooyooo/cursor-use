import { Database } from "bun:sqlite";
import { chmodSync, mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Context, Effect, Layer, Schedule } from "effect";
import { tryLoadQuotaConfigSync, type QuotaPoolConfig, type UserConfig } from "./config.ts";
import { assertInput, Fault } from "../kernel/errors.ts";
import { recordLifecycleEventBestEffort } from "./trace.ts";
import type { ModelSelectionPlan, ResolvedCandidate } from "../kernel/model-roles.ts";

export const QUOTA_BAR_IDS = ["bar1", "bar2"] as const;
export type QuotaBarId = (typeof QUOTA_BAR_IDS)[number];
export const DEFAULT_QUOTA_POOL_IDS = ["auto_composer", "api"] as const;
export type QuotaPoolId = string;
export type ModelQuotaClass = QuotaBarId | "premium";
export type LowCostTier = "cheap" | "tiny";

export const DEFAULT_RATE_LIMIT_PER_MINUTE = 240;
export const DEFAULT_RATE_LIMIT_PER_HOUR = 4_800;
export const DEFAULT_QUOTA_COOLDOWN_SECONDS = 900;
export const DEFAULT_RATE_AUTO_WAIT_MS = 3_000;

export const DEFAULT_CHEAP_TIER_SPECS = [
  "composer-2.5:slow",
  "claude-haiku-5-5:low",
  "gpt-6-luna:low",
] as const;

export const DEFAULT_TINY_TIER_SPECS = [
  "claude-haiku-5-5:low",
  "gpt-6-luna:low",
] as const;

export type QuotaBarSnapshot = {
  readonly bar: QuotaBarId;
  readonly label: string;
  readonly status: "healthy" | "tripped";
  readonly trippedAt: string | null;
  readonly cooldownUntil: string | null;
  readonly cooldownRemainingSec: number;
  readonly lastErrorCode: string | null;
  readonly lastModelId: string | null;
  readonly tripCount: number;
  readonly successCount: number;
  readonly updatedAt: string | null;
};

export type RateLimiterSnapshot = {
  readonly perMinuteLimit: number;
  readonly usedLastMinute: number;
  readonly remainingMinute: number;
  readonly perHourLimit: number;
  readonly usedLastHour: number;
  readonly remainingHour: number;
  readonly nextSlotAvailableInSec: number;
};

export type QuotaReport = {
  readonly schema: "v1";
  readonly observedAt: string;
  readonly policy: {
    readonly allowEscalationToWorker: false;
    readonly defaultCooldownSeconds: number;
    readonly tiers: {
      readonly cheap: ReadonlyArray<QuotaBarId>;
      readonly tiny: ReadonlyArray<QuotaBarId>;
    };
  };
  readonly bars: {
    readonly bar1: QuotaBarSnapshot;
    readonly bar2: QuotaBarSnapshot;
  };
  readonly rateLimiter: RateLimiterSnapshot;
};

export type QuotaLimitsConfig = {
  readonly perMinuteLimit?: number | undefined;
  readonly perHourLimit?: number | undefined;
  readonly cooldownSeconds?: number | undefined;
  readonly maxAutoWaitMs?: number | undefined;
};

const BAR_LABELS: Record<QuotaBarId, string> = {
  bar1: "Proprietary low-cost pool (composer-*)",
  bar2: "Non-proprietary low-cost pool (haiku / luna / flash / mini)",
};

export function classifyModelQuotaBar(modelId: string): ModelQuotaClass {
  const normalized = modelId.trim().toLowerCase();
  if (/^composer(?:[-._/]|$)/.test(normalized)) {
    return "bar1";
  }
  if (/(?:^|[-._/:])(?:haiku|luna|flash|mini|nano|small|lite)(?:[-._/:0-9]|$)/.test(normalized)) {
    return "bar2";
  }
  return "premium";
}

function escapeRegExp(literal: string): string {
  return literal.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function matchesModelPattern(candidate: string, pattern: string): boolean {
  const p = pattern.trim().toLowerCase();
  if (!p) return false;
  if (p.includes("*") || p.includes("?")) {
    const regexSource = "^" + p.split(/(\*|\?)/).map((part) => {
      if (part === "*") return ".*";
      if (part === "?") return ".";
      return escapeRegExp(part);
    }).join("") + "$";
    return new RegExp(regexSource).test(candidate);
  }
  return candidate === p || candidate.startsWith(`${p}-`) || candidate.startsWith(`${p}.`) || candidate.startsWith(`${p}/`) || candidate.startsWith(`${p}_`);
}

function extractQuotaPools(
  config?: Pick<UserConfig, "quota"> | UserConfig["quota"],
): Readonly<Record<string, QuotaPoolConfig>> | undefined {
  if (!config) return undefined;
  if ("quota" in config && config.quota !== undefined) return config.quota.pools;
  if ("pools" in config) return config.pools;
  return undefined;
}

export function classifyQuotaPool(
  modelOrRole: string,
  config?: Pick<UserConfig, "quota"> | UserConfig["quota"],
): QuotaPoolId {
  const normalized = modelOrRole.trim().toLowerCase();
  const head = normalized.split(":")[0] ?? normalized;
  const bareRole = head.replace(/^@/, "");
  const pools = extractQuotaPools(config);
  if (pools) {
    for (const [poolId, rule] of Object.entries(pools)) {
      if (rule.roles?.some((role) => {
        const r = role.trim().toLowerCase().split(":")[0] ?? role.trim().toLowerCase();
        return r === head || r.replace(/^@/, "") === bareRole;
      })) {
        return poolId;
      }
      if (rule.matchModels?.some((pattern) => matchesModelPattern(normalized, pattern) || matchesModelPattern(head, pattern))) {
        return poolId;
      }
    }
  }
  if (head === "auto" || bareRole === "auto" || /^composer(?:[-._/]|$)/.test(head)) {
    return "auto_composer";
  }
  return "api";
}

export function inferLowCostTier(explicitTier: string | undefined, requestedModel: string | undefined): LowCostTier | undefined {
  if (explicitTier !== undefined) {
    assertInput(
      explicitTier === "cheap" || explicitTier === "tiny" || explicitTier === "auto",
      '--tier must be one of "cheap", "tiny", or "auto".',
    );
    if (explicitTier === "cheap" || explicitTier === "tiny") return explicitTier;
  }
  if (!requestedModel) return undefined;
  const head = requestedModel.trim().split(":")[0];
  if (head === "@cheap") return "cheap";
  if (head === "@tiny") return "tiny";
  return undefined;
}

export function allowedBarsForTier(tier: LowCostTier): ReadonlySet<QuotaBarId> {
  return tier === "cheap" ? new Set<QuotaBarId>(["bar1", "bar2"]) : new Set<QuotaBarId>(["bar2"]);
}

export function isQuotaExhaustionError(error: Fault): boolean {
  return error.status === 402
    || error.providerCode === "usage_limit_exceeded"
    || error.providerCode === "quota_exceeded"
    || error.providerCode === "resource_exhausted";
}

export function filterPlanForLowCostTier(
  plan: ModelSelectionPlan,
  tier: LowCostTier,
  report: QuotaReport,
): {
  readonly filteredPlan: ModelSelectionPlan;
  readonly rejectedPremiumModels: ReadonlyArray<string>;
  readonly skippedTrippedBars: ReadonlyArray<QuotaBarId>;
} {
  const allowedBars = allowedBarsForTier(tier);
  const rejectedPremiumModels: string[] = [];
  const skippedBars = new Set<QuotaBarId>();
  const kept: ResolvedCandidate[] = [];

  for (const candidate of plan.candidates) {
    const cls = classifyModelQuotaBar(candidate.id);
    if (cls === "premium" || !allowedBars.has(cls)) {
      rejectedPremiumModels.push(candidate.id);
      continue;
    }
    const barSnap = report.bars[cls];
    if (barSnap.status === "tripped" && barSnap.cooldownRemainingSec > 0) {
      skippedBars.add(cls);
      continue;
    }
    kept.push(candidate);
  }

  if (kept.length === 0) {
    const trippedDetails = [...skippedBars].map((b) => report.bars[b]);
    const minWait = trippedDetails.length > 0
      ? Math.max(1, Math.min(...trippedDetails.map((b) => b.cooldownRemainingSec)))
      : undefined;
    const reason = skippedBars.size > 0
      ? `All eligible low-cost quota bars for --tier ${tier} are currently tripped (${[...skippedBars].join(", ")}); refusing to escalate to high-cost @worker models.`
      : `No eligible low-cost model candidates remain for --tier ${tier} after blocking escalation to [${rejectedPremiumModels.join(", ")}].`;
    throw new Fault({
      code: "QUOTA_EXHAUSTED",
      message: reason,
      status: 402,
      uncertain: false,
      retryAfterSeconds: minWait,
      nextStep: "inspect-or-reset-quota-bars",
      details: {
        tier,
        allowEscalationToWorker: false,
        rejectedPremiumModels,
        skippedTrippedBars: [...skippedBars],
        bars: report.bars,
      },
    });
  }

  return {
    filteredPlan: { ...plan, candidates: kept },
    rejectedPremiumModels,
    skippedTrippedBars: [...skippedBars],
  };
}

type QuotaBarRow = {
  bar_id: string;
  status: string;
  tripped_at_ms: number | null;
  cooldown_until_ms: number | null;
  last_error_code: string | null;
  last_model_id: string | null;
  trip_count: number;
  success_count: number;
  updated_at: string | null;
};

export class QuotaStore extends Context.Service<QuotaStore, {
  readonly inspect: (nowMs?: number) => Effect.Effect<QuotaReport, Fault>;
  readonly tripBar: (input: {
    readonly bar: QuotaBarId;
    readonly modelId?: string | undefined;
    readonly errorCode?: string | undefined;
    readonly cooldownSeconds?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<QuotaReport, Fault>;
  readonly recordSuccess: (bar: QuotaBarId, modelId: string, startedAtMs?: number, nowMs?: number) => Effect.Effect<void, Fault>;
  readonly resetBars: (target: QuotaBarId | "all", nowMs?: number) => Effect.Effect<QuotaReport, Fault>;
  readonly acquireRateSlot: (method: string, path: string, nowMs?: number) => Effect.Effect<RateLimiterSnapshot, Fault>;
}>()("cursor-use/QuotaStore") {}

function resolveEnvInt(name: string, fallback: number, min: number, max: number): number {
  const raw = process.env[name];
  if (!raw) return fallback;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) return fallback;
  return parsed;
}

export function makeQuotaStore(directory: string, config: QuotaLimitsConfig = {}): typeof QuotaStore.Service {
  const databasePath = join(directory, "state.sqlite");
  const perMinuteLimit = config.perMinuteLimit ?? resolveEnvInt("CURSOR_USE_RATE_LIMIT_PER_MIN", DEFAULT_RATE_LIMIT_PER_MINUTE, 1, 10_000);
  const perHourLimit = config.perHourLimit ?? resolveEnvInt("CURSOR_USE_RATE_LIMIT_PER_HOUR", DEFAULT_RATE_LIMIT_PER_HOUR, 1, 100_000);
  const defaultCooldownSeconds = config.cooldownSeconds ?? resolveEnvInt("CURSOR_USE_QUOTA_COOLDOWN_SEC", DEFAULT_QUOTA_COOLDOWN_SECONDS, 5, 86_400);
  const maxAutoWaitMs = config.maxAutoWaitMs ?? DEFAULT_RATE_AUTO_WAIT_MS;

  const storageFault = (error: unknown) => {
    if (error instanceof Fault) return error;
    const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "UNKNOWN";
    return new Fault({
      code: code.startsWith("SQLITE_BUSY") || code === "SQLITE_LOCKED" ? "LOCAL_STORE_BUSY" : "LOCAL_STORE_ERROR",
      message: "Unable to read or update cursor-use quota ledger.",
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
          db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;");
          db.exec(`
            CREATE TABLE IF NOT EXISTS quota_bars (
              bar_id TEXT PRIMARY KEY,
              status TEXT NOT NULL,
              tripped_at_ms INTEGER,
              cooldown_until_ms INTEGER,
              last_error_code TEXT,
              last_model_id TEXT,
              trip_count INTEGER NOT NULL DEFAULT 0,
              success_count INTEGER NOT NULL DEFAULT 0,
              updated_at TEXT
            );
            CREATE TABLE IF NOT EXISTS api_rate_window (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              ts_ms INTEGER NOT NULL,
              method TEXT NOT NULL,
              endpoint TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_api_rate_window_ts ON api_rate_window(ts_ms);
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
  ).pipe(Effect.retry({ times: 4, while: (error) => error.code === "LOCAL_STORE_BUSY", schedule: Schedule.spaced("50 millis") }));

  const readBarSnapshot = (db: Database, bar: QuotaBarId, nowMs: number): QuotaBarSnapshot => {
    const row = db.query<QuotaBarRow, [string]>("SELECT * FROM quota_bars WHERE bar_id = ?").get(bar);
    if (!row) {
      return {
        bar,
        label: BAR_LABELS[bar],
        status: "healthy",
        trippedAt: null,
        cooldownUntil: null,
        cooldownRemainingSec: 0,
        lastErrorCode: null,
        lastModelId: null,
        tripCount: 0,
        successCount: 0,
        updatedAt: null,
      };
    }
    const cooldownUntilMs = row.cooldown_until_ms;
    const activeTrip = row.status === "tripped" && cooldownUntilMs !== null && cooldownUntilMs > nowMs;
    if (row.status === "tripped" && !activeTrip) {
      const healedAt = new Date(nowMs).toISOString();
      db.query("UPDATE quota_bars SET status = 'healthy', cooldown_until_ms = NULL, updated_at = ? WHERE bar_id = ?").run(healedAt, bar);
    }
    const remainingSec = activeTrip && cooldownUntilMs !== null
      ? Math.max(1, Math.ceil((cooldownUntilMs - nowMs) / 1000))
      : 0;
    return {
      bar,
      label: BAR_LABELS[bar],
      status: activeTrip ? "tripped" : "healthy",
      trippedAt: row.tripped_at_ms !== null ? new Date(row.tripped_at_ms).toISOString() : null,
      cooldownUntil: activeTrip && cooldownUntilMs !== null ? new Date(cooldownUntilMs).toISOString() : null,
      cooldownRemainingSec: remainingSec,
      lastErrorCode: row.last_error_code,
      lastModelId: row.last_model_id,
      tripCount: row.trip_count,
      successCount: row.success_count,
      updatedAt: row.updated_at,
    };
  };

  const readRateSnapshot = (db: Database, nowMs: number): { snapshot: RateLimiterSnapshot; waitMs: number } => {
    const hourFloor = nowMs - 3_600_000;
    const minFloor = nowMs - 60_000;
    db.query("DELETE FROM api_rate_window WHERE ts_ms <= ?").run(hourFloor);
    const usedHour = db.query<{ c: number }, [number]>("SELECT COUNT(*) as c FROM api_rate_window WHERE ts_ms > ?").get(hourFloor)?.c ?? 0;
    const usedMin = db.query<{ c: number }, [number]>("SELECT COUNT(*) as c FROM api_rate_window WHERE ts_ms > ?").get(minFloor)?.c ?? 0;

    let waitMs = 0;
    if (usedMin >= perMinuteLimit) {
      const oldestMin = db.query<{ ts_ms: number }, [number, number]>(
        "SELECT ts_ms FROM api_rate_window WHERE ts_ms > ? ORDER BY ts_ms ASC LIMIT 1 OFFSET ?",
      ).get(minFloor, Math.max(0, usedMin - perMinuteLimit));
      if (oldestMin) {
        waitMs = Math.max(waitMs, oldestMin.ts_ms + 60_000 - nowMs + 1);
      }
    }
    if (usedHour >= perHourLimit) {
      const oldestHour = db.query<{ ts_ms: number }, [number, number]>(
        "SELECT ts_ms FROM api_rate_window WHERE ts_ms > ? ORDER BY ts_ms ASC LIMIT 1 OFFSET ?",
      ).get(hourFloor, Math.max(0, usedHour - perHourLimit));
      if (oldestHour) {
        waitMs = Math.max(waitMs, oldestHour.ts_ms + 3_600_000 - nowMs + 1);
      }
    }

    return {
      waitMs,
      snapshot: {
        perMinuteLimit,
        usedLastMinute: usedMin,
        remainingMinute: Math.max(0, perMinuteLimit - usedMin),
        perHourLimit,
        usedLastHour: usedHour,
        remainingHour: Math.max(0, perHourLimit - usedHour),
        nextSlotAvailableInSec: waitMs > 0 ? Math.max(1, Math.ceil(waitMs / 1000)) : 0,
      },
    };
  };

  const buildReport = (db: Database, nowMs: number): QuotaReport => {
    const bar1 = readBarSnapshot(db, "bar1", nowMs);
    const bar2 = readBarSnapshot(db, "bar2", nowMs);
    const { snapshot } = readRateSnapshot(db, nowMs);
    return {
      schema: "v1",
      observedAt: new Date(nowMs).toISOString(),
      policy: {
        allowEscalationToWorker: false,
        defaultCooldownSeconds,
        tiers: {
          cheap: ["bar1", "bar2"],
          tiny: ["bar2"],
        },
      },
      bars: { bar1, bar2 },
      rateLimiter: snapshot,
    };
  };

  return {
    inspect: (nowMs = Date.now()) => using((db) => db.transaction(() => buildReport(db, nowMs)).immediate()),
    tripBar: (input) => using((db) => db.transaction(() => {
      const nowMs = input.nowMs ?? Date.now();
      const cooldownSec = input.cooldownSeconds ?? defaultCooldownSeconds;
      assertInput(Number.isInteger(cooldownSec) && cooldownSec >= 1 && cooldownSec <= 86_400, "Quota cooldown must be between 1 and 86400 seconds.");
      const cooldownUntilMs = nowMs + cooldownSec * 1000;
      const nowIso = new Date(nowMs).toISOString();
      db.query(`
        INSERT INTO quota_bars (bar_id, status, tripped_at_ms, cooldown_until_ms, last_error_code, last_model_id, trip_count, success_count, updated_at)
        VALUES (?, 'tripped', ?, ?, ?, ?, 1, 0, ?)
        ON CONFLICT(bar_id) DO UPDATE SET
          status = 'tripped',
          tripped_at_ms = excluded.tripped_at_ms,
          cooldown_until_ms = MAX(COALESCE(quota_bars.cooldown_until_ms, 0), excluded.cooldown_until_ms),
          last_error_code = COALESCE(excluded.last_error_code, quota_bars.last_error_code),
          last_model_id = COALESCE(excluded.last_model_id, quota_bars.last_model_id),
          trip_count = quota_bars.trip_count + 1,
          updated_at = excluded.updated_at
      `).run(input.bar, nowMs, cooldownUntilMs, input.errorCode ?? "quota_exceeded", input.modelId ?? null, nowIso);
      return { report: buildReport(db, nowMs), cooldownSec };
    }).immediate()).pipe(Effect.map(({ report, cooldownSec }) => {
      recordLifecycleEventBestEffort(directory, {
        eventType: "quota_bar_trip",
        details: { bar: input.bar, cooldownSeconds: cooldownSec, errorCode: input.errorCode, modelId: input.modelId },
      });
      return report;
    })),
    recordSuccess: (bar, modelId, startedAtMs, nowMs = Date.now()) => using((db) => db.transaction(() => {
      const nowIso = new Date(nowMs).toISOString();
      const cutoffMs = startedAtMs ?? nowMs;
      db.query(`
        INSERT INTO quota_bars (bar_id, status, tripped_at_ms, cooldown_until_ms, last_error_code, last_model_id, trip_count, success_count, updated_at)
        VALUES (?, 'healthy', NULL, NULL, NULL, ?, 0, 1, ?)
        ON CONFLICT(bar_id) DO UPDATE SET
          status = CASE
            WHEN quota_bars.status = 'tripped' AND COALESCE(quota_bars.tripped_at_ms, 0) > ? THEN quota_bars.status
            ELSE 'healthy'
          END,
          cooldown_until_ms = CASE
            WHEN quota_bars.status = 'tripped' AND COALESCE(quota_bars.tripped_at_ms, 0) > ? THEN quota_bars.cooldown_until_ms
            ELSE NULL
          END,
          last_model_id = excluded.last_model_id,
          success_count = quota_bars.success_count + 1,
          updated_at = excluded.updated_at
      `).run(bar, modelId, nowIso, cutoffMs, cutoffMs);
    }).immediate()),
    resetBars: (target, nowMs = Date.now()) => using((db) => db.transaction(() => {
      const nowIso = new Date(nowMs).toISOString();
      const bars: ReadonlyArray<QuotaBarId> = target === "all" ? ["bar1", "bar2"] : [target];
      for (const bar of bars) {
        db.query(`
          INSERT INTO quota_bars (bar_id, status, tripped_at_ms, cooldown_until_ms, last_error_code, last_model_id, trip_count, success_count, updated_at)
          VALUES (?, 'healthy', NULL, NULL, NULL, NULL, 0, 0, ?)
          ON CONFLICT(bar_id) DO UPDATE SET
            status = 'healthy',
            cooldown_until_ms = NULL,
            updated_at = excluded.updated_at
        `).run(bar, nowIso);
      }
      return buildReport(db, nowMs);
    }).immediate()),
    acquireRateSlot: (method, path, explicitNowMs) => Effect.gen(function* () {
      while (true) {
        const nowMs = explicitNowMs ?? Date.now();
        const attempt = yield* using((db) => db.transaction(() => {
          const { snapshot, waitMs } = readRateSnapshot(db, nowMs);
          if (waitMs > 0) {
            return { acquired: false as const, waitMs, snapshot };
          }
          const cleanPath = path.split("?")[0] ?? path;
          db.query("INSERT INTO api_rate_window (ts_ms, method, endpoint) VALUES (?, ?, ?)").run(nowMs, method, cleanPath);
          const post = readRateSnapshot(db, nowMs);
          return {
            acquired: true as const,
            waitMs: 0,
            snapshot: post.snapshot,
          };
        }).immediate());
        if (attempt.acquired) {
          return attempt.snapshot;
        }
        if (explicitNowMs === undefined && attempt.waitMs <= maxAutoWaitMs) {
          yield* Effect.sleep(attempt.waitMs);
          continue;
        }
        const retrySec = Math.max(1, Math.ceil(attempt.waitMs / 1000));
        return yield* Effect.fail(new Fault({
          code: "LOCAL_RATE_LIMITED",
          message: `Local Cloud API token bucket saturated (${attempt.snapshot.usedLastMinute}/${perMinuteLimit} req/min, ${attempt.snapshot.usedLastHour}/${perHourLimit} req/hr). Wait ${retrySec}s before retrying.`,
          status: 429,
          uncertain: false,
          retryAfterSeconds: retrySec,
          nextStep: "wait-rate-bucket",
          details: { rateLimiter: attempt.snapshot },
        }));
      }
    }),
  };
}

export const defaultStateDir = () => process.env.CURSOR_USE_STATE_DIR ?? join(homedir(), ".local", "state", "cursor-use");

export const QuotaStoreLive = Layer.sync(QuotaStore, () => makeQuotaStore(defaultStateDir(), tryLoadQuotaConfigSync()));
