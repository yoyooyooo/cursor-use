import { Clock, Effect } from "effect";

export const currentTimeMillis: Effect.Effect<number> = Clock.currentTimeMillis;

export const currentEpochSeconds: Effect.Effect<number> = Effect.map(
  Clock.currentTimeMillis,
  (ms) => Math.floor(ms / 1000),
);

export function formatIsoTimestamp(ms: number): string {
  return new Date(ms).toISOString();
}

export const currentIsoTimestamp: Effect.Effect<string> = Effect.map(
  Clock.currentTimeMillis,
  formatIsoTimestamp,
);

export function resolveNowMillis(explicitNowMs?: number | undefined): Effect.Effect<number> {
  return explicitNowMs !== undefined ? Effect.succeed(explicitNowMs) : Clock.currentTimeMillis;
}

export function resolveNowEpochSeconds(explicitEpochSec?: number | undefined): Effect.Effect<number> {
  return explicitEpochSec !== undefined ? Effect.succeed(explicitEpochSec) : currentEpochSeconds;
}

/**
 * Synchronous default-clock read strictly for non-Effect sync helper fallback parameters;
 * all Effect fibers read from their active Clock / TestClock context instead.
 */
export function liveClockMillisSync(): number {
  return Effect.runSync(Clock.currentTimeMillis);
}

export function liveClockEpochSecondsSync(): number {
  return Math.floor(liveClockMillisSync() / 1000);
}
