import { Cause, Clock, Context, Duration, Effect, Layer, Option, Schedule, Schema, Stream } from "effect";
import { Fault, toRedactedSecret } from "../kernel/errors.ts";
import { tryLoadQuotaConfigSync } from "./config.ts";
import { cursorEvents, type WireEvent } from "./cursor-events.ts";
import { loadCursorUseEnv } from "./env-config.ts";
import {
  type ClientOptions,
  cursorRequestTimeoutFault,
  executeScopedCursorRequest,
  httpResponseFailure,
  makeFetchHttpClientLayer,
  type Method,
  readBoundedResponseText,
} from "./http-boundary.ts";
import { makeQuotaStore, QuotaStore } from "./quota.ts";
import { emitLifecycleEventBestEffort, type LifecycleEventInput } from "./trace.ts";
export type { Method } from "./http-boundary.ts";

export class CursorApi extends Context.Service<CursorApi, {
  readonly request: (method: Method, path: string, body?: unknown) => Effect.Effect<unknown, Fault>;
  readonly events: (path: string, lastEventId?: string) => Stream.Stream<WireEvent, Fault>;
}>()("cursor-use/CursorApi") {}

export const MAX_AUTO_RETRY_AFTER_SECONDS = 30;
const JsonUnknownCodec = Schema.fromJsonString(Schema.Unknown);

export function isIdempotentLifecycleWrite(method: Method, path: string, body?: unknown): boolean {
  return method === "POST" && body === undefined && (
    /^\/v1\/agents\/[^/?#]+\/(?:archive|unarchive)$/.test(path)
    || /^\/v1\/agents\/[^/?#]+\/runs\/[^/?#]+\/cancel$/.test(path)
  );
}

export type CursorApiOptions = ClientOptions & {
  readonly beforeRequest?: ((method: Method, path: string) => Effect.Effect<void, Fault>) | undefined;
  readonly retryBaseDelayMs?: number | undefined;
};
export type CursorClientOptions = CursorApiOptions;

function computeNetworkRetryDelayMs(retryIndex: number, baseDelayMs: number): number {
  if (baseDelayMs <= 0) return 0;
  if (retryIndex === 0) {
    const jitter = Math.floor(Math.random() * (baseDelayMs / 3 + 1));
    return baseDelayMs + jitter;
  }
  const secondBase = Math.round(baseDelayMs * (400 / 150));
  const secondJitterMax = Math.round(baseDelayMs * (100 / 150));
  const jitter = Math.floor(Math.random() * (secondJitterMax + 1));
  return secondBase + jitter;
}

function isTransientGetNetworkError(method: Method, error: Fault): boolean {
  if (method !== "GET" || error.code !== "NETWORK_ERROR" || error.uncertain !== false) return false;
  if (error.status !== undefined) return false;
  if (/^(?:The operation was aborted|signal is aborted|This operation was aborted)/i.test(error.message)) return false;
  return true;
}

function makeCursorRetrySchedule(
  method: Method,
  path: string,
  body: unknown,
  retryBaseDelayMs: number,
  onTelemetry: (event: LifecycleEventInput) => Effect.Effect<void>,
): Schedule.Schedule<number, Fault> {
  return Schedule.fromStepWithMetadata(
    Effect.sync(() => {
      let networkRetries = 0;
      return (meta: Schedule.InputMetadata<Fault>) => {
        const attemptIndex = meta.attempt - 1;
        const error = meta.input;
        const retryAfter = (error.details as { retryAfterSeconds?: number } | undefined)?.retryAfterSeconds;
        const retrySafe = method === "GET" || isIdempotentLifecycleWrite(method, path, body);
        const server5xxRetry = method === "GET" && Boolean(error.status && error.status >= 500) && attemptIndex < 2;
        const rateRetry =
          retrySafe
          && error.status === 429
          && error.uncertain === false
          && (retryAfter === undefined || retryAfter <= MAX_AUTO_RETRY_AFTER_SECONDS)
          && attemptIndex < 4;
        const networkRetry = isTransientGetNetworkError(method, error) && networkRetries < 2;

        if (!server5xxRetry && !rateRetry && !networkRetry) {
          return Cause.done(attemptIndex);
        }

        let delayMs: number;
        if (networkRetry) {
          delayMs = computeNetworkRetryDelayMs(networkRetries, retryBaseDelayMs);
          networkRetries += 1;
        } else if (rateRetry) {
          delayMs = retryAfter !== undefined
            ? Math.max(250, retryAfter * 1000)
            : Math.min(8_000, 500 * 2 ** attemptIndex);
          return onTelemetry({
            eventType: "api_retry_429",
            details: { method, path, attempt: attemptIndex, retryAfterSeconds: retryAfter },
          }).pipe(Effect.as([attemptIndex, Duration.millis(delayMs)] as [number, Duration.Duration]));
        } else {
          delayMs = 250 * 2 ** attemptIndex;
        }
        return Effect.succeed([attemptIndex, Duration.millis(delayMs)] as [number, Duration.Duration]);
      };
    }),
  );
}

export function makeCursorApi(options: CursorApiOptions): typeof CursorApi.Service {
  const maxBytes = options.maxBytes ?? 8 * 1024 * 1024;
  const timeoutMs = options.timeoutMs ?? 120_000;
  const retryBaseDelayMs = options.retryBaseDelayMs ?? 150;
  const safeOptions: CursorApiOptions = {
    ...options,
    apiKey: toRedactedSecret(options.apiKey),
  };
  const httpLayer = makeFetchHttpClientLayer(options.fetch);
  const decodeJsonUnknown = Schema.decodeUnknownEffect(JsonUnknownCodec);

  const executeOnce = (method: Method, path: string, body?: unknown): Effect.Effect<unknown, Fault> =>
    Effect.gen(function* () {
      if (options.beforeRequest) {
        yield* options.beforeRequest(method, path);
      }
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const response = yield* executeScopedCursorRequest(
            safeOptions,
            method,
            path,
            body,
            undefined,
            "application/json",
            httpLayer,
          );
          const text = yield* readBoundedResponseText(response, maxBytes, method !== "GET", method, safeOptions.apiKey);
          if (response.status < 200 || response.status >= 300) {
            const nowMs = yield* Clock.currentTimeMillis;
            return yield* Effect.fail(httpResponseFailure(response, method, path, text, safeOptions.apiKey, nowMs));
          }
          if (response.status === 204) return {};
          return yield* decodeJsonUnknown(text).pipe(
            Effect.mapError(
              () =>
                new Fault({
                  code: "PROVIDER_CONTRACT",
                  message: "Cursor returned invalid JSON.",
                  uncertain: method !== "GET",
                }),
            ),
          );
        }),
      ).pipe(
        Effect.timeoutOrElse({
          duration: timeoutMs,
          orElse: () => Effect.fail(cursorRequestTimeoutFault(method)),
        }),
      );
    });

  return {
    request: (method, path, body) =>
      executeOnce(method, path, body).pipe(
        Effect.retry(
          makeCursorRetrySchedule(method, path, body, retryBaseDelayMs, (ev) => emitLifecycleEventBestEffort(ev)),
        ),
      ),
    events: (path, lastEventId) =>
      options.beforeRequest
        ? Stream.unwrap(
            options.beforeRequest("GET", path).pipe(
              Effect.map(() => cursorEvents(safeOptions, path, lastEventId)),
            ),
          )
        : cursorEvents(safeOptions, path, lastEventId),
  };
}

export const CursorApiLive: Layer.Layer<CursorApi> = Layer.effect(
  CursorApi,
  Effect.gen(function* () {
    const envCfg = yield* loadCursorUseEnv;
    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    const diskQuota = tryLoadQuotaConfigSync() ?? {};
    const quota = Option.isSome(quotaOpt)
      ? quotaOpt.value
      : makeQuotaStore(envCfg.stateDir, {
          ...diskQuota,
          perMinuteLimit: diskQuota.perMinuteLimit ?? envCfg.rateLimitPerMinute,
          perHourLimit: diskQuota.perHourLimit ?? envCfg.rateLimitPerHour,
          cooldownSeconds: diskQuota.cooldownSeconds ?? envCfg.quotaCooldownSeconds,
        });
    return makeCursorApi({
      apiKey: Option.getOrUndefined(envCfg.apiKey),
      beforeRequest: (method, path) => quota.acquireRateSlot(method, path).pipe(Effect.asVoid),
    });
  }),
);
