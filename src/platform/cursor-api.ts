import { Context, Effect, Layer, Stream } from "effect";
import { tryLoadQuotaConfigSync } from "./config.ts";
import { Fault } from "../kernel/errors.ts";
import { httpFailure, networkFailure, openCursorResponse, readResponseText, type Method, type ClientOptions } from "./http-boundary.ts";
import { cursorEvents, type WireEvent } from "./cursor-events.ts";
import { defaultStateDir, makeQuotaStore } from "./quota.ts";
import { recordLifecycleEventBestEffort } from "./trace.ts";
export type { Method } from "./http-boundary.ts";

export class CursorApi extends Context.Service<CursorApi, {
  readonly request: (method: Method, path: string, body?: unknown) => Effect.Effect<unknown, Fault>;
  readonly events: (path: string, lastEventId?: string) => Stream.Stream<WireEvent, Fault>;
}>()("cursor-use/CursorApi") {}

export const MAX_AUTO_RETRY_AFTER_SECONDS = 30;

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

export function makeCursorApi(options: CursorApiOptions): typeof CursorApi.Service {
  const maxBytes = options.maxBytes ?? 8 * 1024 * 1024;
  const retryBaseDelayMs = options.retryBaseDelayMs ?? 150;

  const once = (method: Method, path: string, body?: unknown) => Effect.tryPromise({
    try: async (signal) => {
      const response = await openCursorResponse(options, method, path, signal, body);
      const text = await readResponseText(response, maxBytes, method !== "GET");
      if (!response.ok) throw httpFailure(response, method, path, text, options.apiKey);
      if (response.status === 204) return {};
      try { return JSON.parse(text) as unknown; }
      catch { throw new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor returned invalid JSON.", uncertain: method !== "GET" }); }
    },
    catch: (error) => networkFailure(error, method, options.apiKey),
  });

  const isTransientGetNetworkError = (method: Method, error: Fault): boolean => {
    if (method !== "GET" || error.code !== "NETWORK_ERROR" || error.uncertain !== false) return false;
    // Never retry HTTP errors or caller-aborted requests
    if (error.status !== undefined) return false;
    if (/^(?:The operation was aborted|signal is aborted|This operation was aborted)/i.test(error.message)) return false;
    return true;
  };

  return { request: (method, path, body) => Effect.gen(function* () {
    let networkRetries = 0;
    for (let attempt = 0; ; attempt++) {
      if (options.beforeRequest) {
        yield* options.beforeRequest(method, path);
      }
      const result = yield* Effect.result(once(method, path, body));
      if (result._tag === "Success") return result.success;
      const error = result.failure;
      const retryAfter = (error.details as { retryAfterSeconds?: number } | undefined)?.retryAfterSeconds;
      const retrySafe = method === "GET" || isIdempotentLifecycleWrite(method, path, body);
      const server5xxRetry = method === "GET" && Boolean(error.status && error.status >= 500) && attempt < 2;
      const rateRetry = retrySafe
        && error.status === 429
        && error.uncertain === false
        && (retryAfter === undefined || retryAfter <= MAX_AUTO_RETRY_AFTER_SECONDS)
        && attempt < 4;
      const networkRetry = isTransientGetNetworkError(method, error) && networkRetries < 2;
      if (!server5xxRetry && !rateRetry && !networkRetry) return yield* Effect.fail(error);
      let delayMs: number;
      if (networkRetry) {
        delayMs = computeNetworkRetryDelayMs(networkRetries, retryBaseDelayMs);
        networkRetries++;
      } else if (rateRetry) {
        recordLifecycleEventBestEffort(undefined, {
          eventType: "api_retry_429",
          details: { method, path, attempt, retryAfterSeconds: retryAfter },
        });
        delayMs = retryAfter !== undefined ? Math.max(250, retryAfter * 1000) : Math.min(8_000, 500 * 2 ** attempt);
      } else {
        delayMs = 250 * 2 ** attempt;
      }
      if (delayMs > 0) yield* Effect.sleep(delayMs);
    }
  }), events: (path, lastEventId) => options.beforeRequest
    ? Stream.unwrap(options.beforeRequest("GET", path).pipe(Effect.map(() => cursorEvents(options, path, lastEventId))))
    : cursorEvents(options, path, lastEventId) };
}

export const CursorApiLive = Layer.sync(CursorApi, () => {
  const quota = makeQuotaStore(defaultStateDir(), tryLoadQuotaConfigSync());
  return makeCursorApi({
    apiKey: process.env.CURSOR_API_KEY,
    beforeRequest: (method, path) => quota.acquireRateSlot(method, path).pipe(Effect.asVoid),
  });
});
