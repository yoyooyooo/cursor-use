import { Context, Effect, Layer, Stream } from "effect";
import { Fault } from "./errors.ts";
import { httpFailure, networkFailure, openCursorResponse, readResponseText, type Method, type ClientOptions } from "./http-boundary.ts";
import { cursorEvents, type WireEvent } from "./cursor-events.ts";
export type { Method } from "./http-boundary.ts";

const IDEMPOTENT_LIFECYCLE_POST_RE = /^\/v1\/agents\/[^/]+\/(?:archive|unarchive|runs\/[^/]+\/cancel)$/;
const MAX_RATE_LIMIT_RETRY_AFTER_SECONDS = 15;

export class CursorApi extends Context.Service<CursorApi, {
  readonly request: (method: Method, path: string, body?: unknown) => Effect.Effect<unknown, Fault>;
  readonly events: (path: string, lastEventId?: string) => Stream.Stream<WireEvent, Fault>;
}>()("cursor-use/CursorApi") {}

export function makeCursorApi(options: ClientOptions): typeof CursorApi.Service {
  const maxBytes = options.maxBytes ?? 8 * 1024 * 1024;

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

  return { request: (method, path, body) => Effect.gen(function* () {
    for (let attempt = 0; ; attempt++) {
      const result = yield* Effect.result(once(method, path, body));
      if (result._tag === "Success") return result.success;
      const error = result.failure;
      const retryAfter = (error.details as { retryAfterSeconds?: number } | undefined)?.retryAfterSeconds;
      const canRateRetryMethod = method === "GET" || (method === "POST" && IDEMPOTENT_LIFECYCLE_POST_RE.test(path));
      const rateRetry = canRateRetryMethod
        && error.status === 429
        && error.uncertain === false
        && (retryAfter === undefined || retryAfter <= MAX_RATE_LIMIT_RETRY_AFTER_SECONDS)
        && attempt < 4;
      const transientGet5xx = method === "GET" && Boolean(error.status && error.status >= 500) && attempt < 2;
      if (!rateRetry && !transientGet5xx) return yield* Effect.fail(error);
      const delayMs = rateRetry
        ? (retryAfter !== undefined ? Math.max(250, retryAfter * 1000) : Math.min(8_000, 500 * 2 ** attempt))
        : 250 * 2 ** attempt;
      yield* Effect.sleep(delayMs);
    }
  }), events: (path, lastEventId) => cursorEvents(options, path, lastEventId) };
}

export const CursorApiLive = Layer.sync(CursorApi, () => makeCursorApi({ apiKey: process.env.CURSOR_API_KEY }));
