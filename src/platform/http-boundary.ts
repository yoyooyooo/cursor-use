import { Effect, Layer, type Scope, Stream } from "effect";
import {
  FetchHttpClient,
  HttpClient,
  HttpClientError,
  HttpClientRequest,
  type HttpClientResponse,
} from "effect/http";
import { liveClockMillisSync } from "../kernel/clock.ts";
import { Fault, redact, type SecretInput, toRedactedSecret, unwrapSecret } from "../kernel/errors.ts";

export type Method = "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
export type CustomFetch = (url: string, init: RequestInit) => Promise<Response>;
export type ClientOptions = {
  apiKey?: SecretInput;
  fetch?: CustomFetch | undefined;
  timeoutMs?: number | undefined;
  maxBytes?: number | undefined;
};

export function cursorRequestTimeoutFault(method: Method): Fault {
  return new Fault({
    code: method !== "GET" ? "OUTCOME_UNKNOWN" : "NETWORK_ERROR",
    message: "Cursor request timed out.",
    uncertain: method !== "GET",
  });
}

export function makeFetchHttpClientLayer(
  customFetch?: CustomFetch | undefined,
  extraInit?: globalThis.RequestInit | undefined,
): Layer.Layer<HttpClient.HttpClient> {
  const baseFetch = customFetch ?? ((url: string, init: RequestInit) => globalThis.fetch(url, init));
  const normalizedFetch: typeof globalThis.fetch = (async (
    input: string | URL | Request,
    init?: RequestInit,
  ) => {
    const url = typeof input === "string"
      ? input
      : input instanceof URL
        ? input.href
        : input.url;
    const effectiveInit: RequestInit = input instanceof Request
      ? {
          method: input.method,
          headers: input.headers,
          body: input.body,
          signal: input.signal,
          ...init,
        }
      : (init ?? {});
    return await baseFetch(url, effectiveInit);
  }) as typeof globalThis.fetch;

  return Layer.mergeAll(
    FetchHttpClient.layer,
    Layer.succeed(FetchHttpClient.Fetch, normalizedFetch),
    Layer.succeed(FetchHttpClient.RequestInit, {
      redirect: "error",
      credentials: "omit",
      ...extraInit,
    }),
    Layer.succeed(HttpClient.TracerPropagationEnabled, false),
  );
}

export function buildCursorApiRequest(
  options: ClientOptions,
  method: Method,
  path: string,
  body?: unknown,
  lastEventId?: string,
  accept = "application/json",
): Effect.Effect<HttpClientRequest.HttpClientRequest, Fault> {
  return Effect.suspend(() => {
    const redactedApiKey = toRedactedSecret(options.apiKey);
    const rawApiKey = unwrapSecret(redactedApiKey);
    if (!rawApiKey) {
      return Effect.fail(
        new Fault({ code: "AUTH_REQUIRED", message: "Set CURSOR_API_KEY in the caller environment.", uncertain: false }),
      );
    }
    let url: URL;
    try {
      url = new URL(path, "https://api.cursor.com");
    } catch {
      return Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "Only fixed Cursor v1 API paths are supported.", uncertain: false }),
      );
    }
    if (
      !path.startsWith("/v1/")
      || path.includes("\\")
      || url.origin !== "https://api.cursor.com"
      || !url.pathname.startsWith("/v1/")
      || url.hash
    ) {
      return Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "Only fixed Cursor v1 API paths are supported.", uncertain: false }),
      );
    }
    if (lastEventId !== undefined && (lastEventId.length > 512 || /[\r\n\0]/.test(lastEventId))) {
      return Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "Invalid SSE event ID.", uncertain: false }),
      );
    }

    let req = HttpClientRequest.make(method)(url.href).pipe(
      HttpClientRequest.bearerToken(rawApiKey),
      HttpClientRequest.setHeader("Accept", accept),
    );
    if (lastEventId) {
      req = HttpClientRequest.setHeader(req, "Last-Event-ID", lastEventId);
    }
    if (body !== undefined) {
      req = HttpClientRequest.bodyJsonUnsafe(req, body);
    }
    return Effect.succeed(req);
  });
}

export function executeScopedCursorRequest(
  options: ClientOptions,
  method: Method,
  path: string,
  body?: unknown,
  lastEventId?: string,
  accept = "application/json",
  httpLayer?: Layer.Layer<HttpClient.HttpClient> | undefined,
): Effect.Effect<HttpClientResponse.HttpClientResponse, Fault, Scope.Scope> {
  const timeoutMs = options.timeoutMs ?? 120_000;
  const layer = httpLayer ?? makeFetchHttpClientLayer(options.fetch);
  return Effect.gen(function* () {
    const request = yield* buildCursorApiRequest(options, method, path, body, lastEventId, accept);
    const client = (yield* HttpClient.HttpClient).pipe(HttpClient.withScope);
    return yield* client.execute(request).pipe(
      Effect.mapError((error) => transportFailure(error, method, options.apiKey)),
      Effect.timeoutOrElse({
        duration: timeoutMs,
        orElse: () => Effect.fail(cursorRequestTimeoutFault(method)),
      }),
    );
  }).pipe(Effect.provide(layer));
}

export function readBoundedResponseText(
  response: HttpClientResponse.HttpClientResponse,
  maxBytes: number,
  uncertain: boolean,
  method: Method = "GET",
  key?: SecretInput,
): Effect.Effect<string, Fault> {
  return Stream.runFoldEffect(
    response.stream.pipe(Stream.mapError((err) => transportFailure(err, method, key))),
    () => ({ chunks: [] as Array<Uint8Array>, size: 0 }),
    (state, chunk) => {
      const nextSize = state.size + chunk.byteLength;
      if (nextSize > maxBytes) {
        return Effect.fail(
          new Fault({
            code: "RESPONSE_TOO_LARGE",
            message: "Cursor response exceeded the configured limit.",
            uncertain,
          }),
        );
      }
      state.chunks.push(chunk);
      state.size = nextSize;
      return Effect.succeed(state);
    },
  ).pipe(Effect.map((state) => Buffer.concat(state.chunks, state.size).toString("utf8")));
}

export function httpResponseFailure(
  response: { readonly status: number; readonly headers: Readonly<Record<string, string | undefined>> },
  method: Method,
  path: string,
  text: string,
  key?: SecretInput,
  nowMs = liveClockMillisSync(),
): Fault {
  let message = `HTTP ${response.status}`;
  let providerCode: string | undefined;
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value === "object" && value !== null) {
      const fields = value as Record<string, unknown>;
      const nested = typeof fields.error === "object" && fields.error !== null
        ? (fields.error as Record<string, unknown>)
        : fields;
      if (typeof nested.message === "string") message = nested.message;
      else if (typeof fields.error === "string") message = fields.error;
      if (typeof nested.code === "string") providerCode = nested.code;
    }
  } catch {
    /* HTML and unstructured bodies are never copied into diagnostics. */
  }
  const retry = response.headers["retry-after"] ?? null;
  const seconds = retry === null || retry === undefined
    ? undefined
    : /^\d+$/.test(retry)
      ? Number(retry)
      : Math.ceil((Date.parse(retry) - nowMs) / 1000);
  const retryAfterSeconds = seconds !== undefined && Number.isFinite(seconds) ? Math.max(0, seconds) : undefined;
  const requestId = response.headers["x-request-id"] || undefined;
  return new Fault({
    code:
      response.status === 401 || response.status === 403
        ? "AUTH_REJECTED"
        : response.status === 404
          ? "NOT_FOUND"
          : response.status === 409
            ? "CONFLICT"
            : response.status === 410
              ? "STREAM_EXPIRED"
              : response.status === 429
                ? "RATE_LIMITED"
                : "PROVIDER_ERROR",
    message: redact(`${response.status} ${method} ${path}: ${message}`, key),
    status: response.status,
    uncertain: method !== "GET" && (response.status >= 500 || response.status === 408 || providerCode === "agent_id_conflict"),
    providerCode,
    retryAfterSeconds,
    providerRequestId: requestId,
    details: { providerCode, retryAfterSeconds, requestId },
  });
}

export function transportFailure(error: unknown, method: Method, key?: SecretInput): Fault {
  if (error instanceof Fault) return error;
  let rawMessage = "Cursor request failed.";
  if (HttpClientError.isHttpClientError(error)) {
    const cause = error.reason.cause;
    if (cause instanceof Fault) return cause;
    if (cause instanceof Error && cause.message.length > 0) {
      rawMessage = cause.message;
    } else if (error.message.length > 0) {
      rawMessage = error.message;
    }
  } else if (error instanceof Error && error.message.length > 0) {
    rawMessage = error.message;
  }
  return new Fault({
    code: method !== "GET" ? "OUTCOME_UNKNOWN" : "NETWORK_ERROR",
    message: redact(rawMessage, key),
    uncertain: method !== "GET",
  });
}

export const networkFailure = transportFailure;
