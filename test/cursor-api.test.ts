import { expect, test } from "bun:test";
import { Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import { makeCursorApi } from "../src/platform/cursor-api.ts";

test("the HTTP boundary pins the host, refuses redirects and authenticates only with the configured key", async () => {
  const calls: Array<{ url: string; init: RequestInit }> = [];
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async (url, init) => {
    calls.push({ url, init });
    return Response.json({ userId: 42 });
  } });
  expect(await Effect.runPromise(api.request("GET", "/v1/me"))).toEqual({ userId: 42 });
  expect(calls[0]?.url).toBe("https://api.cursor.com/v1/me");
  expect(calls[0]?.init.redirect).toBe("error");
  expect(new Headers(calls[0]?.init.headers).get("Authorization")).toBe("Bearer unit-test-key");
  expect(new Headers(calls[0]?.init.headers).has("traceparent")).toBe(false);
  expect(new Headers(calls[0]?.init.headers).has("b3")).toBe(false);
});

test("POST transport failures remain unknown, redact the key and never retry", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async () => {
    count++;
    throw new Error("connection lost unit-test-key");
  } });
  const result = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents", {})));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ code: "OUTCOME_UNKNOWN", uncertain: true, message: "connection lost [REDACTED]" });
  expect(count).toBe(1);
});

test("a bodyless cancel request does not advertise a JSON body", async () => {
  let observed: RequestInit | undefined;
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async (_url, init) => {
    observed = init;
    return Response.json({ id: "run-example" });
  } });
  expect(await Effect.runPromise(api.request("POST", "/v1/agents/bc-example/runs/run-example/cancel"))).toEqual({ id: "run-example" });
  expect(observed?.method).toBe("POST");
  expect(new Headers(observed?.headers).get("content-type")).toBeNull();
  expect(observed?.body).toBeUndefined();
});

test("GET transient failures retry with the Effect clock", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async () => ++count < 3 ? Response.json({ error: "unavailable" }, { status: 503 }) : Response.json({ userId: 42 }) });
  const value = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(api.request("GET", "/v1/me"));
    yield* TestClock.adjust("1 second");
    yield* TestClock.adjust("1 second");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer())));
  expect(value).toEqual({ userId: 42 });
  expect(count).toBe(3);
});

test("rate limits and rejected writes are not blindly retried", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async () => { count++; return Response.json({ error: "slow down" }, { status: 429 }); } });
  const result = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents", {})));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ code: "RATE_LIMITED", status: 429, uncertain: false });
  expect(count).toBe(1);
});

test("malformed successful writes and oversized responses cannot masquerade as success", async () => {
  const malformed = makeCursorApi({ apiKey: "unit-test-key", fetch: async () => new Response("not-json") });
  const first = await Effect.runPromise(Effect.result(malformed.request("POST", "/v1/agents", {})));
  expect(first._tag).toBe("Failure");
  if (first._tag !== "Failure") throw new Error("Expected failure");
  expect(first.failure).toMatchObject({ code: "PROVIDER_CONTRACT", uncertain: true });
  const oversized = makeCursorApi({ apiKey: "unit-test-key", maxBytes: 8, fetch: async () => Response.json({ value: "far too large" }) });
  const second = await Effect.runPromise(Effect.result(oversized.request("GET", "/v1/me")));
  expect(second._tag).toBe("Failure");
  if (second._tag !== "Failure") throw new Error("Expected failure");
  expect(second.failure.code).toBe("RESPONSE_TOO_LARGE");
});

test("HTTP request timeouts preserve unknown POST outcomes and request diagnostics", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "test-only-key", fetch: async () => { count++; return Response.json({ error: { code: "upstream_timeout", message: "late" } }, { status: 408, headers: { "x-request-id": "trace-1" } }); } });
  const result = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents", {})));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ uncertain: true, details: { providerCode: "upstream_timeout", requestId: "trace-1" } });
  expect(count).toBe(1);
});

test("client-side deadline aborts scoped HttpClient signal and marks paid POST as OUTCOME_UNKNOWN without retrying", async () => {
  let calls = 0;
  let signal: AbortSignal | undefined;
  const api = makeCursorApi({
    apiKey: "unit-test-key",
    timeoutMs: 500,
    fetch: (_url, init) => {
      calls += 1;
      signal = init.signal ?? undefined;
      return new Promise<Response>((_resolve, reject) => {
        init.signal?.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
      });
    },
  });
  const result = await Effect.runPromise(
    Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(Effect.result(api.request("POST", "/v1/agents", { prompt: { text: "paid" } })));
      yield* TestClock.adjust("1 second");
      return yield* Fiber.join(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
  expect(calls).toBe(1);
  expect(signal?.aborted).toBe(true);
  expect(result._tag).toBe("Failure");
  if (result._tag === "Failure") {
    expect(result.failure).toMatchObject({ code: "OUTCOME_UNKNOWN", uncertain: true });
  }
});

test("long rate-limit delays are exposed without hidden retry loops", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "test-only-key", fetch: async () => { count++; return Response.json({ message: "slow down" }, { status: 429, headers: { "retry-after": "60" } }); } });
  const result = await Effect.runPromise(Effect.result(api.request("GET", "/v1/repositories")));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ code: "RATE_LIMITED", details: { retryAfterSeconds: 60 } });
  expect(count).toBe(1);
});

test("GET and idempotent lifecycle POSTs retry transient 429 burst limits without Retry-After", async () => {
  let getCount = 0;
  let archiveCount = 0;
  const api = makeCursorApi({
    apiKey: "unit-test-key",
    fetch: async (url) => {
      if (url.endsWith("/archive")) {
        return ++archiveCount < 3
          ? Response.json({ error: { code: "rate_limit_exceeded", message: "burst" } }, { status: 429 })
          : Response.json({ id: "bc-example" });
      }
      return ++getCount < 4
        ? Response.json({ error: { code: "rate_limit_exceeded", message: "burst" } }, { status: 429 })
        : Response.json({ items: [] });
    },
  });
  const runsVal = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(api.request("GET", "/v1/agents/bc-example/runs"));
    for (let i = 0; i < 4; i++) yield* TestClock.adjust("5 seconds");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer())));
  expect(runsVal).toEqual({ items: [] });
  expect(getCount).toBe(4);

  const archVal = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(api.request("POST", "/v1/agents/bc-example/archive"));
    for (let i = 0; i < 3; i++) yield* TestClock.adjust("5 seconds");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer())));
  expect(archVal).toEqual({ id: "bc-example" });
  expect(archiveCount).toBe(3);
});

test("agent_busy writes are rejected without retry and expose the provider code", async () => {
  let count = 0;
  const api = makeCursorApi({ apiKey: "unit-test-key", fetch: async () => {
    count++;
    return Response.json({ error: { code: "agent_busy", message: "Agent is busy" } }, { status: 409 });
  } });
  const result = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents/bc-example/runs", { prompt: { text: "x" } })));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ code: "CONFLICT", status: 409, uncertain: false, providerCode: "agent_busy" });
  expect(count).toBe(1);
});

test("429 on GET and idempotent bodyless lifecycle POSTs backs off up to 30s while paid POSTs never retry", async () => {
  let getCalls = 0;
  const getApi = makeCursorApi({
    apiKey: "unit-test-key",
    fetch: async () => ++getCalls < 3
      ? Response.json({ message: "rate limit" }, { status: 429, headers: { "retry-after": "8" } })
      : Response.json({ userId: 7 }),
  });
  const getRes = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(getApi.request("GET", "/v1/me"));
    yield* TestClock.adjust("8 seconds");
    yield* TestClock.adjust("8 seconds");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer())));
  expect(getRes).toEqual({ userId: 7 });
  expect(getCalls).toBe(3);

  let archiveCalls = 0;
  const archiveApi = makeCursorApi({
    apiKey: "unit-test-key",
    fetch: async () => ++archiveCalls < 2
      ? Response.json({ message: "rate limit" }, { status: 429 })
      : Response.json({ id: "bc-example" }),
  });
  const archiveRes = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(archiveApi.request("POST", "/v1/agents/bc-example/archive"));
    yield* TestClock.adjust("2 seconds");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer())));
  expect(archiveRes).toEqual({ id: "bc-example" });
  expect(archiveCalls).toBe(2);

  let runPostCalls = 0;
  const runPostApi = makeCursorApi({
    apiKey: "unit-test-key",
    fetch: async () => {
      runPostCalls++;
      return Response.json({ message: "rate limit" }, { status: 429, headers: { "retry-after": "1" } });
    },
  });
  const runPostRes = await Effect.runPromise(Effect.result(runPostApi.request("POST", "/v1/agents/bc-example/runs", { prompt: { text: "hi" } })));
  expect(runPostRes._tag).toBe("Failure");
  expect(runPostCalls).toBe(1);
});

test("GET NETWORK_ERROR retries up to 2 times with retryBaseDelayMs: 0 while mutating methods never retry", async () => {
  let getCalls = 0;
  const getApi = makeCursorApi({
    apiKey: "unit-test-key",
    retryBaseDelayMs: 0,
    fetch: async () => {
      getCalls++;
      if (getCalls < 3) throw new TypeError("socket hang up ECONNRESET");
      return Response.json({ ok: true });
    },
  });
  const started = Date.now();
  const res = await Effect.runPromise(getApi.request("GET", "/v1/me"));
  expect(res).toEqual({ ok: true });
  expect(getCalls).toBe(3);
  expect(Date.now() - started).toBeLessThan(200);

  let alwaysFailCalls = 0;
  const alwaysFailApi = makeCursorApi({
    apiKey: "unit-test-key",
    retryBaseDelayMs: 0,
    fetch: async () => {
      alwaysFailCalls++;
      throw new TypeError("UND_ERR_SOCKET");
    },
  });
  const failRes = await Effect.runPromise(Effect.result(alwaysFailApi.request("GET", "/v1/me")));
  expect(failRes._tag).toBe("Failure");
  if (failRes._tag === "Failure") {
    expect(failRes.failure.code).toBe("NETWORK_ERROR");
  }
  expect(alwaysFailCalls).toBe(3); // initial + 2 retries

  let abortCalls = 0;
  const abortApi = makeCursorApi({
    apiKey: "unit-test-key",
    retryBaseDelayMs: 0,
    fetch: async () => {
      abortCalls++;
      throw new DOMException("The operation was aborted.", "AbortError");
    },
  });
  const abortRes = await Effect.runPromise(Effect.result(abortApi.request("GET", "/v1/me")));
  expect(abortRes._tag).toBe("Failure");
  expect(abortCalls).toBe(1);

  for (const method of ["POST", "PATCH", "PUT", "DELETE"] as const) {
    let mutCalls = 0;
    const mutApi = makeCursorApi({
      apiKey: "unit-test-key",
      retryBaseDelayMs: 0,
      fetch: async () => {
        mutCalls++;
        throw new TypeError("ECONNRESET");
      },
    });
    const mutRes = await Effect.runPromise(Effect.result(mutApi.request(method, "/v1/agents/bc-1", method === "DELETE" ? undefined : {})));
    expect(mutRes._tag).toBe("Failure");
    if (mutRes._tag === "Failure") {
      expect(mutRes.failure.code).toBe("OUTCOME_UNKNOWN");
      expect(mutRes.failure.uncertain).toBe(true);
    }
    expect(mutCalls).toBe(1);
  }
});

test("stalled response body after 200 headers aborts scoped signal on timeoutMs and never retries paid POST", async () => {
  let calls = 0;
  let aborted = false;
  const api = makeCursorApi({
    apiKey: "unit-test-key",
    timeoutMs: 30,
    fetch: async (_url, init) => {
      calls += 1;
      init.signal?.addEventListener("abort", () => {
        aborted = true;
      });
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("{\"id\":"));
        },
      });
      return new Response(body, {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  const result = await Effect.runPromise(Effect.result(api.request("POST", "/v1/agents", { prompt: { text: "run" } })));
  expect(result._tag).toBe("Failure");
  if (result._tag === "Failure") {
    expect(result.failure.code).toBe("OUTCOME_UNKNOWN");
    expect(result.failure.uncertain).toBe(true);
  }
  expect(calls).toBe(1);
  expect(aborted).toBe(true);
});
