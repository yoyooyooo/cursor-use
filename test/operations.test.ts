import { expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Fiber, Stream } from "effect";
import { TestClock } from "effect/testing";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi, type Method } from "../src/platform/cursor-api.ts";
import { Fault, FOLLOW_UP_BUSY_NEXT_STEP } from "../src/kernel/errors.ts";
import { makeQuotaStore, QuotaStore } from "../src/platform/quota.ts";
import {
  agentResult,
  archiveAgent,
  bindRun,
  cancelRun,
  deriveSubRequestId,
  followUp,
  getRun,
  launch,
  launchBody,
  listAgents,
  listEnvironments,
  previewLaunch,
  rebuildEnvironment,
  reconcile,
  showEnvironment,
  stats,
  steer,
  unarchiveAgent,
  waitRun,
} from "../src/modules/agents/operations.ts";
import { makeReceiptStore, ReceiptStore, type Receipt } from "../src/platform/receipts.ts";
import { runTask } from "../src/workflows/run-task.ts";

type Call = { method: Method; path: string; body?: unknown };

function fixture() {
  const directory = mkdtempSync(join(tmpdir(), "cursor-use-test-"));
  const store = makeReceiptStore(directory);
  const calls: Call[] = [];
  const agents = new Map<string, {
    id: string;
    latestRunId: string;
    status?: string;
    env: { type: string; name?: string };
    repos?: Array<{ url: string; startingRef?: string; prUrl?: string }>;
  }>();
  let account = 42;
  let dropLaunch = false;
  let dropFollowUp = false;
  let followUpBusy = false;
  let omitScratchRepos = false;
  let runGets = 0;
  let buildGets = 0;
  let runStatus: string | ((n: number) => string) = "FINISHED";
  let runResult: string | null = "test result";
  let returnedEnvironment: string | undefined;
  let envNextCursor: string | null = null;
  let returnedPrUrlOverride: string | undefined;
  const quotaExhaustedModels = new Set<string>();
  const api: typeof CursorApi.Service = {
    events: () => Stream.die("Unexpected SSE request"),
    request: (method, path, body) => Effect.suspend((): Effect.Effect<unknown, Fault> => {
      calls.push({ method, path, body });
      if (path === "/v1/me") return Effect.succeed({ userId: account });
      if (path === "/v1/models") {
        return Effect.succeed({
          items: [
            {
              id: "test-model",
              parameters: [{ id: "reasoning", values: [{ value: "low" }, { value: "high" }] }],
              variants: [{ params: [{ id: "reasoning", value: "low" }] }, { params: [{ id: "reasoning", value: "high" }] }],
            },
            {
              id: "grok-4.7",
              variants: [
                { params: [{ id: "context", value: "256k" }, { id: "reasoning_effort", value: "high" }, { id: "fast", value: "false" }] },
                { params: [{ id: "context", value: "500k" }, { id: "reasoning_effort", value: "high" }, { id: "fast", value: "true" }], isDefault: true, isMaxMode: true },
              ],
            },
            {
              id: "deepseek-v41-flash-1017",
              variants: [
                { params: [{ id: "reasoning_effort", value: "high" }] },
                { params: [{ id: "reasoning_effort", value: "max" }], isDefault: true },
              ],
            },
            {
              id: "context-only-model",
              variants: [
                { params: [{ id: "context", value: "1m" }], isDefault: true },
              ],
            },
            {
              id: "mixed-context-effort-model",
              variants: [
                { params: [{ id: "context", value: "10m" }], isDefault: true, isMaxMode: true },
                { params: [{ id: "context", value: "256k" }, { id: "reasoning_effort", value: "high" }] },
              ],
            },
          ],
        });
      }
      if (path.startsWith("/v1/environments")) {
        if (method === "POST" && path.endsWith("/builds")) {
          return Effect.succeed({ id: "bld-new-1", environmentId: "env-common-1" });
        }
        if (path.endsWith("/builds/active")) {
          return Effect.succeed({ type: "build", buildId: "bld-active-1" });
        }
        if (path.includes("/builds/")) {
          buildGets++;
          if (path.endsWith("bld-new-1") && buildGets === 1) {
            return Effect.fail(new Fault({ code: "NOT_FOUND", message: "briefly missing", status: 404, uncertain: false }));
          }
          return Effect.succeed({
            id: path.split("/").at(-1)!,
            environmentId: "env-common-1",
            status: path.endsWith("bld-new-1") && buildGets < 3 ? "IN_PROGRESS" : "SUCCEEDED",
            snapshotState: "ACTIVE",
          });
        }
        if (path === "/v1/environments/env-common-1") {
          return Effect.succeed({
            id: "env-common-1",
            name: "test-env",
            owner: "personal",
            repos: [{ url: "https://github.com/example/attached" }],
            environmentJson: JSON.stringify({ install: "./install.sh", start: "./start.sh" }),
          });
        }
        return Effect.succeed({
          items: [
            { id: "env-unnamed", owner: "personal", repos: [{ url: "https://github.com/example/unnamed" }] },
            { id: "env-common-1", name: "test-env", owner: "personal", repos: [{ url: "https://github.com/example/attached" }] },
          ],
          nextCursor: envNextCursor,
        });
      }
      if (method === "POST" && path === "/v1/agents") {
        const payload = body as { agentId: string; model?: { id: string }; env?: { name: string }; repos?: Array<{ url: string; startingRef?: string; prUrl?: string }> };
        if (payload.model?.id && quotaExhaustedModels.has(payload.model.id)) {
          return Effect.fail(new Fault({
            code: "PROVIDER_ERROR",
            message: "400 POST /v1/agents: On-demand usage is required.",
            status: 400,
            uncertain: false,
            providerCode: "usage_limit_exceeded",
          }));
        }
        const envName = returnedEnvironment ?? payload.env?.name;
        const rawRepos = payload.repos ?? (payload.env?.name ? [{ url: "https://github.com/example/attached" }] : omitScratchRepos ? undefined : []);
        const prOverride = returnedPrUrlOverride;
        const repos = rawRepos && prOverride !== undefined
          ? rawRepos.map((r, idx) => idx === 0 ? { ...r, prUrl: prOverride } : r)
          : rawRepos;
        const agent = {
          id: payload.agentId,
          latestRunId: "run-initial",
          status: "ACTIVE",
          env: { type: "cloud", ...(envName ? { name: envName } : {}) },
          ...(repos !== undefined ? { repos } : {}),
        };
        agents.set(agent.id, agent);
        return dropLaunch
          ? Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: "response lost", uncertain: true }))
          : Effect.succeed({ agent, run: { id: "run-initial", agentId: agent.id, status: "CREATING" } });
      }
      const agentId = path.split("/")[3]!;
      if (method === "POST" && path.endsWith("/archive")) {
        const existing = agents.get(agentId);
        if (existing) existing.status = "ARCHIVED";
        return Effect.succeed({ id: agentId });
      }
      if (method === "POST" && path.endsWith("/unarchive")) {
        const existing = agents.get(agentId);
        if (existing) existing.status = "IDLE";
        return Effect.succeed({ id: agentId });
      }
      if (method === "POST" && path.endsWith("/cancel")) return Effect.succeed({ id: path.split("/")[5] });
      if (path.includes("/usage")) {
        return Effect.succeed({
          totalUsage: { inputTokens: 1000, outputTokens: 500, cacheReadTokens: 4000, cacheWriteTokens: 0, totalTokens: 5500 },
          cost: { rawCostCents: 12.5, chargedCents: 0 },
          runs: [],
        });
      }
      if (path.includes("/artifacts/download")) {
        return Effect.succeed({ url: "https://cloud-agent-artifacts.s3.us-east-1.amazonaws.com/proof.txt" });
      }
      if (path.endsWith("/artifacts")) return Effect.succeed({ items: [{ path: "artifacts/sub/proof.txt", sizeBytes: 5 }] });
      if (method === "POST" && path.endsWith("/runs")) {
        const payload = body as { delivery?: string };
        if (payload?.delivery === "steer") {
          return Effect.succeed({ delivery: "steered", runId: "run-initial" });
        }
        if (followUpBusy) return Effect.fail(new Fault({ code: "CONFLICT", message: "Agent is busy", status: 409, uncertain: false, providerCode: "agent_busy" }));
        return dropFollowUp
          ? Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: "response lost", uncertain: true }))
          : Effect.succeed({ run: { id: "run-followup", agentId, status: "CREATING" } });
      }
      if (path.includes("/runs/")) {
        runGets++;
        const status = typeof runStatus === "function" ? runStatus(runGets) : runStatus;
        const agent = agents.get(agentId);
        const branches = (agent?.repos ?? [])
          .filter((r) => Boolean(r.prUrl))
          .map((r) => ({ repoUrl: r.url.replace(/^https:\/\//, ""), branch: "cursor/pr-branch", prUrl: r.prUrl }));
        return Effect.succeed({ id: path.split("/")[5], agentId, status, result: runResult, git: { branches } });
      }
      if (path.startsWith("/v1/agents?")) return Effect.succeed({ items: [...agents.values()].map(({ id, status }) => ({ id, status })), nextCursor: undefined });
      const agent = agents.get(agentId);
      return agent ? Effect.succeed(agent) : Effect.fail(new Fault({ code: "NOT_FOUND", message: "missing", status: 404, uncertain: false }));
    }),
  };
  const downloader: typeof ArtifactDownloader.Service = {
    download: (_url, output) => Effect.sync(() => {
      Bun.write(output, "proof");
      return { output, bytes: 5, sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" };
    }),
  };
  const run = <A, E>(effect: Effect.Effect<A, E, CursorApi | ReceiptStore | ArtifactDownloader>) =>
    Effect.runPromise(
      effect.pipe(
        Effect.provideService(CursorApi, api),
        Effect.provideService(ReceiptStore, store),
        Effect.provideService(ArtifactDownloader, downloader),
      ),
    );
  return {
    directory, store, calls, agents, api, downloader, run,
    setAccount: (value: number) => { account = value; },
    dropLaunch: () => { dropLaunch = true; },
    dropFollowUp: () => { dropFollowUp = true; },
    rejectFollowUpBusy: () => { followUpBusy = true; },
    setOmitScratchRepos: (value: boolean) => { omitScratchRepos = value; },
    setStatus: (value: string | ((n: number) => string)) => { runStatus = value; },
    setResult: (value: string | null) => { runResult = value; },
    setReturnedEnvironment: (value: string) => { returnedEnvironment = value; },
    setEnvNextCursor: (cursor: string | null) => { envNextCursor = cursor; },
    setReturnedPrUrlOverride: (prUrl: string | undefined) => { returnedPrUrlOverride = prUrl; },
    exhaustModelQuota: (modelId: string) => { quotaExhaustedModels.add(modelId); },
  };
}

const input = { env: "test-env", prompt: "Read only. Return a marker.", requestId: "test-request" };

test("a completed receipt survives restart and prevents duplicate launches", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  expect(first.receipt).toMatchObject({ requestId: "test-request", state: "submitted", runId: "run-initial" });
  const restarted = makeReceiptStore(f.directory);
  const second = await Effect.runPromise(launch(input).pipe(Effect.provideService(CursorApi, f.api), Effect.provideService(ReceiptStore, restarted)));
  expect(second).toMatchObject({ replayed: true, receipt: { agentId: first.receipt.agentId } });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(1);
  expect(f.calls.find((call) => call.method === "POST")?.body).toMatchObject({ agentId: first.receipt.agentId, env: { type: "cloud", name: "test-env" }, autoCreatePR: false, workOnCurrentBranch: false });
  const database = readFileSync(join(f.directory, "state.sqlite"));
  expect(database.includes(Buffer.from(input.prompt))).toBe(false);
});

test("--scratch launch succeeds even when provider omits agent.repos field", async () => {
  const f = fixture();
  f.setOmitScratchRepos(true);
  const created = await f.run(launch({ scratch: true, prompt: "Run isolated scratch check", requestId: "scratch-omit-repos" }));
  expect(created.receipt).toMatchObject({ state: "submitted", scratch: true });
});

test("WAITING_FOR_BACKGROUND_WORK is treated as active in waitRun and followUp", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  f.setStatus("WAITING_FOR_BACKGROUND_WORK");
  const busy = await f.run(Effect.result(followUp({ agentId: first.receipt.agentId, prompt: "Too early", requestId: "bg-busy" })));
  expect(busy._tag).toBe("Failure");
  if (busy._tag === "Failure") {
    expect(busy.failure).toMatchObject({ code: "CONFLICT", providerCode: "agent_busy", details: { activeRunStatus: "WAITING_FOR_BACKGROUND_WORK" } });
  }

  f.setStatus((n) => (n < 3 ? "WAITING_FOR_BACKGROUND_WORK" : "FINISHED"));
  const waited = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(waitRun(first.receipt.agentId, "run-initial", 10, 1));
    yield* TestClock.adjust("1 second");
    yield* TestClock.adjust("1 second");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provideService(CursorApi, f.api), Effect.provide(TestClock.layer())));
  expect(waited.run.status).toBe("FINISHED");
});

test("modelRoles resolves @role chains, :level variant matching, and fallback arrays", async () => {
  const f = fixture();
  const modelRoles = {
    worker: ["unavailable-future-model:high", "grok-4.7:high"],
    flash: ["deepseek-v41-flash-1017:max"],
    default: "@worker",
    smol: "@flash",
  };
  const workerLaunch = await f.run(launch({
    scratch: true,
    prompt: "Check role fallback",
    requestId: "role-worker",
    modelRoles,
    defaultThinkingLevel: "high",
  }));
  expect(workerLaunch.receipt.resolvedModel).toBe("grok-4.7");
  const postBody = f.calls.find((c) => c.method === "POST" && c.path === "/v1/agents")?.body as { model: { id: string; params: Array<{ id: string; value: string }> } };
  expect(postBody.model).toEqual({
    id: "grok-4.7",
    params: [{ id: "context", value: "500k" }, { id: "reasoning_effort", value: "high" }, { id: "fast", value: "true" }],
  });

  await f.run(launch({
    scratch: true,
    prompt: "Check smol pointer",
    requestId: "role-smol",
    model: "@smol",
    modelRoles,
  }));
  const smolPost = f.calls.filter((c) => c.method === "POST" && c.path === "/v1/agents")[1]?.body as { model: { id: string; params: Array<{ id: string; value: string }> } };
  expect(smolPost.model).toEqual({
    id: "deepseek-v41-flash-1017",
    params: [{ id: "reasoning_effort", value: "max" }],
  });
});

test("--pr and --push-to-ref build PR payloads while guarding mainline branches", async () => {
  expect(launchBody({
    prompt: "Fix PR lint",
    pr: "https://github.com/example/repo/pull/99",
    pushToRef: true,
  })).toMatchObject({
    workOnCurrentBranch: true,
    repos: [{ url: "https://github.com/example/repo", prUrl: "https://github.com/example/repo/pull/99" }],
  });
  expect(() => launchBody({ prompt: "bad", repo: "https://github.com/example/repo", ref: "main", pushToRef: true })).toThrow("protected mainline");
  expect(() => launchBody({ prompt: "bad", repo: "https://github.com/example/repo", ref: "refs/heads/master", pushToRef: true })).toThrow("protected mainline");
  expect(() => launchBody({ prompt: "bad", repo: "https://github.com/example/repo", ref: "refs/Heads/main", pushToRef: true })).toThrow("protected mainline");
  expect(() => launchBody({
    prompt: "bad multi",
    repos: [
      { url: "https://github.com/example/repo-a", startingRef: "feat/safe" },
      { url: "https://github.com/example/repo-b", startingRef: "main" },
    ],
    pushToRef: true,
  })).toThrow("protected mainline");
  expect(() => launchBody({
    prompt: "bad multi missing ref",
    repos: [
      { url: "https://github.com/example/repo-a", startingRef: "feat/safe" },
      { url: "https://github.com/example/repo-b" },
    ],
    pushToRef: true,
  })).toThrow("explicit non-protected branch");
  expect(() => launchBody({ prompt: "bad", scratch: true, pushToRef: true })).toThrow("--push-to-ref");
  expect(launchBody({ prompt: "good", repo: "https://github.com/example/repo", ref: "feat/safe", pushToRef: true })).toMatchObject({ workOnCurrentBranch: true });
});

test("modelRoles enforces explicit :level against effortless variants and falls back on usage_limit_exceeded", async () => {
  const f = fixture();
  const badLevel = await f.run(Effect.result(launch({
    scratch: true,
    prompt: "Reject :high on context-only model",
    requestId: "reject-context-only-level",
    model: "context-only-model:high",
  })));
  expect(badLevel._tag).toBe("Failure");
  if (badLevel._tag === "Failure") {
    expect(badLevel.failure.code).toBe("INVALID_INPUT");
  }

  await f.run(launch({
    scratch: true,
    prompt: "Prefer effort variant over giant context-only variant",
    requestId: "prefer-effort-over-context",
    model: "mixed-context-effort-model:high",
  }));
  const mixedPost = f.calls.find((c) => c.method === "POST" && c.path === "/v1/agents")?.body as { model: { id: string; params: Array<{ id: string; value: string }> } };
  expect(mixedPost.model).toEqual({
    id: "mixed-context-effort-model",
    params: [{ id: "context", value: "256k" }, { id: "reasoning_effort", value: "high" }],
  });

  f.exhaustModelQuota("deepseek-v41-flash-1017");
  const fallback = await f.run(launch({
    scratch: true,
    prompt: "Quota fallback across modelRoles",
    requestId: "quota-fallback-1",
    model: "@flash",
    modelRoles: { flash: ["deepseek-v41-flash-1017:max", "grok-4.7:high"] },
  }));
  expect(fallback.receipt).toMatchObject({
    requestId: "quota-fallback-1",
    state: "submitted",
    resolvedModel: "grok-4.7",
  });
  expect("agent" in fallback && fallback.agent?.id).toBe(fallback.receipt.agentId);
});

test("PR target mismatch and truncated environment catalogs fail closed", async () => {
  const f = fixture();
  f.setReturnedPrUrlOverride("https://github.com/example/repo/pull/777");
  const wrongPr = await f.run(Effect.result(launch({
    pr: "https://github.com/example/repo/pull/99",
    prompt: "Check PR target verification",
    requestId: "wrong-pr-1",
  })));
  expect(wrongPr._tag).toBe("Failure");
  if (wrongPr._tag === "Failure") {
    expect(wrongPr.failure.code).toBe("OUTCOME_UNKNOWN");
  }

  f.setEnvNextCursor("cursor-loop-1");
  const truncatedEnv = await f.run(Effect.result(rebuildEnvironment({ name: "test-env" })));
  expect(truncatedEnv._tag).toBe("Failure");
});

test("one-shot runTask launches, waits, pulls artifacts, records cost stats, and archives", async () => {
  const f = fixture();
  const outDir = join(f.directory, "pulled");
  const outcome = await f.run(runTask({
    launch: {
      env: "test-env",
      prompt: "Generate artifact and finish",
      requestId: "oneshot-1",
      model: "grok-4.7:high",
    },
    pullArtifactsDir: outDir,
    archiveOnFinish: true,
  }));
  expect(outcome.archived).toBe(true);
  expect(outcome.taskAccepted).toBe(true);
  expect(outcome.downloadedArtifacts).toHaveLength(1);
  expect(existsSync(join(outDir, "sub", "proof.txt"))).toBe(true);

  const receipt = await Effect.runPromise(f.store.get("oneshot-1"));
  expect(receipt).toMatchObject({
    state: "submitted",
    resolvedModel: "grok-4.7",
    terminalStatus: "FINISHED",
    archived: true,
    usage: { totalTokens: 5500, rawCostCents: 12.5, chargedCents: 0 },
  });

  const report = await f.run(stats({ days: 7, remote: true }));
  expect(report.local).toMatchObject({ receiptCount: 1, totalTokens: 5500, rawCostCents: 12.5, chargedCents: 0, overageDetected: false });
  expect(report.remote).toMatchObject({ sampledAgents: 1, totalTokens: 5500 });
});

test("one-shot runTask refuses empty result and skips archive so forensics remain", async () => {
  const f = fixture();
  f.setResult("   ");
  const failed = await f.run(Effect.result(runTask({
    launch: { scratch: true, prompt: "Silent fail", requestId: "oneshot-empty" },
    archiveOnFinish: true,
  })));
  expect(failed._tag).toBe("Failure");
  if (failed._tag === "Failure") expect(failed.failure.code).toBe("EMPTY_RESULT");
  expect(f.calls.some((c) => c.path.endsWith("/archive"))).toBe(false);
});

test("steer and archive/unarchive are idempotent and recorded in receipts", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  const steered = await f.run(steer({ agentId: first.receipt.agentId, prompt: "Focus on edge case", requestId: "steer-1" }));
  expect(steered).toMatchObject({ delivery: "steered", runId: "run-initial" });
  const replayed = await f.run(steer({ agentId: first.receipt.agentId, prompt: "Focus on edge case", requestId: "steer-1" }));
  expect(replayed).toMatchObject({ replayed: true });
  expect(await f.run(archiveAgent(first.receipt.agentId))).toEqual({ id: first.receipt.agentId, archived: true });
  expect(await f.run(unarchiveAgent(first.receipt.agentId))).toEqual({ id: first.receipt.agentId, archived: false });
});

test("authoritative envs list, show, and rebuild handle unnamed entries and initial 404 build lag", async () => {
  const f = fixture();
  const listed = await f.run(listEnvironments(20));
  expect(listed).toMatchObject({ catalogAvailable: true, complete: true });
  expect(listed.items).toHaveLength(2);
  const shown = await f.run(showEnvironment({ name: "test-env" }));
  expect(shown).toMatchObject({
    id: "env-common-1",
    name: "test-env",
    catalogAvailable: true,
    parsedConfiguration: { install: "./install.sh", start: "./start.sh" },
    activeBuild: { type: "build", buildId: "bld-active-1" },
    activeBuildDetail: { status: "SUCCEEDED" },
  });
  const rebuilt = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(rebuildEnvironment({ name: "test-env", wait: true, timeoutSeconds: 30, intervalSeconds: 1 }));
    yield* TestClock.adjust("1 second");
    yield* TestClock.adjust("1 second");
    yield* TestClock.adjust("1 second");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provideService(CursorApi, f.api), Effect.provide(TestClock.layer())));
  expect(rebuilt).toMatchObject({ environmentId: "env-common-1", buildId: "bld-new-1", status: "SUCCEEDED", waited: true });
});

test("a lost launch response is reconciled by identity without another POST", async () => {
  const f = fixture();
  f.dropLaunch();
  const first = await f.run(Effect.result(launch(input)));
  expect(first._tag).toBe("Failure");
  if (first._tag !== "Failure") throw new Error("Expected failure");
  expect(first.failure.code).toBe("OUTCOME_UNKNOWN");
  expect(await Effect.runPromise(f.store.get(input.requestId))).toMatchObject({ state: "unknown" });
  const recovered = await f.run(reconcile(input.requestId));
  expect(recovered).toMatchObject({ recovered: true, runAttribution: "latest_observed_not_proven_initial", receipt: { state: "submitted", runId: "run-initial" } });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(1);
});

test("an unconfirmed target preserves returned IDs and does not claim successful dispatch", async () => {
  const f = fixture();
  f.setReturnedEnvironment("unexpected-target");
  const result = await f.run(Effect.result(launch(input)));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure).toMatchObject({ code: "OUTCOME_UNKNOWN", details: { providerDetails: { agent: { env: { name: "unexpected-target" } }, run: { id: "run-initial" } } } });
  const recovered = await f.run(Effect.result(reconcile(input.requestId)));
  expect(recovered._tag).toBe("Failure");
  if (recovered._tag !== "Failure") throw new Error("Expected failure");
  expect(recovered.failure.code).toBe("OUTCOME_UNKNOWN");
  expect(await Effect.runPromise(f.store.get(input.requestId))).toMatchObject({ state: "unknown" });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(1);
});

test("request IDs cannot be reused with another task or account", async () => {
  const f = fixture();
  await f.run(launch(input));
  const changed = await f.run(Effect.result(launch({ ...input, prompt: "Different task" })));
  expect(changed._tag).toBe("Failure");
  if (changed._tag !== "Failure") throw new Error("Expected failure");
  expect(changed.failure.code).toBe("REQUEST_CONFLICT");
  f.setAccount(99);
  const account = await f.run(Effect.result(launch(input)));
  expect(account._tag).toBe("Failure");
  if (account._tag !== "Failure") throw new Error("Expected failure");
  expect(account.failure.code).toBe("REQUEST_CONFLICT");
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(1);
});

test("a follow-up uses the same agent and its own durable run receipt", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  const next = await f.run(followUp({ agentId: first.receipt.agentId, prompt: "Continue read-only", requestId: "followup-1" }));
  expect(next.receipt).toMatchObject({ agentId: first.receipt.agentId, runId: "run-followup", baselineRunId: "run-initial", operation: "follow-up" });
  const repeated = await f.run(followUp({ agentId: first.receipt.agentId, prompt: "Continue read-only", requestId: "followup-1" }));
  expect(repeated).toMatchObject({ replayed: true });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(2);
});

test("an uncertain follow-up is not automatically resent", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  f.dropFollowUp();
  const follow = { agentId: first.receipt.agentId, prompt: "Continue", requestId: "followup-1" };
  for (let attempt = 0; attempt < 2; attempt++) {
    const result = await f.run(Effect.result(followUp(follow)));
    expect(result._tag).toBe("Failure");
    if (result._tag !== "Failure") throw new Error("Expected failure");
    expect(result.failure.code).toBe("OUTCOME_UNKNOWN");
  }
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(2);
});

test("only one database handle can claim a prepared request", async () => {
  const f = fixture();
  const receipt: Receipt = { requestId: "claim", operation: "launch", account: "42", fingerprint: "digest", agentId: "bc-example", state: "prepared", createdAt: "2026-09-19T00:00:00Z", updatedAt: "2026-09-19T00:00:00Z" };
  await Effect.runPromise(f.store.prepare(receipt));
  const other = makeReceiptStore(f.directory);
  expect(await Effect.runPromise(Effect.all([f.store.claim("claim"), other.claim("claim")], { concurrency: "unbounded" }))).toEqual([true, false]);
  expect(await Effect.runPromise(other.get("claim"))).toMatchObject({ state: "dispatching" });
});

test("wait reports execution completion without claiming task acceptance", async () => {
  const f = fixture();
  expect(await f.run(waitRun("bc-example", "run-initial"))).toMatchObject({ run: { status: "FINISHED", result: "test result", git: { branches: [] } }, taskAccepted: false, emptyResult: false, result: "test result" });
  f.setStatus("ERROR");
  const failed = await f.run(Effect.result(waitRun("bc-example", "run-initial")));
  expect(failed._tag).toBe("Failure");
  if (failed._tag !== "Failure") throw new Error("Expected failure");
  expect(failed.failure).toMatchObject({ code: "RUN_UNSUCCESSFUL" });
});

test("a wait deadline interrupts a stalled GET, never the cloud run", async () => {
  const calls: Call[] = [];
  const api: typeof CursorApi.Service = { events: () => Stream.die("Unexpected SSE request"), request: (method, path) => { calls.push({ method, path }); return Effect.never; } };
  const result = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(Effect.result(waitRun("bc-example", "run-initial", 1, 1)));
    yield* TestClock.adjust("2 seconds");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provideService(CursorApi, api), Effect.provide(TestClock.layer())));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure.code).toBe("WAIT_TIMEOUT");
  expect(calls).toEqual([{ method: "GET", path: "/v1/agents/bc-example/runs/run-initial" }]);
});

test("invalid targets are rejected before a remote request", async () => {
  expect(() => launchBody({ ...input, repo: "https://github.com/example/repo" })).toThrow("Choose exactly one");
  expect(() => launchBody({ ...input, ref: "main" })).toThrow("--ref requires --repo");
  const f = fixture();
  const result = await f.run(Effect.result(getRun("bc-example/../../other", "run-initial")));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure.code).toBe("INVALID_INPUT");
  expect(f.calls).toHaveLength(0);
});

test("dry-run validates targets, hides the prompt and does not create a receipt", () => {
  const preview = previewLaunch({ ...input, model: "test-model", modelParams: [{ id: "reasoning", value: "high" }] });
  expect(preview).toMatchObject({ dryRun: true, remoteValidated: false, receiptCreated: false, request: { model: { id: "test-model", params: [{ id: "reasoning", value: "high" }] }, autoCreatePR: false } });
  expect(JSON.stringify(preview)).not.toContain(input.prompt);
  expect(preview.git).toMatchObject({ source: "named-environment-snapshot", repos: [], reposProvenance: "unavailable", promptDoesNotReplaceSnapshotRepos: true, envExclusiveOfRepoAndRef: true, requestIncludesRepos: false, authoritativeAfterLaunch: "agent.repos" });
  expect(preview.request).not.toHaveProperty("repos");
  expect(preview.promptSha256).toHaveLength(64);
  expect(() => previewLaunch({ prompt: "p", env: "", scratch: true })).toThrow();
  expect(() => previewLaunch({ prompt: "p", env: "" })).toThrow();
  expect(() => previewLaunch({ prompt: "p", scratch: true, model: "" })).toThrow();
  expect(() => previewLaunch({ prompt: "p", scratch: true, requestId: "" })).toThrow();
});

test("multiple repositories preserve explicit refs and reject duplicate or unsafe targets", () => {
  const repos = [{ url: "https://github.com/example/one", startingRef: "release" }, { url: "https://github.com/example/two" }];
  expect(launchBody({ prompt: "p", repos })).toMatchObject({ repos });
  expect(() => launchBody({ prompt: "p", repos, env: "test-env" })).toThrow();
  expect(() => launchBody({ prompt: "p", repos: [] })).toThrow();
  expect(() => launchBody({ prompt: "p", repos: [repos[0]!, { url: "https://github.com/EXAMPLE/one.git/" }] })).toThrow();
  expect(() => launchBody({ prompt: "p", repo: "https://github.com:444/example/one" })).toThrow();
});

test("model parameters are checked against discovery before a paid POST", async () => {
  const f = fixture();
  const invalid = await f.run(Effect.result(launch({ ...input, model: "test-model", modelParams: [{ id: "reasoning", value: "unsupported" }] })));
  expect(invalid._tag).toBe("Failure");
  expect(f.calls.filter(c => c.method === "POST")).toHaveLength(0);
  await f.run(launch({ ...input, model: "test-model", modelParams: [{ id: "reasoning", value: "high" }] }));
  expect(f.calls.find(c => c.method === "POST")?.body).toMatchObject({ model: { id: "test-model", params: [{ id: "reasoning", value: "high" }] } });
  const before = f.calls.filter(c => c.path === "/v1/models").length;
  const replay = await f.run(launch({ ...input, model: "test-model", modelParams: [{ id: "reasoning", value: "high" }] }));
  expect(replay).toMatchObject({ replayed: true });
  expect(f.calls.filter(c => c.path === "/v1/models")).toHaveLength(before);
  expect(f.calls.filter(c => c.method === "POST")).toHaveLength(1);
});

test("confirmed receipts cannot be downgraded by late timeout or stale observation", async () => {
  const f = fixture();
  const created = await f.run(launch(input));
  expect(created.receipt.runAttribution).toBe("confirmed");
  await Effect.runPromise(f.store.update(input.requestId, { state: "unknown", error: "late timeout" }));
  await Effect.runPromise(f.store.update(input.requestId, { state: "submitted", runId: "run-other", runAttribution: "latest-observed" }));
  await Effect.runPromise(f.store.update(input.requestId, { state: "submitted", runId: "run-initial", runAttribution: "latest-observed" }));
  expect(await Effect.runPromise(f.store.get(input.requestId))).toEqual(created.receipt);
});

test("latest-observed attribution stays visible on later receipt replay", async () => {
  const f = fixture(); f.dropLaunch();
  await f.run(Effect.result(launch(input)));
  await f.run(reconcile(input.requestId));
  const replay = await f.run(launch(input));
  expect(replay).toMatchObject({ replayed: true, receipt: { runAttribution: "latest-observed" } });
  const explicit = await f.run(bindRun(input.requestId, "run-oldest", true));
  expect(explicit.receipt).toMatchObject({ runId: "run-oldest", runAttribution: "operator-selected" });
  await Effect.runPromise(f.store.update(input.requestId, { state: "submitted", runId: "run-provider-confirmed", runAttribution: "confirmed" }));
  expect(await Effect.runPromise(f.store.get(input.requestId))).toMatchObject({ runId: "run-provider-confirmed", runAttribution: "confirmed" });
});

test("unknown follow-up can be manually bound only with explicit confirmation and a non-baseline run", async () => {
  const f = fixture(); const first = await f.run(launch(input)); f.dropFollowUp();
  const follow = { agentId: first.receipt.agentId, prompt: "Continue", requestId: "unknown-follow" };
  await f.run(Effect.result(followUp(follow)));
  expect((await f.run(Effect.result(bindRun(follow.requestId, "run-new", false))))._tag).toBe("Failure");
  expect((await f.run(Effect.result(bindRun(follow.requestId, "run-initial", true))))._tag).toBe("Failure");
  const bound = await f.run(bindRun(follow.requestId, "run-new", true));
  expect(bound).toMatchObject({ attributionVerifiedByProvider: false, receipt: { state: "submitted", runAttribution: "operator-selected" } });
  expect(await f.run(followUp(follow))).toMatchObject({ replayed: true });
  expect(f.calls.filter(c => c.method === "POST")).toHaveLength(2);
});

test("cancel confirms the pair but does not claim the remote terminal state", async () => {
  const f = fixture();
  expect(await f.run(cancelRun("bc-example", "run-example"))).toMatchObject({ agentId: "bc-example", runId: "run-example", cancellationRequested: true });
  expect(f.calls).toEqual([{ method: "POST", path: "/v1/agents/bc-example/runs/run-example/cancel", body: undefined }]);
});

test("result summary labels latest selection, agent-scoped artifacts and independent acceptance", async () => {
  const f = fixture(); const created = await f.run(launch(input));
  expect(await f.run(agentResult(created.receipt.agentId))).toMatchObject({ runSelection: "latest-observed", executionSucceeded: true, taskAccepted: false, emptyResult: false, result: "test result", artifactsScope: "agent", gitScope: "agent-snapshot" });
  expect(await f.run(agentResult(created.receipt.agentId, "run-explicit"))).toMatchObject({ runSelection: "explicit", run: { id: "run-explicit" } });
});

test("bounded paging deduplicates identities, forwards filters and exposes truncation", async () => {
  const seen: string[] = [];
  const api: typeof CursorApi.Service = { events: () => Stream.die("unexpected"), request: (_method, path) => {
    seen.push(path);
    const cursor = new URL(`https://example.test${path}`).searchParams.get("cursor");
    return Effect.succeed(cursor ? { items: [{ id: "bc-1" }, { id: "bc-2" }] } : { items: [{ id: "bc-1" }], nextCursor: "page-two" });
  } };
  const run = (options: Parameters<typeof listAgents>[2], cursor?: string) => Effect.runPromise(listAgents(20, cursor, options).pipe(Effect.provideService(CursorApi, api)));
  expect(await run({ all: true, includeArchived: false, prUrl: "https://github.com/example/repo/pull/1" })).toMatchObject({ items: [{ id: "bc-1" }, { id: "bc-2" }], pages: 2, complete: true, snapshot: false });
  expect(seen[0]).toContain("includeArchived=false");
  expect(seen[1]).toContain("cursor=page-two");
  expect(await run({ all: true, maxPages: 1 })).toMatchObject({ complete: false, truncated: true, nextCursor: "page-two" });
  expect(await run({ all: true }, "page-two")).toMatchObject({ complete: false, hasMore: false });
});

test("paging cycles fail explicitly instead of looping or reporting an empty list", async () => {
  let calls = 0;
  const api: typeof CursorApi.Service = { events: () => Stream.die("unexpected"), request: () => { calls++; return Effect.succeed({ items: [{ id: "bc-1" }], nextCursor: "same" }); } };
  const result = await Effect.runPromise(Effect.result(listAgents(20, undefined, { all: true })).pipe(Effect.provideService(CursorApi, api)));
  expect(result._tag).toBe("Failure");
  if (result._tag !== "Failure") throw new Error("Expected failure");
  expect(result.failure.code).toBe("PROVIDER_CONTRACT");
  expect(calls).toBe(2);
});

test("reconciliation does not invent missing target proof for legacy repository receipts", async () => {
  const f = fixture();
  f.agents.set("bc-legacy", { id: "bc-legacy", latestRunId: "run-initial", env: { type: "cloud" }, repos: [] });
  await Effect.runPromise(f.store.prepare({ requestId: "legacy", operation: "launch", account: "42", fingerprint: "legacy", agentId: "bc-legacy", state: "unknown", createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), target: "https://github.com/example/repo" }));
  const result = await f.run(reconcile("legacy").pipe(Effect.result));
  expect(result._tag).toBe("Failure");
  if (result._tag === "Failure") expect(result.failure.code).toBe("OUTCOME_UNKNOWN");
  expect((await Effect.runPromise(f.store.get("legacy"))).state).toBe("unknown");
  expect(f.calls.every(call => call.method === "GET")).toBe(true);
});

test("follow-up while RUNNING is never queued and includes a stable next step", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  f.setStatus("RUNNING");
  const busy = await f.run(Effect.result(followUp({ agentId: first.receipt.agentId, prompt: "Continue", requestId: "busy-follow" })));
  expect(busy._tag).toBe("Failure");
  if (busy._tag !== "Failure") throw new Error("Expected failure");
  expect(busy.failure).toMatchObject({
    code: "CONFLICT",
    status: 409,
    providerCode: "agent_busy",
    nextStep: FOLLOW_UP_BUSY_NEXT_STEP,
    details: { activeRunId: "run-initial", activeRunStatus: "RUNNING", followUpQueued: false, newRequestIdRequired: false, nextStep: FOLLOW_UP_BUSY_NEXT_STEP },
  });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(1);
  const missing = await Effect.runPromise(Effect.result(f.store.get("busy-follow")));
  expect(missing._tag).toBe("Failure");
  f.setStatus("FINISHED");
  const reused = await f.run(followUp({ agentId: first.receipt.agentId, prompt: "Continue", requestId: "busy-follow" }));
  expect(reused).toMatchObject({ receipt: { runId: "run-followup", state: "submitted" } });
  expect(f.calls.filter((call) => call.method === "POST")).toHaveLength(2);
});

test("follow-up --wait polls until idle then POSTs once", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  f.setStatus((n) => n < 2 ? "RUNNING" : "FINISHED");
  const follow = { agentId: first.receipt.agentId, prompt: "Continue after idle", requestId: "wait-follow", wait: true, timeoutSeconds: 5, intervalSeconds: 1 };
  const value = await Effect.runPromise(Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(followUp(follow));
    yield* TestClock.adjust("1 second");
    yield* TestClock.adjust("1 second");
    return yield* Fiber.join(fiber);
  }).pipe(Effect.provideService(CursorApi, f.api), Effect.provideService(ReceiptStore, f.store), Effect.provide(TestClock.layer())));
  expect(value).toMatchObject({ receipt: { requestId: "wait-follow", runId: "run-followup", state: "submitted" } });
  expect(f.calls.filter((call) => call.method === "POST" && String(call.path).endsWith("/runs"))).toHaveLength(1);
});

test("a rejected busy follow-up POST requires a new request ID and is not retried", async () => {
  const f = fixture();
  const first = await f.run(launch(input));
  f.rejectFollowUpBusy();
  const follow = { agentId: first.receipt.agentId, prompt: "Continue", requestId: "race-busy" };
  const busy = await f.run(Effect.result(followUp(follow)));
  expect(busy._tag).toBe("Failure");
  if (busy._tag !== "Failure") throw new Error("Expected failure");
  expect(busy.failure).toMatchObject({
    providerCode: "agent_busy",
    nextStep: FOLLOW_UP_BUSY_NEXT_STEP,
    details: { followUpQueued: false, newRequestIdRequired: true, nextStep: FOLLOW_UP_BUSY_NEXT_STEP },
  });
  expect(await Effect.runPromise(f.store.get("race-busy"))).toMatchObject({ state: "rejected" });
  const replay = await f.run(Effect.result(followUp(follow)));
  expect(replay._tag).toBe("Failure");
  if (replay._tag !== "Failure") throw new Error("Expected failure");
  expect(replay.failure.code).toBe("REQUEST_REJECTED");
  expect(f.calls.filter((call) => call.method === "POST" && String(call.path).endsWith("/runs"))).toHaveLength(1);
});

test("empty result text is first-class and is not treated as accepted work", async () => {
  const f = fixture();
  const created = await f.run(launch(input));
  f.setResult(null);
  expect(await f.run(agentResult(created.receipt.agentId))).toMatchObject({
    executionSucceeded: true,
    taskAccepted: false,
    emptyResult: true,
    result: null,
    run: { status: "FINISHED", result: null },
  });
  f.setResult("   ");
  expect(await f.run(agentResult(created.receipt.agentId))).toMatchObject({ emptyResult: true, taskAccepted: false, result: "   " });
  f.setResult("done");
  expect(await f.run(agentResult(created.receipt.agentId))).toMatchObject({ emptyResult: false, result: "done", taskAccepted: false });
});

test("deriveSubRequestId is deterministic and bounded, and followUp/steer enforce QuotaStore circuit breaker", async () => {
  expect(deriveSubRequestId("req-abc", "wake")).toBe("req-abc-wake");
  expect(deriveSubRequestId(undefined, "wake")).toBeUndefined();
  const longId = "r".repeat(125);
  const derived = deriveSubRequestId(longId, "wake");
  expect(derived).toBeDefined();
  expect(derived!.length).toBeLessThanOrEqual(128);
  expect(derived!).toBe(deriveSubRequestId(longId, "wake")!);
  expect(derived!.endsWith("-wake")).toBe(true);

  const dir = mkdtempSync(join(tmpdir(), "cursor-use-op-quota-"));
  const quotaStore = makeQuotaStore(dir, { cooldownSeconds: 300 });
  const f = fixture();
  const created = await f.run(launch(input));
  const agentId = created.receipt.agentId;

  // Trip both bars -> followUp and steer fail fast with QUOTA_EXHAUSTED before hitting POST /runs
  await Effect.runPromise(quotaStore.tripBar({ bar: "bar1", errorCode: "quota_exceeded" }));
  await Effect.runPromise(quotaStore.tripBar({ bar: "bar2", errorCode: "quota_exceeded" }));
  const callsBefore = f.calls.length;

  const blockedFollow = await Effect.runPromise(Effect.result(
    followUp({ agentId, prompt: "next", requestId: "fu-blocked-1" }).pipe(
      Effect.provideService(QuotaStore, quotaStore),
      Effect.provideService(CursorApi, f.api),
      Effect.provideService(ReceiptStore, f.store),
    ),
  ));
  expect(blockedFollow._tag).toBe("Failure");
  if (blockedFollow._tag === "Failure") expect(blockedFollow.failure.code).toBe("QUOTA_EXHAUSTED");

  const blockedSteer = await Effect.runPromise(Effect.result(
    steer({ agentId, prompt: "adjust", requestId: "st-blocked-1" }).pipe(
      Effect.provideService(QuotaStore, quotaStore),
      Effect.provideService(CursorApi, f.api),
      Effect.provideService(ReceiptStore, f.store),
    ),
  ));
  expect(blockedSteer._tag).toBe("Failure");
  if (blockedSteer._tag === "Failure") expect(blockedSteer.failure.code).toBe("QUOTA_EXHAUSTED");
  expect(f.calls.slice(callsBefore).filter((c) => c.method === "POST").length).toBe(0);

  // Reset bars and verify a 402/quota_exceeded on steer trips the circuit breaker
  await Effect.runPromise(quotaStore.resetBars("all"));
  const quotaFailApi: typeof CursorApi.Service = {
    events: () => Stream.die("unexpected"),
    request: (method, path, body) => method === "POST" && path.endsWith("/runs")
      ? Effect.fail(new Fault({
          code: "PROVIDER_ERROR",
          message: "Quota exhausted",
          status: 402,
          uncertain: false,
          providerCode: "quota_exceeded",
        }))
      : f.api.request(method, path, body),
  };
  const steerQuotaErr = await Effect.runPromise(Effect.result(
    steer({ agentId, prompt: "adjust", requestId: "st-402" }).pipe(
      Effect.provideService(QuotaStore, quotaStore),
      Effect.provideService(CursorApi, quotaFailApi),
      Effect.provideService(ReceiptStore, f.store),
    ),
  ));
  expect(steerQuotaErr._tag).toBe("Failure");
  const afterSteer = await Effect.runPromise(quotaStore.inspect());
  expect(afterSteer.bars.bar1.status).toBe("tripped");
  expect(afterSteer.bars.bar2.status).toBe("tripped");
});
