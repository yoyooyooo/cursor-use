import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer } from "effect";
import { parseUserConfig } from "../src/platform/config.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault, formatErrorEnvelope } from "../src/kernel/errors.ts";
import { resolveLaunchPlan } from "../src/modules/env/launch-input.ts";
import * as operations from "../src/modules/agents/operations.ts";
import {
  classifyModelQuotaBar,
  classifyQuotaPool,
  inferLowCostTier,
  makeQuotaStore,
  QuotaStore,
} from "../src/platform/quota.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import { chooseVmDefaultModel } from "../src/modules/vm/service.ts";

describe("dual quota-bar circuit breaker, non-escalation guard & SQLite token bucket", () => {
  test("classifies proprietary bar1, non-proprietary low-cost bar2, and premium coding models", () => {
    expect(classifyModelQuotaBar("composer-2.5")).toBe("bar1");
    expect(classifyModelQuotaBar("composer-2.0-fast")).toBe("bar1");
    expect(classifyModelQuotaBar("claude-haiku-5-5")).toBe("bar2");
    expect(classifyModelQuotaBar("gpt-6-luna")).toBe("bar2");
    expect(classifyModelQuotaBar("deepseek-v41-flash-1017")).toBe("bar2");
    expect(classifyModelQuotaBar("gemini-2.5-flash")).toBe("bar2");
    expect(classifyModelQuotaBar("gemini-3-pro")).toBe("premium");
    expect(classifyModelQuotaBar("gemini-2.5-pro")).toBe("premium");
    expect(classifyModelQuotaBar("grok-4.7")).toBe("premium");
    expect(classifyModelQuotaBar("claude-opus-4-6")).toBe("premium");
    expect(classifyModelQuotaBar("claude-sonnet-4-6")).toBe("premium");
    expect(inferLowCostTier("auto", "@cheap")).toBe("cheap");
    expect(inferLowCostTier("auto", "@tiny:low")).toBe("tiny");
    expect(chooseVmDefaultModel(undefined, { version: 2, modelRoles: { cheap: ["composer-2.5"], tiny: ["claude-haiku-5-5"] } }, "tiny")).toBe("@tiny");
  });

  test("resolveLaunchPlan blocks silent escalation from --tier cheap/tiny to @worker premium models", () => {
    expect(() =>
      resolveLaunchPlan({
        prompt: "batch task",
        scratch: true,
        tier: "cheap",
        model: "grok-4.7:high",
      }),
    ).toThrow();

    // Mixed role containing a premium tail candidate strips the premium candidate under --tier cheap
    const mixed = resolveLaunchPlan({
      prompt: "batch task",
      scratch: true,
      tier: "cheap",
      model: "@cheap",
      modelRoles: {
        cheap: ["composer-2.5:slow", "claude-haiku-5-5:low", "grok-4.7:high"],
      },
    });
    expect(mixed.modelPlan?.candidates.map((c) => c.id)).toEqual([
      "composer-2.5",
      "claude-haiku-5-5",
    ]);

    // --tier tiny allows only bar2 (strips bar1 composer-2.5 and premium grok-4.7)
    const tinyOnly = resolveLaunchPlan({
      prompt: "tiny task",
      scratch: true,
      tier: "tiny",
      model: "@cheap",
      modelRoles: {
        cheap: ["composer-2.5:slow", "claude-haiku-5-5:low", "gpt-6-luna:low", "grok-4.7:high"],
      },
    });
    expect(tinyOnly.modelPlan?.candidates.map((c) => c.id)).toEqual([
      "claude-haiku-5-5",
      "gpt-6-luna",
    ]);
  });

  test("launch trips bar1 on 402/quota_exceeded, falls back to bar2, and fails with QUOTA_EXHAUSTED when both bars are exhausted", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-quota-launch-"));
    try {
      const quotaStore = makeQuotaStore(stateDir, { cooldownSeconds: 600 });
      const receiptStore = makeReceiptStore(stateDir);
      const attemptedModels: string[] = [];
      let failBar2Too = false;

      const fakeApi = Layer.succeed(CursorApi, {
        request: (method, path, body) => Effect.gen(function* () {
          if (method === "GET" && path === "/v1/me") {
            return { userId: "user-1", email: "dev@example.com" };
          }
          if (method === "GET" && path === "/v1/models") {
            return {
              items: [
                { id: "composer-2.5", name: "Composer 2.5" },
                { id: "claude-haiku-5-5", name: "Haiku 5.5" },
                { id: "grok-4.7", name: "Grok 4.7" },
              ],
            };
          }
          if (method === "POST" && path === "/v1/agents") {
            const payload = body as { agentId: string; model?: { id: string } };
            const mid = payload.model?.id ?? "unknown";
            attemptedModels.push(mid);
            if (mid === "composer-2.5") {
              return yield* Effect.fail(new Fault({
                code: "PAYMENT_REQUIRED",
                message: "Proprietary pool quota exceeded",
                status: 402,
                uncertain: false,
                providerCode: "quota_exceeded",
              }));
            }
            if (failBar2Too && mid === "claude-haiku-5-5") {
              return yield* Effect.fail(new Fault({
                code: "PAYMENT_REQUIRED",
                message: "Non-proprietary low-cost quota exceeded",
                status: 402,
                uncertain: false,
                providerCode: "usage_limit_exceeded",
              }));
            }
            return {
              agent: {
                id: payload.agentId,
                status: "RUNNING",
                env: { type: "cloud" },
              },
              run: {
                id: "run-ok-bar2",
                agentId: payload.agentId,
                status: "RUNNING",
              },
            };
          }
          return yield* Effect.fail(new Fault({ code: "UNEXPECTED", message: `${method} ${path}` }));
        }),
        events: () => {
          throw new Error("unused");
        },
      });

      const layer = Layer.mergeAll(
        fakeApi,
        Layer.succeed(QuotaStore, quotaStore),
        Layer.succeed(ReceiptStore, receiptStore),
      );

      // First launch: tries bar1 (composer-2.5) -> 402 trips bar1 -> succeeds on bar2 (claude-haiku-5-5)
      const first = await Effect.runPromise(
        operations.launch({
          prompt: "first cheap job",
          scratch: true,
          tier: "cheap",
          modelRoles: {
            cheap: ["composer-2.5", "claude-haiku-5-5", "grok-4.7"],
          },
          requestId: "req-quota-1",
        }).pipe(Effect.provide(layer)),
      );
      expect(first.receipt.resolvedModel).toBe("claude-haiku-5-5");
      expect(attemptedModels).toEqual(["composer-2.5", "claude-haiku-5-5"]);

      const snapAfterFirst = await Effect.runPromise(quotaStore.inspect());
      expect(snapAfterFirst.bars.bar1.status).toBe("tripped");
      expect(snapAfterFirst.bars.bar1.tripCount).toBe(1);
      expect(snapAfterFirst.bars.bar2.status).toBe("healthy");
      expect(snapAfterFirst.bars.bar2.successCount).toBe(1);

      // Replaying an already-submitted requestId succeeds even if both bars later trip!
      await Effect.runPromise(quotaStore.tripBar({ bar: "bar2", modelId: "claude-haiku-5-5", errorCode: "quota_exceeded" }));
      const replayed = await Effect.runPromise(
        operations.launch({
          prompt: "first cheap job",
          scratch: true,
          tier: "cheap",
          modelRoles: {
            cheap: ["composer-2.5", "claude-haiku-5-5", "grok-4.7"],
          },
          requestId: "req-quota-1",
        }).pipe(Effect.provide(layer)),
      );
      expect("replayed" in replayed && replayed.replayed).toBe(true);
      await Effect.runPromise(quotaStore.resetBars("bar2"));

      // Second launch while bar1 is tripped: skips composer-2.5 immediately; when bar2 also 402s, fails with QUOTA_EXHAUSTED and NEVER calls grok-4.7!
      attemptedModels.length = 0;
      failBar2Too = true;
      let caught: Fault | undefined;
      try {
        await Effect.runPromise(
          operations.launch({
            prompt: "second cheap job",
            scratch: true,
            tier: "cheap",
            modelRoles: {
              cheap: ["composer-2.5", "claude-haiku-5-5", "grok-4.7"],
            },
            requestId: "req-quota-2",
          }).pipe(Effect.provide(layer)),
        );
      } catch (err) {
        caught = err as Fault;
      }
      // Notice Effect.runPromise wraps FiberFailure; check both direct and JSON/envelope or Effect.result
      const secondRes = await Effect.runPromise(
        Effect.result(
          operations.launch({
            prompt: "third cheap job",
            scratch: true,
            tier: "cheap",
            modelRoles: {
              cheap: ["composer-2.5", "claude-haiku-5-5", "grok-4.7"],
            },
            requestId: "req-quota-3",
          }).pipe(Effect.provide(layer)),
        ),
      );
      expect(caught).toBeDefined();
      expect(attemptedModels).toEqual(["claude-haiku-5-5"]);
      expect(attemptedModels.includes("grok-4.7")).toBe(false);
      expect(secondRes._tag).toBe("Failure");
      if (secondRes._tag === "Failure") {
        expect(secondRes.failure.code).toBe("QUOTA_EXHAUSTED");
        const env = formatErrorEnvelope(secondRes.failure);
        expect(env.schema).toBe("v1");
        expect(env.error.retryable).toBe(true);
        expect(env.nextCommand).toBe("cursor-use quota --json");
      }

      // Resetting bar1 & bar2 restores healthy status
      const afterReset = await Effect.runPromise(quotaStore.resetBars("all"));
      expect(afterReset.bars.bar1.status).toBe("healthy");
      expect(afterReset.bars.bar2.status).toBe("healthy");
    } finally {
      rmSync(stateDir, { recursive: true, force: true });
    }
  });

  test("SQLite sliding-window token bucket enforces perMinuteLimit and perHourLimit across instances", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-rate-bucket-"));
    try {
      const storeA = makeQuotaStore(stateDir, { perMinuteLimit: 3, perHourLimit: 5, maxAutoWaitMs: 0 });
      const storeB = makeQuotaStore(stateDir, { perMinuteLimit: 3, perHourLimit: 5, maxAutoWaitMs: 0 });
      const t0 = 1_800_000_000_000;

      await Effect.runPromise(storeA.acquireRateSlot("GET", "/v1/agents", t0));
      await Effect.runPromise(storeB.acquireRateSlot("GET", "/v1/agents", t0 + 100));
      const third = await Effect.runPromise(storeA.acquireRateSlot("POST", "/v1/agents", t0 + 200));
      expect(third.usedLastMinute).toBe(3);
      expect(third.remainingMinute).toBe(0);

      const fourth = await Effect.runPromise(Effect.result(storeB.acquireRateSlot("GET", "/v1/me", t0 + 300)));
      expect(fourth._tag).toBe("Failure");
      if (fourth._tag === "Failure") {
        expect(fourth.failure.code).toBe("LOCAL_RATE_LIMITED");
        expect(fourth.failure.status).toBe(429);
        expect(fourth.failure.uncertain).toBe(false);
      }

      // After 60 seconds, minute window frees up while hourly count stays accurate
      const afterMin = await Effect.runPromise(storeB.acquireRateSlot("GET", "/v1/me", t0 + 60_500));
      expect(afterMin.usedLastMinute).toBe(1);
      expect(afterMin.usedLastHour).toBe(4);
    } finally {
      rmSync(stateDir, { recursive: true, force: true });
    }
  });

  test("classifyQuotaPool supports default two-pool mapping and config-driven quota.pools overrides", () => {
    expect(classifyQuotaPool("auto")).toBe("auto_composer");
    expect(classifyQuotaPool("composer-2.5")).toBe("auto_composer");
    expect(classifyQuotaPool("composer-2.0-fast:slow")).toBe("auto_composer");
    expect(classifyQuotaPool("claude-haiku-5-5")).toBe("api");
    expect(classifyQuotaPool("gpt-5")).toBe("api");

    const parsed = parseUserConfig(JSON.stringify({
      version: 2,
      environments: {
        "my-win-env": { platform: "windows", inboundSsh: false, sshUser: "runner" },
      },
      quota: {
        pools: {
          fast_pool: { matchModels: ["gemini-*-flash", "haiku"], roles: ["@cheap"] },
          custom_auto: { matchModels: ["composer*"] },
        },
      },
    }));
    expect(classifyQuotaPool("gemini-2.5-flash", parsed)).toBe("fast_pool");
    expect(classifyQuotaPool("claude-haiku-5-5", parsed)).toBe("api");
    expect(classifyQuotaPool("haiku-5", parsed)).toBe("fast_pool");
    expect(classifyQuotaPool("@cheap:low", parsed)).toBe("fast_pool");
    expect(classifyQuotaPool("composer-3.0", parsed)).toBe("custom_auto");
    expect(classifyQuotaPool("auto", parsed)).toBe("auto_composer");
    expect(classifyQuotaPool("claude-sonnet-4-6", parsed)).toBe("api");
  });
});
