import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, test } from "bun:test";
import { Effect, Option, Redacted, Tracer } from "effect";
import { TestClock } from "effect/testing";
import { makeRuntimeTestLayer } from "../src/host/layers.ts";
import { redact } from "../src/kernel/errors.ts";
import * as operations from "../src/modules/agents/operations.ts";
import { PoolDelegationStoreTag } from "../src/modules/bridge/delegation.ts";
import { PoolStore, poolStatus } from "../src/modules/pool/service.ts";
import { installCallerKeyOnVm, mintCallerKey, vmUp, type VmTransport } from "../src/modules/vm/service.ts";
import {
  ENV_DEFAULT_QUOTA_COOLDOWN_SECONDS,
  ENV_DEFAULT_RATE_LIMIT_PER_HOUR,
  ENV_DEFAULT_RATE_LIMIT_PER_MINUTE,
  loadCursorUseEnv,
  makeEnvConfigLayer,
} from "../src/platform/env-config.ts";
import { QuotaStore } from "../src/platform/quota.ts";
import { ReceiptStore } from "../src/platform/receipts.ts";
import { StateDb } from "../src/platform/sqlite.ts";
import { TraceStore, traceEvents } from "../src/platform/trace.ts";
import { runTask } from "../src/workflows/run-task.ts";
import { driveWithTestClock } from "./helpers/virtual-clock.ts";

describe("Wave 3C: Config + Redacted secret isolation, Effect.fn tracing spans, and TestClock (AH-1712)", () => {
  test("CursorUseEnvConfig parses via ConfigProvider in pure memory without mutating process.env and falls back safely on invalid bounds", async () => {
    const customEnvLayer = makeEnvConfigLayer({
      CURSOR_API_KEY: "  crsr_wave3c_isolated_secret_99  ",
      CURSOR_USE_POOL_TOKEN: "cupd_wave3c_deleg_secret_88",
      CURSOR_USE_STATE_DIR: "/tmp/cursor-use-wave3c-state",
      CURSOR_USE_RATE_LIMIT_PER_MIN: "120",
      CURSOR_USE_RATE_LIMIT_PER_HOUR: "999999999", // out of range [1, 100_000] -> fallback
      CURSOR_USE_QUOTA_COOLDOWN_SEC: "not-a-number", // non-integer -> fallback
      CURSOR_USE_SSH_BIN: "/usr/bin/ssh",
      CURSOR_USE_RECOMMEND_ROLLOVER_AFTER_SEC: "3600",
      CURSOR_AGENT_ID: "bc-self-wave3c-01",
    });

    const parsed = await Effect.runPromise(loadCursorUseEnv.pipe(Effect.provide(customEnvLayer)));
    expect(Option.isSome(parsed.apiKey)).toBe(true);
    expect(Option.isSome(parsed.poolToken)).toBe(true);

    // Redacted guarantees String() and JSON.stringify() never expose plaintext secrets
    const apiKeyRedacted = Option.getOrThrow(parsed.apiKey);
    const poolTokenRedacted = Option.getOrThrow(parsed.poolToken);
    expect(Redacted.isRedacted(apiKeyRedacted)).toBe(true);
    expect(String(apiKeyRedacted)).toBe("<redacted>");
    expect(JSON.stringify(parsed)).not.toContain("crsr_wave3c_isolated_secret_99");
    expect(JSON.stringify(parsed)).not.toContain("cupd_wave3c_deleg_secret_88");
    expect(Redacted.value(apiKeyRedacted)).toBe("crsr_wave3c_isolated_secret_99");
    expect(Redacted.value(poolTokenRedacted)).toBe("cupd_wave3c_deleg_secret_88");

    expect(parsed.stateDir).toBe("/tmp/cursor-use-wave3c-state");
    expect(parsed.rateLimitPerMinute).toBe(120);
    expect(parsed.rateLimitPerHour).toBe(ENV_DEFAULT_RATE_LIMIT_PER_HOUR);
    expect(parsed.quotaCooldownSeconds).toBe(ENV_DEFAULT_QUOTA_COOLDOWN_SECONDS);
    expect(parsed.sshBin).toBe("/usr/bin/ssh");
    expect(Option.getOrUndefined(parsed.recommendRolloverAfterSeconds)).toBe(3600);
    expect(Option.getOrUndefined(parsed.agentId)).toBe("bc-self-wave3c-01");

    // Empty/whitespace secrets collapse cleanly to Option.none()
    const emptyParsed = await Effect.runPromise(
      loadCursorUseEnv.pipe(
        Effect.provide(makeEnvConfigLayer({ CURSOR_API_KEY: "   ", CURSOR_USE_POOL_TOKEN: "" })),
      ),
    );
    expect(Option.isNone(emptyParsed.apiKey)).toBe(true);
    expect(Option.isNone(emptyParsed.poolToken)).toBe(true);
    expect(emptyParsed.rateLimitPerMinute).toBe(ENV_DEFAULT_RATE_LIMIT_PER_MINUTE);
  });

  test("Redacted protects CURSOR_API_KEY, delegation tokens, and mk_ephem_* caller keys across serialization, TraceStore, and wipeUnsafe", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cu-wave3c-redact-"));
    try {
      const helperPath = join(sandbox, "fake-caller-key-helper.sh");
      writeFileSync(
        helperPath,
        '#!/bin/sh\nif [ "$1" = "mint" ]; then printf \'{"apiKey":"mk_ephem_wave3c_ultra_secret","keyId":"ephem-k1"}\\n\'; exit 0; fi\nexit 0\n',
      );
      chmodSync(helperPath, 0o755);

      const mintedCaller = mintCallerKey(helperPath, "ephem-k1", 300, 1_800_000_000);
      expect(Redacted.isRedacted(mintedCaller.apiKey)).toBe(true);
      expect(String(mintedCaller.apiKey)).toBe("<redacted>");
      expect(JSON.stringify(mintedCaller)).not.toContain("mk_ephem_wave3c_ultra_secret");
      expect(redact("auth error for mk_ephem_wave3c_ultra_secret", mintedCaller.apiKey)).toBe(
        "auth error for [REDACTED]",
      );

      let pipedStdin = "";
      const fakeVmTransport: typeof VmTransport.Service = {
        tailscalePeers: () => Effect.succeed([]),
        hasLocalBinary: () => Effect.succeed(true),
        sshExec: (req) =>
          Effect.sync(() => {
            if (req.stdin) {
              pipedStdin = new TextDecoder().decode(req.stdin);
            }
            return { exitCode: 0, stdout: "", stderr: "" };
          }),
        sshInteractive: () => Effect.succeed(0),
        rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        isInteractiveTty: () => false,
      };

      await Effect.runPromise(
        installCallerKeyOnVm({
          host: "100.88.10.10",
          sshUser: "ubuntu",
          apiKey: mintedCaller.apiKey,
          ephemeralRoot: "/dev/shm/cursor-slot",
          transport: fakeVmTransport,
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              Redacted.wipeUnsafe(mintedCaller.apiKey);
            }),
          ),
        ),
      );
      expect(pipedStdin).toBe("mk_ephem_wave3c_ultra_secret\n");
      expect(() => Redacted.value(mintedCaller.apiKey)).toThrow();

      // Re-installing a wiped Redacted secret fails closed immediately
      await expect(
        Effect.runPromise(
          installCallerKeyOnVm({
            host: "100.88.10.10",
            sshUser: "ubuntu",
            apiKey: mintedCaller.apiKey,
            ephemeralRoot: "/dev/shm/cursor-slot",
            transport: fakeVmTransport,
          }),
        ),
      ).rejects.toMatchObject({ code: "CALLER_KEY_INSTALL_FAILED" });

      // TraceStore scrubs custom-shaped API keys supplied strictly through ConfigProvider (absent from process.env)
      const customNonRegexSecret = "custom_non_regex_credential_secret_value_2026";
      const envLayer = makeEnvConfigLayer({
        CURSOR_API_KEY: customNonRegexSecret,
        CURSOR_USE_RATE_LIMIT_PER_MIN: "77",
      });

      let capturedAuthHeader = "";
      const runtimeLayer = makeRuntimeTestLayer({
        fetch: async (_url, init) => {
          const headers = new Headers(init.headers);
          capturedAuthHeader = headers.get("authorization") ?? "";
          return Response.json({ userId: "u-wave3c", email: "dev@example.com" });
        },
      });

      const verified = await Effect.runPromise(
        Effect.gen(function* () {
          const me = yield* operations.whoami();
          const quota = yield* QuotaStore;
          const rateSnap = yield* quota.acquireRateSlot("GET", "/v1/models");
          const dlgStore = yield* PoolDelegationStoreTag;
          const mintedDlg = yield* dlgStore.mint({
            endpoint: "tcp://127.0.0.1:43111",
            maxVms: 2,
            allowedEnvs: ["linux-pool"],
          });
          const trace = yield* TraceStore;
          yield* trace.record({
            eventType: "vm_up",
            agentId: "bc-wave3c-trace-1",
            details: {
              leakedHeader: `header=${customNonRegexSecret}`,
              delegationTokenObj: mintedDlg.token,
            },
          });
          const queried = yield* traceEvents({ selector: "bc-wave3c-trace-1" });
          const db = yield* StateDb;
          return { me, rateSnap, mintedDlg, queried, isMemory: db.isMemory };
        }).pipe(Effect.provide(runtimeLayer), Effect.provide(envLayer)),
      );

      // When options.apiKey is omitted in makeRuntimeTestLayer, it falls back to ConfigProvider's CURSOR_API_KEY
      expect(capturedAuthHeader).toBe(`Bearer ${customNonRegexSecret}`);
      expect(verified.isMemory).toBe(true);
      expect(verified.rateSnap.perMinuteLimit).toBe(77);
      expect(Redacted.isRedacted(verified.mintedDlg.token)).toBe(true);
      expect(String(verified.mintedDlg.token)).toBe("<redacted>");
      expect(JSON.stringify(verified.mintedDlg)).not.toContain(verified.mintedDlg.rawToken);
      const serializedEvents = JSON.stringify(verified.queried.events);
      expect(serializedEvents).not.toContain(customNonRegexSecret);
      expect(serializedEvents).not.toContain(verified.mintedDlg.rawToken);
      expect(serializedEvents).toContain("[REDACTED]");

      // Hermetic test-layer guarantee: ambient process.env.CURSOR_API_KEY is never inherited without a custom ConfigProvider
      const prevAmbientKey = process.env.CURSOR_API_KEY;
      process.env.CURSOR_API_KEY = "crsr_ambient_host_key_must_not_leak";
      try {
        let defaultTestLayerAuth = "";
        const defaultLayer = makeRuntimeTestLayer({
          fetch: async (_url, init) => {
            defaultTestLayerAuth = new Headers(init.headers).get("authorization") ?? "";
            return Response.json({ userId: "u-hermetic", email: "hermetic@example.com" });
          },
        });
        await Effect.runPromise(operations.whoami().pipe(Effect.provide(defaultLayer)));
        expect(defaultTestLayerAuth).toBe("Bearer unit-test-key");
      } finally {
        if (prevAmbientKey === undefined) delete process.env.CURSOR_API_KEY;
        else process.env.CURSOR_API_KEY = prevAmbientKey;
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("Effect.fn attaches structured hierarchical tracing spans across workflows, modules, and platform entrypoints", async () => {
    const recordedSpans: Array<{ readonly name: string; readonly parent?: string | undefined }> = [];
    const recordingTracer = Tracer.make({
      span(options) {
        const parentName =
          Option.isSome(options.parent) && options.parent.value._tag === "Span"
            ? options.parent.value.name
            : undefined;
        recordedSpans.push({ name: options.name, ...(parentName ? { parent: parentName } : {}) });
        return new Tracer.NativeSpan(options);
      },
    });

    let launchedAgentId = "bc-wave3c-span-1";
    let runPolls = 0;
    const runtimeLayer = makeRuntimeTestLayer({
      apiKey: Redacted.make("crsr_span_test_key"),
      artifactDownloader: {
        download: (_url, output) =>
          Effect.succeed({
            output,
            bytes: 12,
            sha256: "a".repeat(64),
          }),
      },
      fetch: async (url, init) => {
        const u = new URL(url);
        if (u.pathname === "/v1/me") {
          return Response.json({ userId: "u-trace", email: "trace@example.com" });
        }
        if (u.pathname === "/v1/agents" && init.method === "POST") {
          const body = JSON.parse(String(init.body)) as { agentId: string };
          launchedAgentId = body.agentId;
          return Response.json({
            agent: {
              id: body.agentId,
              status: "RUNNING",
              latestRunId: "run-wave3c-span-1",
              repos: [],
              env: { type: "cloud" },
            },
            run: { id: "run-wave3c-span-1", agentId: body.agentId, status: "RUNNING" },
          });
        }
        if (u.pathname.endsWith("/runs/run-wave3c-span-1")) {
          runPolls += 1;
          const status = runPolls >= 3 ? "FINISHED" : "RUNNING";
          return Response.json({
            id: "run-wave3c-span-1",
            agentId: launchedAgentId,
            status,
            ...(status === "FINISHED" ? { result: "Span check complete." } : {}),
          });
        }
        if (u.pathname.endsWith("/usage")) {
          return Response.json({
            totalUsage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
            cost: { rawCostCents: 0.1, chargedCents: 0 },
            runs: [],
          });
        }
        if (u.pathname.endsWith("/artifacts")) {
          return Response.json({
            items: [{ path: "artifacts/report.txt", sizeBytes: 12 }],
          });
        }
        if (u.pathname.includes("/artifacts/download")) {
          return Response.json({
            url: "https://objects.example.com/report.txt",
            expiresAt: "2026-12-22T00:00:00Z",
          });
        }
        if (u.pathname.startsWith("/v1/agents/")) {
          const aid = u.pathname.split("/v1/agents/")[1]!.split("/")[0]!;
          return Response.json({
            id: aid,
            status: "IDLE",
            latestRunId: "run-wave3c-span-1",
            repos: [],
            env: { type: "cloud" },
          });
        }
        return new Response("unexpected", { status: 404 });
      },
    });

    const pullDir = mkdtempSync(join(tmpdir(), "cu-wave3c-span-artifacts-"));
    const t0 = performance.now();
    try {
      const outcome = await Effect.runPromise(
        driveWithTestClock(
          Effect.gen(function* () {
            const taskRes = yield* runTask({
              launch: {
                prompt: "Verify Effect.fn spans and virtual polling",
                scratch: true,
                requestId: "req-wave3c-span-1",
              },
              timeoutSeconds: 120,
              intervalSeconds: 15,
              pullArtifactsDir: pullDir,
            });
            const poolSnap = yield* poolStatus({});
            const dryVm = yield* vmUp({ scratch: true, dryRun: true });
            const traced = yield* traceEvents({ selector: "req-wave3c-span-1" });
            return { taskRes, poolSnap, dryVm, traced };
          }),
          { initialTimeMs: 1_800_000_000_000, stepMs: 5_000 },
        ).pipe(
          Effect.provide(runtimeLayer),
          Effect.provideService(Tracer.Tracer, recordingTracer),
        ),
      );

      const elapsedWallMs = performance.now() - t0;
      // 2 polling intervals of 15s (30,000ms virtual sleep) finish in well under 500ms wall time
      expect(elapsedWallMs).toBeLessThan(500);
      expect(runPolls).toBeGreaterThanOrEqual(3);
      expect(outcome.taskRes.taskAccepted).toBe(true);
      expect(outcome.taskRes.downloadedArtifacts).toHaveLength(1);

      const spanNames = recordedSpans.map((s) => s.name);
      expect(spanNames).toContain("workflows.runTask");
      expect(spanNames).toContain("agents.launch");
      expect(spanNames).toContain("agents.waitRun");
      expect(spanNames).toContain("agents.result");
      expect(spanNames).toContain("artifacts.download");
      expect(spanNames).toContain("pool.status");
      expect(spanNames).toContain("vm.up");
      expect(spanNames).toContain("trace.query");

      // Verify hierarchical parent-child nesting under workflows.runTask
      expect(recordedSpans).toContainEqual({ name: "agents.launch", parent: "workflows.runTask" });
      expect(recordedSpans).toContainEqual({ name: "agents.waitRun", parent: "workflows.runTask" });
      expect(recordedSpans).toContainEqual({ name: "agents.result", parent: "workflows.runTask" });
      expect(recordedSpans).toContainEqual({ name: "artifacts.download", parent: "workflows.runTask" });
    } finally {
      rmSync(pullDir, { recursive: true, force: true });
    }
  });

  test("TestClock virtual time deterministically drives PoolStore, PoolDelegationStore, QuotaStore, ReceiptStore, and TraceStore without explicit nowMs overrides (AH-1720)", async () => {
    const initialMs = 1_900_000_000_000;
    const runtimeLayer = makeRuntimeTestLayer();

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* TestClock.setTime(initialMs);
        const dlgStore = yield* PoolDelegationStoreTag;
        const poolStore = yield* PoolStore;
        const quotaStore = yield* QuotaStore;
        const receiptStore = yield* ReceiptStore;
        const traceStore = yield* TraceStore;

        const minted = yield* dlgStore.mint({
          endpoint: "reverse",
          maxVms: 2,
          allowedEnvs: ["linux-env"],
          slidingTtlSeconds: 600,
        });
        expect(minted.info.expiresAt).toBe(new Date(initialMs + 600_000).toISOString());
        expect(yield* dlgStore.isDelegationLive(minted.info.delegationId)).toBe(true);

        yield* poolStore.registerColdSlotLease({
          slot: {
            slotId: "slot-vclock01",
            agentId: "bc-vclock-01",
            vmName: "vclock-01",
            envName: "linux-env",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            state: "LEASED",
            host: "100.64.0.91",
            sshUser: "ubuntu",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/home/ubuntu/repos",
            syncDriver: "rsync",
            updatedAt: new Date(initialMs).toISOString(),
          },
          requestId: "req-vclock-lease-1",
          ownerId: minted.ownerId,
          priority: "normal",
          ttlSeconds: 600,
          keepWarmSeconds: 300,
          descriptor: {
            schema: "cursor-use.pool.descriptor.v1",
            slotId: "slot-vclock01",
            agentId: "bc-vclock-01",
            requestId: "req-vclock-lease-1",
            envName: "linux-env",
            platform: "linux",
            hibernateSemantics: "ram_and_disk",
            sshUser: "ubuntu",
            tailscaleHost: "100.64.0.91",
            host: "100.64.0.91",
            ephemeralRoot: "/dev/shm/cursor-slot",
            reposRoot: "/home/ubuntu/repos",
            expiresAt: new Date(initialMs + 600_000).toISOString(),
            leaseExpiresAt: new Date(initialMs + 600_000).toISOString(),
            syncDriver: "rsync",
            selfCompute: false,
            preempted: false,
          },
        });
        expect(yield* poolStore.listActiveLeases()).toHaveLength(1);

        const tripped = yield* quotaStore.tripBar({ bar: "bar1", cooldownSeconds: 600, errorCode: "HTTP_429" });
        expect(tripped.bars.bar1.status).toBe("tripped");
        expect(tripped.bars.bar1.cooldownRemainingSec).toBe(600);

        const evtId = yield* traceStore.record({ eventType: "lease_acquire", agentId: "bc-vclock-01" });
        expect(evtId).toBeGreaterThan(0);
        const events = yield* traceStore.query({ selector: "bc-vclock-01" });
        expect(events[0]?.createdAtMs).toBe(initialMs);

        const prepared = yield* receiptStore.prepare({
          requestId: "req-vclock-rcpt-1",
          operation: "launch",
          account: "acct-vclock",
          fingerprint: "fp-vclock",
          agentId: "bc-vclock-01",
          state: "prepared",
          createdAt: new Date(initialMs).toISOString(),
          updatedAt: new Date(initialMs).toISOString(),
          target: "https://github.com/example/repo",
        });
        expect(prepared.state).toBe("prepared");

        // Advance +5m -> slide delegation TTL to T+15m without explicit nowMs
        yield* TestClock.adjust("5 minutes");
        const slid = yield* dlgStore.authenticateAndSlide(minted.token);
        expect(slid.expiresAtMs).toBe(initialMs + 300_000 + 600_000);
        const confirmed = yield* receiptStore.update("req-vclock-rcpt-1", {
          state: "submitted",
          agentId: "bc-vclock-01",
        });
        expect(confirmed.updatedAt).toBe(new Date(initialMs + 300_000).toISOString());

        // Advance another +6m (now T+11m): 10m pool lease & 10m quota bar expire, while slid delegation stays live
        yield* TestClock.adjust("6 minutes");
        expect(yield* poolStore.listActiveLeases()).toHaveLength(0);
        const slotsAfterReap = yield* poolStore.listSlots();
        expect(slotsAfterReap[0]?.state).toBe("HOT_IDLE");
        const healedQuota = yield* quotaStore.inspect();
        expect(healedQuota.bars.bar1.status).toBe("healthy");
        expect(healedQuota.bars.bar1.cooldownRemainingSec).toBe(0);
        expect(yield* dlgStore.isDelegationLive(minted.info.delegationId)).toBe(true);

        // Advance another +5m (now T+16m): slid delegation expires deterministically
        yield* TestClock.adjust("5 minutes");
        expect(yield* dlgStore.isDelegationLive(minted.info.delegationId)).toBe(false);
        const expiredAuth = yield* Effect.result(dlgStore.authenticateAndSlide(minted.token));
        expect(expiredAuth._tag).toBe("Failure");
        if (expiredAuth._tag === "Failure") {
          expect(expiredAuth.failure.code).toBe("POOL_DELEGATION_EXPIRED");
        }
      }).pipe(Effect.provide(TestClock.layer()), Effect.provide(runtimeLayer)),
    );
  });
});
