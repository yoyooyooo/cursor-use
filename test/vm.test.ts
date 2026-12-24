import { vmDown, vmReconcile } from "../src/workflows/vm-lifecycle.ts";
import { driveWithTestClock } from "./helpers/virtual-clock.ts";
import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Clock, Effect, Layer, Stream } from "effect";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";
import { makePoolDelegationStore } from "../src/modules/bridge/delegation.ts";
import { queryLifecycleEvents } from "../src/platform/trace.ts";
import { deleteAgent, launchBody, listReceipts } from "../src/modules/agents/operations.ts";
import { makeReceiptStore, ReceiptStore } from "../src/platform/receipts.ts";
import {
  buildVmLeasePrompt,
  callerKeyGraceSeconds,
  chooseVmDefaultModel,
  computeRolloverJitterOffsetSeconds,
  computeVmFreezePrediction,
  DEFAULT_VM_UP_TIMEOUT_SECONDS,
  listVms,
  makeVmTransport,
  normalizeLocalSyncOperand,
  normalizePushSyncOperands,
  parseVmLabels,
  resolveSafeSshMuxArgs,
  resolveVmExecStdin,
  sshBaseArgs,
  validateVmName,
  VM_FREEZE_IMMINENT_THRESHOLD_SECONDS,
  VM_HOT_IDLE_WINDOW_SECONDS,
  VM_LEASE_EXPIRES_PATH,
  VM_LEASE_EXPIRING_THRESHOLD_SECONDS,
  VM_LEASE_JSON_PATH,
  VM_MAX_RUN_HARD_TIMEOUT_SECONDS,
  vmExec,
  vmPin,
  vmSsh,
  vmSync,
  VmTransport,
  vmUnpin,
  vmUp,
  type ExecResult,
  type TailscalePeer,
} from "../src/modules/vm/service.ts";
import { formatShardName, vmClusterDown, vmClusterExec, vmClusterUp } from "../src/workflows/vm-cluster.ts";

const MOCK_PERSIST_PATH = "/home/ubuntu/.cursor-use-vm.json";

function makeMockVmHarness(options: {
  readonly home?: string;
  readonly peers?: TailscalePeer[];
  readonly localHasRsync?: boolean;
  readonly remoteHasRsync?: boolean;
  readonly sshReachable?: boolean;
  readonly unreachableHosts?: ReadonlyArray<string>;
  readonly sseReadyHostOverride?: string;
  readonly vmActualHost?: string;
  readonly interactiveTty?: boolean;
  readonly initialAgentStatus?: string;
  readonly legacyProbeFormat?: boolean;
  readonly vmRemoteUser?: string;
  readonly vmRemoteUserRejectStderr?: string;
  readonly emptySseEvents?: boolean;
} = {}) {
  const home = options.home ?? mkdtempSync(join(tmpdir(), "cursor-use-vm-home-"));
  const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-vm-state-"));
  const store = makeReceiptStore(stateDir);
  let sshReachableState = options.sshReachable ?? true;

  const remoteFiles = new Map<string, Map<string, string>>();
  const ensureHostFiles = (host: string) => {
    if (!remoteFiles.has(host)) remoteFiles.set(host, new Map());
    return remoteFiles.get(host)!;
  };

  const peers: TailscalePeer[] = [...(options.peers ?? [])];
  const apiCalls: Array<{ method: string; path: string; body?: unknown }> = [];
  const sshCalls: Array<{
    host: string;
    user: string;
    remoteCommand: string;
    disableMux?: boolean | undefined;
    stdin?: Uint8Array | undefined;
  }> = [];
  const rsyncCalls: Array<{ source: string; destination: string; connectTimeoutSeconds?: number | undefined; deleteExtraneous?: boolean | undefined; disableMux?: boolean | undefined }> = [];
  const rsyncExitQueue: Array<{ exitCode: number; stderr?: string }> = [];
  const scpCalls: Array<{ source: string; destination: string }> = [];
  let tailscalePeerCalls = 0;
  let staleMuxMode: "off" | "exit255" | "timeout" = "off";
  let transientBlackoutProbesRemaining = 0;

  let activeRunStatus = "RUNNING";
  let activeRunCreatedAt: string | undefined;
  let nextWakeHostOverride: string | undefined;
  let latestSeededHost: string | undefined;
  let agentStatus = options.initialAgentStatus ?? "ACTIVE";
  let latestAgentId = "bc-existing-vm";
  let latestRunId = "run-existing-1";
  let runCounter = 1;
  let latestNonce = "00000000-0000-0000-0000-000000000000";
  let nowEpoch = 1_800_000_000;
  let anchorWallMs = Date.now();

  const expectedRemoteUser = options.vmRemoteUser ?? "ubuntu";
  const extractNonceAndSeedVm = (promptText: string, targetHostOverride?: string) => {
    const m = promptText.match(/'"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"'/i);
    if (m?.[1]) latestNonce = m[1];
    const vmNameMatch = promptText.match(/,"vmName":"([^"]+)"/);
    const labelsMatch = promptText.match(/,"labels":(\{[^']+?\})\}'/);
    const parsedLabels = labelsMatch?.[1] ? JSON.parse(labelsMatch[1]) as Record<string, string> : undefined;
    const ttlMatch = promptText.match(/EXP=\$\(\(NOW \+ (\d+)\)\)/);
    const ttl = ttlMatch?.[1] ? Number(ttlMatch[1]) : 1800;

    const actualHost = targetHostOverride ?? options.vmActualHost ?? (options.sshReachable === false ? "" : "100.88.1.9");
    latestSeededHost = actualHost;
    if (actualHost) {
      const files = ensureHostFiles(actualHost);
      files.set(VM_LEASE_EXPIRES_PATH, String(nowEpoch + ttl));
      const readyPayload = JSON.stringify({
        version: 1,
        nonce: latestNonce,
        agentId: latestAgentId,
        host: actualHost,
        hostname: "cursor-cloud-vm01",
        user: expectedRemoteUser,
        startedAtEpoch: nowEpoch,
        expiresAtEpoch: nowEpoch + ttl,
        ttlSeconds: ttl,
        ...(vmNameMatch?.[1] ? { vmName: vmNameMatch[1] } : {}),
        ...(parsedLabels ? { labels: parsedLabels } : {}),
      });
      files.set(VM_LEASE_JSON_PATH, readyPayload);
      files.set(MOCK_PERSIST_PATH, readyPayload);
    }
  };

  const api: typeof CursorApi.Service = {
    request: (method, path, body) => Effect.sync(() => {
      apiCalls.push({ method, path, body });
      if (method === "GET" && path === "/v1/me") {
        return { userId: "42", apiKeyName: "test" };
      }
      if (method === "GET" && path === "/v1/models") {
        return {
          items: [
            {
              id: "deepseek-v41-flash-1017",
              variants: [{ params: [{ id: "effort", value: "max" }], isMaxMode: true }],
            },
          ],
        };
      }
      if (method === "POST" && path === "/v1/agents") {
        const payload = body as { agentId: string; env?: { name?: string }; name?: string; prompt?: { text?: string } };
        latestAgentId = payload.agentId;
        latestRunId = `run-vm-launched-${++runCounter}`;
        agentStatus = "ACTIVE";
        activeRunStatus = "RUNNING";
        extractNonceAndSeedVm(payload.prompt?.text ?? "");
        return {
          agent: {
            id: latestAgentId,
            name: payload.name ?? "vm",
            status: agentStatus,
            latestRunId,
            env: { type: "cloud", ...(payload.env?.name ? { name: payload.env.name } : {}) },
            repos: [],
          },
          run: { id: latestRunId, agentId: latestAgentId, status: activeRunStatus },
        };
      }
      if (method === "POST" && path.endsWith("/unarchive") && path.startsWith("/v1/agents/")) {
        const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/unarchive".length));
        latestAgentId = id;
        agentStatus = "IDLE";
        return { id };
      }
      if (method === "POST" && path.endsWith("/archive") && path.startsWith("/v1/agents/")) {
        const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/archive".length));
        agentStatus = "ARCHIVED";
        return { id };
      }
      if (method === "DELETE" && path.startsWith("/v1/agents/")) {
        const id = decodeURIComponent(path.slice("/v1/agents/".length));
        return { id };
      }
      if (method === "POST" && path.endsWith("/runs") && path.startsWith("/v1/agents/")) {
        const id = decodeURIComponent(path.slice("/v1/agents/".length, -"/runs".length));
        const payload = body as { prompt?: { text?: string } };
        latestAgentId = id;
        latestRunId = `run-vm-woken-${++runCounter}`;
        agentStatus = "ACTIVE";
        activeRunStatus = "RUNNING";
        // Find existing host for this agent if already in remoteFiles, else default
        let existingHost: string | undefined;
        for (const [hostIp, fMap] of remoteFiles.entries()) {
          const pRaw = fMap.get(MOCK_PERSIST_PATH) ?? fMap.get(VM_LEASE_JSON_PATH) ?? "";
          if (pRaw.includes(`"agentId":"${id}"`)) {
            existingHost = hostIp;
            break;
          }
        }
        // Ensure peer is online after thaw if it exists in peers
        const matchingPeer = peers.find((p) => (existingHost && p.ip === existingHost) || p.ip === "100.88.1.9");
        if (matchingPeer && !matchingPeer.online) {
          const idx = peers.indexOf(matchingPeer);
          peers[idx] = { ...matchingPeer, online: true };
        }
        const chosenHost = nextWakeHostOverride ?? existingHost;
        if (nextWakeHostOverride) {
          if (!peers.some((p) => p.ip === nextWakeHostOverride)) {
            peers.push({ ip: nextWakeHostOverride, hostName: "cursor-cloud-rejoined", online: true, tags: ["tag:cursor-cloud"] });
          }
          nextWakeHostOverride = undefined;
        }
        extractNonceAndSeedVm(payload.prompt?.text ?? "", chosenHost);
        return { run: { id: latestRunId, agentId: latestAgentId, status: activeRunStatus } };
      }
      if (method === "GET" && path.startsWith("/v1/agents/") && !path.slice("/v1/agents/".length).includes("/")) {
        const reqId = decodeURIComponent(path.slice("/v1/agents/".length));
        return {
          id: reqId,
          status: agentStatus,
          latestRunId: reqId === "bc-existing-vm" && latestAgentId !== "bc-existing-vm" ? "run-unrelated-coding-task" : latestRunId,
          env: { type: "cloud", name: "common" },
          repos: [],
        };
      }
      if (method === "GET" && path.includes("/runs/") && !path.endsWith("/stream")) {
        const [, rest = ""] = path.split("/v1/agents/");
        const [agPart = "", runPart = ""] = rest.split("/runs/");
        const agId = decodeURIComponent(agPart);
        const rId = decodeURIComponent(runPart);
        return {
          id: rId,
          agentId: agId,
          status: activeRunStatus,
          ...(activeRunCreatedAt ? { createdAt: activeRunCreatedAt } : {}),
          result: activeRunStatus === "FINISHED" ? "VM lease released." : null,
        };
      }
      if (method === "POST" && path.endsWith("/cancel") && path.includes("/runs/")) {
        const [, rest = ""] = path.split("/runs/");
        const rId = decodeURIComponent(rest.slice(0, -"/cancel".length));
        activeRunStatus = "CANCELLED";
        agentStatus = "IDLE";
        return { id: rId };
      }
      if (method === "GET" && path.includes("/usage")) {
        return {
          totalUsage: { inputTokens: 800, outputTokens: 120, totalTokens: 920 },
          cost: { rawCostCents: 0.42, chargedCents: 0 },
        };
      }
      if (method === "GET" && path.endsWith("/artifacts")) {
        return { items: [{ path: "artifacts/cursor-use-lease.json", sizeBytes: 128 }] };
      }
      if (method === "GET" && path.includes("/artifacts/download")) {
        return { url: "https://cloud-agent-artifacts.s3.amazonaws.com/lease.json" };
      }
      throw new Error(`Unexpected API call: ${method} ${path}`);
    }),
    events: () => {
      if (options.emptySseEvents) {
        return Stream.empty;
      }
      const hostIp = options.sseReadyHostOverride !== undefined
        ? options.sseReadyHostOverride
        : (latestSeededHost ?? (options.sshReachable === false ? "" : "100.88.1.9"));
      const readyLine = `CURSOR_USE_VM_READY ${JSON.stringify({
        version: 1,
        nonce: latestNonce,
        agentId: latestAgentId,
        host: hostIp,
        hostname: "cursor-cloud-vm01",
        user: expectedRemoteUser,
        startedAtEpoch: nowEpoch,
        expiresAtEpoch: nowEpoch + 1800,
        ttlSeconds: 1800,
      })}`;
      return Stream.fromIterable([
        { event: "tool_call", id: "ev-1", data: { output: readyLine } },
      ]);
    },
  };

  const transport: typeof VmTransport.Service = {
    tailscalePeers: () => Effect.sync(() => {
      tailscalePeerCalls++;
      return peers;
    }),
    hasLocalBinary: (bin) => Effect.succeed(bin === "rsync" ? (options.localHasRsync ?? true) : true),
    sshExec: ({ host, user, remoteCommand, disableMux, stdin }) => Effect.gen(function* () {
      sshCalls.push({ host, user, remoteCommand, disableMux, stdin });
      if (transientBlackoutProbesRemaining > 0) {
        transientBlackoutProbesRemaining--;
        return { exitCode: 255, stdout: "", stderr: "Transient path drop" };
      }
      if (!disableMux && staleMuxMode === "exit255") {
        return { exitCode: 255, stdout: "", stderr: "mux_client_request_session: read from master failed: Broken pipe" };
      }
      if (!disableMux && staleMuxMode === "timeout") {
        return yield* Effect.fail(new Fault({ code: "WAIT_TIMEOUT", message: "Local command execution timed out." }));
      }
      if (!sshReachableState || options.unreachableHosts?.includes(host)) {
        return { exitCode: 255, stdout: "", stderr: "Connection timed out" };
      }
      if (options.vmRemoteUser && user !== options.vmRemoteUser) {
        return { exitCode: 255, stdout: "", stderr: options.vmRemoteUserRejectStderr ?? `${user}@${host}: Permission denied (publickey).` };
      }
      const files = ensureHostFiles(host);
      // Probe script (v0.5.0 dual-file format or legacy v0.4.0 fallback)
      if (remoteCommand.includes("---CURSOR_USE_LEASE_JSON---") || remoteCommand.includes("---JSON---")) {
        const exp = files.get(VM_LEASE_EXPIRES_PATH) ?? "";
        const json = files.get(VM_LEASE_JSON_PATH) ?? "{}";
        const persistJson = files.get(MOCK_PERSIST_PATH) ?? "{}";
        const hasRsync = (options.remoteHasRsync ?? true) ? "1" : "0";
        if (options.legacyProbeFormat) {
          return {
            exitCode: 0,
            stdout: `NOW=${nowEpoch}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\nEXP=${exp}\n---JSON---\n${json}\n`,
            stderr: "",
          };
        }
        return {
          exitCode: 0,
          stdout: `NOW=${nowEpoch}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\nEXP=${exp}\n---JSON---\n${json}\n---CURSOR_USE_PERSIST_JSON---\n${persistJson}\n`,
          stderr: "",
        };
      }
      // Stamp lease script
      if (remoteCommand.includes("base64 -d") && remoteCommand.includes(VM_LEASE_JSON_PATH)) {
        const nonceCheck = remoteCommand.match(/grep -Fq '"nonce":"([A-Za-z0-9-]+)"'/);
        if (nonceCheck?.[1]) {
          const existingJson = files.get(VM_LEASE_JSON_PATH) ?? "";
          if (!existingJson.includes(`"nonce":"${nonceCheck[1]}"`)) {
            return { exitCode: 3, stdout: "", stderr: "Nonce mismatch" };
          }
        }
        const ttlMatch = remoteCommand.match(/EXP=\$\(\(NOW \+ (\d+)\)\)/);
        const ttl = ttlMatch ? Number(ttlMatch[1]) : 1800;
        const exp = nowEpoch + ttl;
        const b64Match = remoteCommand.match(/printf %s ([A-Za-z0-9+/=]+) \| base64 -d/);
        const parsedBase = b64Match?.[1]
          ? JSON.parse(Buffer.from(b64Match[1], "base64").toString("utf8")) as Record<string, unknown>
          : {};
        const startedMatch = remoteCommand.match(/\\"startedAtEpoch\\":(\d+|\$NOW)/);
        const stampedStartedAt = startedMatch?.[1] && startedMatch[1] !== "$NOW"
          ? Number(startedMatch[1])
          : nowEpoch;
        const fullJson = JSON.stringify({
          ...parsedBase,
          hostname: "cursor-cloud-vm01",
          startedAtEpoch: stampedStartedAt,
          expiresAtEpoch: exp,
        });
        files.set(VM_LEASE_EXPIRES_PATH, String(exp));
        files.set(VM_LEASE_JSON_PATH, fullJson);
        files.set(MOCK_PERSIST_PATH, fullJson);
        const hasRsync = (options.remoteHasRsync ?? true) ? "1" : "0";
        return {
          exitCode: 0,
          stdout: `NOW=${nowEpoch}\nEXP=${exp}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\n`,
          stderr: "",
        };
      }
      // Sliding lease bump
      if (remoteCommand.includes("CAND=$((NOW +")) {
        if (!files.has(VM_LEASE_EXPIRES_PATH)) {
          return { exitCode: 2, stdout: "", stderr: "" };
        }
        const cur = Number(files.get(VM_LEASE_EXPIRES_PATH) ?? "0");
        if (!(cur > nowEpoch)) {
          return { exitCode: 2, stdout: "", stderr: "" };
        }
        const minMatch = remoteCommand.match(/CAND=\$\(\(NOW \+ (\d+)\)\)/);
        const cand = nowEpoch + (minMatch ? Number(minMatch[1]) : 600);
        if (cand > cur) files.set(VM_LEASE_EXPIRES_PATH, String(cand));
        return { exitCode: 0, stdout: "", stderr: "" };
      }
      // Remove lease file + stamp idleSinceEpoch (vm down / vm exec --release / epoch rollover)
      if (remoteCommand.includes(`rm -f ${VM_LEASE_EXPIRES_PATH}`)) {
        files.delete(VM_LEASE_EXPIRES_PATH);
        const b64Match = remoteCommand.match(/printf %s ([A-Za-z0-9+/=]+) \| base64 -d/);
        if (b64Match?.[1]) {
          const parsedBase = JSON.parse(Buffer.from(b64Match[1], "base64").toString("utf8")) as Record<string, unknown>;
          const persistPayload = JSON.stringify({
            ...parsedBase,
            startedAtEpoch: typeof parsedBase.startedAtEpoch === "number" ? parsedBase.startedAtEpoch : nowEpoch,
            idleSinceEpoch: nowEpoch,
          });
          files.set(MOCK_PERSIST_PATH, persistPayload);
        }
        activeRunStatus = "FINISHED";
        agentStatus = "IDLE";
        return { exitCode: 0, stdout: "", stderr: "" };
      }
      // Generic user command in vmExec
      if (remoteCommand.includes("exit 7")) {
        return { exitCode: 7, stdout: "partial", stderr: "boom" };
      }
      if (remoteCommand.includes("cat-stdin")) {
        const stdinText = stdin ? new TextDecoder().decode(stdin) : "";
        return { exitCode: 0, stdout: `stdin[${stdin?.byteLength ?? 0}]:${stdinText}`, stderr: "" };
      }
      if (remoteCommand.includes("start_new_session=True") || remoteCommand.includes("CURSOR_USE_DETACHED_PID=")) {
        return { exitCode: 0, stdout: "4242\n", stderr: "" };
      }
      return { exitCode: 0, stdout: `ran:${remoteCommand}\n`, stderr: "" };
    }),
    sshInteractive: () => Effect.succeed(0),
    rsyncTransfer: (req) => Effect.sync(() => {
      rsyncCalls.push(req);
      const queued = rsyncExitQueue.shift();
      if (queued) {
        return { exitCode: queued.exitCode, stdout: "", stderr: queued.stderr ?? "" };
      }
      return { exitCode: 0, stdout: "", stderr: "" };
    }),
    scpTransfer: (req) => Effect.sync(() => {
      scpCalls.push(req);
      return { exitCode: 0, stdout: "", stderr: "" };
    }),
    isInteractiveTty: () => Boolean(options.interactiveTty),
  };

  const downloader: typeof ArtifactDownloader.Service = {
    download: (_url, output) => Effect.sync(() => {
      writeFileSync(output, '{"version":1}\n');
      return {
        output,
        bytes: 14,
        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      };
    }),
  };

  const currentSimMillis = () => nowEpoch * 1000 + Math.max(0, Date.now() - anchorWallMs);
  const clockLayer = Layer.effect(
    Clock.Clock,
    Effect.map(Clock.Clock, (baseClock): typeof Clock.Clock.Service => ({
      currentTimeMillisUnsafe: currentSimMillis,
      currentTimeNanosUnsafe: () => BigInt(currentSimMillis()) * 1_000_000n,
      monotonicTimeNanosUnsafe: () => BigInt(currentSimMillis()) * 1_000_000n,
      currentTimeMillis: Effect.sync(currentSimMillis),
      currentTimeNanos: Effect.sync(() => BigInt(currentSimMillis()) * 1_000_000n),
      monotonicTimeNanos: Effect.sync(() => BigInt(currentSimMillis()) * 1_000_000n),
      sleep: (duration) => baseClock.sleep(duration),
    })),
  );

  const layer = Layer.mergeAll(
    Layer.succeed(CursorApi, api),
    Layer.succeed(ReceiptStore, store),
    Layer.succeed(VmTransport, transport),
    Layer.succeed(ArtifactDownloader, downloader),
    clockLayer,
  );

  const run = <A, E>(eff: Effect.Effect<A, E, CursorApi | ReceiptStore | VmTransport | ArtifactDownloader>) => {
    const prevHome = process.env.HOME;
    const prevKey = process.env.CURSOR_API_KEY;
    process.env.HOME = home;
    process.env.CURSOR_API_KEY = "test-key";
    return Effect.runPromise(eff.pipe(Effect.provide(layer))).finally(() => {
      if (prevHome === undefined) delete process.env.HOME; else process.env.HOME = prevHome;
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY; else process.env.CURSOR_API_KEY = prevKey;
    });
  };

  const runVirtual = <A, E>(
    eff: Effect.Effect<A, E, CursorApi | ReceiptStore | VmTransport | ArtifactDownloader>,
    stepMs = 500,
  ) => {
    const prevHome = process.env.HOME;
    const prevKey = process.env.CURSOR_API_KEY;
    process.env.HOME = home;
    process.env.CURSOR_API_KEY = "test-key";
    const driven = driveWithTestClock(eff, {
      initialTimeMs: nowEpoch * 1000,
      stepMs,
      onStep: (virtualNowMs) => {
        nowEpoch = Math.floor(virtualNowMs / 1000);
      },
    }).pipe(Effect.provide(layer));
    return Effect.runPromise(driven).finally(() => {
      if (prevHome === undefined) delete process.env.HOME; else process.env.HOME = prevHome;
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY; else process.env.CURSOR_API_KEY = prevKey;
    });
  };

  return {
    home,
    stateDir,
    store,
    peers,
    remoteFiles,
    ensureHostFiles,
    apiCalls,
    sshCalls,
    rsyncCalls,
    scpCalls,
    getTailscalePeerCalls: () => tailscalePeerCalls,
    getNowEpoch: () => nowEpoch,
    setNowEpoch: (v: number) => {
      nowEpoch = v;
      anchorWallMs = Date.now();
    },
    setActiveRunStatus: (s: string) => { activeRunStatus = s; },
    setActiveRunCreatedAt: (iso: string | undefined) => { activeRunCreatedAt = iso; },
    setNextWakeHostOverride: (ip: string | undefined) => { nextWakeHostOverride = ip; },
    setAgentStatus: (s: string) => { agentStatus = s; },
    setStaleMuxMode: (m: "off" | "exit255" | "timeout") => { staleMuxMode = m; },
    setSshReachable: (v: boolean) => { sshReachableState = v; },
    setTransientBlackoutProbes: (n: number) => { transientBlackoutProbesRemaining = n; },
    enqueueRsyncResult: (res: { exitCode: number; stderr?: string }) => { rsyncExitQueue.push(res); },
    getLatestIds: () => ({ agentId: latestAgentId, runId: latestRunId }),
    run,
    runVirtual,
  };
}

test("vm up launches with @flash default, stamps Tailscale SSH lease, hot-extends at 0 tokens, and shuts down cleanly", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-vm-cfg-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    modelRoles: {
      worker: ["grok-4.7:high"],
      flash: ["deepseek-v41-flash-1017:max"],
    },
    vm: {
      tailscaleTag: "tag:cursor-cloud",
      defaultTtlSeconds: 1800,
      sshUser: "ubuntu",
    },
  }));
  const h = makeMockVmHarness({
    home,
    peers: [{
      ip: "100.88.1.9",
      hostName: "cursor-cloud-vm01",
      online: true,
      tags: ["tag:cursor-cloud"],
    }],
  });

  const upRes = await h.run(vmUp({ env: "common", requestId: "vm-e2e-req-1" }));
  expect(upRes).toMatchObject({
    mode: "launched",
    requestId: "vm-e2e-req-1",
    resolvedModel: "deepseek-v41-flash-1017",
    transport: "ssh",
    syncDriver: "rsync",
    host: "100.88.1.9",
    ttlSeconds: 1800,
  });
  if ("dryRun" in upRes) throw new Error("Expected live launch");

  // Stateless vm list discovers the live VM, remaining TTL, and LOCKED freeze prediction
  h.setNowEpoch(1_800_000_300);
  const listed = await h.run(listVms());
  expect(listed.leasedCount).toBe(1);
  expect(listed.items[0]).toMatchObject({
    host: "100.88.1.9",
    leased: true,
    remainingSeconds: 1500,
    runAgeSeconds: 300,
    freezeStage: "LOCKED",
    freezeConfidence: "low",
    estimatedFreezeInSeconds: 2400,
    pinned: false,
    agentId: upRes.agentId,
    requestId: "vm-e2e-req-1",
    syncDriver: "rsync",
  });

  // Zero-ID vm exec auto-selects the sole online tagged VM and burns 0 tokens
  const postCountBeforeExec = h.apiCalls.filter((c) => c.method === "POST").length;
  const execRes = await h.run(vmExec({ argv: ["uname", "-a"], cwd: "/workspace" }));
  expect(execRes).toMatchObject({
    agentId: upRes.agentId,
    host: "100.88.1.9",
    exitCode: 0,
    tokensBurned: 0,
    released: false,
  });
  expect(execRes.stdout).toContain("bash -lc");
  expect(execRes.stdout).toContain("/workspace");

  // Zero-ID vm push and vm pull use rsync when both sides have rsync
  const pushRes = await h.run(vmSync({ direction: "push", source: "report:2026.txt", destination: "/tmp/report.txt" }));
  expect(pushRes).toMatchObject({ direction: "push", driver: "rsync", host: "100.88.1.9", tokensBurned: 0 });
  expect(h.rsyncCalls[0]).toMatchObject({ source: "./report:2026.txt", destination: "ubuntu@100.88.1.9:/tmp/report.txt" });

  const pullRes = await h.run(vmSync({ direction: "pull", source: "/tmp/out.json", destination: "./out.json" }));
  expect(pullRes).toMatchObject({ direction: "pull", driver: "rsync", host: "100.88.1.9" });

  // Zero-ID vm up --ttl 3600 hot-extends over SSH with 0 API POSTs, 0 tokens, and preserves startedAtEpoch!
  const extended = await h.run(vmUp({ ttlSeconds: 3600 }));
  expect(extended).toMatchObject({
    mode: "extended",
    tokensBurned: 0,
    host: "100.88.1.9",
    ttlSeconds: 3600,
    remainingSeconds: 3600,
  });
  expect(h.apiCalls.filter((c) => c.method === "POST").length).toBe(postCountBeforeExec);

  // vm ssh returns metadata in non-interactive mode
  const sshMeta = await h.run(vmSsh({}));
  expect(sshMeta).toMatchObject({
    interactiveSessionRan: false,
    target: "ubuntu@100.88.1.9",
    leased: true,
  });

  // vm down removes lease file over SSH, stamps idleSinceEpoch, pulls S3 artifacts, records telemetry, and archives!
  const artifactsDir = mkdtempSync(join(tmpdir(), "cursor-use-vm-art-"));
  const downRes = await h.run(vmDown({ pullArtifactsDir: artifactsDir, archive: true }));
  expect(downRes).toMatchObject({
    released: true,
    releaseMethod: "ssh-lease-file",
    agentId: upRes.agentId,
    terminalStatus: "FINISHED",
    archived: true,
  });
  expect(downRes.downloadedArtifacts).toHaveLength(1);
  expect(readFileSync(downRes.downloadedArtifacts[0]!.output, "utf8")).toContain('"version":1');

  // After vm down removed .expires and stamped idleSinceEpoch=1800000300, vm list reports HOT_IDLE (900s left)
  const afterDownList = await h.run(listVms());
  expect(afterDownList.leasedCount).toBe(0);
  expect(afterDownList.items[0]).toMatchObject({
    leased: false,
    remainingSeconds: 0,
    idleSinceEpoch: 1_800_000_300,
    freezeStage: "HOT_IDLE",
    freezeConfidence: "high",
    estimatedFreezeInSeconds: 900,
  });
});

test("vm up degrades gracefully to control-plane-only when Tailscale/SSH is unavailable, and vm pull falls back to S3 artifacts", async () => {
  const h = makeMockVmHarness({ sshReachable: false });
  const launched = await h.run(vmUp({ scratch: true, requestId: "no-ts-user-1" }));
  expect(launched).toMatchObject({
    mode: "launched",
    transport: "control-plane-only",
    syncDriver: "artifacts",
  });
  if ("dryRun" in launched) throw new Error("Expected live launch");

  const outDir = mkdtempSync(join(tmpdir(), "cursor-use-cp-pull-"));
  const targetFile = join(outDir, "lease.json");
  const pulled = await h.run(vmSync({
    direction: "pull",
    agentId: launched.agentId,
    source: "/opt/cursor/artifacts/cursor-use-lease.json",
    destination: targetFile,
  }));
  expect(pulled).toMatchObject({ direction: "pull", driver: "artifacts", agentId: launched.agentId });

  let busyErr: unknown;
  try { await h.run(vmUp({ agentId: launched.agentId, ttlSeconds: 3600 })); } catch (e) { busyErr = e; }
  expect(busyErr).toMatchObject({ code: "CONFLICT", providerCode: "agent_busy" });
});

test("zero-ID vm resolution fails closed on 0 VMs or >=2 ambiguous VMs, and wakes archived/frozen VMs via follow-up", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-vm-ambig-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    vm: { tailscaleTag: "tag:cursor-cloud" },
  }));
  const h = makeMockVmHarness({
    home,
    remoteHasRsync: false,
    initialAgentStatus: "ARCHIVED",
    unreachableHosts: ["100.88.1.10"],
  });

  let zeroError: unknown;
  try { await h.run(vmExec({ argv: ["true"] })); } catch (err) { zeroError = err; }
  expect(zeroError).toMatchObject({ code: "NOT_FOUND", nextStep: "run-vm-up" });

  for (const ip of ["100.88.1.10", "100.88.1.11"]) {
    h.peers.push({ ip, hostName: `vm-${ip}`, online: true, tags: ["tag:cursor-cloud"] });
    h.ensureHostFiles(ip).set(VM_LEASE_EXPIRES_PATH, "1800001800");
    h.ensureHostFiles(ip).set(VM_LEASE_JSON_PATH, JSON.stringify({ version: 1, agentId: `bc-${ip.replace(/\./g, "-")}`, requestId: `req-${ip}` }));
  }
  let ambigError: unknown;
  try { await h.run(vmExec({ argv: ["true"] })); } catch (err) { ambigError = err; }
  expect(ambigError).toMatchObject({ code: "AMBIGUOUS_VM" });

  const synced = await h.run(vmSync({
    direction: "push",
    requestId: "req-100.88.1.11",
    source: "./hello.txt",
    destination: "/tmp/hello.txt",
  }));
  expect(synced).toMatchObject({ driver: "scp", host: "100.88.1.11" });
  expect(h.scpCalls).toHaveLength(1);

  h.peers.push({ ip: "100.88.1.9", hostName: "vm-woken", online: true, tags: ["tag:cursor-cloud"] });
  h.setActiveRunStatus("FINISHED");
  const woken = await h.run(vmUp({ agentId: "bc-existing-vm", ttlSeconds: 900 }));
  expect(woken).toMatchObject({ mode: "woken", agentId: "bc-existing-vm", transport: "ssh", syncDriver: "scp" });
  expect(h.apiCalls.some((c) => c.path === "/v1/agents/bc-existing-vm/unarchive")).toBe(true);
});

test("SSE CURSOR_USE_VM_READY untrusted host outside Tailscale peers is never SSHed or saved, deleteAgent enforces --confirm, and listReceipts filters", async () => {
  expect(normalizeLocalSyncOperand("evil.example:payload")).toBe("./evil.example:payload");
  expect(() => launchBody({
    prompt: "Disallowed --pr + --ref",
    pr: "https://github.com/yoyooyooo/cursor-use/pull/5",
    ref: "feat/vm-command-suite",
  })).toThrow();

  const spoofHarness = makeMockVmHarness({
    sseReadyHostOverride: "198.51.100.77",
    peers: [],
  });
  const spoofLaunch = await spoofHarness.run(vmUp({ scratch: true, requestId: "spoof-host-test" }));
  expect(spoofLaunch).toMatchObject({ mode: "launched", transport: "control-plane-only", syncDriver: "artifacts" });
  expect(spoofHarness.sshCalls).toHaveLength(0);
  const savedSpoofReceipt = await Effect.runPromise(spoofHarness.store.get("spoof-host-test"));
  expect(savedSpoofReceipt.vm?.host).toBeUndefined();

  const siblingHome = mkdtempSync(join(tmpdir(), "cursor-use-vm-sibling-"));
  mkdirSync(join(siblingHome, ".cursor-use"));
  writeFileSync(join(siblingHome, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    vm: { tailscaleTag: "tag:cursor-cloud" },
  }));
  const siblingHarness = makeMockVmHarness({
    home: siblingHome,
    sseReadyHostOverride: "100.88.1.50",
    vmActualHost: "100.88.1.9",
    peers: [
      { ip: "100.88.1.50", hostName: "sibling-vm", online: true, tags: ["tag:cursor-cloud"] },
    ],
  });
  siblingHarness.ensureHostFiles("100.88.1.50").set(VM_LEASE_EXPIRES_PATH, "1800001800");
  siblingHarness.ensureHostFiles("100.88.1.50").set(
    VM_LEASE_JSON_PATH,
    JSON.stringify({ version: 1, nonce: "sibling-other-nonce", agentId: "bc-sibling-victim", requestId: "req-sibling" }),
  );
  const siblingAttempt = await siblingHarness.run(vmUp({ scratch: true, requestId: "spoof-sibling-req" }));
  expect(siblingAttempt).toMatchObject({ transport: "control-plane-only", syncDriver: "artifacts" });
  expect(siblingHarness.ensureHostFiles("100.88.1.50").get(VM_LEASE_JSON_PATH)).toContain("bc-sibling-victim");

  const noRunIdDown = await siblingHarness.run(vmDown({ agentId: "bc-existing-vm" }));
  expect(noRunIdDown).toMatchObject({ released: true, releaseMethod: "already-idle" });
  expect(siblingHarness.apiCalls.some((c) => c.path.endsWith("/cancel"))).toBe(false);

  const h = makeMockVmHarness();
  let unconfirmedErr: unknown;
  try { await h.run(deleteAgent("bc-del-1", false)); } catch (e) { unconfirmedErr = e; }
  expect(unconfirmedErr).toMatchObject({ code: "INVALID_INPUT" });
  const deleted = await h.run(deleteAgent("bc-del-1", true));
  expect(deleted).toMatchObject({ id: "bc-del-1", deleted: true });

  await h.run(vmUp({ scratch: true, requestId: "r-filter-1" }));
  await h.run(vmUp({ scratch: true, requestId: "r-filter-2" }));
  const limited = await h.run(listReceipts({ limit: 1, state: "submitted", operation: "launch" }));
  expect(limited).toHaveLength(1);
  expect(limited[0]?.requestId).toBe("r-filter-2");
});

test("resolveSafeSshMuxArgs enables mux for short 0700 token-safe path and disables for >45-byte, space, %, or long-symlink paths", () => {
  const prev = process.env.CURSOR_USE_STATE_DIR;
  const shortDir = mkdtempSync(join("/tmp", "cu-mux-"));
  const longTarget = mkdtempSync(join("/tmp", "cursor-use-very-long-mux-real-target-dir-"));
  const shortSymlink = `${shortDir}-lnk`;
  try {
    process.env.CURSOR_USE_STATE_DIR = shortDir;
    const okArgs = resolveSafeSshMuxArgs();
    expect(okArgs).toContain("ControlMaster=auto");
    expect(okArgs.some((a) => a.startsWith("ControlPath=") && a.endsWith("/%C"))).toBe(true);

    process.env.CURSOR_USE_STATE_DIR = "/tmp/cu mux space";
    expect(resolveSafeSshMuxArgs()).toEqual([]);

    process.env.CURSOR_USE_STATE_DIR = "/tmp/cu-%t-token";
    expect(resolveSafeSshMuxArgs()).toEqual([]);

    process.env.CURSOR_USE_STATE_DIR = longTarget;
    expect(resolveSafeSshMuxArgs()).toEqual([]);

    symlinkSync(longTarget, shortSymlink);
    process.env.CURSOR_USE_STATE_DIR = shortSymlink;
    expect(resolveSafeSshMuxArgs()).toEqual([]);
  } finally {
    rmSync(shortSymlink, { recursive: true, force: true });
    rmSync(shortDir, { recursive: true, force: true });
    rmSync(longTarget, { recursive: true, force: true });
    if (prev === undefined) delete process.env.CURSOR_USE_STATE_DIR;
    else process.env.CURSOR_USE_STATE_DIR = prev;
  }
});

test("S2: validateVmName, parseVmLabels, persistent ~/.cursor-use-vm.json across IP rotation & /tmp wipe, DUPLICATE/AMBIGUOUS_VM_NAME, --name addressing, and legacy ---JSON--- fallback", async () => {
  expect(await Effect.runPromise(validateVmName("a"))).toBe("a");
  expect(await Effect.runPromise(validateVmName("builder-us.east_01"))).toBe("builder-us.east_01");
  for (const badName of ["", "UpperCase", "-leading", "trailing-", "a".repeat(64), "space name"]) {
    let err: unknown;
    try { await Effect.runPromise(validateVmName(badName)); } catch (e) { err = e; }
    expect(err).toMatchObject({ code: "INVALID_INPUT" });
  }

  const parsedLabels = await Effect.runPromise(parseVmLabels(["role=ci,region=us-east", "svc=svc:llm-gateway/@prod"]));
  expect(parsedLabels).toEqual({ role: "ci", region: "us-east", svc: "svc:llm-gateway/@prod" });
  for (const badLabels of [[""], ["noequals"], ["BadKey=val"], ["key="], ["key=space bad"]]) {
    let err: unknown;
    try { await Effect.runPromise(parseVmLabels(badLabels)); } catch (e) { err = e; }
    expect(err).toMatchObject({ code: "INVALID_INPUT" });
  }

  const prompt = buildVmLeasePrompt({
    ttlSeconds: 3600,
    nonce: "11111111-2222-3333-4444-555555555555",
    vmName: "pool-builder",
    labels: { tier: "us-east", role: "keeper" },
  });
  expect(prompt).toContain("WAITING_FOR_BACKGROUND_WORK");
  expect(prompt).toContain("TIMEOUT_BEHAVIOR_BACKGROUND");
  expect(prompt).toContain("is_background: false");
  expect(prompt).toContain("timeout: 84600000");
  expect(prompt).toContain('"vmName":"pool-builder"');

  const home = mkdtempSync(join(tmpdir(), "cursor-use-s2-home-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800 },
  }));
  const h = makeMockVmHarness({
    home,
    peers: [
      { ip: "100.88.1.9", hostName: "vm-01", online: true, tags: ["tag:cursor-cloud"] },
      { ip: "100.88.1.22", hostName: "vm-02", online: true, tags: ["tag:cursor-cloud"] },
    ],
  });
  // Seed sibling VM on 100.88.1.22 so zero-ID would be ambiguous, forcing --name resolution!
  h.ensureHostFiles("100.88.1.22").set(VM_LEASE_EXPIRES_PATH, "1800003600");
  h.ensureHostFiles("100.88.1.22").set(MOCK_PERSIST_PATH, JSON.stringify({
    version: 1,
    agentId: "bc-sibling-22",
    vmName: "reviewer-vm",
    labels: { role: "review" },
    startedAtEpoch: 1_800_000_000,
  }));

  const launched = await h.run(vmUp({
    env: "common",
    name: "builder-vm",
    labels: ["role=ci,region=iad"],
    requestId: "req-s2-builder",
  }));
  expect(launched).toMatchObject({
    mode: "launched",
    vmName: "builder-vm",
    labels: { role: "ci", region: "iad" },
    host: "100.88.1.9",
  });
  if ("dryRun" in launched) throw new Error("Expected live launch");

  // Launching another VM with duplicate online --name fails closed with DUPLICATE_VM_NAME
  let dupErr: unknown;
  try {
    await h.run(vmUp({ env: "common", name: "builder-vm", requestId: "req-s2-dup" }));
  } catch (e) { dupErr = e; }
  expect(dupErr).toMatchObject({ code: "DUPLICATE_VM_NAME" });

  // Filtering vm list by --name and --label
  const ciOnly = await h.run(listVms({ labels: ["role=ci"] }));
  expect(ciOnly.items).toHaveLength(1);
  expect(ciOnly.items[0]?.vmName).toBe("builder-vm");

  // --name works across exec, push, pull, ssh, hot-extend up, and down even with 2 online VMs!
  const execNamed = await h.run(vmExec({ name: "builder-vm", argv: ["echo", "hi"] }));
  expect(execNamed.host).toBe("100.88.1.9");
  const pushNamed = await h.run(vmSync({ name: "builder-vm", direction: "push", source: "./a.txt", destination: "/tmp/a.txt" }));
  expect(pushNamed).toMatchObject({ host: "100.88.1.9" });
  const pullNamed = await h.run(vmSync({ name: "builder-vm", direction: "pull", source: "/tmp/a.txt", destination: "./b.txt" }));
  expect(pullNamed).toMatchObject({ host: "100.88.1.9" });
  const sshNamed = await h.run(vmSsh({ name: "builder-vm", printOnly: true }));
  expect(sshNamed.host).toBe("100.88.1.9");

  // Simulate Firecracker thaw with Tailscale IP rotation (100.88.1.9 -> 100.88.1.99) AND /tmp wipe on a stateless second machine!
  const persistedJson = h.ensureHostFiles("100.88.1.9").get(MOCK_PERSIST_PATH)!;
  expect(persistedJson).toContain('"vmName":"builder-vm"');
  const statelessHarness = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.99", hostName: "vm-01-thawed", online: true, tags: ["tag:cursor-cloud"] }],
  });
  // Notice: /tmp/cursor-use-lease.json and .expires are ABSENT on 100.88.1.99; ONLY ~/.cursor-use-vm.json survived!
  statelessHarness.ensureHostFiles("100.88.1.99").set(MOCK_PERSIST_PATH, persistedJson);
  const recoveredList = await statelessHarness.run(listVms());
  expect(recoveredList.items).toHaveLength(1);
  expect(recoveredList.items[0]).toMatchObject({
    host: "100.88.1.99",
    agentId: launched.agentId,
    vmName: "builder-vm",
    labels: { role: "ci", region: "iad" },
    leased: false,
    freezeStage: "HOT_IDLE",
  });

  // Two online peers claiming the same vmName fail closed with AMBIGUOUS_VM_NAME
  statelessHarness.peers.push({ ip: "100.88.1.100", hostName: "vm-clone", online: true, tags: ["tag:cursor-cloud"] });
  statelessHarness.ensureHostFiles("100.88.1.100").set(MOCK_PERSIST_PATH, persistedJson);
  let ambigNameErr: unknown;
  try { await statelessHarness.run(vmSsh({ name: "builder-vm", printOnly: true })); } catch (e) { ambigNameErr = e; }
  expect(ambigNameErr).toMatchObject({ code: "AMBIGUOUS_VM_NAME" });

  // Legacy v0.4.0 ---JSON--- probe output still parses cleanly
  const legacyHarness = makeMockVmHarness({
    home,
    legacyProbeFormat: true,
    peers: [{ ip: "100.88.1.77", hostName: "legacy-vm", online: true, tags: ["tag:cursor-cloud"] }],
  });
  legacyHarness.ensureHostFiles("100.88.1.77").set(VM_LEASE_EXPIRES_PATH, "1800001800");
  legacyHarness.ensureHostFiles("100.88.1.77").set(VM_LEASE_JSON_PATH, JSON.stringify({
    version: 1,
    agentId: "bc-legacy-v040",
    startedAtEpoch: 1_800_000_000,
  }));
  const legacyListed = await legacyHarness.run(listVms());
  expect(legacyListed.items[0]).toMatchObject({
    host: "100.88.1.77",
    agentId: "bc-legacy-v040",
    leased: true,
    freezeStage: "LOCKED",
  });
});

test("S2 real /bin/sh (dash) execution: generated lease init, probe, stamp, idle-release, and symlink protection scripts execute cleanly in POSIX sh", async () => {
  const sandboxHome = mkdtempSync(join(tmpdir(), "cu-dash-home-"));
  const tmpLease = join(sandboxHome, "lease.json");
  const tmpExp = join(sandboxHome, "lease.expires");
  const tmpArt = join(sandboxHome, "artifacts", "lease.json");

  const rewritePaths = (script: string) =>
    script
      .replaceAll("/opt/cursor/artifacts/cursor-use-lease.json", tmpArt)
      .replaceAll("/opt/cursor/artifacts", join(sandboxHome, "artifacts"))
      .replaceAll(VM_LEASE_JSON_PATH, tmpLease)
      .replaceAll(VM_LEASE_EXPIRES_PATH, tmpExp);

  const runDash = (shCmd: string, extraEnv: Record<string, string> = {}) => {
    const res = Bun.spawnSync(["/bin/sh", "-c", shCmd], {
      env: { PATH: process.env.PATH ?? "/usr/bin:/bin", HOME: sandboxHome, ...extraEnv },
      stdout: "pipe",
      stderr: "pipe",
    });
    return {
      exitCode: res.exitCode,
      stdout: new TextDecoder().decode(res.stdout),
      stderr: new TextDecoder().decode(res.stderr),
    };
  };

  try {
    // 1. Extract Step 1 bash block from buildVmLeasePrompt and execute it in /bin/sh (dash)!
    const prompt = buildVmLeasePrompt({
      ttlSeconds: 1800,
      nonce: "deadbeef-1234-5678-9abc-def012345678",
      agentId: "bc-dash-test",
      requestId: "req-dash-1",
      environmentName: "common",
      target: "common",
      vmName: "dash-vm",
      labels: { role: "ci", svc: "svc:llm-gateway" },
    });
    const initBlock = prompt.match(/```bash\n([\s\S]*?)\n```/)?.[1];
    expect(initBlock).toBeDefined();
    const initRes = runDash(rewritePaths(initBlock!), { CURSOR_USE_SKIP_HOLD: "1" });
    expect(initRes.exitCode).toBe(0);
    expect(initRes.stdout).toContain("CURSOR_USE_VM_READY ");

    // Also verify the unified hold-and-release tail in /bin/sh when ttl=0 / expires immediately!
    const zeroHoldPrompt = buildVmLeasePrompt({
      ttlSeconds: 0,
      nonce: "deadbeef-1234-5678-9abc-def012345678",
      agentId: "bc-dash-hold",
      vmName: "dash-vm",
    });
    const fullHoldBlock = zeroHoldPrompt.match(/```bash\n([\s\S]*?)\n```/)?.[1]!;
    const fullHoldRes = runDash(
      rewritePaths(fullHoldBlock).replace('if [ "${CURSOR_USE_SKIP_HOLD:-0}" = "1" ] || [ -z "$TS_IP" ]; then exit 0; fi', ""),
    );
    expect(fullHoldRes.exitCode).toBe(0);
    expect(fullHoldRes.stdout).toContain("CURSOR_USE_VM_READY ");
    expect(fullHoldRes.stdout).toContain("CURSOR_USE_VM_RELEASED ");
    // Re-seed active lease via CURSOR_USE_SKIP_HOLD=1 for subsequent probe/stamp tests
    expect(runDash(rewritePaths(initBlock!), { CURSOR_USE_SKIP_HOLD: "1" }).exitCode).toBe(0);

    const persistFile = join(sandboxHome, ".cursor-use-vm.json");
    const parsedPersist = JSON.parse(readFileSync(persistFile, "utf8")) as Record<string, unknown>;
    expect(parsedPersist).toMatchObject({
      version: 1,
      agentId: "bc-dash-test",
      vmName: "dash-vm",
      labels: { role: "ci", svc: "svc:llm-gateway" },
      ttlSeconds: 1800,
    });
    const originalStartedAt = parsedPersist.startedAtEpoch as number;
    expect(typeof originalStartedAt).toBe("number");

    // 2. Capture real remote commands generated by listVms (probe), vmUp (stamp), and vmDown (idle release) and run them in /bin/sh!
    const shHarnessHome = mkdtempSync(join(tmpdir(), "cu-dash-cfg-"));
    mkdirSync(join(shHarnessHome, ".cursor-use"));
    writeFileSync(join(shHarnessHome, ".cursor-use", "config.json"), JSON.stringify({
      version: 2,
      vm: { tailscaleTag: "tag:cursor-cloud" },
    }));
    const stateDir = mkdtempSync(join(tmpdir(), "cu-dash-state-"));
    const store = makeReceiptStore(stateDir);
    const realShTransport: typeof VmTransport.Service = {
      tailscalePeers: () => Effect.succeed([{ ip: "100.88.9.9", hostName: "dash-peer", online: true, tags: ["tag:cursor-cloud"] }]),
      hasLocalBinary: () => Effect.succeed(true),
      sshExec: ({ remoteCommand }) => Effect.sync(() => runDash(rewritePaths(remoteCommand))),
      sshInteractive: () => Effect.succeed(0),
      rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      isInteractiveTty: () => false,
    };
    const noopApi: typeof CursorApi.Service = {
      request: () => Effect.die("No HTTP expected"),
      events: () => Stream.empty,
    };
    const noopDl: typeof ArtifactDownloader.Service = {
      download: () => Effect.die("No download expected"),
    };
    const layer = Layer.mergeAll(
      Layer.succeed(VmTransport, realShTransport),
      Layer.succeed(ReceiptStore, store),
      Layer.succeed(CursorApi, noopApi),
      Layer.succeed(ArtifactDownloader, noopDl),
    );
    const runWithRealSh = <A, E>(eff: Effect.Effect<A, E, VmTransport | ReceiptStore | CursorApi | ArtifactDownloader>) => {
      const prevHome = process.env.HOME;
      const prevKey = process.env.CURSOR_API_KEY;
      process.env.HOME = shHarnessHome;
      delete process.env.CURSOR_API_KEY;
      return Effect.runPromise(eff.pipe(Effect.provide(layer))).finally(() => {
        if (prevHome === undefined) delete process.env.HOME; else process.env.HOME = prevHome;
        if (prevKey !== undefined) process.env.CURSOR_API_KEY = prevKey;
      });
    };

    // Real /bin/sh PROBE_REMOTE_SCRIPT parsed by probePeerOverSsh -> listVms
    const listed1 = await runWithRealSh(listVms());
    expect(listed1.items).toHaveLength(1);
    expect(listed1.items[0]).toMatchObject({
      agentId: "bc-dash-test",
      vmName: "dash-vm",
      labels: { role: "ci", svc: "svc:llm-gateway" },
      leased: true,
      freezeStage: "LOCKED",
    });

    // Real /bin/sh stampVmLeaseOverSsh hot-extension preserves startedAtEpoch & updates TTL to 3600!
    const extended = await runWithRealSh(vmUp({ name: "dash-vm", ttlSeconds: 3600, labels: ["extra=ok"] }));
    expect(extended).toMatchObject({
      mode: "extended",
      ttlSeconds: 3600,
      vmName: "dash-vm",
      labels: { role: "ci", svc: "svc:llm-gateway", extra: "ok" },
    });
    const afterStampPersist = JSON.parse(readFileSync(persistFile, "utf8")) as Record<string, unknown>;
    expect(afterStampPersist.startedAtEpoch).toBe(originalStartedAt);
    expect(afterStampPersist.labels).toEqual({ role: "ci", svc: "svc:llm-gateway", extra: "ok" });

    // Real /bin/sh buildIdleReleaseRemoteCommand via vmDown removes .expires and stamps idleSinceEpoch!
    const downed = await runWithRealSh(vmDown({ name: "dash-vm" }));
    expect(downed).toMatchObject({ released: true, releaseMethod: "ssh-lease-file" });
    const afterDownPersist = JSON.parse(readFileSync(persistFile, "utf8")) as Record<string, unknown>;
    expect(afterDownPersist.vmName).toBe("dash-vm");
    expect(afterDownPersist.startedAtEpoch).toBe(originalStartedAt);
    expect(typeof afterDownPersist.idleSinceEpoch).toBe("number");

    // Wipe /tmp/lease.json completely and verify real /bin/sh probe recovers identity & HOT_IDLE from ~/.cursor-use-vm.json!
    rmSync(tmpLease, { force: true });
    const listedAfterWipe = await runWithRealSh(listVms());
    expect(listedAfterWipe.items[0]).toMatchObject({
      agentId: "bc-dash-test",
      vmName: "dash-vm",
      leased: false,
      freezeStage: "HOT_IDLE",
    });

    // Symlink attack on ~/.cursor-use-vm.json fails closed with exit 4 instead of overwriting target!
    const victimFile = join(sandboxHome, "victim.txt");
    writeFileSync(victimFile, "DO_NOT_OVERWRITE");
    rmSync(persistFile, { force: true });
    symlinkSync(victimFile, persistFile);
    const symlinkInit = runDash(rewritePaths(initBlock!));
    expect(symlinkInit.exitCode).toBe(4);
    expect(readFileSync(victimFile, "utf8")).toBe("DO_NOT_OVERWRITE");
    const leftoverTmp = Array.from(new Bun.Glob("*.tmp.*").scanSync({ cwd: sandboxHome, dot: true }));
    expect(leftoverTmp).toEqual([]);
  } finally {
    rmSync(sandboxHome, { recursive: true, force: true });
  }
});

test("S3 US-08: computeVmFreezePrediction deterministically classifies all 4 tiers across TTL, 24h hard cap, hot-idle window, and offline state", () => {
  expect(VM_HOT_IDLE_WINDOW_SECONDS).toBe(900);
  expect(VM_MAX_RUN_HARD_TIMEOUT_SECONDS).toBe(86_400);
  expect(VM_LEASE_EXPIRING_THRESHOLD_SECONDS).toBe(600);
  expect(VM_FREEZE_IMMINENT_THRESHOLD_SECONDS).toBe(300);

  const t0 = 1_800_000_000;

  // 1. LOCKED (low): 1800s left on lease, young run (100s old) -> effectiveLockRemaining=1800, freeze in 2700s
  const locked = computeVmFreezePrediction({
    nowEpoch: t0 + 100,
    online: true,
    sshReachable: true,
    startedAtEpoch: t0,
    leaseExpiresEpoch: t0 + 1900,
  });
  expect(locked).toEqual({
    runAgeSeconds: 100,
    freezeStage: "LOCKED",
    freezeConfidence: "low",
    estimatedFreezeInSeconds: 2700,
    estimatedFreezeAt: new Date((t0 + 1900 + 900) * 1000).toISOString(),
  });

  // 2a. LEASE_EXPIRING (medium) via TTL proximity: 450s left on lease (<= 600s)
  const expiringByTtl = computeVmFreezePrediction({
    nowEpoch: t0 + 1350,
    online: true,
    sshReachable: true,
    startedAtEpoch: t0,
    leaseExpiresEpoch: t0 + 1800,
  });
  expect(expiringByTtl).toMatchObject({
    runAgeSeconds: 1350,
    freezeStage: "LEASE_EXPIRING",
    freezeConfidence: "medium",
    estimatedFreezeInSeconds: 450 + 900,
  });

  // 2b. LEASE_EXPIRING (medium) via 23h55m (86100s) 24h hard-cap proximity even with 3600s left on .expires!
  const expiringByHardCap = computeVmFreezePrediction({
    nowEpoch: t0 + 86_100,
    online: true,
    sshReachable: true,
    startedAtEpoch: t0,
    leaseExpiresEpoch: t0 + 86_100 + 3600,
  });
  expect(expiringByHardCap).toMatchObject({
    runAgeSeconds: 86_100,
    freezeStage: "LEASE_EXPIRING",
    freezeConfidence: "medium",
    estimatedFreezeInSeconds: 300 + 900,
  });

  // 3a. HOT_IDLE (high): lease released 200s ago -> 700s remaining (> 300s) before 15m Firecracker freeze
  const hotIdle = computeVmFreezePrediction({
    nowEpoch: t0 + 1200,
    online: true,
    sshReachable: true,
    startedAtEpoch: t0,
    idleSinceEpoch: t0 + 1000,
  });
  expect(hotIdle).toMatchObject({
    runAgeSeconds: 1200,
    freezeStage: "HOT_IDLE",
    freezeConfidence: "high",
    estimatedFreezeInSeconds: 700,
  });

  // 3b. HOT_IDLE (high) on bare online VM with no known idle anchor -> defaults to 900s window
  const bareOnline = computeVmFreezePrediction({
    nowEpoch: t0,
    online: true,
    sshReachable: true,
  });
  expect(bareOnline).toEqual({
    runAgeSeconds: undefined,
    freezeStage: "HOT_IDLE",
    freezeConfidence: "high",
    estimatedFreezeInSeconds: 900,
    estimatedFreezeAt: new Date((t0 + 900) * 1000).toISOString(),
  });

  // 4a. FREEZE_IMMINENT (critical): idle 650s ago -> 250s remaining (<= 300s)
  const imminent = computeVmFreezePrediction({
    nowEpoch: t0 + 1650,
    online: true,
    sshReachable: true,
    startedAtEpoch: t0,
    idleSinceEpoch: t0 + 1000,
  });
  expect(imminent).toMatchObject({
    runAgeSeconds: 1650,
    freezeStage: "FREEZE_IMMINENT",
    freezeConfidence: "critical",
    estimatedFreezeInSeconds: 250,
  });

  // 4b. FREEZE_IMMINENT (critical) when offline -> estimatedFreezeInSeconds = 0
  const offline = computeVmFreezePrediction({
    nowEpoch: t0 + 2000,
    online: false,
    sshReachable: false,
    startedAtEpoch: t0,
  });
  expect(offline).toEqual({
    runAgeSeconds: 2000,
    freezeStage: "FREEZE_IMMINENT",
    freezeConfidence: "critical",
    estimatedFreezeInSeconds: 0,
  });
});

test("S3 US-09 & US-10: vm pin/unpin, 0-pin fast short-circuit, 0-token hot extend, 23.5h seamless Epoch Rollover, HOT_IDLE/frozen wake, max-hours expiry, and archive/delete auto-unpin", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-s3-keeper-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    modelRoles: { flash: ["deepseek-v41-flash-1017:max"] },
    vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800, sshUser: "ubuntu" },
  }));
  const h = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.9", hostName: "keeper-vm01", online: true, tags: ["tag:cursor-cloud"] }],
  });

  // 1. 0-Pin Fast Short-Circuit: 0 tailscalePeers(), 0 sshExec(), 0 Cursor API calls!
  const emptyTick = await h.run(vmReconcile());
  expect(emptyTick).toEqual({
    activePinCount: 0,
    reconciledCount: 0,
    extendedCount: 0,
    rolledOverCount: 0,
    wokenCount: 0,
    expiredPinCount: 0,
    failedCount: 0,
    items: [],
  });
  expect(h.getTailscalePeerCalls()).toBe(0);
  expect(h.sshCalls).toHaveLength(0);
  expect(h.apiCalls).toHaveLength(0);

  // Launch named VM at t = 1_800_000_000 with TTL 1800
  const t0 = 1_800_000_000;
  h.setNowEpoch(t0);
  const up = await h.run(vmUp({
    env: "common",
    name: "keeper-main",
    labels: ["tier=us-east", "gateway=svc:llm-gateway"],
    ttlSeconds: 1800,
    requestId: "req-keeper-1",
  }));
  if ("dryRun" in up || !("agentId" in up) || typeof up.agentId !== "string") throw new Error("Expected live launch with agentId");
  const agentId: string = up.agentId;

  // 2. Advance to t0 + 1400 (remainingSeconds = 400 < 600 -> LEASE_EXPIRING) and run vmPin!
  // vmPin must immediately 0-token hot-extend over SSH to ttlSeconds=3600!
  h.setNowEpoch(t0 + 1400);
  const apiBeforePin = h.apiCalls.length;
  const pinnedRes = await h.run(vmPin({
    name: "keeper-main",
    ttlSeconds: 3600,
    maxHours: 72,
    rolloverAfterSeconds: 84_600,
  }));
  expect(h.apiCalls.length).toBe(apiBeforePin);
  expect(pinnedRes).toMatchObject({
    hotExtended: true,
    tokensBurned: 0,
    expiresAtEpoch: t0 + 1400 + 3600,
    remainingSeconds: 3600,
    pin: {
      agentId,
      vmName: "keeper-main",
      ttlSeconds: 3600,
      maxHours: 72,
      rolloverAfterSeconds: 84_600,
      status: "active",
    },
  });

  // vm list now reports pinned: true and LOCKED
  const listedPinned = await h.run(listVms());
  expect(listedPinned.items[0]).toMatchObject({
    agentId,
    vmName: "keeper-main",
    pinned: true,
    freezeStage: "LOCKED",
    remainingSeconds: 3600,
  });

  // 3. Healthy No-Op tick at t0 + 2000 (remainingSeconds = 3000 > extendBelow 1800, runAge = 2000 < 84600):
  // Zero SSH stamp calls and zero Cursor API calls!
  h.setNowEpoch(t0 + 2000);
  const apiBeforeHealthy = h.apiCalls.length;
  const healthyTick = await h.run(vmReconcile());
  expect(healthyTick).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    extendedCount: 0,
    rolledOverCount: 0,
    wokenCount: 0,
    expiredPinCount: 0,
    failedCount: 0,
    items: [{
      agentId,
      vmName: "keeper-main",
      action: "healthy",
      freezeStage: "LOCKED",
      runAgeSeconds: 2000,
    }],
  });
  expect(h.apiCalls.length).toBe(apiBeforeHealthy);

  // 4. 0-Token SSH Hot-Extension tick at t0 + 3500 (remainingSeconds = 1500 <= extendBelow 1800):
  // Extends lease to +3600 with ZERO Cursor API calls and preserves startedAtEpoch = t0!
  h.setNowEpoch(t0 + 3500);
  const apiBeforeExtend = h.apiCalls.length;
  const extendTick = await h.run(vmReconcile());
  expect(h.apiCalls.length).toBe(apiBeforeExtend);
  expect(extendTick).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    extendedCount: 1,
    rolledOverCount: 0,
    wokenCount: 0,
    failedCount: 0,
    items: [{
      agentId,
      vmName: "keeper-main",
      action: "extended",
      freezeStage: "LOCKED",
      runAgeSeconds: 3500,
      expiresAtEpoch: t0 + 3500 + 3600,
    }],
  });
  const persistAfterExtend = JSON.parse(h.ensureHostFiles("100.88.1.9").get(MOCK_PERSIST_PATH)!) as Record<string, unknown>;
  expect(persistAfterExtend.startedAtEpoch).toBe(t0);

  // 5. Seamless 23.5h Epoch Rollover at t0 + 84_650 (runAgeSeconds = 84650 >= 84600)!
  // Keep lease non-expired prior to rollover so it hits rollover specifically
  const tRoll = t0 + 84_650;
  h.ensureHostFiles("100.88.1.9").set(VM_LEASE_EXPIRES_PATH, String(tRoll + 2400));
  h.setNowEpoch(tRoll);
  const sshCountBeforeRoll = h.sshCalls.length;
  const rollTick = await h.run(vmReconcile());
  expect(rollTick).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    extendedCount: 0,
    rolledOverCount: 1,
    wokenCount: 0,
    expiredPinCount: 0,
    failedCount: 0,
    items: [{
      agentId,
      vmName: "keeper-main",
      action: "rolled-over",
      freezeStage: "LOCKED",
      runAgeSeconds: 0,
      expiresAtEpoch: tRoll + 3600,
    }],
  });
  // Verify SSH removed .expires (Step 4a), followUp POST /runs executed (Step 4c), and startedAtEpoch reset to tRoll (Step 4d)!
  const rollSshCmds = h.sshCalls.slice(sshCountBeforeRoll).map((c) => c.remoteCommand);
  expect(rollSshCmds.some((cmd) => cmd.includes(`rm -f ${VM_LEASE_EXPIRES_PATH}`))).toBe(true);
  expect(h.apiCalls.some((c) => c.method === "POST" && c.path === `/v1/agents/${agentId}/runs`)).toBe(true);
  const persistAfterRoll = JSON.parse(h.ensureHostFiles("100.88.1.9").get(MOCK_PERSIST_PATH)!) as Record<string, unknown>;
  expect(persistAfterRoll.startedAtEpoch).toBe(tRoll);
  expect(persistAfterRoll.vmName).toBe("keeper-main");
  const updatedPin = await Effect.runPromise(h.store.getPin(agentId));
  expect(updatedPin?.rolloverCount).toBe(1);
  expect(updatedPin?.lastAction).toBe("rolled-over");

  // 6a. HOT_IDLE with agent.status === "RUNNING" re-locks via 0-token SSH hot-extend without follow-up POST!
  const tIdleRun = tRoll + 4000;
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("RUNNING");
  h.setActiveRunStatus("WAITING_FOR_BACKGROUND_WORK");
  h.setNowEpoch(tIdleRun);
  const postBeforeIdleRunning = h.apiCalls.filter((c) => c.method === "POST").length;
  const hotIdleRunningTick = await h.run(vmReconcile());
  expect(hotIdleRunningTick).toMatchObject({
    extendedCount: 1,
    wokenCount: 0,
    items: [{ agentId, action: "extended", freezeStage: "LOCKED" }],
  });
  expect(h.apiCalls.filter((c) => c.method === "POST").length).toBe(postBeforeIdleRunning);

  // 6b. HOT_IDLE with finished run (agent.status === "IDLE") re-locks via @flash follow-up (wokenCount: 1)!
  const tIdleFinished = tIdleRun + 4000;
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");
  h.setNowEpoch(tIdleFinished);
  const hotIdleFinishedTick = await h.run(vmReconcile());
  expect(hotIdleFinishedTick).toMatchObject({
    wokenCount: 1,
    items: [{ agentId, action: "woken", freezeStage: "LOCKED", runAgeSeconds: 0 }],
  });

  // 6c. Offline / frozen + ARCHIVED pinned VM is automatically unarchived and woken!
  const tFrozen = tIdleFinished + 5000;
  h.peers[0] = { ...h.peers[0]!, online: false };
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("ARCHIVED");
  h.setActiveRunStatus("FINISHED");
  h.setNowEpoch(tFrozen);
  const frozenWakeTick = await h.run(vmReconcile());
  expect(frozenWakeTick).toMatchObject({
    wokenCount: 1,
    items: [{ agentId, vmName: "keeper-main", action: "woken", freezeStage: "LOCKED" }],
  });
  expect(h.apiCalls.some((c) => c.method === "POST" && c.path === `/v1/agents/${agentId}/unarchive`)).toBe(true);

  // 7. max-hours (72h) automatic pin expiry!
  h.setNowEpoch(t0 + 1400 + 72 * 3600 + 10);
  const tsCallsBeforeExpiry = h.getTailscalePeerCalls();
  const expiredTick = await h.run(vmReconcile());
  expect(expiredTick).toEqual({
    activePinCount: 1,
    reconciledCount: 1,
    extendedCount: 0,
    rolledOverCount: 0,
    wokenCount: 0,
    expiredPinCount: 1,
    failedCount: 0,
    items: [{ agentId, vmName: "keeper-main", action: "expired-max-hours" }],
  });
  // Since the sole active pin expired in Step 1, Step 2 did NOT even need to poll Tailscale!
  expect(h.getTailscalePeerCalls()).toBe(tsCallsBeforeExpiry);
  const expiredPinRecord = await Effect.runPromise(h.store.getPin(agentId));
  expect(expiredPinRecord).toMatchObject({ status: "expired", unpinReason: "max-hours-reached" });

  // 8. Re-pin and verify offline vmUnpin (sole-pin auto-select, --name, --all) and auto-unpin on vmDown --archive & deleteAgent!
  h.setNowEpoch(t0 + 300_000);
  await h.run(vmPin({ name: "keeper-main", ttlSeconds: 3600, maxHours: 24 }));
  const tsBeforeUnpin = h.getTailscalePeerCalls();
  const soleUnpin = await h.run(vmUnpin({}));
  expect(soleUnpin.unpinnedCount).toBe(1);
  expect(soleUnpin.items[0]).toMatchObject({ agentId, status: "unpinned", unpinReason: "manual" });
  expect(h.getTailscalePeerCalls()).toBe(tsBeforeUnpin);

  // Re-pin and verify vmDown --archive automatically unpins so keeper never re-wakes an archived VM!
  await h.run(vmPin({ name: "keeper-main", ttlSeconds: 3600, maxHours: 24 }));
  expect((await Effect.runPromise(h.store.listPins({ activeOnly: true })))).toHaveLength(1);
  await h.run(vmDown({ name: "keeper-main", archive: true }));
  expect((await Effect.runPromise(h.store.listPins({ activeOnly: true })))).toHaveLength(0);
  expect((await Effect.runPromise(h.store.getPin(agentId)))?.unpinReason).toBe("archived");

  // Re-pin and verify deleteAgent --confirm automatically unpins as well!
  await h.run(vmPin({ agentId, ttlSeconds: 3600, maxHours: 24 }));
  expect((await Effect.runPromise(h.store.listPins({ activeOnly: true })))).toHaveLength(1);
  await h.run(deleteAgent(agentId, true));
  expect((await Effect.runPromise(h.store.listPins({ activeOnly: true })))).toHaveLength(0);
  expect((await Effect.runPromise(h.store.getPin(agentId)))?.unpinReason).toBe("deleted");
});

test("S2+S3 Invariants: ---JSON--- probe delimiter & empty-string protection, merged follow-up/steer receipts for frozen --name VMs, upfront INVALID_INPUT on >1 selector, dry-run & per-pin error isolation", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-invariants-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    modelRoles: { flash: ["deepseek-v41-flash-1017:max"] },
    vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800, sshUser: "ubuntu" },
  }));
  const h = makeMockVmHarness({
    home,
    interactiveTty: true,
    peers: [
      { ip: "100.88.1.9", hostName: "vm-inv-1", online: true, tags: ["tag:cursor-cloud"] },
    ],
  });

  // 1. Upfront INVALID_INPUT when combining >1 of --name, --agent-id, --request-id, --host, or --all
  for (const runBad of [
    () => h.run(vmExec({ name: "alpha", agentId: "bc-123", argv: ["true"] })),
    () => h.run(vmExec({ name: "alpha", requestId: "req-1", argv: ["true"] })),
    () => h.run(vmExec({ agentId: "bc-123", requestId: "req-1", argv: ["true"] })),
    () => h.run(vmSync({ name: "alpha", agentId: "bc-123", direction: "push", source: "./a", destination: "/tmp/a" })),
    () => h.run(vmSsh({ name: "alpha", agentId: "bc-123", printOnly: true })),
    () => h.run(vmDown({ name: "alpha", agentId: "bc-123" })),
    () => h.run(vmUp({ name: "alpha", agentId: "bc-123" })),
    () => h.run(vmPin({ name: "alpha", agentId: "bc-123" })),
    () => h.run(vmPin({ name: "alpha", host: "100.88.1.9" })),
    () => h.run(vmUnpin({ name: "alpha", all: true })),
    () => h.run(vmUnpin({ name: "alpha", requestId: "req-1" })),
    () => h.run(vmReconcile({ name: "alpha", agentId: "bc-123" })),
  ]) {
    let err: unknown;
    try { await runBad(); } catch (e) { err = e; }
    expect(err).toMatchObject({ code: "INVALID_INPUT" });
  }

  // 2. Step 1 empty-string agentId:"" in /tmp/cursor-use-lease.json never erases cached agentId from ~/.cursor-use-vm.json or receipts
  const t0 = 1_800_000_000;
  h.setNowEpoch(t0);
  const launched = await h.run(vmUp({
    env: "common",
    name: "frozen-merged",
    labels: ["tier=us-east"],
    ttlSeconds: 1800,
    requestId: "req-inv-launch",
  }));
  if ("dryRun" in launched || !("agentId" in launched) || typeof launched.agentId !== "string") {
    throw new Error("Expected live launch");
  }
  const agentId = launched.agentId;

  // Verify real probe command issued over SSH uses ---JSON--- first and ---CURSOR_USE_PERSIST_JSON--- second
  await h.run(listVms());
  const probeCmd = h.sshCalls.find((c) => c.remoteCommand.includes("---CURSOR_USE_PERSIST_JSON---"))?.remoteCommand ?? "";
  expect(probeCmd).toContain("---JSON---");
  expect(probeCmd.indexOf("---JSON---")).toBeLessThan(probeCmd.indexOf("---CURSOR_USE_PERSIST_JSON---"));

  // Overwrite /tmp/cursor-use-lease.json with Step 1 empty agentId:"" while ~/.cursor-use-vm.json retains agentId
  h.ensureHostFiles("100.88.1.9").set(VM_LEASE_JSON_PATH, JSON.stringify({
    version: 1,
    nonce: "step1-nonce-1234",
    agentId: "",
    requestId: "",
    environmentName: "",
    target: "",
    ttlSeconds: 1800,
  }));
  const listedWithEmptyStep1 = await h.run(listVms());
  expect(listedWithEmptyStep1.items[0]).toMatchObject({
    agentId,
    vmName: "frozen-merged",
    environmentName: "common",
  });

  // 3. Insert a newer submitted follow-up receipt AND steer receipt with `vm: undefined`, then take the VM offline (frozen)!
  await Effect.runPromise(h.store.prepare({
    requestId: "req-inv-followup-newer",
    operation: "follow-up",
    account: "42",
    fingerprint: "fp-followup-newer",
    agentId,
    runId: "run-followup-newer",
    runAttribution: "confirmed",
    state: "submitted",
    createdAt: new Date((t0 + 100) * 1000).toISOString(),
    updatedAt: new Date((t0 + 100) * 1000).toISOString(),
  }));
  await Effect.runPromise(h.store.prepare({
    requestId: "req-inv-steer-newest",
    operation: "steer",
    account: "42",
    fingerprint: "fp-steer-newest",
    agentId,
    state: "submitted",
    createdAt: new Date((t0 + 200) * 1000).toISOString(),
    updatedAt: new Date((t0 + 200) * 1000).toISOString(),
  }));

  // Freeze VM offline
  h.peers[0] = { ...h.peers[0]!, online: false };
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");

  // vm pin --name frozen-merged resolves from merged launch receipt even though newest receipts have vm: undefined!
  const offlinePin = await h.run(vmPin({ name: "frozen-merged", ttlSeconds: 3600 }));
  expect(offlinePin).toMatchObject({
    hotExtended: false,
    pin: { agentId, vmName: "frozen-merged", labels: { tier: "us-east" }, status: "active" },
  });

  // vm exec --name frozen-merged auto-wakes the frozen VM!
  const execOnFrozen = await h.run(vmExec({ name: "frozen-merged", argv: ["echo", "thawed"] }));
  expect(execOnFrozen).toMatchObject({ agentId, host: "100.88.1.9", woken: true, exitCode: 0 });

  // Freeze again and verify vm push --name and interactive vm ssh --name also resolve & auto-wake!
  h.peers[0] = { ...h.peers[0]!, online: false };
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");
  const pushOnFrozen = await h.run(vmSync({
    name: "frozen-merged",
    direction: "push",
    source: "./local.txt",
    destination: "/tmp/local.txt",
  }));
  expect(pushOnFrozen).toMatchObject({ agentId, host: "100.88.1.9", woken: true });

  h.peers[0] = { ...h.peers[0]!, online: false };
  h.ensureHostFiles("100.88.1.9").delete(VM_LEASE_EXPIRES_PATH);
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");
  const sshOnFrozen = await h.run(vmSsh({ name: "frozen-merged" }));
  expect(sshOnFrozen).toMatchObject({ agentId, host: "100.88.1.9", interactiveSessionRan: true, exitCode: 0 });

  // 4. vmPin --host works on online peer and fails closed with VM_IDENTITY_UNKNOWN on unattributed peer
  const hostPinned = await h.run(vmPin({ host: "100.88.1.9", ttlSeconds: 3600 }));
  expect(hostPinned.pin.agentId).toBe(agentId);

  h.peers.push({ ip: "100.88.1.250", hostName: "mystery-peer", online: true, tags: ["tag:cursor-cloud"] });
  let unknownIdentErr: unknown;
  try { await h.run(vmPin({ host: "100.88.1.250" })); } catch (e) { unknownIdentErr = e; }
  expect(unknownIdentErr).toMatchObject({ code: "VM_IDENTITY_UNKNOWN" });
  h.peers.pop();

  // 5. Add a second pinned VM where SSH fails to verify AMBIGUOUS_VM on bare vmUnpin, dryRun on vmReconcile, and per-pin error isolation!
  await Effect.runPromise(h.store.upsertPin({
    agentId: "bc-broken-pin",
    vmName: "broken-vm",
    ttlSeconds: 3600,
    maxHours: 24,
    rolloverAfterSeconds: 84_600,
    status: "active",
    pinnedAt: new Date(t0 * 1000).toISOString(),
    pinnedAtEpoch: t0,
    maxExpiresAt: new Date((t0 + 86_400) * 1000).toISOString(),
    maxExpiresAtEpoch: t0 + 86_400,
    updatedAt: new Date(t0 * 1000).toISOString(),
  }));

  // Bare vmUnpin with 2 active pins fails closed with AMBIGUOUS_VM
  let ambigUnpinErr: unknown;
  try { await h.run(vmUnpin()); } catch (e) { ambigUnpinErr = e; }
  expect(ambigUnpinErr).toMatchObject({ code: "AMBIGUOUS_VM" });

  // vmReconcile --dry-run classifies needing-action pins as "dry-run" without mutating state
  h.setNowEpoch(t0 + 1600);
  h.ensureHostFiles("100.88.1.9").set(VM_LEASE_EXPIRES_PATH, String(t0 + 2000)); // 400s remaining <= extendBelow
  const dryTick = await h.run(vmReconcile({ dryRun: true }));
  expect(dryTick.activePinCount).toBe(2);
  expect(dryTick.items.every((i) => i.action === "dry-run")).toBe(true);

  // Make bc-broken-pin fail during wake by setting activeRunStatus="RUNNING" without SSH host (triggers CONFLICT agent_busy),
  // while frozen-merged hot-extends over SSH at 0 tokens in the same tick!
  h.setActiveRunStatus("RUNNING");
  const isolatedTick = await h.run(vmReconcile());
  expect(isolatedTick).toMatchObject({
    activePinCount: 2,
    reconciledCount: 1,
    extendedCount: 1,
    failedCount: 1,
  });
  expect(isolatedTick.items.find((i) => i.agentId === agentId)?.action).toBe("extended");
  expect(isolatedTick.items.find((i) => i.agentId === "bc-broken-pin")?.action).toBe("failed");

  // vmUnpin --request-id and vmUnpin --all work offline
  const unpinByReq = await h.run(vmUnpin({ requestId: "req-inv-launch" }));
  expect(unpinByReq.unpinnedCount).toBe(1);
  expect(unpinByReq.items[0]?.agentId).toBe(agentId);
  const unpinAll = await h.run(vmUnpin({ all: true }));
  expect(unpinAll.unpinnedCount).toBe(1);
  expect(unpinAll.items[0]?.agentId).toBe("bc-broken-pin");
});

test("v0.6.0: deterministic rollover jitter, foreign-host probe exclusion, and vm cluster up/exec/down with --allow-partial ceiling", async () => {
  // 1. Deterministic rollover jitter: 0 below 7200s, staggered across [0, 2700] at 84600s
  expect(computeRolloverJitterOffsetSeconds("bc-agent-1", 60)).toBe(0);
  expect(computeRolloverJitterOffsetSeconds("bc-agent-1", 3600)).toBe(0);
  const jitters = Array.from({ length: 20 }, (_, i) =>
    computeRolloverJitterOffsetSeconds(`bc-swarm-node-${i + 1}`, 84_600, 2_700),
  );
  expect(jitters.every((j) => Number.isInteger(j) && j >= 0 && j <= 2_700)).toBe(true);
  expect(new Set(jitters).size).toBeGreaterThan(10);
  expect(formatShardName("swarm", 1, 20)).toBe("swarm-01");
  expect(formatShardName("swarm", 20, 20)).toBe("swarm-20");

  // 2. Multi-VM cluster harness supporting concurrent cold boots, quota ceiling at shard 4, and foreign-host exclusion
  const home = mkdtempSync(join(tmpdir(), "cursor-use-cluster-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({
      version: 2,
      vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu", defaultTtlSeconds: 3600 },
    }),
  );
  const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-cluster-state-"));
  const store = makeReceiptStore(stateDir);

  const peers: TailscalePeer[] = [
    // Pre-existing foreign VM that must NOT be re-probed repeatedly during cold boots
    { ip: "100.99.0.250", hostName: "foreign-vm", online: true, tags: ["tag:cursor-cloud"] },
  ];
  const remoteFiles = new Map<string, Map<string, string>>();
  const ensureFiles = (host: string) => {
    if (!remoteFiles.has(host)) remoteFiles.set(host, new Map());
    return remoteFiles.get(host)!;
  };
  let nowEpoch = 1_800_100_000;
  const foreignPayload = JSON.stringify({
    version: 1,
    nonce: "ffffffff-ffff-ffff-ffff-ffffffffffff",
    agentId: "bc-foreign-existing",
    vmName: "foreign-existing",
    host: "100.99.0.250",
    hostname: "foreign-vm",
    user: "ubuntu",
    startedAtEpoch: nowEpoch - 100,
    expiresAtEpoch: nowEpoch + 3600,
    ttlSeconds: 3600,
  });
  ensureFiles("100.99.0.250").set(VM_LEASE_EXPIRES_PATH, String(nowEpoch + 3600));
  ensureFiles("100.99.0.250").set(VM_LEASE_JSON_PATH, foreignPayload);
  ensureFiles("100.99.0.250").set(MOCK_PERSIST_PATH, foreignPayload);

  let launchAttempts = 0;
  let foreignProbes = 0;
  const maxAllowedShards = 3;
  const agentRuns = new Map<string, { runId: string; status: string; host: string; nonce: string }>();
  const archivedAgents = new Set<string>();

  const clusterApi: typeof CursorApi.Service = {
    request: (method, path, body) => Effect.gen(function* () {
      if (method === "GET" && path === "/v1/me") return { userId: "42", apiKeyName: "cluster-test" };
      if (method === "POST" && path === "/v1/agents") {
        launchAttempts++;
        if (launchAttempts > maxAllowedShards) {
          return yield* Effect.fail(new Fault({
            code: "RATE_LIMITED",
            status: 429,
            providerCode: "concurrency_limit_exceeded",
            message: "Maximum concurrent Cloud Agents reached for account.",
          }));
        }
        const payload = body as { agentId: string; name?: string; prompt?: { text?: string } };
        const idx = launchAttempts;
        const host = `100.99.1.${10 + idx}`;
        const runId = `run-cluster-${idx}`;
        const promptText = payload.prompt?.text ?? "";
        const nonceMatch = promptText.match(/'"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"'/i);
        const nonce = nonceMatch?.[1] ?? `00000000-0000-0000-0000-00000000000${idx}`;
        const vmNameMatch = promptText.match(/,"vmName":"([^"]+)"/);
        const labelsMatch = promptText.match(/,"labels":(\{[^']+?\})\}'/);
        const parsedLabels = labelsMatch?.[1] ? JSON.parse(labelsMatch[1]) as Record<string, string> : undefined;
        peers.push({ ip: host, hostName: `cursor-cloud-swarm-${idx}`, online: true, tags: ["tag:cursor-cloud"] });
        const meta = JSON.stringify({
          version: 1,
          nonce,
          agentId: payload.agentId,
          runId,
          host,
          hostname: `cursor-cloud-swarm-${idx}`,
          user: "ubuntu",
          startedAtEpoch: nowEpoch,
          expiresAtEpoch: nowEpoch + 3600,
          ttlSeconds: 3600,
          ...(vmNameMatch?.[1] ? { vmName: vmNameMatch[1] } : {}),
          ...(parsedLabels ? { labels: parsedLabels } : {}),
        });
        ensureFiles(host).set(VM_LEASE_EXPIRES_PATH, String(nowEpoch + 3600));
        ensureFiles(host).set(VM_LEASE_JSON_PATH, meta);
        ensureFiles(host).set(MOCK_PERSIST_PATH, meta);
        agentRuns.set(payload.agentId, { runId, status: "WAITING_FOR_BACKGROUND_WORK", host, nonce });
        return {
          agent: {
            id: payload.agentId,
            name: payload.name ?? `swarm-${idx}`,
            status: "RUNNING",
            latestRunId: runId,
            env: { type: "cloud", name: "common" },
            repos: [],
          },
          run: { id: runId, agentId: payload.agentId, status: "RUNNING" },
        };
      }
      if (method === "GET" && path.startsWith("/v1/agents/") && !path.slice("/v1/agents/".length).includes("/")) {
        const agId = decodeURIComponent(path.slice("/v1/agents/".length));
        const st = agentRuns.get(agId);
        return {
          id: agId,
          status: archivedAgents.has(agId) ? "ARCHIVED" : (st?.status === "FINISHED" ? "IDLE" : "RUNNING"),
          latestRunId: st?.runId ?? "run-unknown",
          env: { type: "cloud", name: "common" },
          repos: [],
        };
      }
      if (method === "GET" && path.includes("/runs/") && !path.endsWith("/stream")) {
        const [, rest = ""] = path.split("/v1/agents/");
        const [agPart = "", runPart = ""] = rest.split("/runs/");
        const agId = decodeURIComponent(agPart);
        const rId = decodeURIComponent(runPart);
        const st = agentRuns.get(agId);
        return { id: rId, agentId: agId, status: st?.status ?? "FINISHED", result: st?.status === "FINISHED" ? "done" : null };
      }
      if (method === "GET" && path.includes("/usage")) {
        return { totalUsage: { inputTokens: 100, outputTokens: 20, totalTokens: 120 }, cost: { rawCostCents: 0.05, chargedCents: 0 } };
      }
      if (method === "GET" && path.endsWith("/artifacts")) {
        return { items: [] };
      }
      if (method === "POST" && path.endsWith("/archive")) {
        const agId = decodeURIComponent(path.slice("/v1/agents/".length, -"/archive".length));
        archivedAgents.add(agId);
        return { id: agId };
      }
      throw new Error(`Unexpected cluster API call: ${method} ${path}`);
    }),
    // Hold SSE silent so pollWatcher drives host discovery & exercises foreign-host memoization!
    events: () => Stream.never,
  };

  const clusterTransport: typeof VmTransport.Service = {
    tailscalePeers: () => Effect.succeed([...peers]),
    hasLocalBinary: () => Effect.succeed(true),
    sshExec: ({ host, remoteCommand }): Effect.Effect<ExecResult> => Effect.sync(() => {
      const files = ensureFiles(host);
      if (remoteCommand.includes("---CURSOR_USE_PERSIST_JSON---")) {
        if (host === "100.99.0.250") foreignProbes++;
        const exp = files.get(VM_LEASE_EXPIRES_PATH) ?? "";
        const j = files.get(VM_LEASE_JSON_PATH) ?? "";
        const p = files.get(MOCK_PERSIST_PATH) ?? "";
        return {
          exitCode: 0,
          stdout: `NOW=${nowEpoch}\nHOST=${host}\nRSYNC=1\nEXP=${exp}\n---JSON---\n${j}\n---CURSOR_USE_PERSIST_JSON---\n${p}\n`,
          stderr: "",
        };
      }
      if (remoteCommand.includes("STAMP=") && remoteCommand.includes("base64 -d")) {
        const b64Match = remoteCommand.match(/printf %s ([A-Za-z0-9+/=]+) \| base64 -d/);
        const ttlMatch = remoteCommand.match(/EXP=\$\(\(NOW \+ (\d+)\)\)/);
        const ttl = ttlMatch?.[1] ? Number(ttlMatch[1]) : 3600;
        if (b64Match?.[1]) {
          const baseObj = JSON.parse(Buffer.from(b64Match[1], "base64").toString("utf8")) as Record<string, unknown>;
          if (typeof baseObj.nonce === "string" && !(files.get(VM_LEASE_JSON_PATH) ?? "").includes(`"nonce":"${baseObj.nonce}"`)) {
            return { exitCode: 3, stdout: "", stderr: "nonce mismatch" };
          }
          const prev = JSON.parse(files.get(MOCK_PERSIST_PATH) ?? "{}") as Record<string, unknown>;
          const merged = JSON.stringify({
            ...prev,
            ...baseObj,
            hostname: `cursor-cloud-${host}`,
            startedAtEpoch: prev.startedAtEpoch ?? nowEpoch,
            expiresAtEpoch: nowEpoch + ttl,
          });
          files.set(VM_LEASE_EXPIRES_PATH, String(nowEpoch + ttl));
          files.set(VM_LEASE_JSON_PATH, merged);
          files.set(MOCK_PERSIST_PATH, merged);
        }
        return { exitCode: 0, stdout: `NOW=${nowEpoch}\nEXP=${nowEpoch + ttl}\nHOST=cursor-cloud-${host}\nRSYNC=1\n`, stderr: "" };
      }
      if (remoteCommand.includes("CAND=$((NOW +")) {
        return { exitCode: files.has(VM_LEASE_EXPIRES_PATH) ? 0 : 2, stdout: "", stderr: "" };
      }
      if (remoteCommand.includes(`rm -f ${VM_LEASE_EXPIRES_PATH}`)) {
        files.delete(VM_LEASE_EXPIRES_PATH);
        for (const st of agentRuns.values()) {
          if (st.host === host) st.status = "FINISHED";
        }
        return { exitCode: 0, stdout: "", stderr: "" };
      }
      if (remoteCommand.startsWith("bash -lc ")) {
        const inner = remoteCommand.slice("bash -lc ".length).replace(/^'|'$/g, "").replace(/'\\''/g, "'");
        const getExport = (name: string) => {
          const m = inner.match(new RegExp(`export ${name}='([^']*)'`));
          return m?.[1] ?? "";
        };
        if (inner.includes("fail-on-shard-2") && getExport("CURSOR_VM_SHARD_NUMBER") === "2") {
          return { exitCode: 7, stdout: "", stderr: "shard 2 boom" };
        }
        return {
          exitCode: 0,
          stdout: `${getExport("CURSOR_VM_SHARD_INDEX")}/${getExport("CURSOR_VM_CLUSTER_SIZE")}:${getExport("CURSOR_VM_NAME")}:${getExport("CURSOR_VM_PEERS")}`,
          stderr: "",
        };
      }
      return { exitCode: 0, stdout: "ok", stderr: "" };
    }),
    sshInteractive: () => Effect.succeed(0),
    rsyncTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
    scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
    isInteractiveTty: () => false,
  };

  const layer = Layer.mergeAll(
    Layer.succeed(CursorApi, clusterApi),
    Layer.succeed(ReceiptStore, store),
    Layer.succeed(VmTransport, clusterTransport),
    Layer.succeed(ArtifactDownloader, {
      download: (_url, output) => Effect.succeed({ output, bytes: 0, sha256: "0".repeat(64) }),
    }),
  );
  const prevHome = process.env.HOME;
  const prevKey = process.env.CURSOR_API_KEY;
  process.env.HOME = home;
  process.env.CURSOR_API_KEY = "key_test_cluster";
  try {
    // Dry-run works completely offline with 0 API calls
    const dryCluster = await Effect.runPromise(
      vmClusterUp({ prefix: "swarm", count: 4, env: "common", dryRun: true }).pipe(Effect.provide(layer)),
    );
    expect(dryCluster).toMatchObject({ dryRun: true, requestedCount: 4 });
    expect(launchAttempts).toBe(0);

    // Request 6 shards with concurrency=2 and --allow-partial when account ceiling is 3:
    // Shards 1..3 become ready & pinned; shard 4 hits 429 concurrency_limit_exceeded; shards 5..6 short-circuit as skipped-ceiling!
    const upSummary = await Effect.runPromise(
      vmClusterUp({
        prefix: "swarm",
        count: 6,
        env: "common",
        labels: ["suite=endgame"],
        concurrency: 2,
        allowPartial: true,
        pin: true,
        ttlSeconds: 3600,
        maxHours: 24,
        requestIdPrefix: "batch-swarm",
      }).pipe(Effect.provide(layer)),
    );
    if ("dryRun" in upSummary) throw new Error("Expected live cluster up result");
    expect(upSummary.readyCount).toBe(3);
    expect(upSummary.partial).toBe(true);
    expect(upSummary.ceilingReached).toBe(true);
    expect(upSummary.ceilingReason).toBe("concurrency_limit_exceeded");
    expect(upSummary.pinnedCount).toBe(3);
    expect(upSummary.skippedCeilingCount).toBeGreaterThanOrEqual(1);
    // Foreign pre-existing host was only probed during initial listVms + at most once per active cold-boot fiber!
    expect(foreignProbes).toBeLessThanOrEqual(5);

    // Verify active pins have deterministic staggered effectiveRolloverAfterSeconds in [81900, 84600]
    const pins = await Effect.runPromise(store.listPins({ activeOnly: true }));
    expect(pins.length).toBe(3);
    for (const p of pins) {
      expect(p.effectiveRolloverAfterSeconds).toBeGreaterThanOrEqual(81_900);
      expect(p.effectiveRolloverAfterSeconds).toBeLessThanOrEqual(84_600);
    }

    // Bounded-parallel vmReconcile respects per-pin jittered threshold even when Dagu passes rolloverAfterSeconds: 84600!
    const reconcileHealthy = await Effect.runPromise(
      vmReconcile({ rolloverAfterSeconds: 84_600, concurrency: 3 }).pipe(Effect.provide(layer)),
    );
    expect(reconcileHealthy).toMatchObject({ activePinCount: 3, reconciledCount: 3, failedCount: 0 });

    // Zero-key stateless data-plane vmClusterExec (delete CURSOR_API_KEY!) injects CURSOR_VM_SHARD_* and CURSOR_VM_PEERS
    delete process.env.CURSOR_API_KEY;
    const execSummary = await Effect.runPromise(
      vmClusterExec({
        prefix: "swarm",
        concurrency: 3,
        command: 'echo "$CURSOR_VM_SHARD_INDEX/$CURSOR_VM_CLUSTER_SIZE:$CURSOR_VM_NAME:$CURSOR_VM_PEERS"',
      }).pipe(Effect.provide(layer)),
    );
    expect(execSummary.shardCount).toBe(3);
    expect(execSummary.succeededCount).toBe(3);
    const expectedPeersCsv = execSummary.peers.map((p) => p.host).join(",");
    expect(execSummary.items[0]?.stdout).toBe(`0/3:swarm-01:${expectedPeersCsv}`);
    expect(execSummary.items[2]?.stdout).toBe(`2/3:swarm-03:${expectedPeersCsv}`);

    // Non-zero exit fails closed with CLUSTER_COMMAND_FAILED unless allowNonZero is true
    let clusterCmdErr: unknown;
    try {
      await Effect.runPromise(
        vmClusterExec({ prefix: "swarm", command: "fail-on-shard-2" }).pipe(Effect.provide(layer)),
      );
    } catch (e) {
      clusterCmdErr = e;
    }
    expect(clusterCmdErr).toMatchObject({ code: "CLUSTER_COMMAND_FAILED" });
    const allowedNonZero = await Effect.runPromise(
      vmClusterExec({ prefix: "swarm", command: "fail-on-shard-2", allowNonZero: true }).pipe(Effect.provide(layer)),
    );
    expect(allowedNonZero).toMatchObject({ shardCount: 3, succeededCount: 2, failedCount: 1 });

    // Restore CURSOR_API_KEY and tear down entire cluster with --archive (verifying 0 active pins & all 3 archived!)
    process.env.CURSOR_API_KEY = "key_test_cluster";
    const downSummary = await Effect.runPromise(
      vmClusterDown({ prefix: "swarm", archive: true, concurrency: 3 }).pipe(Effect.provide(layer)),
    );
    expect(downSummary).toMatchObject({
      prefix: "swarm",
      matchedCount: 3,
      releasedCount: 3,
      archivedCount: 3,
      unpinnedCount: 3,
      failedCount: 0,
    });
    expect((await Effect.runPromise(store.listPins({ activeOnly: true }))).length).toBe(0);
    expect(archivedAgents.size).toBe(3);
  } finally {
    if (prevHome === undefined) delete process.env.HOME;
    else process.env.HOME = prevHome;
    if (prevKey === undefined) delete process.env.CURSOR_API_KEY;
    else process.env.CURSOR_API_KEY = prevKey;
    rmSync(home, { recursive: true, force: true });
    rmSync(stateDir, { recursive: true, force: true });
  }
});

test("v0.6.1: single foreground bash block with timeout=84600000 and phantom-lease (IDLE agent with live .expires) hot self-healing", async () => {
  // 1. Prompt structure invariant: exactly ONE fenced ```bash block, explicit is_background: false + timeout: 84600000, no premature background reply instruction
  const prompt = buildVmLeasePrompt({
    ttlSeconds: 3600,
    nonce: "11111111-2222-3333-4444-555555555555",
    agentId: "bc-v061",
    vmName: "canary-24h",
  });
  const fencedBlocks = [...prompt.matchAll(/```bash\n[\s\S]*?\n```/g)];
  expect(fencedBlocks.length).toBe(1);
  expect(prompt).toContain("is_background: false");
  expect(prompt).toContain("timeout: 84600000");
  expect(prompt).toContain("NEVER set `is_background: true`");
  expect(prompt).not.toContain("VM lease active in background.");

  // 2. Phantom-lease self-healing: VM has active .expires on disk (remainingSeconds=3300),
  //    but Cloud Agent prematurely transitioned to IDLE / FINISHED at t0 + 300 (< 1800s window)!
  const home = mkdtempSync(join(tmpdir(), "cursor-use-v061-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({ version: 2, vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu" } }),
  );
  const h = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.9", hostName: "canary-peer", online: true, tags: ["tag:cursor-cloud"] }],
  });
  const t0 = h.getNowEpoch();
  const launched = await h.run(vmUp({ env: "common", name: "canary-24h", ttlSeconds: 3600, requestId: "req-v061-1" }));
  if ("dryRun" in launched || !("agentId" in launched) || typeof launched.agentId !== "string") {
    throw new Error("Expected live launch");
  }
  const agentId = launched.agentId;
  const firstRunId = launched.runId;
  await h.run(vmPin({ name: "canary-24h", ttlSeconds: 3600, maxHours: 25 }));

  // Simulate @flash prematurely finishing the Run while .expires on disk is still t0 + 3600!
  h.setNowEpoch(t0 + 300);
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");

  // Dry-run classifies the phantom lease as dry-run with HOT_IDLE + reason="phantom-lease-idle"
  const dryPhantom = await h.run(vmReconcile({ dryRun: true }));
  expect(dryPhantom.items[0]).toMatchObject({
    agentId,
    vmName: "canary-24h",
    action: "dry-run",
    freezeStage: "HOT_IDLE",
    reason: "phantom-lease-idle",
  });

  // Live vmReconcile hot-relocks the VM via follow-up BEFORE 15m freeze instead of returning "healthy"!
  const healedTick = await h.run(vmReconcile());
  expect(healedTick).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    wokenCount: 1,
    failedCount: 0,
  });
  expect(healedTick.items[0]).toMatchObject({
    agentId,
    vmName: "canary-24h",
    action: "woken",
    reason: "phantom-lease-idle",
    freezeStage: "LOCKED",
  });
  expect(healedTick.items[0]?.leaseRunId).not.toBe(firstRunId);

  // 3. Past 1800s (e.g. t0 + 2500 -> runAge = 2200s >= 1800s), --verify-agent also catches late phantom leases!
  h.setNowEpoch(t0 + 2500);
  h.ensureHostFiles("100.88.1.9").set(VM_LEASE_EXPIRES_PATH, String(t0 + 5500));
  h.setAgentStatus("IDLE");
  h.setActiveRunStatus("FINISHED");
  const lateVerified = await h.run(vmReconcile({ verifyAgent: true }));
  expect(lateVerified.items[0]).toMatchObject({
    agentId,
    action: "woken",
    reason: "phantom-lease-idle",
  });
  rmSync(home, { recursive: true, force: true });
});

test("v0.6.2: 60s cold-boot Tailscale readiness window, requestId live fallback for --agent-id, and healthy reconcile identity backfill", async () => {
  const prompt = buildVmLeasePrompt({
    ttlSeconds: 3600,
    nonce: "22222222-3333-4444-5555-666666666666",
    vmName: "canary-24h",
  });
  expect(prompt).toContain("for _ in $(seq 1 60); do");

  const home = mkdtempSync(join(tmpdir(), "cursor-use-v062-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({ version: 2, vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu" } }),
  );
  // Launch initially when Tailscale peer hasn't registered yet (control-plane-only receipt without host, disk agentId empty)
  const h = makeMockVmHarness({ home, peers: [] });
  const t0 = h.getNowEpoch();
  const launched = await h.run(vmUp({ env: "common", name: "canary-24h", ttlSeconds: 3600, requestId: "req-v062-1" }));
  if ("dryRun" in launched || !("agentId" in launched) || typeof launched.agentId !== "string") {
    throw new Error("Expected live launch");
  }
  expect(launched).toMatchObject({ transport: "control-plane-only" });
  const agentId = launched.agentId;

  // Tailscale peer finishes OAuth join a few seconds later with requestId in /tmp/cursor-use-lease.json and empty agentId
  h.peers.push({ ip: "100.64.0.125", hostName: "cursor-cloud-late", online: true, tags: ["tag:cursor-cloud"] });
  h.ensureHostFiles("100.64.0.125").set(VM_LEASE_EXPIRES_PATH, String(t0 + 3600));
  h.ensureHostFiles("100.64.0.125").set(
    VM_LEASE_JSON_PATH,
    JSON.stringify({
      version: 1,
      nonce: "late-nonce-1234",
      agentId: "",
      requestId: "req-v062-1",
      environmentName: "common",
      target: "common",
      host: "",
      hostname: "cursor",
      user: "ubuntu",
      startedAtEpoch: t0,
      expiresAtEpoch: t0 + 3600,
      ttlSeconds: 3600,
      vmName: "canary-24h",
    }),
  );

  // 1. --agent-id resolves the live Tailscale VM via requestId correlation even before reconcile!
  const execRes = await h.run(vmExec({ agentId, argv: ["echo", "ok"] }));
  expect(execRes).toMatchObject({ agentId, host: "100.64.0.125", exitCode: 0 });

  // 2. Pinning + healthy reconcile backfills agentId onto disk and host into SQLite receipts + vm_pins!
  await h.run(vmPin({ agentId, ttlSeconds: 3600, maxHours: 25 }));
  const rec = await h.run(vmReconcile());
  expect(rec.items[0]).toMatchObject({ agentId, vmName: "canary-24h", action: "healthy" });
  const diskJson = JSON.parse(h.ensureHostFiles("100.64.0.125").get(VM_LEASE_JSON_PATH) ?? "{}") as Record<string, unknown>;
  expect(diskJson.agentId).toBe(agentId);
  expect(diskJson.host).toBe("100.64.0.125");
  const savedPin = await Effect.runPromise(h.store.getPin(agentId));
  expect(savedPin?.host).toBe("100.64.0.125");
  rmSync(home, { recursive: true, force: true });
});


test("v0.6.3: self-only Tailscale --peers=false check + post-thaw re-auth script and dead-SSH active-run reconcile self-healing", async () => {
  const prompt = buildVmLeasePrompt({
    ttlSeconds: 3600,
    nonce: "33333333-4444-5555-6666-777777777777",
    vmName: "canary-24h",
  });
  expect(prompt).toContain("tailscale status --peers=false --json");
  expect(prompt).toContain('CURSOR_USE_WAKE_HOOK:-${HOME:-/nonexistent}/.config/cursor-use/hooks/on-wake');
  expect(prompt).not.toContain("agent-kit");
  expect(prompt).not.toContain("ops/hosts/cursor-cloud");

  const home = mkdtempSync(join(tmpdir(), "cursor-use-v063-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({ version: 2, vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu" } }),
  );
  const h = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.9", hostName: "canary-old", online: true, tags: ["tag:cursor-cloud"] }],
  });
  const t0 = h.getNowEpoch();
  const launched = await h.run(vmUp({ env: "common", name: "canary-24h", ttlSeconds: 3600, requestId: "req-v063-1" }));
  if ("dryRun" in launched || !("agentId" in launched) || typeof launched.agentId !== "string") {
    throw new Error("Expected live launch");
  }
  const agentId = launched.agentId;
  await h.run(vmPin({ name: "canary-24h", ttlSeconds: 3600, maxHours: 25 }));

  // Simulate post-hibernation GC'd ephemeral Tailscale node: old IP disappears from tailnet while wake Run is RUNNING
  h.peers.splice(0, h.peers.length);
  h.remoteFiles.delete("100.88.1.9");
  h.setAgentStatus("ACTIVE");
  h.setActiveRunStatus("RUNNING");

  // 1. Within 120s boot grace window (e.g. 45s old), reconcile does NOT cancel an actively booting wake run
  h.setNowEpoch(t0 + 45);
  h.setActiveRunCreatedAt(new Date(t0 * 1000).toISOString());
  const bootingTick = await h.run(vmReconcile());
  expect(bootingTick.failedCount).toBe(1);
  expect(bootingTick.items[0]?.action).toBe("failed");

  // 2. Past 120s grace window (e.g. 300s old) with pin.host recorded and SSH dead, dry-run reports reason="dead-ssh-active-run"
  h.setNowEpoch(t0 + 300);
  const dryDeadSsh = await h.run(vmReconcile({ dryRun: true }));
  expect(dryDeadSsh.items[0]).toMatchObject({
    agentId,
    vmName: "canary-24h",
    action: "dry-run",
    freezeStage: "FREEZE_IMMINENT",
    reason: "dead-ssh-active-run",
  });

  // 3. Live reconcile cancels the wedged dead-IP run, re-wakes onto fresh ephemeral IP 100.88.9.99, and updates vm_pins.host!
  h.setNextWakeHostOverride("100.88.9.99");
  const healed = await h.run(vmReconcile());
  expect(healed).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    wokenCount: 1,
    failedCount: 0,
  });
  expect(healed.items[0]).toMatchObject({
    agentId,
    vmName: "canary-24h",
    action: "woken",
    reason: "dead-ssh-active-run",
    freezeStage: "LOCKED",
  });
  expect(h.apiCalls.some((c) => c.method === "POST" && c.path.endsWith("/cancel"))).toBe(true);
  const updatedPin = await Effect.runPromise(h.store.getPin(agentId));
  expect(updatedPin?.host).toBe("100.88.9.99");
  rmSync(home, { recursive: true, force: true });
});

test("v0.6.4: stale SSH mux no-mux retry, forceRelock live-lease protection on dead-ssh-active-run, and stdin/stdinFile passthrough", async () => {
  // 1. sshBaseArgs disables ControlMaster/ControlPath when disableMux is true
  const noMuxArgs = sshBaseArgs(5, { disableMux: true });
  expect(noMuxArgs).toContain("ControlMaster=no");
  expect(noMuxArgs).toContain("ControlPath=none");
  expect(noMuxArgs.some((a) => a.startsWith("ControlPersist="))).toBe(false);

  const home = mkdtempSync(join(tmpdir(), "cursor-use-v064-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({ version: 2, vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu" } }),
  );
  const h = makeMockVmHarness({
    home,
    peers: [
      { ip: "100.88.1.9", hostName: "canary-24h-peer", online: true, tags: ["tag:cursor-cloud"] },
      { ip: "100.88.1.10", hostName: "shard-02-peer", online: true, tags: ["tag:cursor-cloud"] },
    ],
  });
  const t0 = h.getNowEpoch();
  const launched = await h.run(
    vmUp({ env: "common", name: "canary-24h", labels: ["cluster=pool"], ttlSeconds: 3600, requestId: "req-v064-1" }),
  );
  if (
    "dryRun" in launched
    || !("agentId" in launched)
    || typeof launched.agentId !== "string"
    || !("runId" in launched)
    || typeof launched.runId !== "string"
  ) {
    throw new Error("Expected live launch");
  }
  const agentId = launched.agentId;
  const originalRunId = launched.runId;
  await h.run(vmPin({ name: "canary-24h", ttlSeconds: 3600, maxHours: 25 }));
  h.setActiveRunCreatedAt(new Date(t0 * 1000).toISOString());

  // 2. Poisoned ControlPersist mux (both WAIT_TIMEOUT and exit 255): probePeerOverSsh + bumpSlidingLeaseOverSsh
  //    transparently retry with disableMux: true without triggering a false dead-ssh-active-run relock!
  h.setNowEpoch(t0 + 600);
  for (const mode of ["timeout", "exit255"] as const) {
    h.setStaleMuxMode(mode);
    const beforeCalls = h.sshCalls.length;
    const tick = await h.run(vmReconcile());
    expect(tick).toMatchObject({
      activePinCount: 1,
      reconciledCount: 1,
      wokenCount: 0,
      failedCount: 0,
    });
    expect(tick.items[0]).toMatchObject({
      agentId,
      vmName: "canary-24h",
      action: "healthy",
      freezeStage: "LOCKED",
    });
    const recentCalls = h.sshCalls.slice(beforeCalls);
    expect(recentCalls.some((c) => c.disableMux === true)).toBe(true);
    expect(h.apiCalls.some((c) => c.method === "POST" && c.path.endsWith("/cancel"))).toBe(false);
  }
  h.setStaleMuxMode("off");

  // 3. Secondary guard on dead-ssh-active-run forceRelock:
  //    Simulate initial listVms failing all 4 probes (2 hosts x 2 attempts) during a brief Tailscale DERP switch,
  //    so vmReconcile enters dead-ssh-active-run -> vmUp({ forceRelock: true, relockReason: "dead-ssh-active-run" }),
  //    and SSH recovers right as vmUp re-probes! Verify .expires is NEVER deleted, run is NEVER cancelled, and action is "extended"!
  h.setNowEpoch(t0 + 900);
  const apiCountBefore = h.apiCalls.length;
  h.setTransientBlackoutProbes(4);
  const recoveredTick = await h.run(vmReconcile());
  expect(recoveredTick).toMatchObject({
    activePinCount: 1,
    reconciledCount: 1,
    extendedCount: 1,
    wokenCount: 0,
    failedCount: 0,
  });
  expect(recoveredTick.items[0]).toMatchObject({
    agentId,
    vmName: "canary-24h",
    action: "extended",
    reason: "dead-ssh-active-run",
    freezeStage: "LOCKED",
  });
  expect(h.ensureHostFiles("100.88.1.9").has(VM_LEASE_EXPIRES_PATH)).toBe(true);
  const newApiCalls = h.apiCalls.slice(apiCountBefore);
  expect(newApiCalls.some((c) => c.method === "POST" && (c.path.endsWith("/cancel") || c.path.endsWith("/runs")))).toBe(false);
  expect(h.getLatestIds().runId).toBe(originalRunId);

  // 4. Generic stdin / stdinFile passthrough on vmExec & vmClusterExec (plus validation guards)
  await expect(
    Effect.runPromise(resolveVmExecStdin({ stdin: "abc", stdinFile: "/tmp/x" })),
  ).rejects.toMatchObject({ code: "INVALID_INPUT" });
  await expect(
    Effect.runPromise(resolveVmExecStdin({ stdin: true, isStdinTty: true })),
  ).rejects.toMatchObject({ code: "INVALID_INPUT" });
  await expect(
    Effect.runPromise(resolveVmExecStdin({ stdinFile: home })),
  ).rejects.toMatchObject({ code: "INVALID_INPUT" });

  const payloadFile = join(home, "patch.diff");
  writeFileSync(payloadFile, "diff --git a/x b/x\n+ephemeral-payload\n", "utf8");

  const singleStdin = await h.run(
    vmExec({
      name: "canary-24h",
      command: "cat-stdin",
      stdinFile: payloadFile,
    }),
  );
  expect(singleStdin).toMatchObject({
    host: "100.88.1.9",
    exitCode: 0,
    stdinBytes: 38,
    stdout: "stdin[38]:diff --git a/x b/x\n+ephemeral-payload\n",
  });

  // Seed second shard on 100.88.1.10 and verify vmClusterExec broadcasts stdin bytes to every shard cleanly
  h.ensureHostFiles("100.88.1.10").set(VM_LEASE_EXPIRES_PATH, String(t0 + 4500));
  h.ensureHostFiles("100.88.1.10").set(
    VM_LEASE_JSON_PATH,
    JSON.stringify({
      version: 1,
      agentId: "bc-shard-2",
      host: "100.88.1.10",
      hostname: "shard-02",
      user: "ubuntu",
      startedAtEpoch: t0,
      expiresAtEpoch: t0 + 4500,
      ttlSeconds: 3600,
      vmName: "shard-02",
      labels: { cluster: "pool" },
    }),
  );
  const clusterStdin = await h.run(
    vmClusterExec({
      labels: ["cluster=pool"],
      command: "cat-stdin",
      stdin: "broadcast-secret-via-pipe",
    }),
  );
  expect(clusterStdin).toMatchObject({
    shardCount: 2,
    succeededCount: 2,
    failedCount: 0,
    stdinBytes: 25,
  });
  expect(clusterStdin.items.map((i) => i.stdout)).toEqual([
    "stdin[25]:broadcast-secret-via-pipe",
    "stdin[25]:broadcast-secret-via-pipe",
  ]);

  rmSync(home, { recursive: true, force: true });
});

test("v0.6.6: chooseVmDefaultModel prefers @cheap -> @tiny -> @flash, vmSync retries & normalizes dirs, and vmExec --detach returns remotePid", async () => {
  expect(chooseVmDefaultModel(undefined, {
    version: 2,
    modelRoles: { cheap: ["composer-2.5:slow"], tiny: ["claude-haiku-5-5:low"], flash: ["deepseek-v41-flash-1017:max"] },
  })).toBe("@cheap");
  expect(chooseVmDefaultModel(undefined, {
    version: 2,
    modelRoles: { tiny: ["claude-haiku-5-5:low"], flash: ["deepseek-v41-flash-1017:max"] },
  })).toBe("@tiny");
  expect(chooseVmDefaultModel(undefined, {
    version: 2,
    modelRoles: { flash: ["deepseek-v41-flash-1017:max"] },
  })).toBe("@flash");
  expect(chooseVmDefaultModel("@worker", {
    version: 2,
    modelRoles: { cheap: ["composer-2.5:slow"] },
  })).toBe("@worker");

  // Directory push normalization prevents nesting /remote/stage/stage across retries
  expect(normalizePushSyncOperands("/tmp/stage", "/home/ubuntu/recovery/stage", "rsync", true)).toEqual({
    localOperand: "/tmp/stage/",
    remoteOperand: "/home/ubuntu/recovery/stage/",
    remoteParentDir: "/home/ubuntu/recovery/stage",
  });
  expect(normalizePushSyncOperands("/tmp/raw/shard-01", "/home/ubuntu/recovery/raw/", "rsync", true)).toEqual({
    localOperand: "/tmp/raw/shard-01",
    remoteOperand: "/home/ubuntu/recovery/raw/",
    remoteParentDir: "/home/ubuntu/recovery/raw",
  });

  const home = mkdtempSync(join(tmpdir(), "cu-v066-"));
  try {
    mkdirSync(join(home, ".cursor-use"));
    const localStageDir = join(home, "stage");
    mkdirSync(localStageDir);
    writeFileSync(join(localStageDir, "a.wav"), "RIFF");
    writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
      version: 2,
      modelRoles: { flash: ["deepseek-v41-flash-1017:max"] },
      vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800, sshUser: "ubuntu" },
    }));
    const h = makeMockVmHarness({
      home,
      peers: [{ ip: "100.88.1.9", hostName: "vm-v066", online: true, tags: ["tag:cursor-cloud"] }],
    });
    const up = await h.run(vmUp({ env: "common", name: "v066-box", timeoutSeconds: 850, requestId: "req-v066-up" }));
    if ("dryRun" in up) throw new Error("Expected live up");

    // Detach validation & execution
    await expect(h.run(vmExec({ name: "v066-box", command: "sleep 10", logFile: "/tmp/bg.log" }))).rejects.toMatchObject({ code: "INVALID_INPUT" });
    await expect(h.run(vmExec({ name: "v066-box", command: "sleep 10", detach: true, release: true }))).rejects.toMatchObject({ code: "INVALID_INPUT" });
    await expect(h.run(vmExec({ name: "v066-box", command: "sleep 10", detach: true, stdin: "x" }))).rejects.toMatchObject({ code: "INVALID_INPUT" });

    const detached = await h.run(vmExec({
      name: "v066-box",
      command: "python3 -u worker.py",
      cwd: "/home/ubuntu/work",
      detach: true,
      logFile: "/home/ubuntu/work/worker.log",
    }));
    expect(detached).toMatchObject({
      host: "100.88.1.9",
      detached: true,
      logFile: "/home/ubuntu/work/worker.log",
    });

    // Transient rsync exit 255 retries automatically and normalizes directory trailing slashes
    let rsyncTries = 0;
    const origRsync = h.rsyncCalls;
    const customLayer = Layer.mergeAll(
      Layer.succeed(VmTransport, {
        tailscalePeers: () => Effect.succeed(h.peers),
        hasLocalBinary: () => Effect.succeed(true),
        sshExec: (req) => Effect.sync(() => {
          h.sshCalls.push({ host: req.host, user: req.user, remoteCommand: req.remoteCommand });
          if (req.remoteCommand.includes("---JSON---")) {
            return {
              exitCode: 0,
              stdout: `NOW=1800000000\nHOST=cursor\nRSYNC=1\nEXP=1800001800\n---JSON---\n${h.ensureHostFiles("100.88.1.9").get(VM_LEASE_JSON_PATH) ?? "{}"}\n---CURSOR_USE_PERSIST_JSON---\n${h.ensureHostFiles("100.88.1.9").get(MOCK_PERSIST_PATH) ?? "{}"}\n`,
              stderr: "",
            };
          }
          if (req.remoteCommand.includes(VM_LEASE_EXPIRES_PATH)) {
            return { exitCode: 0, stdout: "ok\n", stderr: "" };
          }
          return { exitCode: 0, stdout: "4242\n", stderr: "" };
        }),
        sshInteractive: () => Effect.succeed(0),
        rsyncTransfer: (req) => Effect.sync(() => {
          origRsync.push(req);
          rsyncTries++;
          if (rsyncTries < 3) {
            return { exitCode: 255, stdout: "", stderr: "rsync: connection unexpectedly closed (EOF)" };
          }
          return { exitCode: 0, stdout: "", stderr: "" };
        }),
        scpTransfer: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
        isInteractiveTty: () => false,
      }),
      Layer.succeed(ReceiptStore, h.store),
      Layer.succeed(CursorApi, {
        request: (_m, path) => path === "/v1/me"
          ? Effect.succeed({ userId: "42", apiKeyName: "unit" })
          : Effect.die(`Unexpected HTTP ${path}`),
        events: () => Stream.empty,
      }),
      Layer.succeed(ArtifactDownloader, {
        download: (_url, output) => Effect.succeed({ output, bytes: 0, sha256: "0".repeat(64) }),
      }),
    );
    const prevHome = process.env.HOME;
    const prevKey = process.env.CURSOR_API_KEY;
    process.env.HOME = home;
    delete process.env.CURSOR_API_KEY;
    try {
      const synced = await Effect.runPromise(
        driveWithTestClock(
          vmSync({
            name: "v066-box",
            direction: "push",
            source: localStageDir,
            destination: "/home/ubuntu/recovery/stage",
          }),
          { initialTimeMs: 1_800_000_000_000, stepMs: 250 },
        ).pipe(Effect.provide(customLayer)),
      );
      expect(synced).toMatchObject({
        direction: "push",
        driver: "rsync",
        attempts: 3,
      });
      expect(origRsync.at(-1)).toMatchObject({
        source: `${localStageDir}/`,
        destination: "ubuntu@100.88.1.9:/home/ubuntu/recovery/stage/",
      });
      expect(h.sshCalls.some((c) => c.remoteCommand.includes("mkdir -p -- '/home/ubuntu/recovery/stage'"))).toBe(true);
    } finally {
      process.env.HOME = prevHome;
      if (prevKey !== undefined) process.env.CURSOR_API_KEY = prevKey;
    }
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("v0.7.0: dual-platform ubuntu/lume SSH discovery & stickiness, vm exec --detach, rsync --partial retry, and 360s/900s vm up timeout diagnostics", async () => {
  expect(DEFAULT_VM_UP_TIMEOUT_SECONDS).toBe(360);

  const home = mkdtempSync(join(tmpdir(), "cursor-use-v070-home-"));
  mkdirSync(join(home, ".cursor-use"), { recursive: true });
  writeFileSync(
    join(home, ".cursor-use", "config.json"),
    JSON.stringify({ version: 2, vm: { tailscaleTag: "tag:cursor-cloud", sshUser: "ubuntu" } }),
  );
  const h = makeMockVmHarness({
    home,
    vmRemoteUser: "lume",
    vmRemoteUserRejectStderr: 'tailscale: failed to look up local user "ubuntu" \nConnection closed by 100.88.2.21 port 22\n',
    peers: [{ ip: "100.88.2.21", hostName: "macos-cloud-vm01", online: true, tags: ["tag:cursor-cloud"] }],
    vmActualHost: "100.88.2.21",
  });
  const darwinPrompt = buildVmLeasePrompt({ nonce: "11111111-2222-3333-4444-555555555555", ttlSeconds: 1800, environmentName: "env-macos" });
  expect(darwinPrompt).toContain("/private/tmp/cursor-tailscale/tailscaled.sock");
  expect(darwinPrompt).toContain("/var/run/tailscaled.socket");

  await expect(h.run(vmUp({ env: "env-macos", timeoutSeconds: 901 }))).rejects.toMatchObject({ code: "INVALID_INPUT" });

  const launched = await h.run(vmUp({ env: "env-macos", name: "mac-probe", ttlSeconds: 1800, requestId: "req-v070-mac-1" }));
  expect(launched).toMatchObject({
    mode: "launched",
    transport: "ssh",
    host: "100.88.2.21",
    sshUser: "lume",
    vmName: "mac-probe",
  });
  if ("dryRun" in launched || !("agentId" in launched)) throw new Error("Expected live launch");

  const listed = await h.run(listVms({ name: "mac-probe" }));
  expect(listed.items).toHaveLength(1);
  expect(listed.items[0]).toMatchObject({
    host: "100.88.2.21",
    sshUser: "lume",
    leased: true,
    vmName: "mac-probe",
  });

  await expect(
    h.run(vmExec({ name: "mac-probe", command: "sleep 30", detach: true, stdin: "nope" })),
  ).rejects.toMatchObject({ code: "INVALID_INPUT" });

  const sshCountBeforeDetach = h.sshCalls.length;
  const detached = await h.run(vmExec({ name: "mac-probe", command: "python3 -m http.server 8080", detach: true }));
  expect(detached).toMatchObject({
    host: "100.88.2.21",
    sshUser: "lume",
    exitCode: 0,
    detached: true,
    remotePid: 4242,
  });
  expect(h.sshCalls.slice(sshCountBeforeDetach).every((c) => c.user === "lume")).toBe(true);

  h.enqueueRsyncResult({ exitCode: 255, stderr: "ssh_exchange_identification: Connection closed" });
  h.enqueueRsyncResult({ exitCode: 0 });
  const pushed = await h.runVirtual(vmSync({ direction: "push", name: "mac-probe", source: "./bundle", destination: "/tmp/bundle" }), 250);
  expect(pushed).toMatchObject({
    direction: "push",
    driver: "rsync",
    host: "100.88.2.21",
    sshUser: "lume",
    attempts: 2,
  });
  expect(h.rsyncCalls.slice(-2)).toEqual([
    { source: "./bundle", destination: "lume@100.88.2.21:/tmp/bundle", connectTimeoutSeconds: 8, deleteExtraneous: undefined },
    { source: "./bundle", destination: "lume@100.88.2.21:/tmp/bundle", connectTimeoutSeconds: 8, deleteExtraneous: undefined, disableMux: true },
  ]);

  h.enqueueRsyncResult({ exitCode: 11, stderr: 'rsync: mkdir "/tmp/missing/parent/out" failed: No such file or directory (2)' });
  await expect(
    h.run(vmSync({ direction: "push", name: "mac-probe", source: "./bundle", destination: "/tmp/missing/parent/out" })),
  ).rejects.toMatchObject({
    code: "VM_SYNC_FAILED",
    details: {
      sshUser: "lume",
      attempts: 1,
      partialRetained: true,
    },
  });

  const pinned = await h.run(vmPin({ name: "mac-probe", ttlSeconds: 3600 }));
  const savedPin = await Effect.runPromise(h.store.getPin(pinned.pin.agentId));
  expect(savedPin?.sshUser).toBe("lume");

  const sshMeta = await h.run(vmSsh({ name: "mac-probe", printOnly: true }));
  expect(sshMeta.target).toBe("lume@100.88.2.21");

  const down = await h.run(vmDown({ name: "mac-probe", archive: true }));
  expect(down).toMatchObject({ released: true, releaseMethod: "ssh-lease-file", archived: true });

  const slowHarness = makeMockVmHarness({
    home,
    sshReachable: false,
    emptySseEvents: true,
    vmRemoteUser: "lume",
    vmRemoteUserRejectStderr: 'tailscale: failed to look up local user "ubuntu"',
  });
  await expect(
    slowHarness.runVirtual(vmUp({ scratch: true, timeoutSeconds: 10, requestId: "req-v070-slow-1" }), 1_000),
  ).rejects.toMatchObject({
    code: "WAIT_TIMEOUT",
    nextStep: "recheck-vm-list-or-rerun-vm-up",
    details: {
      timeoutSeconds: 10,
      mayStillBecomeReady: true,
    },
  });

  const bootEpoch = slowHarness.getNowEpoch() - 2;
  const replayHash = createHash("sha256").update("vm-lease:req-v070-slow-1").digest("hex");
  const replayNonce = `${replayHash.slice(0, 8)}-${replayHash.slice(8, 12)}-${replayHash.slice(12, 16)}-${replayHash.slice(16, 20)}-${replayHash.slice(20, 32)}`;
  slowHarness.setNowEpoch(bootEpoch + 120);
  slowHarness.setSshReachable(true);
  slowHarness.peers.push({ ip: "100.90.99.0", hostName: "cursor-cloud-macos-replay", online: true, tags: ["tag:cursor-cloud"] });
  const replayFiles = slowHarness.ensureHostFiles("100.90.99.0");
  replayFiles.set("/tmp/cursor-use-lease.expires", `${bootEpoch + 1800}`);
  replayFiles.set("/tmp/cursor-use-lease.json", JSON.stringify({
    version: 1,
    nonce: replayNonce,
    agentId: "",
    requestId: "req-v070-slow-1",
    host: "100.90.99.0",
    hostname: "Apple-Virtual-Machine-1.local",
    user: "lume",
    startedAtEpoch: bootEpoch,
    expiresAtEpoch: bootEpoch + 1800,
    ttlSeconds: 1800,
  }));
  const adoptedReplay = await slowHarness.run(vmUp({ scratch: true, timeoutSeconds: 10, requestId: "req-v070-slow-1" }));
  expect(adoptedReplay).toMatchObject({
    host: "100.90.99.0",
    sshUser: "lume",
    transport: "ssh",
  });

  rmSync(home, { recursive: true, force: true });
}, 25_000);

test("AH-1703 vm reconcile refreshes the run, extends delegation, heals a dead bridge, and rotates caller keys", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-life-home-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800, sshUser: "ubuntu" },
  }));
  const helper = join(home, "caller-key-helper");
  writeFileSync(helper, "#!/bin/sh\nif [ \"$1\" = \"mint\" ]; then printf '%s\\n' 'mk_ephem_rotate_secret'; exit 0; fi\nexit 0\n");
  chmodSync(helper, 0o755);
  const h = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.9", hostName: "keeper-vm01", online: true, tags: ["tag:cursor-cloud"] }],
  });
  const prevState = process.env.CURSOR_USE_STATE_DIR;
  process.env.CURSOR_USE_STATE_DIR = h.stateDir;
  try {
    const t0 = 1_800_000_000;
    h.setNowEpoch(t0);
    const up = await h.run(vmUp({ env: "common", name: "life-main", ttlSeconds: 1800, requestId: "req-life-1" }));
    if (!("agentId" in up) || typeof up.agentId !== "string") throw new Error("expected agent");
    await h.run(vmPin({
      agentId: up.agentId,
      ttlSeconds: 3600,
      maxHours: 48,
      rolloverAfterSeconds: 120,
    }));
    const existing = await Effect.runPromise(h.store.getPin(up.agentId));
    if (!existing) throw new Error("missing pin");
    await Effect.runPromise(h.store.upsertPin({
      ...existing,
      callerKeyLabel: "caller-slot",
      callerKeyActiveLabel: "caller-slot-g0",
      callerKeyExpiresAtEpoch: t0 + 7200,
      callerKeyHelper: helper,
      callerKeyTtlSeconds: 3600,
      delegationEphemeralRoot: "/dev/shm/cursor-slot",
    }));
    const dlg = makePoolDelegationStore(h.stateDir);
    const minted = await Effect.runPromise(dlg.mint({
      endpoint: "tcp://127.0.0.1:9",
      maxVms: 2,
      allowedEnvs: ["common"],
      parentAgentId: up.agentId,
      slidingTtlSeconds: 900,
      nowMs: (t0 - 10_000) * 1000,
    }));
    mkdirSync(join(h.stateDir, "bridges"), { recursive: true });
    writeFileSync(join(h.stateDir, "bridges", `${minted.info.delegationId}.json`), JSON.stringify({
      ok: true,
      delegationId: minted.info.delegationId,
      bridgePid: 999_999,
      sshPid: 999_998,
      localPort: 1,
      remotePort: 9,
      endpoint: "tcp://127.0.0.1:9",
    }));
    h.setNowEpoch(t0 + 200);
    const tick = await h.run(vmReconcile({
      __bridgeLauncher: () => Effect.succeed({ endpoint: "tcp://127.0.0.1:44001", bridgePid: 1 }),
    }));
    expect(tick.rolledOverCount).toBe(1);
    expect(tick.items[0]?.leaseRunId).toBeTruthy();
    const row = await Effect.runPromise(dlg.listActiveForParent({ parentAgentId: up.agentId, includeExpired: true }));
    expect(row[0]?.hardExpiresAtMs).toBeGreaterThan((t0 + 200) * 1000);
    expect(row[0]?.endpoint).toBe("tcp://127.0.0.1:44001");
    const heal = h.sshCalls.map((call) => call.remoteCommand).find((cmd) => cmd.includes("tcp://127.0.0.1:44001"));
    expect(heal).toContain("unset CURSOR_API_KEY");
    const pin = await Effect.runPromise(h.store.getPin(up.agentId));
    expect(pin?.callerKeyActiveLabel).toContain("caller-slot-g");
    expect(pin?.previousCallerKeyRevokeAfterEpoch).toBe(t0 + 200 + 120);
    const traced = queryLifecycleEvents({ stateDir: h.stateDir, selector: up.agentId });
    const types = traced.map((event) => event.eventType);
    expect(types).toContain("rollover_start");
    expect(types).toContain("rollover_done");
    expect(types).toContain("bridge_heal");
    expect(JSON.stringify(traced)).not.toContain("mk_ephem_rotate_secret");
  } finally {
    if (prevState === undefined) delete process.env.CURSOR_USE_STATE_DIR;
    else process.env.CURSOR_USE_STATE_DIR = prevState;
    rmSync(home, { recursive: true, force: true });
    rmSync(h.stateDir, { recursive: true, force: true });
  }
});

test("sshBaseArgs sets ServerAlive keepalives and sshExec tears down wedged mux socket on WAIT_TIMEOUT", async () => {
  const args = sshBaseArgs(6);
  expect(args).toContain("ConnectTimeout=6");
  expect(args).toContain("ServerAliveInterval=5");
  expect(args).toContain("ServerAliveCountMax=2");

  // Keep stateDir path short (<= 45 bytes for muxDir) so resolveSafeSshMuxArgs enables ControlMaster
  const shortStateDir = mkdtempSync("/tmp/cu-vmx-");
  const binDir = mkdtempSync(join(tmpdir(), "cu-fake-ssh-bin-"));
  const logFile = join(binDir, "ssh-invocations.log");
  const fakeSsh = join(binDir, "ssh");
  writeFileSync(
    fakeSsh,
    [
      "#!/bin/sh",
      `printf '%s\\n' "$*" >> "${logFile}"`,
      'for arg in "$@"; do',
      '  if [ "$arg" = "exit" ]; then exit 0; fi',
      "done",
      "exec sleep 2",
    ].join("\n") + "\n",
  );
  chmodSync(fakeSsh, 0o755);

  const prevState = process.env.CURSOR_USE_STATE_DIR;
  const prevPath = process.env.PATH;
  process.env.CURSOR_USE_STATE_DIR = shortStateDir;
  process.env.PATH = `${binDir}:${prevPath ?? ""}`;
  try {
    expect(resolveSafeSshMuxArgs().length).toBeGreaterThan(0);
    const transport = makeVmTransport();
    const res = await Effect.runPromise(
      Effect.result(
        transport.sshExec({
          host: "100.64.9.42",
          user: "ubuntu",
          remoteCommand: "true",
          connectTimeoutSeconds: 1,
          timeoutSeconds: 0.05,
        }),
      ),
    );
    expect(res._tag).toBe("Failure");
    if (res._tag === "Failure") {
      expect(res.failure.code).toBe("WAIT_TIMEOUT");
    }
    const invocations = readFileSync(logFile, "utf8").trim().split("\n");
    expect(invocations.some((line) => line.includes("-O exit ubuntu@100.64.9.42"))).toBe(true);
  } finally {
    if (prevState === undefined) delete process.env.CURSOR_USE_STATE_DIR;
    else process.env.CURSOR_USE_STATE_DIR = prevState;
    if (prevPath === undefined) delete process.env.PATH;
    else process.env.PATH = prevPath;
    rmSync(shortStateDir, { recursive: true, force: true });
    rmSync(binDir, { recursive: true, force: true });
  }
});

test("caller-key grace shrinks with a compressed TTL and vm up mints at T=0", async () => {
  expect(callerKeyGraceSeconds(90)).toBe(30);
  expect(callerKeyGraceSeconds(3_600)).toBe(120);
  expect(callerKeyGraceSeconds(86_400)).toBe(120);

  const home = mkdtempSync(join(tmpdir(), "cursor-use-key-home-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({
    version: 2,
    vm: { tailscaleTag: "tag:cursor-cloud", defaultTtlSeconds: 1800, sshUser: "ubuntu" },
  }));
  const helper = join(home, "caller-key-helper");
  writeFileSync(helper, "#!/bin/sh\nif [ \"$1\" = \"mint\" ]; then printf '%s\\n' 'mk_ephem_initial'; exit 0; fi\nexit 0\n");
  chmodSync(helper, 0o755);
  const h = makeMockVmHarness({
    home,
    peers: [{ ip: "100.88.1.9", hostName: "cursor-cloud-vm01", online: true, tags: ["tag:cursor-cloud"] }],
  });
  const prevState = process.env.CURSOR_USE_STATE_DIR;
  const prevHelperEnv = process.env.CURSOR_USE_CALLER_KEY_HELPER;
  process.env.CURSOR_USE_STATE_DIR = h.stateDir;
  delete process.env.CURSOR_USE_CALLER_KEY_HELPER;
  try {
    const up = await h.run(vmUp({
      env: "common",
      name: "key-main",
      ttlSeconds: 1800,
      requestId: "req-key-0",
      delegatePool: 1,
      delegateEndpoint: "tcp://127.0.0.1:9",
      callerKeyLabel: "slot-zero",
      callerKeyTtlSeconds: 90,
      callerKeyHelper: helper,
      __delegationStateDir: h.stateDir,
    }));
    if (!("agentId" in up) || typeof up.agentId !== "string") throw new Error("expected agent");
    const installed = h.sshCalls.find((call) => call.remoteCommand.includes("ephem.key"));
    expect(installed).toBeTruthy();
    const stdin = installed?.stdin ? new TextDecoder().decode(installed.stdin) : "";
    expect(stdin).toContain("mk_ephem_initial");
    const pin = await Effect.runPromise(h.store.getPin(up.agentId));
    expect(pin?.callerKeyActiveLabel).toBe("slot-zero");
    expect(pin?.callerKeyExpiresAtEpoch).toBe(h.getNowEpoch() + 90);
    const traced = queryLifecycleEvents({ stateDir: h.stateDir, selector: up.agentId });
    const minted = traced.find((event) => event.eventType === "caller_key_rotate");
    expect(minted?.details).toMatchObject({ phase: "initial_mint", newKeyId: "slot-zero" });
    expect(JSON.stringify(traced)).not.toContain("mk_ephem_initial");

    await expect(h.run(vmUp({
      env: "common",
      name: "key-missing",
      ttlSeconds: 1800,
      requestId: "req-key-missing",
      delegatePool: 1,
      delegateEndpoint: "tcp://127.0.0.1:9",
      callerKeyLabel: "slot-zero",
      __delegationStateDir: h.stateDir,
    }))).rejects.toMatchObject({ code: "CALLER_KEY_HELPER_MISSING" });
  } finally {
    if (prevState === undefined) delete process.env.CURSOR_USE_STATE_DIR;
    else process.env.CURSOR_USE_STATE_DIR = prevState;
    if (prevHelperEnv === undefined) delete process.env.CURSOR_USE_CALLER_KEY_HELPER;
    else process.env.CURSOR_USE_CALLER_KEY_HELPER = prevHelperEnv;
    rmSync(home, { recursive: true, force: true });
    rmSync(h.stateDir, { recursive: true, force: true });
  }
});
