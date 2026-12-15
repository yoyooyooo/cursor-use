import { expect, test } from "bun:test";
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer, Stream } from "effect";
import { ArtifactDownloader } from "../src/artifact-download.ts";
import { CursorApi } from "../src/cursor-api.ts";
import { deleteAgent, launchBody, listReceipts } from "../src/operations.ts";
import { atomicWriteSh, makeReceiptStore, ReceiptStore, type VmReceiptInfo } from "../src/receipts.ts";
import {
  buildVmLeasePrompt,
  listVms,
  normalizeLocalSyncOperand,
  parseVmLabels,
  resolveSafeSshMuxArgs,
  validateVmName,
  VM_IDENTITY_JSON_PATH,
  VM_LEASE_EXPIRES_PATH,
  VM_LEASE_JSON_PATH,
  vmDown,
  vmExec,
  vmSsh,
  vmSync,
  VmTransport,
  vmUp,
  type ExecResult,
  type TailscalePeer,
} from "../src/vm.ts";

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
  readonly realShHome?: string;
  readonly legacyProbeOnly?: boolean;
  readonly rehydrateOnWake?: boolean;
} = {}) {
  const PERSIST = "/home/ubuntu/.cursor-use-vm.json";
  const home = options.home ?? mkdtempSync(join(tmpdir(), "cursor-use-vm-home-"));
  const stateDir = mkdtempSync(join(tmpdir(), "cursor-use-vm-state-"));
  const store = makeReceiptStore(stateDir);

  const remoteFiles = new Map<string, Map<string, string>>();
  const ensureHostFiles = (host: string) => {
    if (!remoteFiles.has(host)) remoteFiles.set(host, new Map());
    return remoteFiles.get(host)!;
  };

  const peers: TailscalePeer[] = [...(options.peers ?? [])];
  const apiCalls: Array<{ method: string; path: string; body?: unknown }> = [];
  const sshCalls: Array<{ host: string; user: string; remoteCommand: string }> = [];
  const rsyncCalls: Array<{ source: string; destination: string; deleteExtraneous?: boolean | undefined }> = [];
  const scpCalls: Array<{ source: string; destination: string }> = [];

  let activeRunStatus = "RUNNING";
  let agentStatus = options.initialAgentStatus ?? "ACTIVE";
  let latestAgentId = "bc-existing-vm";
  let latestRunId = "run-existing-1";
  let latestNonce = "00000000-0000-0000-0000-000000000000";
  let nowEpoch = 1_800_000_000;

  const extractNonceAndSeedVm = (promptText: string) => {
    const m = promptText.match(/'"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"'/i);
    if (m?.[1]) latestNonce = m[1];
    const actualHost = options.vmActualHost ?? (options.sshReachable === false ? "" : "100.88.1.9");
    if (actualHost) {
      const files = ensureHostFiles(actualHost);
      files.set(VM_LEASE_EXPIRES_PATH, String(nowEpoch + 1800));
      files.set(VM_LEASE_JSON_PATH, JSON.stringify({
        version: 1,
        nonce: latestNonce,
        agentId: latestAgentId,
        host: actualHost,
        hostname: "cursor-cloud-vm01",
        user: "ubuntu",
        startedAtEpoch: nowEpoch,
        expiresAtEpoch: nowEpoch + 1800,
        ttlSeconds: 1800,
      }));
      files.set(PERSIST, files.get(VM_LEASE_JSON_PATH)!);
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
        latestRunId = "run-vm-launched-1";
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
      if (method === "POST" && path === `/v1/agents/${latestAgentId}/unarchive`) {
        agentStatus = "IDLE";
        return { id: latestAgentId };
      }
      if (method === "POST" && path === `/v1/agents/${latestAgentId}/archive`) {
        agentStatus = "ARCHIVED";
        return { id: latestAgentId };
      }
      if (method === "DELETE" && path.startsWith("/v1/agents/")) {
        const id = decodeURIComponent(path.slice("/v1/agents/".length));
        return { id };
      }
      if (method === "POST" && path === `/v1/agents/${latestAgentId}/runs`) {
        const payload = body as { prompt?: { text?: string } };
        latestRunId = "run-vm-woken-2";
        agentStatus = "ACTIVE";
        activeRunStatus = "RUNNING";
        if (options.rehydrateOnWake && !peers.some((p) => p.ip === "100.88.1.9" && p.online)) {
          const idx = peers.findIndex((p) => p.ip === "100.88.1.9");
          const wokePeer: TailscalePeer = { ip: "100.88.1.9", hostName: "rehydrated", online: true, tags: ["tag:cursor-cloud"] };
          if (idx >= 0) peers[idx] = wokePeer; else peers.push(wokePeer);
        }
        extractNonceAndSeedVm(payload.prompt?.text ?? "");
        return { run: { id: latestRunId, agentId: latestAgentId, status: activeRunStatus } };
      }
      if (method === "GET" && (path === `/v1/agents/${latestAgentId}` || path === "/v1/agents/bc-existing-vm")) {
        const reqId = decodeURIComponent(path.slice("/v1/agents/".length));
        return {
          id: reqId,
          status: agentStatus,
          latestRunId: reqId === "bc-existing-vm" && latestAgentId !== "bc-existing-vm" ? "run-unrelated-coding-task" : latestRunId,
          env: { type: "cloud", name: "common" },
          repos: [],
        };
      }
      if (method === "GET" && path === `/v1/agents/${latestAgentId}/runs/${latestRunId}`) {
        return {
          id: latestRunId,
          agentId: latestAgentId,
          status: activeRunStatus,
          result: activeRunStatus === "FINISHED" ? "VM lease released." : null,
        };
      }
      if (method === "POST" && path === `/v1/agents/${latestAgentId}/runs/${latestRunId}/cancel`) {
        activeRunStatus = "CANCELLED";
        return { id: latestRunId };
      }
      if (method === "GET" && path.startsWith(`/v1/agents/${latestAgentId}/usage`)) {
        return {
          totalUsage: { inputTokens: 800, outputTokens: 120, totalTokens: 920 },
          cost: { rawCostCents: 0.42, chargedCents: 0 },
        };
      }
      if (method === "GET" && path === `/v1/agents/${latestAgentId}/artifacts`) {
        return { items: [{ path: "artifacts/cursor-use-lease.json", sizeBytes: 128 }] };
      }
      if (method === "GET" && path.startsWith(`/v1/agents/${latestAgentId}/artifacts/download`)) {
        return { url: "https://cloud-agent-artifacts.s3.amazonaws.com/lease.json" };
      }
      throw new Error(`Unexpected API call: ${method} ${path}`);
    }),
    events: () => {
      const hostIp = options.sseReadyHostOverride !== undefined
        ? options.sseReadyHostOverride
        : (options.sshReachable === false ? "" : "100.88.1.9");
      const readyLine = `CURSOR_USE_VM_READY ${JSON.stringify({
        version: 1,
        nonce: latestNonce,
        agentId: latestAgentId,
        host: hostIp,
        hostname: "cursor-cloud-vm01",
        user: "ubuntu",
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
    tailscalePeers: () => Effect.succeed(peers),
    hasLocalBinary: (bin) => Effect.succeed(bin === "rsync" ? (options.localHasRsync ?? true) : true),
    sshExec: ({ host, user, remoteCommand }) => Effect.sync((): ExecResult => {
      sshCalls.push({ host, user, remoteCommand });
      if (options.realShHome) {
        const p = Bun.spawnSync(["/bin/sh", "-c", remoteCommand.replaceAll(VM_LEASE_EXPIRES_PATH, join(options.realShHome, "n.e")).replaceAll(VM_LEASE_JSON_PATH, join(options.realShHome, "n.j"))], { env: { ...process.env, HOME: options.realShHome }, stdout: "pipe" });
        return { exitCode: p.exitCode, stdout: new TextDecoder().decode(p.stdout), stderr: "" };
      }
      if (options.sshReachable === false || options.unreachableHosts?.includes(host)) {
        return { exitCode: 255, stdout: "", stderr: "Connection timed out" };
      }
      const files = ensureHostFiles(host);
      // Probe script
      if (remoteCommand.includes("---JSON---")) {
        const exp = files.get(VM_LEASE_EXPIRES_PATH) ?? "";
        const json = files.get(VM_LEASE_JSON_PATH) ?? "{}";
        const hasRsync = (options.remoteHasRsync ?? true) ? "1" : "0";
        return {
          exitCode: 0,
          stdout: options.legacyProbeOnly
            ? `NOW=${nowEpoch}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\nEXP=${exp}\n---JSON---\n${json}\n`
            : `NOW=${nowEpoch}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\nEXP=${exp}\n---JSON---\n${json}\n---CURSOR_USE_PERSIST_JSON---\n${files.get(PERSIST) ?? "{}"}\n`,
          stderr: "",
        };
      }
      // Stamp lease script
      if (remoteCommand.includes("base64 -d") && remoteCommand.includes(VM_LEASE_JSON_PATH)) {
        const nonceCheck = remoteCommand.match(/grep -Fq '"nonce":"([A-Za-z0-9-]+)"'/);
        if (nonceCheck?.[1]) {
          const existingJson = (files.get(VM_LEASE_JSON_PATH) ?? "") + (files.get(PERSIST) ?? "");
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
        const stM = remoteCommand.match(/startedAtEpoch\\":(\d+)/) ?? remoteCommand.match(/startedAtEpoch":(\d+)/);
        const fullJson = JSON.stringify({
          ...parsedBase,
          hostname: "cursor-cloud-vm01",
          startedAtEpoch: stM?.[1] ? Number(stM[1]) : nowEpoch,
          expiresAtEpoch: exp,
        });
        files.set(VM_LEASE_EXPIRES_PATH, String(exp));
        files.set(VM_LEASE_JSON_PATH, fullJson);
        files.set(PERSIST, fullJson);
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
      // Remove lease file (vm down / vm exec --release)
      if (remoteCommand.includes(`rm -f ${VM_LEASE_EXPIRES_PATH}`)) {
        files.delete(VM_LEASE_EXPIRES_PATH);
        const im = remoteCommand.match(/IDLE=(\d+)/), idle = im?.[1] ? Number(im[1]) : nowEpoch;
        const bm = remoteCommand.match(/printf %s ([A-Za-z0-9+/=]+) \| base64 -d/);
        if (bm?.[1]) {
          const base = JSON.parse(Buffer.from(bm[1], "base64").toString("utf8")) as Record<string, unknown>;
          files.set(PERSIST, JSON.stringify({ ...base, startedAtEpoch: base.startedAtEpoch ?? nowEpoch, hostname: "cursor-cloud-vm01", idleSinceEpoch: idle }));
        }
        activeRunStatus = "FINISHED";
        agentStatus = "IDLE";
        return { exitCode: 0, stdout: `${idle}\n`, stderr: "" };
      }
      // Generic user command in vmExec
      if (remoteCommand.includes("exit 7")) {
        return { exitCode: 7, stdout: "partial", stderr: "boom" };
      }
      return { exitCode: 0, stdout: `ran:${remoteCommand}\n`, stderr: "" };
    }),
    sshInteractive: () => Effect.succeed(0),
    rsyncTransfer: (req) => Effect.sync(() => {
      rsyncCalls.push(req);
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

  const layer = Layer.mergeAll(
    Layer.succeed(CursorApi, api),
    Layer.succeed(ReceiptStore, store),
    Layer.succeed(VmTransport, transport),
    Layer.succeed(ArtifactDownloader, downloader),
  );

  const run = <A, E>(eff: Effect.Effect<A, E, CursorApi | ReceiptStore | VmTransport | ArtifactDownloader>, apiKey: string | null = "test-key") => {
    const prevHome = process.env.HOME;
    const prevKey = process.env.CURSOR_API_KEY;
    process.env.HOME = home;
    if (apiKey === null) delete process.env.CURSOR_API_KEY; else process.env.CURSOR_API_KEY = apiKey;
    return Effect.runPromise(eff.pipe(Effect.provide(layer))).finally(() => {
      if (prevHome === undefined) delete process.env.HOME; else process.env.HOME = prevHome;
      if (prevKey === undefined) delete process.env.CURSOR_API_KEY; else process.env.CURSOR_API_KEY = prevKey;
    });
  };

  return {
    home,
    store,
    peers,
    remoteFiles,
    ensureHostFiles,
    apiCalls,
    sshCalls,
    rsyncCalls,
    scpCalls,
    setNowEpoch: (v: number) => { nowEpoch = v; },
    setActiveRunStatus: (s: string) => { activeRunStatus = s; },
    getLatestIds: () => ({ agentId: latestAgentId, runId: latestRunId }),
    run,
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

  // Stateless vm list discovers the live VM and remaining TTL
  h.setNowEpoch(1_800_000_300);
  const listed = await h.run(listVms());
  expect(listed.leasedCount).toBe(1);
  expect(listed.items[0]).toMatchObject({
    host: "100.88.1.9",
    leased: true,
    remainingSeconds: 1500,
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
  // Colon-bearing local filename is prefixed with './' so rsync/scp never treat it as host:path!
  expect(h.rsyncCalls[0]).toMatchObject({ source: "./report:2026.txt", destination: "ubuntu@100.88.1.9:/tmp/report.txt" });

  const pullRes = await h.run(vmSync({ direction: "pull", source: "/tmp/out.json", destination: "./out.json" }));
  expect(pullRes).toMatchObject({ direction: "pull", driver: "rsync", host: "100.88.1.9" });

  // Zero-ID vm up --ttl 3600 hot-extends over SSH with 0 API POSTs and 0 tokens!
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

  // vm down removes lease file over SSH, pulls S3 artifacts, records telemetry, and archives!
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

  // After vm down removed .expires, historical lease.json does NOT resurrect leased=true!
  const afterDownList = await h.run(listVms());
  expect(afterDownList.leasedCount).toBe(0);
  expect(afterDownList.items[0]?.leased).toBe(false);
  expect(afterDownList.items[0]?.remainingSeconds).toBe(0);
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

  // Explicit vm up on a busy non-SSH agent rejects with CONFLICT (agent_busy) instead of faking an extension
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

  // 0 online VMs -> NOT_FOUND
  let zeroError: unknown;
  try { await h.run(vmExec({ argv: ["true"] })); } catch (err) { zeroError = err; }
  expect(zeroError).toMatchObject({ code: "NOT_FOUND", nextStep: "run-vm-up" });

  // 2 online VMs where 1 refuses SSH STILL fails closed with AMBIGUOUS_VM!
  for (const ip of ["100.88.1.10", "100.88.1.11"]) {
    h.peers.push({ ip, hostName: `vm-${ip}`, online: true, tags: ["tag:cursor-cloud"] });
    h.ensureHostFiles(ip).set(VM_LEASE_EXPIRES_PATH, "1800001800");
    h.ensureHostFiles(ip).set(VM_LEASE_JSON_PATH, JSON.stringify({ version: 1, agentId: `bc-${ip.replace(/\./g, "-")}`, requestId: `req-${ip}` }));
  }
  let ambigError: unknown;
  try { await h.run(vmExec({ argv: ["true"] })); } catch (err) { ambigError = err; }
  expect(ambigError).toMatchObject({ code: "AMBIGUOUS_VM" });

  // Cross-machine --request-id resolution picks exact peer even when local SQLite has 0 receipts!
  // Also verifies scp fallback when remoteHasRsync is false!
  const synced = await h.run(vmSync({
    direction: "push",
    requestId: "req-100.88.1.11",
    source: "./hello.txt",
    destination: "/tmp/hello.txt",
  }));
  expect(synced).toMatchObject({ driver: "scp", host: "100.88.1.11" });
  expect(h.scpCalls).toHaveLength(1);

  // Waking an ARCHIVED + frozen VM unarchives and sends follow-up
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

  // Spoofed SSE host not in tailscalePeers() must never receive an SSH call or be saved in receipt
  const spoofHarness = makeMockVmHarness({
    sseReadyHostOverride: "198.51.100.77",
    peers: [],
  });
  const spoofLaunch = await spoofHarness.run(vmUp({ scratch: true, requestId: "spoof-host-test" }));
  expect(spoofLaunch).toMatchObject({ mode: "launched", transport: "control-plane-only", syncDriver: "artifacts" });
  expect(spoofHarness.sshCalls).toHaveLength(0);
  const savedSpoofReceipt = await Effect.runPromise(spoofHarness.store.get("spoof-host-test"));
  expect(savedSpoofReceipt.vm?.host).toBeUndefined();

  // Spoofed SSE host pointing to a real sibling online tagged VM must NOT overwrite the sibling VM's lease!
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

  // vm down on a VM without a proven leaseRunId must NOT cancel an unrelated active agent.latestRunId!
  const noRunIdDown = await siblingHarness.run(vmDown({ agentId: "bc-existing-vm" }));
  expect(noRunIdDown).toMatchObject({ released: true, releaseMethod: "already-idle" });
  expect(siblingHarness.apiCalls.some((c) => c.path.endsWith("/cancel"))).toBe(false);

  const h = makeMockVmHarness();
  let unconfirmedErr: unknown;
  try { await h.run(deleteAgent("bc-del-1", false)); } catch (e) { unconfirmedErr = e; }
  expect(unconfirmedErr).toMatchObject({ code: "INVALID_INPUT" });
  const deleted = await h.run(deleteAgent("bc-del-1", true));
  expect(deleted).toMatchObject({ id: "bc-del-1", deleted: true });

  // Seed two receipts and verify listReceipts filters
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

const PERSIST_P = "/home/ubuntu/.cursor-use-vm.json";
const expectFault = async (p: Promise<unknown>, code: string) => {
  let err: unknown;
  try { await p; } catch (e) { err = e; }
  expect(err).toMatchObject({ code });
};

test("S2 persistent identity, --name/--label guards, WAITING_FOR_BACKGROUND_WORK, TOCTOU symlink guard, and frozen auto-wake", async () => {
  expect(VM_IDENTITY_JSON_PATH).toBe("$HOME/.cursor-use-vm.json");
  for (const ok of ["a", "0", "wk-a", "vm.01_builder-prod", `a${"b".repeat(61)}9`]) expect(await Effect.runPromise(validateVmName(ok))).toBe(ok);
  for (const bad of ["", "-a", "a-", ".a", "a.", "_a", "a_", "Upper", " a", "a ", "a b", "a/b", `a${"b".repeat(62)}9`]) await expectFault(Effect.runPromise(validateVmName(bad)), "INVALID_INPUT");
  expect(await Effect.runPromise(parseVmLabels([]))).toEqual({});
  expect(await Effect.runPromise(parseVmLabels(["role=builder", "shard=1,url=https://a.b/c@1:2_3-4"]))).toEqual({ role: "builder", shard: "1", url: "https://a.b/c@1:2_3-4" });
  for (const bad of [[""], ["noeq"], ["=v"], ["k="], ["k=v,"], [",k=v"], ["k=v,,x=1"], ["Bad=v"], ["-k=v"], ["k=a b"], ['k="q"'], ["k=a=b"], ["k=a\nb"], [`k=${"x".repeat(129)}`]]) await expectFault(Effect.runPromise(parseVmLabels(bad)), "INVALID_INPUT");

  const prompt = buildVmLeasePrompt({ ttlSeconds: 86400, nonce: "11111111-2222-3333-4444-555555555555", vmName: "wk-24h", labels: { role: "builder" } });
  for (const s of ['PERSIST_JSON_PATH="${HOME:-/home/ubuntu}/.cursor-use-vm.json"', "umask 077", '[ ! -L "$PERSIST_JSON_PATH" ]', "if [ -L ", "TIMEOUT_BEHAVIOR_BACKGROUND", "DO NOT start another hold loop", "VM lease active in background.", "WAITING_FOR_BACKGROUND_WORK"]) expect(prompt).toContain(s);
  expect(prompt).not.toContain("'${HOME:-/home/ubuntu}/.cursor-use-vm.json'");

  // P1-2 & P0-1 & P2-1: Real /bin/sh 0600 probe, symlink TOCTOU exit 4 with zero leaked .tmp.$$, array/empty-string/bounds sanitization
  const fh = mkdtempSync(join(tmpdir(), "cu-sh-"));
  try {
    const pf = join(fh, ".cursor-use-vm.json");
    writeFileSync(pf, JSON.stringify({ version: 1, agentId: "bc-t", requestId: "req-t", environmentName: "common", vmName: "wk-t", labels: { role: "builder" }, startedAtEpoch: 1_800_000_000, idleSinceEpoch: 1_800_000_600 }), { mode: 0o600 });
    chmodSync(pf, 0o600);
    expect(lstatSync(pf).mode & 0o777).toBe(0o600);
    // Simulate buildVmLeasePrompt empty-string READY_JSON in /tmp/cursor-use-lease.json: must NOT clobber agentId/requestId/environmentName!
    writeFileSync(join(fh, "n.j"), JSON.stringify({ version: 1, nonce: "n-1", agentId: "", requestId: "", environmentName: "", vmName: "wk-t" }));
    const shH = makeMockVmHarness({ home: fh, realShHome: fh, peers: [{ ip: "100.99.1.1", hostName: "sh", online: true, tags: ["tag:cursor-cloud"] }] });
    expect((await shH.run(listVms({ tailscaleTag: "tag:cursor-cloud" }), null)).items[0]).toMatchObject({
      agentId: "bc-t", requestId: "req-t", environmentName: "common", vmName: "wk-t", labels: { role: "builder" },
      startedAt: new Date(1_800_000_000 * 1000).toISOString(), idleSinceEpoch: 1_800_000_600,
    });
    // JSON array in /tmp/cursor-use-lease.json and out-of-bounds startedAtEpoch (9e15) must never throw RangeError or clobber persist meta
    writeFileSync(join(fh, "n.j"), "[\"bad-array\"]");
    writeFileSync(pf, JSON.stringify({ version: 1, agentId: "bc-bounds", vmName: "wk-bounds", startedAtEpoch: 9e15 }));
    const bItem = (await shH.run(listVms({ tailscaleTag: "tag:cursor-cloud" }), null)).items[0]!;
    expect(bItem).toMatchObject({ agentId: "bc-bounds", vmName: "wk-bounds" });
    expect(bItem.startedAt).toBeUndefined();

    // Symlink TOCTOU guard under /bin/sh `set -eu`: exits 4, preserves target, and leaks 0 .tmp.* files
    const victim = join(fh, "victim.txt");
    writeFileSync(victim, "SAFE");
    rmSync(pf);
    symlinkSync(victim, pf);
    const symRun = Bun.spawnSync(["/bin/sh", "-c", ["set -eu; umask 077", 'DST="$HOME/.cursor-use-vm.json"', ...atomicWriteSh('"$DST"', '{"pwn":1}')].join("\n")], { env: { ...process.env, HOME: fh } });
    expect(symRun.exitCode).toBe(4);
    expect(readFileSync(victim, "utf8")).toBe("SAFE");
    expect(readdirSync(fh).filter((f) => f.includes(".tmp."))).toEqual([]);
  } finally { rmSync(fh, { recursive: true, force: true }); }

  // P0-1: Legacy ---JSON--- probe output without ---CURSOR_USE_PERSIST_JSON--- delimiter
  const legH = makeMockVmHarness({ legacyProbeOnly: true, peers: [{ ip: "100.77.1.1", hostName: "leg", online: true, tags: ["tag:cursor-cloud"] }] });
  legH.ensureHostFiles("100.77.1.1").set(VM_LEASE_JSON_PATH, JSON.stringify({ version: 1, agentId: "bc-leg", vmName: "wk-leg" }));
  expect((await legH.run(listVms({ tailscaleTag: "tag:cursor-cloud" }), null)).items[0]).toMatchObject({ agentId: "bc-leg", vmName: "wk-leg" });

  const home = mkdtempSync(join(tmpdir(), "cu-s2-"));
  mkdirSync(join(home, ".cursor-use"));
  writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({ version: 2, modelRoles: { flash: ["deepseek-v41-flash-1017:max"] }, vm: { tailscaleTag: "tag:cursor-cloud" } }));
  const h = makeMockVmHarness({ home, rehydrateOnWake: true, interactiveTty: true, peers: [{ ip: "100.88.1.9", hostName: "vm01", online: true, tags: ["tag:cursor-cloud"] }] });

  // P2-2: --dry-run prompt parity
  const dryPlain = await h.run(vmUp({ env: "common", dryRun: true }));
  const dryNamed = await h.run(vmUp({ env: "common", name: "wk-a", labels: ["role=builder"], dryRun: true }));
  if (!("dryRun" in dryPlain) || !("dryRun" in dryNamed)) throw new Error("dry");
  expect(dryNamed.promptBytes).toBeGreaterThan(dryPlain.promptBytes);
  expect(dryNamed.vm).toMatchObject({ vmName: "wk-a", labels: { role: "builder" } });

  const up = await h.run(vmUp({ env: "common", name: "wk-a", labels: ["role=builder", "shard=1"], requestId: "req-a1" }));
  expect(up).toMatchObject({ mode: "launched", vmName: "wk-a", labels: { role: "builder", shard: "1" }, host: "100.88.1.9" });
  if ("dryRun" in up) throw new Error("live");
  expect(h.apiCalls.find((c) => c.method === "POST" && c.path === "/v1/agents")?.body).toMatchObject({ name: "wk-a" });

  const hf = h.ensureHostFiles("100.88.1.9");
  expect(JSON.parse(hf.get(VM_LEASE_JSON_PATH) ?? "{}")).toMatchObject({ vmName: "wk-a", labels: { role: "builder", shard: "1" }, startedAtEpoch: 1_800_000_000 });
  expect(JSON.parse(hf.get(PERSIST_P) ?? "{}")).toMatchObject({ vmName: "wk-a", labels: { role: "builder", shard: "1" }, startedAtEpoch: 1_800_000_000 });
  const vmRec: VmReceiptInfo | undefined = (await Effect.runPromise(h.store.get("req-a1"))).vm;
  expect(vmRec).toMatchObject({ vmName: "wk-a", labels: { role: "builder", shard: "1" }, startedAtEpoch: 1_800_000_000 });

  // P1-3: --request-id replay does NOT trigger DUPLICATE_VM_NAME on its own VM and preserves startedAtEpoch
  h.setNowEpoch(1_800_000_120);
  const replayed = await h.run(vmUp({ env: "common", name: "wk-a", labels: ["role=builder", "shard=1"], requestId: "req-a1" }));
  expect(replayed).toMatchObject({ mode: "extended", replayed: true, vmName: "wk-a" });
  expect(JSON.parse(hf.get(PERSIST_P) ?? "{}")).toMatchObject({ startedAtEpoch: 1_800_000_000 });

  const nCalls = h.apiCalls.length;
  await expectFault(h.run(vmUp({ env: "common", name: "wk-a", requestId: "req-dup" })), "DUPLICATE_VM_NAME");
  expect(h.apiCalls.length).toBe(nCalls);

  // P1-3: Upfront selector mutual exclusion
  await expectFault(h.run(vmExec({ name: "wk-a", agentId: up.agentId, argv: ["true"] })), "INVALID_INPUT");
  await expectFault(h.run(vmExec({ name: "wk-a", requestId: "req-a1", argv: ["true"] })), "INVALID_INPUT");
  await expectFault(h.run(vmDown({ agentId: up.agentId, requestId: "req-a1" })), "INVALID_INPUT");

  // Cross-machine stateless discovery & operations
  const b = makeMockVmHarness({ home, peers: [{ ip: "100.88.42.77", hostName: "ta", online: true, tags: ["tag:cursor-cloud"] }, { ip: "100.88.42.78", hostName: "tb", online: true, tags: ["tag:cursor-cloud"] }] });
  b.ensureHostFiles("100.88.42.77").set(PERSIST_P, hf.get(PERSIST_P)!);
  b.ensureHostFiles("100.88.42.77").set(VM_LEASE_EXPIRES_PATH, hf.get(VM_LEASE_EXPIRES_PATH)!);
  b.ensureHostFiles("100.88.42.78").set(PERSIST_P, JSON.stringify({ version: 1, agentId: "bc-b", vmName: "wk-b", labels: { role: "builder", shard: "2" }, startedAtEpoch: 1_800_000_100, idleSinceEpoch: 1_800_000_050 }));
  b.ensureHostFiles("100.88.42.78").set(VM_LEASE_EXPIRES_PATH, hf.get(VM_LEASE_EXPIRES_PATH)!);

  const allB = await b.run(listVms(), null);
  expect(allB.items.find((i) => i.host === "100.88.42.77")).toMatchObject({ agentId: up.agentId, vmName: "wk-a", labels: { role: "builder", shard: "1" }, startedAt: new Date(1_800_000_000 * 1000).toISOString() });
  expect(allB.items.find((i) => i.host === "100.88.42.78")?.idleSinceEpoch).toBeUndefined();
  expect((await b.run(listVms({ name: "wk-a" }), null)).items).toHaveLength(1);
  expect((await b.run(listVms({ labels: ["role=builder", "shard=2"] }), null)).items[0]?.vmName).toBe("wk-b");

  expect(await b.run(vmExec({ name: "wk-a", argv: ["true"] }), null)).toMatchObject({ host: "100.88.42.77" });
  expect(await b.run(vmSync({ direction: "push", name: "wk-b", source: "./a", destination: "/tmp/a" }), null)).toMatchObject({ host: "100.88.42.78" });
  expect(await b.run(vmSync({ direction: "pull", name: "wk-a", source: "/tmp/a", destination: "./a" }), null)).toMatchObject({ host: "100.88.42.77" });
  expect(await b.run(vmSsh({ name: "wk-b", printOnly: true }), null)).toMatchObject({ host: "100.88.42.78" });
  expect(await b.run(vmUp({ name: "wk-a", labels: ["tier=gold"], ttlSeconds: 3600 }), null)).toMatchObject({ mode: "extended", vmName: "wk-a", labels: { role: "builder", shard: "1", tier: "gold" } });

  await expectFault(b.run(vmUp({ agentId: up.agentId, name: "wk-b", ttlSeconds: 3600 }), null), "DUPLICATE_VM_NAME");
  b.peers.push({ ip: "100.88.42.79", hostName: "dup", online: true, tags: ["tag:cursor-cloud"] });
  b.ensureHostFiles("100.88.42.79").set(PERSIST_P, JSON.stringify({ version: 1, agentId: "bc-b2", vmName: "wk-b" }));
  await expectFault(b.run(vmExec({ name: "wk-b", argv: ["true"] }), null), "AMBIGUOUS_VM_NAME");
  await expectFault(b.run(vmUp({ name: "wk-b", ttlSeconds: 3600 }), null), "AMBIGUOUS_VM_NAME");

  // P1-1: vmExec --release stamps idleSinceEpoch in both ~/.cursor-use-vm.json and SQLite, and re-leasing clears idleSinceEpoch in SQLite
  h.setNowEpoch(1_800_000_500);
  expect(await h.run(vmExec({ name: "wk-a", argv: ["true"], release: true }))).toMatchObject({ released: true });
  expect(JSON.parse(hf.get(PERSIST_P) ?? "{}")).toMatchObject({ vmName: "wk-a", idleSinceEpoch: 1_800_000_500 });
  expect((await Effect.runPromise(h.store.get("req-a1"))).vm?.idleSinceEpoch).toBe(1_800_000_500);

  // Re-lease and verify listVms clears stale SQLite idleSinceEpoch when leased === true
  h.setNowEpoch(1_800_000_600);
  await h.run(vmUp({ name: "wk-a", ttlSeconds: 1800 }));
  await Effect.runPromise(h.store.recordVmByAgent(up.agentId!, { idleSinceEpoch: 1_800_000_500 }));
  expect((await h.run(listVms({ name: "wk-a" }))).items[0]?.idleSinceEpoch).toBeUndefined();
  expect((await Effect.runPromise(h.store.get("req-a1"))).vm?.idleSinceEpoch).toBeUndefined();

  // P1-1: vm down stamps idleSinceEpoch, and subsequent vm down --archive on already-idle VM preserves original idleSinceEpoch
  h.setNowEpoch(1_800_000_750);
  expect(await h.run(vmDown({ name: "wk-a" }))).toMatchObject({ released: true });
  expect(JSON.parse(hf.get(PERSIST_P) ?? "{}")).toMatchObject({ vmName: "wk-a", idleSinceEpoch: 1_800_000_750 });
  expect((await Effect.runPromise(h.store.get("req-a1"))).vm?.idleSinceEpoch).toBe(1_800_000_750);
  h.setNowEpoch(1_800_000_900);
  expect(await h.run(vmDown({ name: "wk-a", archive: true }))).toMatchObject({ released: true, archived: true });
  expect(JSON.parse(hf.get(PERSIST_P) ?? "{}")).toMatchObject({ vmName: "wk-a", idleSinceEpoch: 1_800_000_750 });
  expect((await Effect.runPromise(h.store.get("req-a1"))).vm?.idleSinceEpoch).toBe(1_800_000_750);

  // P0-2 & P1-1: Newer follow-up/steer submitted receipts with vm: undefined do NOT shadow vmName/labels, and listVms --all --name/--label matches offline peers
  const iso = new Date().toISOString();
  await Effect.runPromise(h.store.prepare({ requestId: "req-fu-shadow", operation: "follow-up", account: "42", fingerprint: "fu-shadow", agentId: up.agentId!, runId: "run-fu-9", runAttribution: "confirmed", state: "submitted", createdAt: iso, updatedAt: iso }));
  h.peers[0] = { ip: "100.88.1.9", hostName: "vm01", online: false, tags: ["tag:cursor-cloud"] };
  const offListed = await h.run(listVms({ all: true, name: "wk-a", labels: ["role=builder"] }));
  expect(offListed.items).toHaveLength(1);
  expect(offListed.items[0]).toMatchObject({ online: false, vmName: "wk-a", labels: { role: "builder", shard: "1" }, idleSinceEpoch: 1_800_000_750 });

  // Offline S3 artifact pull by --name without waking, and unknown --name fails with VM_NOT_FOUND
  await expectFault(h.run(vmExec({ name: "no-such-vm", argv: ["true"] })), "VM_NOT_FOUND");
  expect(await h.run(vmSync({ direction: "pull", name: "wk-a", source: "/opt/cursor/artifacts/cursor-use-lease.json", destination: join(mkdtempSync(join(tmpdir(), "cu-p-")), "l.json") }))).toMatchObject({ driver: "artifacts", agentId: up.agentId });

  // P0-2: Frozen/offline --name auto-wakes in vmExec, vmSync push, and interactive vmSsh!
  h.setNowEpoch(1_800_002_000);
  expect(await h.run(vmExec({ name: "wk-a", argv: ["true"] }))).toMatchObject({ host: "100.88.1.9", woken: true });
  h.peers.splice(0, h.peers.length);
  h.setActiveRunStatus("FINISHED");
  expect(await h.run(vmSync({ direction: "push", name: "wk-a", source: "./src", destination: "/tmp/dst" }))).toMatchObject({ host: "100.88.1.9", woken: true });
  h.peers.splice(0, h.peers.length);
  h.setActiveRunStatus("FINISHED");
  expect(await h.run(vmSsh({ name: "wk-a" }))).toMatchObject({ host: "100.88.1.9", interactiveSessionRan: true });

  // Offline SQLite ambiguity & DELETED exclusion + wake duplicate name guard
  for (const [rid, aid] of [["r-s1", "bc-s1"], ["r-s2", "bc-s2"]] as const) {
    await Effect.runPromise(h.store.prepare({ requestId: rid, operation: "launch", account: "42", fingerprint: rid, agentId: aid, runId: "run-1", runAttribution: "confirmed", state: "submitted", createdAt: iso, updatedAt: iso, vm: { vmName: "wk-s" } }));
  }
  h.peers.splice(0, h.peers.length);
  await expectFault(h.run(vmDown({ name: "wk-s" })), "AMBIGUOUS_VM_NAME");
  await Effect.runPromise(h.store.recordTelemetryByAgent("bc-s1", undefined, { terminalStatus: "DELETED" }));
  h.peers.push({ ip: "100.88.1.9", hostName: "other", online: true, tags: ["tag:cursor-cloud"] });
  hf.delete(VM_LEASE_JSON_PATH);
  hf.set(PERSIST_P, JSON.stringify({ version: 1, agentId: "bc-other", vmName: "wk-s" }));
  await expectFault(h.run(vmUp({ agentId: "bc-s2", ttlSeconds: 1800 })), "DUPLICATE_VM_NAME");
});
