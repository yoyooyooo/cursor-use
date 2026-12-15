import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer, Stream } from "effect";
import { ArtifactDownloader } from "../src/artifact-download.ts";
import { CursorApi } from "../src/cursor-api.ts";
import { deleteAgent, launchBody, listReceipts } from "../src/operations.ts";
import { makeReceiptStore, ReceiptStore } from "../src/receipts.ts";
import {
  listVms,
  normalizeLocalSyncOperand,
  resolveSafeSshMuxArgs,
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
} = {}) {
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
          stdout: `NOW=${nowEpoch}\nHOST=cursor-cloud-vm01\nRSYNC=${hasRsync}\nEXP=${exp}\n---JSON---\n${json}\n`,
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
        const fullJson = JSON.stringify({
          ...parsedBase,
          hostname: "cursor-cloud-vm01",
          startedAtEpoch: nowEpoch,
          expiresAtEpoch: exp,
        });
        files.set(VM_LEASE_EXPIRES_PATH, String(exp));
        files.set(VM_LEASE_JSON_PATH, fullJson);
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
        activeRunStatus = "FINISHED";
        agentStatus = "IDLE";
        return { exitCode: 0, stdout: "", stderr: "" };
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
