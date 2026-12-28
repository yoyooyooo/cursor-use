import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  buildOwnerId,
  buildPrepareRemoteScript,
  detectArchiveCompression,
  executeBurstAction,
  executePostCleanup,
  formatFailureDigest,
  getInput,
  loadTimingsLedger,
  parseCanonicalBuildSlot,
  parseReverseForwards,
  parseSccacheWebdavConfig,
  planAdaptiveBurst,
  resolveBurstAffinity,
  resolvePersistentTimingsPath,
  saveTimingsLedger,
} from "../actions/burst/lib.mjs";

function parseGitHubCommandFile(filePath: string): Record<string, string> {
  if (!existsSync(filePath)) return {};
  const text = readFileSync(filePath, "utf8");
  const out: Record<string, string> = {};
  const lines = text.split("\n");
  let i = 0;
  while (i < lines.length) {
    const line = lines[i] ?? "";
    const match = line.match(/^([^<]+)<<(ghadelim_[a-f0-9]+)$/);
    if (!match) {
      i += 1;
      continue;
    }
    const key = match[1]!;
    const delim = match[2]!;
    i += 1;
    const buf: string[] = [];
    while (i < lines.length && lines[i] !== delim) {
      buf.push(lines[i]!);
      i += 1;
    }
    out[key] = buf.join("\n");
    i += 1;
  }
  return out;
}

describe("cursor-use/actions/burst", () => {
  test("getInput resolves hyphenated and underscored GitHub Actions inputs", () => {
    expect(getInput("shard-cmd", "", { "INPUT_SHARD-CMD": " bun test " })).toBe("bun test");
    expect(getInput("shard-cmd", "", { INPUT_SHARD_CMD: "pytest" })).toBe("pytest");
    expect(getInput("max-vms", "8", {})).toBe("8");
    expect(buildOwnerId({ GITHUB_RUN_ID: "987654321", GITHUB_RUN_ATTEMPT: "2" })).toMatch(
      /^ci-987654321-2-[0-9a-f]{8}$/
    );
  });

  test("planAdaptiveBurst enforces small-workload floor, cold-boot hysteresis, and two-wave split", () => {
    // 1) Small PR <= 25s -> 1 warm VM
    const small = planAdaptiveBurst({
      items: ["a.test.ts", "b.test.ts", "c.test.ts"],
      timings: { items: { "a.test.ts": 5, "b.test.ts": 4, "c.test.ts": 3 } },
      batchTargetSec: 6,
      batchMaxItems: 4,
      sharding: "auto",
      minVms: 1,
      maxVms: 8,
      targetDurationSec: 90,
      hotIdleCount: 4,
      availableQuota: 12,
      coldBurstPolicy: "two-wave",
      hasPrepareCmd: true,
    });
    expect(small.wave1Count).toBe(1);
    expect(small.wave2Count).toBe(0);

    // 2) Medium suite (210s across 30 items, 3 warm VMs) -> stays at 3 warm VMs (cold boot wouldn't save >= 20s)
    const medItems = Array.from({ length: 30 }, (_, i) => `t${i}.test.ts`);
    const medTimings = Object.fromEntries(medItems.map(k => [k, 7]));
    const medium = planAdaptiveBurst({
      items: medItems,
      timings: { items: medTimings, prepSec: 10 },
      batchTargetSec: 8,
      batchMaxItems: 4,
      sharding: "auto",
      minVms: 1,
      maxVms: 10,
      targetDurationSec: 90,
      hotIdleCount: 3,
      availableQuota: 12,
      coldBurstPolicy: "two-wave",
      hasPrepareCmd: true,
    });
    expect(medium.wave1Count).toBe(3);
    expect(medium.wave2Count).toBe(0);

    // 3) Heavy suite (960s across 120 items, 3 warm VMs) -> Wave-1 starts 3 warm VMs, Wave-2 bursts 7 cold VMs
    const heavyItems = Array.from({ length: 120 }, (_, i) => `h${i}.test.ts`);
    const heavyTimings = Object.fromEntries(heavyItems.map(k => [k, 8]));
    const heavy = planAdaptiveBurst({
      items: heavyItems,
      timings: { items: heavyTimings, prepSec: 10 },
      batchTargetSec: 8,
      batchMaxItems: 4,
      sharding: "auto",
      minVms: 1,
      maxVms: 10,
      targetDurationSec: 90,
      hotIdleCount: 3,
      availableQuota: 12,
      coldBurstPolicy: "two-wave",
      hasPrepareCmd: true,
    });
    expect(heavy.wave1Count).toBe(3);
    expect(heavy.wave2Count).toBe(7);
  });

  test("end-to-end UDS broker work-stealing, Slot-0 prepare broadcast, SSH 255 failover, and artifact collection", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-e2e-"));
    const sockPath = join("/tmp", `cb-twin-${process.pid}-${Date.now()}.sock`);
    const brokerCalls: Array<{ verb: string; params: Record<string, unknown> }> = [];

    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        brokerCalls.push({ verb: req.verb, params: req.params });
        if (req.verb === "vm_pool.status") {
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                { id: "slot-01", env: "env-linux", state: "hot-idle", host: "" },
                { id: "slot-02", env: "env-linux", state: "hot-idle", host: "" },
              ],
              ciQuota: { availableSlots: 8 },
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.acquire") {
          const reqIdStr = String(req.params.requestId || "");
          const isWave2 = reqIdStr.endsWith("-w2");
          const isPrep = reqIdStr.endsWith("-prep");
          const slots = isWave2
            ? [
                {
                  slotId: "slot-03",
                  leaseId: "lease-03",
                  vmName: "vm-cold-03",
                  envName: "env-linux",
                  tailscaleHost: "100.64.1.13",
                  sshUser: "ubuntu",
                },
              ]
            : isPrep
              ? [
                  {
                    slotId: "slot-01",
                    leaseId: "lease-01",
                    vmName: "vm-warm-01",
                    envName: "env-linux",
                    tailscaleHost: "100.64.1.11",
                    sshUser: "ubuntu",
                  },
                ]
              : [
                  {
                    slotId: "slot-02",
                    leaseId: "lease-02",
                    vmName: "vm-flaky-02",
                    envName: "env-linux",
                    tailscaleHost: "100.64.1.12",
                    sshUser: "ubuntu",
                  },
                ];
          conn.end(JSON.stringify({ ok: true, slots }) + "\n");
        } else if (req.verb === "vm_pool.renew") {
          conn.end(JSON.stringify({ ok: true, leaseId: req.params.leaseId }) + "\n");
        } else if (req.verb === "vm_pool.release") {
          conn.end(JSON.stringify({ ok: true, released: true, tombstoned: Boolean(req.params.ownerId) }) + "\n");
        }
      });
    });

    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(join(ws, "suites"), { recursive: true });
      for (let i = 1; i <= 6; i++) {
        writeFileSync(join(ws, "suites", `s${i}.test.sh`), `#!/usr/bin/env bash\necho "ok-${i}"\n`, "utf8");
      }

      // Fake SSH binary mapping each VM host IP to an isolated local root directory
      const vmRootBase = join(scratch, "vms");
      const disconnectMarker = join(scratch, "flaky-disconnected");
      const fakeSsh = join(scratch, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        [
          "#!/usr/bin/env bash",
          "set -euo pipefail",
          'if [[ "$*" == *" -O exit "* ]]; then exit 0; fi',
          "target=''",
          "cmd=''",
          "while [[ $# -gt 0 ]]; do",
          "  case \"$1\" in",
          "    -F|-o) shift 2 ;;",
          "    *@*) target=\"$1\"; shift; cmd=\"$*\"; break ;;",
          "    *) shift ;;",
          "  esac",
          "done",
          "host=\"${target#*@}\"",
          `vm_home="${vmRootBase}/\${host}"`,
          'mkdir -p "$vm_home"',
          // Inject a one-time SSH 255 transport drop on 100.64.1.12 during shard execution
          `if [[ "$host" == "100.64.1.12" && "$cmd" == *"BURST_SHARD_FILE"* && ! -f "${disconnectMarker}" ]]; then`,
          `  touch "${disconnectMarker}"`,
          "  exit 255",
          "fi",
          'rewritten="${cmd//\\/tmp\\/cursor-burst/$vm_home/cursor-burst}"',
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);

      const ghState = join(scratch, "gh-state");
      const ghOut = join(scratch, "gh-output");
      const ghSummary = join(scratch, "gh-summary.md");
      writeFileSync(ghState, "", "utf8");
      writeFileSync(ghOut, "", "utf8");
      writeFileSync(ghSummary, "", "utf8");

      const result = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_RUN_ID: "777001",
          GITHUB_RUN_ATTEMPT: "1",
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: join(scratch, "host-cache"),
          GITHUB_STATE: ghState,
          GITHUB_OUTPUT: ghOut,
          GITHUB_STEP_SUMMARY: ghSummary,
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "suites/*.test.sh",
          "INPUT_PREPARE-CMD": 'echo "prepared-ok" > built.marker',
          "INPUT_SHARD-CMD":
            'test "$(cat built.marker)" = "prepared-ok" && mkdir -p reports && for f in $BURST_SHARD_ITEMS; do bash "$f"; echo "{\\"file\\":\\"$f\\"}" > "reports/$(basename "$f").json"; done',
          "INPUT_FINALIZE-CMD": 'test "$(cat built.marker)" = "prepared-ok"',
          "INPUT_COLLECT-GLOBS": "reports/*.json",
          "INPUT_BATCH-MAX-ITEMS": "2",
          "INPUT_SHARDING": "3",
          "INPUT_COLD-BURST-POLICY": "two-wave",
        },
      });

      expect(result.providerMode).toBe("uds-broker");
      expect(result.itemsCount).toBe(6);
      expect(result.leasedVms).toBe(3);
      expect(existsSync(disconnectMarker)).toBe(true);

      // Verify two-stage lazy acquire: Slot-0 (-prep, count=1, with repo affinity) acquired BEFORE peer (-w1, count=1)
      const acquireCalls = brokerCalls.filter(c => c.verb === "vm_pool.acquire");
      expect(acquireCalls[0]?.params.count).toBe(1);
      expect(String(acquireCalls[0]?.params.requestId)).toEndWith("-prep");
      expect(acquireCalls[0]?.params.affinity).toBe("acme/rust-engine");
      expect(acquireCalls[1]?.params.count).toBe(1);
      expect(String(acquireCalls[1]?.params.requestId)).toEndWith("-w1");

      // Verify flaky VM single-lease quarantine release cools to FROZEN via keepWarm='0s' + final owner tombstone release
      expect(
        brokerCalls.some(
          c => c.verb === "vm_pool.release" && c.params.leaseId === "lease-02" && c.params.keepWarm === "0s"
        )
      ).toBe(true);
      expect(
        brokerCalls.some(c => c.verb === "vm_pool.release" && c.params.ownerId === result.ownerId)
      ).toBe(true);

      // Verify timings ledger & collected artifacts from healthy workers
      expect(existsSync(join(ws, ".cache/cursor-burst/timings.json"))).toBe(true);
      const outputs = parseGitHubCommandFile(ghOut);
      expect(outputs["shard-items-count"]).toBe("6");
      expect(outputs["provider-mode"]).toBe("uds-broker");
      expect(readFileSync(ghSummary, "utf8")).toContain("Quarantined (SSH 255)");

      // Verify post.mjs idempotent re-run via saved GITHUB_STATE
      const savedStates = parseGitHubCommandFile(ghState);
      expect(savedStates.BURST_OWNER_ID).toBe(result.ownerId);
      const postRes = await executePostCleanup({
        env: {
          ...process.env,
          CURSOR_USE_BROKER_SOCK: sockPath,
          STATE_BURST_OWNER_ID: savedStates.BURST_OWNER_ID,
          STATE_BURST_CLEANUP_JSON: savedStates.BURST_CLEANUP_JSON,
        },
      });
      expect(postRes.skipped).toBe(false);
      expect(postRes.ownerId).toBe(result.ownerId);
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("pre-registers ownerId before acquire so post.mjs tombstones an in-flight cancelled acquire", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-cancel-"));
    const sockPath = join("/tmp", `cb-race-${process.pid}-${Date.now()}.sock`);
    let notifyAcquireEntered!: () => void;
    const acquireEntered = new Promise<void>(res => {
      notifyAcquireEntered = res;
    });
    let releaseBlockedAcquire!: (resp: string) => void;
    const tombstonedOwners = new Set<string>();

    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        if (req.verb === "vm_pool.status") {
          conn.end(JSON.stringify({ ok: true, slots: [], ciQuota: { availableSlots: 4 } }) + "\n");
        } else if (req.verb === "vm_pool.acquire") {
          releaseBlockedAcquire = (payload: string) => conn.end(payload + "\n");
          notifyAcquireEntered();
        } else if (req.verb === "vm_pool.release") {
          if (req.params.ownerId) tombstonedOwners.add(String(req.params.ownerId));
          conn.end(JSON.stringify({ ok: true, released: true, tombstoned: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(ws, { recursive: true });
      writeFileSync(join(ws, "one.test.ts"), "export {};\n", "utf8");
      const ghState = join(scratch, "gh-state");
      writeFileSync(ghState, "", "utf8");

      const mainPromise = executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_RUN_ID: "999111",
          GITHUB_RUN_ATTEMPT: "1",
          GITHUB_STATE: ghState,
          CURSOR_USE_BROKER_SOCK: sockPath,
          "INPUT_SHARD-GLOBS": "*.test.ts",
          "INPUT_SHARD-CMD": "true",
        },
      });

      await acquireEntered;
      // While vm_pool.acquire is still in-flight (no leaseId returned yet!), verify GITHUB_STATE already has BURST_OWNER_ID
      const statesWhileInFlight = parseGitHubCommandFile(ghState);
      expect(statesWhileInFlight.BURST_OWNER_ID).toMatch(/^ci-999111-1-/);

      // Simulate Runner.Worker invoking post.mjs after SIGKILLing main.mjs mid-acquire
      await executePostCleanup({
        env: {
          ...process.env,
          CURSOR_USE_BROKER_SOCK: sockPath,
          STATE_BURST_OWNER_ID: statesWhileInFlight.BURST_OWNER_ID,
          STATE_BURST_CLEANUP_JSON: statesWhileInFlight.BURST_CLEANUP_JSON,
        },
      });
      expect(tombstonedOwners.has(statesWhileInFlight.BURST_OWNER_ID!)).toBe(true);

      // Unblock acquire with OWNER_TOMBSTONED from broker
      releaseBlockedAcquire(JSON.stringify({ ok: false, code: "OWNER_TOMBSTONED" }));
      await expect(mainPromise).rejects.toThrow("OWNER_TOMBSTONED");
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("parseReverseForwards enforces strict loopback port bounds and rejects injection", () => {
    expect(parseReverseForwards("")).toEqual([]);
    expect(parseReverseForwards("1024:65535\n18921:18921, 18921:18921")).toEqual([
      { remotePort: 1024, localPort: 65535 },
      { remotePort: 18921, localPort: 18921 },
    ]);
    expect(() => parseReverseForwards("1023:18921")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("18921:1023")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("65536:18921")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("18921:65536")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("0.0.0.0:18921:127.0.0.1:18921")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("-oProxyCommand=evil:18921")).toThrow("INVALID_REVERSE_FORWARD");
    expect(() => parseReverseForwards("18921:18921,18921:18922")).toThrow("INVALID_REVERSE_FORWARD");
    const seventeen = Array.from({ length: 17 }, (_, i) => `${19000 + i}:${19000 + i}`).join(",");
    expect(() => parseReverseForwards(seventeen)).toThrow("INVALID_REVERSE_FORWARD");
  });

  test("executeBurstAction forwards validated loopback ssh-reverse-forwards to worker SSH", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-rfwd-"));
    const sockPath = join("/tmp", `cb-rfwd-${process.pid}-${Date.now()}.sock`);
    const sshLog = join(scratch, "ssh-argv.log");
    const fakeSsh = join(scratch, "fake-ssh.sh");
    writeFileSync(
      fakeSsh,
      `#!/usr/bin/env bash
printf '%s\\n' "$*" >> "${sshLog}"
exit 0
`,
      "utf8"
    );
    chmodSync(fakeSsh, 0o755);

    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        if (req.verb === "vm_pool.status") {
          conn.end(JSON.stringify({ ok: true, slots: [{ id: "slot-1", env: "env-linux", state: "hot-idle" }], ciQuota: { availableSlots: 4 } }) + "\n");
        } else if (req.verb === "vm_pool.acquire") {
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                {
                  slotId: "slot-1",
                  leaseId: "lease-1",
                  vmName: "vm-1",
                  envName: "env-linux",
                  host: "100.64.0.10",
                  sshUser: "ubuntu",
                },
              ],
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.release") {
          conn.end(JSON.stringify({ ok: true, released: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(ws, { recursive: true });
      writeFileSync(join(ws, "a.test.ts"), "export {};\n", "utf8");
      await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_RUN_ID: "777001",
          GITHUB_RUN_ATTEMPT: "1",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "*.test.ts",
          "INPUT_SHARD-CMD": "true",
          "INPUT_SSH-REVERSE-FORWARDS": "18921:18921",
        },
      });
      const logged = readFileSync(sshLog, "utf8");
      expect(logged).toContain("-R 127.0.0.1:18921:127.0.0.1:18921");
      expect(logged).toContain("ExitOnForwardFailure=yes");
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("out-of-workspace persistent timings ledger survives git clean (workspace wipe) across CI runs", () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-timings-"));
    try {
      const ws = join(scratch, "work");
      const hostCache = join(scratch, "runner-cache");
      mkdirSync(ws, { recursive: true });
      const wsTimings = join(ws, ".cache/cursor-burst/timings.json");
      const env = { GITHUB_REPOSITORY: "acme/rust-engine", CURSOR_BURST_CACHE_DIR: hostCache };
      const pPath = resolvePersistentTimingsPath(ws, ".cache/cursor-burst/timings.json", env);
      expect(pPath.startsWith(hostCache)).toBe(true);

      saveTimingsLedger(wsTimings, { items: {} }, { "slow-suite": 42.4, "fast-suite": 1.2 }, 183.5, 0.35, pPath);
      expect(existsSync(wsTimings)).toBe(true);
      expect(existsSync(pPath)).toBe(true);

      // Simulate actions/checkout clean:true wiping workspace completely
      rmSync(ws, { recursive: true, force: true });
      mkdirSync(ws, { recursive: true });
      expect(existsSync(wsTimings)).toBe(false);

      const reloaded = loadTimingsLedger(wsTimings, pPath);
      expect(reloaded.prepSec).toBe(183.5);
      expect(reloaded.items["slow-suite"]).toBe(42.4);
      expect(reloaded.items["fast-suite"]).toBe(1.2);
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("exclude-git, canonical-build-slot, sccache-webdav-port, and bottom failure digest replay work end-to-end", async () => {
    expect(parseCanonicalBuildSlot("false")).toBe("");
    expect(parseCanonicalBuildSlot("true")).toBe("burst");
    expect(parseCanonicalBuildSlot("engine")).toBe("engine");
    expect(() => parseCanonicalBuildSlot("../evil")).toThrow("INVALID_CANONICAL_BUILD_SLOT");

    expect(parseSccacheWebdavConfig("18921", "", { GITHUB_REPOSITORY: "acme/rust-engine" })).toEqual({
      port: 18921,
      prefix: "/rust-engine-v1",
    });
    expect(parseSccacheWebdavConfig("18921", "/custom-v2", {})).toEqual({
      port: 18921,
      prefix: "/custom-v2",
    });
    expect(() => parseSccacheWebdavConfig("80", "", {})).toThrow("INVALID_SCCACHE_WEBDAV_PORT");
    expect(() => parseSccacheWebdavConfig("18921", "/../bad", {})).toThrow("INVALID_SCCACHE_WEBDAV_PREFIX");
    expect(resolveBurstAffinity("", { GITHUB_REPOSITORY: "acme/rust-engine" })).toBe("acme/rust-engine");
    expect(resolveBurstAffinity("off", { GITHUB_REPOSITORY: "acme/rust-engine" })).toBe("");

    const prepScript = buildPrepareRemoteScript({
      remoteWsDir: "/tmp/cursor-burst/ci-1/ws",
      prepareCmd: 'echo "basedir=$SCCACHE_BASEDIRS"',
      canonicalSlotSlug: "engine",
      sccacheWebdav: { port: 18921, prefix: "/engine-v1" },
      env: { GITHUB_SHA: "deadbeef1234", GITHUB_REF_NAME: "main" },
    });
    expect(prepScript).toContain('SLOT_ROOT="/tmp/engine-build-slot-$(id -u)"');
    expect(prepScript).toContain('export CURSOR_BURST_SLOT_CACHE="$SLOT_CACHE"');
    expect(prepScript).toContain('export SCCACHE_BASEDIRS="$FIXED_WS"');
    expect(prepScript).toContain("http://127.0.0.1:18921");
    expect(prepScript).toContain("export GITHUB_SHA='deadbeef1234'");

    const digest = formatFailureDigest([
      {
        batchId: 2,
        vmName: "vm-01",
        code: 1,
        items: ["studio_editor", "portable_bundle"],
        output: "line-1\nAssertionError: expected studio headless exit 0",
      },
    ]);
    expect(digest.stderrDigest).toContain("CURSOR BURST FAILURE DIGEST (1 failed micro-batch)");
    expect(digest.stderrDigest).toContain("studio_editor, portable_bundle");
    expect(digest.stderrDigest).toContain("AssertionError: expected studio headless exit 0");
    expect(digest.markdownDigest).toContain("#### Failed Shards");

    // End-to-end exclude-git + failure replay check
    const scratch = mkdtempSync(join(tmpdir(), "cb-git-fail-"));
    const sockPath = join("/tmp", `cb-gf-${process.pid}-${Date.now()}.sock`);
    const sshLog = join(scratch, "ssh.log");
    const fakeSsh = join(scratch, "fake-ssh.sh");
    writeFileSync(
      fakeSsh,
      [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        'if [[ "$*" == *" -O exit "* ]]; then exit 0; fi',
        'printf "%s\\n" "$*" >> "' + sshLog + '"',
        "cmd=''",
        "while [[ $# -gt 0 ]]; do",
        '  case "$1" in -F|-o|-R) shift 2 ;; *@*) shift; cmd="$*"; break ;; *) shift ;; esac',
        "done",
        `vm_home="${scratch}/vm"`,
        'mkdir -p "$vm_home"',
        'rewritten="${cmd//\\/tmp\\/cursor-burst/$vm_home/cursor-burst}"',
        'exec /bin/bash -c "$rewritten"',
      ].join("\n") + "\n",
      "utf8"
    );
    chmodSync(fakeSsh, 0o755);

    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        if (req.verb === "vm_pool.status") {
          conn.end(JSON.stringify({ ok: true, slots: [{ id: "s1", env: "env-linux", state: "hot-idle" }], ciQuota: { availableSlots: 4 } }) + "\n");
        } else if (req.verb === "vm_pool.acquire") {
          // Simulate older broker rejecting 'affinity' on first try -> verifies seamless fallback!
          if ("affinity" in (req.params || {})) {
            conn.end(JSON.stringify({ ok: false, code: "UNKNOWN_FIELD", detail: "unknown affinity" }) + "\n");
            return;
          }
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [{ slotId: "s1", leaseId: "l1", vmName: "vm-1", envName: "env-linux", host: "100.64.9.9", sshUser: "ubuntu" }],
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.release") {
          conn.end(JSON.stringify({ ok: true, released: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(join(ws, ".git"), { recursive: true });
      writeFileSync(join(ws, ".git", "big-pack"), "git-pack-bytes-should-not-sync", "utf8");
      writeFileSync(join(ws, "fail.test.sh"), '#!/usr/bin/env bash\ntest ! -d .git && test "$GITHUB_SHA" = "abc123sha" && echo "BOOM_ROOT_CAUSE" && exit 1\n', "utf8");
      const ghSummary = join(scratch, "summary.md");
      writeFileSync(ghSummary, "", "utf8");

      await expect(
        executeBurstAction({
          baseTmp: scratch,
          env: {
            ...process.env,
            GITHUB_WORKSPACE: ws,
            GITHUB_REPOSITORY: "acme/rust-engine",
            GITHUB_SHA: "abc123sha",
            GITHUB_STEP_SUMMARY: ghSummary,
            CURSOR_BURST_CACHE_DIR: "off",
            CURSOR_USE_BROKER_SOCK: sockPath,
            CURSOR_BURST_SSH_BIN: fakeSsh,
            "INPUT_SHARD-GLOBS": "*.test.sh",
            "INPUT_SHARD-CMD": 'for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
            "INPUT_EXCLUDE-GIT": "true",
            "INPUT_SCCACHE-WEBDAV-PORT": "18921",
          },
        })
      ).rejects.toThrow("SHARD_EXECUTION_FAILED");

      const summaryMd = readFileSync(ghSummary, "utf8");
      expect(summaryMd).toContain("#### Failed Shards");
      expect(summaryMd).toContain("BOOM_ROOT_CAUSE");
      expect(readFileSync(sshLog, "utf8")).toContain("-R 127.0.0.1:18921:127.0.0.1:18921");
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("detectArchiveCompression distinguishes zstd magic bytes from gzip and streams multi-batch Wave-1 workers", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-zstd-stream-"));
    const zstdSample = join(scratch, "sample.zst");
    const gzipSample = join(scratch, "sample.gz");
    writeFileSync(zstdSample, Buffer.from([0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x01]));
    writeFileSync(gzipSample, Buffer.from([0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00]));
    expect(detectArchiveCompression(zstdSample)).toBe("zstd");
    expect(detectArchiveCompression(gzipSample)).toBe("gzip");
    expect(detectArchiveCompression(join(scratch, "missing.bin"))).toBe("gzip");

    const sockPath = join("/tmp", `cb-zs-${process.pid}-${Date.now()}.sock`);
    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        if (req.verb === "vm_pool.status") {
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                { id: "s1", env: "env-linux", state: "hot-idle" },
                { id: "s2", env: "env-linux", state: "hot-idle" },
              ],
              ciQuota: { availableSlots: 4 },
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.acquire") {
          const reqIdStr = String(req.params?.requestId || "");
          const slots = reqIdStr.endsWith("-prep")
            ? [{ slotId: "s1", leaseId: "l1", vmName: "vm-s1", envName: "env-linux", host: "100.64.2.1", sshUser: "ubuntu" }]
            : [{ slotId: "s2", leaseId: "l2", vmName: "vm-s2", envName: "env-linux", host: "100.64.2.2", sshUser: "ubuntu" }];
          conn.end(JSON.stringify({ ok: true, slots }) + "\n");
        } else if (req.verb === "vm_pool.release") {
          conn.end(JSON.stringify({ ok: true, released: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(join(ws, "items"), { recursive: true });
      for (let i = 1; i <= 8; i++) {
        writeFileSync(join(ws, "items", `t${i}.sh`), `#!/usr/bin/env bash\necho "ran-${i}"\n`, "utf8");
      }
      const vmRootBase = join(scratch, "vms");
      const fakeSsh = join(scratch, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        [
          "#!/usr/bin/env bash",
          "set -euo pipefail",
          'if [[ "$*" == *" -O exit "* ]]; then exit 0; fi',
          "target=''",
          "cmd=''",
          "while [[ $# -gt 0 ]]; do",
          '  case "$1" in -F|-o|-R) shift 2 ;; *@*) target="$1"; shift; cmd="$*"; break ;; *) shift ;; esac',
          "done",
          'host="${target#*@}"',
          `vm_home="${vmRootBase}/\${host}"`,
          'mkdir -p "$vm_home"',
          'rewritten="${cmd//\\/tmp\\/cursor-burst/$vm_home/cursor-burst}"',
          'rewritten="${rewritten//\\/tmp\\/streamtest-build-slot/$vm_home/streamtest-build-slot}"',
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);

      // Run 1: auto codec (zstd if present, gzip fallback otherwise) + persistent CURSOR_BURST_SLOT_CACHE write
      const res1 = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: "off",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "items/*.sh",
          "INPUT_CANONICAL-BUILD-SLOT": "streamtest",
          "INPUT_PREPARE-CMD":
            'echo "cached-artifact" > "$CURSOR_BURST_SLOT_CACHE/persist.txt" && cp "$CURSOR_BURST_SLOT_CACHE/persist.txt" prepared.txt',
          "INPUT_SHARD-CMD":
            'test "$(cat prepared.txt)" = "cached-artifact" && test ! -e persist.txt && for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_SHARDING": "2",
        },
      });
      expect(res1.itemsCount).toBe(8);
      expect(res1.leasedVms).toBe(2);

      // Run 2: force gzip codec fallback AND verify $CURSOR_BURST_SLOT_CACHE survived Run 1 outside workspace!
      const res2 = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: "off",
          CURSOR_BURST_ARCHIVE_CODEC: "gzip",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "items/*.sh",
          "INPUT_CANONICAL-BUILD-SLOT": "streamtest",
          "INPUT_PREPARE-CMD":
            'test "$(cat "$CURSOR_BURST_SLOT_CACHE/persist.txt")" = "cached-artifact" && echo "warm-hit" > prepared.txt',
          "INPUT_SHARD-CMD":
            'test "$(cat prepared.txt)" = "warm-hit" && for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_SHARDING": "2",
        },
      });
      expect(res2.itemsCount).toBe(8);
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("poison-worker fast-fail circuit breaker quarantines a broken peer VM and completes all shards on healthy peers", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-poison-"));
    const sockPath = join("/tmp", `cb-ps-${process.pid}-${Date.now()}.sock`);
    const releaseCalls: Array<Record<string, unknown>> = [];
    const server = createServer(conn => {
      let buf = "";
      conn.on("data", chunk => {
        buf += chunk.toString("utf8");
        const idx = buf.indexOf("\n");
        if (idx === -1) return;
        const req = JSON.parse(buf.slice(0, idx));
        if (req.verb === "vm_pool.status") {
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                { id: "s1", env: "env-linux", state: "hot-idle" },
                { id: "s2", env: "env-linux", state: "hot-idle" },
              ],
              ciQuota: { availableSlots: 4 },
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.acquire") {
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                { slotId: "s1", leaseId: "l-healthy", vmName: "pool-healthy-1", envName: "env-linux", host: "100.64.5.1", sshUser: "ubuntu" },
                { slotId: "s2", leaseId: "l-poison", vmName: "pool-poison-2", envName: "env-linux", host: "100.64.5.2", sshUser: "ubuntu" },
              ],
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.release") {
          releaseCalls.push(req.params || {});
          conn.end(JSON.stringify({ ok: true, released: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(join(ws, "jobs"), { recursive: true });
      for (let i = 1; i <= 6; i++) {
        writeFileSync(join(ws, "jobs", `j${i}.sh`), `#!/usr/bin/env bash\nsleep 0.05\necho "ok-${i}"\n`, "utf8");
      }
      const vmRootBase = join(scratch, "vms");
      const fakeSsh = join(scratch, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        [
          "#!/usr/bin/env bash",
          "set -euo pipefail",
          'if [[ "$*" == *" -O exit "* ]]; then exit 0; fi',
          "target=''",
          "cmd=''",
          "while [[ $# -gt 0 ]]; do",
          '  case "$1" in -F|-o|-R) shift 2 ;; *@*) target="$1"; shift; cmd="$*"; break ;; *) shift ;; esac',
          "done",
          'host="${target#*@}"',
          // Simulate missing toolchain on 100.64.5.2 failing every shard command instantly with exit 1!
          'if [[ "$host" == "100.64.5.2" && "$cmd" == *"BURST_SHARD_FILE"* ]]; then echo "missing prebaked toolchain" >&2; exit 1; fi',
          `vm_home="${vmRootBase}/\${host}"`,
          'mkdir -p "$vm_home"',
          'rewritten="${cmd//\\/tmp\\/cursor-burst/$vm_home/cursor-burst}"',
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);
      const ghSummary = join(scratch, "summary.md");
      writeFileSync(ghSummary, "", "utf8");

      const res = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          GITHUB_STEP_SUMMARY: ghSummary,
          CURSOR_BURST_CACHE_DIR: "off",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "jobs/*.sh",
          "INPUT_SHARD-CMD": 'for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_SHARDING": "2",
        },
      });
      expect(res.itemsCount).toBe(6);
      expect(releaseCalls.some(p => p.leaseId === "l-poison" && p.keepWarm === "0s")).toBe(true);
      expect(readFileSync(ghSummary, "utf8")).toContain("Quarantined (Fast-Fail exit 1)");
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });
});
