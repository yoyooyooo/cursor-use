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
  parseDynamicShardsManifest,
  parseReverseForwards,
  parseSccacheWebdavConfig,
  parseWarmUtilization,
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

    // 4) Warm-pool greedy utilization vs SLA cap:
    // 149s work across 36 items (one 28s outlier + 35 items totaling 121s), prepSec=28, targetDurationSec=90, 6 warm VMs.
    // Under 'sla', effectiveBudget = 90 - 28 - 4 = 58s -> kSla = ceil(149/58) = 3 VMs.
    // Under default 'greedy', all 6 idle warm VMs are utilized with 0 cold boots.
    expect(parseWarmUtilization("")).toBe("greedy");
    expect(parseWarmUtilization("greedy")).toBe("greedy");
    expect(parseWarmUtilization("SLA")).toBe("sla");
    expect(() => parseWarmUtilization("invalid")).toThrow("INVALID_WARM_UTILIZATION");

    const mixedItems = ["outlier.test.ts", ...Array.from({ length: 35 }, (_, i) => `m${i}.test.ts`)];
    const mixedTimings: Record<string, number> = {
      "outlier.test.ts": 28,
      ...Object.fromEntries(Array.from({ length: 35 }, (_, i) => [`m${i}.test.ts`, 3.46])),
    };
    const slaCapped = planAdaptiveBurst({
      items: mixedItems,
      timings: { items: mixedTimings, prepSec: 28 },
      batchTargetSec: 6,
      batchMaxItems: 6,
      sharding: "auto",
      minVms: 2,
      maxVms: 6,
      targetDurationSec: 90,
      hotIdleCount: 6,
      availableQuota: 12,
      coldBurstPolicy: "two-wave",
      warmUtilization: "sla",
      hasPrepareCmd: true,
    });
    expect(slaCapped.wave1Count).toBe(3);
    expect(slaCapped.wave2Count).toBe(0);

    const greedyWarm = planAdaptiveBurst({
      items: mixedItems,
      timings: { items: mixedTimings, prepSec: 28 },
      batchTargetSec: 6,
      batchMaxItems: 6,
      sharding: "auto",
      minVms: 2,
      maxVms: 6,
      targetDurationSec: 90,
      hotIdleCount: 6,
      availableQuota: 12,
      coldBurstPolicy: "two-wave",
      hasPrepareCmd: true,
    });
    expect(greedyWarm.wave1Count).toBe(6);
    expect(greedyWarm.wave2Count).toBe(0);
  });

  test(
    "cargo_burst.py performs two-run cold-to-warm Auto-ROI promotion, keeps high-bytes/sec binaries on Slot-0, and leaves workspace clean",
    async () => {
    expect(parseDynamicShardsManifest("").present).toBe(false);
    expect(() => parseDynamicShardsManifest("{bad")).toThrow("INVALID_DYNAMIC_SHARDS_JSON");

    const scratch = mkdtempSync(join(tmpdir(), "cb-cargo-roi-"));
    const sockPath = join("/tmp", `cb-croi-${process.pid}-${Date.now()}.sock`);
    let currentRun = 1;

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
                { id: "s3", env: "env-linux", state: "hot-idle" },
              ],
              ciQuota: { availableSlots: 6 },
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.acquire") {
          const reqIdStr = String(req.params?.requestId || "");
          // Rotate Slot-0 host between Run 1 (100.64.8.1) and Run 2 (100.64.8.2) to prove runner-host
          // prior-timings.json carries cargoTargets seamlessly across VM rotation!
          if (reqIdStr.endsWith("-prep")) {
            const slotHost = currentRun === 1 ? "100.64.8.1" : "100.64.8.2";
            conn.end(
              JSON.stringify({
                ok: true,
                slots: [{ slotId: `s-prep-${currentRun}`, leaseId: `l-prep-${currentRun}`, vmName: `pool-prep-${currentRun}`, envName: "env-linux", host: slotHost, sshUser: "ubuntu" }],
              }) + "\n"
            );
          } else {
            conn.end(
              JSON.stringify({
                ok: true,
                slots: [
                  { slotId: "s-peer-a", leaseId: "l-peer-a", vmName: "pool-peer-a", envName: "env-linux", host: "100.64.8.3", sshUser: "ubuntu" },
                  { slotId: "s-peer-b", leaseId: "l-peer-b", vmName: "pool-peer-b", envName: "env-linux", host: "100.64.8.4", sshUser: "ubuntu" },
                ],
              }) + "\n"
            );
          }
        } else if (req.verb === "vm_pool.release") {
          conn.end(JSON.stringify({ ok: true, released: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      const hostCache = join(scratch, "host-timings-cache");
      const execLogDir = join(scratch, "exec-logs");
      mkdirSync(execLogDir, { recursive: true });

      const populateMockWorkspace = () => {
        rmSync(ws, { recursive: true, force: true });
        mkdirSync(join(ws, "crates/fast-core"), { recursive: true });
        mkdirSync(join(ws, "crates/bloated-mid"), { recursive: true });
        mkdirSync(join(ws, "crates/widget-cards"), { recursive: true });
        writeFileSync(join(ws, "Cargo.toml"), '[workspace]\nmembers = ["crates/*"]\n', "utf8");
        writeFileSync(join(ws, "crates/fast-core/Cargo.toml"), '[package]\nname = "fast-core"\nversion = "0.1.0"\n', "utf8");
        writeFileSync(join(ws, "crates/bloated-mid/Cargo.toml"), '[package]\nname = "bloated-mid"\nversion = "0.1.0"\n', "utf8");
        writeFileSync(join(ws, "crates/widget-cards/Cargo.toml"), '[package]\nname = "widget-cards"\nversion = "0.1.0"\n', "utf8");
      };
      populateMockWorkspace();
      const contentionOnceMarker = join(scratch, "transient-parallel-contention-once");

      // Fake `cargo` binary emitting Cargo JSON compiler-artifact lines for 1 runtime bin + 3 test bins
      const fakeBinDir = join(scratch, "fake-bin");
      mkdirSync(fakeBinDir, { recursive: true });
      const fakeCargo = join(fakeBinDir, "cargo");
      writeFileSync(
        fakeCargo,
        [
          "#!/bin/sh",
          "set -eu",
          'root="$(pwd)"',
          'tdir="${CARGO_TARGET_DIR:-$root/target}"',
          'deps="$tdir/debug/deps"',
          'mkdir -p "$deps"',
          'if [ "$1" = "build" ]; then',
          '  cli_exe="$tdir/debug/engine-cli"',
          '  printf "#!/bin/sh\\nexit 0\\n" > "$cli_exe"',
          '  chmod 0755 "$cli_exe"',
          '  printf "{\\"reason\\":\\"compiler-artifact\\",\\"manifest_path\\":\\"%s/crates/fast-core/Cargo.toml\\",\\"target\\":{\\"kind\\":[\\"bin\\"],\\"name\\":\\"engine-cli\\"},\\"profile\\":{\\"test\\":false},\\"executable\\":\\"%s\\"}\\n" "$root" "$cli_exe"',
          "  exit 0",
          "fi",
          "make_sh_exe() {",
          '  exe_path="$1"; label="$2"; shift 2; tests_list="$*"',
          '  printf "#!/bin/sh\\nset -eu\\nLABEL=%s\\nTESTS_LIST=\\"%s\\"\\nLOG_DIR=%s\\n" "$label" "$tests_list" ' + JSON.stringify(execLogDir) + ' > "$exe_path"',
          "  cat >> \"$exe_path\" <<'EOF_EXE'",
          'if [ "${1:-}" = "--list" ]; then',
          '  for t in $TESTS_LIST; do printf "%s: test\\n" "$t"; done',
          "  exit 0",
          "fi",
          'cli_bin="$(printenv CARGO_BIN_EXE_engine-cli || true)"',
          'test -n "$cli_bin" && test -f "$cli_bin"',
          'test ! -e cargo_burst.py',
          'test ! -e dynamic-shards.json',
          // Inject a one-time parallel-contention flake on mid_suite during Cold Run 1 to prove uncontended isolated retry recovers cleanly!
          `if [ "$LABEL" = "mid_suite" ] && [ ! -f "${contentionOnceMarker}" ]; then touch "${contentionOnceMarker}"; echo "transient parallel contention" >&2; exit 101; fi`,
          'if [ "${1:-}" = "--exact" ]; then shift; sel="$*"; else sel="$TESTS_LIST"; fi',
          'for name in $sel; do',
          '  printf "%s" "${MOCK_VM_HOST:-local}" > "$LOG_DIR/${LABEL}__${name}.log"',
          "done",
          "EOF_EXE",
          '  chmod 0755 "$exe_path"',
          "}",
          'make_sh_exe "$deps/fast_core-1111" fast_core fast_a fast_b',
          'make_sh_exe "$deps/mid_suite-2222" mid_suite mid_only',
          'make_sh_exe "$deps/widget_cards-3333" widget_cards card_0 card_1 card_2 card_3',
          'printf "{\\"reason\\":\\"compiler-artifact\\",\\"manifest_path\\":\\"%s/crates/fast-core/Cargo.toml\\",\\"target\\":{\\"kind\\":[\\"lib\\"],\\"name\\":\\"fast_core\\"},\\"profile\\":{\\"test\\":true},\\"executable\\":\\"%s/fast_core-1111\\"}\\n" "$root" "$deps"',
          'printf "{\\"reason\\":\\"compiler-artifact\\",\\"manifest_path\\":\\"%s/crates/bloated-mid/Cargo.toml\\",\\"target\\":{\\"kind\\":[\\"test\\"],\\"name\\":\\"mid_suite\\"},\\"profile\\":{\\"test\\":true},\\"executable\\":\\"%s/mid_suite-2222\\"}\\n" "$root" "$deps"',
          'printf "{\\"reason\\":\\"compiler-artifact\\",\\"manifest_path\\":\\"%s/crates/widget-cards/Cargo.toml\\",\\"target\\":{\\"kind\\":[\\"test\\"],\\"name\\":\\"widget_cards\\"},\\"profile\\":{\\"test\\":true},\\"executable\\":\\"%s/widget_cards-3333\\"}\\n" "$root" "$deps"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeCargo, 0o755);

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
          'export MOCK_VM_HOST="$host"',
          `export PATH="${fakeBinDir}:$PATH"`,
          'rewritten="$(printf "%s" "$cmd" | sed -e "s|/tmp/cursor-burst|$vm_home/cursor-burst|g" -e "s|/tmp/cargotest-build-slot|$vm_home/cargotest-build-slot|g")"',
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);

      // RUN 1 (Cold Ledger, zero discover-cmd / shard-globs):
      // Runs all 3 binaries locally on Slot-0 (1 VM leased, 0 cross-VM shards) and saves cargoTargets to hostCache!
      const run1 = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_STATE: "",
          GITHUB_OUTPUT: "",
          GITHUB_STEP_SUMMARY: "",
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: hostCache,
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_CANONICAL-BUILD-SLOT": "cargotest",
          "INPUT_PREPARE-CMD":
            'export CARGO_TARGET_DIR="$CURSOR_BURST_SLOT_CACHE/cargo-target" && python3 "$CURSOR_BURST_CARGO_HELPER" prepare --locked --stage-bins engine-cli --local-workers 4',
          "INPUT_SHARD-CMD": 'python3 "$CURSOR_BURST_CARGO_HELPER" run-file "$BURST_SHARD_FILE"',
          "INPUT_BATCH-MAX-ITEMS": "1",
        },
      });
      expect(run1.leasedVms).toBe(1);
      expect(run1.itemsCount).toBe(0);
      expect(existsSync(contentionOnceMarker)).toBe(true);
      expect(readFileSync(join(execLogDir, "widget_cards__card_0.log"), "utf8")).toBe("100.64.8.1");
      expect(readFileSync(join(execLogDir, "mid_suite__mid_only.log"), "utf8")).toBe("100.64.8.1");

      // Update the persisted host timings cache to realistic physical profiles:
      // - fast_core: 0.4s, 64 KiB -> stays local
      // - mid_suite: 12.0s, 220 MiB stripped (~70 MiB zstd => ~7.6s transfer cost > ~3s makespan delta) -> stays local!
      // - widget_cards: 27.0s, 14 MiB stripped (~4.5 MiB zstd => ~1.05s transfer cost << ~15s makespan delta) -> PROMOTED to 3 shards!
      const pPath = resolvePersistentTimingsPath(ws, ".cache/cursor-burst/timings.json", {
        GITHUB_REPOSITORY: "acme/rust-engine",
        CURSOR_BURST_CACHE_DIR: hostCache,
      });
      const persistedAfterRun1 = loadTimingsLedger(join(ws, ".cache/cursor-burst/timings.json"), pPath);
      expect(persistedAfterRun1.cargoTargets?.["crates/widget-cards/test:widget_cards"]).toBeDefined();

      saveTimingsLedger(
        join(ws, ".cache/cursor-burst/timings.json"),
        persistedAfterRun1,
        {},
        18.0,
        0.35,
        pPath,
        {
          "crates/fast-core/lib:fast_core": { ewmaSlotCostSec: 0.4, rawBytes: 65536, testCount: 2 },
          "crates/bloated-mid/test:mid_suite": {
            ewmaSlotCostSec: 12.0,
            rawBytes: 380 * 1024 * 1024,
            strippedBytes: 220 * 1024 * 1024,
            testCount: 1,
          },
          "crates/widget-cards/test:widget_cards": {
            ewmaSlotCostSec: 27.0,
            rawBytes: 24 * 1024 * 1024,
            strippedBytes: 14 * 1024 * 1024,
            testCount: 4,
          },
        }
      );

      // Wipe workspace + exec logs and rotate Slot-0 to a fresh VM (100.64.8.2) for Run 2
      populateMockWorkspace();
      rmSync(execLogDir, { recursive: true, force: true });
      mkdirSync(execLogDir, { recursive: true });
      currentRun = 2;

      const run2 = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_STATE: "",
          GITHUB_OUTPUT: "",
          GITHUB_STEP_SUMMARY: "",
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: hostCache,
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_CANONICAL-BUILD-SLOT": "cargotest",
          "INPUT_PREPARE-CMD":
            'export CARGO_TARGET_DIR="$CURSOR_BURST_SLOT_CACHE/cargo-target" && python3 "$CURSOR_BURST_CARGO_HELPER" prepare --locked --stage-bins engine-cli --local-workers 4',
          "INPUT_SHARD-CMD": 'python3 "$CURSOR_BURST_CARGO_HELPER" run-file "$BURST_SHARD_FILE"',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_MAX-VMS": "3",
        },
      });

      // widget_cards (27s / 8s target => 3 modulo shards) promoted dynamically; mid_suite (220 MiB, 12s) kept on Slot-0!
      expect(run2.itemsCount).toBe(3);
      expect(run2.leasedVms).toBe(3);
      expect(readFileSync(join(execLogDir, "mid_suite__mid_only.log"), "utf8")).toBe("100.64.8.2");
      expect(readFileSync(join(execLogDir, "fast_core__fast_a.log"), "utf8")).toBe("100.64.8.2");
      for (const c of ["card_0", "card_1", "card_2", "card_3"]) {
        expect(existsSync(join(execLogDir, `widget_cards__${c}.log`))).toBe(true);
      }
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
    },
    30_000
  );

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
    expect(prepScript).toContain('export SCCACHE_DIR="$SLOT_CACHE/sccache"');
    expect(prepScript).toContain('export SCCACHE_BASEDIRS="$FIXED_WS"');
    expect(prepScript).toContain("http://127.0.0.1:18921");
    expect(prepScript).toContain("export GITHUB_SHA='deadbeef1234'");

    const nonCanonicalSccacheScript = buildPrepareRemoteScript({
      remoteWsDir: "/tmp/cursor-burst/ci-2/ws",
      prepareCmd: 'echo "sccache=$SCCACHE_DIR"',
      canonicalSlotSlug: "",
      sccacheWebdav: { port: 18921, prefix: "/engine-v1" },
      env: {},
    });
    expect(nonCanonicalSccacheScript).toContain('export SCCACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/sccache"');
    expect(nonCanonicalSccacheScript).toContain('export SCCACHE_MULTILEVEL_CHAIN="disk,webdav"');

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

  test("hotIdle=0 cold pool wakes Wave-1 VMs in parallel upfront instead of two serialized cold acquires", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-cold-parallel-"));
    const sockPath = join("/tmp", `cb-cp-${process.pid}-${Date.now()}.sock`);
    const acquireCalls: Array<Record<string, unknown>> = [];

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
                { id: "s1", env: "env-linux", state: "frozen" },
                { id: "s2", env: "env-linux", state: "frozen" },
                { id: "s3", env: "env-linux", state: "frozen" },
              ],
              ciQuota: { availableSlots: 6 },
            }) + "\n"
          );
        } else if (req.verb === "vm_pool.acquire") {
          acquireCalls.push(req.params || {});
          conn.end(
            JSON.stringify({
              ok: true,
              slots: [
                { slotId: "s1", leaseId: "l1", vmName: "vm-c1", envName: "env-linux", host: "100.64.7.1", sshUser: "ubuntu" },
                { slotId: "s2", leaseId: "l2", vmName: "vm-c2", envName: "env-linux", host: "100.64.7.2", sshUser: "ubuntu" },
                { slotId: "s3", leaseId: "l3", vmName: "vm-c3", envName: "env-linux", host: "100.64.7.3", sshUser: "ubuntu" },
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
      mkdirSync(join(ws, "jobs"), { recursive: true });
      for (let i = 1; i <= 6; i++) {
        writeFileSync(join(ws, "jobs", `j${i}.sh`), `#!/usr/bin/env bash\necho "ok-${i}"\n`, "utf8");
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
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);

      const res = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: "off",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "jobs/*.sh",
          "INPUT_PREPARE-CMD": 'echo "built" > marker.txt',
          "INPUT_SHARD-CMD": 'test "$(cat marker.txt)" = "built" && for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_SHARDING": "3",
        },
      });

      expect(res.itemsCount).toBe(6);
      expect(res.leasedVms).toBe(3);
      // Must execute a single parallel Wave-1 acquire of count=3 instead of count=1 followed by count=2!
      expect(acquireCalls.length).toBe(1);
      expect(acquireCalls[0]?.count).toBe(3);
      expect(String(acquireCalls[0]?.requestId)).toEndWith("-w1");
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test("stalled lazy Wave-1 freeze-cliff peer never head-of-line blocks Slot-0 and aborts cleanly once queue drains", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "cb-lazy-grace-"));
    const sockPath = join("/tmp", `cb-lg-${process.pid}-${Date.now()}.sock`);
    let lazyAcquireAborted = false;
    let ownerTombstoned = false;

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
          if (reqIdStr.endsWith("-prep")) {
            conn.end(
              JSON.stringify({
                ok: true,
                slots: [{ slotId: "s1", leaseId: "l1", vmName: "vm-hot-1", envName: "env-linux", host: "100.64.8.1", sshUser: "ubuntu" }],
              }) + "\n"
            );
          } else {
            // Simulate s2 hitting the 185s freeze cliff and never responding before Slot-0 finishes all shards
            conn.on("close", () => {
              lazyAcquireAborted = true;
            });
          }
        } else if (req.verb === "vm_pool.release") {
          if (req.params?.ownerId && !req.params?.leaseId) ownerTombstoned = true;
          conn.end(JSON.stringify({ ok: true, released: true, tombstoned: true }) + "\n");
        }
      });
    });
    await new Promise<void>(res => server.listen(sockPath, res));

    try {
      const ws = join(scratch, "repo");
      mkdirSync(join(ws, "jobs"), { recursive: true });
      for (let i = 1; i <= 4; i++) {
        writeFileSync(join(ws, "jobs", `j${i}.sh`), `#!/usr/bin/env bash\necho "ok-${i}"\n`, "utf8");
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
          'exec /bin/bash -c "$rewritten"',
        ].join("\n") + "\n",
        "utf8"
      );
      chmodSync(fakeSsh, 0o755);

      const t0 = Date.now();
      const res = await executeBurstAction({
        baseTmp: scratch,
        env: {
          ...process.env,
          GITHUB_WORKSPACE: ws,
          GITHUB_REPOSITORY: "acme/rust-engine",
          CURSOR_BURST_CACHE_DIR: "off",
          CURSOR_BURST_LAZY_PEER_GRACE_MS: "120",
          CURSOR_USE_BROKER_SOCK: sockPath,
          CURSOR_BURST_SSH_BIN: fakeSsh,
          "INPUT_SHARD-GLOBS": "jobs/*.sh",
          "INPUT_PREPARE-CMD": 'echo "built" > marker.txt',
          "INPUT_SHARD-CMD": 'test "$(cat marker.txt)" = "built" && for f in $BURST_SHARD_ITEMS; do bash "$f"; done',
          "INPUT_BATCH-MAX-ITEMS": "1",
          "INPUT_SHARDING": "2",
        },
      });
      const elapsedMs = Date.now() - t0;

      expect(res.itemsCount).toBe(4);
      expect(res.leasedVms).toBe(1);
      expect(elapsedMs).toBeLessThan(5_000);
      expect(lazyAcquireAborted).toBe(true);
      expect(ownerTombstoned).toBe(true);
    } finally {
      server.close();
      rmSync(sockPath, { force: true });
      rmSync(scratch, { recursive: true, force: true });
    }
  });
});
