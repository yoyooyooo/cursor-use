import { expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runWireTwins, type WireTwinReport } from "../.agents/skills/verify-cursor-use/scripts/run-wire-twins.ts";
import { diskScanSkipMask, probeCallerKeyAfterReap, parseLiveE2eArgs, resolveConfiguredHubHost } from "../.agents/skills/verify-cursor-use/scripts/run-live-e2e.ts";

test("verify-cursor-use Wire-Twin suite passes all 11 end-to-end scenarios", async () => {
  const evidenceDir = mkdtempSync(join(tmpdir(), "cu-verify-skill-"));
  try {
    const report = await runWireTwins({ evidenceDir });
    expect(report.ok).toBe(true);
    expect(report.passedCount).toBe(11);
    expect(report.failedCount).toBe(0);
    expect(report.totalDurationMs).toBeLessThan(20_000);

    const reportPath = join(evidenceDir, "wire-twin-report.json");
    expect(existsSync(reportPath)).toBe(true);
    const parsed = JSON.parse(readFileSync(reportPath, "utf8")) as WireTwinReport;
    expect(parsed.ok).toBe(true);
    expect(parsed.twins).toHaveLength(11);
    for (const twin of parsed.twins) {
      expect(twin.ok).toBe(true);
      expect(existsSync(join(evidenceDir, "twins", `${twin.id}.json`))).toBe(true);
    }
    expect(parsed.twins.map((twin) => twin.id)).toEqual([
      "twin-01-open-source-purity-and-skill-budget",
      "twin-02-job-persistent-staging-zero-data-loss",
      "twin-03-dirty-worktree-gate-and-save-bundle",
      "twin-04-pool-pin-cluster-slot0-interlock",
      "twin-05-three-os-windows-and-get-retry",
      "twin-06-remote-host-ssh-control-and-data-plane",
      "twin-07-delegated-pool-sliding-renewal-and-cascade-reap",
      "twin-08-quota-circuit-breaker-and-custom-pools",
      "twin-09-pool-renew-and-22h-rollover-hint",
      "twin-10-out-of-band-4line-rollover-and-bridge-heal",
      "twin-11-trace-flight-recorder-and-zero-key-scrub",
    ]);
  } finally {
    rmSync(evidenceDir, { recursive: true, force: true });
  }
}, 60_000);

test("live e2e args default the env and do not invent a hub", () => {
  const home = mkdtempSync(join(tmpdir(), "cu-live-args-"));
  try {
    const parsed = parseLiveE2eArgs(["--evidence-dir", home]);
    expect(parsed.envName).toBe("env-tts");
    expect(parsed.hubHost).toBeUndefined();
    expect(parsed.callerKeyHelper).toBeUndefined();
    expect(parseLiveE2eArgs(["--evidence-dir", home, "--env", "env-other", "--hub-host", "ssh://runner@hub.example"]).hubHost)
      .toBe("ssh://runner@hub.example");
    expect(resolveConfiguredHubHost(undefined, { HOME: home }, home)).toBeUndefined();
    mkdirSync(join(home, ".cursor-use"));
    writeFileSync(join(home, ".cursor-use", "config.json"), JSON.stringify({ version: 2, host: "ssh://runner@hub.example" }));
    expect(resolveConfiguredHubHost(undefined, { HOME: home }, home)).toBe("ssh://runner@hub.example");
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("E2E disk scan skips hermetic test fixtures and still scans runtime secret paths", () => {
  const installedSkill = ["ntn-", "skills"].join("");
  const cases: ReadonlyArray<readonly [string, boolean]> = [
    ["/workspace/ops/common/install-cursor-use.test.sh", true],
    ["/workspace/ops/common/foo.test.ts", true],
    ["/workspace/ops/common/foo.test.py", true],
    ["/workspace/ops/common/foo.spec.ts", true],
    ["/home/runner/src/widget.spec.tsx", true],
    [`/home/runner/.local/share/${installedSkill}/pkg/SKILL.md`, true],
    ["/home/runner/.local/share/cursor-use/skill/SKILL.md", true],
    ["/workspace/ops/common/env.fleet.sh", false],
    ["/workspace/ops/common/pool-delegation.env", false],
    ["/home/runner/project/.env", false],
    ["/home/runner/.config/cursor-use/secret.test.sh", false],
    ["/home/runner/.config/cursor-use/config.json", false],
    ["/tmp/leak.test.sh", false],
    ["/tmp/notes.txt", false],
    ["/dev/shm/cursor-slot/leak.test.py", false],
    ["/dev/shm/cursor-slot/e2e-mem.pulse", false],
    ["/etc/environment", false],
    ["/workspace/ops/common/install-cursor-use.sh", false],
  ];
  const mask = diskScanSkipMask(cases.map(([path]) => path));
  for (let index = 0; index < cases.length; index++) {
    const [path, expected] = cases[index]!;
    expect({ path, skipped: mask[index] }).toEqual({ path, skipped: expected });
  }
});

test("post-reap caller-key probe budgets for unpinned VM re-lease and retries transient empty stdout", async () => {
  const timeouts: number[] = [];
  const pauses: number[] = [];
  const outputs = ["", "MODE=600\nHTTP:000\n", "MODE=600\nSHA=0123456789abcdef0123456789abcdef01234567\nHTTP:401\n"];
  const res = await probeCallerKeyAfterReap(
    (timeoutMs) => {
      const idx = timeouts.length;
      timeouts.push(timeoutMs);
      return { exitCode: idx === 0 ? 1 : 0, stdout: outputs[idx] ?? "", stderr: "" };
    },
    async (ms) => {
      pauses.push(ms);
    },
  );
  expect(res.http).toBe(401);
  expect(res.attempts).toBe(3);
  expect(timeouts).toEqual([240_000, 180_000, 180_000]);
  expect(pauses).toEqual([4_000, 4_000]);
});
