import { expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runWireTwins, type WireTwinReport } from "../.agents/skills/verify-cursor-use/scripts/run-wire-twins.ts";

test("verify-cursor-use Wire-Twin suite passes all 8 end-to-end scenarios", async () => {
  const evidenceDir = mkdtempSync(join(tmpdir(), "cu-verify-skill-"));
  try {
    const report = await runWireTwins({ evidenceDir });
    expect(report.ok).toBe(true);
    expect(report.passedCount).toBe(8);
    expect(report.failedCount).toBe(0);

    const reportPath = join(evidenceDir, "wire-twin-report.json");
    expect(existsSync(reportPath)).toBe(true);
    const parsed = JSON.parse(readFileSync(reportPath, "utf8")) as WireTwinReport;
    expect(parsed.ok).toBe(true);
    expect(parsed.twins).toHaveLength(8);
    for (const twin of parsed.twins) {
      expect(twin.ok).toBe(true);
      expect(existsSync(join(evidenceDir, "twins", `${twin.id}.json`))).toBe(true);
    }
  } finally {
    rmSync(evidenceDir, { recursive: true, force: true });
  }
}, 20_000);
