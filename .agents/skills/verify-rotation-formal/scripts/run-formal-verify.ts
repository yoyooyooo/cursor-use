#!/usr/bin/env bun
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export interface TlcModelRunSummary {
  readonly model: string;
  readonly ok: boolean;
  readonly exitCode: number;
  readonly durationMs: number;
  readonly statesGenerated: number;
  readonly distinctStates: number;
  readonly searchDepth: number;
  readonly statechartDotBytes: number;
  readonly actionCoverage: Readonly<Record<string, number>>;
  readonly zeroCoverageActions: ReadonlyArray<string>;
  readonly zeroCoverageSublines: ReadonlyArray<string>;
  readonly violatedProperty?: string;
  readonly errorLine?: string;
}

export interface MutationKillSummary {
  readonly id: string;
  readonly model: string;
  readonly constantName: string;
  readonly description: string;
  readonly expectedViolation: ReadonlyArray<string>;
  readonly killed: boolean;
  readonly exitCode: number;
  readonly durationMs: number;
  readonly observedViolation?: string;
  readonly errorLine?: string;
}

export interface FormalVerificationReport {
  readonly schema: "rotation-formal-report/v1";
  readonly ok: boolean;
  readonly javaBin: string;
  readonly tla2toolsJar: string;
  readonly totalDurationMs: number;
  readonly baselinePassedCount: number;
  readonly baselineTotalCount: number;
  readonly baseline: ReadonlyArray<TlcModelRunSummary>;
  readonly mutationsEnabled: boolean;
  readonly mutationsKilledCount: number;
  readonly mutationsTotalCount: number;
  readonly mutations: ReadonlyArray<MutationKillSummary>;
}

const SCRIPT_DIR = dirname(fileURLToPath(import.meta.url));
const MODELS_DIR = resolve(SCRIPT_DIR, "../models");

const BASELINE_MODELS = ["StorageCutoverFencing", "PoolRotationQuota"] as const;

export const DESTRUCTIVE_MUTATIONS: ReadonlyArray<{
  readonly id: string;
  readonly model: (typeof BASELINE_MODELS)[number];
  readonly constantName: string;
  readonly description: string;
  readonly expectedViolation: ReadonlyArray<string>;
}> = [
  {
    id: "M1-merge-lanes-or-double-deduct-b-other",
    model: "PoolRotationQuota",
    constantName: "MutMergeLanesDoubleDeduct",
    description:
      "Merge standard/storage quota lanes or double-deduct external lease reservation B_other without LEASE_ID self-exclusion",
    expectedViolation: ["BothGroupsEventuallyRotate", "DualLaneQuotaConservation"],
  },
  {
    id: "M2-watchdog-killpg-misses-setsid-backend",
    model: "StorageCutoverFencing",
    constantName: "MutWatchdogMissSetsid",
    description:
      "Watchdog kills only postmaster process group instead of dedicated postgres UID kill(-1, SIGKILL), leaving setsid() write backend alive past T_fence",
    expectedViolation: ["NoSplitBrainAndZeroCommittedLoss"],
  },
  {
    id: "M3-cutover-rollback-skip-clear-sync-or-set-local-ro",
    model: "StorageCutoverFencing",
    constantName: "MutRollbackSkipClearOrSetLocal",
    description:
      "Skip standalone clear of synchronous_standby_names or SET LOCAL transaction_read_only = off when rolling back CUTOVER_INTENT on dead shadow",
    expectedViolation: ["TwoPhaseCutoverSafety", "TwoPhaseCutoverAndBootstrapWritable"],
  },
  {
    id: "M4-reap-inline-marks-archiving-ttl-expired",
    model: "PoolRotationQuota",
    constantName: "MutReapArchivingTtlExpired",
    description:
      "Allow reapInline to mark interrupted ARCHIVING slot as ttl-expired and silently skip vmDownCore with fake-green archivedCount=0",
    expectedViolation: ["NoLeaseIdTombstoneAndReentrantArchive"],
  },
  {
    id: "M5-passive-discovery-resurrects-draining-to-hot-idle",
    model: "PoolRotationQuota",
    constantName: "MutPassiveResurrectDraining",
    description:
      "Allow passive discovery to overwrite one-way ARCHIVE_PENDING or ARCHIVING draining slot back to HOT_IDLE",
    expectedViolation: ["NoLeaseIdTombstoneAndReentrantArchive"],
  },
  {
    id: "M6-release-writes-expires-outside-lock-guard",
    model: "PoolRotationQuota",
    constantName: "MutReleaseExpiresOutsideGuard",
    description:
      "Write remote .expires outside .lock.guard after workspace cleanup without re-locking and re-verifying absence of active .lock",
    expectedViolation: ["NoActiveLeaseOrExpiresRollback"],
  },
];

export function resolveJavaBinary(env: NodeJS.ProcessEnv = process.env): string {
  const candidates = [
    env.JAVA_BIN,
    Bun.which("java") ?? undefined,
    join(homedir(), ".local", "bin", "java"),
    "/opt/homebrew/opt/openjdk/bin/java",
    "/usr/bin/java",
  ];
  for (const candidate of candidates) {
    if (candidate && existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error("Unable to locate java binary via JAVA_BIN, PATH, or ~/.local/bin/java");
}

export function resolveTla2ToolsJar(env: NodeJS.ProcessEnv = process.env): string {
  const candidates = [
    env.TLA2TOOLS_JAR,
    join(homedir(), ".cache", "tla2tools", "tla2tools.jar"),
    "/usr/local/share/tla2tools/tla2tools.jar",
  ];
  for (const candidate of candidates) {
    if (candidate && existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error("Unable to locate tla2tools.jar via TLA2TOOLS_JAR or ~/.cache/tla2tools/tla2tools.jar");
}

function parseTlcMetrics(output: string, modelName: string): {
  readonly statesGenerated: number;
  readonly distinctStates: number;
  readonly searchDepth: number;
  readonly actionCoverage: Readonly<Record<string, number>>;
  readonly zeroCoverageActions: ReadonlyArray<string>;
  readonly zeroCoverageSublines: ReadonlyArray<string>;
  readonly violatedProperty?: string;
  readonly errorLine?: string;
} {
  let statesGenerated = 0;
  let distinctStates = 0;
  let searchDepth = 0;

  for (const match of output.matchAll(/([\d,]+)\s+states generated,\s+([\d,]+)\s+distinct states found/g)) {
    const gen = Number.parseInt((match[1] ?? "0").replaceAll(",", ""), 10);
    const dist = Number.parseInt((match[2] ?? "0").replaceAll(",", ""), 10);
    statesGenerated = Math.max(statesGenerated, gen);
    distinctStates = Math.max(distinctStates, dist);
  }
  const depthMatch = output.match(/The depth of the complete state graph search is\s+(\d+)/);
  if (depthMatch?.[1]) {
    searchDepth = Number.parseInt(depthMatch[1], 10);
  }

  const actionCoverage: Record<string, number> = {};
  const zeroCoverageActions: string[] = [];
  const zeroCoverageSublines: string[] = [];
  const covRe = new RegExp(
    `^<([A-Za-z0-9_]+)\\s+line\\s+\\d+,\\s+col\\s+\\d+\\s+to\\s+line\\s+\\d+,\\s+col\\s+\\d+\\s+of\\s+module\\s+${modelName}>:\\s+(\\d+):(\\d+)\\s*$`,
    "gm",
  );
  for (const match of output.matchAll(covRe)) {
    const actionName = match[1];
    const totalTransitions = Number.parseInt(match[3] ?? "0", 10);
    if (actionName) {
      actionCoverage[actionName] = totalTransitions;
      if (totalTransitions === 0) {
        zeroCoverageActions.push(actionName);
      }
    }
  }
  const subCovZeroRe = new RegExp(
    `^\\s*[|\\s]*line\\s+\\d+,\\s+col\\s+\\d+\\s+to\\s+line\\s+\\d+,\\s+col\\s+\\d+\\s+of\\s+module\\s+${modelName}:\\s+0\\s*$`,
    "gm",
  );
  for (const match of output.matchAll(subCovZeroRe)) {
    if (match[0]) {
      zeroCoverageSublines.push(match[0].trim());
    }
  }

  const invMatch = output.match(/Error:\s+Invariant\s+([A-Za-z0-9_]+)\s+is violated/);
  const propMatch = output.match(/Error:\s+Temporal property\s+([A-Za-z0-9_]+)\s+was violated/);
  const errLineMatch = output.match(/^Error:\s+.*$/m);
  const violatedProperty = invMatch?.[1] ?? propMatch?.[1];

  return {
    statesGenerated,
    distinctStates,
    searchDepth,
    actionCoverage,
    zeroCoverageActions,
    zeroCoverageSublines,
    ...(violatedProperty ? { violatedProperty } : {}),
    ...(errLineMatch?.[0] ? { errorLine: errLineMatch[0].trim() } : {}),
  };
}

function invokeTlc(params: {
  readonly javaBin: string;
  readonly tla2toolsJar: string;
  readonly workDir: string;
  readonly runTag: string;
  readonly modelName: string;
  readonly cfgPath: string;
  readonly collectCoverage?: boolean | undefined;
  readonly dumpDotPath?: string | undefined;
}): {
  readonly exitCode: number;
  readonly durationMs: number;
  readonly output: string;
} {
  const metaDir = join(params.workDir, `meta-${params.runTag}`);
  const collectCoverage = params.collectCoverage ?? false;
  const args = [
    "-XX:+UseParallelGC",
    "-cp",
    params.tla2toolsJar,
    "tlc2.TLC",
    "-workers",
    collectCoverage ? "1" : "auto",
    "-cleanup",
    "-noGenerateSpecTE",
    "-metadir",
    metaDir,
  ];
  if (collectCoverage) {
    args.push("-coverage", "1");
  }
  if (params.dumpDotPath) {
    args.push("-dump", "dot", params.dumpDotPath);
  }
  args.push("-config", params.cfgPath, join(params.workDir, `${params.modelName}.tla`));

  const t0 = performance.now();
  const proc = Bun.spawnSync([params.javaBin, ...args], {
    cwd: params.workDir,
    stdout: "pipe",
    stderr: "pipe",
  });
  const durationMs = Math.round(performance.now() - t0);
  const stdout = new TextDecoder().decode(proc.stdout);
  const stderr = new TextDecoder().decode(proc.stderr);
  return {
    exitCode: proc.exitCode,
    durationMs,
    output: `${stdout}\n${stderr}`,
  };
}

export function runFormalVerification(options: {
  readonly selftestMutations?: boolean | undefined;
  readonly dumpDot?: boolean | undefined;
  readonly evidenceDir?: string | undefined;
} = {}): FormalVerificationReport {
  const selftestMutations = options.selftestMutations ?? false;
  const dumpDot = options.dumpDot ?? true;
  const javaBin = resolveJavaBinary();
  const tla2toolsJar = resolveTla2ToolsJar();

  const workDir = mkdtempSync(join(tmpdir(), `verify-rotation-formal-${process.pid}-`));
  const tStart = performance.now();

  try {
    for (const model of BASELINE_MODELS) {
      copyFileSync(join(MODELS_DIR, `${model}.tla`), join(workDir, `${model}.tla`));
      copyFileSync(join(MODELS_DIR, `${model}.cfg`), join(workDir, `${model}.cfg`));
    }

    const baseline: TlcModelRunSummary[] = [];
    for (const model of BASELINE_MODELS) {
      const dotPath = dumpDot ? join(workDir, `${model}.dot`) : undefined;
      const run = invokeTlc({
        javaBin,
        tla2toolsJar,
        workDir,
        runTag: `base-${model}`,
        modelName: model,
        cfgPath: join(workDir, `${model}.cfg`),
        collectCoverage: true,
        dumpDotPath: dotPath,
      });
      const metrics = parseTlcMetrics(run.output, model);
      const dotBytes = dotPath && existsSync(dotPath) ? statSync(dotPath).size : 0;
      const dotValid = !dumpDot || (dotBytes > 256 && readFileSync(dotPath!, "utf8").includes("digraph"));
      const coverageComplete =
        Object.keys(metrics.actionCoverage).length > 0
        && metrics.zeroCoverageActions.length === 0
        && metrics.zeroCoverageSublines.length === 0;
      const ok =
        run.exitCode === 0
        && run.output.includes("Model checking completed. No error has been found.")
        && metrics.distinctStates > 0
        && coverageComplete
        && dotValid;

      if (options.evidenceDir && dotPath && existsSync(dotPath)) {
        const outDir = resolve(options.evidenceDir);
        mkdirSync(outDir, { recursive: true });
        copyFileSync(dotPath, join(outDir, `${model}.dot`));
      }

      baseline.push({
        model,
        ok,
        exitCode: run.exitCode,
        durationMs: run.durationMs,
        statesGenerated: metrics.statesGenerated,
        distinctStates: metrics.distinctStates,
        searchDepth: metrics.searchDepth,
        statechartDotBytes: dotBytes,
        actionCoverage: metrics.actionCoverage,
        zeroCoverageActions: metrics.zeroCoverageActions,
        zeroCoverageSublines: metrics.zeroCoverageSublines,
        ...(metrics.violatedProperty ? { violatedProperty: metrics.violatedProperty } : {}),
        ...(metrics.errorLine ? { errorLine: metrics.errorLine } : {}),
      });
    }

    const mutations: MutationKillSummary[] = [];
    if (selftestMutations) {
      for (const spec of DESTRUCTIVE_MUTATIONS) {
        const baseCfg = readFileSync(join(workDir, `${spec.model}.cfg`), "utf8");
        const needle = `${spec.constantName} = FALSE`;
        if (!baseCfg.includes(needle)) {
          throw new Error(`Missing baseline constant "${needle}" in ${spec.model}.cfg`);
        }
        const mutatedCfgText = baseCfg.replace(needle, `${spec.constantName} = TRUE`);
        const mutatedCfgPath = join(workDir, `${spec.id}.cfg`);
        writeFileSync(mutatedCfgPath, mutatedCfgText, "utf8");

        const run = invokeTlc({
          javaBin,
          tla2toolsJar,
          workDir,
          runTag: spec.id,
          modelName: spec.model,
          cfgPath: mutatedCfgPath,
        });
        const metrics = parseTlcMetrics(run.output, spec.model);
        const matchesExpected =
          metrics.violatedProperty !== undefined
          && spec.expectedViolation.includes(metrics.violatedProperty);
        const killed = run.exitCode !== 0 && matchesExpected;

        mutations.push({
          id: spec.id,
          model: spec.model,
          constantName: spec.constantName,
          description: spec.description,
          expectedViolation: spec.expectedViolation,
          killed,
          exitCode: run.exitCode,
          durationMs: run.durationMs,
          ...(metrics.violatedProperty ? { observedViolation: metrics.violatedProperty } : {}),
          ...(metrics.errorLine ? { errorLine: metrics.errorLine } : {}),
        });
      }
    }

    const baselinePassedCount = baseline.filter((b) => b.ok).length;
    const mutationsKilledCount = mutations.filter((m) => m.killed).length;
    const allOk =
      baselinePassedCount === BASELINE_MODELS.length
      && (!selftestMutations || mutationsKilledCount === DESTRUCTIVE_MUTATIONS.length);

    const report: FormalVerificationReport = {
      schema: "rotation-formal-report/v1",
      ok: allOk,
      javaBin,
      tla2toolsJar,
      totalDurationMs: Math.round(performance.now() - tStart),
      baselinePassedCount,
      baselineTotalCount: BASELINE_MODELS.length,
      baseline,
      mutationsEnabled: selftestMutations,
      mutationsKilledCount,
      mutationsTotalCount: selftestMutations ? DESTRUCTIVE_MUTATIONS.length : 0,
      mutations,
    };

    if (options.evidenceDir) {
      const outDir = resolve(options.evidenceDir);
      mkdirSync(outDir, { recursive: true });
      writeFileSync(join(outDir, "formal-verify-report.json"), `${JSON.stringify(report, null, 2)}\n`, "utf8");
    }

    return report;
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  let selftestMutations = false;
  let dumpDot = true;
  let evidenceDir: string | undefined;

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "--selftest-mutations") {
      selftestMutations = true;
    } else if (arg === "--no-dump-dot") {
      dumpDot = false;
    } else if (arg === "--evidence-dir" && args[i + 1]) {
      evidenceDir = args[i + 1]!;
      i += 1;
    }
  }

  const report = runFormalVerification({ selftestMutations, dumpDot, evidenceDir });
  console.log(JSON.stringify(report, null, 2));
  if (!report.ok) {
    process.exit(1);
  }
}
