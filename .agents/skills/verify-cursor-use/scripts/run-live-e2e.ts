#!/usr/bin/env bun
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseSshHostUrl, userConfigPath } from "../../../../src/config.ts";

export interface LiveE2eCase {
  readonly id: "E2E-A" | "E2E-B" | "E2E-C" | "E2E-D" | "E2E-E";
  readonly ok: boolean;
  readonly durationMs: number;
  readonly assertions: Readonly<Record<string, boolean | number | string>>;
  readonly error?: string;
}

export interface LiveE2eReport {
  readonly schema: "live-e2e-report/v1";
  readonly generatedAt: string;
  readonly ok: boolean;
  readonly passedCount: number;
  readonly failedCount: number;
  readonly totalDurationMs: number;
  readonly evidenceDir: string;
  readonly hubHost: string | null;
  readonly envName: string;
  readonly cases: ReadonlyArray<LiveE2eCase>;
}

export interface LiveE2eArgs {
  readonly evidenceDir: string;
  readonly hubHost?: string;
  readonly envName: string;
  readonly callerKeyHelper?: string;
}

const REPO_ROOT = resolve(fileURLToPath(new URL("../../../../", import.meta.url)));
const MAIN_TS = join(REPO_ROOT, "src/main.ts");

type JsonRecord = Record<string, unknown>;

export function parseLiveE2eArgs(argv: readonly string[]): LiveE2eArgs {
  let evidenceDir: string | undefined;
  let hubHost: string | undefined;
  let envName = "env-tts";
  let callerKeyHelper: string | undefined;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = argv[i + 1];
    if (arg === "--evidence-dir" && next) {
      evidenceDir = next;
      i++;
    } else if (arg === "--hub-host" && next) {
      hubHost = next;
      i++;
    } else if (arg === "--env" && next) {
      envName = next;
      i++;
    } else if (arg === "--caller-key-helper" && next) {
      callerKeyHelper = next;
      i++;
    } else {
      throw new Error(`Unknown or incomplete argument: ${arg ?? ""}`);
    }
  }
  if (!evidenceDir || evidenceDir.trim().length === 0) {
    throw new Error("--evidence-dir is required.");
  }
  return {
    evidenceDir,
    envName,
    ...(hubHost && hubHost.trim().length > 0 ? { hubHost: hubHost.trim() } : {}),
    ...(callerKeyHelper && callerKeyHelper.trim().length > 0 ? { callerKeyHelper: callerKeyHelper.trim() } : {}),
  };
}

export function resolveConfiguredHubHost(
  explicit: string | undefined,
  env: NodeJS.ProcessEnv = process.env,
  home = env.HOME || homedir(),
): string | undefined {
  const fromFlag = explicit?.trim();
  if (fromFlag) return fromFlag;
  const fromEnv = env.CURSOR_USE_HOST?.trim();
  if (fromEnv) return fromEnv;
  const path = userConfigPath(home);
  if (!existsSync(path)) return undefined;
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as { host?: unknown };
    return typeof parsed.host === "string" && parsed.host.trim().length > 0 ? parsed.host.trim() : undefined;
  } catch {
    return undefined;
  }
}

function asRecord(value: unknown): JsonRecord | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : undefined;
}

function redactText(text: string): string {
  return text
    .replace(/crsr_[A-Za-z0-9_-]+/g, "[REDACTED]")
    .replace(/cupd_[A-Za-z0-9_-]+/g, "[REDACTED]")
    .replace(/mk_ephem_[A-Za-z0-9_-]+/g, "[REDACTED]")
    .replace(/\bkey_[A-Za-z0-9_-]+/g, "[REDACTED]")
    .replace(/Bearer\s+\S+/gi, "Bearer [REDACTED]")
    .slice(0, 4_000);
}

function parseJsonLines(text: string): JsonRecord | undefined {
  const lines = text.split(/\r?\n/).map((line) => line.trim()).filter((line) => line.startsWith("{"));
  for (let i = lines.length - 1; i >= 0; i--) {
    try {
      const parsed = JSON.parse(lines[i] ?? "") as unknown;
      const record = asRecord(parsed);
      if (record) return record;
    } catch {
      // keep scanning
    }
  }
  return undefined;
}

interface CliResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
  readonly body: JsonRecord | undefined;
  readonly data: JsonRecord | undefined;
  readonly errorCode: string | undefined;
  readonly errorMessage: string | undefined;
}

function runCursor(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
  timeoutMs: number,
): CliResult {
  const proc = spawnSync(process.execPath, [MAIN_TS, ...args], {
    cwd: REPO_ROOT,
    env,
    encoding: "utf8",
    timeout: timeoutMs,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const stdout = proc.stdout ?? "";
  const stderr = proc.stderr ?? "";
  const body = parseJsonLines(stdout) ?? parseJsonLines(stderr);
  const data = asRecord(body?.data) ?? (body && body.ok === true ? body : undefined);
  const error = asRecord(asRecord(body)?.error) ?? asRecord(parseJsonLines(stderr)?.error);
  return {
    exitCode: proc.status ?? 1,
    stdout,
    stderr,
    body,
    data,
    errorCode: typeof error?.code === "string" ? error.code : undefined,
    errorMessage: typeof error?.message === "string" ? error.message : undefined,
  };
}

function findString(value: unknown, key: string): string | undefined {
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = findString(item, key);
      if (found) return found;
    }
    return undefined;
  }
  const record = asRecord(value);
  if (!record) return undefined;
  const direct = record[key];
  if (typeof direct === "string" && direct.length > 0) return direct;
  for (const child of Object.values(record)) {
    const found = findString(child, key);
    if (found) return found;
  }
  return undefined;
}

function findNumber(value: unknown, key: string): number | undefined {
  const record = asRecord(value);
  if (!record) {
    if (!Array.isArray(value)) return undefined;
    for (const item of value) {
      const found = findNumber(item, key);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  const direct = record[key];
  if (typeof direct === "number" && Number.isFinite(direct)) return direct;
  for (const child of Object.values(record)) {
    const found = findNumber(child, key);
    if (found !== undefined) return found;
  }
  return undefined;
}

function chargedCentsOf(value: unknown): number {
  const record = asRecord(value);
  const cost = asRecord(record?.cost);
  if (typeof cost?.chargedCents === "number") return cost.chargedCents;
  if (typeof record?.chargedCents === "number") return record.chargedCents;
  return findNumber(value, "chargedCents") ?? 0;
}

function eventTypes(value: unknown): string[] {
  const events = asRecord(value)?.events;
  if (!Array.isArray(events)) return [];
  return events.flatMap((event) => {
    const record = asRecord(event);
    return typeof record?.eventType === "string" ? [record.eventType] : [];
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolvePromise) => {
    setTimeout(resolvePromise, ms);
  });
}

const BRIDGE_KILL_PY = `
import json, os, signal, sys
delegation_id = os.environ["DELEGATION_ID"]
state = os.environ.get("CURSOR_USE_STATE_DIR") or os.path.expanduser("~/.local/state/cursor-use")
path = os.path.join(state, "bridges", delegation_id + ".json")
if (not os.path.isfile(path)) or os.path.islink(path):
    print(json.dumps({"ok": False, "error": "missing-bridge-metadata", "path": path}))
    sys.exit(2)
meta = json.load(open(path))
killed = []
for key in ("bridgePid", "sshPid"):
    pid = int(meta.get(key) or 0)
    if pid > 1:
        os.kill(pid, signal.SIGKILL)
        killed.append({"key": key, "pid": pid})
print(json.dumps({"ok": True, "killed": killed}))
`;

function killRecordedBridge(delegationId: string, hubHost: string | undefined, env: NodeJS.ProcessEnv): CliResult {
  if (!/^dlg_[a-f0-9]{8,64}$/.test(delegationId)) {
    throw new Error(`Refusing to signal an unsafe delegation id: ${delegationId}`);
  }
  const b64 = Buffer.from(BRIDGE_KILL_PY, "utf8").toString("base64");
  const remote = `DELEGATION_ID=${delegationId} python3 -c 'import base64,os; exec(base64.b64decode("${b64}").decode())'`;
  if (!hubHost) {
    const proc = spawnSync("python3", ["-c", "import base64,os; exec(base64.b64decode(os.environ['CU_BRIDGE_PY']).decode())"], {
      encoding: "utf8",
      timeout: 15_000,
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...env, CU_BRIDGE_PY: b64, DELEGATION_ID: delegationId },
    });
    return {
      exitCode: proc.status ?? 1,
      stdout: proc.stdout ?? "",
      stderr: proc.stderr ?? "",
      body: parseJsonLines(proc.stdout ?? ""),
      data: parseJsonLines(proc.stdout ?? ""),
      errorCode: undefined,
      errorMessage: proc.stderr || undefined,
    };
  }
  const parsed = parseSshHostUrl(hubHost, "--hub-host");
  const sshArgs = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"];
  if (parsed.port !== undefined) sshArgs.push("-p", String(parsed.port));
  sshArgs.push(parsed.user ? `${parsed.user}@${parsed.host}` : parsed.host, remote);
  const proc = spawnSync("ssh", sshArgs, { encoding: "utf8", timeout: 20_000, stdio: ["ignore", "pipe", "pipe"], env });
  return {
    exitCode: proc.status ?? 1,
    stdout: proc.stdout ?? "",
    stderr: proc.stderr ?? "",
    body: parseJsonLines(proc.stdout ?? ""),
    data: parseJsonLines(proc.stdout ?? ""),
    errorCode: undefined,
    errorMessage: proc.stderr || undefined,
  };
}

interface Session {
  readonly cu: (args: readonly string[], timeoutMs?: number) => CliResult;
  readonly vmName: string;
  readonly envName: string;
  readonly callerKeyHelper?: string;
  readonly hubHost?: string;
  agentId?: string;
  run1?: string;
  pid0?: number;
  delegationId?: string;
  slotId?: string;
  ownerId?: string;
}

function failCase(id: LiveE2eCase["id"], started: number, error: unknown, assertions: Record<string, boolean | number | string> = {}): LiveE2eCase {
  return {
    id,
    ok: false,
    durationMs: Date.now() - started,
    assertions,
    error: redactText(error instanceof Error ? error.message : String(error)),
  };
}

async function caseA(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    const requestId = `req-a-${session.vmName}`;
    const upArgs = [
      "vm", "up",
      "--env", session.envName,
      "--name", session.vmName,
      "--ttl", "30m",
      "--delegate-pool", "2",
      "--rollover-after", "90s",
      "--max-hours", "2",
      "--request-id", requestId,
    ];
    if (session.callerKeyHelper) {
      upArgs.push("--caller-key-label", "cu1704", "--caller-key-ttl", "1h", "--caller-key-helper", session.callerKeyHelper);
    }
    const up = session.cu(upArgs, 420_000);
    if (up.exitCode !== 0 || !up.data) {
      throw new Error(up.errorMessage ?? (up.stderr || "vm up failed"));
    }
    const agentId = findString(up.data, "agentId");
    const run1 = findString(up.data, "runId");
    const delegationId = findString(up.data, "delegationId");
    if (agentId) session.agentId = agentId;
    if (run1) session.run1 = run1;
    if (delegationId) session.delegationId = delegationId;
    if (!session.agentId) throw new Error("vm up did not return an agent id");
    assertions.run1 = session.run1 ?? "";
    assertions.delegationMinted = Boolean(session.delegationId);

    const detached = session.cu(["vm", "exec", "--name", session.vmName, "--detach", "--cmd", "sleep 3600"], 60_000);
    if (detached.exitCode !== 0) throw new Error(detached.errorMessage ?? "detach failed");
    const pid = findNumber(detached.data, "remotePid");
    if (!pid || pid <= 1) throw new Error("detach did not return remotePid");
    session.pid0 = pid;
    assertions.pid0 = pid;

    const bound = session.cu([
      "vm", "exec", "--name", session.vmName, "--cmd",
      `EPHEM=$(dirname "$CURSOR_USE_POOL_ENV_FILE"); test -n "$EPHEM" && printf '%s\\n' ${pid} > "$EPHEM/workload.pid" && echo BOUND`,
    ], 60_000);
    assertions.workloadPidBound = bound.exitCode === 0 && bound.stdout.includes("BOUND");
    if (!assertions.workloadPidBound) throw new Error("failed to bind workload.pid");

    const listed = session.cu(["vm", "list", "--name", session.vmName], 60_000);
    const startedAt = findNumber(listed.data, "startedAtEpoch");
    const ageFloor = startedAt !== undefined ? startedAt * 1000 + 95_000 : Date.now() + 95_000;
    const waitMs = Math.max(0, ageFloor - Date.now());
    assertions.rolloverWaitMs = waitMs;
    if (waitMs > 0) await sleep(waitMs);

    let run2 = "";
    let rolled = false;
    const deadline = Date.now() + 120_000;
    while (Date.now() < deadline) {
      const tick = session.cu(["vm", "reconcile", "--name", session.vmName], 180_000);
      if (tick.exitCode !== 0) throw new Error(tick.errorMessage ?? "vm reconcile failed");
      const count = findNumber(tick.data, "rolledOverCount") ?? 0;
      const action = findString(tick.data, "action");
      run2 = findString(tick.data, "leaseRunId") ?? findString(tick.data, "runId") ?? "";
      if (count >= 1 || action === "rolled-over") {
        rolled = true;
        break;
      }
      await sleep(10_000);
    }
    assertions.rolledOver = rolled;
    assertions.run2 = run2;
    if (!rolled) throw new Error("compressed rollover did not reach run_2");
    if (session.run1 && run2 === session.run1) throw new Error("run id did not change across rollover");

    const alive = session.cu(["vm", "exec", "--name", session.vmName, "--cmd", `kill -0 ${pid}`], 60_000);
    assertions.pid0AliveAcrossRollover = alive.exitCode === 0;
    if (alive.exitCode !== 0) throw new Error("PID_0 died across rollover");

    const acquired = session.cu([
      "vm", "exec", "--name", session.vmName, "--cmd",
      `cursor-use --local pool acquire --env ${session.envName} --min 1 --ttl 30m --priority normal --request-id req-a-child-${session.vmName}`,
    ], 300_000);
    if (acquired.exitCode !== 0) throw new Error(acquired.errorMessage ?? (acquired.stdout || "child pool acquire failed"));
    const childBody = parseJsonLines(acquired.stdout);
    const slotId = findString(childBody, "slotId");
    const ownerId = findString(childBody, "ownerId");
    if (slotId) session.slotId = slotId;
    if (ownerId) session.ownerId = ownerId;
    if (!session.slotId) throw new Error("child acquire did not return a slot id");
    const renewed = session.cu([
      "vm", "exec", "--name", session.vmName, "--cmd",
      `cursor-use --local pool renew --slot-id ${session.slotId} --ttl 30m`,
    ], 60_000);
    if (renewed.exitCode !== 0) throw new Error(renewed.errorMessage ?? "pool renew failed");
    const renewBody = parseJsonLines(renewed.stdout);
    assertions.renewRolloverRecommended = findString(renewBody, "rolloverRecommended") ?? String(asRecord(asRecord(renewBody)?.data)?.rolloverRecommended ?? "");
    assertions.poolRenewed = renewed.exitCode === 0;

    if (session.callerKeyHelper) {
      const probe = process.env.CURSOR_USE_CALLER_KEY_PROBE_URL?.trim();
      if (probe && !/[\s'"`]/.test(probe)) {
        const checked = session.cu([
          "vm", "exec", "--name", session.vmName, "--allow-non-zero", "--cmd",
          `KEY=$(find "$(dirname "$CURSOR_USE_POOL_ENV_FILE")" -type f -name '*.key' ! -type l -size +0c | head -n 1); if [ -z "$KEY" ]; then echo KEYFILE=ABSENT; exit 2; fi; CODE=$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $(cat "$KEY")" ${probe} || echo 000); echo KEYFILE=PRESENT; echo HTTP:$CODE`,
        ], 60_000);
        assertions.callerKeyHttpCheck = redactText(checked.stdout).includes("HTTP:2") ? "2xx" : "failed";
        if (assertions.callerKeyHttpCheck !== "2xx") throw new Error(`caller-key HTTP check failed: ${redactText(checked.stdout)}`);
      } else {
        const checked = session.cu([
          "vm", "exec", "--name", session.vmName, "--cmd",
          `KEY=$(find "$(dirname "$CURSOR_USE_POOL_ENV_FILE")" -type f -name '*.key' ! -type l -size +0c | head -n 1); if [ -n "$KEY" ]; then echo KEYFILE=PRESENT; else echo KEYFILE=ABSENT; exit 2; fi`,
        ], 60_000);
        assertions.callerKeyHttpCheck = "skipped";
        assertions.callerKeyFilePresent = checked.stdout.includes("KEYFILE=PRESENT");
        if (!assertions.callerKeyFilePresent) throw new Error("caller-key file was not installed");
      }
    } else {
      assertions.callerKeyHttpCheck = "skipped";
    }

    const traced = session.cu(["trace", session.agentId], 60_000);
    if (traced.exitCode !== 0) throw new Error(traced.errorMessage ?? "trace failed");
    const types = eventTypes(traced.data);
    assertions.traceHasRolloverStart = types.includes("rollover_start");
    assertions.traceHasRolloverDone = types.includes("rollover_done");
    const rawTrace = JSON.stringify(traced.data ?? {});
    assertions.traceScrubbed = !/cupd_[A-Za-z0-9_-]+/.test(rawTrace) && !/crsr_[A-Za-z0-9_-]+/.test(rawTrace);
    if (!assertions.traceHasRolloverStart || !assertions.traceHasRolloverDone) {
      throw new Error(`trace missing rollover events: ${types.join(",")}`);
    }
    return { id: "E2E-A", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-A", started, error, assertions);
  }
}

async function caseB(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.delegationId || !session.agentId) throw new Error("E2E-A did not leave a delegation to kill");
    const killed = killRecordedBridge(session.delegationId, session.hubHost, process.env);
    assertions.bridgeSignalExit = killed.exitCode;
    if (killed.exitCode !== 0) throw new Error(killed.errorMessage ?? (killed.stdout || "bridge kill failed"));
    const t0 = Date.now();
    const tick = session.cu(["vm", "reconcile", "--name", session.vmName], 60_000);
    if (tick.exitCode !== 0) throw new Error(tick.errorMessage ?? "reconcile after bridge kill failed");
    const traced = session.cu(["trace", session.agentId, "--event-type", "bridge_heal"], 30_000);
    const healed = eventTypes(traced.data).includes("bridge_heal") || (traced.stdout.includes("bridge_heal"));
    assertions.healMs = Date.now() - t0;
    assertions.bridgeHealed = healed;
    if (!healed) throw new Error("bridge_heal was not recorded");
    if (Number(assertions.healMs) >= 35_000) throw new Error(`bridge heal took ${assertions.healMs}ms`);
    return { id: "E2E-B", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-B", started, error, assertions);
  }
}

async function caseC(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.agentId) throw new Error("master VM is not up");
    const requestId = `req-c-${session.vmName}`;
    const acquired = session.cu([
      "vm", "exec", "--name", session.vmName, "--cmd",
      `cursor-use --local pool acquire --env ${session.envName} --min 1 --priority eco --ttl 90s --request-id ${requestId}`,
    ], 300_000);
    if (acquired.exitCode !== 0) throw new Error(acquired.errorMessage ?? (acquired.stdout || "eco acquire failed"));
    const body = parseJsonLines(acquired.stdout);
    const slotId = findString(body, "slotId");
    const ownerId = findString(body, "ownerId") ?? session.ownerId;
    if (!slotId) throw new Error("eco acquire did not return a slot id");
    await sleep(60_000);
    const renewed = session.cu([
      "vm", "exec", "--name", session.vmName, "--cmd",
      `cursor-use --local pool renew --slot-id ${slotId} --ttl 180s`,
    ], 60_000);
    if (renewed.exitCode !== 0) throw new Error(renewed.errorMessage ?? "eco renew failed");
    await sleep(70_000);
    const statusArgs = ["pool", "status", "--no-sync", ...(ownerId ? ["--owner-id", ownerId] : [])];
    const status = session.cu(statusArgs, 60_000);
    if (status.exitCode !== 0) throw new Error(status.errorMessage ?? "pool status failed");
    const active = findNumber(status.data, "activeLeaseCount") ?? 0;
    assertions.leasedCount = active;
    assertions.survived130s = active > 0;
    if (active <= 0) throw new Error("renewed eco lease was gone before 130s");

    const high = session.cu([
      "pool", "acquire",
      "--env", session.envName,
      "--min", "1",
      "--priority", "high",
      "--max-active-vms", String(Math.max(1, active)),
      "--request-id", `req-high-${session.vmName}`,
    ], 180_000);
    const after = session.cu(statusArgs, 60_000);
    const preempted = findNumber(after.data, "preemptedLeaseCount") ?? findNumber(high.data, "preemptedLeaseIds") ?? 0;
    assertions.preemptedLeaseCount = preempted;
    assertions.highAcquireExit = high.exitCode;
    if (preempted < 1) throw new Error("eco lease was not marked preempted");
    return { id: "E2E-C", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-C", started, error, assertions);
  }
}

async function caseE(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.agentId) throw new Error("master VM is not up");
    const before = session.cu(["usage", "--agent-id", session.agentId], 60_000);
    const beforeCents = before.exitCode === 0 ? chargedCentsOf(before.data) : 0;
    const probed = session.cu([
      "vm", "exec", "--name", session.vmName, "--allow-non-zero", "--cmd",
      `if [ -n "\${CURSOR_API_KEY:-}" ]; then echo KEY=PRESENT; else echo KEY=ABSENT; fi; if [ -z "\${CURSOR_USE_POOL_TOKEN:-}" ]; then echo TOKEN=ABSENT; exit 3; fi; cursor-use --local pool acquire --env ${session.envName} --min 1 --delegate-pool 1 --request-id req-nested-${session.vmName}; echo NESTED_EXIT:$?`,
    ], 60_000);
    const text = `${probed.stdout}\n${probed.stderr}`;
    assertions.keyAbsent = text.includes("KEY=ABSENT") && !text.includes("KEY=PRESENT");
    assertions.nestedExitSeen = /NESTED_EXIT:(?!0\b)\d+/.test(text) || text.includes("POOL_DELEGATION_FORBIDDEN");
    assertions.forbidden = text.includes("POOL_DELEGATION_FORBIDDEN");
    assertions.depth1 = text.includes("depth=1");
    if (!assertions.keyAbsent) throw new Error("CURSOR_API_KEY was present inside the delegated VM");
    if (!assertions.forbidden || !assertions.depth1) throw new Error(redactText(text) || "nested delegate-pool was not forbidden");
    const execBurn = findNumber(probed.data, "tokensBurned");
    if (execBurn !== undefined) {
      assertions.tokensBurned = execBurn;
      if (execBurn !== 0) throw new Error(`vm exec burned ${execBurn} tokens`);
    }
    const after = session.cu(["usage", "--agent-id", session.agentId], 60_000);
    const afterCents = after.exitCode === 0 ? chargedCentsOf(after.data) : beforeCents;
    assertions.chargedCentsBefore = beforeCents;
    assertions.chargedCentsAfter = afterCents;
    assertions.chargedCentsDelta = afterCents - beforeCents;
    if (afterCents !== beforeCents) throw new Error(`nested call changed chargedCents by ${afterCents - beforeCents}`);
    return { id: "E2E-E", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-E", started, error, assertions);
  }
}

async function caseD(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.agentId || !session.pid0) throw new Error("PID_0 was not started");
    const ownerId = session.ownerId;
    const killed = session.cu(["vm", "exec", "--name", session.vmName, "--allow-non-zero", "--cmd", `kill -9 ${session.pid0} || true`], 60_000);
    assertions.pidSignalExit = killed.exitCode;
    let leasedCount = -1;
    let sawCascade = false;
    const deadline = Date.now() + 90_000;
    while (Date.now() < deadline) {
      const traced = session.cu(["trace", session.agentId, "--event-type", "cascade_reap"], 30_000);
      sawCascade = traced.stdout.includes("cascade_reap") || eventTypes(traced.data).includes("cascade_reap");
      const statusArgs = ["pool", "status", "--no-sync", ...(ownerId ? ["--owner-id", ownerId] : [])];
      const status = session.cu(statusArgs, 30_000);
      leasedCount = findNumber(status.data, "activeLeaseCount") ?? -1;
      if (sawCascade && leasedCount === 0) break;
      await sleep(5_000);
    }
    assertions.cascadeReap = sawCascade;
    assertions.leasedCount = leasedCount;
    if (!sawCascade) throw new Error("cascade_reap was not recorded within 90s of PID_0 exit");
    if (leasedCount !== 0) throw new Error(`leasedCount ${leasedCount} after pool.complete`);
    return { id: "E2E-D", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-D", started, error, assertions);
  }
}

function cleanupSession(session: Session): void {
  if (session.pid0) {
    try {
      session.cu(["vm", "exec", "--name", session.vmName, "--allow-non-zero", "--cmd", `kill -9 ${session.pid0} || true`], 30_000);
    } catch {
      // best-effort
    }
  }
  try { session.cu(["vm", "unpin", "--name", session.vmName], 60_000); } catch { /* best-effort */ }
  try { session.cu(["vm", "down", "--name", session.vmName, "--allow-dirty"], 180_000); } catch { /* best-effort */ }
}

export async function runLiveE2e(input: {
  readonly evidenceDir: string;
  readonly hubHost?: string | undefined;
  readonly envName: string;
  readonly callerKeyHelper?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): Promise<LiveE2eReport> {
  const evidenceDir = resolve(input.evidenceDir);
  mkdirSync(evidenceDir, { recursive: true });
  const env = input.env ?? process.env;
  const hubHost = resolveConfiguredHubHost(input.hubHost, env);
  const vmName = `cu1704${Date.now().toString(36)}`;
  const prefix = hubHost ? ["--host", hubHost] : [];
  const session: Session = {
    vmName,
    envName: input.envName,
    cu: (args, timeoutMs = 60_000) => runCursor([...prefix, ...args], env, timeoutMs),
    ...(input.callerKeyHelper ? { callerKeyHelper: input.callerKeyHelper } : {}),
    ...(hubHost ? { hubHost } : {}),
  };
  const started = Date.now();
  const produced: LiveE2eCase[] = [];
  try {
    const a = await caseA(session);
    produced.push(a);
    produced.push(a.ok ? await caseB(session) : failCase("E2E-B", Date.now(), "skipped: E2E-A did not leave a live master"));
    produced.push(a.ok ? await caseC(session) : failCase("E2E-C", Date.now(), "skipped: E2E-A did not leave a live master"));
    const e = a.ok ? await caseE(session) : failCase("E2E-E", Date.now(), "skipped: E2E-A did not leave a live master");
    const d = a.ok ? await caseD(session) : failCase("E2E-D", Date.now(), "skipped: E2E-A did not leave a live master");
    produced.push(d, e);
  } finally {
    const ordered = (["E2E-A", "E2E-B", "E2E-C", "E2E-D", "E2E-E"] as const).map((id) =>
      produced.find((item) => item.id === id) ?? failCase(id, started, "case did not run"),
    );
    const passedCount = ordered.filter((item) => item.ok).length;
    const report: LiveE2eReport = {
      schema: "live-e2e-report/v1",
      generatedAt: new Date().toISOString(),
      ok: passedCount === ordered.length,
      passedCount,
      failedCount: ordered.length - passedCount,
      totalDurationMs: Date.now() - started,
      evidenceDir,
      hubHost: hubHost ?? null,
      envName: input.envName,
      cases: ordered,
    };
    writeFileSync(join(evidenceDir, "live-e2e-report.json"), `${JSON.stringify(report, null, 2)}\n`);
    if (session.agentId) cleanupSession(session);
  }
  const written = JSON.parse(readFileSync(join(evidenceDir, "live-e2e-report.json"), "utf8")) as LiveE2eReport;
  return written;
}

if (import.meta.main) {
  try {
    const args = parseLiveE2eArgs(process.argv.slice(2));
    const report = await runLiveE2e(args);
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
    if (!report.ok) process.exit(1);
  } catch (error) {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exit(2);
  }
}
