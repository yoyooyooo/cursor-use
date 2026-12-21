#!/usr/bin/env bun
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseSshHostUrl, userConfigPath } from "../../../../src/platform/config.ts";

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
  readonly callerKeyProbeUrl?: string;
}

const REPO_ROOT = resolve(fileURLToPath(new URL("../../../../", import.meta.url)));
const MAIN_TS = join(REPO_ROOT, "src/main.ts");
const CALLER_KEY_NAME = `${["mag", "pie"].join("")}-ephem.key`;

type JsonRecord = Record<string, unknown>;

export function parseLiveE2eArgs(argv: readonly string[]): LiveE2eArgs {
  let evidenceDir: string | undefined;
  let hubHost: string | undefined;
  let envName = "env-tts";
  let callerKeyHelper: string | undefined;
  let callerKeyProbeUrl: string | undefined;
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
    } else if (arg === "--caller-key-probe-url" && next) {
      callerKeyProbeUrl = next;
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
    ...(callerKeyProbeUrl && callerKeyProbeUrl.trim().length > 0 ? { callerKeyProbeUrl: callerKeyProbeUrl.trim() } : {}),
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

function cliFrom(stdout: string, stderr: string, status: number | null): CliResult {
  const body = parseJsonLines(stdout) ?? parseJsonLines(stderr);
  const data = asRecord(body?.data) ?? (body && body.ok === true ? body : undefined);
  const error = asRecord(asRecord(body)?.error) ?? asRecord(parseJsonLines(stderr)?.error);
  return {
    exitCode: status ?? 1,
    stdout,
    stderr,
    body,
    data,
    errorCode: typeof error?.code === "string" ? error.code : undefined,
    errorMessage: typeof error?.message === "string" ? error.message : undefined,
  };
}

function runCursor(args: readonly string[], env: NodeJS.ProcessEnv, timeoutMs: number): CliResult {
  const proc = spawnSync(process.execPath, [MAIN_TS, ...args], {
    cwd: REPO_ROOT,
    env,
    encoding: "utf8",
    timeout: timeoutMs,
    stdio: ["ignore", "pipe", "pipe"],
  });
  return cliFrom(proc.stdout ?? "", proc.stderr ?? "", proc.status);
}

function runHub(command: string, hubHost: string | undefined, env: NodeJS.ProcessEnv, timeoutMs = 20_000): CliResult {
  if (!hubHost) {
    const proc = spawnSync("bash", ["-lc", command], {
      encoding: "utf8",
      timeout: timeoutMs,
      stdio: ["ignore", "pipe", "pipe"],
      env,
    });
    return cliFrom(proc.stdout ?? "", proc.stderr ?? "", proc.status);
  }
  const parsed = parseSshHostUrl(hubHost, "--hub-host");
  const sshArgs = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"];
  if (parsed.port !== undefined) sshArgs.push("-p", String(parsed.port));
  sshArgs.push(parsed.user ? `${parsed.user}@${parsed.host}` : parsed.host, command);
  const proc = spawnSync("ssh", sshArgs, {
    encoding: "utf8",
    timeout: timeoutMs,
    stdio: ["ignore", "pipe", "pipe"],
    env,
  });
  return cliFrom(proc.stdout ?? "", proc.stderr ?? "", proc.status);
}

function assertHubReconcileTimer(hubHost: string | undefined, env: NodeJS.ProcessEnv): void {
  const checked = runHub("systemctl is-active cursor-use-hub-reconcile.timer", hubHost, env, 20_000);
  const state = checked.stdout.trim();
  if (checked.exitCode !== 0 || state !== "active") {
    throw new Error(
      `cursor-use-hub-reconcile.timer is not active on the hub (got ${state || "empty"}, exit ${checked.exitCode}). ${redactText(checked.stderr)}`,
    );
  }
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

function findBoolean(value: unknown, key: string): boolean | undefined {
  const record = asRecord(value);
  if (!record) {
    if (!Array.isArray(value)) return undefined;
    for (const item of value) {
      const found = findBoolean(item, key);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  const direct = record[key];
  if (typeof direct === "boolean") return direct;
  for (const child of Object.values(record)) {
    const found = findBoolean(child, key);
    if (found !== undefined) return found;
  }
  return undefined;
}

function recordsOf(value: unknown, key: string): JsonRecord[] {
  const record = asRecord(value);
  const raw = record?.[key];
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((item) => {
    const row = asRecord(item);
    return row ? [row] : [];
  });
}

function leaseTier(lease: JsonRecord): string {
  const value = lease.priority ?? lease.tier;
  return typeof value === "string" ? value : "";
}

interface TraceEvent {
  readonly eventId: number;
  readonly eventType: string;
}

function traceEvents(value: unknown): TraceEvent[] {
  return recordsOf(value, "events").flatMap((event) => {
    const eventType = event.eventType;
    const eventId = event.eventId;
    if (typeof eventType !== "string" || typeof eventId !== "number") return [];
    return [{ eventId, eventType }];
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolvePromise) => {
    setTimeout(resolvePromise, ms);
  });
}

function b64(text: string): string {
  return Buffer.from(text, "utf8").toString("base64");
}

function requireDelegationId(delegationId: string): string {
  if (!/^dlg_[a-f0-9]{8,64}$/.test(delegationId)) {
    throw new Error(`Refusing to touch an unsafe delegation id: ${delegationId}`);
  }
  return delegationId;
}

const BRIDGE_PY = `
import json, os, signal, sys
delegation_id = os.environ["DELEGATION_ID"]
action = os.environ.get("BRIDGE_ACTION", "read")
state = os.environ.get("CURSOR_USE_STATE_DIR") or os.path.expanduser("~/.local/state/cursor-use")
path = os.path.join(state, "bridges", delegation_id + ".json")
if action == "read":
    if (not os.path.isfile(path)) or os.path.islink(path):
        print(json.dumps({"ok": False, "present": False}))
        sys.exit(0)
    meta = json.load(open(path))
    print(json.dumps({"ok": True, "present": True, "bridgePid": meta.get("bridgePid"), "sshPid": meta.get("sshPid"), "endpoint": meta.get("endpoint"), "localPort": meta.get("localPort"), "remotePort": meta.get("remotePort")}))
    sys.exit(0)
if (not os.path.isfile(path)) or os.path.islink(path):
    print(json.dumps({"ok": False, "error": "missing-bridge-metadata"}))
    sys.exit(2)
meta = json.load(open(path))
pid = int(meta.get("bridgePid") or 0)
if pid <= 1:
    print(json.dumps({"ok": False, "error": "missing-bridge-pid"}))
    sys.exit(2)
os.kill(pid, signal.SIGKILL)
print(json.dumps({"ok": True, "killed": pid}))
`;

function bridgeCommand(delegationId: string, action: "read" | "kill"): string {
  const id = requireDelegationId(delegationId);
  return `DELEGATION_ID=${id} BRIDGE_ACTION=${action} python3 -c 'import base64,os; exec(base64.b64decode("${b64(BRIDGE_PY)}").decode())'`;
}

function readBridge(delegationId: string, hubHost: string | undefined, env: NodeJS.ProcessEnv): JsonRecord | undefined {
  const result = runHub(bridgeCommand(delegationId, "read"), hubHost, env, 20_000);
  const body = parseJsonLines(result.stdout);
  if (!body || body.present !== true) return undefined;
  return body;
}

function readChargedCents(result: CliResult): number {
  if (result.exitCode !== 0 || !result.data) {
    throw new Error(result.errorMessage ?? (result.stderr || "usage --json failed"));
  }
  const cost = asRecord(result.data.cost);
  const candidates = [cost?.chargedCents, cost?.onDemandSpendCents, result.data.chargedCents, result.data.onDemandSpendCents];
  for (const value of candidates) {
    if (typeof value === "number" && Number.isFinite(value)) return value;
  }
  throw new Error("usage --json lacks onDemandSpendCents / chargedCents");
}

interface Session {
  readonly cu: (args: readonly string[], timeoutMs?: number) => CliResult;
  readonly hub: (command: string, timeoutMs?: number) => CliResult;
  readonly vmName: string;
  readonly envName: string;
  readonly callerKeyHelper?: string;
  readonly callerKeyProbeUrl?: string;
  readonly hubHost?: string;
  agentId?: string;
  run1?: string;
  pid0?: number;
  delegationId?: string;
  slotId?: string;
  t0Ms?: number;
  memToken?: string;
  sha1?: string;
  chargedCentsBefore?: number;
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

export function unwrapVmExecResult(res: CliResult): CliResult {
  const innerStdout = typeof res.data?.stdout === "string" ? res.data.stdout : res.stdout;
  const innerStderr = typeof res.data?.stderr === "string" ? res.data.stderr : res.stderr;
  const innerExit = typeof res.data?.exitCode === "number" ? res.data.exitCode : res.exitCode;
  return {
    ...res,
    exitCode: res.exitCode !== 0 ? res.exitCode : innerExit,
    stdout: innerStdout,
    stderr: innerStderr,
  };
}

function vmExec(session: Session, script: string, timeoutMs = 60_000, allowNonZero = false): CliResult {
  const args = ["vm", "exec", "--name", session.vmName];
  if (allowNonZero) args.push("--allow-non-zero");
  args.push("--cmd", script);
  return unwrapVmExecResult(session.cu(args, timeoutMs));
}

function nestedVmExecMissed(result: CliResult): boolean {
  const text = `${result.stdout}\n${result.stderr}\n${result.errorMessage ?? ""}`;
  if (text.includes("POOL_DELEGATION_FORBIDDEN") || text.includes("depth=1")) return false;
  return result.exitCode !== 0;
}

function safeProbeUrl(value: string | undefined): string {
  const trimmed = value?.trim() ?? "";
  if (!trimmed) return "";
  if (!/^https?:\/\/[A-Za-z0-9._:~/-]+$/.test(trimmed)) {
    throw new Error("caller-key probe URL contains unsupported characters");
  }
  return trimmed;
}

function callerKeyProbeScript(probeUrl: string): string {
  const key = `/dev/shm/cursor-slot/${CALLER_KEY_NAME}`;
  const injected = safeProbeUrl(probeUrl);
  return `python3 - <<'PY'
import hashlib, os, socket, subprocess
key = ${JSON.stringify(key)}
probe = ${JSON.stringify(injected)}
if os.path.islink(key) or not os.path.isfile(key):
    print("KEYFILE=ABSENT")
    raise SystemExit(2)
print("MODE=%s" % format(os.stat(key).st_mode & 0o777, "o"))
print("SHA=%s" % hashlib.sha1(open(key, "rb").read()).hexdigest())
if not probe:
    path = os.path.expanduser("~/.config/shell/pi-proxy.env")
    if os.path.isfile(path) and not os.path.islink(path):
        for raw in open(path):
            line = raw.strip()
            if line.startswith("export "):
                line = line[len("export "):]
            if line.startswith("OPENAI_BASE_URL="):
                base = line.split("=", 1)[1].strip().strip("'").strip('"').rstrip("/")
                if base:
                    probe = base + "/models"
if not probe:
    print("PROBE=ABSENT")
    raise SystemExit(3)
proxy = []
sock = socket.socket()
sock.settimeout(0.5)
try:
    sock.connect(("127.0.0.1", 1055))
    proxy = ["-x", "http://127.0.0.1:1055"]
except Exception:
    pass
finally:
    sock.close()
token = open(key).read().strip()
proc = subprocess.run(["curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", *proxy, "-H", "Authorization: Bearer " + token, probe], capture_output=True, text=True)
print("HTTP:%s" % ((proc.stdout or "000").strip() or "000"))
PY`;
}

const PID0_SCRIPT = [
  "set -u",
  "trap 'exit 0' TERM INT",
  "MEM_TOKEN=$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')",
  "EPHEM=/dev/shm/cursor-slot",
  'mkdir -p -m 0700 "$EPHEM"',
  'printf \'%s\\n\' "$$" > "$EPHEM/workload.pid"',
  'chmod 0600 "$EPHEM/workload.pid"',
  "while true; do",
  '  printf \'%s\\n\' "$MEM_TOKEN:$(date +%s)" > "$EPHEM/e2e-mem.pulse"',
  'chmod 0600 "$EPHEM/e2e-mem.pulse"',
  "  sleep 2",
  "done",
].join("\n");

const DISK_SCAN_SKIP_MARKERS = [
  `/.local/share/${["ntn-", "skills"].join("")}/`,
  "/.local/share/cursor-use/skill/",
];
const DISK_SCAN_PY = `
import os, re
roots = ["/home", "/tmp", "/dev/shm", "/etc/environment", "/workspace/ops/common"]
hits = 0
crsr_re = re.compile(r"\\bcrsr_[A-Za-z0-9_-]{16,}\\b")
key_re = re.compile(r"""^\\s*(?:export\\s+)?CURSOR_API_KEY\\s*=\\s*["']?(?!\\$|\\[REDACTED\\]|\"\"|'')[A-Za-z0-9_-]{16,}""", re.MULTILINE)
cupd_re = re.compile(r"\\bcupd_[A-Za-z0-9_-]{16,}\\b")
skip_markers = ${JSON.stringify(DISK_SCAN_SKIP_MARKERS)}

def always_scanned(raw):
    base = raw.rstrip("/").rsplit("/", 1)[-1]
    if base == "env.fleet.sh" or base.endswith(".env"):
        return True
    stripped = raw.rstrip("/")
    if stripped in ("/etc/environment", "/tmp", "/dev/shm"):
        return True
    if raw.startswith("/tmp/") or raw.startswith("/dev/shm/"):
        return True
    probe = raw if raw.endswith("/") else raw + "/"
    return "/.config/" in probe

def skipped(path):
    raw = path.replace("\\\\", "/")
    if always_scanned(raw):
        return False
    if re.search(r"\\.(?:test|spec)\\.[A-Za-z0-9]+$", raw):
        return True
    norm = raw if raw.endswith("/") else raw + "/"
    return any(marker in norm for marker in skip_markers)

for root in roots:
    paths = []
    if os.path.isfile(root) and not os.path.islink(root):
        paths = [root]
    elif os.path.isdir(root) and not os.path.islink(root):
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [name for name in dirnames if not os.path.islink(os.path.join(dirpath, name)) and not skipped(os.path.join(dirpath, name))]
            for name in filenames:
                paths.append(os.path.join(dirpath, name))
    for path in paths:
        if os.path.islink(path) or skipped(path):
            continue
        try:
            if os.path.getsize(path) > 2_000_000:
                continue
            text = open(path, "rb").read().decode("utf-8", "ignore")
        except Exception:
            continue
        if crsr_re.search(text) or key_re.search(text):
            hits += 1
            continue
        if cupd_re.search(text) and os.path.basename(path) != "pool-delegation.env":
            hits += 1
print("HITS=%d" % hits)
`;

export function diskScanSkipMask(paths: readonly string[]): readonly boolean[] {
  const markerAt = DISK_SCAN_PY.indexOf("for root in roots:");
  if (markerAt < 0) throw new Error("disk scan walker is missing");
  const script = `${DISK_SCAN_PY.slice(0, markerAt)}import json, sys\nprint(json.dumps([bool(skipped(p)) for p in json.loads(sys.argv[1])]))\n`;
  const result = spawnSync("python3", ["-c", script, JSON.stringify(paths)], {
    encoding: "utf8",
    timeout: 10_000,
  });
  if (result.status !== 0) {
    throw new Error((result.stderr || result.error?.message || "disk scan skip probe failed").trim());
  }
  const parsed: unknown = JSON.parse(result.stdout);
  if (!Array.isArray(parsed) || parsed.length !== paths.length) {
    throw new Error("disk scan skip probe returned an unexpected payload");
  }
  return parsed.map((item) => {
    if (typeof item !== "boolean") throw new Error("disk scan skip probe returned an unexpected payload");
    return item;
  });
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
      "--delegate-pool", "1",
      "--rollover-after", "90s",
      "--delegate-hard-ttl", "90s",
      "--max-hours", "2",
      "--request-id", requestId,
    ];
    if (session.callerKeyHelper) {
      upArgs.push(
        "--caller-key-label", "ah1704-e2e",
        "--caller-key-ttl", "90s",
        "--caller-key-helper", session.callerKeyHelper,
      );
    }
    const up = session.cu(upArgs, 420_000);
    if (up.exitCode !== 0 || !up.data) throw new Error(up.errorMessage ?? (up.stderr || "vm up failed"));
    session.t0Ms = Date.now();
    const agentId = findString(up.data, "agentId");
    const run1 = findString(up.data, "runId");
    const delegationId = findString(up.data, "delegationId");
    if (agentId) session.agentId = agentId;
    if (run1) session.run1 = run1;
    if (delegationId) session.delegationId = delegationId;
    if (!session.agentId) throw new Error("vm up did not return an agent id");
    assertions.run1 = session.run1 ?? "";
    assertions.delegationMinted = Boolean(session.delegationId);
    session.chargedCentsBefore = readChargedCents(session.cu(["usage", "--agent-id", session.agentId], 60_000));
    assertions.chargedCentsBefore = session.chargedCentsBefore;

    const launched = session.cu(["vm", "exec", "--name", session.vmName, "--detach", "--cmd", PID0_SCRIPT], 60_000);
    if (launched.exitCode !== 0) throw new Error(launched.errorMessage ?? "detach failed");
    const pid = findNumber(launched.data, "remotePid");
    if (!pid || pid <= 1) throw new Error("detach did not return remotePid");
    session.pid0 = pid;
    assertions.pid0 = pid;

    if (session.callerKeyHelper) {
      const probed = vmExec(session, callerKeyProbeScript(session.callerKeyProbeUrl ?? ""), 60_000, true);
      const sha = probed.stdout.match(/^SHA=([0-9a-f]{40})$/m)?.[1] ?? "";
      const mode = probed.stdout.match(/^MODE=([0-9]+)$/m)?.[1] ?? "";
      const http = probed.stdout.match(/^HTTP:(\d+)$/m)?.[1] ?? "";
      assertions.callerKeyMode = mode;
      assertions.sha1Present = sha.length === 40;
      assertions.callerKeyHttp = http;
      if (!sha) throw new Error(`caller key missing at T=0: ${redactText(probed.stdout)}`);
      if (!mode.endsWith("600")) throw new Error(`caller key mode is ${mode}, expected 0600`);
      if (http !== "200") throw new Error(`caller key probe returned HTTP ${http || "none"} at T=0`);
      session.sha1 = sha;
    } else {
      assertions.callerKeyHttp = "skipped";
    }

    const pulse = vmExec(session, "cat /dev/shm/cursor-slot/e2e-mem.pulse", 30_000);
    const pulseMatch = pulse.stdout.trim().match(/^([0-9a-f]{32}):(\d+)$/);
    const memToken = pulseMatch?.[1];
    const memStamp = pulseMatch?.[2];
    if (pulse.exitCode !== 0 || memToken === undefined || memStamp === undefined) {
      throw new Error("e2e-mem.pulse did not emit MEM_TOKEN at T=0");
    }
    session.memToken = memToken;
    assertions.memTokenBytes = memToken.length;

    const acquired = vmExec(session, `cursor-use --local pool acquire --env ${session.envName} --min 1 --priority eco --ttl 600s --json`, 300_000);
    if (acquired.exitCode !== 0) throw new Error(acquired.errorMessage ?? (acquired.stdout || "child pool acquire failed"));
    const slotId = findString(parseJsonLines(acquired.stdout), "slotId");
    if (!slotId) throw new Error("child acquire did not return a slot id");
    session.slotId = slotId;
    assertions.slot1 = slotId;

    let sawRollover = false;
    const deadline = Date.now() + 180_000;
    while (Date.now() < deadline) {
      const traced = session.cu(["trace", session.agentId, "--limit", "1000"], 30_000);
      if (traced.exitCode !== 0) throw new Error(traced.errorMessage ?? "trace failed");
      if (traceEvents(traced.data).some((event) => event.eventType === "rollover_done")) {
        sawRollover = true;
        break;
      }
      await sleep(5_000);
    }
    assertions.rolledOver = sawRollover;
    if (!sawRollover) throw new Error("rollover_done was not recorded within 180s");
    const elapsed = Date.now() - (session.t0Ms ?? started);
    if (elapsed < 95_000) await sleep(95_000 - elapsed + 250);
    assertions.elapsedMs = Date.now() - (session.t0Ms ?? started);
    if (Number(assertions.elapsedMs) <= 95_000) throw new Error("post-rollover checks ran before 95s");

    const listed = session.cu(["vm", "list", "--name", session.vmName], 60_000);
    const run2 = findString(listed.data, "runId") ?? findString(listed.data, "leaseRunId") ?? "";
    assertions.run2 = run2;
    if (!run2 || run2 === session.run1) throw new Error("run id did not change across rollover");

    const alive = vmExec(session, `kill -0 ${pid}`, 30_000, true);
    assertions.pid0Alive = alive.exitCode === 0;
    if (alive.exitCode !== 0) throw new Error("PID_0 died across rollover");
    const pulseAfter = vmExec(session, "cat /dev/shm/cursor-slot/e2e-mem.pulse", 30_000);
    const afterMatch = pulseAfter.stdout.trim().match(/^([0-9a-f]{32}):(\d+)$/);
    if (!afterMatch || afterMatch[1] !== memToken) throw new Error("MEM_TOKEN changed across rollover");
    if (Number(afterMatch[2]) <= Number(memStamp)) throw new Error("memory pulse timestamp did not advance");
    assertions.memTokenHeld = true;

    if (session.callerKeyHelper) {
      const rotated = vmExec(session, callerKeyProbeScript(session.callerKeyProbeUrl ?? ""), 60_000, true);
      const sha2 = rotated.stdout.match(/^SHA=([0-9a-f]{40})$/m)?.[1] ?? "";
      const http = rotated.stdout.match(/^HTTP:(\d+)$/m)?.[1] ?? "";
      assertions.shaRotated = sha2.length === 40 && sha2 !== session.sha1;
      assertions.callerKeyHttpAfter = http;
      if (!assertions.shaRotated) throw new Error("caller key was not rotated");
      if (http !== "200") throw new Error(`rotated caller key probe returned HTTP ${http || "none"}`);
    }

    let renewBody: JsonRecord | undefined;
    const renewDeadline = Date.now() + 20_000;
    while (Date.now() < renewDeadline) {
      const renewed = vmExec(session, `cursor-use --local pool renew --slot-id ${session.slotId} --ttl 180s --json`, 60_000, true);
      renewBody = parseJsonLines(renewed.stdout);
      if (renewed.exitCode === 0 && renewBody?.ok === true) break;
      await sleep(2_000);
    }
    if (!renewBody || renewBody.ok !== true) throw new Error("pool renew failed after rollover");
    const hardExpiresAt = findString(renewBody, "hardExpiresAt") ?? "";
    const hardMs = Date.parse(hardExpiresAt);
    assertions.hardExpiresAt = hardExpiresAt;
    if (!Number.isFinite(hardMs) || hardMs <= (session.t0Ms ?? 0) + 95_000) {
      throw new Error("hardExpiresAt was not extended past the initial 90s cap");
    }
    assertions.hardTtlExtended = true;

    const traced = session.cu(["trace", session.agentId, "--limit", "1000"], 30_000);
    if (traced.exitCode !== 0) throw new Error(traced.errorMessage ?? "trace failed");
    const events = traceEvents(traced.data);
    const order = ["bridge_spawn", "lease_acquire", "rollover_start", "rollover_done", "lease_renew"];
    // Trace is oldest-first by (created_at_ms, event_id). A cold-boot pool acquire
    // records lease_acquire at completion using the request start time, so that row
    // can have a higher event_id than an earlier rollover. Walk the returned list.
    let previousIdx = -1;
    for (const eventType of order) {
      const idx = events.findIndex((event, i) => i > previousIdx && event.eventType === eventType);
      if (idx === -1) {
        throw new Error(`trace order broken at ${eventType}: ${events.map((event) => event.eventType).join(",")}`);
      }
      previousIdx = idx;
    }
    assertions.traceOrder = order.join("<");
    const rawTrace = JSON.stringify(traced.data ?? {});
    assertions.traceScrubbed = !/cupd_[A-Za-z0-9_-]+/.test(rawTrace) && !/crsr_[A-Za-z0-9_-]+/.test(rawTrace);
    if (!assertions.traceScrubbed) throw new Error("trace leaked a credential");
    return { id: "E2E-A", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-A", started, error, assertions);
  }
}

async function caseB(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.delegationId || !session.agentId) throw new Error("E2E-A did not leave a delegation");
    const before = readBridge(session.delegationId, session.hubHost, process.env);
    const oldPid = typeof before?.bridgePid === "number" ? before.bridgePid : 0;
    const oldEndpoint = typeof before?.endpoint === "string" ? before.endpoint : "";
    if (oldPid <= 1 || !oldEndpoint) throw new Error("bridge metadata is missing a pid or endpoint");
    const killed = runHub(bridgeCommand(session.delegationId, "kill"), session.hubHost, process.env, 20_000);
    assertions.bridgeSignalExit = killed.exitCode;
    if (killed.exitCode !== 0) throw new Error(killed.errorMessage ?? (killed.stdout || "bridge kill failed"));
    const t0 = Date.now();
    let healed: JsonRecord | undefined;
    while (Date.now() - t0 <= 75_000) {
      const meta = readBridge(session.delegationId, session.hubHost, process.env);
      const traced = session.cu(["trace", session.agentId, "--event-type", "bridge_heal", "--limit", "50"], 20_000);
      const newPid = typeof meta?.bridgePid === "number" ? meta.bridgePid : 0;
      if (newPid > 1 && newPid !== oldPid && (traced.stdout.includes("bridge_heal") || traceEvents(traced.data).some((event) => event.eventType === "bridge_heal"))) {
        healed = meta;
        break;
      }
      await sleep(3_000);
    }
    assertions.healMs = Date.now() - t0;
    if (!healed) throw new Error("hub timer did not heal the bridge within 75s");
    const endpoint = typeof healed.endpoint === "string" ? healed.endpoint : "";
    assertions.newBridgePidDiffers = healed.bridgePid !== oldPid;
    const envText = vmExec(session, 'cat "${CURSOR_USE_POOL_ENV_FILE:-/dev/shm/cursor-slot/pool-delegation.env}"', 30_000);
    const latestBridge = readBridge(session.delegationId, session.hubHost, process.env);
    const latestEndpoint = typeof latestBridge?.endpoint === "string" ? latestBridge.endpoint : "";
    const envMatches = envText.exitCode === 0 && (
      (endpoint.length > 0 && envText.stdout.includes(endpoint))
      || (latestEndpoint.length > 0 && envText.stdout.includes(latestEndpoint))
    );
    if (!envMatches) {
      throw new Error("pool-delegation.env does not match the healed bridge endpoint");
    }
    assertions.envMatchesHealedPort = true;
    const status = vmExec(session, "cursor-use --local pool status --json", 60_000);
    const statusBody = parseJsonLines(status.stdout);
    if (status.exitCode !== 0 || statusBody?.ok !== true) throw new Error("pool status failed inside Slot-0 after heal");
    const stale = vmExec(session, "CURSOR_USE_POOL_RPC_PORT=59999 CURSOR_USE_POOL_ENDPOINT=tcp://127.0.0.1:59999 cursor-use --local pool status --json", 60_000);
    const staleBody = parseJsonLines(stale.stdout);
    if (stale.exitCode !== 0 || staleBody?.ok !== true) throw new Error("stale inherited endpoint overrode pool-delegation.env");
    assertions.poolStatusAfterHeal = true;
    assertions.staleEnvOverridden = true;
    return { id: "E2E-B", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-B", started, error, assertions);
  }
}

function ownedByThisRun(lease: JsonRecord, session: Session): boolean {
  const owner = typeof lease.ownerId === "string" ? lease.ownerId : "";
  if (session.delegationId && owner === `delegated:${session.delegationId}`) return true;
  return owner.includes(session.vmName);
}

async function caseC(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  const leased: Array<{ slotId: string; ownerId: string }> = [];
  let result: LiveE2eCase;
  try {
    const initial = session.cu(["pool", "status", "--no-sync"], 60_000);
    if (initial.exitCode !== 0) throw new Error(initial.errorMessage ?? "global pool status failed");
    const foreign = recordsOf(initial.data, "activeLeases").filter((lease) => leaseTier(lease) === "eco" && !ownedByThisRun(lease, session));
    if (foreign.length > 0) throw new Error(`refusing to preempt ${foreign.length} foreign eco lease(s)`);

    const ecoOwner = `e2e-c-eco-${session.vmName}`;
    const eco = session.cu([
      "pool", "acquire",
      "--env", session.envName,
      "--min", "1",
      "--priority", "eco",
      "--ttl", "90s",
      "--owner-id", ecoOwner,
      "--request-id", `req-eco-${session.vmName}`,
    ], 300_000);
    if (eco.exitCode !== 0) throw new Error(eco.errorMessage ?? "eco acquire failed");
    const ecoSlot = findString(eco.data, "slotId");
    if (!ecoSlot) throw new Error("eco acquire did not return a slot id");
    leased.push({ slotId: ecoSlot, ownerId: ecoOwner });
    await sleep(55_000);
    const renewed = session.cu(["pool", "renew", "--slot-id", ecoSlot, "--owner-id", ecoOwner, "--ttl", "120s"], 60_000);
    if (renewed.exitCode !== 0) throw new Error(renewed.errorMessage ?? "eco renew failed");
    await sleep(40_000);
    const mid = session.cu(["pool", "status", "--no-sync", "--owner-id", ecoOwner], 60_000);
    session.cu(["pool", "heartbeat"], 30_000);
    const midLease = recordsOf(mid.data, "activeLeases").find((lease) => lease.slotId === ecoSlot);
    assertions.ecoStillActive = Boolean(midLease) && midLease?.preempted === false;
    if (!assertions.ecoStillActive) throw new Error("renewed eco lease was gone or already preempted before 95s");

    const global = session.cu(["pool", "status", "--no-sync"], 60_000);
    if (global.exitCode !== 0 || !global.data) throw new Error(global.errorMessage ?? "global pool status failed");
    const leases = recordsOf(global.data, "activeLeases");
    const stillForeign = leases.filter((lease) => leaseTier(lease) === "eco" && !ownedByThisRun(lease, session));
    if (stillForeign.length > 0) throw new Error(`refusing to preempt ${stillForeign.length} foreign eco lease(s)`);
    const ownedEco = Math.max(1, leases.filter((lease) => leaseTier(lease) === "eco" && ownedByThisRun(lease, session)).length);
    const active = findNumber(global.data, "activeLeaseCount") ?? leases.length;
    const cap = active + 1;
    const highMax = ownedEco + 1;
    assertions.preemptCap = cap;
    assertions.highMaxRequested = highMax;
    const highOwner = `e2e-c-high-${session.vmName}`;
    const high = session.cu([
      "pool", "acquire",
      "--env", session.envName,
      "--min", "1",
      "--max", String(highMax),
      "--priority", "high",
      "--max-active-vms", String(cap),
      "--ttl", "120s",
      "--owner-id", highOwner,
      "--request-id", `req-high-${session.vmName}`,
    ], 300_000);
    if (high.exitCode !== 0) throw new Error(high.errorMessage ?? "high acquire failed");
    const highLeases = recordsOf(high.data, "leases");
    const highSlotIds = new Set<string>();
    for (const item of highLeases) {
      const sid = findString(item, "slotId");
      if (sid) highSlotIds.add(sid);
    }
    const fallbackHighSlot = findString(high.data, "slotId");
    if (fallbackHighSlot) highSlotIds.add(fallbackHighSlot);
    for (const sid of highSlotIds) {
      leased.push({ slotId: sid, ownerId: highOwner });
    }
    const marked = session.cu(["pool", "renew", "--slot-id", ecoSlot, "--owner-id", ecoOwner], 60_000);
    const markedBody = marked.data ?? parseJsonLines(marked.stdout);
    assertions.preempted = markedBody?.preempted === true || findBoolean(markedBody, "preempted") === true;
    assertions.preemptReason = findString(markedBody, "reason") ?? "";
    if (assertions.preempted !== true) throw new Error("eco lease was not preempted by the high acquire");
    result = { id: "E2E-C", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    result = failCase("E2E-C", started, error, assertions);
  } finally {
    for (const item of leased.splice(0).reverse()) {
      session.cu(["pool", "release", "--slot-id", item.slotId, "--owner-id", item.ownerId], 60_000);
    }
  }
  const ecoLeft = session.cu(["pool", "status", "--no-sync", "--owner-id", `e2e-c-eco-${session.vmName}`], 30_000);
  const highLeft = session.cu(["pool", "status", "--no-sync", "--owner-id", `e2e-c-high-${session.vmName}`], 30_000);
  const ecoCount = findNumber(ecoLeft.data, "activeLeaseCount") ?? -1;
  const highCount = findNumber(highLeft.data, "activeLeaseCount") ?? -1;
  const assertionsOut: Record<string, boolean | number | string> = { ...result.assertions, cleanupLeases: `${ecoCount},${highCount}` };
  if (ecoCount !== 0 || highCount !== 0) {
    return {
      ...result,
      ok: false,
      assertions: assertionsOut,
      error: result.error ?? `pool release left active leases eco=${ecoCount} high=${highCount}`,
    };
  }
  return { ...result, assertions: assertionsOut };
}

async function caseE(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.agentId) throw new Error("master VM is not up");
    const scanScript = `python3 -c 'import base64; exec(base64.b64decode("${b64(DISK_SCAN_PY)}").decode())'; if [ -n "\${CURSOR_API_KEY:-}" ]; then echo KEY=PRESENT; else echo KEY=ABSENT; fi`;
    let scanned = vmExec(session, scanScript, 60_000, true);
    for (let retry = 0; retry < 2 && (scanned.exitCode !== 0 || !/HITS=\d+/.test(scanned.stdout) || !scanned.stdout.includes("KEY=")); retry++) {
      await sleep(4_000);
      scanned = vmExec(session, scanScript, 60_000, true);
    }
    const hits = Number(scanned.stdout.match(/HITS=(\d+)/)?.[1] ?? "-1");
    assertions.diskSecretHits = Number.isInteger(hits) ? hits : -1;
    assertions.keyAbsent = scanned.stdout.includes("KEY=ABSENT") && !scanned.stdout.includes("KEY=PRESENT");
    if (scanned.exitCode !== 0 || !scanned.stdout.includes("KEY=")) {
      const detail = redactText(`${scanned.errorMessage ?? ""} ${scanned.stderr} ${scanned.stdout}`.trim());
      throw new Error(`vm exec disk/env scan failed: exit ${scanned.exitCode}${detail ? `: ${detail}` : ""}`);
    }
    if (!assertions.keyAbsent) throw new Error("CURSOR_API_KEY is set inside Slot-0");
    if (hits !== 0) throw new Error(`disk secret scan found ${hits} hit(s)`);
    const nestedScript = `cursor-use --local vm up --env ${session.envName} --name nested-forbid --delegate-pool 1`;
    let nested = vmExec(session, nestedScript, 60_000, true);
    for (let retry = 0; retry < 2 && nestedVmExecMissed(nested); retry++) {
      await sleep(4_000);
      nested = vmExec(session, nestedScript, 60_000, true);
    }
    const text = `${nested.stdout}\n${nested.stderr}`;
    assertions.forbidden = text.includes("POOL_DELEGATION_FORBIDDEN");
    assertions.depth1 = text.includes("depth=1");
    if (!assertions.forbidden || !assertions.depth1) throw new Error(redactText(text) || "nested delegate-pool was not forbidden");
    return { id: "E2E-E", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-E", started, error, assertions);
  }
}

export async function probeCallerKeyAfterReap(
  runProbe: (timeoutMs: number) => Pick<CliResult, "exitCode" | "stdout" | "stderr">,
  pause: (ms: number) => Promise<void> = sleep,
): Promise<{ readonly http: number; readonly attempts: number; readonly lastStdout: string }> {
  const budgets = [240_000, 180_000, 180_000] as const;
  let lastStdout = "";
  for (let index = 0; index < budgets.length; index++) {
    if (index > 0) await pause(4_000);
    const probed = runProbe(budgets[index]!);
    lastStdout = probed.stdout;
    const match = probed.stdout.match(/^HTTP:(\d+)$/m);
    if (match?.[1]) {
      const code = Number(match[1]);
      if (code > 0) return { http: code, attempts: index + 1, lastStdout };
    }
  }
  return { http: 0, attempts: budgets.length, lastStdout };
}

async function caseD(session: Session): Promise<LiveE2eCase> {
  const started = Date.now();
  const assertions: Record<string, boolean | number | string> = {};
  try {
    if (!session.agentId || !session.pid0 || !session.delegationId) throw new Error("PID_0 was not started");
    const signaled = vmExec(session, `kill -TERM ${session.pid0}`, 30_000, true);
    assertions.pidSignalExit = signaled.exitCode;
    let sawCascade = false;
    let leasedCount = -1;
    let pinned: boolean | undefined;
    let bridgeGone = false;
    let bridgeDead = false;
    const deadline = Date.now() + 75_000;
    while (Date.now() < deadline) {
      const traced = session.cu(["trace", session.agentId, "--event-type", "cascade_reap", "--limit", "20"], 20_000);
      sawCascade = traced.stdout.includes("cascade_reap") || traceEvents(traced.data).some((event) => event.eventType === "cascade_reap");
      const listed = session.cu(["vm", "list", "--name", session.vmName], 30_000);
      pinned = findBoolean(listed.data, "pinned");
      const bridge = readBridge(session.delegationId, session.hubHost, process.env);
      bridgeGone = !bridge;
      const bridgePid = typeof bridge?.bridgePid === "number" ? bridge.bridgePid : 0;
      if (bridgePid > 1) {
        const alive = session.hub(`kill -0 ${bridgePid}`, 10_000);
        bridgeDead = alive.exitCode !== 0;
      } else {
        bridgeDead = bridgeGone;
      }
      const status = session.cu(["pool", "status", "--no-sync", "--owner-id", `delegated:${session.delegationId}`], 30_000);
      leasedCount = findNumber(status.data, "activeLeaseCount") ?? -1;
      if (sawCascade && pinned === false && bridgeGone && bridgeDead && leasedCount === 0) break;
      await sleep(5_000);
    }
    assertions.cascadeReap = sawCascade;
    assertions.pinned = pinned === true;
    assertions.bridgeGone = bridgeGone;
    assertions.bridgeDead = bridgeDead;
    assertions.leasedCount = leasedCount;
    if (!sawCascade) throw new Error("cascade_reap was not recorded within 75s");
    if (pinned !== false) throw new Error("master pin is still active");
    if (!bridgeGone || !bridgeDead) throw new Error("reverse bridge metadata or pid survived cascade reap");
    if (leasedCount !== 0) throw new Error(`delegated activeLeaseCount is ${leasedCount}`);
    if (session.callerKeyHelper) {
      const script = callerKeyProbeScript(session.callerKeyProbeUrl ?? "");
      const probed = await probeCallerKeyAfterReap((timeoutMs) => vmExec(session, script, timeoutMs, true));
      assertions.callerKeyHttpAfterReap = probed.http;
      assertions.callerKeyProbeAttempts = probed.attempts;
      if (probed.http !== 401 && probed.http !== 403) {
        throw new Error(`revoked caller key returned HTTP ${probed.http || "none"}`);
      }
    }
    return { id: "E2E-D", ok: true, durationMs: Date.now() - started, assertions };
  } catch (error) {
    return failCase("E2E-D", started, error, assertions);
  }
}

function applyUsageDelta(caseE: LiveE2eCase, session: Session): LiveE2eCase {
  if (session.chargedCentsBefore === undefined || !session.agentId) return caseE;
  const assertions: Record<string, boolean | number | string> = { ...caseE.assertions };
  try {
    const after = readChargedCents(session.cu(["usage", "--agent-id", session.agentId], 60_000));
    const delta = after - session.chargedCentsBefore;
    assertions.chargedCentsAfter = after;
    assertions.deltaChargedCents = delta;
    if (delta !== 0) {
      return {
        ...caseE,
        ok: false,
        assertions,
        error: caseE.error ?? `deltaChargedCents is ${delta}`,
      };
    }
    return { ...caseE, assertions };
  } catch (error) {
    return {
      ...caseE,
      ok: false,
      assertions,
      error: redactText(error instanceof Error ? error.message : String(error)),
    };
  }
}

function cleanupSession(session: Session): void {
  if (session.pid0) {
    try {
      session.cu(["vm", "exec", "--name", session.vmName, "--allow-non-zero", "--cmd", `kill -TERM ${session.pid0} || true`], 30_000);
    } catch {
      // best-effort
    }
  }
  try { session.cu(["vm", "unpin", "--name", session.vmName], 60_000); } catch { /* best-effort */ }
  try { session.cu(["vm", "down", "--name", session.vmName, "--allow-dirty", "--archive"], 180_000); } catch { /* best-effort */ }
}

export async function runLiveE2e(input: {
  readonly evidenceDir: string;
  readonly hubHost?: string | undefined;
  readonly envName: string;
  readonly callerKeyHelper?: string | undefined;
  readonly callerKeyProbeUrl?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): Promise<LiveE2eReport> {
  const evidenceDir = resolve(input.evidenceDir);
  mkdirSync(evidenceDir, { recursive: true });
  const env = input.env ?? process.env;
  const hubHost = resolveConfiguredHubHost(input.hubHost, env);
  assertHubReconcileTimer(hubHost, env);
  const vmName = `cu1704${Date.now().toString(36)}`;
  const prefix = hubHost ? ["--host", hubHost] : [];
  const probeUrl = input.callerKeyProbeUrl ?? env.CURSOR_USE_CALLER_KEY_PROBE_URL;
  const session: Session = {
    vmName,
    envName: input.envName,
    cu: (args, timeoutMs = 60_000) => runCursor([...prefix, ...args], env, timeoutMs),
    hub: (command, timeoutMs = 20_000) => runHub(command, hubHost, env, timeoutMs),
    ...(input.callerKeyHelper ? { callerKeyHelper: input.callerKeyHelper } : {}),
    ...(probeUrl ? { callerKeyProbeUrl: probeUrl } : {}),
    ...(hubHost ? { hubHost } : {}),
  };
  const started = Date.now();
  const produced: LiveE2eCase[] = [];
  try {
    const a = await caseA(session);
    produced.push(a);
    produced.push(a.ok ? await caseB(session) : failCase("E2E-B", Date.now(), "skipped: E2E-A did not leave a live master"));
    const e = a.ok ? await caseE(session) : failCase("E2E-E", Date.now(), "skipped: E2E-A did not leave a live master");
    const d = a.ok ? await caseD(session) : failCase("E2E-D", Date.now(), "skipped: E2E-A did not leave a live master");
    produced.push(d);
    produced.push(await caseC(session));
    produced.push(applyUsageDelta(e, session));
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
  return JSON.parse(readFileSync(join(evidenceDir, "live-e2e-report.json"), "utf8")) as LiveE2eReport;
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
