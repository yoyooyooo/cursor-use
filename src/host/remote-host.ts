import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import {
  closeSync,
  existsSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { inferCallerPoolContext } from "../platform/caller-context.ts";
import { parseSshHostUrl, tryLoadUserConfigSync, type ParsedSshHost } from "../platform/config.ts";
import { parseDurationSeconds } from "../kernel/duration.ts";
import { assertInput, Fault } from "../kernel/errors.ts";

export interface ForwardDecision {
  readonly shouldForward: boolean;
  readonly host?: ParsedSshHost;
  readonly strippedArgs: ReadonlyArray<string>;
}

export interface RemoteCommandResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

export interface RelayExecutionOptions {
  readonly sshBin?: string;
  readonly remoteBin?: string;
  readonly env?: NodeJS.ProcessEnv;
  readonly cwd?: string;
  readonly stdinBytes?: Uint8Array;
  readonly stdoutStream?: (chunk: string) => void;
  readonly stderrStream?: (chunk: string) => void;
  readonly writeStdout?: (text: string) => void;
  readonly writeStderr?: (text: string) => void;
}

export function shellQuote(value: string): string {
  return `'${value.replace(/'/g, `'\\''`)}'`;
}

function getSubcommandPath(args: ReadonlyArray<string>): ReadonlyArray<string> {
  const path: string[] = [];
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    if (arg === "--") break;
    if (arg.startsWith("-")) {
      if (arg === "--host" && i + 1 < args.length && !args[i + 1]!.startsWith("-")) {
        i++;
      }
      continue;
    }
    path.push(arg);
    if (path.length >= 3) break;
  }
  return path;
}

function isLocalOnlyCommand(args: ReadonlyArray<string>, subPath: ReadonlyArray<string>): boolean {
  const dashDashIdx = args.indexOf("--");
  const flagSlice = dashDashIdx >= 0 ? args.slice(0, dashDashIdx) : args;
  if (
    flagSlice.includes("--help")
    || flagSlice.includes("-h")
    || flagSlice.includes("--version")
    || flagSlice.includes("-v")
    || flagSlice.includes("--completions")
    || flagSlice.some((tok) => tok.startsWith("--completions="))
  ) {
    return true;
  }
  const first = subPath[0];
  if (!first || first === "skill") return true;
  if (flagSlice.includes("--dry-run") || flagSlice.includes("--dry-run=true")) {
    const key2 = subPath.slice(0, 2).join(" ");
    const key3 = subPath.slice(0, 3).join(" ");
    if (
      first === "run"
      || key2 === "agents launch"
      || key2 === "envs create"
      || key2 === "envs update"
      || key2 === "job submit"
      || key2 === "job resume"
      || key2 === "vm up"
      || key2 === "vm reconcile"
      || key2 === "pool reconcile"
      || key2 === "pool acquire"
      || key3 === "vm cluster up"
    ) {
      return true;
    }
  }
  return false;
}

function extractFlagValue(
  args: ReadonlyArray<string>,
  flagNames: ReadonlyArray<string>,
): { readonly value?: string | undefined; readonly index?: number | undefined; readonly inline?: boolean | undefined; readonly flagName?: string | undefined } {
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    if (arg === "--") break;
    for (const flagName of flagNames) {
      if (arg === flagName && i + 1 < args.length) {
        return { value: args[i + 1], index: i, inline: false, flagName };
      }
      if (arg.startsWith(`${flagName}=`)) {
        return { value: arg.slice(flagName.length + 1), index: i, inline: true, flagName };
      }
    }
  }
  return {};
}

function replaceFlagValue(
  args: string[],
  flagNames: ReadonlyArray<string>,
  newValue: string,
): { readonly oldValue?: string | undefined; readonly flagName?: string | undefined } {
  const found = extractFlagValue(args, flagNames);
  if (found.index === undefined || found.value === undefined) return {};
  if (found.inline) {
    args[found.index] = `${found.flagName}=${newValue}`;
  } else {
    args[found.index + 1] = newValue;
  }
  return { oldValue: found.value, flagName: found.flagName };
}

function stripGlobalHostAndLocalFlags(
  args: ReadonlyArray<string>,
  isVmPin: boolean,
): {
  readonly localFlag: boolean;
  readonly hostFlag?: string | undefined;
  readonly remaining: string[];
} {
  let localFlag = false;
  let hostFlag: string | undefined;
  const remaining: string[] = [];

  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    if (arg === "--") {
      remaining.push(...args.slice(i));
      break;
    }
    if (arg === "--local") {
      localFlag = true;
      continue;
    }
    if (arg === "--host" && i + 1 < args.length) {
      const val = args[i + 1]!;
      // On `vm pin`, `--host <tailscale-ip>` targets a VM peer unless it is an ssh:// URL.
      if (isVmPin && !val.startsWith("ssh://")) {
        remaining.push(arg, val);
      } else {
        hostFlag = val;
      }
      i++;
      continue;
    }
    if (arg.startsWith("--host=")) {
      const val = arg.slice("--host=".length);
      if (isVmPin && !val.startsWith("ssh://")) {
        remaining.push(arg);
      } else {
        hostFlag = val;
      }
      continue;
    }
    remaining.push(arg);
  }

  return { localFlag, hostFlag, remaining };
}

/**
 * Determine whether the invocation should forward to a remote `--host ssh://...`.
 * Precedence:
 *   1. --local -> force local
 *   2. --host <ssh://[user@]host[:port]>
 *   3. CURSOR_USE_HOST env var
 *   4. config.json "host"
 *   5. local execution
 */
export function resolveForwardDecision(
  rawArgs: ReadonlyArray<string>,
  options: { readonly env?: NodeJS.ProcessEnv; readonly configHost?: string } = {},
): ForwardDecision {
  const env = options.env ?? process.env;
  const subPath = getSubcommandPath(rawArgs);
  const isVmPin = subPath[0] === "vm" && subPath[1] === "pin";

  const { localFlag, hostFlag, remaining } = stripGlobalHostAndLocalFlags(rawArgs, isVmPin);
  if (localFlag) {
    return { shouldForward: false, strippedArgs: remaining };
  }

  if (isLocalOnlyCommand(remaining, subPath)) {
    return { shouldForward: false, strippedArgs: remaining };
  }

  const candidateHost =
    hostFlag
    ?? (env.CURSOR_USE_HOST?.trim() || undefined)
    ?? (options.configHost !== undefined ? options.configHost : tryLoadUserConfigSync()?.host);

  if (!candidateHost) {
    return { shouldForward: false, strippedArgs: remaining };
  }

  const parsed = parseSshHostUrl(
    candidateHost,
    hostFlag !== undefined
      ? "--host"
      : env.CURSOR_USE_HOST?.trim()
        ? "CURSOR_USE_HOST"
        : "config.json host",
  );
  return {
    shouldForward: true,
    host: parsed,
    strippedArgs: remaining,
  };
}

const DEFAULT_REMOTE_SSH_COMMAND_TIMEOUT_MS = 960_000;
const RELAY_SETUP_CLEANUP_TIMEOUT_MS = 30_000;
const RELAY_TRANSFER_TIMEOUT_MS = 1_800_000;
const FORWARDED_TIMEOUT_OVERHEAD_MS = 60_000;
const BENIGN_SSH_MUX_FALLBACK_LINE =
  /^(?:mux_client_request_session:\s+session request failed:.*|ControlSocket\s+\S+\s+already exists,\s+disabling multiplexing\r?)$/;
const BENIGN_SSH_MUX_CHANNEL_REFUSED_LINE =
  /^channel \d+: open failed: administratively prohibited: open failed\r?$/;

export function stripBenignSshMuxFallbackWarnings(stderr: string): string {
  if (!stderr.includes("mux_client_request_session:") && !stderr.includes("disabling multiplexing")) {
    return stderr;
  }
  const hasTrailingNewline = stderr.endsWith("\n");
  const lines = stderr.split("\n");
  if (hasTrailingNewline && lines[lines.length - 1] === "") {
    lines.pop();
  }
  const kept = lines.filter((line, idx) => {
    if (BENIGN_SSH_MUX_FALLBACK_LINE.test(line)) return false;
    if (BENIGN_SSH_MUX_CHANNEL_REFUSED_LINE.test(line)) {
      const nextLine = lines[idx + 1];
      if (nextLine !== undefined && BENIGN_SSH_MUX_FALLBACK_LINE.test(nextLine)) {
        return false;
      }
    }
    return true;
  });
  if (kept.length === 0) return "";
  return hasTrailingNewline ? `${kept.join("\n")}\n` : kept.join("\n");
}

export function resolveForwardedCommandTimeoutMs(args: ReadonlyArray<string>): number {
  const timeoutFlags = new Set(["--timeout", "--wait-timeout", "--wait-artifacts-timeout", "--ttl"]);
  let maxRequestedSeconds = 0;
  for (let i = 0; i < args.length; i += 1) {
    const tok = args[i]!;
    if (tok === "--") break;
    let rawVal: string | undefined;
    const eqIdx = tok.indexOf("=");
    if (eqIdx > 0 && timeoutFlags.has(tok.slice(0, eqIdx))) {
      rawVal = tok.slice(eqIdx + 1);
    } else if (timeoutFlags.has(tok) && i + 1 < args.length) {
      rawVal = args[i + 1];
      i += 1;
    }
    if (rawVal !== undefined) {
      try {
        const parsedSec = parseDurationSeconds(rawVal, { allowZero: true, maxSeconds: 86_400 * 30 });
        if (parsedSec > maxRequestedSeconds && tok !== "--ttl" && !tok.startsWith("--ttl=")) {
          maxRequestedSeconds = parsedSec;
        }
      } catch {
        // Let remote CLI surface validation errors cleanly.
      }
    }
  }
  return Math.max(
    DEFAULT_REMOTE_SSH_COMMAND_TIMEOUT_MS,
    maxRequestedSeconds * 1000 + FORWARDED_TIMEOUT_OVERHEAD_MS,
  );
}

export function buildSshBaseArgs(host: ParsedSshHost): string[] {
  const sshArgs = [
    "-T",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=10",
    "-o", "ServerAliveInterval=15",
    "-o", "ServerAliveCountMax=3",
  ];
  if (host.port !== undefined) {
    sshArgs.push("-p", String(host.port));
  }
  sshArgs.push(host.target);
  return sshArgs;
}

function runSshCommand(
  sshBin: string,
  host: ParsedSshHost,
  remoteShellCmd: string,
  options: {
    readonly input?: Uint8Array | Buffer | undefined;
    readonly env?: NodeJS.ProcessEnv | undefined;
    readonly cwd?: string | undefined;
    readonly timeoutMs?: number | undefined;
  } = {},
): RemoteCommandResult {
  const proc = spawnSync(sshBin, [...buildSshBaseArgs(host), remoteShellCmd], {
    input: options.input,
    env: options.env ?? process.env,
    cwd: options.cwd ?? process.cwd(),
    maxBuffer: 256 * 1024 * 1024,
    timeout: options.timeoutMs ?? DEFAULT_REMOTE_SSH_COMMAND_TIMEOUT_MS,
  });
  if (proc.error) {
    throw new Fault({
      code: "REMOTE_HOST_ERROR",
      message: `Failed to execute SSH transport "${sshBin}" to ${host.target}: ${proc.error.message}`,
    });
  }
  return {
    exitCode: proc.status ?? 1,
    stdout: proc.stdout ? proc.stdout.toString("utf8") : "",
    stderr: proc.stderr ? stripBenignSshMuxFallbackWarnings(proc.stderr.toString("utf8")) : "",
  };
}

function allocateRemoteRelayDir(sshBin: string, host: ParsedSshHost, env?: NodeJS.ProcessEnv): string {
  const id = randomUUID();
  const cmd = `set -eu; base="/var/tmp/cursor-use-relay"; if ! mkdir -p "$base" 2>/dev/null || [ ! -w "$base" ]; then base="/tmp/cursor-use-relay"; mkdir -p "$base"; fi; d="$base/${id}"; mkdir -p -m 700 "$d"; printf '%s\\n' "$d"`;
  const res = runSshCommand(sshBin, host, cmd, { env, timeoutMs: RELAY_SETUP_CLEANUP_TIMEOUT_MS });
  if (res.exitCode !== 0) {
    throw new Fault({
      code: "REMOTE_RELAY_ERROR",
      message: `Unable to allocate remote relay directory on ${host.target}.`,
      details: { stderr: res.stderr.trim() },
    });
  }
  const remoteDir = res.stdout.trim().split("\n").pop()?.trim() ?? "";
  assertInput(
    remoteDir.startsWith("/var/tmp/cursor-use-relay/") || remoteDir.startsWith("/tmp/cursor-use-relay/"),
    `Unexpected remote relay directory returned by ${host.target}: "${remoteDir}".`,
  );
  return remoteDir;
}

function cleanupRemoteRelayDir(sshBin: string, host: ParsedSshHost, remoteDir: string, env?: NodeJS.ProcessEnv): void {
  if (!remoteDir.startsWith("/var/tmp/cursor-use-relay/") && !remoteDir.startsWith("/tmp/cursor-use-relay/")) {
    return;
  }
  try {
    runSshCommand(sshBin, host, `rm -rf ${shellQuote(remoteDir)}`, { env, timeoutMs: RELAY_SETUP_CLEANUP_TIMEOUT_MS });
  } catch {
    // Best-effort cleanup in finally block.
  }
}

function stageLocalDirToRemote(
  sshBin: string,
  host: ParsedSshHost,
  localDir: string,
  remoteDir: string,
  env?: NodeJS.ProcessEnv,
  timeoutMs = RELAY_TRANSFER_TIMEOUT_MS,
): void {
  const resolvedLocal = isAbsolute(localDir) ? localDir : resolve(process.cwd(), localDir);
  let info: ReturnType<typeof lstatSync>;
  try {
    info = lstatSync(resolvedLocal);
  } catch {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Local --push directory does not exist: ${localDir}`,
    });
  }
  if (info.isSymbolicLink() || !info.isDirectory()) {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Local --push directory must be a non-symlinked directory: ${localDir}`,
    });
  }
  const tmpTar = join(tmpdir(), `cursor-use-stage-${randomUUID()}.tar`);
  try {
    const tarPack = spawnSync("tar", ["-cf", tmpTar, "-C", resolvedLocal, "."], {
      stdio: ["ignore", "ignore", "pipe"],
    });
    if (tarPack.error || tarPack.status !== 0) {
      throw new Fault({
        code: "REMOTE_RELAY_ERROR",
        message: `Failed to archive local directory "${localDir}" for remote relay.`,
        details: {
          stderr: tarPack.stderr?.toString("utf8").trim(),
          ...(tarPack.error ? { error: tarPack.error.message } : {}),
        },
      });
    }
    const unpackCmd = `mkdir -p ${shellQuote(remoteDir)} && tar -xf - -C ${shellQuote(remoteDir)}`;
    const inFd = openSync(tmpTar, "r");
    let res: ReturnType<typeof spawnSync>;
    try {
      res = spawnSync(sshBin, [...buildSshBaseArgs(host), unpackCmd], {
        stdio: [inFd, "pipe", "pipe"],
        env: env ?? process.env,
        timeout: timeoutMs,
      });
    } finally {
      closeSync(inFd);
    }
    if (res.error || res.status !== 0) {
      throw new Fault({
        code: "REMOTE_RELAY_ERROR",
        message: `Failed to unpack staged directory into ${host.target}:${remoteDir}.`,
        details: {
          stderr: res.stderr?.toString("utf8").trim(),
          ...(res.error ? { error: res.error.message } : {}),
        },
      });
    }
  } finally {
    rmSync(tmpTar, { force: true });
  }
}

function pullRemoteRelayPathToLocal(
  sshBin: string,
  host: ParsedSshHost,
  remotePath: string,
  localPath: string,
  isFile: boolean,
  env?: NodeJS.ProcessEnv,
  timeoutMs = RELAY_TRANSFER_TIMEOUT_MS,
): void {
  const resolvedLocal = isAbsolute(localPath) ? localPath : resolve(process.cwd(), localPath);
  if (isFile) {
    mkdirSync(dirname(resolvedLocal), { recursive: true });
    const tmpFile = join(dirname(resolvedLocal), `.cursor-use-pull-${randomUUID()}.part`);
    try {
      const outFd = openSync(tmpFile, "w");
      let res: ReturnType<typeof spawnSync>;
      try {
        res = spawnSync(sshBin, [...buildSshBaseArgs(host), `cat ${shellQuote(remotePath)}`], {
          stdio: ["ignore", outFd, "pipe"],
          env: env ?? process.env,
          timeout: timeoutMs,
        });
      } finally {
        closeSync(outFd);
      }
      if (res.error || res.status !== 0) {
        throw new Fault({
          code: "REMOTE_RELAY_ERROR",
          message: `Failed to materialize remote file ${remotePath} into ${localPath}.`,
          details: {
            stderr: res.stderr?.toString("utf8").trim(),
            ...(res.error ? { error: res.error.message } : {}),
          },
        });
      }
      renameSync(tmpFile, resolvedLocal);
    } catch (err) {
      rmSync(tmpFile, { force: true });
      throw err;
    }
    return;
  }

  const tmpTar = join(tmpdir(), `cursor-use-pull-${randomUUID()}.tar`);
  try {
    const outFd = openSync(tmpTar, "w");
    let tarFetch: ReturnType<typeof spawnSync>;
    try {
      tarFetch = spawnSync(
        sshBin,
        [...buildSshBaseArgs(host), `if [ -d ${shellQuote(remotePath)} ]; then tar -cf - -C ${shellQuote(remotePath)} .; fi`],
        {
          stdio: ["ignore", outFd, "pipe"],
          env: env ?? process.env,
          timeout: timeoutMs,
        },
      );
    } finally {
      closeSync(outFd);
    }
    if (tarFetch.error || tarFetch.status !== 0) {
      throw new Fault({
        code: "REMOTE_RELAY_ERROR",
        message: `Failed to pull staged output directory ${remotePath} from ${host.target}.`,
        details: {
          stderr: tarFetch.stderr?.toString("utf8").trim(),
          ...(tarFetch.error ? { error: tarFetch.error.message } : {}),
        },
      });
    }
    if (statSync(tmpTar).size > 0) {
      mkdirSync(resolvedLocal, { recursive: true });
      const inFd = openSync(tmpTar, "r");
      let tarExtract: ReturnType<typeof spawnSync>;
      try {
        tarExtract = spawnSync("tar", ["-xf", "-", "-C", resolvedLocal], {
          stdio: [inFd, "ignore", "pipe"],
        });
      } finally {
        closeSync(inFd);
      }
      if (tarExtract.error || tarExtract.status !== 0) {
        throw new Fault({
          code: "REMOTE_RELAY_ERROR",
          message: `Failed to extract materialized artifacts into "${localPath}".`,
          details: {
            stderr: tarExtract.stderr?.toString("utf8").trim(),
            ...(tarExtract.error ? { error: tarExtract.error.message } : {}),
          },
        });
      }
    }
  } finally {
    rmSync(tmpTar, { force: true });
  }
}

function findVmSyncPositionalIndices(args: ReadonlyArray<string>): [number, number] | undefined {
  const valueFlags = new Set([
    "--name", "--id", "--agent-id", "--request-id", "--lease-id", "--ssh-user", "--tailscale-tag",
    "--host", "--timeout", "--connect-timeout", "--retries",
  ]);
  const pos: number[] = [];
  for (let i = 2; i < args.length; i += 1) {
    const tok = args[i]!;
    if (tok === "--") {
      for (let j = i + 1; j < args.length; j += 1) pos.push(j);
      break;
    }
    if (tok.startsWith("--")) {
      if (!tok.includes("=") && valueFlags.has(tok) && i + 1 < args.length) {
        i += 1;
      }
      continue;
    }
    if (tok.startsWith("-") && tok.length > 1) continue;
    pos.push(i);
  }
  return pos.length >= 2 ? [pos[0]!, pos[1]!] : undefined;
}

function stageLocalPathToRemote(
  sshBin: string,
  host: ParsedSshHost,
  localSrc: string,
  remoteStageBase: string,
  env?: NodeJS.ProcessEnv,
  timeoutMs = RELAY_TRANSFER_TIMEOUT_MS,
): string {
  const hasTrailingSlash = localSrc.endsWith("/") && localSrc.length > 1;
  const resolvedLocal = isAbsolute(localSrc) ? localSrc : resolve(process.cwd(), localSrc);
  if (!existsSync(resolvedLocal)) {
    throw new Fault({ code: "INVALID_INPUT", message: `Local vm push source does not exist: ${localSrc}` });
  }
  const st = lstatSync(resolvedLocal);
  if (st.isDirectory()) {
    stageLocalDirToRemote(sshBin, host, resolvedLocal, remoteStageBase, env, timeoutMs);
    return hasTrailingSlash ? `${remoteStageBase}/` : remoteStageBase;
  }
  if (!st.isFile()) {
    throw new Fault({ code: "INVALID_INPUT", message: `Local vm push source must be a regular file or directory: ${localSrc}` });
  }
  const baseName = resolvedLocal.split("/").pop() || "payload.bin";
  const remoteFile = join(remoteStageBase, baseName);
  const inFd = openSync(resolvedLocal, "r");
  let res: ReturnType<typeof spawnSync>;
  try {
    res = spawnSync(
      sshBin,
      [...buildSshBaseArgs(host), `mkdir -p ${shellQuote(remoteStageBase)} && cat > ${shellQuote(remoteFile)}`],
      {
        stdio: [inFd, "pipe", "pipe"],
        env: env ?? process.env,
        timeout: timeoutMs,
      },
    );
  } finally {
    closeSync(inFd);
  }
  if (res.error || res.status !== 0) {
    throw new Fault({
      code: "REMOTE_RELAY_ERROR",
      message: `Failed to stage local file into ${host.target}:${remoteFile}.`,
      details: {
        stderr: res.stderr?.toString("utf8").trim(),
        ...(res.error ? { error: res.error.message } : {}),
      },
    });
  }
  return remoteFile;
}

function pullAutoRemoteRelayToLocal(
  sshBin: string,
  host: ParsedSshHost,
  remotePath: string,
  localPath: string,
  env?: NodeJS.ProcessEnv,
  timeoutMs = RELAY_TRANSFER_TIMEOUT_MS,
): void {
  const kindRes = runSshCommand(
    sshBin,
    host,
    `if [ -d ${shellQuote(remotePath)} ]; then echo dir; elif [ -f ${shellQuote(remotePath)} ]; then echo file; else echo missing; fi`,
    { env },
  );
  const kind = kindRes.stdout.trim();
  if (kind === "file") {
    pullRemoteRelayPathToLocal(sshBin, host, remotePath, localPath, true, env, timeoutMs);
  } else if (kind === "dir") {
    pullRemoteRelayPathToLocal(sshBin, host, remotePath, localPath, false, env, timeoutMs);
  }
}

interface OutputRelayMapping {
  readonly autoDetectKind?: boolean;
  readonly remotePath: string;
  readonly localPath: string;
  readonly isFile: boolean;
}

function readLocalRegularFile(path: string, maxBytes: number, flagLabel: string): Buffer {
  const resolved = isAbsolute(path) ? path : resolve(process.cwd(), path);
  let info: ReturnType<typeof lstatSync>;
  try {
    info = lstatSync(resolved);
  } catch {
    throw new Fault({ code: "INVALID_INPUT", message: `Unable to inspect local file for ${flagLabel}: ${path}` });
  }
  if (!info.isFile() || info.size > maxBytes) {
    throw new Fault({
      code: "INVALID_INPUT",
      message: `Local input for ${flagLabel} must be a regular file of at most ${maxBytes} bytes.`,
    });
  }
  return readFileSync(resolved);
}

function rewriteOutputPathsInJson(text: string, mappings: ReadonlyArray<OutputRelayMapping>): string {
  let out = text;
  for (const m of mappings) {
    const resolvedLocal = isAbsolute(m.localPath) ? m.localPath : resolve(process.cwd(), m.localPath);
    out = out.split(m.remotePath).join(resolvedLocal);
  }
  return out;
}

/**
 * Execute a CLI invocation remotely over `--host ssh://[user@]host[:port]` with:
 * - local input streaming (`--prompt-file`, `--config-file`, `--stdin-file`, `job submit --push`)
 * - remote staging and local materialization for output flags (`--out`, `--dest`, `--pull-artifacts`, `--artifacts-dir`, `--output`, `--save-bundle`, `--save-patch`)
 * - guaranteed `/var/tmp/cursor-use-relay/<uuid>` cleanup in `finally`.
 */
export function forwardToRemoteHost(
  host: ParsedSshHost,
  args: ReadonlyArray<string>,
  options: RelayExecutionOptions = {},
): RemoteCommandResult {
  const env = options.env ?? process.env;
  const sshBin = options.sshBin ?? env.CURSOR_USE_SSH_BIN ?? "ssh";
  const remoteBin = options.remoteBin ?? env.CURSOR_USE_REMOTE_BIN ?? "cursor-use";
  const subPath = getSubcommandPath(args);
  const key2 = subPath.slice(0, 2).join(" ");
  const key3 = subPath.slice(0, 3).join(" ");
  const forwardedArgs = [...args];

  let stdinBytes: Uint8Array | Buffer | undefined = options.stdinBytes;
  let remoteRelayRoot: string | undefined;
  const outputMappings: OutputRelayMapping[] = [];

  const ensureRelayRoot = (): string => {
    if (!remoteRelayRoot) {
      remoteRelayRoot = allocateRemoteRelayDir(sshBin, host, env);
    }
    return remoteRelayRoot;
  };

  try {
    if (key2 === "pool acquire") {
      const hasAffinity = extractFlagValue(forwardedArgs, ["--affinity"]).value !== undefined;
      const hasPurpose = extractFlagValue(forwardedArgs, ["--purpose"]).value !== undefined;
      const hasOwnerId = extractFlagValue(forwardedArgs, ["--owner-id"]).value !== undefined;
      if (!hasAffinity || !hasPurpose || !hasOwnerId) {
        const inferred = inferCallerPoolContext({ cwd: options.cwd, env });
        if (!hasAffinity && inferred.affinity) {
          forwardedArgs.push("--affinity", inferred.affinity);
        }
        if (!hasPurpose && inferred.purpose) {
          forwardedArgs.push("--purpose", inferred.purpose);
        }
        if (!hasOwnerId && inferred.ownerId) {
          forwardedArgs.push("--owner-id", inferred.ownerId);
        }
      }
    }

    // --- Local input file rewrites ---
    const promptFile = extractFlagValue(forwardedArgs, ["--prompt-file"]);
    if (promptFile.value !== undefined && promptFile.value !== "-") {
      stdinBytes = readLocalRegularFile(promptFile.value, 512 * 1024, "--prompt-file");
      replaceFlagValue(forwardedArgs, ["--prompt-file"], "-");
    }

    if (key2 === "envs create" || key2 === "envs update") {
      const cfgFile = extractFlagValue(forwardedArgs, ["--config-file"]);
      if (cfgFile.value !== undefined && cfgFile.value !== "-") {
        const cfgText = readLocalRegularFile(cfgFile.value, 64 * 1024, "--config-file").toString("utf8");
        const foundIdx = cfgFile.index!;
        if (cfgFile.inline) {
          forwardedArgs.splice(foundIdx, 1, "--config", cfgText);
        } else {
          forwardedArgs.splice(foundIdx, 2, "--config", cfgText);
        }
      }
    }

    if (key2 === "vm exec" || key3 === "vm cluster exec") {
      const stdinFile = extractFlagValue(forwardedArgs, ["--stdin-file"]);
      if (stdinFile.value !== undefined) {
        stdinBytes = readLocalRegularFile(stdinFile.value, 16 * 1024 * 1024, "--stdin-file");
        const foundIdx = stdinFile.index!;
        if (stdinFile.inline) {
          forwardedArgs.splice(foundIdx, 1, "--stdin");
        } else {
          forwardedArgs.splice(foundIdx, 2, "--stdin");
        }
      }
    }

    const commandTimeoutMs = resolveForwardedCommandTimeoutMs(forwardedArgs);
    const transferTimeoutMs = Math.max(RELAY_TRANSFER_TIMEOUT_MS, commandTimeoutMs);

    if (key2 === "vm push") {
      const pos = findVmSyncPositionalIndices(forwardedArgs);
      if (pos) {
        const [srcIdx] = pos;
        const root = ensureRelayRoot();
        const staged = stageLocalPathToRemote(
          sshBin,
          host,
          forwardedArgs[srcIdx]!,
          join(root, "vm-push"),
          env,
          transferTimeoutMs,
        );
        forwardedArgs[srcIdx] = staged;
      }
    } else if (key2 === "vm pull") {
      const pos = findVmSyncPositionalIndices(forwardedArgs);
      if (pos) {
        const [, dstIdx] = pos;
        const localDst = forwardedArgs[dstIdx]!;
        const root = ensureRelayRoot();
        const trailing = localDst.endsWith("/") ? "/" : "";
        const remoteDst = join(root, "vm-pull", "target") + trailing;
        outputMappings.push({ remotePath: join(root, "vm-pull", "target"), localPath: localDst, isFile: false, autoDetectKind: true });
        forwardedArgs[dstIdx] = remoteDst;
      }
    }

    if (key2 === "job submit") {
      const pushFlag = extractFlagValue(forwardedArgs, ["--push"]);
      if (pushFlag.value !== undefined) {
        const root = ensureRelayRoot();
        const remotePushDir = join(root, "push");
        stageLocalDirToRemote(sshBin, host, pushFlag.value, remotePushDir, env, transferTimeoutMs);
        replaceFlagValue(forwardedArgs, ["--push"], remotePushDir);
      }
    }

    // --- Local output path staging rewrites ---
    const registerOutputFlag = (flagNames: ReadonlyArray<string>, slotName: string, isFile = false) => {
      const found = extractFlagValue(forwardedArgs, flagNames);
      if (found.value !== undefined && found.value.length > 0) {
        const root = ensureRelayRoot();
        const remotePath = isFile ? join(root, slotName, "download.bin") : join(root, slotName);
        outputMappings.push({ remotePath, localPath: found.value, isFile });
        replaceFlagValue(forwardedArgs, flagNames, remotePath);
      }
    };

    if (subPath[0] === "run") {
      registerOutputFlag(["--pull-artifacts", "--artifacts-dir", "--out"], "artifacts");
    } else if (key2 === "job pull") {
      registerOutputFlag(["--out", "--dest"], "job-out");
    } else if (key2 === "artifacts download") {
      registerOutputFlag(["--output", "--out", "--dest"], "artifact-file", true);
    } else if (key3 === "artifacts bundle pull") {
      registerOutputFlag(["--dest", "--out"], "bundle-out");
    } else if (key2 === "vm down") {
      registerOutputFlag(["--pull-artifacts", "--out"], "artifacts");
      registerOutputFlag(["--save-bundle"], "save-bundle");
      registerOutputFlag(["--save-patch"], "save-patch");
    } else if (key3 === "vm cluster down") {
      registerOutputFlag(["--save-bundle"], "save-bundle");
      registerOutputFlag(["--save-patch"], "save-patch");
    } else if (key2 === "pool release") {
      registerOutputFlag(["--save-bundle"], "save-bundle");
      registerOutputFlag(["--save-patch"], "save-patch");
    }

    // Always source XDG env.sh if present (e.g. RAM-backed API key) and inject --local to prevent forwarding recursion.
    const remoteCmdParts = [remoteBin, "--local", ...forwardedArgs];
    const envHook = 'if [ -r "$HOME/.config/cursor-use/env.sh" ] && [ ! -L "$HOME/.config/cursor-use/env.sh" ]; then . "$HOME/.config/cursor-use/env.sh"; fi';
    const outputParentDirs = [...new Set(outputMappings.map((mapping) => dirname(mapping.remotePath)))];
    const mkdirHook = outputParentDirs.length > 0
      ? `mkdir -p -m 0700 ${outputParentDirs.map(shellQuote).join(" ")} && `
      : "";
    const remoteShellCmd = `${envHook}; ${mkdirHook}${remoteCmdParts.map(shellQuote).join(" ")}`;
    const res = runSshCommand(sshBin, host, remoteShellCmd, {
      input: stdinBytes,
      env,
      cwd: options.cwd,
      timeoutMs: commandTimeoutMs,
    });

    if (outputMappings.length > 0 && res.exitCode === 0) {
      for (const mapping of outputMappings) {
        if (mapping.autoDetectKind) {
          pullAutoRemoteRelayToLocal(sshBin, host, mapping.remotePath, mapping.localPath, env, transferTimeoutMs);
        } else {
          pullRemoteRelayPathToLocal(sshBin, host, mapping.remotePath, mapping.localPath, mapping.isFile, env, transferTimeoutMs);
        }
      }
    }

    const finalStdout = outputMappings.length > 0 ? rewriteOutputPathsInJson(res.stdout, outputMappings) : res.stdout;
    const finalStderr = outputMappings.length > 0 ? rewriteOutputPathsInJson(res.stderr, outputMappings) : res.stderr;

    return {
      exitCode: res.exitCode,
      stdout: finalStdout,
      stderr: finalStderr,
    };
  } finally {
    if (remoteRelayRoot) {
      cleanupRemoteRelayDir(sshBin, host, remoteRelayRoot, env);
    }
  }
}
