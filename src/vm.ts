import { randomUUID } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, realpathSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { Clock, Context, Deferred, Effect, Fiber, Layer, Stream } from "effect";
import { downloadArtifact, type DownloadOptions, type DownloadReceipt } from "./artifact-download.ts";
import { loadUserConfig, validateSshUser, validateTailscaleTag, type UserConfig } from "./config.ts";
import { CursorApi } from "./cursor-api.ts";
import { assertInput, Fault, validateAgentId } from "./errors.ts";
import * as operations from "./operations.ts";
import { aRecs, atSh, buildIdlePersistLines, chkL, fmtVmPromptExt, idOf, mergeProbeMeta, mrgId, mrgL, nmL, okE, P_SH, parseVmLabels, pCache, ReceiptStore, recIdle, type Receipt, type ReceiptVm, reqNonce, validateVmName, type VmIdent } from "./receipts.ts";
export { parseVmLabels, validateVmName };
import { prepareArtifactsRoot, resolveSafeArtifactOutput } from "./run-task.ts";

export const VM_LEASE_JSON_PATH = "/tmp/cursor-use-lease.json";
export const VM_LEASE_EXPIRES_PATH = "/tmp/cursor-use-lease.expires";
export const VM_ARTIFACT_LEASE_PATH = "/opt/cursor/artifacts/cursor-use-lease.json";
export const VM_IDENTITY_JSON_PATH = "$HOME/.cursor-use-vm.json";
const iCmd = (t: VmIdent & { leased?: boolean } & Record<string, unknown>, u: string) => `sh -c ${shellQuote(buildIdlePersistLines(t, u, VM_LEASE_EXPIRES_PATH))}`;
const UpRef = Context.Reference<{ ids: VmIdent }>("cu/UpRef", { defaultValue: () => ({ ids: {} }) });
const cDup = (n?: string, tailscaleTag?: string, sshUser?: string, a?: string, h?: string, req?: string) => n ? Effect.flatMap(listVms({ tailscaleTag, sshUser }), (l) => l.items.some((o) => o.vmName === n && !(a && o.agentId ? o.agentId === a : (req && o.requestId === req) || (h && o.host === h))) ? Effect.fail(new Fault({ code: "DUPLICATE_VM_NAME", message: n })) : Effect.void) : Effect.void;
export type TailscalePeer = {
  readonly ip: string;
  readonly hostName: string;
  readonly dnsName?: string | undefined;
  readonly online: boolean;
  readonly tags: ReadonlyArray<string>;
  readonly lastSeen?: string | undefined;
};

export type ExecResult = {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
};

export type VmLeaseMetadata = {
  readonly version: number;
  readonly nonce?: string | undefined;
  readonly agentId?: string | undefined;
  readonly runId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly target?: string | undefined;
  readonly host?: string | undefined;
  readonly hostname?: string | undefined;
  readonly user?: string | undefined;
  readonly startedAtEpoch?: number | undefined;
  readonly expiresAtEpoch?: number | undefined;
  readonly ttlSeconds?: number | undefined;
} & VmIdent;

export type DiscoveredVm = {
  readonly host: string;
  readonly hostName: string;
  readonly dnsName?: string | undefined;
  readonly online: boolean;
  readonly tags: ReadonlyArray<string>;
  readonly sshReachable: boolean;
  readonly sshUser: string;
  readonly syncDriver: "rsync" | "scp" | "artifacts";
  readonly leased: boolean;
  readonly expiresAtEpoch?: number | undefined;
  readonly expiresAt?: string | undefined;
  readonly remainingSeconds: number;
  readonly agentId?: string | undefined;
  readonly runId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly target?: string | undefined;
  readonly remoteHostname?: string | undefined;
} & VmIdent;

export class VmTransport extends Context.Service<VmTransport, {
  readonly tailscalePeers: () => Effect.Effect<ReadonlyArray<TailscalePeer>, Fault>;
  readonly hasLocalBinary: (binary: string) => Effect.Effect<boolean>;
  readonly sshExec: (options: {
    readonly host: string;
    readonly user: string;
    readonly remoteCommand: string;
    readonly connectTimeoutSeconds?: number | undefined;
    readonly timeoutSeconds?: number | undefined;
    readonly streamRaw?: boolean | undefined;
  }) => Effect.Effect<ExecResult, Fault>;
  readonly sshInteractive: (options: {
    readonly host: string;
    readonly user: string;
    readonly connectTimeoutSeconds?: number | undefined;
  }) => Effect.Effect<number, Fault>;
  readonly rsyncTransfer: (options: {
    readonly source: string;
    readonly destination: string;
    readonly connectTimeoutSeconds?: number | undefined;
    readonly deleteExtraneous?: boolean | undefined;
  }) => Effect.Effect<ExecResult, Fault>;
  readonly scpTransfer: (options: {
    readonly source: string;
    readonly destination: string;
    readonly connectTimeoutSeconds?: number | undefined;
  }) => Effect.Effect<ExecResult, Fault>;
  readonly isInteractiveTty: () => boolean;
}>()("cursor-use/VmTransport") {}

export function shellQuote(value: string): string {
  return `'${value.replace(/'/g, "'\\''")}'`;
}

export function validateVmHost(host: string): string {
  assertInput(
    /^[A-Za-z0-9][A-Za-z0-9.:-]{0,252}$/.test(host) && !host.includes(".."),
    `Invalid VM host "${host}".`,
  );
  return host;
}

export function validateLocalSyncPath(path: string): string {
  assertInput(
    path.length > 0 && path.length <= 4096 && !/[\0\r\n]/.test(path) && !path.startsWith("-"),
    "Local path must be non-empty, free of control characters, and must not start with '-' (prefix with './' if needed).",
  );
  return path;
}

export function normalizeLocalSyncOperand(path: string): string {
  const valid = validateLocalSyncPath(path);
  if (valid.startsWith("/") || valid.startsWith("./") || valid.startsWith("../") || valid === "." || valid === "..") {
    return valid;
  }
  return `./${valid}`;
}

export function validateRemoteSyncPath(path: string): string {
  assertInput(
    path.length > 0
      && path.length <= 4096
      && /^(?:\/|~\/|\.\/|[A-Za-z0-9_])[A-Za-z0-9._~/@:+-]*$/.test(path)
      && !path.split("/").includes(".."),
    "Remote path must be a clean POSIX path without shell metacharacters, spaces, '..', or a leading '-'.",
  );
  return path;
}

export function resolveSafeSshMuxArgs(): string[] {
  try {
    const stateBase = process.env.CURSOR_USE_STATE_DIR ?? join(process.env.HOME || homedir(), ".local", "state", "cursor-use");
    const muxDir = join(stateBase, "mux");
    // Require token-safe ASCII (no spaces, quotes, or % tokens) and <= 45 bytes so
    // muxDir + "/" (1) + %C (40) + ".XXXXXXXXXXXXXXXX" (17) + NUL (1) <= 104 bytes (macOS sun_path).
    if (!/^[A-Za-z0-9._/-]+$/.test(muxDir) || Buffer.byteLength(muxDir, "utf8") > 45) return [];
    mkdirSync(muxDir, { recursive: true, mode: 0o700 });
    const info = lstatSync(muxDir);
    if (info.isSymbolicLink() || !info.isDirectory()) return [];
    const realMuxDir = realpathSync(muxDir);
    if (!/^[A-Za-z0-9._/-]+$/.test(realMuxDir) || Buffer.byteLength(realMuxDir, "utf8") > 45) return [];
    const realInfo = lstatSync(realMuxDir);
    if (realInfo.isSymbolicLink() || !realInfo.isDirectory()) return [];
    if (typeof process.getuid === "function" && realInfo.uid !== process.getuid()) return [];
    if ((realInfo.mode & 0o077) !== 0) chmodSync(realMuxDir, 0o700);
    return [
      "-o", "ControlMaster=auto",
      "-o", `ControlPath=${join(realMuxDir, "%C")}`,
      "-o", "ControlPersist=60",
    ];
  } catch {
    return [];
  }
}

function sshBaseArgs(connectTimeoutSeconds = 8): string[] {
  return [
    "-o", "BatchMode=yes",
    "-o", "StrictHostKeyChecking=accept-new",
    "-o", "LogLevel=ERROR",
    "-o", `ConnectTimeout=${connectTimeoutSeconds}`,
    ...resolveSafeSshMuxArgs(),
  ];
}

async function runSubprocess(
  argv: ReadonlyArray<string>,
  options: { timeoutMs?: number | undefined; streamRaw?: boolean | undefined } = {},
): Promise<ExecResult> {
  const child = Bun.spawn([...argv], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
  });
  let timedOut = false;
  let killTimer: ReturnType<typeof setTimeout> | undefined;
  let hardReject: ((err: Fault) => void) | undefined;
  const hardDeadlinePromise = new Promise<never>((_, reject) => {
    hardReject = reject;
  });
  const timer = options.timeoutMs
    ? setTimeout(() => {
        timedOut = true;
        try { child.kill(); } catch { /* ignore */ }
        killTimer = setTimeout(() => {
          try { child.kill(9); } catch { /* ignore */ }
          hardReject?.(new Fault({ code: "WAIT_TIMEOUT", message: "Local command execution timed out." }));
        }, 1_500);
      }, options.timeoutMs)
    : undefined;

  const readAndMirror = async (
    readable: ReadableStream<Uint8Array> | null,
    mirror?: NodeJS.WriteStream,
  ): Promise<string> => {
    if (!readable) return "";
    const reader = readable.getReader();
    const decoder = new TextDecoder();
    let out = "";
    try {
      while (true) {
        const chunk = await reader.read();
        if (chunk.done) break;
        if (mirror) mirror.write(chunk.value);
        out += decoder.decode(chunk.value, { stream: true });
        if (out.length > 16 * 1024 * 1024) {
          throw new Fault({ code: "VM_OUTPUT_TOO_LARGE", message: "VM command output exceeded 16 MiB." });
        }
      }
      out += decoder.decode();
      return out;
    } finally {
      reader.releaseLock();
    }
  };

  try {
    const [exitCode, stdout, stderr] = await Promise.race([
      Promise.all([
        child.exited,
        readAndMirror(child.stdout, options.streamRaw ? process.stdout : undefined),
        readAndMirror(child.stderr, options.streamRaw ? process.stderr : undefined),
      ]),
      ...(options.timeoutMs ? [hardDeadlinePromise] : []),
    ]);
    if (timedOut) {
      throw new Fault({ code: "WAIT_TIMEOUT", message: "Local command execution timed out." });
    }
    return { exitCode, stdout, stderr };
  } finally {
    if (timer) clearTimeout(timer);
    if (killTimer) clearTimeout(killTimer);
    if (child.exitCode === null) {
      try { child.kill(9); } catch { /* ignore */ }
    }
  }
}

function parseTailscaleStatusJson(raw: string): ReadonlyArray<TailscalePeer> {
  const parsed = JSON.parse(raw) as {
    Peer?: Record<string, {
      HostName?: string;
      DNSName?: string;
      TailscaleIPs?: string[];
      Online?: boolean;
      Tags?: string[];
      LastSeen?: string;
    }>;
  };
  const peers: TailscalePeer[] = [];
  for (const peer of Object.values(parsed.Peer ?? {})) {
    const ipv4 = (peer.TailscaleIPs ?? []).find((ip) => /^\d+\.\d+\.\d+\.\d+$/.test(ip)) ?? peer.TailscaleIPs?.[0];
    if (!ipv4) continue;
    peers.push({
      ip: ipv4,
      hostName: peer.HostName ?? ipv4,
      ...(peer.DNSName ? { dnsName: peer.DNSName.replace(/\.$/, "") } : {}),
      online: Boolean(peer.Online),
      tags: Array.isArray(peer.Tags) ? peer.Tags : [],
      ...(peer.LastSeen ? { lastSeen: peer.LastSeen } : {}),
    });
  }
  return peers;
}

export function makeVmTransport(): typeof VmTransport.Service {
  return {
    tailscalePeers: () => Effect.tryPromise({
      try: async () => {
        if (!Bun.which("tailscale")) return [];
        const res = await runSubprocess(["tailscale", "status", "--json"], { timeoutMs: 5_000 });
        if (res.exitCode !== 0) return [];
        return parseTailscaleStatusJson(res.stdout);
      },
      catch: () => [] as ReadonlyArray<TailscalePeer>,
    }).pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<TailscalePeer>)),

    hasLocalBinary: (binary) => Effect.sync(() => Boolean(Bun.which(binary))),

    sshExec: ({ host, user, remoteCommand, connectTimeoutSeconds = 4, timeoutSeconds = 600, streamRaw = false }) =>
      Effect.gen(function* () {
        yield* operations.validate(() => {
          validateVmHost(host);
          validateSshUser(user);
        });
        return yield* Effect.tryPromise({
          try: () => runSubprocess(
            ["ssh", ...sshBaseArgs(connectTimeoutSeconds), `${user}@${host}`, remoteCommand],
            { timeoutMs: timeoutSeconds * 1000, streamRaw },
          ),
          catch: (error) => error instanceof Fault
            ? error
            : new Fault({ code: "VM_SSH_ERROR", message: "Failed to execute SSH command." }),
        });
      }),

    sshInteractive: ({ host, user, connectTimeoutSeconds = 5 }) =>
      Effect.gen(function* () {
        yield* operations.validate(() => {
          validateVmHost(host);
          validateSshUser(user);
        });
        return yield* Effect.tryPromise({
          try: async () => {
            const child = Bun.spawn(
              [
                "ssh",
                "-o", "StrictHostKeyChecking=accept-new",
                "-o", `ConnectTimeout=${connectTimeoutSeconds}`,
                `${user}@${host}`,
              ],
              { stdin: "inherit", stdout: "inherit", stderr: "inherit" },
            );
            return await child.exited;
          },
          catch: () => new Fault({ code: "VM_SSH_ERROR", message: "Interactive SSH session failed." }),
        });
      }),

    rsyncTransfer: ({ source, destination, connectTimeoutSeconds = 8, deleteExtraneous = false }) =>
      Effect.tryPromise({
        try: () => runSubprocess(
          [
            "rsync",
            "-az",
            ...(deleteExtraneous ? ["--delete"] : []),
            "-e",
            (() => { const a = ["ssh", ...sshBaseArgs(connectTimeoutSeconds)]; if (!a.every((x) => /^[A-Za-z0-9._/%:=-]+$/.test(x))) throw new Error("Unsafe SSH transport option token for rsync -e."); return a.join(" "); })(),
            "--",
            source,
            destination,
          ],
          { timeoutMs: 600_000 },
        ),
        catch: (error) => error instanceof Fault
          ? error
          : new Fault({ code: "VM_SYNC_ERROR", message: "rsync transfer failed." }),
      }),

    scpTransfer: ({ source, destination, connectTimeoutSeconds = 5 }) =>
      Effect.tryPromise({
        try: () => runSubprocess(
          [
            "scp",
            "-r",
            "-p",
            ...sshBaseArgs(connectTimeoutSeconds),
            "--",
            source,
            destination,
          ],
          { timeoutMs: 600_000 },
        ),
        catch: (error) => error instanceof Fault
          ? error
          : new Fault({ code: "VM_SYNC_ERROR", message: "scp transfer failed." }),
      }),

    isInteractiveTty: () => Boolean(process.stdin.isTTY && process.stdout.isTTY),
  };
}

export const VmTransportLive = Layer.sync(VmTransport, () => makeVmTransport());

export function buildVmLeasePrompt(options: {
  readonly ttlSeconds: number;
  readonly nonce: string;
  readonly requestId?: string | undefined;
  readonly agentId?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly target?: string | undefined; vmName?: string | undefined; labels?: Readonly<Record<string, string>> | undefined;
}): string {
  assertInput(/^[A-Za-z0-9-]{8,128}$/.test(options.nonce), "Invalid VM lease nonce.");
  const ext = fmtVmPromptExt(options.vmName, options.labels);
  const meta = {
    nonce: options.nonce,
    requestId: options.requestId ?? "",
    agentId: options.agentId ?? "",
    environmentName: options.environmentName ?? "",
    target: options.target ?? "",
    ttlSeconds: options.ttlSeconds,
  };
  const initCmd = [
    "set -eu",
    "mkdir -p /opt/cursor/artifacts",
    "TS_IP=''",
    "if command -v tailscale >/dev/null 2>&1; then",
    "  for _ in $(seq 1 20); do",
    "    TS_IP=$(tailscale ip -4 2>/dev/null | head -n1 || true)",
    "    if [ -n \"$TS_IP\" ] && tailscale status --json 2>/dev/null | grep -q '\"Online\": *true'; then break; fi",
    "    sleep 1",
    "  done",
    "fi",
    "NOW=$(date +%s)",
    `EXP=$((NOW + ${options.ttlSeconds}))`,
    `printf '%s\\n' "$EXP" > ${VM_LEASE_EXPIRES_PATH}.tmp`,
    `mv ${VM_LEASE_EXPIRES_PATH}.tmp ${VM_LEASE_EXPIRES_PATH}`,
    "HOST_NAME=$(uname -n 2>/dev/null || hostname || echo vm)",
    "CUR_USER=$(id -un 2>/dev/null || echo ubuntu)",
    `READY_JSON=$(printf '{"version":1,"nonce":%s,"agentId":%s,"requestId":%s,"environmentName":%s,"target":%s,"host":"%s","hostname":"%s","user":"%s","startedAtEpoch":%s,"expiresAtEpoch":%s,"ttlSeconds":${options.ttlSeconds}}' ${shellQuote(JSON.stringify(meta.nonce))} ${shellQuote(JSON.stringify(meta.agentId))} ${shellQuote(JSON.stringify(meta.requestId))} ${shellQuote(JSON.stringify(meta.environmentName))} ${shellQuote(JSON.stringify(meta.target))} "$TS_IP" "$HOST_NAME" "$CUR_USER" "$NOW" "$EXP")`,
    `umask 077; ${P_SH}`, ...(ext ? [`READY_JSON="\${READY_JSON%\\}}"${shellQuote(`${ext}}`)}`] : []),
    ...atSh(VM_LEASE_JSON_PATH, "$READY_JSON"), ...atSh('"$PERSIST_JSON_PATH"', "$READY_JSON"),
    `[ ! -L ${VM_ARTIFACT_LEASE_PATH} ] && cp -f ${VM_LEASE_JSON_PATH} ${VM_ARTIFACT_LEASE_PATH} 2>/dev/null || true`,
    "printf 'CURSOR_USE_VM_READY %s\\n' \"$READY_JSON\"",
  ].join("\n");

  const holdCmd = [
    `while [ -f ${VM_LEASE_EXPIRES_PATH} ]; do`,
    "  NOW=$(date +%s)",
    `  EXP=$(cat ${VM_LEASE_EXPIRES_PATH} 2>/dev/null || echo 0)`,
    "  case \"$EXP\" in ''|*[!0-9]*) EXP=0 ;; esac",
    "  [ \"$NOW\" -ge \"$EXP\" ] && break",
    "  sleep 5",
    "done",
    `rm -f ${VM_LEASE_EXPIRES_PATH}`,
    "printf 'CURSOR_USE_VM_RELEASED %s\\n' \"$(date +%s)\"",
  ].join("\n");

  return [
    "You are operating as a deterministic cursor-use VM lease holder. Do NOT inspect repositories, edit files, or run extra commands.",
    "Step 1: Run this exact initialization bash command in the foreground so it emits CURSOR_USE_VM_READY immediately:",
    "```bash",
    initCmd,
    "```",
    "Step 2: Run once in foreground (background=false):",
    "```bash",
    holdCmd,
    "```",
    "Step 3: If auto-backgrounded (TIMEOUT_BEHAVIOR_BACKGROUND), DO NOT start another hold loop, poll, sleep, or edit files — reply `VM lease active in background.` (WAITING_FOR_BACKGROUND_WORK). Else reply: VM lease released.",
  ].join("\n\n");
}

function extractReadyMarkerFromValue(value: unknown): VmLeaseMetadata | undefined {
  if (typeof value === "string") {
    const match = value.match(/CURSOR_USE_VM_READY\s+(\{[^\r\n]+\})/);
    if (match?.[1]) {
      try {
        const parsed = JSON.parse(match[1]) as Record<string, unknown>;
        if (parsed && typeof parsed === "object") {
          return {
            version: typeof parsed.version === "number" ? parsed.version : 1,
            nonce: typeof parsed.nonce === "string" && parsed.nonce ? parsed.nonce : undefined,
            agentId: typeof parsed.agentId === "string" && parsed.agentId ? parsed.agentId : undefined,
            requestId: typeof parsed.requestId === "string" && parsed.requestId ? parsed.requestId : undefined,
            environmentName: typeof parsed.environmentName === "string" && parsed.environmentName ? parsed.environmentName : undefined,
            target: typeof parsed.target === "string" && parsed.target ? parsed.target : undefined,
            host: typeof parsed.host === "string" && parsed.host ? parsed.host : undefined,
            hostname: typeof parsed.hostname === "string" && parsed.hostname ? parsed.hostname : undefined,
            user: typeof parsed.user === "string" && parsed.user ? parsed.user : undefined,
            startedAtEpoch: typeof parsed.startedAtEpoch === "number" ? parsed.startedAtEpoch : undefined,
            expiresAtEpoch: typeof parsed.expiresAtEpoch === "number" ? parsed.expiresAtEpoch : undefined,
            ttlSeconds: typeof parsed.ttlSeconds === "number" ? parsed.ttlSeconds : undefined,
          };
        }
      } catch {
        return undefined;
      }
    }
    return undefined;
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = extractReadyMarkerFromValue(item);
      if (found) return found;
    }
    return undefined;
  }
  if (value && typeof value === "object") {
    for (const v of Object.values(value as Record<string, unknown>)) {
      const found = extractReadyMarkerFromValue(v);
      if (found) return found;
    }
  }
  return undefined;
}

const PROBE_REMOTE_SCRIPT = [
  "NOW=$(date +%s)",
  "HOST_NAME=$(uname -n 2>/dev/null || hostname || echo vm)",
  "HAS_RSYNC=0; command -v rsync >/dev/null 2>&1 && HAS_RSYNC=1",
  `EXP=$(cat ${VM_LEASE_EXPIRES_PATH} 2>/dev/null || echo '')`,
  P_SH, "printf 'NOW=%s\\nHOST=%s\\nRSYNC=%s\\nEXP=%s\\n---JSON---\\n' \"$NOW\" \"$HOST_NAME\" \"$HAS_RSYNC\" \"$EXP\"",
  `[ ! -L ${VM_LEASE_JSON_PATH} ] && cat ${VM_LEASE_JSON_PATH} 2>/dev/null || echo '{}'`,
  "printf '\\n---CURSOR_USE_PERSIST_JSON---\\n'; [ ! -L \"$PERSIST_JSON_PATH\" ] && cat \"$PERSIST_JSON_PATH\" 2>/dev/null || echo '{}'",
].join("; ");

type SshProbeResult = {
  readonly reachable: true;
  readonly nowEpoch: number;
  readonly remoteHostname: string;
  readonly remoteHasRsync: boolean;
  readonly expiresAtEpoch?: number | undefined;
  readonly lease?: VmLeaseMetadata | undefined;
} | {
  readonly reachable: false;
};

function probePeerOverSsh(host: string, sshUser: string, connectTimeoutSeconds: number) {
  return Effect.gen(function* () {
    const transport = yield* VmTransport;
    const res = yield* Effect.result(transport.sshExec({
      host,
      user: sshUser,
      remoteCommand: `sh -c ${shellQuote(PROBE_REMOTE_SCRIPT)}`,
      connectTimeoutSeconds,
      timeoutSeconds: Math.max(connectTimeoutSeconds + 10, 18),
    }));
    if (res._tag === "Failure" || res.success.exitCode !== 0) {
      return { reachable: false as const } satisfies SshProbeResult;
    }
    const stdout = res.success.stdout;
    const sepIndex = stdout.indexOf("---JSON---\n");
    const headerText = sepIndex >= 0 ? stdout.slice(0, sepIndex) : stdout;
    const jsonText = sepIndex >= 0 ? stdout.slice(sepIndex + "---JSON---\n".length).trim() : "{}";
    const kv = new Map<string, string>();
    for (const line of headerText.split("\n")) {
      const eq = line.indexOf("=");
      if (eq > 0) kv.set(line.slice(0, eq).trim(), line.slice(eq + 1).trim());
    }
    const nowEpoch = Number(kv.get("NOW")) || Math.floor(Date.now() / 1000);
    const remoteHostname = kv.get("HOST") || host;
    const remoteHasRsync = kv.get("RSYNC") === "1";
    const expRaw = kv.get("EXP") ?? "";
    const expNum = /^\d+$/.test(expRaw) ? Number(expRaw) : undefined;
    const lease = mergeProbeMeta<VmLeaseMetadata>(host, jsonText, expNum !== undefined && expNum > nowEpoch), effectiveExpires = expNum;
    return {
      reachable: true as const,
      nowEpoch,
      remoteHostname,
      remoteHasRsync,
      expiresAtEpoch: effectiveExpires,
      lease,
    } satisfies SshProbeResult;
  });
}

function stampVmLeaseOverSsh(options: {
  readonly host: string;
  readonly sshUser: string;
  readonly connectTimeoutSeconds: number;
  readonly ttlSeconds: number;
  readonly agentId: string;
  readonly expectedNonce?: string | undefined;
  readonly runId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly target?: string | undefined;
}) {
  return Effect.gen(function* () {
    if (options.expectedNonce !== undefined) {
      yield* operations.validate(() => assertInput(/^[A-Za-z0-9-]{8,128}$/.test(options.expectedNonce!), "Invalid expectedNonce."));
    }
    const transport = yield* VmTransport;
    const localHasRsync = yield* transport.hasLocalBinary("rsync"), { ids } = yield* UpRef, st = okE(ids.startedAtEpoch) || undefined;
    const payloadBase = {
      version: 1, ...nmL(ids.vmName, ids.labels),
      ...(options.expectedNonce ? { nonce: options.expectedNonce } : {}),
      agentId: options.agentId,
      ...(options.runId ? { runId: options.runId } : {}),
      ...(options.requestId ? { requestId: options.requestId } : {}),
      ...(options.environmentName ? { environmentName: options.environmentName } : {}),
      ...(options.target ? { target: options.target } : {}),
      host: options.host,
      user: options.sshUser,
      ttlSeconds: options.ttlSeconds,
    };
    const payloadB64 = Buffer.from(JSON.stringify(payloadBase), "utf8").toString("base64");
    const script = [
      "set -eu",
      ...(options.expectedNonce
        ? [`[ -f ${VM_LEASE_JSON_PATH} ] && grep -Fq '"nonce":"${options.expectedNonce}"' ${VM_LEASE_JSON_PATH} || exit 3`]
        : []),
      "mkdir -p /opt/cursor/artifacts",
      "NOW=$(date +%s)",
      `EXP=$((NOW + ${options.ttlSeconds}))`,
      `printf '%s\\n' "$EXP" > ${VM_LEASE_EXPIRES_PATH}.tmp`,
      `mv ${VM_LEASE_EXPIRES_PATH}.tmp ${VM_LEASE_EXPIRES_PATH}`,
      "HOST_NAME=$(uname -n 2>/dev/null || hostname || echo vm)",
      "HAS_RSYNC=0; command -v rsync >/dev/null 2>&1 && HAS_RSYNC=1",
      `BASE=$(printf %s ${payloadB64} | base64 -d)`,
      "CLEAN_HOST=$(printf '%s' \"$HOST_NAME\" | tr -cd 'A-Za-z0-9._-')",
      `umask 077; ${P_SH}; STAMP="\${BASE%\\}},\\"hostname\\":\\"$CLEAN_HOST\\",\\"startedAtEpoch\\":${st ?? "$NOW"},\\"expiresAtEpoch\\":$EXP}"`,
      ...atSh(VM_LEASE_JSON_PATH, "$STAMP"), ...atSh('"$PERSIST_JSON_PATH"', "$STAMP"),
      `[ ! -L ${VM_ARTIFACT_LEASE_PATH} ] && cp -f ${VM_LEASE_JSON_PATH} ${VM_ARTIFACT_LEASE_PATH} 2>/dev/null || true`,
      "printf 'NOW=%s\\nEXP=%s\\nHOST=%s\\nRSYNC=%s\\n' \"$NOW\" \"$EXP\" \"$HOST_NAME\" \"$HAS_RSYNC\"",
    ].join("\n");
    const res = yield* Effect.result(transport.sshExec({
      host: options.host,
      user: options.sshUser,
      remoteCommand: `sh -c ${shellQuote(script)}`,
      connectTimeoutSeconds: options.connectTimeoutSeconds,
      timeoutSeconds: Math.max(options.connectTimeoutSeconds + 12, 20),
    }));
    if (res._tag === "Failure" || res.success.exitCode !== 0) {
      return { reachable: false as const };
    }
    const kv = new Map<string, string>();
    for (const line of res.success.stdout.split("\n")) {
      const eq = line.indexOf("=");
      if (eq > 0) kv.set(line.slice(0, eq).trim(), line.slice(eq + 1).trim());
    }
    const nowEpoch = Number(kv.get("NOW")) || Math.floor(Date.now() / 1000);
    const expiresAtEpoch = Number(kv.get("EXP")) || nowEpoch + options.ttlSeconds;
    const remoteHostname = kv.get("HOST") || options.host;
    const remoteHasRsync = kv.get("RSYNC") === "1";
    const syncDriver: "rsync" | "scp" = localHasRsync && remoteHasRsync ? "rsync" : "scp";
    return {
      reachable: true as const,
      nowEpoch,
      expiresAtEpoch,
      remoteHostname,
      syncDriver,
    };
  });
}

function bumpSlidingLeaseOverSsh(host: string, sshUser: string, minRemainingSeconds = 600, connectTimeoutSeconds = 4) {
  return Effect.gen(function* () {
    const transport = yield* VmTransport;
    const script = [
      "set -eu",
      `[ -f ${VM_LEASE_EXPIRES_PATH} ] || exit 2`,
      "NOW=$(date +%s)",
      `CUR=$(cat ${VM_LEASE_EXPIRES_PATH} 2>/dev/null || echo 0)`,
      "case \"$CUR\" in ''|*[!0-9]*) exit 2 ;; esac",
      "[ \"$CUR\" -gt \"$NOW\" ] || exit 2",
      `CAND=$((NOW + ${minRemainingSeconds}))`,
      "if [ \"$CAND\" -gt \"$CUR\" ]; then",
      `  printf '%s\\n' "$CAND" > ${VM_LEASE_EXPIRES_PATH}.tmp`,
      `  mv ${VM_LEASE_EXPIRES_PATH}.tmp ${VM_LEASE_EXPIRES_PATH}`,
      "fi",
    ].join("\n");
    const res = yield* Effect.result(transport.sshExec({
      host,
      user: sshUser,
      remoteCommand: `sh -c ${shellQuote(script)}`,
      connectTimeoutSeconds,
      timeoutSeconds: Math.max(connectTimeoutSeconds + 4, 8),
    }));
    return res._tag === "Success" && res.success.exitCode === 0;
  });
}

function withSlidingLeaseRenewal<A, E, R>(
  host: string,
  sshUser: string,
  connectTimeoutSeconds: number,
  body: Effect.Effect<A, E, R>,
  intervalMs = 120_000,
  minRemainingSeconds = 600,
): Effect.Effect<A, E | Fault, R | VmTransport> {
  return Effect.scoped(Effect.gen(function* () {
    const initialOk = yield* bumpSlidingLeaseOverSsh(host, sshUser, minRemainingSeconds, connectTimeoutSeconds);
    if (!initialOk) {
      return yield* Effect.fail(new Fault({
        code: "VM_LEASE_INACTIVE",
        message: "Target Cloud VM does not have an active lease file; run `cursor-use vm up` before protected execution.",
        nextStep: "run-vm-up",
        details: { host },
      }));
    }
    const renewLoop = Effect.forever(
      Effect.sleep(intervalMs).pipe(
        Effect.andThen(Effect.ignore(bumpSlidingLeaseOverSsh(host, sshUser, minRemainingSeconds, connectTimeoutSeconds))),
      ),
    );
    const fiber = yield* Effect.forkScoped(renewLoop);
    return yield* body.pipe(Effect.ensuring(Fiber.interrupt(fiber)));
  }));
}

function resolveVmDefaults(config: UserConfig, overrides: {
  ttlSeconds?: number | undefined;
  sshUser?: string | undefined;
  tailscaleTag?: string | undefined;
  connectTimeoutSeconds?: number | undefined;
}) {
  const ttlSeconds = overrides.ttlSeconds ?? config.vm?.defaultTtlSeconds ?? 1800;
  const sshUser = overrides.sshUser ?? config.vm?.sshUser ?? "ubuntu";
  const tailscaleTag = overrides.tailscaleTag ?? config.vm?.tailscaleTag;
  const connectTimeoutSeconds = overrides.connectTimeoutSeconds ?? config.vm?.connectTimeoutSeconds ?? 8;
  assertInput(Number.isInteger(ttlSeconds) && ttlSeconds >= 60 && ttlSeconds <= 86400, "--ttl must be an integer between 60 and 86400 seconds.");
  validateSshUser(sshUser, "--ssh-user");
  if (tailscaleTag !== undefined) validateTailscaleTag(tailscaleTag, "--tailscale-tag");
  assertInput(Number.isInteger(connectTimeoutSeconds) && connectTimeoutSeconds >= 1 && connectTimeoutSeconds <= 30, "connectTimeoutSeconds must be between 1 and 30.");
  return { ttlSeconds, sshUser, tailscaleTag, connectTimeoutSeconds };
}

export type VmListOptions = {
  readonly tailscaleTag?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly all?: boolean | undefined;
  name?: string | undefined; labels?: ReadonlyArray<string> | undefined;
};
export function listVms(options: VmListOptions = {}) {
  return Effect.gen(function* () {
    const fn = options.name !== undefined ? yield* validateVmName(options.name) : undefined, fl = options.labels?.length ? yield* parseVmLabels(options.labels) : undefined;
    const config = yield* loadUserConfig();
    const { sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const transport = yield* VmTransport;
    const localHasRsync = yield* transport.hasLocalBinary("rsync");
    const store = yield* ReceiptStore;
    const receipts = [...aRecs(yield* store.list()).values()];
    const receiptByAgent = new Map<string, Receipt>();
    const receiptByHost = new Map<string, Receipt>();
    for (const r of receipts) {
      if (!receiptByAgent.has(r.agentId)) receiptByAgent.set(r.agentId, r);
      if (r.vm?.host && !receiptByHost.has(r.vm.host)) receiptByHost.set(r.vm.host, r);
    }

    const peers = yield* transport.tailscalePeers();
    const candidateMap = new Map<string, TailscalePeer>();
    if (tailscaleTag) {
      for (const peer of peers) {
        if (peer.tags.includes(tailscaleTag) && (options.all || peer.online)) {
          candidateMap.set(peer.ip, peer);
        }
      }
    } else {
      for (const r of receipts) {
        if (r.vm?.host && !candidateMap.has(r.vm.host)) {
          const matchedPeer = peers.find((p) => p.ip === r.vm!.host);
          if (matchedPeer && !options.all && !matchedPeer.online) continue;
          candidateMap.set(r.vm.host, matchedPeer ?? {
            ip: r.vm.host,
            hostName: r.vm.hostname ?? r.vm.host,
            online: true,
            tags: [],
          });
        }
      }
    }

    const probed: ReadonlyArray<DiscoveredVm> = yield* Effect.forEach([...candidateMap.values()], (peer): Effect.Effect<DiscoveredVm, Fault, ReceiptStore | VmTransport> => Effect.gen(function* () {
      if (!peer.online) {
        const cached = receiptByHost.get(peer.ip);
        return {
          host: peer.ip,
          hostName: peer.hostName,
          ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
          online: false,
          tags: peer.tags,
          sshReachable: false,
          sshUser,
          syncDriver: "artifacts" as const,
          leased: false,
          remainingSeconds: 0,
          ...(cached?.agentId ? { agentId: cached.agentId } : {}),
          ...(cached?.vm?.leaseRunId ? { runId: cached.vm.leaseRunId } : {}),
          ...(cached?.requestId ? { requestId: cached.requestId } : {}),
          ...(cached?.environmentName ? { environmentName: cached.environmentName } : {}),
        } satisfies DiscoveredVm;
      }
      const probe = yield* probePeerOverSsh(peer.ip, sshUser, connectTimeoutSeconds);
      const cachedByHost = receiptByHost.get(peer.ip);
      if (!probe.reachable) {
        return {
          host: peer.ip,
          hostName: peer.hostName,
          ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
          online: peer.online,
          tags: peer.tags,
          sshReachable: false,
          sshUser,
          syncDriver: "artifacts" as const,
          leased: false,
          remainingSeconds: 0,
          ...(cachedByHost?.agentId ? { agentId: cachedByHost.agentId } : {}),
          ...(cachedByHost?.vm?.leaseRunId ? { runId: cachedByHost.vm.leaseRunId } : {}),
          ...(cachedByHost?.requestId ? { requestId: cachedByHost.requestId } : {}),
          ...(cachedByHost?.environmentName ? { environmentName: cachedByHost.environmentName } : {}),
        } satisfies DiscoveredVm;
      }
      const agentId = probe.lease?.agentId ?? cachedByHost?.agentId;
      const cachedByAgent = agentId ? receiptByAgent.get(agentId) : undefined;
      const cached = probe.lease?.agentId
        ? cachedByAgent
        : (cachedByAgent ?? cachedByHost);
      const remainingSeconds = probe.expiresAtEpoch !== undefined
        ? Math.max(0, probe.expiresAtEpoch - probe.nowEpoch)
        : 0;
      const leased = remainingSeconds > 0;
      const syncDriver: "rsync" | "scp" = localHasRsync && probe.remoteHasRsync ? "rsync" : "scp";
      if (agentId) {
        yield* Effect.ignore(store.recordVmByAgent(agentId, {
          host: peer.ip,
          hostname: probe.remoteHostname,
          sshUser,
          transport: "ssh",
          syncDriver,
          expiresAtEpoch: leased && probe.expiresAtEpoch !== undefined ? probe.expiresAtEpoch : 0,
          ...(probe.lease?.runId !== undefined
            ? { leaseRunId: probe.lease.runId }
            : !leased
              ? { leaseRunId: undefined }
              : {}),
          ...mrgId(cached?.vm, probe.lease, leased), ...(leased ? { idleSinceEpoch: undefined } : {}),
        }));
      }
      return {
        host: peer.ip,
        hostName: peer.hostName,
        ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
        online: peer.online,
        tags: peer.tags,
        sshReachable: true,
        sshUser,
        syncDriver,
        leased,
        ...(probe.expiresAtEpoch !== undefined ? {
          expiresAtEpoch: probe.expiresAtEpoch,
          expiresAt: new Date(probe.expiresAtEpoch * 1000).toISOString(),
        } : {}),
        remainingSeconds,
        ...(agentId ? { agentId } : {}),
        ...(probe.lease?.runId ?? cached?.vm?.leaseRunId ? { runId: probe.lease?.runId ?? cached?.vm?.leaseRunId } : {}),
        ...(probe.lease?.requestId ?? cached?.requestId ? { requestId: probe.lease?.requestId ?? cached?.requestId } : {}),
        ...(probe.lease?.environmentName ?? cached?.environmentName ? { environmentName: probe.lease?.environmentName ?? cached?.environmentName } : {}),
        ...(probe.lease?.target ?? cached?.target ? { target: probe.lease?.target ?? cached?.target } : {}),
        remoteHostname: probe.remoteHostname,
        ...mrgId(cached?.vm, probe.lease, leased),
      } satisfies DiscoveredVm;
    }), { concurrency: 6 });
    for (const v of probed) if (!v.sshReachable) Object.assign(v, mrgId((v.agentId ? receiptByAgent.get(v.agentId) : undefined)?.vm ?? receiptByHost.get(v.host)?.vm));
    const items = options.all ? probed : probed.filter((vm) => vm.online && (tailscaleTag !== undefined || vm.sshReachable));
    if (fn || fl) (items as DiscoveredVm[]).splice(0, items.length, ...items.filter((v) => (!fn || v.vmName === fn) && (!fl || Object.entries(fl).every(([k, val]) => v.labels?.[k] === val))));
    return {
      discoveryMode: tailscaleTag ? "tailscale-tag" : "local-receipt-cache",
      ...(tailscaleTag ? { tailscaleTag } : {}),
      onlineCount: items.filter((v) => v.online).length,
      leasedCount: items.filter((v) => v.leased).length,
      items,
      observedAt: new Date().toISOString(),
    };
  });
}

type ResolvedVmTarget = {
  readonly agentId?: string | undefined;
  readonly runId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly target?: string | undefined;
  readonly host?: string | undefined;
  readonly sshUser: string;
  readonly sshReachable: boolean;
  readonly syncDriver: "rsync" | "scp" | "artifacts";
  readonly leased: boolean;
  readonly expiresAtEpoch?: number | undefined;
  readonly remainingSeconds: number;
  readonly remoteHostname?: string | undefined;
} & VmIdent;

function isVerifiedTailscalePeerHost(
  peers: ReadonlyArray<TailscalePeer>,
  host: string,
  tailscaleTag?: string | undefined,
): boolean {
  return peers.some((p) => p.online && p.ip === host && (!tailscaleTag || p.tags.includes(tailscaleTag)));
}

function resolveTargetVm(selector: {
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
  name?: string | undefined;
}) {
  let byAg = new Map<string, Receipt>(), live: ReadonlyArray<DiscoveredVm> = [];
  return Effect.gen(function* () {
    const vn = selector.name !== undefined ? yield* validateVmName(selector.name) : undefined;
    yield* operations.validate(() => {
      assertInput(
        [vn, selector.agentId, selector.requestId].filter((x) => x !== undefined).length <= 1,
        "Specify at most one of --name, --agent-id, or --request-id.",
      );
      if (selector.agentId !== undefined) validateAgentId(selector.agentId);
      if (selector.requestId !== undefined) {
        assertInput(/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(selector.requestId), "Invalid --request-id.");
      }
    });

    const store = yield* ReceiptStore;
    const receipts = yield* store.list();
    const transport = yield* VmTransport;
    const peers = yield* transport.tailscalePeers();
    const discovered = yield* listVms({ tailscaleTag: selector.tailscaleTag, sshUser: selector.sshUser });
    byAg = aRecs(receipts); live = discovered.items; (receipts as Receipt[]).splice(0, receipts.length, ...byAg.values());
    if (vn !== undefined) {
      const on = live.filter((v) => v.online && v.vmName === vn), rs = on.length ? [] : [...byAg.values()].filter((r) => r.vm?.vmName === vn);
      if (on.length > 1 || rs.length > 1) return yield* Effect.fail(new Fault({ code: "AMBIGUOUS_VM_NAME", message: vn }));
      if (!on[0] && !rs[0]) return yield* Effect.fail(new Fault({ code: "VM_NOT_FOUND", message: vn, nextStep: "run-vm-up" }));
      const r = rs[0]!; return on[0] ? { ...on[0], sshUser: selector.sshUser } : { agentId: r.agentId, runId: r.vm?.leaseRunId, requestId: r.requestId, environmentName: r.environmentName, target: r.target, host: undefined, sshUser: selector.sshUser, sshReachable: false, syncDriver: "artifacts" as const, leased: false, remainingSeconds: 0, ...mrgId(r.vm, { vmName: vn }) };
    }

    if (selector.agentId !== undefined) {
      const byLive = discovered.items.find((vm) => vm.agentId === selector.agentId);
      if (byLive) {
        return {
          agentId: selector.agentId,
          runId: byLive.runId,
          requestId: byLive.requestId,
          environmentName: byLive.environmentName,
          target: byLive.target,
          host: byLive.host,
          sshUser: selector.sshUser,
          sshReachable: byLive.sshReachable,
          syncDriver: byLive.syncDriver,
          leased: byLive.leased,
          expiresAtEpoch: byLive.expiresAtEpoch,
          remainingSeconds: byLive.remainingSeconds,
          remoteHostname: byLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      const cached = receipts.find((r) => r.agentId === selector.agentId);
      if (cached?.vm?.host && isVerifiedTailscalePeerHost(peers, cached.vm.host, selector.tailscaleTag)) {
        const probe = yield* probePeerOverSsh(cached.vm.host, selector.sshUser, selector.connectTimeoutSeconds);
        if (
          probe.reachable
          && (probe.lease?.agentId === selector.agentId || (cached.requestId && probe.lease?.requestId === cached.requestId))
        ) {
          const localHasRsync = yield* transport.hasLocalBinary("rsync");
          const rem = probe.expiresAtEpoch !== undefined ? Math.max(0, probe.expiresAtEpoch - probe.nowEpoch) : 0;
          return {
            agentId: selector.agentId,
            runId: probe.lease?.runId ?? cached.vm?.leaseRunId,
            requestId: probe.lease?.requestId ?? cached.requestId,
            environmentName: cached.environmentName,
            target: cached.target,
            host: cached.vm.host,
            sshUser: selector.sshUser,
            sshReachable: true,
            syncDriver: localHasRsync && probe.remoteHasRsync ? "rsync" : "scp",
            leased: rem > 0,
            expiresAtEpoch: probe.expiresAtEpoch,
            remainingSeconds: rem,
            remoteHostname: probe.remoteHostname,
          } satisfies ResolvedVmTarget;
        }
      }
      return {
        agentId: selector.agentId,
        runId: cached?.vm?.leaseRunId,
        requestId: cached?.requestId,
        environmentName: cached?.environmentName,
        target: cached?.target,
        host: undefined,
        sshUser: selector.sshUser,
        sshReachable: false,
        syncDriver: "artifacts",
        leased: false,
        remainingSeconds: 0,
      } satisfies ResolvedVmTarget;
    }

    if (selector.requestId !== undefined) {
      const byLive = discovered.items.find((vm) => vm.requestId === selector.requestId);
      if (byLive) {
        return {
          agentId: byLive.agentId,
          runId: byLive.runId,
          requestId: selector.requestId,
          environmentName: byLive.environmentName,
          target: byLive.target,
          host: byLive.host,
          sshUser: selector.sshUser,
          sshReachable: byLive.sshReachable,
          syncDriver: byLive.syncDriver,
          leased: byLive.leased,
          expiresAtEpoch: byLive.expiresAtEpoch,
          remainingSeconds: byLive.remainingSeconds,
          remoteHostname: byLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      const localReceipt = yield* store.get(selector.requestId);
      const byAgentLive = discovered.items.find((vm) => vm.agentId === localReceipt.agentId);
      if (byAgentLive) {
        return {
          agentId: localReceipt.agentId,
          runId: byAgentLive.runId ?? localReceipt.vm?.leaseRunId,
          requestId: localReceipt.requestId,
          environmentName: localReceipt.environmentName,
          target: localReceipt.target,
          host: byAgentLive.host,
          sshUser: selector.sshUser,
          sshReachable: byAgentLive.sshReachable,
          syncDriver: byAgentLive.syncDriver,
          leased: byAgentLive.leased,
          expiresAtEpoch: byAgentLive.expiresAtEpoch,
          remainingSeconds: byAgentLive.remainingSeconds,
          remoteHostname: byAgentLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      if (localReceipt.vm?.host && isVerifiedTailscalePeerHost(peers, localReceipt.vm.host, selector.tailscaleTag)) {
        const probe = yield* probePeerOverSsh(localReceipt.vm.host, selector.sshUser, selector.connectTimeoutSeconds);
        if (
          probe.reachable
          && (probe.lease?.agentId === localReceipt.agentId || probe.lease?.requestId === localReceipt.requestId)
        ) {
          const localHasRsync = yield* transport.hasLocalBinary("rsync");
          const rem = probe.expiresAtEpoch !== undefined ? Math.max(0, probe.expiresAtEpoch - probe.nowEpoch) : 0;
          return {
            agentId: localReceipt.agentId,
            runId: probe.lease?.runId ?? localReceipt.vm?.leaseRunId,
            requestId: localReceipt.requestId,
            environmentName: localReceipt.environmentName,
            target: localReceipt.target,
            host: localReceipt.vm.host,
            sshUser: selector.sshUser,
            sshReachable: true,
            syncDriver: localHasRsync && probe.remoteHasRsync ? "rsync" : "scp",
            leased: rem > 0,
            expiresAtEpoch: probe.expiresAtEpoch,
            remainingSeconds: rem,
            remoteHostname: probe.remoteHostname,
          } satisfies ResolvedVmTarget;
        }
      }
      return {
        agentId: localReceipt.agentId,
        runId: localReceipt.vm?.leaseRunId,
        requestId: localReceipt.requestId,
        environmentName: localReceipt.environmentName,
        target: localReceipt.target,
        host: undefined,
        sshUser: selector.sshUser,
        sshReachable: false,
        syncDriver: "artifacts",
        leased: false,
        remainingSeconds: 0,
      } satisfies ResolvedVmTarget;
    }

    const onlineVms = discovered.items.filter((vm) => vm.online);
    if (onlineVms.length === 0) {
      return yield* Effect.fail(new Fault({
        code: "NOT_FOUND",
        message: "No online Cloud VM was discovered. Pass --agent-id/--request-id or start one with `cursor-use vm up`.",
        nextStep: "run-vm-up",
        details: { discoveryMode: discovered.discoveryMode, tailscaleTag: discovered.tailscaleTag },
      }));
    }
    if (onlineVms.length > 1) {
      return yield* Effect.fail(new Fault({
        code: "AMBIGUOUS_VM",
        message: `Found ${onlineVms.length} online Cloud VMs; pass --agent-id or --request-id explicitly.`,
        details: {
          candidates: onlineVms.map((v) => ({
            host: v.host,
            hostName: v.hostName,
            sshReachable: v.sshReachable,
            agentId: v.agentId,
            requestId: v.requestId,
            leased: v.leased,
            remainingSeconds: v.remainingSeconds,
          })),
        },
      }));
    }
    const sole = onlineVms[0]!;
    return {
      agentId: sole.agentId,
      runId: sole.runId,
      requestId: sole.requestId,
      environmentName: sole.environmentName,
      target: sole.target,
      host: sole.host,
      sshUser: selector.sshUser,
      sshReachable: sole.sshReachable,
      syncDriver: sole.syncDriver,
      leased: sole.leased,
      expiresAtEpoch: sole.expiresAtEpoch,
      remainingSeconds: sole.remainingSeconds,
      remoteHostname: sole.remoteHostname,
    } satisfies ResolvedVmTarget;
  }).pipe(Effect.map((t): ResolvedVmTarget => {
    const lv = live.find((v) => (t.host && v.host === t.host) || (t.agentId && v.agentId === t.agentId)) ?? (t.host ? pCache.get(t.host) : undefined), ag = t.agentId ? byAg.get(t.agentId) : undefined;
    return { ...t, environmentName: t.environmentName ?? ag?.environmentName, target: t.target ?? ag?.target, ...mrgId(ag?.vm, mrgId(lv, t as VmIdent, t.leased), t.leased), ...(t.leased ? { idleSinceEpoch: undefined } : {}) };
  }));
}

function waitForVmReady(options: {
  readonly agentId: string;
  readonly runId: string;
  readonly expectedNonce: string;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
  readonly timeoutSeconds: number;
  readonly preExistingHosts: ReadonlySet<string>;
  readonly minStartedAtEpoch: number;
}) {
  return Effect.scoped(Effect.gen(function* () {
    const api = yield* CursorApi;
    const transport = yield* VmTransport;
    const found = yield* Deferred.make<{
      readonly readyMeta?: VmLeaseMetadata | undefined;
      readonly host?: string | undefined;
    }, Fault>();

    const sseWatcher = api.events(`/v1/agents/${encodeURIComponent(options.agentId)}/runs/${encodeURIComponent(options.runId)}/stream`).pipe(
      Stream.runForEach((event) => Effect.gen(function* () {
        const marker = extractReadyMarkerFromValue(event.data);
        if (marker) {
          if (marker.nonce !== options.expectedNonce) return;
          if (marker.agentId && marker.agentId !== options.agentId) return;
          if (marker.requestId && options.requestId && marker.requestId !== options.requestId) return;
          const peers = yield* transport.tailscalePeers();
          let verifiedHost: string | undefined;
          if (marker.host && isVerifiedTailscalePeerHost(peers, marker.host, options.tailscaleTag)) {
            const probe = yield* probePeerOverSsh(marker.host, options.sshUser, options.connectTimeoutSeconds);
            if (
              probe.reachable
              && probe.expiresAtEpoch !== undefined
              && probe.expiresAtEpoch > probe.nowEpoch
              && probe.lease?.nonce === options.expectedNonce
            ) {
              verifiedHost = marker.host;
            }
          }
          yield* Deferred.succeed(found, { readyMeta: marker, host: verifiedHost });
          return;
        }
        if ((event.event === "status" || event.event === "result") && typeof event.data.status === "string") {
          const st = event.data.status;
          if (operations.terminalRunStatuses.has(st)) {
            yield* Deferred.fail(found, new Fault({
              code: "RUN_UNSUCCESSFUL",
              message: `VM lease run exited prematurely with status ${st}.`,
              details: { agentId: options.agentId, runId: options.runId, status: st },
            }));
          }
        }
      })),
      Effect.orElseSucceed(() => undefined),
    );

    const pollWatcher = Effect.gen(function* () {
      const deadline = (yield* Clock.currentTimeMillis) + options.timeoutSeconds * 1000;
      while ((yield* Clock.currentTimeMillis) < deadline) {
        const runRes = yield* Effect.result(operations.getRun(options.agentId, options.runId));
        if (runRes._tag === "Success") {
          const run = runRes.success;
          if (operations.terminalRunStatuses.has(run.status)) {
            yield* Deferred.fail(found, new Fault({
              code: "RUN_UNSUCCESSFUL",
              message: `VM lease run ended prematurely with ${run.status}.`,
              details: { agentId: options.agentId, runId: options.runId, run },
            }));
            return;
          }
        }
        const peers = yield* transport.tailscalePeers();
        const candidates = options.tailscaleTag
          ? peers.filter((p) => p.online && p.tags.includes(options.tailscaleTag!))
          : peers.filter((p) => p.online && !options.preExistingHosts.has(p.ip));
        for (const peer of candidates) {
          const probe = yield* probePeerOverSsh(peer.ip, options.sshUser, options.connectTimeoutSeconds);
          if (!probe.reachable || probe.expiresAtEpoch === undefined || probe.expiresAtEpoch <= probe.nowEpoch) continue;
          if (probe.lease?.nonce !== options.expectedNonce) continue;
          const matchesAgent = !probe.lease?.agentId || probe.lease.agentId === options.agentId;
          const matchesReq = !options.requestId || !probe.lease?.requestId || probe.lease.requestId === options.requestId;
          const freshForThisRun = probe.lease?.runId === options.runId
            || (probe.lease?.startedAtEpoch !== undefined && probe.lease.startedAtEpoch >= options.minStartedAtEpoch);
          if (matchesAgent && matchesReq && freshForThisRun) {
            yield* Deferred.succeed(found, { readyMeta: probe.lease, host: peer.ip });
            return;
          }
        }
        yield* Effect.sleep(2_000);
      }
    });

    const sseFiber = yield* Effect.forkScoped(sseWatcher);
    const pollFiber = yield* Effect.forkScoped(pollWatcher);
    const outcome = yield* Deferred.await(found).pipe(
      Effect.timeoutOrElse({
        duration: options.timeoutSeconds * 1000,
        orElse: () => Effect.fail(new Fault({
          code: "WAIT_TIMEOUT",
          message: "Timed out waiting for the Cloud VM lease handshake (CURSOR_USE_VM_READY). The remote run was not cancelled.",
          details: { agentId: options.agentId, runId: options.runId },
        })),
      }),
      Effect.ensuring(Fiber.interrupt(sseFiber)),
      Effect.ensuring(Fiber.interrupt(pollFiber)),
    );
    return outcome;
  }));
}

export type VmUpLaunchOptions = {
  readonly env?: string | undefined;
  readonly repo?: string | undefined;
  readonly ref?: string | undefined;
  readonly pr?: string | undefined;
  readonly repos?: ReadonlyArray<{ url: string; startingRef?: string | undefined; prUrl?: string | undefined }> | undefined;
  readonly scratch?: boolean | undefined;
  readonly model?: string | undefined;
  readonly modelParams?: ReadonlyArray<{ id: string; value: string }> | undefined;
  readonly name?: string | undefined;
  readonly autoPr?: boolean | undefined;
  readonly pushToRef?: boolean | undefined;
  readonly skipReviewerRequest?: boolean | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
  labels?: ReadonlyArray<string> | undefined;
};

function chooseVmDefaultModel(cliModel: string | undefined, config: UserConfig): string | undefined {
  if (cliModel !== undefined) return cliModel;
  if (config.modelRoles && Object.prototype.hasOwnProperty.call(config.modelRoles, "flash")) {
    return "@flash";
  }
  return undefined;
}

export function previewVmUp(options: VmUpLaunchOptions, config: UserConfig) {
  const hasTarget = [
    options.env !== undefined,
    options.repo !== undefined,
    options.repos !== undefined,
    options.pr !== undefined,
    options.scratch === true,
  ].some(Boolean);
  assertInput(hasTarget, "--dry-run on `vm up` requires a launch target (--env, --repo, --repos-file, --pr, or --scratch).");
  assertInput(options.agentId === undefined, "Do not combine --agent-id with a fresh VM launch target.");
  const { ttlSeconds, sshUser, tailscaleTag } = resolveVmDefaults(config, {
    ttlSeconds: options.ttlSeconds,
    sshUser: options.sshUser,
    tailscaleTag: options.tailscaleTag,
  });
  const targetSummary = options.env ?? options.pr ?? options.repo ?? (options.repos ? "multiple-repositories" : "scratch");
  const prompt = buildVmLeasePrompt({
    ttlSeconds,
    nonce: "00000000-0000-0000-0000-000000000000",
    requestId: options.requestId,
    environmentName: options.env,
    target: targetSummary,
    vmName: options.name, labels: options.labels?.length ? chkL(options.labels) : undefined,
  });
  const launchPreview = operations.previewLaunch({
    prompt,
    env: options.env,
    repo: options.repo,
    ref: options.ref,
    pr: options.pr,
    repos: options.repos,
    scratch: options.scratch,
    model: chooseVmDefaultModel(options.model, config),
    modelParams: options.modelParams,
    configModel: config.model,
    modelRoles: config.modelRoles,
    defaultThinkingLevel: config.defaultThinkingLevel,
    name: options.name ?? `vm-lease-${options.env ?? "cloud"}`,
    autoPr: options.autoPr,
    pushToRef: options.pushToRef,
    skipReviewerRequest: options.skipReviewerRequest,
    requestId: options.requestId,
  });
  return {
    ...launchPreview,
    vm: {
      mode: "launch",
      ttlSeconds,
      sshUser,
      ...(tailscaleTag ? { tailscaleTag } : {}),
      leaseExpiresPath: VM_LEASE_EXPIRES_PATH,
      leaseMetadataPath: VM_LEASE_JSON_PATH,
      ...nmL(options.name, chkL(options.labels)),
    },
  };
}

export function vmUp(options: VmUpLaunchOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const ctx = yield* UpRef, vn = options.name !== undefined ? yield* validateVmName(options.name) : undefined, pl = options.labels ? yield* parseVmLabels(options.labels) : undefined;
    if (options.dryRun) {
      return yield* operations.validate(() => previewVmUp(options, config));
    }
    const { ttlSeconds, sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, {
        ttlSeconds: options.ttlSeconds,
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
      }),
    );
    const timeoutSeconds = options.timeoutSeconds ?? 180;
    yield* operations.validate(() => {
      assertInput(Number.isInteger(timeoutSeconds) && timeoutSeconds >= 10 && timeoutSeconds <= 600, "--timeout must be between 10 and 600 seconds.");
    });

    const hasLaunchTarget = [
      options.env !== undefined,
      options.repo !== undefined,
      options.repos !== undefined,
      options.pr !== undefined,
      options.scratch === true,
    ].some(Boolean);

    const transport = yield* VmTransport;
    const store = yield* ReceiptStore;

    if (hasLaunchTarget) {
      yield* operations.validate(() => {
        assertInput(options.agentId === undefined, "Do not combine --agent-id with a fresh VM launch target.");
      });
      const rr = vn && options.requestId ? yield* Effect.option(store.get(options.requestId)) : undefined, rv = rr?._tag === "Some" ? rr.value : undefined;
      yield* cDup(vn, tailscaleTag, sshUser, rv?.agentId || undefined, rv?.vm?.host, options.requestId);
      ctx.ids = nmL(vn, pl);
      const prePeers = yield* transport.tailscalePeers();
      const preExistingHosts = new Set(prePeers.filter((p) => p.online).map((p) => p.ip));
      const minStartedAtEpoch = Math.floor(Date.now() / 1000) - 5;
      const leaseNonce = reqNonce(options.requestId) ?? randomUUID();
      const targetSummary = options.env ?? options.pr ?? options.repo ?? (options.repos ? "multiple-repositories" : "scratch");
      const prompt = buildVmLeasePrompt({
        ttlSeconds,
        nonce: leaseNonce,
        requestId: options.requestId,
        environmentName: options.env,
        target: targetSummary,
        vmName: vn, labels: pl,
      });
      const launched = yield* operations.launch({
        prompt,
        env: options.env,
        repo: options.repo,
        ref: options.ref,
        pr: options.pr,
        repos: options.repos,
        scratch: options.scratch,
        model: chooseVmDefaultModel(options.model, config),
        modelParams: options.modelParams,
        configModel: config.model,
        modelRoles: config.modelRoles,
        defaultThinkingLevel: config.defaultThinkingLevel,
        name: options.name ?? `vm-lease-${options.env ?? "cloud"}`,
        autoPr: options.autoPr,
        pushToRef: options.pushToRef,
        skipReviewerRequest: options.skipReviewerRequest,
        requestId: options.requestId,
      });
      const receipt = launched.receipt;
      const agentId = receipt.agentId;
      const runId = receipt.runId;
      if (!runId) {
        return yield* Effect.fail(new Fault({
          code: "OUTCOME_UNKNOWN",
          message: "VM launch receipt has no confirmed runId yet; reconcile before proceeding.",
          uncertain: true,
          details: { receipt },
        }));
      }

      // If this request-id was replayed, verify both an active run AND a live SSH lease before hot-extending!
      if ("replayed" in launched && launched.replayed && receipt.vm?.host && isVerifiedTailscalePeerHost(prePeers, receipt.vm.host, tailscaleTag)) {
        const replayRun = yield* Effect.result(operations.getRun(agentId, runId));
        const replayProbe = yield* probePeerOverSsh(receipt.vm.host, sshUser, connectTimeoutSeconds);
        const liveReplayLease = replayProbe.reachable
          && replayProbe.expiresAtEpoch !== undefined
          && replayProbe.expiresAtEpoch > replayProbe.nowEpoch
          && (replayProbe.lease?.agentId === agentId || replayProbe.lease?.requestId === receipt.requestId);
        if (replayRun._tag === "Success" && operations.activeRunStatuses.has(replayRun.success.status) && liveReplayLease) {
          ctx.ids = mrgId(receipt.vm, mrgId(replayProbe.lease, ctx.ids, true), true);
          const stampedReplay = yield* stampVmLeaseOverSsh({
            host: receipt.vm.host,
            sshUser,
            connectTimeoutSeconds,
            ttlSeconds,
            agentId,
            runId,
            requestId: receipt.requestId,
            environmentName: options.env ?? receipt.environmentName,
            target: receipt.target,
          });
          if (stampedReplay.reachable) {
            const vmRecord: ReceiptVm = {
              host: receipt.vm.host,
              hostname: stampedReplay.remoteHostname,
              sshUser,
              transport: "ssh",
              syncDriver: stampedReplay.syncDriver,
              expiresAtEpoch: stampedReplay.expiresAtEpoch,
              leaseRunId: runId,
            };
            yield* Effect.ignore(store.recordVmByAgent(agentId, vmRecord));
            return {
              mode: "extended" as const,
              replayed: true,
              tokensBurned: 0,
              agentId,
              runId,
              requestId: receipt.requestId,
              resolvedModel: receipt.resolvedModel,
              transport: "ssh" as const,
              syncDriver: stampedReplay.syncDriver,
              host: receipt.vm.host,
              hostname: stampedReplay.remoteHostname,
              sshUser,
              ttlSeconds,
              expiresAtEpoch: stampedReplay.expiresAtEpoch,
              expiresAt: new Date(stampedReplay.expiresAtEpoch * 1000).toISOString(),
              remainingSeconds: Math.max(0, stampedReplay.expiresAtEpoch - stampedReplay.nowEpoch),
            };
          }
        }
      }

      const ready = yield* waitForVmReady({
        agentId,
        runId,
        expectedNonce: leaseNonce,
        requestId: receipt.requestId,
        sshUser,
        tailscaleTag,
        connectTimeoutSeconds,
        timeoutSeconds,
        preExistingHosts,
        minStartedAtEpoch,
      });

      const latestPeers = yield* transport.tailscalePeers();
      const verifiedHost = ready.host && isVerifiedTailscalePeerHost(latestPeers, ready.host, tailscaleTag)
        ? ready.host
        : undefined;
      if (verifiedHost) {
        const stamped = yield* stampVmLeaseOverSsh({
          host: verifiedHost,
          sshUser,
          connectTimeoutSeconds,
          ttlSeconds,
          agentId,
          expectedNonce: leaseNonce,
          runId,
          requestId: receipt.requestId,
          environmentName: options.env ?? receipt.environmentName,
          target: targetSummary,
        });
        if (stamped.reachable) {
          const vmRecord: ReceiptVm = {
            host: verifiedHost,
            hostname: stamped.remoteHostname,
            sshUser,
            transport: "ssh",
            syncDriver: stamped.syncDriver,
            expiresAtEpoch: stamped.expiresAtEpoch,
            leaseRunId: runId,
          };
          yield* Effect.ignore(store.recordVmByAgent(agentId, vmRecord));
          return {
            mode: "launched" as const,
            replayed: Boolean("replayed" in launched && launched.replayed),
            agentId,
            runId,
            requestId: receipt.requestId,
            resolvedModel: receipt.resolvedModel,
            transport: "ssh" as const,
            syncDriver: stamped.syncDriver,
            host: verifiedHost,
            hostname: stamped.remoteHostname,
            sshUser,
            ttlSeconds,
            expiresAtEpoch: stamped.expiresAtEpoch,
            expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
            remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
          };
        }
      }

      const fallbackExpires = ready.readyMeta?.expiresAtEpoch ?? (Math.floor(Date.now() / 1000) + ttlSeconds);
      yield* Effect.ignore(store.recordVmByAgent(agentId, {
        ...(ready.readyMeta?.hostname ? { hostname: ready.readyMeta.hostname } : {}),
        sshUser,
        transport: "control-plane-only",
        syncDriver: "artifacts",
        expiresAtEpoch: fallbackExpires,
        leaseRunId: runId,
      }));
      return {
        mode: "launched" as const,
        replayed: Boolean("replayed" in launched && launched.replayed),
        agentId,
        runId,
        requestId: receipt.requestId,
        resolvedModel: receipt.resolvedModel,
        transport: "control-plane-only" as const,
        syncDriver: "artifacts" as const,
        ...(ready.readyMeta?.hostname ? { hostname: ready.readyMeta.hostname } : {}),
        sshUser,
        ttlSeconds,
        expiresAtEpoch: fallbackExpires,
        expiresAt: new Date(fallbackExpires * 1000).toISOString(),
        remainingSeconds: Math.max(0, fallbackExpires - Math.floor(Date.now() / 1000)),
      };
    }

    // Existing VM: hot-extend over SSH (0 tokens) or wake/re-lock via follow-up!
    const target = yield* resolveTargetVm({
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      tailscaleTag,
      connectTimeoutSeconds,
      ...(options.agentId !== undefined || options.requestId !== undefined ? {} : { name: vn }),
    });
    const en = vn ?? target.vmName, el = mrgL(target.labels, pl);
    ctx.ids = idOf({ vmName: en, labels: el, startedAtEpoch: target.startedAtEpoch });
    yield* cDup(en, tailscaleTag, sshUser, target.agentId, target.host);

    // Fast path: VM is SSH-reachable AND currently leased -> 0-token hot extension!
    if (target.sshReachable && target.host && target.leased) {
      const agentIdForStamp = target.agentId ?? "unknown";
      const stamped = yield* stampVmLeaseOverSsh({
        host: target.host,
        sshUser,
        connectTimeoutSeconds,
        ttlSeconds,
        agentId: agentIdForStamp,
        runId: target.runId,
        requestId: target.requestId,
        environmentName: target.environmentName,
        target: target.target,
      });
      if (stamped.reachable) {
        if (target.agentId) {
          yield* Effect.ignore(store.recordVmByAgent(target.agentId, {
            host: target.host,
            hostname: stamped.remoteHostname,
            sshUser,
            transport: "ssh",
            syncDriver: stamped.syncDriver,
            expiresAtEpoch: stamped.expiresAtEpoch,
            ...(target.runId ? { leaseRunId: target.runId } : {}),
          }));
        }
        return {
          mode: "extended" as const,
          tokensBurned: 0,
          ...(target.agentId ? { agentId: target.agentId } : {}),
          ...(target.runId ? { runId: target.runId } : {}),
          ...(target.requestId ? { requestId: target.requestId } : {}),
          transport: "ssh" as const,
          syncDriver: stamped.syncDriver,
          host: target.host,
          hostname: stamped.remoteHostname,
          sshUser,
          ttlSeconds,
          expiresAtEpoch: stamped.expiresAtEpoch,
          expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
          remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
        };
      }
    }

    // Slow path: VM is IDLE or frozen -> unarchive if needed and send 1 follow-up to wake & lock!
    if (!target.agentId) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: "Cannot wake an idle/unleased VM without a known agentId. Pass --agent-id explicitly.",
        details: { target },
      }));
    }
    const agent = yield* operations.getAgent(target.agentId);
    if (agent.status === "ARCHIVED") {
      yield* operations.unarchiveAgent(target.agentId);
    }
    if (agent.latestRunId) {
      const currentRun = yield* Effect.result(operations.getRun(agent.id, agent.latestRunId));
      if (currentRun._tag === "Success" && operations.activeRunStatuses.has(currentRun.success.status)) {
        return yield* Effect.fail(new Fault({
          code: "CONFLICT",
          providerCode: "agent_busy",
          message: "Agent has an active run without a live SSH lease file; cannot hot-extend without SSH or queue a follow-up while busy.",
          details: { agentId: target.agentId, runId: currentRun.success.id, status: currentRun.success.status },
        }));
      }
    }
    const prePeers = yield* transport.tailscalePeers();
    const preExistingHosts = new Set(prePeers.filter((p) => p.online && p.ip !== target.host).map((p) => p.ip));
    const minStartedAtEpoch = Math.floor(Date.now() / 1000) - 5;
    const wakeNonce = randomUUID();
    const wakePrompt = buildVmLeasePrompt({
      ttlSeconds,
      nonce: wakeNonce,
      requestId: target.requestId,
      agentId: target.agentId,
      environmentName: agent.env?.name ?? target.environmentName,
      target: target.target,
      vmName: en, labels: el,
    });
    const followed = yield* operations.followUp({
      agentId: target.agentId,
      prompt: wakePrompt,
      wait: true,
      timeoutSeconds,
      intervalSeconds: 3,
    });
    const runId = followed.receipt.runId;
    if (!runId) {
      return yield* Effect.fail(new Fault({
        code: "OUTCOME_UNKNOWN",
        message: "Wake follow-up receipt has no confirmed runId yet.",
        uncertain: true,
        details: { receipt: followed.receipt },
      }));
    }
    const ready = yield* waitForVmReady({
      agentId: target.agentId,
      runId,
      expectedNonce: wakeNonce,
      requestId: target.requestId ?? followed.receipt.requestId,
      sshUser,
      tailscaleTag,
      connectTimeoutSeconds,
      timeoutSeconds,
      preExistingHosts,
      minStartedAtEpoch,
    });
    const latestPeers = yield* transport.tailscalePeers();
    const verifiedWakeHost = ready.host && isVerifiedTailscalePeerHost(latestPeers, ready.host, tailscaleTag)
      ? ready.host
      : undefined;
    if (verifiedWakeHost) {
      const stamped = yield* stampVmLeaseOverSsh({
        host: verifiedWakeHost,
        sshUser,
        connectTimeoutSeconds,
        ttlSeconds,
        agentId: target.agentId,
        expectedNonce: wakeNonce,
        runId,
        requestId: target.requestId ?? followed.receipt.requestId,
        environmentName: agent.env?.name ?? target.environmentName,
        target: target.target,
      });
      if (stamped.reachable) {
        yield* Effect.ignore(store.recordVmByAgent(target.agentId, {
          host: verifiedWakeHost,
          hostname: stamped.remoteHostname,
          sshUser,
          transport: "ssh",
          syncDriver: stamped.syncDriver,
          expiresAtEpoch: stamped.expiresAtEpoch,
          leaseRunId: runId,
        }));
        return {
          mode: "woken" as const,
          agentId: target.agentId,
          runId,
          requestId: target.requestId ?? followed.receipt.requestId,
          transport: "ssh" as const,
          syncDriver: stamped.syncDriver,
          host: verifiedWakeHost,
          hostname: stamped.remoteHostname,
          sshUser,
          ttlSeconds,
          expiresAtEpoch: stamped.expiresAtEpoch,
          expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
          remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
        };
      }
    }
    const fallbackExpires = ready.readyMeta?.expiresAtEpoch ?? (Math.floor(Date.now() / 1000) + ttlSeconds);
    return {
      mode: "woken" as const,
      agentId: target.agentId,
      runId,
      requestId: target.requestId ?? followed.receipt.requestId,
      transport: "control-plane-only" as const,
      syncDriver: "artifacts" as const,
      sshUser,
      ttlSeconds,
      expiresAtEpoch: fallbackExpires,
      expiresAt: new Date(fallbackExpires * 1000).toISOString(),
      remainingSeconds: Math.max(0, fallbackExpires - Math.floor(Date.now() / 1000)),
    };
  }).pipe(Effect.flatMap((res) => Effect.gen(function* () {
    if ("dryRun" in res) return res;
    const { ids } = yield* UpRef, aid = "agentId" in res && typeof res.agentId === "string" ? res.agentId : undefined;
    if (aid) yield* Effect.ignore((yield* ReceiptStore).recordVmByAgent(aid, { ...idOf({ ...ids, startedAtEpoch: ids.startedAtEpoch ?? (res.expiresAtEpoch - res.ttlSeconds) }), idleSinceEpoch: undefined }));
    return { ...res, ...nmL(ids.vmName, ids.labels) };
  })), Effect.provideServiceEffect(UpRef, Effect.sync(() => ({ ids: {} }))));
}
function ensureSshTargetReady(selector: {
  name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
}) {
  return Effect.gen(function* () {
    const resolved = yield* resolveTargetVm(selector);
    if (resolved.sshReachable && resolved.host && resolved.leased) {
      return { target: resolved, woken: false };
    }
    if (resolved.agentId && process.env.CURSOR_API_KEY) {
      const agentRes = yield* Effect.result(operations.getAgent(resolved.agentId));
      if (agentRes._tag === "Success" && agentRes.success.latestRunId) {
        const runRes = yield* Effect.result(operations.getRun(resolved.agentId, agentRes.success.latestRunId));
        if (runRes._tag === "Success" && operations.activeRunStatuses.has(runRes.success.status)) {
          return { target: resolved, woken: false };
        }
      }
      const woken = yield* vmUp({
        agentId: resolved.agentId,
        sshUser: selector.sshUser,
        tailscaleTag: selector.tailscaleTag,
      });
      if ("transport" in woken && woken.transport === "ssh" && "host" in woken && typeof woken.host === "string") {
        return {
          target: {
            ...resolved,
            runId: woken.runId,
            host: woken.host,
            sshReachable: true,
            syncDriver: woken.syncDriver,
            leased: true,
            expiresAtEpoch: woken.expiresAtEpoch,
            remainingSeconds: woken.remainingSeconds,
            remoteHostname: "hostname" in woken && typeof woken.hostname === "string" ? woken.hostname : undefined,
          } satisfies ResolvedVmTarget,
          woken: woken.mode === "woken",
        };
      }
    }
    return { target: resolved, woken: false };
  });
}

export type VmExecOptions = {
  name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly command?: string | undefined;
  readonly argv?: ReadonlyArray<string> | undefined;
  readonly cwd?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly raw?: boolean | undefined;
  readonly allowNonZero?: boolean | undefined;
  readonly release?: boolean | undefined;
};

export function vmExec(options: VmExecOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const { sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const timeoutSeconds = options.timeoutSeconds ?? 600;
    const shellExpr = yield* operations.validate(() => {
      const hasCmd = options.command !== undefined && options.command.trim().length > 0;
      const hasArgv = options.argv !== undefined && options.argv.length > 0;
      assertInput(hasCmd !== hasArgv, "Provide either `-- <cmd...>` positional arguments or `--command <shell-cmd>`, not both.");
      assertInput(Number.isInteger(timeoutSeconds) && timeoutSeconds >= 1 && timeoutSeconds <= 3600, "--timeout must be between 1 and 3600 seconds.");
      if (options.cwd !== undefined) {
        assertInput(options.cwd.length > 0 && !/[\0\r\n]/.test(options.cwd), "Invalid --cwd path.");
      }
      const baseExpr = hasCmd ? options.command! : options.argv!.map(shellQuote).join(" ");
      return options.cwd ? `cd -- ${shellQuote(options.cwd)} && ${baseExpr}` : baseExpr;
    });

    const { target, woken } = yield* ensureSshTargetReady({
      name: options.name,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      tailscaleTag,
      connectTimeoutSeconds,
    });
    if (!target.sshReachable || !target.host) {
      return yield* Effect.fail(new Fault({
        code: "VM_SSH_UNREACHABLE",
        message: "Target Cloud VM is not reachable over Tailscale SSH. Verify Tailscale SSH connectivity or use `cursor-use agents follow-up`.",
        nextStep: "check-tailscale-ssh",
        details: { agentId: target.agentId, requestId: target.requestId, host: target.host },
      }));
    }
    const host = target.host;
    const transport = yield* VmTransport;
    const startMs = yield* Clock.currentTimeMillis;
    const execResult = yield* withSlidingLeaseRenewal(
      host,
      sshUser,
      connectTimeoutSeconds,
      transport.sshExec({
        host,
        user: sshUser,
        remoteCommand: `bash -lc ${shellQuote(shellExpr)}`,
        connectTimeoutSeconds,
        timeoutSeconds,
        streamRaw: options.raw,
      }),
    );
    const durationMs = Math.max(0, (yield* Clock.currentTimeMillis) - startMs);

    let released = false;
    if (options.release) {
      const rmRes = yield* Effect.result(transport.sshExec({
        host,
        user: sshUser,
        remoteCommand: iCmd(target, sshUser),
        connectTimeoutSeconds,
        timeoutSeconds: 10,
      }));
      released = rmRes._tag === "Success" && rmRes.success.exitCode === 0;
      if (released && rmRes._tag === "Success") yield* recIdle(yield* ReceiptStore, target, rmRes.success.stdout);
    }

    const payload = {
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.runId ? { runId: target.runId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host,
      sshUser,
      exitCode: execResult.exitCode,
      stdout: execResult.stdout,
      stderr: execResult.stderr,
      durationMs,
      woken,
      ...(!woken ? { tokensBurned: 0 } : {}),
      released,
    };

    if (execResult.exitCode !== 0 && !options.allowNonZero) {
      return yield* Effect.fail(new Fault({
        code: "VM_COMMAND_FAILED",
        message: `Remote command exited with code ${execResult.exitCode}.`,
        details: payload,
      }));
    }
    return payload;
  });
}

export type VmSyncOptions = {
  name?: string | undefined;
  readonly direction: "push" | "pull";
  readonly source: string;
  readonly destination: string;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly deleteExtraneous?: boolean | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
};

export function vmSync(options: VmSyncOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const { sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const localPath = yield* operations.validate(() =>
      normalizeLocalSyncOperand(options.direction === "push" ? options.source : options.destination),
    );
    const remotePath = yield* operations.validate(() =>
      validateRemoteSyncPath(options.direction === "push" ? options.destination : options.source),
    );

    const startMs = yield* Clock.currentTimeMillis;
    const initialTarget = yield* resolveTargetVm({
      name: options.name,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      tailscaleTag,
      connectTimeoutSeconds,
    });

    if (options.direction === "pull" && (!initialTarget.sshReachable || !initialTarget.host) && initialTarget.agentId) {
      const normalizedArtifact = remotePath.startsWith("/opt/cursor/artifacts/")
        ? `artifacts/${remotePath.slice("/opt/cursor/artifacts/".length)}`
        : remotePath.startsWith("artifacts/")
          ? remotePath
          : undefined;
      if (normalizedArtifact && process.env.CURSOR_API_KEY) {
        const downloaded = yield* downloadArtifact(initialTarget.agentId, normalizedArtifact, resolve(localPath), options.artifactOptions ?? {});
        return {
          direction: "pull" as const,
          driver: "artifacts" as const,
          agentId: initialTarget.agentId,
          ...(initialTarget.requestId ? { requestId: initialTarget.requestId } : {}),
          source: remotePath,
          destination: downloaded.output,
          bytes: downloaded.bytes,
          sha256: downloaded.sha256,
          durationMs: Math.max(0, (yield* Clock.currentTimeMillis) - startMs),
        };
      }
    }

    const { target, woken } = initialTarget.sshReachable && initialTarget.host && initialTarget.leased
      ? { target: initialTarget, woken: false }
      : yield* ensureSshTargetReady({
          name: options.name,
          agentId: options.agentId,
          requestId: options.requestId,
          sshUser,
          tailscaleTag,
          connectTimeoutSeconds,
        });
    const transport = yield* VmTransport;

    if (!target.sshReachable || !target.host) {
      return yield* Effect.fail(new Fault({
        code: "VM_SSH_REQUIRED",
        message: options.direction === "push"
          ? "vm push requires Tailscale SSH connectivity to the target VM."
          : "Arbitrary path vm pull requires Tailscale SSH (without SSH, only /opt/cursor/artifacts/<file> can be pulled).",
        details: { direction: options.direction, agentId: target.agentId, requestId: target.requestId },
      }));
    }

    const host = target.host;
    const remoteSpec = `${sshUser}@${host}:${remotePath}`;
    const transferSrc = options.direction === "push" ? localPath : remoteSpec;
    const transferDst = options.direction === "push" ? remoteSpec : localPath;
    const driver = target.syncDriver === "rsync" ? "rsync" : "scp";

    const res = yield* withSlidingLeaseRenewal(
      host,
      sshUser,
      connectTimeoutSeconds,
      driver === "rsync"
        ? transport.rsyncTransfer({
            source: transferSrc,
            destination: transferDst,
            connectTimeoutSeconds,
            deleteExtraneous: options.deleteExtraneous,
          })
        : transport.scpTransfer({
            source: transferSrc,
            destination: transferDst,
            connectTimeoutSeconds,
          }),
    );
    if (res.exitCode !== 0) {
      return yield* Effect.fail(new Fault({
        code: "VM_SYNC_FAILED",
        message: `vm ${options.direction} via ${driver} failed with exit code ${res.exitCode}.`,
        details: {
          direction: options.direction,
          driver,
          host,
          exitCode: res.exitCode,
          stdout: res.stdout,
          stderr: res.stderr,
        },
      }));
    }
    return {
      direction: options.direction,
      driver,
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host,
      sshUser,
      source: options.source,
      destination: options.destination,
      durationMs: Math.max(0, (yield* Clock.currentTimeMillis) - startMs),
      woken,
      ...(!woken ? { tokensBurned: 0 } : {}),
    };
  });
}

export type VmSshOptions = {
  name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly printOnly?: boolean | undefined;
};

export function vmSsh(options: VmSshOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const { sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const transport = yield* VmTransport;
    const willRunInteractive = !options.printOnly && transport.isInteractiveTty();
    const { target } = willRunInteractive
      ? yield* ensureSshTargetReady({
          name: options.name,
          agentId: options.agentId,
          requestId: options.requestId,
          sshUser,
          tailscaleTag,
          connectTimeoutSeconds,
        })
      : {
          target: yield* resolveTargetVm({
            name: options.name,
            agentId: options.agentId,
            requestId: options.requestId,
            sshUser,
            tailscaleTag,
            connectTimeoutSeconds,
          }),
        };
    if (!target.sshReachable || !target.host) {
      return yield* Effect.fail(new Fault({
        code: "VM_SSH_UNREACHABLE",
        message: "Target Cloud VM is not reachable over Tailscale SSH.",
        details: { agentId: target.agentId, requestId: target.requestId, host: target.host },
      }));
    }
    const connectionInfo = {
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.runId ? { runId: target.runId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host: target.host,
      ...(target.remoteHostname ? { remoteHostname: target.remoteHostname } : {}),
      sshUser,
      target: `${sshUser}@${target.host}`,
      sshCommand: `ssh -o StrictHostKeyChecking=accept-new ${sshUser}@${target.host}`,
      leased: target.leased,
      remainingSeconds: target.remainingSeconds,
      ...(target.expiresAtEpoch !== undefined ? {
        expiresAtEpoch: target.expiresAtEpoch,
        expiresAt: new Date(target.expiresAtEpoch * 1000).toISOString(),
      } : {}),
    };
    if (!willRunInteractive) {
      return { ...connectionInfo, interactiveSessionRan: false };
    }
    const exitCode = yield* withSlidingLeaseRenewal(
      target.host,
      sshUser,
      connectTimeoutSeconds,
      transport.sshInteractive({ host: target.host, user: sshUser, connectTimeoutSeconds }),
    );
    return { ...connectionInfo, interactiveSessionRan: true, exitCode };
  });
}

export type VmDownOptions = {
  name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly pullArtifactsDir?: string | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
  readonly archive?: boolean | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly waitTimeoutSeconds?: number | undefined;
};

export function vmDown(options: VmDownOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const { sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const waitTimeoutSeconds = options.waitTimeoutSeconds ?? 35;
    const artifactsRoot = options.pullArtifactsDir !== undefined
      ? yield* operations.validate(() => prepareArtifactsRoot(options.pullArtifactsDir!))
      : undefined;
    yield* operations.validate(() => {
      assertInput(Number.isInteger(waitTimeoutSeconds) && waitTimeoutSeconds >= 5 && waitTimeoutSeconds <= 300, "--wait-timeout must be between 5 and 300 seconds.");
    });

    const target = yield* resolveTargetVm({
      name: options.name,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      tailscaleTag,
      connectTimeoutSeconds,
    });
    const hasApiKey = Boolean(process.env.CURSOR_API_KEY);
    if (artifactsRoot !== undefined && (!target.agentId || !hasApiKey)) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: "--pull-artifacts on `vm down` requires a known agentId and CURSOR_API_KEY.",
      }));
    }
    if (options.archive && (!target.agentId || !hasApiKey)) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: "--archive on `vm down` requires a known agentId and CURSOR_API_KEY.",
      }));
    }

    const transport = yield* VmTransport;
    const store = yield* ReceiptStore;

    let releaseMethod: "ssh-lease-file" | "api-cancel" | "already-idle" | undefined;
    if (target.host) {
      const rmRes = yield* Effect.result(transport.sshExec({
        host: target.host,
        user: sshUser,
        remoteCommand: iCmd(target, sshUser),
        connectTimeoutSeconds,
        timeoutSeconds: Math.max(connectTimeoutSeconds + 12, 20),
      }));
      if (rmRes._tag === "Success" && rmRes.success.exitCode === 0) {
        releaseMethod = "ssh-lease-file"; Object.assign(target, { leased: false, idleSinceEpoch: okE(Number(rmRes.success.stdout.trim())) || (!target.leased ? okE(target.idleSinceEpoch) : 0) });
      }
    }

    let terminalStatus: string | undefined;
    let usageSummary: unknown;
    const leaseRunId = target.runId;
    const downloadedArtifacts: Array<{ artifactPath: string } & DownloadReceipt> = [];

    if (target.agentId && hasApiKey) {
      yield* operations.getAgent(target.agentId);
      if (leaseRunId) {
        const initialRun = yield* operations.getRun(target.agentId, leaseRunId);
        if (operations.terminalRunStatuses.has(initialRun.status)) {
          terminalStatus = initialRun.status;
          releaseMethod = releaseMethod ?? "already-idle";
        } else {
          if (releaseMethod !== "ssh-lease-file") {
            yield* operations.cancelRun(target.agentId, leaseRunId);
            releaseMethod = "api-cancel";
          }
          const deadline = (yield* Clock.currentTimeMillis) + waitTimeoutSeconds * 1000;
          while ((yield* Clock.currentTimeMillis) < deadline) {
            const run = yield* operations.getRun(target.agentId, leaseRunId);
            if (operations.terminalRunStatuses.has(run.status)) {
              terminalStatus = run.status;
              break;
            }
            yield* Effect.sleep(2_000);
          }
          if (!terminalStatus) {
            yield* Effect.ignore(operations.cancelRun(target.agentId, leaseRunId));
            releaseMethod = "api-cancel";
            const cancelDeadline = (yield* Clock.currentTimeMillis) + 12_000;
            while ((yield* Clock.currentTimeMillis) < cancelDeadline) {
              const run = yield* operations.getRun(target.agentId, leaseRunId);
              if (operations.terminalRunStatuses.has(run.status)) {
                terminalStatus = run.status;
                break;
              }
              yield* Effect.sleep(2_000);
            }
          }
          if (!terminalStatus) {
            return yield* Effect.fail(new Fault({
              code: "WAIT_TIMEOUT",
              message: "Requested VM release/cancellation, but the cloud run did not reach a terminal status before deadline.",
              details: { agentId: target.agentId, runId: leaseRunId, releaseMethod },
            }));
          }
        }
        const summaryRes = artifactsRoot !== undefined
          ? { _tag: "Success" as const, success: yield* operations.agentResult(target.agentId, leaseRunId) }
          : yield* Effect.result(operations.agentResult(target.agentId, leaseRunId));
        if (summaryRes._tag === "Success") {
          usageSummary = summaryRes.success.usage;
          terminalStatus = terminalStatus ?? summaryRes.success.run.status;
          if (artifactsRoot !== undefined) {
            for (const item of summaryRes.success.artifacts.items) {
              const outputPath = yield* operations.validate(() => resolveSafeArtifactOutput(artifactsRoot, item.path));
              const dl = yield* downloadArtifact(target.agentId, item.path, outputPath, options.artifactOptions ?? {});
              downloadedArtifacts.push({
                artifactPath: dl.artifactPath,
                output: dl.output,
                bytes: dl.bytes,
                sha256: dl.sha256,
              });
            }
          }
        }
      } else {
        if (artifactsRoot !== undefined) {
          const listed = yield* operations.listArtifacts(target.agentId);
          for (const item of listed.items) {
            const outputPath = yield* operations.validate(() => resolveSafeArtifactOutput(artifactsRoot, item.path));
            const dl = yield* downloadArtifact(target.agentId, item.path, outputPath, options.artifactOptions ?? {});
            downloadedArtifacts.push({
              artifactPath: dl.artifactPath,
              output: dl.output,
              bytes: dl.bytes,
              sha256: dl.sha256,
            });
          }
        }
        if ((target.sshReachable && !target.leased) || !target.host) {
          releaseMethod = releaseMethod ?? "already-idle";
        }
      }
    }

    if (!releaseMethod) {
      return yield* Effect.fail(new Fault({
        code: "VM_RELEASE_UNCONFIRMED",
        message: "Unable to release VM lease over SSH and CURSOR_API_KEY is not available to cancel via API.",
        details: { agentId: target.agentId, requestId: target.requestId, host: target.host },
      }));
    }

    let archived = false;
    if (options.archive) {
      yield* operations.archiveAgent(target.agentId!);
      archived = true;
    }
    if (target.agentId) yield* recIdle(store, target);
    return {
      released: true,
      releaseMethod,
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(leaseRunId ? { runId: leaseRunId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      ...(target.host ? { host: target.host } : {}),
      ...(terminalStatus ? { terminalStatus } : {}),
      ...(usageSummary !== undefined ? { usage: usageSummary } : {}),
      downloadedArtifacts,
      archived,
    };
  });
}
