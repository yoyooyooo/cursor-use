import { createHash, randomUUID } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, readFileSync, realpathSync, statSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve, sep } from "node:path";
import { Clock, Context, Deferred, Effect, Fiber, Layer, Option, Redacted, Semaphore, Stdio, Stream } from "effect";
import { currentEpochSeconds, currentIsoTimestamp, liveClockEpochSecondsSync } from "../../kernel/clock.ts";
import { ArtifactDownloader, downloadArtifact, prepareArtifactsRoot, resolveSafeArtifactOutput, type DownloadOptions, type DownloadReceipt } from "../artifacts/download.ts";
import { loadUserConfig, SSH_USER_RE, tryLoadUserConfigSync, validateSshUser, validateTailscaleTag, type UserConfig } from "../../platform/config.ts";
import { resolveEnvironmentCapabilities } from "../env/environments.ts";
import { CursorApi } from "../../platform/cursor-api.ts";
import { hasConfiguredCursorApiKey, readCursorUseEnvSync } from "../../platform/env-config.ts";
import { assertInput, Fault, type SecretInput, unwrapSecret, validateAgentId } from "../../kernel/errors.ts";
import * as operations from "../agents/operations.ts";
import { resolveIdGen } from "../../platform/id-gen.ts";
import { ReceiptStore, type Receipt, type ReceiptVm, type VmPin } from "../../platform/receipts.ts";
import { defaultStateDir } from "../../platform/quota.ts";
import { runInteractiveCommand, runScopedCommand } from "../../platform/subprocess.ts";
import {
  assertDelegatedLinuxMaster,
  buildDelegationEndpointHealScript,
  buildPoolDelegationInjectScript,
  isDelegationProxyEnvActive,
  isReverseBridgeHealthyEffect,
  readReverseBridgeMetadata,
  resolvePoolDelegationStore,
  startReversePoolBridge,
  stopReversePoolBridge,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
  type ValidatedDelegationSpec,
} from "../bridge/delegation.ts";
import { emitLifecycleEventBestEffort } from "../../platform/trace.ts";

export const VM_LEASE_JSON_PATH = "/tmp/cursor-use-lease.json";
export const VM_LEASE_EXPIRES_PATH = "/tmp/cursor-use-lease.expires";
export const VM_ARTIFACT_LEASE_PATH = "/opt/cursor/artifacts/cursor-use-lease.json";
export const VM_IDENTITY_JSON_PATH = "$HOME/.cursor-use-vm.json";
export const VM_PIN_LOCK_TMP_PATH = "/tmp/cursor-vm-pin.lock";
export const VM_PIN_LOCK_PERSIST_PATH = "$HOME/.cursor-use/pin.lock";

export const VM_HOT_IDLE_WINDOW_SECONDS = 900;
export const VM_MAX_RUN_HARD_TIMEOUT_SECONDS = 86_400;
export const VM_LEASE_EXPIRING_THRESHOLD_SECONDS = 600;
export const VM_FREEZE_IMMINENT_THRESHOLD_SECONDS = 300;
export const DEFAULT_ROLLOVER_JITTER_WINDOW_SECONDS = 2_700;
export const VM_PHANTOM_LEASE_CHECK_WINDOW_SECONDS = 1_800;
export const VM_DEAD_SSH_RUN_GRACE_SECONDS = 120;
export const VM_FOREGROUND_HOLD_TIMEOUT_MS = 84_600_000;
export const MAX_VM_EXEC_STDIN_BYTES = 16 * 1024 * 1024;
export const DEFAULT_VM_UP_TIMEOUT_SECONDS = 360;
export const MAX_VM_UP_TIMEOUT_SECONDS = 900;
export const STANDARD_VM_SSH_USERS = ["ubuntu", "lume"] as const;

export function computeRolloverJitterOffsetSeconds(
  agentId: string,
  baseRolloverAfterSeconds: number,
  maxJitterSeconds = DEFAULT_ROLLOVER_JITTER_WINDOW_SECONDS,
): number {
  if (baseRolloverAfterSeconds < 7_200 || maxJitterSeconds <= 0) return 0;
  const cap = Math.min(maxJitterSeconds, Math.floor(baseRolloverAfterSeconds / 4));
  if (cap <= 0) return 0;
  const digest = createHash("sha256").update(`rollover-jitter:${agentId}`).digest();
  return digest.readUInt32BE(0) % (cap + 1);
}

export type VmFreezeStage = "LOCKED" | "LEASE_EXPIRING" | "HOT_IDLE" | "FREEZE_IMMINENT";
export type VmFreezeConfidence = "low" | "medium" | "high" | "critical";

export type VmFreezePredictionInput = {
  readonly nowEpoch: number;
  readonly online: boolean;
  readonly sshReachable: boolean;
  readonly startedAtEpoch?: number | undefined;
  readonly leaseExpiresEpoch?: number | undefined;
  readonly leaseRemainingSeconds?: number | undefined;
  readonly idleSinceEpoch?: number | undefined;
  readonly pinned?: boolean | undefined;
};

export type VmFreezePrediction = {
  readonly runAgeSeconds?: number | undefined;
  readonly freezeStage: VmFreezeStage;
  readonly freezeConfidence: VmFreezeConfidence;
  readonly estimatedFreezeAt?: string | undefined;
  readonly estimatedFreezeInSeconds?: number | undefined;
};

export function computeVmFreezePrediction(input: VmFreezePredictionInput): VmFreezePrediction {
  const nowEpoch = input.nowEpoch;
  const startedAtEpoch = input.startedAtEpoch && input.startedAtEpoch > 0 ? input.startedAtEpoch : undefined;
  const runAgePart = startedAtEpoch !== undefined
    ? { runAgeSeconds: Math.max(0, Math.floor(nowEpoch - startedAtEpoch)) }
    : {};
  const hardCapEpoch = startedAtEpoch !== undefined
    ? startedAtEpoch + VM_MAX_RUN_HARD_TIMEOUT_SECONDS
    : undefined;

  const rawLeaseExpiresEpoch = input.leaseExpiresEpoch && input.leaseExpiresEpoch > 0
    ? input.leaseExpiresEpoch
    : (input.leaseRemainingSeconds && input.leaseRemainingSeconds > 0
        ? nowEpoch + input.leaseRemainingSeconds
        : undefined);

  const effectiveLockUntilEpoch = input.online && rawLeaseExpiresEpoch !== undefined && rawLeaseExpiresEpoch > nowEpoch
    ? (hardCapEpoch !== undefined ? Math.min(rawLeaseExpiresEpoch, hardCapEpoch) : rawLeaseExpiresEpoch)
    : undefined;
  const effectiveLockRemaining = effectiveLockUntilEpoch !== undefined
    ? Math.max(0, Math.floor(effectiveLockUntilEpoch - nowEpoch))
    : 0;

  if (effectiveLockRemaining > 0 && effectiveLockUntilEpoch !== undefined) {
    const estimatedFreezeAtEpoch = effectiveLockUntilEpoch + VM_HOT_IDLE_WINDOW_SECONDS;
    const estimatedFreezeInSeconds = effectiveLockRemaining + VM_HOT_IDLE_WINDOW_SECONDS;
    const isLocked = effectiveLockRemaining > VM_LEASE_EXPIRING_THRESHOLD_SECONDS;
    return {
      ...runAgePart,
      freezeStage: isLocked ? "LOCKED" : "LEASE_EXPIRING",
      freezeConfidence: isLocked ? "low" : "medium",
      estimatedFreezeAt: new Date(estimatedFreezeAtEpoch * 1000).toISOString(),
      estimatedFreezeInSeconds,
    };
  }

  if (!input.online) {
    return {
      ...runAgePart,
      freezeStage: "FREEZE_IMMINENT",
      freezeConfidence: "critical",
      estimatedFreezeInSeconds: 0,
    };
  }

  const idleAnchor = Math.max(
    input.idleSinceEpoch && input.idleSinceEpoch > 0 ? input.idleSinceEpoch : 0,
    rawLeaseExpiresEpoch !== undefined && rawLeaseExpiresEpoch <= nowEpoch ? rawLeaseExpiresEpoch : 0,
    hardCapEpoch !== undefined && hardCapEpoch <= nowEpoch ? hardCapEpoch : 0,
  );

  if (idleAnchor > 0) {
    const estimatedFreezeAtEpoch = idleAnchor + VM_HOT_IDLE_WINDOW_SECONDS;
    const estimatedFreezeInSeconds = Math.max(0, Math.floor(estimatedFreezeAtEpoch - nowEpoch));
    const isHotIdle = estimatedFreezeInSeconds > VM_FREEZE_IMMINENT_THRESHOLD_SECONDS;
    return {
      ...runAgePart,
      freezeStage: isHotIdle ? "HOT_IDLE" : "FREEZE_IMMINENT",
      freezeConfidence: isHotIdle ? "high" : "critical",
      estimatedFreezeAt: new Date(estimatedFreezeAtEpoch * 1000).toISOString(),
      estimatedFreezeInSeconds,
    };
  }

  const defaultFreezeAtEpoch = nowEpoch + VM_HOT_IDLE_WINDOW_SECONDS;
  return {
    ...runAgePart,
    freezeStage: "HOT_IDLE",
    freezeConfidence: "high",
    estimatedFreezeAt: new Date(defaultFreezeAtEpoch * 1000).toISOString(),
    estimatedFreezeInSeconds: VM_HOT_IDLE_WINDOW_SECONDS,
  };
}

type VmIdent = Pick<ReceiptVm, "vmName" | "labels" | "startedAtEpoch" | "startedAt" | "idleSinceEpoch">;

const VM_NAME_RE = /^[a-z0-9](?:[a-z0-9._-]{0,61}[a-z0-9])?$/;
const VM_LABEL_VALUE_RE = /^[A-Za-z0-9._:/@-]{1,128}$/;
const PERSIST_PATH_SH = 'PERSIST_JSON_PATH="${HOME:-/home/ubuntu}/.cursor-use-vm.json"';
const REMOTE_PATH_SH = 'PATH="${PATH:-/usr/bin:/bin:/usr/sbin:/sbin}:/opt/homebrew/bin:/usr/local/bin:${HOME:-/tmp}/.local/bin:${HOME:-/tmp}/.bun/bin"; export PATH';
const ENSURE_ARTIFACTS_DIR_SH = 'mkdir -p /opt/cursor/artifacts 2>/dev/null || sudo -n install -d -m 0755 -o "$(id -u)" /opt/cursor/artifacts 2>/dev/null || true';

const invalidInput = (message: string) => new Fault({ code: "INVALID_INPUT", message });
const tryArg = <A>(f: () => A): Effect.Effect<A, Fault> =>
  Effect.try({ try: f, catch: (e) => (e instanceof Fault ? e : invalidInput("Invalid VM identity argument.")) });

const checkVmNameSync = (name: string): string => {
  if (typeof name !== "string" || !VM_NAME_RE.test(name)) {
    throw invalidInput(`Invalid VM name "${String(name)}". Expected 1-63 lowercase DNS-label characters [a-z0-9._-].`);
  }
  return name;
};

export const validateVmName = (name: string): Effect.Effect<string, Fault> =>
  tryArg(() => checkVmNameSync(name));

function checkVmLabelsSync(entries: ReadonlyArray<string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const entry of entries) {
    if (typeof entry !== "string" || !entry) throw invalidInput("VM label entry must be non-empty key=value.");
    for (const segment of entry.split(",")) {
      const eq = segment.indexOf("=");
      const key = eq > 0 ? segment.slice(0, eq) : "";
      const val = eq > 0 ? segment.slice(eq + 1) : "";
      if (!segment || eq <= 0 || !VM_NAME_RE.test(key) || !VM_LABEL_VALUE_RE.test(val)) {
        throw invalidInput(`Invalid VM label "${segment}". Expected key=value.`);
      }
      out[key] = val;
    }
  }
  return out;
}

export const parseVmLabels = (entries: ReadonlyArray<string>): Effect.Effect<Record<string, string>, Fault> =>
  tryArg(() => checkVmLabelsSync(entries));

const checkLabelMapSync = (map?: Readonly<Record<string, string>>) =>
  map && Object.keys(map).length > 0
    ? checkVmLabelsSync(Object.entries(map).map(([k, v]) => (typeof v === "string" && !v.includes(",") ? `${k}=${v}` : "!")))
    : undefined;

const optionalVmLabels = (entries?: ReadonlyArray<string>) =>
  entries && entries.length > 0
    ? Effect.map(parseVmLabels(entries), (m) => (Object.keys(m).length > 0 ? m : undefined))
    : Effect.succeed(undefined);

const mergeLabels = (a?: Readonly<Record<string, string>>, b?: Readonly<Record<string, string>>) => {
  const merged = { ...(a ?? {}), ...(b ?? {}) };
  return Object.keys(merged).length > 0 ? merged : undefined;
};

const nameAndLabels = (vmName?: string, labels?: Readonly<Record<string, string>>) => ({
  ...(vmName ? { vmName } : {}),
  ...(labels && Object.keys(labels).length > 0 ? { labels } : {}),
});

function extractVmIdent(raw?: Record<string, unknown>): VmIdent {
  if (!raw) return {};
  const labels: Record<string, string> = {};
  const startedAtEpoch = typeof raw.startedAtEpoch === "number" && Number.isFinite(raw.startedAtEpoch) && raw.startedAtEpoch > 0 && raw.startedAtEpoch <= 8_640_000_000_000
    ? Math.floor(raw.startedAtEpoch)
    : 0;
  const idleSinceEpoch = typeof raw.idleSinceEpoch === "number" && Number.isFinite(raw.idleSinceEpoch) && raw.idleSinceEpoch > 0 && raw.idleSinceEpoch <= 8_640_000_000_000
    ? Math.floor(raw.idleSinceEpoch)
    : 0;
  if (raw.labels && typeof raw.labels === "object" && !Array.isArray(raw.labels)) {
    for (const [k, v] of Object.entries(raw.labels as Record<string, unknown>)) {
      if (typeof v === "string" && VM_NAME_RE.test(k) && VM_LABEL_VALUE_RE.test(v)) {
        labels[k] = v;
      }
    }
  }
  const startedAt = startedAtEpoch
    ? new Date(startedAtEpoch * 1000).toISOString()
    : (typeof raw.startedAt === "string" && raw.startedAt.trim().length > 0 ? raw.startedAt : "");
  const validName = typeof raw.vmName === "string" && VM_NAME_RE.test(raw.vmName) ? raw.vmName : "";
  return {
    ...nameAndLabels(validName, labels),
    ...(startedAtEpoch ? { startedAtEpoch } : {}),
    ...(startedAt ? { startedAt } : {}),
    ...(idleSinceEpoch ? { idleSinceEpoch } : {}),
  };
}

const mergeVmIdent = (a?: VmIdent, b?: VmIdent, activeLease?: boolean): VmIdent =>
  extractVmIdent({
    vmName: b?.vmName ?? a?.vmName,
    labels: mergeLabels(a?.labels, b?.labels),
    startedAtEpoch: b?.startedAtEpoch ?? a?.startedAtEpoch,
    idleSinceEpoch: activeLease ? undefined : (b?.idleSinceEpoch ?? a?.idleSinceEpoch),
  });

function parseLeaseMetadataJson(raw: string): VmLeaseMetadata | undefined {
  try {
    const parsed = JSON.parse(raw.trim() || "{}") as Record<string, unknown>;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
    const ident = extractVmIdent(parsed);
    const cleaned: Record<string, unknown> = {};
    for (const key of ["nonce", "agentId", "runId", "requestId", "environmentName", "target", "host", "hostname", "user"]) {
      const val = parsed[key];
      if (typeof val === "string" && val.trim().length > 0) cleaned[key] = val;
    }
    if (typeof parsed.expiresAtEpoch === "number") cleaned.expiresAtEpoch = parsed.expiresAtEpoch;
    if (typeof parsed.ttlSeconds === "number") cleaned.ttlSeconds = parsed.ttlSeconds;
    return Object.keys(cleaned).length > 0 || Object.keys(ident).length > 0
      ? {
          version: typeof parsed.version === "number" ? parsed.version : 1,
          ...(cleaned as Omit<VmLeaseMetadata, "version">),
          ...ident,
        }
      : undefined;
  } catch {
    return undefined;
  }
}

const mergeProbedMetadata = (leaseJsonText: string, persistJsonText: string, activeLease: boolean): VmLeaseMetadata | undefined => {
  const leaseMeta = parseLeaseMetadataJson(leaseJsonText);
  const persistMeta = parseLeaseMetadataJson(persistJsonText);
  if (!persistMeta && !leaseMeta) return undefined;
  const base = { ...persistMeta, ...leaseMeta, version: 1, ...mergeVmIdent(persistMeta, leaseMeta, activeLease) };
  if (activeLease) {
    delete (base as { idleSinceEpoch?: number }).idleSinceEpoch;
  }
  return base;
};

export function activeReceiptsByAgent(receipts: ReadonlyArray<Receipt>): Map<string, Receipt> {
  const deleted = new Set(receipts.filter((r) => r.terminalStatus === "DELETED").map((r) => r.agentId));
  const byAgent = new Map<string, Receipt>();
  for (let i = receipts.length - 1; i >= 0; i--) {
    const r = receipts[i]!;
    if (r.state !== "submitted" || !r.agentId || deleted.has(r.agentId)) continue;
    const prev = byAgent.get(r.agentId);
    if (!prev) {
      byAgent.set(r.agentId, r);
      continue;
    }
    const mergedVm: ReceiptVm | undefined = prev.vm || r.vm
      ? {
          ...prev.vm,
          ...r.vm,
          ...(prev.vm?.labels || r.vm?.labels
            ? { labels: { ...(prev.vm?.labels ?? {}), ...(r.vm?.labels ?? {}) } }
            : {}),
        }
      : undefined;
    if (mergedVm && r.vm && "leaseRunId" in r.vm && r.vm.leaseRunId === undefined) {
      delete (mergedVm as { leaseRunId?: string }).leaseRunId;
    }
    if (mergedVm && r.vm && "idleSinceEpoch" in r.vm && r.vm.idleSinceEpoch === undefined) {
      delete (mergedVm as { idleSinceEpoch?: number }).idleSinceEpoch;
    }
    byAgent.set(r.agentId, {
      ...prev,
      ...r,
      ...(r.environmentName ?? prev.environmentName ? { environmentName: r.environmentName ?? prev.environmentName } : {}),
      ...(r.target ?? prev.target ? { target: r.target ?? prev.target } : {}),
      ...(mergedVm ? { vm: mergedVm } : {}),
    });
  }
  return byAgent;
}

const atomicWriteSh = (destExpr: string, valueExpr: string) => [
  `if [ -L ${destExpr} ]; then exit 4; fi`,
  `printf '%s\\n' "${valueExpr}" > ${destExpr}.tmp.$$`,
  `if [ -L ${destExpr} ]; then rm -f ${destExpr}.tmp.$$; exit 4; fi; mv -f ${destExpr}.tmp.$$ ${destExpr}`,
];

function buildIdleReleaseRemoteCommand(target: VmIdent & { readonly leased?: boolean | undefined } & Record<string, unknown>, sshUser: string): string {
  const { agentId, runId, requestId, environmentName, target: targetDesc, vmName, labels, host, startedAtEpoch: rawStarted, idleSinceEpoch: rawIdle, leased } = target;
  const startedAtEpoch = typeof rawStarted === "number" && Number.isFinite(rawStarted) && rawStarted > 0 && rawStarted <= 8_640_000_000_000 ? Math.floor(rawStarted) : undefined;
  const preservedIdle = leased === false && typeof rawIdle === "number" && Number.isFinite(rawIdle) && rawIdle > 0 && rawIdle <= 8_640_000_000_000 ? Math.floor(rawIdle) : undefined;
  const payloadB64 = Buffer.from(
    JSON.stringify({
      version: 1,
      ...(typeof agentId === "string" && agentId ? { agentId } : {}),
      ...(typeof runId === "string" && runId ? { runId } : {}),
      ...(typeof requestId === "string" && requestId ? { requestId } : {}),
      ...(typeof environmentName === "string" && environmentName ? { environmentName } : {}),
      ...(typeof targetDesc === "string" && targetDesc ? { target: targetDesc } : {}),
      ...nameAndLabels(vmName, labels),
      ...(typeof host === "string" && host ? { host } : {}),
      user: sshUser,
      ...(startedAtEpoch !== undefined ? { startedAtEpoch } : {}),
    }),
    "utf8",
  ).toString("base64");
  const script = [
    "set -eu; umask 077",
    `rm -f ${VM_LEASE_EXPIRES_PATH}; NOW=$(date +%s); IDLE=${preservedIdle ?? "$NOW"}; ${PERSIST_PATH_SH}`,
    `B=$(printf %s ${payloadB64} | base64 -d); J="\${B%\\}}${startedAtEpoch !== undefined ? "" : ',\\"startedAtEpoch\\":$NOW'},\\"idleSinceEpoch\\":$IDLE}"`,
    ...atomicWriteSh('"$PERSIST_JSON_PATH"', "$J"),
  ].join("\n");
  return `sh -c ${shellQuote(script)}`;
}

const UpRef = Context.Reference<{ ids: VmIdent }>("cursor-use/UpRef", {
  defaultValue: () => ({ ids: {} }),
});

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
  readonly pinned: boolean;
} & VmIdent & VmFreezePrediction;

type RawDiscoveredVm = Omit<DiscoveredVm, keyof VmFreezePrediction | "pinned">;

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
    readonly disableMux?: boolean | undefined;
    readonly stdin?: Uint8Array | undefined;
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
    readonly disableMux?: boolean | undefined;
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
    const stateBase = readCursorUseEnvSync().stateDir;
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

export function sshBaseArgs(
  connectTimeoutSeconds = 8,
  options: { readonly disableMux?: boolean | undefined } = {},
): string[] {
  return [
    "-o", "BatchMode=yes",
    "-o", "StrictHostKeyChecking=accept-new",
    "-o", "LogLevel=ERROR",
    "-o", `ConnectTimeout=${connectTimeoutSeconds}`,
    "-o", "ServerAliveInterval=5",
    "-o", "ServerAliveCountMax=2",
    ...(options.disableMux
      ? ["-o", "ControlMaster=no", "-o", "ControlPath=none"]
      : resolveSafeSshMuxArgs()),
  ];
}

export function resolveVmExecStdin(options: {
  readonly stdin?: boolean | Uint8Array | string | undefined;
  readonly stdinFile?: string | undefined;
  readonly isStdinTty?: boolean | undefined;
}): Effect.Effect<Uint8Array | undefined, Fault> {
  return Effect.gen(function* () {
    const hasStdin = options.stdin !== undefined && options.stdin !== false;
    const hasStdinFile = options.stdinFile !== undefined;
    yield* operations.validate(() => {
      assertInput(!(hasStdin && hasStdinFile), "Pass either --stdin or --stdin-file, not both.");
    });
    if (hasStdinFile) {
      const rawPath = options.stdinFile!;
      return yield* operations.validate(() => {
        assertInput(rawPath.trim().length > 0 && !rawPath.includes("\0"), "Invalid --stdin-file path.");
        const st = statSync(rawPath, { throwIfNoEntry: false });
        assertInput(Boolean(st && st.isFile()), `--stdin-file must reference an existing regular file: ${rawPath}`);
        assertInput(
          st!.size <= MAX_VM_EXEC_STDIN_BYTES,
          `--stdin-file exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
        );
        const buf = readFileSync(rawPath);
        assertInput(
          buf.byteLength <= MAX_VM_EXEC_STDIN_BYTES,
          `--stdin-file exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
        );
        return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
      });
    }
    if (!hasStdin) return undefined;
    if (typeof options.stdin === "string") {
      return yield* operations.validate(() => {
        const encoded = Buffer.from(options.stdin as string, "utf8");
        assertInput(
          encoded.byteLength <= MAX_VM_EXEC_STDIN_BYTES,
          `Standard input exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
        );
        return new Uint8Array(encoded.buffer, encoded.byteOffset, encoded.byteLength);
      });
    }
    if (options.stdin instanceof Uint8Array) {
      const bytes = options.stdin;
      return yield* operations.validate(() => {
        assertInput(
          bytes.byteLength <= MAX_VM_EXEC_STDIN_BYTES,
          `Standard input exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
        );
        return bytes;
      });
    }
    const stdinIsTty = options.isStdinTty ?? Boolean(process.stdin.isTTY);
    yield* operations.validate(() => {
      assertInput(!stdinIsTty, "--stdin requires piped or redirected standard input (stdin is a TTY).");
    });
    const stdioOpt = yield* Effect.serviceOption(Stdio.Stdio);
    if (Option.isSome(stdioOpt)) {
      const chunks: Array<Uint8Array> = [];
      let total = 0;
      yield* Stream.runForEach(stdioOpt.value.stdin, (chunk) =>
        Effect.suspend(() => {
          total += chunk.byteLength;
          if (total > MAX_VM_EXEC_STDIN_BYTES) {
            return Effect.fail(
              new Fault({
                code: "INVALID_INPUT",
                message: `Standard input exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
              }),
            );
          }
          chunks.push(chunk);
          return Effect.void;
        }),
      ).pipe(
        Effect.mapError((err) =>
          err instanceof Fault
            ? err
            : new Fault({ code: "INVALID_INPUT", message: "Failed to read standard input." }),
        ),
      );
      const merged = Buffer.concat(chunks, total);
      return new Uint8Array(merged.buffer, merged.byteOffset, merged.byteLength);
    }
    return yield* Effect.tryPromise({
      try: async () => {
        const chunks: Buffer[] = [];
        let total = 0;
        for await (const chunk of process.stdin) {
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          total += buf.byteLength;
          if (total > MAX_VM_EXEC_STDIN_BYTES) {
            throw new Fault({
              code: "INVALID_INPUT",
              message: `Standard input exceeds maximum allowed size (${MAX_VM_EXEC_STDIN_BYTES} bytes).`,
            });
          }
          chunks.push(buf);
        }
        const merged = Buffer.concat(chunks, total);
        return new Uint8Array(merged.buffer, merged.byteOffset, merged.byteLength);
      },
      catch: (err) => err instanceof Fault
        ? err
        : new Fault({ code: "INVALID_INPUT", message: "Failed to read standard input." }),
    });
  });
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
    tailscalePeers: () =>
      Effect.gen(function* () {
        if (!Bun.which("tailscale")) return [];
        const res = yield* runScopedCommand(["tailscale", "status", "--json"], { timeoutMs: 5_000 });
        if (res.exitCode !== 0) return [];
        return yield* Effect.try({
          try: () => parseTailscaleStatusJson(res.stdout),
          catch: () => [] as ReadonlyArray<TailscalePeer>,
        });
      }).pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<TailscalePeer>)),

    hasLocalBinary: (binary) => Effect.sync(() => Boolean(Bun.which(binary))),

    sshExec: ({
      host,
      user,
      remoteCommand,
      connectTimeoutSeconds = 4,
      timeoutSeconds = 600,
      streamRaw = false,
      disableMux = false,
      stdin,
    }) =>
      Effect.gen(function* () {
        yield* operations.validate(() => {
          validateVmHost(host);
          validateSshUser(user);
        });
        const stdinFlags = stdin === undefined ? ["-n"] : [];
        const muxArgs = resolveSafeSshMuxArgs();
        const tearDownStaleMux = muxArgs.length === 0
          ? Effect.void
          : runScopedCommand(["ssh", ...muxArgs, "-O", "exit", `${user}@${host}`], { timeoutMs: 1_500 }).pipe(Effect.ignore);
        const runSsh = (noMux: boolean) =>
          runScopedCommand(
            ["ssh", ...stdinFlags, ...sshBaseArgs(connectTimeoutSeconds, { disableMux: noMux }), `${user}@${host}`, remoteCommand],
            {
              timeoutMs: timeoutSeconds * 1000,
              streamRaw,
              stdin,
              errorCode: "VM_SSH_ERROR",
              errorMessage: "Failed to execute SSH command.",
            },
          );

        if (disableMux) {
          yield* tearDownStaleMux;
          return yield* runSsh(true);
        }
        const firstRes = yield* Effect.result(runSsh(false));
        if (firstRes._tag === "Failure") {
          if (muxArgs.length > 0 && firstRes.failure.code === "WAIT_TIMEOUT") {
            yield* tearDownStaleMux;
          }
          return yield* Effect.fail(firstRes.failure);
        }
        const first = firstRes.success;
        if (muxArgs.length > 0 && first.exitCode === 255 && /ControlSocket|mux_client|ControlPath/i.test(first.stderr)) {
          yield* tearDownStaleMux;
          return yield* runSsh(true);
        }
        return first;
      }),

    sshInteractive: ({ host, user, connectTimeoutSeconds = 5 }) =>
      Effect.gen(function* () {
        yield* operations.validate(() => {
          validateVmHost(host);
          validateSshUser(user);
        });
        return yield* runInteractiveCommand(
          [
            "ssh",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", `ConnectTimeout=${connectTimeoutSeconds}`,
            `${user}@${host}`,
          ],
          "VM_SSH_ERROR",
          "Interactive SSH session failed.",
        );
      }),

    rsyncTransfer: ({ source, destination, connectTimeoutSeconds = 8, deleteExtraneous = false, disableMux = false }) =>
      Effect.gen(function* () {
        if (disableMux) {
          const muxArgs = resolveSafeSshMuxArgs();
          const remoteMatch = [source, destination]
            .map((op) => op.match(/^([A-Za-z_][A-Za-z0-9._-]{0,63}@[A-Za-z0-9.:-]+):/))
            .find((m) => m !== null);
          if (muxArgs.length > 0 && remoteMatch?.[1]) {
            yield* runScopedCommand(["ssh", ...muxArgs, "-O", "exit", remoteMatch[1]], { timeoutMs: 1_500 }).pipe(
              Effect.ignore,
            );
          }
        }
        const rshCmd = yield* Effect.try({
          try: () => {
            const a = ["ssh", ...sshBaseArgs(connectTimeoutSeconds, { disableMux })];
            if (!a.every((x) => /^[A-Za-z0-9._/%:=-]+$/.test(x))) {
              throw new Error("Unsafe SSH transport option token for rsync -e.");
            }
            return a.join(" ");
          },
          catch: () => new Fault({ code: "VM_SYNC_ERROR", message: "rsync transfer failed." }),
        });
        return yield* runScopedCommand(
          [
            "rsync",
            "-az",
            "--partial",
            ...(deleteExtraneous ? ["--delete"] : []),
            "-e",
            rshCmd,
            "--",
            source,
            destination,
          ],
          {
            timeoutMs: 600_000,
            errorCode: "VM_SYNC_ERROR",
            errorMessage: "rsync transfer failed.",
          },
        );
      }),

    scpTransfer: ({ source, destination, connectTimeoutSeconds = 5 }) =>
      runScopedCommand(
        [
          "scp",
          "-r",
          "-p",
          ...sshBaseArgs(connectTimeoutSeconds),
          "--",
          source,
          destination,
        ],
        {
          timeoutMs: 600_000,
          errorCode: "VM_SYNC_ERROR",
          errorMessage: "scp transfer failed.",
        },
      ),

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
  readonly target?: string | undefined;
  readonly vmName?: string | undefined;
  readonly labels?: Readonly<Record<string, string>> | undefined;
}): string {
  assertInput(/^[A-Za-z0-9-]{8,128}$/.test(options.nonce), "Invalid VM lease nonce.");
  const validName = options.vmName !== undefined ? checkVmNameSync(options.vmName) : undefined;
  const validLabels = checkLabelMapSync(options.labels);
  const identJsonSuffix = `${validName ? `,"vmName":${JSON.stringify(validName)}` : ""}${validLabels ? `,"labels":${JSON.stringify(validLabels)}` : ""}`;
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
    REMOTE_PATH_SH,
    ENSURE_ARTIFACTS_DIR_SH,
    "TS_IP=''",
    "_ts_tries=0",
    "if command -v tailscale >/dev/null 2>&1; then",
    "  _ts_bounded() {",
    "    if command -v python3 >/dev/null 2>&1; then",
    "      python3 -c 'import subprocess,sys; p=subprocess.run(sys.argv[1:],stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,timeout=2); sys.stdout.buffer.write(p.stdout); sys.exit(p.returncode)' \"$@\" 2>/dev/null",
    "    else",
    "      \"$@\" 2>/dev/null",
    "    fi",
    "  }",
    "  for _ in $(seq 1 60); do",
    "    _ts_tries=$((_ts_tries + 1))",
    "    _ts_sock=''",
    "    for _cand_sock in /run/cursor-tailscale/tailscaled.sock /private/tmp/cursor-tailscale/tailscaled.sock /tmp/cursor-tailscale/tailscaled.sock /var/run/tailscaled.socket /var/run/tailscale/tailscaled.sock; do",
    "      if [ -S \"$_cand_sock\" ] || sudo -n test -S \"$_cand_sock\" 2>/dev/null; then _ts_sock=\"$_cand_sock\"; break; fi",
    "    done",
    "    if [ -n \"$_ts_sock\" ]; then",
    "      TS_IP=$(tailscale --socket=\"$_ts_sock\" ip -4 2>/dev/null | head -n1 || sudo -n tailscale --socket=\"$_ts_sock\" ip -4 2>/dev/null | head -n1 || true)",
    "      _ts_self=$(tailscale --socket=\"$_ts_sock\" status --peers=false --json 2>/dev/null || sudo -n tailscale --socket=\"$_ts_sock\" status --peers=false --json 2>/dev/null || true)",
    "    else",
      "      TS_IP=$(_ts_bounded tailscale ip -4 | head -n1 || true)",
      "      _ts_self=$(_ts_bounded tailscale status --peers=false --json || true)",
    "    fi",
    "    if [ -n \"$TS_IP\" ] && printf '%s' \"$_ts_self\" | grep -q '\"BackendState\": *\"Running\"' && printf '%s' \"$_ts_self\" | grep -q '\"Online\": *true'; then break; fi",
    "    TS_IP=''",
    "    if [ \"$_ts_tries\" = \"3\" ] || [ \"$_ts_tries\" = \"12\" ]; then",
    "      WAKE_HOOK=\"${CURSOR_USE_WAKE_HOOK:-${HOME:-/nonexistent}/.config/cursor-use/hooks/on-wake}\"",
    "      if [ -x \"$WAKE_HOOK\" ]; then \"$WAKE_HOOK\" >/dev/null 2>&1 || true; fi",
    "    fi",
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
    `umask 077; ${PERSIST_PATH_SH}`,
    ...(identJsonSuffix ? [`READY_JSON="\${READY_JSON%\\}}"${shellQuote(`${identJsonSuffix}}`)}`] : []),
    ...atomicWriteSh(VM_LEASE_JSON_PATH, "$READY_JSON"),
    ...atomicWriteSh('"$PERSIST_JSON_PATH"', "$READY_JSON"),
    `if [ -d /opt/cursor/artifacts ] && [ ! -L ${VM_ARTIFACT_LEASE_PATH} ]; then cp -f ${VM_LEASE_JSON_PATH} ${VM_ARTIFACT_LEASE_PATH} 2>/dev/null || true; fi`,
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

  const unifiedCmd = [
    initCmd,
    'if [ "${CURSOR_USE_SKIP_HOLD:-0}" = "1" ] || [ -z "$TS_IP" ]; then exit 0; fi',
    holdCmd,
  ].join("\n");

  const inlineFallbackHold = [
    `while [ -f ${VM_LEASE_EXPIRES_PATH} ]; do NOW=$(date +%s)`,
    `EXP=$(cat ${VM_LEASE_EXPIRES_PATH} 2>/dev/null || echo 0)`,
    'case "$EXP" in \'\'|*[!0-9]*) EXP=0 ;; esac',
    '[ "$NOW" -ge "$EXP" ] && break',
    "sleep 5",
    "done",
    `rm -f ${VM_LEASE_EXPIRES_PATH}`,
    'printf \'CURSOR_USE_VM_RELEASED %s\\n\' "$(date +%s)"',
  ].join("; ");

  return [
    `Run once via \`run_terminal_cmd\` (\`is_background: false\`, \`timeout: ${VM_FOREGROUND_HOLD_TIMEOUT_MS}\`). NEVER set \`is_background: true\` or run extra commands:`,
    "```bash",
    unifiedCmd,
    "```",
    `If it returns or hits \`TIMEOUT_BEHAVIOR_BACKGROUND\` while \`${VM_LEASE_EXPIRES_PATH}\` exists, re-run (\`is_background: false\`, \`timeout: ${VM_FOREGROUND_HOLD_TIMEOUT_MS}\`) to stay \`WAITING_FOR_BACKGROUND_WORK\`: \`${inlineFallbackHold}\`. Reply \`VM lease released.\` only after removal.`,
  ].join("\n\n");
}

function extractReadyMarkerFromValue(value: unknown): VmLeaseMetadata | undefined {
  if (typeof value === "string") {
    const match = value.match(/CURSOR_USE_VM_READY\s+(\{[^\r\n]+\})/);
    if (match?.[1]) {
      return parseLeaseMetadataJson(match[1]);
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
  REMOTE_PATH_SH,
  "NOW=$(date +%s)",
  "HOST_NAME=$(uname -n 2>/dev/null || hostname || echo vm)",
  "HAS_RSYNC=0; command -v rsync >/dev/null 2>&1 && HAS_RSYNC=1",
  `EXP=$(cat ${VM_LEASE_EXPIRES_PATH} 2>/dev/null || echo '')`,
  PERSIST_PATH_SH,
  "printf 'NOW=%s\\nHOST=%s\\nRSYNC=%s\\nEXP=%s\\n---JSON---\\n' \"$NOW\" \"$HOST_NAME\" \"$HAS_RSYNC\" \"$EXP\"",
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
  readonly authRejected?: boolean | undefined;
};

function sshExecIdempotentWithNoMuxRetry(
  transport: typeof VmTransport.Service,
  request: {
    readonly host: string;
    readonly user: string;
    readonly remoteCommand: string;
    readonly connectTimeoutSeconds: number;
    readonly initialTimeoutSeconds: number;
    readonly retryTimeoutSeconds: number;
  },
  terminalRemoteExitCodes: ReadonlyArray<number> = [],
) {
  return Effect.gen(function* () {
    const first = yield* Effect.result(transport.sshExec({
      host: request.host,
      user: request.user,
      remoteCommand: request.remoteCommand,
      connectTimeoutSeconds: request.connectTimeoutSeconds,
      timeoutSeconds: request.initialTimeoutSeconds,
    }));
    if (
      first._tag === "Success"
      && (first.success.exitCode === 0 || terminalRemoteExitCodes.includes(first.success.exitCode))
    ) {
      return first;
    }
    return yield* Effect.result(transport.sshExec({
      host: request.host,
      user: request.user,
      remoteCommand: request.remoteCommand,
      connectTimeoutSeconds: request.connectTimeoutSeconds,
      timeoutSeconds: request.retryTimeoutSeconds,
      disableMux: true,
    }));
  });
}

function probePeerOverSsh(host: string, sshUser: string, connectTimeoutSeconds: number) {
  return Effect.gen(function* () {
    const transport = yield* VmTransport;
    const res = yield* sshExecIdempotentWithNoMuxRetry(transport, {
      host,
      user: sshUser,
      remoteCommand: `sh -c ${shellQuote(PROBE_REMOTE_SCRIPT)}`,
      connectTimeoutSeconds,
      initialTimeoutSeconds: Math.max(connectTimeoutSeconds + 6, 10),
      retryTimeoutSeconds: Math.max(connectTimeoutSeconds + 10, 18),
    });
    if (res._tag === "Failure" || res.success.exitCode !== 0) {
      const authRejected = res._tag === "Success"
        && res.success.exitCode === 255
        && /Permission denied|look\s*up(?:\s+local)?\s+user|does not permit you to SSH as user|no such user|invalid user|unknown user|authentication failed/i.test(res.success.stderr);
      return { reachable: false as const, ...(authRejected ? { authRejected: true } : {}) } satisfies SshProbeResult;
    }
    const stdout = res.success.stdout;
    let headerText = stdout;
    let jsonText = "{}";
    let persistJsonText = "{}";
    if (stdout.includes("---JSON---\n")) {
      const sepIndex = stdout.indexOf("---JSON---\n");
      headerText = stdout.slice(0, sepIndex);
      const rest = stdout.slice(sepIndex + "---JSON---\n".length);
      const [leasePart = "{}", persistPart = "{}"] = rest.split("---CURSOR_USE_PERSIST_JSON---\n");
      jsonText = leasePart.trim() || "{}";
      persistJsonText = persistPart.trim() || "{}";
    } else if (stdout.includes("---CURSOR_USE_LEASE_JSON---\n")) {
      const [hdr = "", rest = "{}"] = stdout.split("---CURSOR_USE_LEASE_JSON---\n");
      const [leasePart = "{}", persistPart = "{}"] = rest.split("---CURSOR_USE_PERSIST_JSON---\n");
      headerText = hdr;
      jsonText = leasePart.trim() || "{}";
      persistJsonText = persistPart.trim() || "{}";
    }
    const kv = new Map<string, string>();
    for (const line of headerText.split("\n")) {
      const eq = line.indexOf("=");
      if (eq > 0) kv.set(line.slice(0, eq).trim(), line.slice(eq + 1).trim());
    }
    const fallbackNowEpoch = yield* currentEpochSeconds;
    const nowEpoch = Number(kv.get("NOW")) || fallbackNowEpoch;
    const remoteHostname = kv.get("HOST") || host;
    const remoteHasRsync = kv.get("RSYNC") === "1";
    const expRaw = kv.get("EXP") ?? "";
    const expNum = /^\d+$/.test(expRaw) ? Number(expRaw) : undefined;
    const lease = mergeProbedMetadata(jsonText, persistJsonText, expNum !== undefined && expNum > nowEpoch);
    const effectiveExpires = expNum;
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

const isSafeCandidateSshUser = (u?: string): u is string =>
  typeof u === "string" && SSH_USER_RE.test(u);

function buildCandidateSshUsers(
  baseUsers: ReadonlyArray<string>,
  preferredFirst?: ReadonlyArray<string | undefined>,
): string[] {
  const out: string[] = [];
  for (const cand of [...(preferredFirst ?? []), ...baseUsers]) {
    if (isSafeCandidateSshUser(cand) && !out.includes(cand)) out.push(cand);
  }
  return out.length > 0 ? out : ["ubuntu"];
}

function probePeerOverSshCandidates(
  host: string,
  candidateUsers: ReadonlyArray<string>,
  connectTimeoutSeconds: number,
  options: { readonly allowAuthRejectionFallback?: boolean | undefined } = {},
) {
  return Effect.gen(function* () {
    const initialCandidates = buildCandidateSshUsers(candidateUsers);
    let sawAuthRejection = false;
    for (const candUser of initialCandidates) {
      const probe = yield* probePeerOverSsh(host, candUser, connectTimeoutSeconds);
      if (probe.reachable) {
        return { ...probe, sshUser: candUser };
      }
      if (probe.authRejected) sawAuthRejection = true;
    }
    if (options.allowAuthRejectionFallback !== false && sawAuthRejection) {
      for (const stdUser of STANDARD_VM_SSH_USERS) {
        if (initialCandidates.includes(stdUser)) continue;
        const probe = yield* probePeerOverSsh(host, stdUser, connectTimeoutSeconds);
        if (probe.reachable) {
          return { ...probe, sshUser: stdUser };
        }
      }
    }
    return { reachable: false as const, sshUser: initialCandidates[0]! };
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
    const localHasRsync = yield* transport.hasLocalBinary("rsync");
    const { ids } = yield* UpRef;
    const preservedStartedAt = ids.startedAtEpoch && ids.startedAtEpoch > 0 ? Math.floor(ids.startedAtEpoch) : undefined;
    const payloadBase = {
      version: 1,
      ...nameAndLabels(ids.vmName, ids.labels),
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
      REMOTE_PATH_SH,
      ...(options.expectedNonce
        ? [`[ -f ${VM_LEASE_JSON_PATH} ] && grep -Fq '"nonce":"${options.expectedNonce}"' ${VM_LEASE_JSON_PATH} || exit 3`]
        : []),
      ENSURE_ARTIFACTS_DIR_SH,
      "NOW=$(date +%s)",
      `EXP=$((NOW + ${options.ttlSeconds}))`,
      `printf '%s\\n' "$EXP" > ${VM_LEASE_EXPIRES_PATH}.tmp`,
      `mv ${VM_LEASE_EXPIRES_PATH}.tmp ${VM_LEASE_EXPIRES_PATH}`,
      "HOST_NAME=$(uname -n 2>/dev/null || hostname || echo vm)",
      "HAS_RSYNC=0; command -v rsync >/dev/null 2>&1 && HAS_RSYNC=1",
      `BASE=$(printf %s ${payloadB64} | base64 -d)`,
      "CLEAN_HOST=$(printf '%s' \"$HOST_NAME\" | tr -cd 'A-Za-z0-9._-')",
      `umask 077; ${PERSIST_PATH_SH}; STAMP="\${BASE%\\}},\\"hostname\\":\\"$CLEAN_HOST\\",\\"startedAtEpoch\\":${preservedStartedAt ?? "$NOW"},\\"expiresAtEpoch\\":$EXP}"`,
      ...atomicWriteSh(VM_LEASE_JSON_PATH, "$STAMP"),
      ...atomicWriteSh('"$PERSIST_JSON_PATH"', "$STAMP"),
      `if [ -d /opt/cursor/artifacts ] && [ ! -L ${VM_ARTIFACT_LEASE_PATH} ]; then cp -f ${VM_LEASE_JSON_PATH} ${VM_ARTIFACT_LEASE_PATH} 2>/dev/null || true; fi`,
      "printf 'NOW=%s\\nEXP=%s\\nHOST=%s\\nRSYNC=%s\\n' \"$NOW\" \"$EXP\" \"$HOST_NAME\" \"$HAS_RSYNC\"",
    ].join("\n");
    const res = yield* sshExecIdempotentWithNoMuxRetry(
      transport,
      {
        host: options.host,
        user: options.sshUser,
        remoteCommand: `sh -c ${shellQuote(script)}`,
        connectTimeoutSeconds: options.connectTimeoutSeconds,
        initialTimeoutSeconds: Math.max(options.connectTimeoutSeconds + 8, 12),
        retryTimeoutSeconds: Math.max(options.connectTimeoutSeconds + 12, 20),
      },
      [3],
    );
    if (res._tag === "Failure" || res.success.exitCode !== 0) {
      return { reachable: false as const };
    }
    const kv = new Map<string, string>();
    for (const line of res.success.stdout.split("\n")) {
      const eq = line.indexOf("=");
      if (eq > 0) kv.set(line.slice(0, eq).trim(), line.slice(eq + 1).trim());
    }
    const fallbackNowEpoch = yield* currentEpochSeconds;
    const nowEpoch = Number(kv.get("NOW")) || fallbackNowEpoch;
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
    const res = yield* sshExecIdempotentWithNoMuxRetry(
      transport,
      {
        host,
        user: sshUser,
        remoteCommand: `sh -c ${shellQuote(script)}`,
        connectTimeoutSeconds,
        initialTimeoutSeconds: Math.max(connectTimeoutSeconds + 4, 8),
        retryTimeoutSeconds: Math.max(connectTimeoutSeconds + 6, 10),
      },
      [2],
    );
    return res._tag === "Success" && res.success.exitCode === 0;
  });
}

export function withSlidingLeaseRenewal<A, E, R>(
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

export function resolveVmDefaults(config: UserConfig, overrides: {
  ttlSeconds?: number | undefined;
  sshUser?: string | undefined;
  tailscaleTag?: string | undefined;
  connectTimeoutSeconds?: number | undefined;
}) {
  const explicitSshUser = overrides.sshUser !== undefined;
  const ttlSeconds = overrides.ttlSeconds ?? config.vm?.defaultTtlSeconds ?? 1800;
  const sshUser = overrides.sshUser ?? config.vm?.sshUser ?? config.vm?.sshUsers?.[0] ?? "ubuntu";
  const tailscaleTag = overrides.tailscaleTag ?? config.vm?.tailscaleTag;
  const connectTimeoutSeconds = overrides.connectTimeoutSeconds ?? config.vm?.connectTimeoutSeconds ?? 8;
  assertInput(Number.isInteger(ttlSeconds) && ttlSeconds >= 60 && ttlSeconds <= 86400, "--ttl must be an integer between 60 and 86400 seconds.");
  validateSshUser(sshUser, "--ssh-user");
  const sshUsers: ReadonlyArray<string> = explicitSshUser
    ? [sshUser]
    : config.vm?.sshUsers && config.vm.sshUsers.length > 0
      ? buildCandidateSshUsers(config.vm.sshUsers, [config.vm.sshUser])
      : config.vm?.sshUser
        ? [config.vm.sshUser]
        : [...STANDARD_VM_SSH_USERS];
  if (tailscaleTag !== undefined) validateTailscaleTag(tailscaleTag, "--tailscale-tag");
  assertInput(Number.isInteger(connectTimeoutSeconds) && connectTimeoutSeconds >= 1 && connectTimeoutSeconds <= 30, "connectTimeoutSeconds must be between 1 and 30.");
  return { ttlSeconds, sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds };
}

export type VmListOptions = {
  readonly tailscaleTag?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly all?: boolean | undefined;
  readonly name?: string | undefined;
  readonly environmentName?: string | undefined;
  readonly labels?: ReadonlyArray<string> | undefined;
  readonly connectTimeoutSeconds?: number | undefined;
  readonly host?: string | undefined;
  readonly concurrency?: number | undefined;
};

export const listVms = Effect.fn("vm.list")(function* (options: VmListOptions = {}) {
    const filterName = options.name !== undefined ? yield* validateVmName(options.name) : undefined;
    const filterEnv = options.environmentName?.trim() || undefined;
    const filterLabels = yield* optionalVmLabels(options.labels);
    const concurrency = options.concurrency ?? 12;
    const config = yield* loadUserConfig();
    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      assertInput(
        Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 32,
        "--concurrency on `vm list` must be an integer between 1 and 32.",
      );
      return resolveVmDefaults(config, {
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
        connectTimeoutSeconds: options.connectTimeoutSeconds,
      });
    });
    const transport = yield* VmTransport;
    const localHasRsync = yield* transport.hasLocalBinary("rsync");
    const store = yield* ReceiptStore;
    const receipts = yield* store.list();
    const receiptByAgent = activeReceiptsByAgent(receipts);
    const receiptByHost = new Map<string, Receipt>();
    for (const r of receiptByAgent.values()) {
      if (r.vm?.host && !receiptByHost.has(r.vm.host)) receiptByHost.set(r.vm.host, r);
    }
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

    if (options.host) {
      const matchedHostPeer = peers.find((p) => (options.all || p.online) && (p.ip === options.host || p.dnsName === options.host || p.hostName === options.host));
      if (matchedHostPeer && !candidateMap.has(matchedHostPeer.ip)) {
        candidateMap.set(matchedHostPeer.ip, matchedHostPeer);
      }
    }
    if (filterEnv) {
      for (const ip of [...candidateMap.keys()]) {
        const cached = receiptByHost.get(ip);
        const knownEnv = cached?.environmentName ?? cached?.target;
        if (knownEnv && knownEnv !== filterEnv) {
          candidateMap.delete(ip);
        }
      }
    }
    const activePins = yield* Effect.orElseSucceed(
      store.listPins({ activeOnly: true }),
      () => [] as ReadonlyArray<VmPin>,
    );
    const localNowEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000);
    const probedRaw: ReadonlyArray<RawDiscoveredVm> = yield* Effect.forEach([...candidateMap.values()], (peer): Effect.Effect<RawDiscoveredVm, Fault, ReceiptStore | VmTransport> => Effect.gen(function* () {
      if (!peer.online) {
        const cached = receiptByHost.get(peer.ip);
        return {
          host: peer.ip,
          hostName: peer.hostName,
          ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
          online: false,
          tags: peer.tags,
          sshReachable: false,
          sshUser: explicitSshUser ? sshUser : (cached?.vm?.sshUser ?? sshUser),
          syncDriver: "artifacts" as const,
          leased: false,
          remainingSeconds: 0,
          ...(cached?.agentId ? { agentId: cached.agentId } : {}),
          ...(cached?.vm?.leaseRunId ? { runId: cached.vm.leaseRunId } : {}),
          ...(cached?.requestId ? { requestId: cached.requestId } : {}),
          ...(cached?.environmentName ? { environmentName: cached.environmentName } : {}),
          ...mergeVmIdent(cached?.vm),
        } satisfies RawDiscoveredVm;
      }
      const cachedByHost = receiptByHost.get(peer.ip);
      const pinByHost = activePins.find((p) => p.host === peer.ip);
      const peerCandidateUsers = explicitSshUser
        ? [sshUser]
        : buildCandidateSshUsers(sshUsers, [pinByHost?.sshUser, cachedByHost?.vm?.sshUser]);
      const probe = yield* probePeerOverSshCandidates(peer.ip, peerCandidateUsers, connectTimeoutSeconds, {
        allowAuthRejectionFallback: !explicitSshUser,
      });
      if (!probe.reachable) {
        return {
          host: peer.ip,
          hostName: peer.hostName,
          ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
          online: peer.online,
          tags: peer.tags,
          sshReachable: false,
          sshUser: explicitSshUser ? sshUser : (cachedByHost?.vm?.sshUser ?? sshUser),
          syncDriver: "artifacts" as const,
          leased: false,
          remainingSeconds: 0,
          ...(cachedByHost?.agentId ? { agentId: cachedByHost.agentId } : {}),
          ...(cachedByHost?.vm?.leaseRunId ? { runId: cachedByHost.vm.leaseRunId } : {}),
          ...(cachedByHost?.requestId ? { requestId: cachedByHost.requestId } : {}),
          ...(cachedByHost?.environmentName ? { environmentName: cachedByHost.environmentName } : {}),
          ...mergeVmIdent(cachedByHost?.vm),
        } satisfies RawDiscoveredVm;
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
      const mergedIdent = mergeVmIdent(cached?.vm, probe.lease, leased);
      const effectiveSshUser = probe.sshUser;
      if (agentId) {
        yield* Effect.ignore(store.recordVmByAgent(agentId, {
          host: peer.ip,
          hostname: probe.remoteHostname,
          sshUser: effectiveSshUser,
          transport: "ssh",
          syncDriver,
          expiresAtEpoch: leased && probe.expiresAtEpoch !== undefined ? probe.expiresAtEpoch : 0,
          ...mergedIdent,
          ...(leased ? { idleSinceEpoch: undefined } : {}),
          ...(probe.lease?.runId !== undefined
            ? { leaseRunId: probe.lease.runId }
            : !leased
              ? { leaseRunId: undefined }
              : {}),
        }));
      }
      return {
        host: peer.ip,
        hostName: peer.hostName,
        ...(peer.dnsName ? { dnsName: peer.dnsName } : {}),
        online: peer.online,
        tags: peer.tags,
        sshReachable: true,
        sshUser: effectiveSshUser,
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
        ...mergedIdent,
      } satisfies RawDiscoveredVm;
    }), { concurrency });

    const probed: ReadonlyArray<DiscoveredVm> = probedRaw.map((rawVm) => {
      const pinned = activePins.some((pin) =>
        (rawVm.agentId !== undefined && pin.agentId === rawVm.agentId)
        || (rawVm.vmName !== undefined && pin.vmName === rawVm.vmName));
      const sampleNowEpoch = rawVm.leased && rawVm.expiresAtEpoch !== undefined
        ? rawVm.expiresAtEpoch - rawVm.remainingSeconds
        : localNowEpoch;
      const prediction = computeVmFreezePrediction({
        nowEpoch: sampleNowEpoch,
        online: rawVm.online,
        sshReachable: rawVm.sshReachable,
        startedAtEpoch: rawVm.startedAtEpoch,
        leaseExpiresEpoch: rawVm.expiresAtEpoch,
        leaseRemainingSeconds: rawVm.remainingSeconds,
        idleSinceEpoch: rawVm.idleSinceEpoch,
        pinned,
      });
      return {
        ...rawVm,
        ...prediction,
        pinned,
      };
    });

    const baseItems = options.all ? probed : probed.filter((vm) => vm.online && (tailscaleTag !== undefined || vm.sshReachable));
    const items = filterName || filterLabels
      ? baseItems.filter((v) =>
          (!filterName || v.vmName === filterName)
          && (!filterLabels || Object.entries(filterLabels).every(([k, val]) => v.labels?.[k] === val)))
      : baseItems;
    return {
      discoveryMode: tailscaleTag ? "tailscale-tag" : "local-receipt-cache",
      ...(tailscaleTag ? { tailscaleTag } : {}),
      onlineCount: items.filter((v) => v.online).length,
      leasedCount: items.filter((v) => v.leased).length,
      items,
      observedAt: yield* currentIsoTimestamp,
    };
});

export type ResolvedVmTarget = {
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

export function resolveTargetVm(selector: {
  readonly name?: string | undefined;
  readonly host?: string | undefined;
  readonly offOk?: boolean | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly sshUsers?: ReadonlyArray<string> | undefined;
  readonly explicitSshUser?: boolean | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
}) {
  let byAgent = new Map<string, Receipt>();
  let liveItems: ReadonlyArray<DiscoveredVm> = [];
  const pickUser = (discoveredOrCached?: string) =>
    selector.explicitSshUser ? selector.sshUser : (discoveredOrCached ?? selector.sshUser);
  const candidateUsersFor = (cachedUser?: string) =>
    selector.explicitSshUser
      ? [selector.sshUser]
      : buildCandidateSshUsers(selector.sshUsers ?? [selector.sshUser], [cachedUser]);
  return Effect.gen(function* () {
    const validName = selector.name !== undefined ? yield* validateVmName(selector.name) : undefined;
    const validHost = yield* operations.validate(() => {
      const selectorCount = [
        validName !== undefined,
        selector.agentId !== undefined,
        selector.requestId !== undefined,
        selector.host !== undefined,
      ].filter(Boolean).length;
      assertInput(
        selectorCount <= 1,
        "Specify at most one VM selector (--name, --agent-id, --request-id, or --host).",
      );
      if (selector.agentId !== undefined) validateAgentId(selector.agentId);
      if (selector.requestId !== undefined) {
        assertInput(/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(selector.requestId), "Invalid --request-id.");
      }
      return selector.host !== undefined ? validateVmHost(selector.host) : undefined;
    });

    const store = yield* ReceiptStore;
    const receipts = yield* store.list();
    const transport = yield* VmTransport;
    const peers = yield* transport.tailscalePeers();
    const discovered = yield* listVms({
      tailscaleTag: selector.tailscaleTag,
      ...(selector.explicitSshUser ? { sshUser: selector.sshUser } : {}),
      connectTimeoutSeconds: selector.connectTimeoutSeconds,
      host: validHost,
      all: validHost !== undefined,
    });
    byAgent = activeReceiptsByAgent(receipts);
    liveItems = discovered.items;
    if (validName !== undefined) {
      const onlineMatches = liveItems.filter((v) => v.online && v.vmName === validName);
      const receiptMatches = onlineMatches.length === 0
        ? [...byAgent.values()].filter((r) => r.vm?.vmName === validName)
        : [];
      const hit = onlineMatches[0] ?? receiptMatches[0];
      if (onlineMatches.length > 1 || receiptMatches.length > 1) {
        return yield* Effect.fail(new Fault({
          code: "AMBIGUOUS_VM_NAME",
          message: `Multiple Cloud VMs match name "${validName}". Disambiguate with --agent-id.`,
          details: { name: validName },
        }));
      }
      if (!hit) {
        return yield* Effect.fail(new Fault({
          code: "VM_NOT_FOUND",
          message: `No Cloud VM named "${validName}" was found.`,
          nextStep: "run-vm-up",
          details: { name: validName },
        }));
      }
      if (selector.agentId && hit.agentId && hit.agentId !== selector.agentId) {
        return yield* Effect.fail(invalidInput(`--name "${validName}" belongs to ${hit.agentId}, conflicting with --agent-id ${selector.agentId}.`));
      }
      if (onlineMatches[0]) {
        return { ...onlineMatches[0], sshUser: pickUser(onlineMatches[0].sshUser) } satisfies ResolvedVmTarget;
      }
      const r = receiptMatches[0]!;
      return {
        agentId: r.agentId,
        runId: r.vm?.leaseRunId,
        requestId: r.requestId,
        environmentName: r.environmentName,
        target: r.target,
        host: undefined,
        sshUser: pickUser(r.vm?.sshUser),
        sshReachable: false,
        syncDriver: "artifacts" as const,
        leased: false,
        remainingSeconds: 0,
        ...mergeVmIdent(r.vm, { vmName: validName }),
      } satisfies ResolvedVmTarget;
    }

    if (selector.agentId !== undefined) {
      const cached = byAgent.get(selector.agentId) ?? receipts.find((r) => r.agentId === selector.agentId);
      const byLive = discovered.items.find(
        (vm) =>
          vm.agentId === selector.agentId
          || Boolean(!vm.agentId && cached?.requestId && vm.requestId === cached.requestId),
      );
      if (byLive) {
        return {
          agentId: selector.agentId,
          runId: byLive.runId ?? cached?.vm?.leaseRunId ?? cached?.runId,
          requestId: byLive.requestId ?? cached?.requestId,
          environmentName: byLive.environmentName ?? cached?.environmentName,
          target: byLive.target ?? cached?.target,
          host: byLive.host,
          sshUser: pickUser(byLive.sshUser ?? cached?.vm?.sshUser),
          sshReachable: byLive.sshReachable,
          syncDriver: byLive.syncDriver,
          leased: byLive.leased,
          expiresAtEpoch: byLive.expiresAtEpoch,
          remainingSeconds: byLive.remainingSeconds,
          remoteHostname: byLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      if (cached?.vm?.host && isVerifiedTailscalePeerHost(peers, cached.vm.host, selector.tailscaleTag)) {
        const probe = yield* probePeerOverSshCandidates(
          cached.vm.host,
          candidateUsersFor(cached.vm.sshUser),
          selector.connectTimeoutSeconds,
          { allowAuthRejectionFallback: !selector.explicitSshUser },
        );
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
            sshUser: probe.sshUser,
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
        sshUser: pickUser(cached?.vm?.sshUser),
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
          sshUser: pickUser(byLive.sshUser),
          sshReachable: byLive.sshReachable,
          syncDriver: byLive.syncDriver,
          leased: byLive.leased,
          expiresAtEpoch: byLive.expiresAtEpoch,
          remainingSeconds: byLive.remainingSeconds,
          remoteHostname: byLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      const rawLocalReceipt = yield* store.get(selector.requestId);
      const mergedAgentReceipt = byAgent.get(rawLocalReceipt.agentId);
      const localReceipt: Receipt = mergedAgentReceipt ? { ...mergedAgentReceipt, ...rawLocalReceipt, ...(rawLocalReceipt.environmentName ?? mergedAgentReceipt.environmentName ? { environmentName: rawLocalReceipt.environmentName ?? mergedAgentReceipt.environmentName } : {}), ...(rawLocalReceipt.target ?? mergedAgentReceipt.target ? { target: rawLocalReceipt.target ?? mergedAgentReceipt.target } : {}), ...(rawLocalReceipt.vm ?? mergedAgentReceipt.vm ? { vm: { ...mergedAgentReceipt.vm, ...rawLocalReceipt.vm } } : {}) } : rawLocalReceipt;
      const byAgentLive = discovered.items.find((vm) => vm.agentId === localReceipt.agentId);
      if (byAgentLive) {
        return {
          agentId: localReceipt.agentId,
          runId: byAgentLive.runId ?? localReceipt.vm?.leaseRunId,
          requestId: localReceipt.requestId,
          environmentName: localReceipt.environmentName,
          target: localReceipt.target,
          host: byAgentLive.host,
          sshUser: pickUser(byAgentLive.sshUser ?? localReceipt.vm?.sshUser),
          sshReachable: byAgentLive.sshReachable,
          syncDriver: byAgentLive.syncDriver,
          leased: byAgentLive.leased,
          expiresAtEpoch: byAgentLive.expiresAtEpoch,
          remainingSeconds: byAgentLive.remainingSeconds,
          remoteHostname: byAgentLive.remoteHostname,
        } satisfies ResolvedVmTarget;
      }
      if (localReceipt.vm?.host && isVerifiedTailscalePeerHost(peers, localReceipt.vm.host, selector.tailscaleTag)) {
        const probe = yield* probePeerOverSshCandidates(
          localReceipt.vm.host,
          candidateUsersFor(localReceipt.vm.sshUser),
          selector.connectTimeoutSeconds,
          { allowAuthRejectionFallback: !selector.explicitSshUser },
        );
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
            sshUser: probe.sshUser,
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
        sshUser: pickUser(localReceipt.vm?.sshUser),
        sshReachable: false,
        syncDriver: "artifacts",
        leased: false,
        remainingSeconds: 0,
      } satisfies ResolvedVmTarget;
    }

    if (validHost !== undefined) {
      const liveMatch = discovered.items.find((v) => v.host === validHost || v.dnsName === validHost || v.hostName === validHost);
      if (liveMatch) {
        return { ...liveMatch, sshUser: pickUser(liveMatch.sshUser) } satisfies ResolvedVmTarget;
      }
      const receiptMatch = [...byAgent.values()].find((r) => r.vm?.host === validHost);
      if (receiptMatch) {
        return {
          agentId: receiptMatch.agentId,
          runId: receiptMatch.vm?.leaseRunId,
          requestId: receiptMatch.requestId,
          environmentName: receiptMatch.environmentName,
          target: receiptMatch.target,
          host: undefined,
          sshUser: pickUser(receiptMatch.vm?.sshUser),
          sshReachable: false,
          syncDriver: "artifacts" as const,
          leased: false,
          remainingSeconds: 0,
          ...mergeVmIdent(receiptMatch.vm),
        } satisfies ResolvedVmTarget;
      }
      return yield* Effect.fail(new Fault({
        code: "VM_NOT_FOUND",
        message: `No Cloud VM matching host "${validHost}" was found.`,
        nextStep: "run-vm-up",
        details: { host: validHost },
      }));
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
      sshUser: pickUser(sole.sshUser),
      sshReachable: sole.sshReachable,
      syncDriver: sole.syncDriver,
      leased: sole.leased,
      expiresAtEpoch: sole.expiresAtEpoch,
      remainingSeconds: sole.remainingSeconds,
      remoteHostname: sole.remoteHostname,
    } satisfies ResolvedVmTarget;
  }).pipe(
    Effect.map((target): ResolvedVmTarget => {
      const live = liveItems.find((v) => (target.host && v.host === target.host) || (target.agentId && v.agentId === target.agentId));
      return {
        ...target,
        ...mergeVmIdent(
          target.agentId ? byAgent.get(target.agentId)?.vm : undefined,
          mergeVmIdent(live, target as VmIdent, target.leased),
          target.leased,
        ),
      };
    }),
  );
}

function waitForVmReady(options: {
  readonly agentId: string;
  readonly runId: string;
  readonly expectedNonce: string;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly sshUsers?: ReadonlyArray<string> | undefined;
  readonly explicitSshUser?: boolean | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
  readonly timeoutSeconds: number;
  readonly preExistingHosts: ReadonlySet<string>;
  readonly minStartedAtEpoch: number;
}) {
  return Effect.scoped(Effect.gen(function* () {
    const api = yield* CursorApi;
    const transport = yield* VmTransport;
    const baseCandidates = options.explicitSshUser
      ? [options.sshUser]
      : buildCandidateSshUsers(options.sshUsers ?? [options.sshUser], [options.sshUser]);
    const found = yield* Deferred.make<{
      readonly readyMeta?: VmLeaseMetadata | undefined;
      readonly host?: string | undefined;
      readonly sshUser?: string | undefined;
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
          let verifiedSshUser: string | undefined = options.explicitSshUser
            ? options.sshUser
            : (isSafeCandidateSshUser(marker.user) ? marker.user : options.sshUser);
          if (marker.host && isVerifiedTailscalePeerHost(peers, marker.host, options.tailscaleTag)) {
            const markerCandidates = options.explicitSshUser
              ? [options.sshUser]
              : buildCandidateSshUsers(baseCandidates, [marker.user]);
            const probe = yield* probePeerOverSshCandidates(
              marker.host,
              markerCandidates,
              options.connectTimeoutSeconds,
              { allowAuthRejectionFallback: !options.explicitSshUser },
            );
            if (
              probe.reachable
              && probe.expiresAtEpoch !== undefined
              && probe.expiresAtEpoch > probe.nowEpoch
              && probe.lease?.nonce === options.expectedNonce
            ) {
              verifiedHost = marker.host;
              verifiedSshUser = probe.sshUser;
            }
          }
          yield* Deferred.succeed(found, { readyMeta: marker, host: verifiedHost, sshUser: verifiedSshUser });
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
      const excludedForeignHosts = new Set<string>();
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
        const rawCandidates = options.tailscaleTag
          ? peers.filter((p) => p.online && p.tags.includes(options.tailscaleTag!))
          : peers.filter((p) => p.online && !options.preExistingHosts.has(p.ip));
        const candidates = rawCandidates
          .filter((p) => !excludedForeignHosts.has(p.ip))
          .sort((a, b) => Number(options.preExistingHosts.has(a.ip)) - Number(options.preExistingHosts.has(b.ip)));
        yield* Effect.forEach(candidates, (peer) => Effect.gen(function* () {
          if (yield* Deferred.isDone(found)) return;
          const probe = yield* probePeerOverSshCandidates(
            peer.ip,
            baseCandidates,
            options.connectTimeoutSeconds,
            { allowAuthRejectionFallback: !options.explicitSshUser },
          );
          if (!probe.reachable) return;
          if (
            probe.expiresAtEpoch !== undefined
            && probe.expiresAtEpoch > probe.nowEpoch
            && probe.lease?.nonce === options.expectedNonce
          ) {
            const matchesAgent = !probe.lease?.agentId || probe.lease.agentId === options.agentId;
            const matchesReq = !options.requestId || !probe.lease?.requestId || probe.lease.requestId === options.requestId;
            const freshForThisRun = probe.lease?.runId === options.runId
              || (probe.lease?.startedAtEpoch !== undefined && probe.lease.startedAtEpoch >= options.minStartedAtEpoch);
            if (matchesAgent && matchesReq && freshForThisRun) {
              yield* Deferred.succeed(found, { readyMeta: probe.lease, host: peer.ip, sshUser: probe.sshUser });
            }
            return;
          }
          if (
            (probe.lease?.agentId !== undefined && probe.lease.agentId !== options.agentId)
            || (
              options.preExistingHosts.has(peer.ip)
              && probe.expiresAtEpoch !== undefined
              && probe.expiresAtEpoch > probe.nowEpoch
              && probe.lease?.nonce !== undefined
              && probe.lease.nonce !== options.expectedNonce
            )
          ) {
            excludedForeignHosts.add(peer.ip);
          }
        }), { concurrency: 6 });
        if (yield* Deferred.isDone(found)) return;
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
          nextStep: "recheck-vm-list-or-rerun-vm-up",
          details: {
            agentId: options.agentId,
            runId: options.runId,
            ...(options.requestId ? { requestId: options.requestId } : {}),
            timeoutSeconds: options.timeoutSeconds,
            mayStillBecomeReady: true,
          },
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
  readonly tier?: string | undefined;
  readonly modelParams?: ReadonlyArray<{ id: string; value: string }> | undefined;
  readonly name?: string | undefined;
  readonly autoPr?: boolean | undefined;
  readonly pushToRef?: boolean | undefined;
  readonly skipReviewerRequest?: boolean | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly exactFingerprint?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
  readonly labels?: ReadonlyArray<string> | undefined;
  readonly skipDuplicateNameCheck?: boolean | undefined;
  readonly forceRelock?: boolean | undefined;
  readonly relockReason?: "phantom-lease-idle" | "dead-ssh-active-run" | undefined;
  readonly verifyAgent?: boolean | undefined;
  readonly waitForUnleasedWindDown?: boolean | undefined;
  readonly delegatePool?: number | undefined;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
  readonly maxHours?: number | undefined;
  readonly noAutoPin?: boolean | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly delegateHardTtlSeconds?: number | undefined;
  readonly callerKeyLabel?: string | undefined;
  readonly callerKeyTtlSeconds?: number | undefined;
  readonly callerKeyHelper?: string | undefined;
  readonly delegationEphemeralRoot?: string | undefined;
  readonly __delegationStateDir?: string | undefined;
  readonly __detectEndpoint?: (() => string | undefined) | undefined;
};

export function chooseVmDefaultModel(cliModel: string | undefined, config: UserConfig, explicitTier?: string | undefined): string | undefined {
  if (cliModel !== undefined) return cliModel;
  if (explicitTier === "cheap" || explicitTier === "tiny") {
    if (config.modelRoles && Object.prototype.hasOwnProperty.call(config.modelRoles, explicitTier)) {
      return `@${explicitTier}`;
    }
    return undefined;
  }
  if (config.modelRoles) {
    for (const role of ["cheap", "tiny", "flash"] as const) {
      if (Object.prototype.hasOwnProperty.call(config.modelRoles, role)) {
        return `@${role}`;
      }
    }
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
    vmName: options.name !== undefined ? checkVmNameSync(options.name) : undefined,
    labels: options.labels && options.labels.length > 0 ? checkVmLabelsSync(options.labels) : undefined,
  });
  const launchPreview = operations.previewLaunch({
    prompt,
    env: options.env,
    repo: options.repo,
    ref: options.ref,
    pr: options.pr,
    repos: options.repos,
    scratch: options.scratch,
    model: chooseVmDefaultModel(options.model, config, options.tier),
    tier: options.tier,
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
    },
  };
}

export const deriveRequestNonce = (requestId?: string): string | undefined => {
  if (!requestId) return undefined;
  const h = createHash("sha256").update(`vm-lease:${requestId}`).digest("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
};

const checkDuplicateVmName = (
  vmName?: string,
  tailscaleTag?: string,
  sshUser?: string,
  allowAgentId?: string,
  allowHost?: string,
  allowRequestId?: string,
) =>
  vmName
    ? Effect.flatMap(listVms({ tailscaleTag, sshUser }), (listed) =>
        listed.items.some((other) =>
          other.vmName === vmName
          && !(
            (allowAgentId && other.agentId ? other.agentId === allowAgentId : false)
            || (allowRequestId && other.requestId === allowRequestId)
            || (allowHost && other.host === allowHost)
          ))
          ? Effect.fail(new Fault({
              code: "DUPLICATE_VM_NAME",
              message: `An online Cloud VM named "${vmName}" already exists.`,
              details: { name: vmName },
            }))
          : Effect.void)
    : Effect.void;

function inspectCloudRunActivity(agentId: string) {
  return Effect.gen(function* () {
    if (!(yield* hasConfiguredCursorApiKey)) {
      return { checked: false as const, active: true as const };
    }
    const agentOpt = yield* Effect.option(operations.getAgent(agentId));
    if (agentOpt._tag === "None") {
      return { checked: false as const, active: true as const };
    }
    const agent = agentOpt.value;
    if (agent.status === "IDLE" || agent.status === "ARCHIVED") {
      return { checked: true as const, active: false as const, agent };
    }
    if (agent.latestRunId) {
      const runOpt = yield* Effect.option(operations.getRun(agentId, agent.latestRunId));
      if (runOpt._tag === "Some") {
        return {
          checked: true as const,
          active: operations.activeRunStatuses.has(runOpt.value.status),
          agent,
          run: runOpt.value,
        };
      }
    }
    return {
      checked: true as const,
      active: agent.status === "ACTIVE" || agent.status === "RUNNING" || agent.status === "CREATING",
      agent,
    };
  });
}

function delegatedMasterLooksLikeMac(envName?: string | undefined, sshUser?: string | undefined): boolean {
  if (sshUser === "lume") return true;
  const lower = (envName ?? "").trim().toLowerCase();
  return lower.includes("macos") || lower.includes("darwin");
}

export const vmUp = Effect.fn("vm.up")(
  function* (options: VmUpLaunchOptions) {
    if (options.delegatePool !== undefined) {
      yield* operations.validate(() => {
        if (isDelegationProxyEnvActive()) {
          throw new Fault({
            code: "POOL_DELEGATION_FORBIDDEN",
            message: "Nested --delegate-pool inside a delegated VM is forbidden (depth=1 invariant).",
          });
        }
        assertDelegatedLinuxMaster({
          windows: isWindowsEnvName(options.env),
          macos: delegatedMasterLooksLikeMac(options.env, options.sshUser),
        });
      });
    }
    const config = yield* loadUserConfig();
    const upCtx = yield* UpRef;
    const validName = options.name !== undefined ? yield* validateVmName(options.name) : undefined;
    const parsedLabels = yield* optionalVmLabels(options.labels);
    if (options.dryRun) {
      const preview = yield* operations.validate(() => previewVmUp(options, config));
      return { ...preview, vm: { ...preview.vm, ...nameAndLabels(validName, parsedLabels) } };
    }
    const { ttlSeconds, sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, {
        ttlSeconds: options.ttlSeconds,
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
      }),
    );
    const timeoutSeconds = options.timeoutSeconds ?? DEFAULT_VM_UP_TIMEOUT_SECONDS;
    yield* operations.validate(() => {
      assertInput(
        Number.isInteger(timeoutSeconds) && timeoutSeconds >= 10 && timeoutSeconds <= MAX_VM_UP_TIMEOUT_SECONDS,
        `--timeout must be between 10 and ${MAX_VM_UP_TIMEOUT_SECONDS} seconds.`,
      );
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
      const replayReceipt = options.requestId ? yield* Effect.option(store.get(options.requestId)) : undefined;
      const replayVal = replayReceipt?._tag === "Some" ? replayReceipt.value : undefined;
      if (!options.skipDuplicateNameCheck) {
        yield* checkDuplicateVmName(
          validName,
          tailscaleTag,
          explicitSshUser ? sshUser : undefined,
          replayVal?.agentId || undefined,
          replayVal?.vm?.host,
          options.requestId,
        );
      }
      upCtx.ids = nameAndLabels(validName, parsedLabels);
      const prePeers = yield* transport.tailscalePeers();
      const preExistingHosts = new Set(prePeers.filter((p) => p.online).map((p) => p.ip));
      const minStartedAtEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000) - 5;
      const leaseNonce = deriveRequestNonce(options.requestId) ?? randomUUID();
      const targetSummary = options.env ?? options.pr ?? options.repo ?? (options.repos ? "multiple-repositories" : "scratch");
      const prompt = buildVmLeasePrompt({
        ttlSeconds,
        nonce: leaseNonce,
        requestId: options.requestId,
        environmentName: options.env,
        target: targetSummary,
        vmName: validName,
        labels: parsedLabels,
      });
      const launched = yield* operations.launch({
        prompt,
        env: options.env,
        repo: options.repo,
        ref: options.ref,
        pr: options.pr,
        repos: options.repos,
        scratch: options.scratch,
        model: chooseVmDefaultModel(options.model, config, options.tier),
        tier: options.tier,
        modelParams: options.modelParams,
        configModel: config.model,
        modelRoles: config.modelRoles,
        defaultThinkingLevel: config.defaultThinkingLevel,
        name: options.name ?? `vm-lease-${options.env ?? "cloud"}`,
        autoPr: options.autoPr,
        pushToRef: options.pushToRef,
        skipReviewerRequest: options.skipReviewerRequest,
        requestId: options.requestId,
        exactFingerprint: options.exactFingerprint,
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
        const replayProbe = yield* probePeerOverSshCandidates(
          receipt.vm.host,
          explicitSshUser ? [sshUser] : buildCandidateSshUsers(sshUsers, [receipt.vm.sshUser]),
          connectTimeoutSeconds,
          { allowAuthRejectionFallback: !explicitSshUser },
        );
        const liveReplayLease = replayProbe.reachable
          && replayProbe.expiresAtEpoch !== undefined
          && replayProbe.expiresAtEpoch > replayProbe.nowEpoch
          && (replayProbe.lease?.agentId === agentId || replayProbe.lease?.requestId === receipt.requestId);
        if (replayRun._tag === "Success" && operations.activeRunStatuses.has(replayRun.success.status) && liveReplayLease) {
          const replaySshUser = replayProbe.sshUser;
          upCtx.ids = mergeVmIdent(receipt.vm, mergeVmIdent(replayProbe.lease, upCtx.ids, true), true);
          const stampedReplay = yield* stampVmLeaseOverSsh({
            host: receipt.vm.host,
            sshUser: replaySshUser,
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
              sshUser: replaySshUser,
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
              sshUser: replaySshUser,
              ttlSeconds,
              expiresAtEpoch: stampedReplay.expiresAtEpoch,
              expiresAt: new Date(stampedReplay.expiresAtEpoch * 1000).toISOString(),
              remainingSeconds: Math.max(0, stampedReplay.expiresAtEpoch - stampedReplay.nowEpoch),
            };
          }
        }
      }

      const isReplayedLaunch = "replayed" in launched && launched.replayed;
      const receiptCreatedMs = Date.parse(receipt.createdAt);
      const effectiveMinStartedAtEpoch = isReplayedLaunch && Number.isFinite(receiptCreatedMs)
        ? Math.min(minStartedAtEpoch, Math.floor(receiptCreatedMs / 1000) - 5)
        : minStartedAtEpoch;
      const effectivePreExistingHosts = isReplayedLaunch ? new Set<string>() : preExistingHosts;

      const ready = yield* waitForVmReady({
        agentId,
        runId,
        expectedNonce: leaseNonce,
        requestId: receipt.requestId,
        sshUser,
        sshUsers,
        explicitSshUser,
        tailscaleTag,
        connectTimeoutSeconds,
        timeoutSeconds,
        preExistingHosts: effectivePreExistingHosts,
        minStartedAtEpoch: effectiveMinStartedAtEpoch,
      });
      const launchedSshUser = explicitSshUser
        ? sshUser
        : (ready.sshUser ?? (isSafeCandidateSshUser(ready.readyMeta?.user) ? ready.readyMeta!.user : sshUser));

      const latestPeers = yield* transport.tailscalePeers();
      const verifiedHost = ready.host && isVerifiedTailscalePeerHost(latestPeers, ready.host, tailscaleTag)
        ? ready.host
        : undefined;
      if (verifiedHost) {
        const stamped = yield* stampVmLeaseOverSsh({
          host: verifiedHost,
          sshUser: launchedSshUser,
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
            sshUser: launchedSshUser,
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
            sshUser: launchedSshUser,
            ttlSeconds,
            expiresAtEpoch: stamped.expiresAtEpoch,
            expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
            remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
          };
        }
      }

      const fallbackNowEpoch = yield* currentEpochSeconds;
      const fallbackExpires = ready.readyMeta?.expiresAtEpoch ?? (fallbackNowEpoch + ttlSeconds);
      yield* Effect.ignore(store.recordVmByAgent(agentId, {
        ...(ready.readyMeta?.hostname ? { hostname: ready.readyMeta.hostname } : {}),
        sshUser: launchedSshUser,
        transport: "control-plane-only",
        syncDriver: "artifacts",
        expiresAtEpoch: fallbackExpires,
        leaseRunId: runId,
      }));
      const postRecordNowEpoch = yield* currentEpochSeconds;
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
        sshUser: launchedSshUser,
        ttlSeconds,
        expiresAtEpoch: fallbackExpires,
        expiresAt: new Date(fallbackExpires * 1000).toISOString(),
        remainingSeconds: Math.max(0, fallbackExpires - postRecordNowEpoch),
      };
    }

    // Existing VM: hot-extend over SSH (0 tokens) or wake/re-lock via follow-up!
    const target = yield* resolveTargetVm({
      name: validName,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      sshUsers,
      explicitSshUser,
      tailscaleTag,
      connectTimeoutSeconds,
      offOk: true,
    });
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
    const effectiveName = validName ?? target.vmName;
    const effectiveLabels = mergeLabels(target.labels, parsedLabels);
    upCtx.ids = extractVmIdent({ vmName: effectiveName, labels: effectiveLabels, startedAtEpoch: target.startedAtEpoch });
    if (!options.skipDuplicateNameCheck) {
      yield* checkDuplicateVmName(effectiveName, tailscaleTag, explicitSshUser ? sshUser : undefined, target.agentId, target.host);
    }

    // Fast path: VM is SSH-reachable AND currently leased -> 0-token hot extension!
    const sampleNowForTarget = target.leased && target.expiresAtEpoch !== undefined
      ? target.expiresAtEpoch - target.remainingSeconds
      : (yield* currentEpochSeconds);
    const targetRunAge = target.startedAtEpoch !== undefined
      ? Math.max(0, sampleNowForTarget - target.startedAtEpoch)
      : undefined;
    const allowFastHotExtend = !options.forceRelock || options.relockReason === "dead-ssh-active-run";
    const hasApiKeyForUp = yield* hasConfiguredCursorApiKey;
    const shouldCheckUpAgent = allowFastHotExtend
      && Boolean(target.agentId && hasApiKeyForUp)
      && (
        options.forceRelock === true
        || options.verifyAgent === true
        || targetRunAge === undefined
        || targetRunAge < VM_PHANTOM_LEASE_CHECK_WINDOW_SECONDS
      );
    const upCloudActivity = target.sshReachable && target.host && target.leased && shouldCheckUpAgent
      ? yield* inspectCloudRunActivity(target.agentId!)
      : { checked: false as const, active: true as const };

    if (allowFastHotExtend && target.sshReachable && target.host && target.leased && upCloudActivity.active) {
      const agentIdForStamp = target.agentId ?? "unknown";
      const stamped = yield* stampVmLeaseOverSsh({
        host: target.host,
        sshUser: targetSshUser,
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
            sshUser: targetSshUser,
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
          sshUser: targetSshUser,
          ttlSeconds,
          expiresAtEpoch: stamped.expiresAtEpoch,
          expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
          remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
        };
      }
    }

    // Slow path: VM is IDLE or frozen -> unarchive if needed and send 1 follow-up to wake & lock!
    // If a phantom SSH lease file still exists on an online IDLE VM, remove .expires first so any detached shell exits cleanly.
    const shouldReleasePhantomLease = !upCloudActivity.active || (options.forceRelock && options.relockReason !== "dead-ssh-active-run");
    if (target.sshReachable && target.host && target.leased && shouldReleasePhantomLease) {
      yield* Effect.ignore(transport.sshExec({
        host: target.host,
        user: targetSshUser,
        connectTimeoutSeconds,
        timeoutSeconds: Math.max(connectTimeoutSeconds + 8, 15),
        remoteCommand: buildIdleReleaseRemoteCommand(target, targetSshUser),
      }));
    }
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
        if (options.forceRelock && !target.sshReachable) {
          yield* operations.cancelRun(agent.id, currentRun.success.id);
          const cancelDeadline = (yield* Clock.currentTimeMillis) + 15_000;
          while ((yield* Clock.currentTimeMillis) < cancelDeadline) {
            const polled = yield* Effect.option(operations.getRun(agent.id, currentRun.success.id));
            if (polled._tag === "None" || !operations.activeRunStatuses.has(polled.value.status)) break;
            yield* Effect.sleep(1_000);
          }
        } else if (options.waitForUnleasedWindDown && !target.leased) {
          const windDownDeadline = (yield* Clock.currentTimeMillis) + 15_000;
          let settled = false;
          while ((yield* Clock.currentTimeMillis) < windDownDeadline) {
            yield* Effect.sleep(1_500);
            const polled = yield* Effect.option(operations.getRun(agent.id, currentRun.success.id));
            if (polled._tag === "None" || !operations.activeRunStatuses.has(polled.value.status)) {
              settled = true;
              break;
            }
          }
          if (!settled) {
            return yield* Effect.fail(new Fault({
              code: "CONFLICT",
              providerCode: "agent_busy",
              message: "Agent has an active run without a live SSH lease file; cannot hot-extend without SSH or queue a follow-up while busy.",
              details: { agentId: target.agentId, runId: currentRun.success.id, status: currentRun.success.status },
            }));
          }
        } else {
          return yield* Effect.fail(new Fault({
            code: "CONFLICT",
            providerCode: "agent_busy",
            message: "Agent has an active run without a live SSH lease file; cannot hot-extend without SSH or queue a follow-up while busy.",
            details: { agentId: target.agentId, runId: currentRun.success.id, status: currentRun.success.status },
          }));
        }
      }
    }
    // Waking via follow-up starts a brand-new run epoch; reset startedAtEpoch to the new run's start.
    upCtx.ids = extractVmIdent({ vmName: effectiveName, labels: effectiveLabels });
    const prePeers = yield* transport.tailscalePeers();
    const preExistingHosts = new Set(prePeers.filter((p) => p.online && p.ip !== target.host).map((p) => p.ip));
    const minStartedAtEpoch = (yield* currentEpochSeconds) - 5;
    const wakeNonce = randomUUID();
    const wakePrompt = buildVmLeasePrompt({
      ttlSeconds,
      nonce: wakeNonce,
      requestId: target.requestId,
      agentId: target.agentId,
      environmentName: agent.env?.name ?? target.environmentName,
      target: target.target,
      vmName: effectiveName,
      labels: effectiveLabels,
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
      sshUser: targetSshUser,
      sshUsers: explicitSshUser ? [sshUser] : buildCandidateSshUsers(sshUsers, [targetSshUser]),
      explicitSshUser,
      tailscaleTag,
      connectTimeoutSeconds,
      timeoutSeconds,
      preExistingHosts,
      minStartedAtEpoch,
    });
    const wokenSshUser = explicitSshUser
      ? sshUser
      : (ready.sshUser ?? (isSafeCandidateSshUser(ready.readyMeta?.user) ? ready.readyMeta!.user : targetSshUser));
    const latestPeers = yield* transport.tailscalePeers();
    const verifiedWakeHost = ready.host && isVerifiedTailscalePeerHost(latestPeers, ready.host, tailscaleTag)
      ? ready.host
      : undefined;
    if (verifiedWakeHost) {
      const stamped = yield* stampVmLeaseOverSsh({
        host: verifiedWakeHost,
        sshUser: wokenSshUser,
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
          sshUser: wokenSshUser,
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
          sshUser: wokenSshUser,
          ttlSeconds,
          expiresAtEpoch: stamped.expiresAtEpoch,
          expiresAt: new Date(stamped.expiresAtEpoch * 1000).toISOString(),
          remainingSeconds: Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch),
        };
      }
    }
    const wokenNowEpoch = yield* currentEpochSeconds;
    const fallbackExpires = ready.readyMeta?.expiresAtEpoch ?? (wokenNowEpoch + ttlSeconds);
    return {
      mode: "woken" as const,
      agentId: target.agentId,
      runId,
      requestId: target.requestId ?? followed.receipt.requestId,
      transport: "control-plane-only" as const,
      syncDriver: "artifacts" as const,
      sshUser: wokenSshUser,
      ttlSeconds,
      expiresAtEpoch: fallbackExpires,
      expiresAt: new Date(fallbackExpires * 1000).toISOString(),
      remainingSeconds: Math.max(0, fallbackExpires - wokenNowEpoch),
    };
  },
  (upEffect, options) => upEffect.pipe(
    Effect.flatMap((res) => Effect.gen(function* () {
      if ("dryRun" in res) return res;
      const { ids } = yield* UpRef;
      const aid = "agentId" in res && typeof res.agentId === "string" ? res.agentId : undefined;
      if (aid) {
        yield* Effect.ignore((yield* ReceiptStore).recordVmByAgent(aid, {
          ...extractVmIdent({ ...ids, startedAtEpoch: ids.startedAtEpoch ?? (res.expiresAtEpoch - res.ttlSeconds) }),
          idleSinceEpoch: undefined,
        }));
      }
      const dlgStateDir = options.__delegationStateDir ?? defaultStateDir();
      const dlgStore = yield* resolvePoolDelegationStore(options.__delegationStateDir);
      let delegationInfo: DelegationPublicInfo | undefined;
      if (options.delegatePool !== undefined && aid) {
        const spec: ValidatedDelegationSpec = yield* operations.validate(() => {
          const hostUser = "sshUser" in res && typeof res.sshUser === "string" ? res.sshUser : options.sshUser;
          assertDelegatedLinuxMaster({
            windows: isWindowsEnvName(options.env),
            macos: delegatedMasterLooksLikeMac(options.env, hostUser),
          });
          if (options.delegateHardTtlSeconds !== undefined) {
            assertInput(
              Number.isInteger(options.delegateHardTtlSeconds)
                && options.delegateHardTtlSeconds >= 60
                && options.delegateHardTtlSeconds <= 86_400 * 30,
              "--delegate-hard-ttl must be between 60 seconds and 30 days.",
            );
          }
          return validateDelegatePoolOptions({
          delegatePool: options.delegatePool!,
          delegateEnvs: options.delegateEnvs,
          delegateEndpoint: options.delegateEndpoint,
          defaultEnv: options.env,
          defaultToReverseBridge: options.__detectEndpoint === undefined,
          ...(options.__detectEndpoint ? { detectEndpoint: options.__detectEndpoint } : {}),
        });
        });
        const minted = yield* dlgStore.mint({
          endpoint: spec.endpoint,
          maxVms: spec.maxVms,
          allowedEnvs: spec.allowedEnvs,
          parentAgentId: aid,
          slidingTtlSeconds: spec.slidingTtlSeconds,
          parentTtlSeconds: res.ttlSeconds,
          ...(options.delegateHardTtlSeconds !== undefined
            ? { hardTtlMs: options.delegateHardTtlSeconds * 1000 }
            : {}),
        });
        const host = "host" in res && typeof res.host === "string" ? res.host : undefined;
        const sshUser = "sshUser" in res && typeof res.sshUser === "string" ? res.sshUser : "ubuntu";
        let effectiveEndpoint = spec.endpoint;
        if (host && res.transport === "ssh") {
          if (effectiveEndpoint === "reverse") {
            const bridgeRes = yield* Effect.result(startReversePoolBridge({
              stateDir: dlgStateDir,
              delegationId: minted.info.delegationId,
              vmHost: host,
              sshUser,
              agentId: aid,
            }));
            if (bridgeRes._tag === "Failure") {
              yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
              return yield* Effect.fail(bridgeRes.failure);
            }
            effectiveEndpoint = bridgeRes.success.endpoint;
            yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
          }
          const transport = yield* VmTransport;
          const injectRes = yield* Effect.result(transport.sshExec({
            host,
            user: sshUser,
            remoteCommand: buildPoolDelegationInjectScript({
              rawToken: minted.rawToken,
              endpoint: effectiveEndpoint,
              ...(options.delegationEphemeralRoot ? { ephemeralRoot: options.delegationEphemeralRoot } : {}),
            }),
            connectTimeoutSeconds: 5,
            timeoutSeconds: 20,
          }));
          if (injectRes._tag === "Failure" || injectRes.success.exitCode !== 0) {
            yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
            return yield* Effect.fail(new Fault({
              code: "POOL_DELEGATION_INJECT_FAILED",
              message: `Failed to inject delegated pool credentials into parent VM "${aid}".`,
            }));
          }
        }
        delegationInfo = { ...minted.info, endpoint: effectiveEndpoint };
        if (effectiveEndpoint !== spec.endpoint) {
          yield* Effect.ignore(dlgStore.updateEndpoint(minted.info.delegationId, effectiveEndpoint));
        }
        if (!options.noAutoPin && aid) {
          const pinHost = "host" in res && typeof res.host === "string" ? res.host : undefined;
          const pinUser = "sshUser" in res && typeof res.sshUser === "string" ? res.sshUser : "ubuntu";
          const pinInfo = yield* upsertDelegatedMasterPin({
            agentId: aid,
            vmName: "vmName" in res && typeof (res as { vmName?: unknown }).vmName === "string"
              ? (res as { vmName: string }).vmName
              : undefined,
            host: pinHost,
            sshUser: pinUser,
            envName: options.env,
            requestId: "requestId" in res && typeof res.requestId === "string" ? res.requestId : options.requestId,
            ttlSeconds: res.ttlSeconds,
            maxHours: options.maxHours ?? 48,
            rolloverAfterSeconds: options.rolloverAfterSeconds,
            callerKeyLabel: options.callerKeyLabel,
            callerKeyTtlSeconds: options.callerKeyTtlSeconds,
            callerKeyHelper: options.callerKeyHelper,
            delegationEphemeralRoot: options.delegationEphemeralRoot,
          });
          if (options.callerKeyLabel) {
            const helperPath = resolveCallerKeyHelperPath(options.callerKeyHelper);
            if (!helperPath) {
              yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
              return yield* Effect.fail(new Fault({
                code: "CALLER_KEY_HELPER_MISSING",
                message: "--caller-key-label needs an executable caller-key helper (pass --caller-key-helper or set CURSOR_USE_CALLER_KEY_HELPER).",
              }));
            }
            if (!pinHost) {
              yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
              return yield* Effect.fail(new Fault({
                code: "CALLER_KEY_INSTALL_FAILED",
                message: "Caller-key mint requires an SSH-reachable delegated master.",
              }));
            }
            const keyTtl = Math.max(60, options.callerKeyTtlSeconds ?? DEFAULT_CALLER_KEY_TTL_SEC);
            const mintedAt = yield* currentEpochSeconds;
            const mintedKeyRes = yield* Effect.result(Effect.try({
              try: () => mintCallerKey(helperPath, options.callerKeyLabel!, keyTtl, mintedAt),
              catch: (error) => error instanceof Fault
                ? error
                : new Fault({ code: "CALLER_KEY_MINT_FAILED", message: "Caller-key helper mint failed." }),
            }));
            if (mintedKeyRes._tag === "Failure") {
              yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
              return yield* Effect.fail(mintedKeyRes.failure);
            }
            const mintedKey = mintedKeyRes.success;
            const ephem = options.delegationEphemeralRoot ?? "/dev/shm/cursor-slot";
            const transport = yield* VmTransport;
            const installed = yield* Effect.result(
              installCallerKeyOnVm({
                host: pinHost,
                sshUser: pinUser,
                apiKey: mintedKey.apiKey,
                ephemeralRoot: ephem,
                transport,
              }).pipe(
                Effect.ensuring(Effect.sync(() => {
                  Redacted.wipeUnsafe(mintedKey.apiKey);
                })),
              ),
            );
            if (installed._tag === "Failure" || installed.success.exitCode !== 0) {
              yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
              return yield* Effect.fail(new Fault({
                code: "CALLER_KEY_INSTALL_FAILED",
                message: `Failed to install the ephemeral caller key on ${pinHost}.`,
              }));
            }
            yield* updateDelegatedMasterPinCallerKey(dlgStateDir, pinInfo.agentId, {
              activeKeyId: mintedKey.keyId,
              expiresAt: mintedKey.expiresAt,
            });
            yield* emitLifecycleEventBestEffort(
              {
                eventType: "caller_key_rotate",
                agentId: pinInfo.agentId,
                delegationId: minted.info.delegationId,
                details: {
                  phase: "initial_mint",
                  newKeyId: mintedKey.keyId,
                  expiresAt: mintedKey.expiresAt,
                },
              },
              options.__delegationStateDir,
            );
          }
        } else if (options.callerKeyLabel) {
          yield* Effect.ignore(dlgStore.revokeForParent({ delegationId: minted.info.delegationId }));
          return yield* Effect.fail(new Fault({
            code: "CALLER_KEY_HELPER_MISSING",
            message: "--caller-key-label requires the delegated master to be pinned.",
          }));
        }
      } else if (aid && res.mode === "extended") {
        // Automatic sliding auto-renewal for active parent delegations on hot-extend
        yield* Effect.ignore(dlgStore.renewForParent({
          parentAgentId: aid,
        }));
      }
      return {
        ...res,
        ...nameAndLabels(ids.vmName, ids.labels),
        ...(delegationInfo ? { delegation: delegationInfo } : {}),
      };
    })),
    Effect.provideServiceEffect(UpRef, Effect.sync(() => ({ ids: {} }))),
  ),
);

const DEFAULT_ROLLOVER_EPHEMERAL_ROOT = "/dev/shm/cursor-slot";

function isConcurrentRolloverBusyFault(error: unknown): boolean {
  if (!(error instanceof Fault)) return false;
  const provider = (error.providerCode ?? "").toLowerCase();
  const code = error.code.toUpperCase();
  if (error.status === 409 || provider === "agent_busy" || code === "CURSOR_API_ERROR") return true;
  const text = `${provider} ${error.message}`.toLowerCase();
  const mentionsBusy = text.includes("busy") || text.includes("agent_busy");
  const mentionsConflict = code === "CONFLICT" || text.includes("conflict");
  return mentionsBusy && mentionsConflict;
}

function rolloverMarkerPresent(
  host: string,
  sshUser: string,
  connectTimeoutSeconds: number,
  ephemeralRoot: string | undefined,
) {
  return Effect.gen(function* () {
    const root = (ephemeralRoot?.trim() || DEFAULT_ROLLOVER_EPHEMERAL_ROOT).replace(/\/+$/, "");
    if (!root.startsWith("/") || /[\0\r\n]/.test(root)) return false;
    const transport = yield* VmTransport;
    const probed = yield* Effect.result(transport.sshExec({
      host,
      user: sshUser,
      remoteCommand: `if [ -f ${shellQuote(`${root}/rollover-in-progress`)} ]; then printf '%s\n' ROLLOVER_IN_PROGRESS; else printf '%s\n' ROLLOVER_CLEAR; fi`,
      connectTimeoutSeconds,
      timeoutSeconds: Math.max(connectTimeoutSeconds + 4, 8),
    }));
    if (probed._tag !== "Success" || probed.success.exitCode !== 0) return false;
    return probed.success.stdout.split(/\r?\n/).some((line) => line.trim() === "ROLLOVER_IN_PROGRESS");
  });
}

function ensureSshTargetReady(selector: {
  readonly name?: string | undefined;
  readonly offOk?: boolean | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser: string;
  readonly sshUsers?: ReadonlyArray<string> | undefined;
  readonly explicitSshUser?: boolean | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly connectTimeoutSeconds: number;
}) {
  return Effect.gen(function* () {
    const hasApiKey = yield* hasConfiguredCursorApiKey;
    const resolved = yield* resolveTargetVm({
      ...selector,
      offOk: selector.offOk ?? hasApiKey,
    });
    const sshLive = Boolean(resolved.sshReachable && resolved.host);
    if (sshLive && resolved.leased) {
      return { target: resolved, woken: false, rolloverGrace: false };
    }
    // Reconcile deletes the lease file before followUp. The VM is still awake.
    // A second vmUp follow-up collides with that rollover (409 agent_busy) or steals it.
    if (resolved.sshReachable && resolved.host && !resolved.leased) {
      const store = yield* ReceiptStore;
      const pin = resolved.agentId
        ? yield* Effect.orElseSucceed(store.getPin(resolved.agentId), () => undefined)
        : undefined;
      const pinned = pin?.status === "active";
      const marker = pinned
        ? false
        : yield* rolloverMarkerPresent(
          resolved.host,
          resolved.sshUser ?? selector.sshUser,
          selector.connectTimeoutSeconds,
          pin?.delegationEphemeralRoot,
        );
      if (pinned || marker) {
        return { target: resolved, woken: false, rolloverGrace: true };
      }
    }
    if (resolved.agentId && hasApiKey) {
      const agentRes = yield* Effect.result(operations.getAgent(resolved.agentId));
      if (agentRes._tag === "Success" && agentRes.success.latestRunId) {
        const runRes = yield* Effect.result(operations.getRun(resolved.agentId, agentRes.success.latestRunId));
        if (runRes._tag === "Success" && operations.activeRunStatuses.has(runRes.success.status)) {
          return { target: resolved, woken: false, rolloverGrace: false };
        }
      }
      const wokenAttempt = yield* Effect.result(vmUp({
        agentId: resolved.agentId,
        ...(selector.explicitSshUser ? { sshUser: selector.sshUser } : {}),
        tailscaleTag: selector.tailscaleTag,
      }));
      if (wokenAttempt._tag === "Failure") {
        if (sshLive && isConcurrentRolloverBusyFault(wokenAttempt.failure)) {
          return { target: resolved, woken: false, rolloverGrace: true };
        }
        return yield* Effect.fail(wokenAttempt.failure);
      }
      const woken = wokenAttempt.success;
      if ("transport" in woken && woken.transport === "ssh" && "host" in woken && typeof woken.host === "string") {
        return {
          target: {
            ...resolved,
            runId: woken.runId,
            host: woken.host,
            sshUser: woken.sshUser,
            sshReachable: true,
            syncDriver: woken.syncDriver,
            leased: true,
            expiresAtEpoch: woken.expiresAtEpoch,
            remainingSeconds: woken.remainingSeconds,
            remoteHostname: "hostname" in woken && typeof woken.hostname === "string" ? woken.hostname : undefined,
          } satisfies ResolvedVmTarget,
          woken: woken.mode === "woken",
          rolloverGrace: false,
        };
      }
    }
    return { target: resolved, woken: false, rolloverGrace: false };
  });
}

export type VmExecOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly command?: string | undefined;
  readonly argv?: ReadonlyArray<string> | undefined;
  readonly cwd?: string | undefined;
  readonly ensureCwdExists?: boolean | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly raw?: boolean | undefined;
  readonly allowNonZero?: boolean | undefined;
  readonly release?: boolean | undefined;
  readonly stdin?: boolean | Uint8Array | string | undefined;
  readonly stdinFile?: string | undefined;
  readonly detach?: boolean | undefined;
  readonly logFile?: string | undefined;
  readonly preResolvedTarget?: ResolvedVmTarget | undefined;
};

function buildDetachedLaunchCommand(shellExpr: string, logTarget: string): string {
  const pyBootstrap = [
    "import os, subprocess, sys",
    "log, cmd = sys.argv[1], sys.argv[2]",
    "if log != '/dev/null':",
    "    parent = os.path.dirname(log)",
    "    if parent: os.makedirs(parent, exist_ok=True)",
    "    out = open(log, 'ab')",
    "else:",
    "    out = subprocess.DEVNULL",
    "p = subprocess.Popen(['bash', '-lc', cmd], stdin=subprocess.DEVNULL, stdout=out, stderr=out, close_fds=True, start_new_session=True)",
    "print(p.pid)",
  ].join("\n");
  const dirSetup = logTarget !== "/dev/null" && logTarget.includes("/")
    ? `mkdir -p -- ${shellQuote(logTarget.slice(0, logTarget.lastIndexOf("/")) || "/")} && `
    : "";
  const shFallback = `${dirSetup}(nohup bash -lc ${shellQuote(shellExpr)} </dev/null >>${shellQuote(logTarget)} 2>&1 3>&- 4>&- 5>&- 6>&- 7>&- 8>&- 9>&- & echo $!)`;
  return `if command -v python3 >/dev/null 2>&1; then python3 -c ${shellQuote(pyBootstrap)} ${shellQuote(logTarget)} ${shellQuote(shellExpr)}; else ${shFallback}; fi`;
}

export function isWindowsEnvName(envName: string | undefined, config?: UserConfig): boolean {
  const trimmed = (envName ?? "").trim();
  if (!trimmed) return false;
  const cfg = config ?? tryLoadUserConfigSync();
  const caps = resolveEnvironmentCapabilities(trimmed, cfg);
  if (caps.platform === "windows" || (cfg?.environments?.[trimmed]?.inboundSsh === false)) {
    return true;
  }
  if (caps.platform === "linux" || caps.platform === "macos") {
    return false;
  }
  const lower = trimmed.toLowerCase();
  return lower === "windows" || lower === "win32" || lower.includes("windows") || /(?:^|[-_])win(?:[-_]|$)/.test(lower);
}

export function isVolatileRemotePath(remotePath: string): boolean {
  const normalized = remotePath.trim();
  return normalized === "/tmp"
    || normalized.startsWith("/tmp/")
    || normalized === "/private/tmp"
    || normalized.startsWith("/private/tmp/")
    || normalized === "/dev/shm"
    || normalized.startsWith("/dev/shm/");
}

function assertSshSupportedForTarget(
  target: { readonly environmentName?: string | undefined; readonly target?: string | undefined },
  action: "ssh" | "exec" | "push",
): Effect.Effect<void, Fault> {
  const envLabel = target.environmentName ?? target.target;
  if (isWindowsEnvName(envLabel)) {
    const envArg = envLabel ? ` --env ${envLabel}` : "";
    return Effect.fail(new Fault({
      code: "UNSUPPORTED",
      message: `Windows environments do not support inbound SSH for \`vm ${action}\`.`,
      nextStep: "use-run-or-job-submit",
      details: {
        platform: "windows",
        action,
        ...(envLabel ? { env: envLabel } : {}),
        nextCommand: `cursor-use run${envArg} --cmd "..." --json`,
      },
    }));
  }
  return Effect.void;
}

export type DirtyRepoEntry = {
  readonly path: string;
  readonly dirty: boolean;
  readonly unpushedCount: number;
};

export type SavedBundleEntry = {
  readonly repoPath: string;
  readonly repoSlug: string;
  readonly bundlePath?: string | undefined;
  readonly patchPath?: string | undefined;
  readonly uncommittedTarPath?: string | undefined;
};

export function buildDirtyWorktreeAuditCommand(): string {
  return [
    "set -u",
    "DIRTY_FOUND=0",
    "scan_repo() {",
    '  _r="$1"',
    '  [ -e "$_r/.git" ] || return 0',
    '  _dirty=0',
    '  _unpushed=0',
    '  _st=$(git -C "$_r" status --porcelain 2>/dev/null || true)',
    '  if [ -n "$_st" ]; then _dirty=1; fi',
    '  if git -C "$_r" rev-parse --abbrev-ref --symbolic-full-name @{u} >/dev/null 2>&1; then',
    '    _cnt=$(git -C "$_r" rev-list --count @{u}..HEAD 2>/dev/null || echo 0)',
    '    case "$_cnt" in ""|*[!0-9]*) _cnt=0 ;; esac',
    '    _unpushed="$_cnt"',
    '  else',
    '    _log=$(git -C "$_r" log --branches --not --remotes --oneline -n 1 2>/dev/null || true)',
    '    if [ -n "$_log" ]; then _unpushed=1; fi',
    '  fi',
    '  if [ "$_dirty" -eq 1 ] || [ "$_unpushed" -gt 0 ]; then',
    '    DIRTY_FOUND=1',
    '    printf "DIRTY_REPO:%s|%s|%s\\n" "$_dirty" "$_unpushed" "$_r"',
    '  fi',
    "}",
    'if [ -d "${HOME:-/nonexistent}/work" ]; then',
    '  find "${HOME}/work" -maxdepth 3 \\( -name .cache -o -name .local -o -name .bun -o -name .cargo -o -name .npm -o -name .rustup -o -name .agents -o -name node_modules -o -name ".cursor-use*" \\) -prune -o -name .git -print 2>/dev/null | while IFS= read -r _g; do',
    '    scan_repo "${_g%/.git}"',
    '  done',
    'fi',
    'find "${HOME:-/nonexistent}" -maxdepth 3 \\( -name work -o -name .cache -o -name .local -o -name .bun -o -name .cargo -o -name .npm -o -name .rustup -o -name .agents -o -name node_modules -o -name ".cursor-use*" \\) -prune -o -name .git -print 2>/dev/null | while IFS= read -r _g; do',
    '  scan_repo "${_g%/.git}"',
    'done',
    'printf "DIRTY_AUDIT_OK\\n"',
  ].join("\n");
}

function repoSlugFromPath(repoPath: string): string {
  const parts = repoPath.replace(/\/+$/, "").split("/").filter(Boolean);
  const raw = parts[parts.length - 1] ?? "repo";
  return raw.replace(/[^a-zA-Z0-9._-]+/g, "-").replace(/^-+|-+$/g, "") || "repo";
}

function parseDirtyRepoLines(stdout: string): ReadonlyArray<DirtyRepoEntry> {
  const seen = new Set<string>();
  const out: DirtyRepoEntry[] = [];
  for (const line of stdout.split(/\r?\n/)) {
    if (!line.startsWith("DIRTY_REPO:")) continue;
    const payload = line.slice("DIRTY_REPO:".length);
    const firstBar = payload.indexOf("|");
    const secondBar = firstBar >= 0 ? payload.indexOf("|", firstBar + 1) : -1;
    if (firstBar < 0 || secondBar < 0) continue;
    const dirty = payload.slice(0, firstBar) === "1";
    const unpushedCount = Number.parseInt(payload.slice(firstBar + 1, secondBar), 10) || 0;
    const repoPath = payload.slice(secondBar + 1).trim();
    if (!repoPath || seen.has(repoPath)) continue;
    seen.add(repoPath);
    out.push({ path: repoPath, dirty, unpushedCount });
  }
  return out;
}

export function runDirtyWorktreeGate(options: {
  readonly host: string;
  readonly sshUser: string;
  readonly vmId: string;
  readonly connectTimeoutSeconds: number;
  readonly saveBundleDir?: string | undefined;
  readonly savePatchDir?: string | undefined;
  readonly allowDirty?: boolean | undefined;
}): Effect.Effect<{
  readonly dirtyRepos: ReadonlyArray<DirtyRepoEntry>;
  readonly savedBundles: ReadonlyArray<SavedBundleEntry>;
}, Fault, VmTransport> {
  return Effect.gen(function* () {
    const transport = yield* VmTransport;
    const auditRes = yield* Effect.result(transport.sshExec({
      host: options.host,
      user: options.sshUser,
      remoteCommand: buildDirtyWorktreeAuditCommand(),
      connectTimeoutSeconds: Math.min(options.connectTimeoutSeconds, 5),
      timeoutSeconds: 10,
    }));
    if (auditRes._tag === "Failure" || auditRes.success.exitCode !== 0) {
      return { dirtyRepos: [], savedBundles: [] };
    }
    const dirtyRepos = parseDirtyRepoLines(auditRes.success.stdout);
    if (dirtyRepos.length === 0) {
      return { dirtyRepos: [], savedBundles: [] };
    }

    const outBaseDir = options.saveBundleDir ?? options.savePatchDir;
    if (outBaseDir) {
      const baseDir = resolve(outBaseDir);
      const safeVmId = options.vmId.replace(/[^a-zA-Z0-9._-]+/g, "-").replace(/^\.+/, "") || "vm";
      const vmOutDir = resolve(baseDir, safeVmId);
      assertInput(vmOutDir.startsWith(`${baseDir}${sep}`) || vmOutDir === baseDir, `Refusing bundle path outside "${baseDir}".`);
      mkdirSync(vmOutDir, { recursive: true, mode: 0o700 });
      const savedBundles: SavedBundleEntry[] = [];
      for (const repo of dirtyRepos) {
        const slug = repoSlugFromPath(repo.path);
        let bundlePath: string | undefined;
        let patchPath: string | undefined;
        let uncommittedTarPath: string | undefined;

        if (options.saveBundleDir) {
          const targetBundle = join(vmOutDir, `${slug}.bundle`);
          const bRes = yield* transport.sshExec({
            host: options.host,
            user: options.sshUser,
            remoteCommand: `git -C ${shellQuote(repo.path)} bundle create - --all | base64`,
            connectTimeoutSeconds: Math.min(options.connectTimeoutSeconds, 5),
            timeoutSeconds: 120,
          });
          if (bRes.exitCode !== 0 || bRes.stdout.trim().length === 0) {
            return yield* Effect.fail(new Fault({
              code: "VM_BUNDLE_SAVE_FAILED",
              message: `Failed to export git bundle for ${repo.path} from VM ${options.vmId}.`,
              details: { vmId: options.vmId, repoPath: repo.path, stderr: bRes.stderr },
            }));
          }
          const rawBundle = Buffer.from(bRes.stdout.replace(/\s+/g, ""), "base64");
          writeFileSync(targetBundle, rawBundle, { mode: 0o600 });
          if (statSync(targetBundle).size <= 0) {
            return yield* Effect.fail(new Fault({
              code: "VM_BUNDLE_SAVE_FAILED",
              message: `Saved git bundle for ${repo.path} is empty.`,
              details: { vmId: options.vmId, repoPath: repo.path, bundlePath: targetBundle },
            }));
          }
          bundlePath = targetBundle;
        }

        const pRes = yield* Effect.result(transport.sshExec({
          host: options.host,
          user: options.sshUser,
          remoteCommand: `git -C ${shellQuote(repo.path)} diff HEAD`,
          connectTimeoutSeconds: Math.min(options.connectTimeoutSeconds, 5),
          timeoutSeconds: 60,
        }));
        if (pRes._tag === "Success" && pRes.success.exitCode === 0 && pRes.success.stdout.length > 0) {
          const targetPatch = join(vmOutDir, `${slug}.patch`);
          writeFileSync(targetPatch, pRes.success.stdout, { mode: 0o600 });
          if (statSync(targetPatch).size > 0) patchPath = targetPatch;
        }

        if (repo.dirty) {
          const tarCmd = [
            `cd ${shellQuote(repo.path)}`,
            `{ git diff --name-only -z HEAD 2>/dev/null; git ls-files --others --exclude-standard -z 2>/dev/null; } | sort -zu | tar --null -T - -czf - 2>/dev/null | base64`,
          ].join(" && ");
          const tRes = yield* Effect.result(transport.sshExec({
            host: options.host,
            user: options.sshUser,
            remoteCommand: tarCmd,
            connectTimeoutSeconds: Math.min(options.connectTimeoutSeconds, 5),
            timeoutSeconds: 60,
          }));
          if (tRes._tag === "Success" && tRes.success.exitCode === 0 && tRes.success.stdout.trim().length > 0) {
            const targetTar = join(vmOutDir, `${slug}-uncommitted.tar.gz`);
            const rawTar = Buffer.from(tRes.success.stdout.replace(/\s+/g, ""), "base64");
            if (rawTar.length > 0) {
              writeFileSync(targetTar, rawTar, { mode: 0o600 });
              if (statSync(targetTar).size > 0) uncommittedTarPath = targetTar;
            }
          }
        }

        if (options.savePatchDir && !options.saveBundleDir && !patchPath && !uncommittedTarPath) {
          return yield* Effect.fail(new Fault({
            code: "VM_PATCH_SAVE_FAILED",
            message: `No patch or uncommitted archive could be saved for ${repo.path} on VM ${options.vmId}.`,
            details: { vmId: options.vmId, repoPath: repo.path },
          }));
        }

        savedBundles.push({
          repoPath: repo.path,
          repoSlug: slug,
          ...(bundlePath ? { bundlePath } : {}),
          ...(patchPath ? { patchPath } : {}),
          ...(uncommittedTarPath ? { uncommittedTarPath } : {}),
        });
      }
      return { dirtyRepos, savedBundles };
    }

    if (options.allowDirty) {
      return { dirtyRepos, savedBundles: [] };
    }

    yield* emitLifecycleEventBestEffort({
      eventType: "dirty_blocked",
      details: {
        vmId: options.vmId,
        repoCount: dirtyRepos.length,
        repos: dirtyRepos.map((repo) => repo.path),
      },
    });
    return yield* Effect.fail(new Fault({
      code: "VM_DIRTY_WORKTREE",
      message: `Refusing to tear down VM "${options.vmId}": ${dirtyRepos.length} repo(s) have uncommitted changes or unpushed commits.`,
      nextStep: "save-bundle-or-allow-dirty",
      details: {
        vmId: options.vmId,
        dirtyRepos,
        nextCommand: `cursor-use vm down --id ${options.vmId} --save-bundle ./rescued-bundles`,
      },
    }));
  });
}

export const vmExec = Effect.fn("vm.exec")(function* (options: VmExecOptions) {
    const config = yield* loadUserConfig();
    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const timeoutSeconds = options.timeoutSeconds ?? 600;
    const { shellExpr, detach, logTarget } = yield* operations.validate(() => {
      const hasCmd = options.command !== undefined && options.command.trim().length > 0;
      const hasArgv = options.argv !== undefined && options.argv.length > 0;
      assertInput(hasCmd !== hasArgv, "Provide either `-- <cmd...>` positional arguments or `--command <shell-cmd>`, not both.");
      assertInput(Number.isInteger(timeoutSeconds) && timeoutSeconds >= 1 && timeoutSeconds <= 3600, "--timeout must be between 1 and 3600 seconds.");
      if (options.detach) {
        assertInput(
          !options.stdin && options.stdinFile === undefined && !options.raw && !options.release,
          "--detach cannot be combined with --stdin, --stdin-file, --raw, or --release.",
        );
      }
      if (options.cwd !== undefined) {
        assertInput(options.cwd.length > 0 && !/[\0\r\n]/.test(options.cwd), "Invalid --cwd path.");
      }
      const isDetach = Boolean(options.detach);
      if (options.logFile !== undefined) {
        assertInput(isDetach, "--log-file requires --detach.");
      }
      if (isDetach) {
        assertInput(!options.stdin && options.stdinFile === undefined, "Do not combine --detach with --stdin or --stdin-file.");
        assertInput(!options.release, "Do not combine --detach with --release (releasing the lease allows the VM to freeze while background work runs).");
      }
      const validatedLog = isDetach ? (options.logFile !== undefined ? validateRemoteSyncPath(options.logFile) : "/dev/null") : undefined;
      const baseExpr = hasCmd ? options.command! : options.argv!.map(shellQuote).join(" ");
      const envHydrate = '_cu_env="${CURSOR_USE_ENV_FILE:-$HOME/.config/cursor-use/env.sh}"; if [ -f "$_cu_env" ] && [ -r "$_cu_env" ]; then set -a; . "$_cu_env" >/dev/null 2>&1 || true; set +a; fi; ';
      const innerExpr = options.cwd
        ? `${options.ensureCwdExists ? `mkdir -p -- ${shellQuote(options.cwd)} && ` : ""}cd -- ${shellQuote(options.cwd)} && ${baseExpr}`
        : baseExpr;
      return {
        shellExpr: `${envHydrate}${innerExpr}`,
        detach: isDetach,
        logTarget: validatedLog,
      };
    });
    const stdinBytes = yield* resolveVmExecStdin({ stdin: options.stdin, stdinFile: options.stdinFile });

    const receiptStore = yield* ReceiptStore;
    if (options.agentId) {
      const receipts = yield* Effect.orElseSucceed(receiptStore.list(), () => [] as ReadonlyArray<Receipt>);
      const match = receipts.find((r) => r.agentId === options.agentId && r.state === "submitted");
      if (match) yield* assertSshSupportedForTarget(match, "exec");
    }

    const ready = options.preResolvedTarget?.host && options.preResolvedTarget.sshReachable
      ? { target: options.preResolvedTarget, woken: false, rolloverGrace: false }
      : yield* ensureSshTargetReady({
          name: options.name,
          agentId: options.agentId,
          requestId: options.requestId,
          sshUser,
          sshUsers,
          explicitSshUser,
          tailscaleTag,
          connectTimeoutSeconds,
        });
    const { target, woken } = ready;
    yield* assertSshSupportedForTarget(target, "exec");
    if (!target.sshReachable || !target.host) {
      return yield* Effect.fail(new Fault({
        code: "VM_SSH_UNREACHABLE",
        message: "Target Cloud VM is not reachable over Tailscale SSH. Verify Tailscale SSH connectivity or use `cursor-use agents follow-up`.",
        nextStep: "check-tailscale-ssh",
        details: { agentId: target.agentId, requestId: target.requestId, host: target.host },
      }));
    }
    const host = target.host;
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
    const transport = yield* VmTransport;
    const startMs = yield* Clock.currentTimeMillis;
    const remoteCommand = detach
      ? buildDetachedLaunchCommand(`${REMOTE_PATH_SH}; ${shellExpr}`, logTarget!)
      : `bash -lc ${shellQuote(`${REMOTE_PATH_SH}; ${shellExpr}`)}`;
    const remoteExec = transport.sshExec({
      host,
      user: targetSshUser,
      remoteCommand,
      connectTimeoutSeconds,
      timeoutSeconds: detach ? Math.min(timeoutSeconds, 30) : timeoutSeconds,
      streamRaw: detach ? false : options.raw,
      stdin: stdinBytes,
    });
    const guardedExec = withSlidingLeaseRenewal(host, targetSshUser, connectTimeoutSeconds, remoteExec);
    const execResult = yield* ready.rolloverGrace
      ? Effect.gen(function* () {
          const attempt = yield* Effect.result(guardedExec);
          if (attempt._tag === "Success") return attempt.success;
          // Rollover removes /tmp/cursor-use-lease.expires before the new run is stamped.
          if (attempt.failure instanceof Fault && attempt.failure.code === "VM_LEASE_INACTIVE") {
            return yield* remoteExec;
          }
          return yield* Effect.fail(attempt.failure);
        })
      : guardedExec;
    const durationMs = Math.max(0, (yield* Clock.currentTimeMillis) - startMs);

    let released = false;
    if (options.release) {
      const rmRes = yield* Effect.result(transport.sshExec({
        host,
        user: targetSshUser,
        remoteCommand: buildIdleReleaseRemoteCommand(target, targetSshUser),
        connectTimeoutSeconds,
        timeoutSeconds: 10,
      }));
      released = rmRes._tag === "Success" && rmRes.success.exitCode === 0;
      if (released && target.agentId) {
        const relEpoch = !target.leased && target.idleSinceEpoch ? target.idleSinceEpoch : Math.floor((yield* Clock.currentTimeMillis) / 1000);
        yield* Effect.ignore((yield* ReceiptStore).recordVmByAgent(target.agentId, {
          expiresAtEpoch: 0,
          leaseRunId: undefined,
          idleSinceEpoch: relEpoch,
        }));
      }
    }

    const parsedPid = detach && execResult.exitCode === 0
      ? Number.parseInt(execResult.stdout.trim().split(/\s+/).at(-1) ?? "", 10)
      : undefined;
    const payload = {
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.runId ? { runId: target.runId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host,
      sshUser: targetSshUser,
      exitCode: execResult.exitCode,
      stdout: execResult.stdout,
      stderr: execResult.stderr,
      durationMs,
      ...(stdinBytes !== undefined ? { stdinBytes: stdinBytes.byteLength } : {}),
      ...(detach ? {
        detached: true as const,
        ...(parsedPid !== undefined && Number.isInteger(parsedPid) && parsedPid > 0 ? { remotePid: parsedPid } : {}),
        logFile: logTarget!,
      } : {}),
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

export type VmSyncOptions = {
  readonly name?: string | undefined;
  readonly direction: "push" | "pull";
  readonly source: string;
  readonly destination: string;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly deleteExtraneous?: boolean | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
  readonly maxRetries?: number | undefined;
  readonly preResolvedTarget?: ResolvedVmTarget | undefined;
};

const TRANSIENT_RSYNC_EXIT_CODES = new Set([12, 23, 24, 30, 35, 255]);

export function normalizePushSyncOperands(
  localPath: string,
  remotePath: string,
  driver: "rsync" | "scp",
  localIsDirectory: boolean,
): { readonly localOperand: string; readonly remoteOperand: string; readonly remoteParentDir?: string | undefined } {
  if (driver === "rsync" && localIsDirectory && !localPath.endsWith("/") && !remotePath.endsWith("/")) {
    // Normalize `vm push ./dir /remote/dir` -> `./dir/` + `/remote/dir/` so retries or pre-existing
    // `/remote/dir` never nest `/remote/dir/dir/...` while `vm push ./dir /remote/parent/` keeps `/remote/parent/dir`.
    return {
      localOperand: `${localPath}/`,
      remoteOperand: `${remotePath}/`,
      remoteParentDir: remotePath,
    };
  }
  const slashIdx = remotePath.lastIndexOf("/");
  const parent = remotePath.endsWith("/")
    ? remotePath.replace(/\/+$/, "") || undefined
    : (slashIdx > 0 ? remotePath.slice(0, slashIdx) : undefined);
  return {
    localOperand: localPath,
    remoteOperand: remotePath,
    ...(parent && parent !== "." && parent !== "~" ? { remoteParentDir: parent } : {}),
  };
}

export const vmSync = Effect.fn("vm.sync")(function* (options: VmSyncOptions) {
    const config = yield* loadUserConfig();
    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const localPath = yield* operations.validate(() =>
      normalizeLocalSyncOperand(options.direction === "push" ? options.source : options.destination),
    );
    const remotePath = yield* operations.validate(() =>
      validateRemoteSyncPath(options.direction === "push" ? options.destination : options.source),
    );
    const maxAttempts = (options.maxRetries ?? 2) + 1;
    yield* operations.validate(() => {
      assertInput(Number.isInteger(maxAttempts) && maxAttempts >= 1 && maxAttempts <= 6, "--retries must be between 0 and 5.");
    });

    const startMs = yield* Clock.currentTimeMillis;
    if (options.direction === "push" && options.agentId) {
      const receiptStore = yield* ReceiptStore;
      const receipts = yield* Effect.orElseSucceed(receiptStore.list(), () => [] as ReadonlyArray<Receipt>);
      const match = receipts.find((r) => r.agentId === options.agentId && r.state === "submitted");
      if (match) yield* assertSshSupportedForTarget(match, "push");
    }
    const initialTarget = options.preResolvedTarget ?? (yield* resolveTargetVm({
      name: options.name,
      offOk: options.direction === "pull",
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      sshUsers,
      explicitSshUser,
      tailscaleTag,
      connectTimeoutSeconds,
    }));
    if (options.direction === "push") {
      yield* assertSshSupportedForTarget(initialTarget, "push");
    }

    if (options.direction === "pull" && (!initialTarget.sshReachable || !initialTarget.host) && initialTarget.agentId) {
      const normalizedArtifact = remotePath.startsWith("/opt/cursor/artifacts/")
        ? `artifacts/${remotePath.slice("/opt/cursor/artifacts/".length)}`
        : remotePath.startsWith("artifacts/")
          ? remotePath
          : undefined;
      if (normalizedArtifact && (yield* hasConfiguredCursorApiKey)) {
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
          offOk: options.direction === "pull",
          agentId: options.agentId,
          requestId: options.requestId,
          sshUser,
          sshUsers,
          explicitSshUser,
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
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
    const driver = target.syncDriver === "rsync" ? "rsync" : "scp";
    const localIsDir = options.direction === "push"
      && Boolean(statSync(localPath, { throwIfNoEntry: false })?.isDirectory());
    const pushNorm = options.direction === "push"
      ? normalizePushSyncOperands(localPath, remotePath, driver, localIsDir)
      : undefined;
    const effectiveLocal = pushNorm ? pushNorm.localOperand : localPath;
    const effectiveRemote = pushNorm ? pushNorm.remoteOperand : remotePath;
    const remoteSpec = `${targetSshUser}@${host}:${effectiveRemote}`;
    const transferSrc = options.direction === "push" ? effectiveLocal : remoteSpec;
    const transferDst = options.direction === "push" ? remoteSpec : effectiveLocal;

    if (pushNorm?.remoteParentDir && localIsDir) {
      yield* Effect.ignore(transport.sshExec({
        host,
        user: targetSshUser,
        remoteCommand: `mkdir -p -- ${shellQuote(pushNorm.remoteParentDir)}`,
        connectTimeoutSeconds,
        timeoutSeconds: Math.max(connectTimeoutSeconds + 8, 15),
      }));
    }

    let attempts = 0;
    let lastRes: ExecResult | undefined;
    let lastFault: Fault | undefined;
    while (attempts < maxAttempts) {
      attempts++;
      const step = yield* Effect.result(withSlidingLeaseRenewal(
        host,
        targetSshUser,
        connectTimeoutSeconds,
        driver === "rsync"
          ? transport.rsyncTransfer({
              source: transferSrc,
              destination: transferDst,
              connectTimeoutSeconds,
              deleteExtraneous: options.deleteExtraneous,
              ...(attempts > 1 ? { disableMux: true } : {}),
            })
          : transport.scpTransfer({
              source: transferSrc,
              destination: transferDst,
              connectTimeoutSeconds,
            }),
      ));
      if (step._tag === "Success") {
        lastRes = step.success;
        lastFault = undefined;
        if (lastRes.exitCode === 0) break;
        const retryableExit = driver === "rsync" ? TRANSIENT_RSYNC_EXIT_CODES.has(lastRes.exitCode) : lastRes.exitCode === 1;
        if (!retryableExit || attempts >= maxAttempts) break;
      } else {
        lastFault = step.failure;
        const retryableFault = lastFault.code === "VM_SYNC_ERROR" || lastFault.code === "WAIT_TIMEOUT";
        if (!retryableFault || attempts >= maxAttempts) break;
      }
      yield* Effect.sleep(500 * 2 ** (attempts - 1));
    }

    if (lastFault) return yield* Effect.fail(lastFault);
    if (!lastRes || lastRes.exitCode !== 0) {
      const hint = lastRes?.exitCode === 11 || /No such file or directory/i.test(lastRes?.stderr ?? "")
        ? "Ensure the remote parent directory exists first (e.g. via `vm exec -- mkdir -p <parent>`); for directory trees, a trailing slash on `<local-dir>/` syncs contents directly into `<remote-dir>`."
        : undefined;
      return yield* Effect.fail(new Fault({
        code: "VM_SYNC_FAILED",
        message: `vm ${options.direction} via ${driver} failed with exit code ${lastRes?.exitCode ?? -1} after ${attempts} attempt(s).`,
        details: {
          direction: options.direction,
          driver,
          host,
          sshUser: targetSshUser,
          attempts,
          ...(driver === "rsync" ? { partialRetained: true } : {}),
          ...(hint ? { hint } : {}),
          exitCode: lastRes?.exitCode ?? -1,
          stdout: lastRes?.stdout ?? "",
          stderr: lastRes?.stderr ?? "",
        },
      }));
    }
    const warnings: string[] = [];
    if (options.direction === "push" && isVolatileRemotePath(remotePath)) {
      const msg = `Remote path ${remotePath} is on volatile storage and may be wiped across VM sleep/wake; prefer ~/work/<project>.`;
      warnings.push(msg);
      process.stderr.write(`WARNING: ${msg}\n`);
    }
    return {
      direction: options.direction,
      driver,
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host,
      sshUser: targetSshUser,
      source: options.source,
      destination: options.destination,
      ...(attempts > 1 ? { attempts } : {}),
      durationMs: Math.max(0, (yield* Clock.currentTimeMillis) - startMs),
      ...(attempts > 1 ? { attempts } : {}),
      woken,
      ...(!woken ? { tokensBurned: 0 } : {}),
      ...(warnings.length > 0 ? { warnings } : {}),
    };
});

export type VmSshOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly printOnly?: boolean | undefined;
  readonly preResolvedTarget?: ResolvedVmTarget | undefined;
};

export function vmSsh(options: VmSshOptions) {
  return Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const transport = yield* VmTransport;
    const willRunInteractive = !options.printOnly && transport.isInteractiveTty();
    const receiptStore = yield* ReceiptStore;
    if (options.agentId) {
      const receipts = yield* Effect.orElseSucceed(receiptStore.list(), () => [] as ReadonlyArray<Receipt>);
      const match = receipts.find((r) => r.agentId === options.agentId && r.state === "submitted");
      if (match) yield* assertSshSupportedForTarget(match, "ssh");
    }
    const { target } = willRunInteractive
      ? (options.preResolvedTarget?.host && options.preResolvedTarget.sshReachable
          ? { target: options.preResolvedTarget }
          : yield* ensureSshTargetReady({
              name: options.name,
              agentId: options.agentId,
              requestId: options.requestId,
              sshUser,
              sshUsers,
              explicitSshUser,
              tailscaleTag,
              connectTimeoutSeconds,
            }))
      : {
          target: options.preResolvedTarget ?? (yield* resolveTargetVm({
            name: options.name,
            agentId: options.agentId,
            requestId: options.requestId,
            sshUser,
            sshUsers,
            explicitSshUser,
            tailscaleTag,
            connectTimeoutSeconds,
          })),
        };
    yield* assertSshSupportedForTarget(target, "ssh");
    if (!target.sshReachable || !target.host) {
      return yield* Effect.fail(new Fault({
        code: "VM_SSH_UNREACHABLE",
        message: "Target Cloud VM is not reachable over Tailscale SSH.",
        details: { agentId: target.agentId, requestId: target.requestId, host: target.host },
      }));
    }
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
    const connectionInfo = {
      ...(target.agentId ? { agentId: target.agentId } : {}),
      ...(target.runId ? { runId: target.runId } : {}),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      host: target.host,
      ...(target.remoteHostname ? { remoteHostname: target.remoteHostname } : {}),
      sshUser: targetSshUser,
      target: `${targetSshUser}@${target.host}`,
      sshCommand: `ssh -o StrictHostKeyChecking=accept-new ${targetSshUser}@${target.host}`,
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
      targetSshUser,
      connectTimeoutSeconds,
      transport.sshInteractive({ host: target.host, user: targetSshUser, connectTimeoutSeconds }),
    );
    return { ...connectionInfo, interactiveSessionRan: true, exitCode };
  });
}

export type VmDownOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly pullArtifactsDir?: string | undefined;
  readonly requireFinishedArtifacts?: ReadonlyArray<string> | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
  readonly archive?: boolean | undefined;
  readonly saveBundleDir?: string | undefined;
  readonly savePatchDir?: string | undefined;
  readonly allowDirty?: boolean | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly waitTimeoutSeconds?: number | undefined;
  readonly preResolvedTarget?: ResolvedVmTarget | undefined;
};

export function normalizeRequiredArtifactRelPath(raw: string): string {
  let cleaned = raw.trim().replace(/^\/+/, "");
  if (cleaned.startsWith("opt/cursor/artifacts/")) {
    cleaned = cleaned.slice("opt/cursor/artifacts/".length).replace(/^\/+/, "");
  }
  if (cleaned.startsWith("artifacts/")) {
    cleaned = cleaned.slice("artifacts/".length).replace(/^\/+/, "");
  }
  return cleaned.replace(/^\/+/, "");
}

export type VmDownLifecycleHooks<RHook = never> = {
  readonly cascadeRevokeParent: (input: {
    readonly parentAgentId: string;
    readonly stateDir: string;
  }) => Effect.Effect<{
    readonly revokedDelegationIds: ReadonlyArray<string>;
    readonly releasedChildCount: number;
  }, Fault, RHook>;
};

export type VmReconcileLifecycleHooks<RHook = never> = {
  readonly completeDelegation: (input: {
    readonly delegationId: string;
    readonly ownerId: string;
    readonly parentAgentId: string;
    readonly pid?: number | undefined;
    readonly stateDir: string;
  }) => Effect.Effect<unknown, Fault, RHook>;
};

export const vmDownCore = Effect.fn("vm.down")(function* <RHook = never>(
  options: VmDownOptions,
  hooks: VmDownLifecycleHooks<RHook>,
) {
    const config = yield* loadUserConfig();
    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
      resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
    );
    const waitTimeoutSeconds = options.waitTimeoutSeconds ?? 35;
    const requiredArtifactPaths = yield* operations.validate(() => {
      assertInput(
        Number.isInteger(waitTimeoutSeconds) && waitTimeoutSeconds >= 5 && waitTimeoutSeconds <= 1800,
        "--wait-timeout must be between 5 and 1800 seconds.",
      );
      if (!options.requireFinishedArtifacts || options.requireFinishedArtifacts.length === 0) {
        return [] as ReadonlyArray<string>;
      }
      const normalized: string[] = [];
      for (const raw of options.requireFinishedArtifacts) {
        const rel = normalizeRequiredArtifactRelPath(raw);
        assertInput(
          rel.length > 0 && !rel.split("/").some((part) => part === ".." || part === "." || part === ""),
          `Invalid --require-finished-artifacts path "${raw}".`,
        );
        if (!normalized.includes(rel)) normalized.push(rel);
      }
      return normalized;
    });
    const hasRequiredFinishedArtifacts = requiredArtifactPaths.length > 0;
    const artifactsRoot = options.pullArtifactsDir !== undefined
      ? yield* operations.validate(() => prepareArtifactsRoot(options.pullArtifactsDir!))
      : undefined;

    const target = options.preResolvedTarget ?? (yield* resolveTargetVm({
      name: options.name,
      offOk: true,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      sshUsers,
      explicitSshUser,
      tailscaleTag,
      connectTimeoutSeconds,
    }));
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
    const hasApiKey = yield* hasConfiguredCursorApiKey;
    if (artifactsRoot !== undefined && (!target.agentId || !hasApiKey)) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: "--pull-artifacts on `vm down` requires a known agentId and CURSOR_API_KEY.",
      }));
    }
    if (hasRequiredFinishedArtifacts && (!target.agentId || !hasApiKey)) {
      return yield* Effect.fail(new Fault({
        code: "INVALID_INPUT",
        message: "--require-finished-artifacts on `vm down` requires a known agentId and CURSOR_API_KEY.",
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

    let savedBundles: ReadonlyArray<SavedBundleEntry> = [];
    if (target.host && !isWindowsEnvName(target.environmentName ?? target.target)) {
      const gate = yield* runDirtyWorktreeGate({
        host: target.host,
        sshUser: targetSshUser,
        vmId: target.agentId ?? target.vmName ?? target.host,
        connectTimeoutSeconds,
        saveBundleDir: options.saveBundleDir,
        savePatchDir: options.savePatchDir,
        allowDirty: options.allowDirty,
      });
      savedBundles = gate.savedBundles;
    }

    let releaseMethod: "ssh-lease-file" | "api-cancel" | "already-idle" | "observed_finished" | undefined;
    if (target.host) {
      const rmRes = yield* Effect.result(transport.sshExec({
        host: target.host,
        user: targetSshUser,
        remoteCommand: buildIdleReleaseRemoteCommand(target, targetSshUser),
        connectTimeoutSeconds,
        timeoutSeconds: Math.max(connectTimeoutSeconds + 12, 20),
      }));
      if (rmRes._tag === "Success" && rmRes.success.exitCode === 0) {
        releaseMethod = "ssh-lease-file";
      }
    }

    let terminalStatus: string | undefined;
    let usageSummary: unknown;
    let leaseRunId = target.runId;
    const downloadedArtifacts: Array<{ artifactPath: string } & DownloadReceipt> = [];

    const verifyRequiredFinishedArtifacts = (
      agentId: string,
      runId: string | undefined,
      observedTerminalStatus: string | undefined,
      listedItems: ReadonlyArray<{ readonly path: string; readonly sizeBytes?: number | undefined }>,
    ) =>
      Effect.gen(function* () {
        if (!hasRequiredFinishedArtifacts) return;
        if (observedTerminalStatus !== "FINISHED") {
          return yield* Effect.fail(new Fault({
            code: "RUN_UNSUCCESSFUL",
            message: `Refusing to archive VM "${agentId}" with --require-finished-artifacts because run ended with ${observedTerminalStatus ?? "unknown"} (expected FINISHED).`,
            details: { agentId, runId, terminalStatus: observedTerminalStatus, requiredArtifacts: requiredArtifactPaths },
          }));
        }
        const byNormalizedPath = new Map<string, { readonly path: string; readonly sizeBytes: number }>();
        for (const item of listedItems) {
          const norm = normalizeRequiredArtifactRelPath(item.path);
          if (norm.length > 0) {
            byNormalizedPath.set(norm, { path: item.path, sizeBytes: item.sizeBytes ?? 0 });
          }
        }
        const missingOrEmpty: string[] = [];
        for (const reqRel of requiredArtifactPaths) {
          const found = byNormalizedPath.get(reqRel);
          if (!found || found.sizeBytes <= 0) {
            missingOrEmpty.push(reqRel);
          }
        }
        if (missingOrEmpty.length > 0) {
          return yield* Effect.fail(new Fault({
            code: "ARTIFACT_MISSING",
            message: `Refusing to archive VM "${agentId}": required finished S3 artifact(s) missing or empty (sizeBytes <= 0): ${missingOrEmpty.join(", ")}.`,
            details: { agentId, runId, missingOrEmpty, requiredArtifacts: requiredArtifactPaths },
          }));
        }
      });

    if (target.agentId && hasApiKey) {
      const agent = yield* operations.getAgent(target.agentId);
      if (!leaseRunId && hasRequiredFinishedArtifacts) {
        leaseRunId = agent.latestRunId;
      }
      if (leaseRunId) {
        const initialRun = yield* operations.getRun(target.agentId, leaseRunId);
        if (operations.terminalRunStatuses.has(initialRun.status)) {
          terminalStatus = initialRun.status;
          releaseMethod = releaseMethod ?? (hasRequiredFinishedArtifacts ? "observed_finished" : "already-idle");
        } else {
          if (releaseMethod !== "ssh-lease-file" && !hasRequiredFinishedArtifacts) {
            yield* operations.cancelRun(target.agentId, leaseRunId);
            releaseMethod = "api-cancel";
          }
          const deadline = (yield* Clock.currentTimeMillis) + waitTimeoutSeconds * 1000;
          while ((yield* Clock.currentTimeMillis) < deadline) {
            const run = yield* operations.getRun(target.agentId, leaseRunId);
            if (operations.terminalRunStatuses.has(run.status)) {
              terminalStatus = run.status;
              releaseMethod ??= "observed_finished";
              break;
            }
            yield* Effect.sleep(2_000);
          }
          if (!terminalStatus && !hasRequiredFinishedArtifacts) {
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
              message: hasRequiredFinishedArtifacts
                ? "Cloud run did not reach FINISHED before --wait-timeout deadline (cancelRun suppressed by --require-finished-artifacts)."
                : "Requested VM release/cancellation, but the cloud run did not reach a terminal status before deadline.",
              details: { agentId: target.agentId, runId: leaseRunId, releaseMethod },
            }));
          }
        }
        const summaryRes = artifactsRoot !== undefined
          ? { _tag: "Success" as const, success: yield* operations.agentResult(target.agentId, leaseRunId) }
          : yield* Effect.result(operations.agentResult(target.agentId, leaseRunId));
        let observedArtifactItems: ReadonlyArray<{ readonly path: string; readonly sizeBytes?: number | undefined }> | undefined;
        if (summaryRes._tag === "Success") {
          usageSummary = summaryRes.success.usage;
          terminalStatus = terminalStatus ?? summaryRes.success.run.status;
          observedArtifactItems = summaryRes.success.artifacts.items;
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
        if (hasRequiredFinishedArtifacts) {
          releaseMethod ??= "observed_finished";
          const itemsToVerify = observedArtifactItems ?? (yield* operations.listArtifacts(target.agentId)).items;
          yield* verifyRequiredFinishedArtifacts(target.agentId, leaseRunId, terminalStatus, itemsToVerify);
        }
      } else {
        if (hasRequiredFinishedArtifacts) {
          return yield* Effect.fail(new Fault({
            code: "RUN_UNSUCCESSFUL",
            message: `Cannot verify --require-finished-artifacts on VM "${target.agentId}" because no runId / latestRunId was found.`,
            details: { agentId: target.agentId, requiredArtifacts: requiredArtifactPaths },
          }));
        }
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
    if (target.agentId) {
      const livePin = yield* Effect.orElseSucceed(store.getPin(target.agentId), () => undefined);
      if (livePin) revokePinCallerKeys(livePin);
    }
    if (options.archive) {
      yield* operations.archiveAgent(target.agentId!);
      if (target.agentId) {
        yield* Effect.ignore(store.unpin({ agentId: target.agentId, reason: "archived" }));
      }
      archived = true;
    }
    if (target.agentId) {
      const nowEpoch = Math.floor((yield* Clock.currentTimeMillis) / 1000);
      const preservedIdle = !target.leased && target.idleSinceEpoch ? target.idleSinceEpoch : undefined;
      yield* Effect.ignore(store.recordVmByAgent(target.agentId, {
        expiresAtEpoch: 0,
        leaseRunId: undefined,
        ...(preservedIdle !== undefined
          ? { idleSinceEpoch: preservedIdle }
          : (releaseMethod === "ssh-lease-file" || releaseMethod === "api-cancel" ? { idleSinceEpoch: nowEpoch } : {})),
      }));
    }
    let revokedDelegationIds: ReadonlyArray<string> = [];
    let cascadeReleasedChildCount = 0;
    if (target.agentId) {
      const dlgStore = yield* resolvePoolDelegationStore();
      const activeForParent = yield* Effect.orElseSucceed(
        dlgStore.listActiveForParent({ parentAgentId: target.agentId }),
        () => [] as const,
      );
      if (activeForParent.length > 0) {
        const cascaded = yield* hooks.cascadeRevokeParent({
          parentAgentId: target.agentId,
          stateDir: dlgStore.stateDir ?? defaultStateDir(),
        });
        revokedDelegationIds = cascaded.revokedDelegationIds;
        cascadeReleasedChildCount = cascaded.releasedChildCount;
      }
    }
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
      ...(savedBundles.length > 0 ? { savedBundles } : {}),
      ...(revokedDelegationIds.length > 0 ? { revokedDelegationIds, cascadeReleasedChildCount } : {}),
    };
});

export const adoptLaunchedVmReady = Effect.fn("vm.adoptLaunchedVmReady")(function* (input: {
  readonly agentId: string;
  readonly runId: string;
  readonly requestId: string;
  readonly createdAt: string;
  readonly envName: string;
  readonly vmName?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly timeoutSeconds?: number | undefined;
}) {
  const config = yield* loadUserConfig();
  const { ttlSeconds, sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
    resolveVmDefaults(config, { ttlSeconds: input.ttlSeconds }),
  );
  const timeoutSeconds = input.timeoutSeconds ?? DEFAULT_VM_UP_TIMEOUT_SECONDS;
  const createdMs = Date.parse(input.createdAt);
  const minStartedAtEpoch = Number.isFinite(createdMs)
    ? Math.floor(createdMs / 1000) - 5
    : Math.floor((yield* Clock.currentTimeMillis) / 1000) - 5;
  const expectedNonce = deriveRequestNonce(input.requestId) ?? input.requestId;

  const ready = yield* waitForVmReady({
    agentId: input.agentId,
    runId: input.runId,
    expectedNonce,
    requestId: input.requestId,
    sshUser,
    sshUsers,
    explicitSshUser,
    tailscaleTag,
    connectTimeoutSeconds,
    timeoutSeconds,
    preExistingHosts: new Set<string>(),
    minStartedAtEpoch,
  });

  const launchedSshUser = explicitSshUser
    ? sshUser
    : (ready.sshUser ?? (isSafeCandidateSshUser(ready.readyMeta?.user) ? ready.readyMeta!.user : sshUser));

  const transport = yield* VmTransport;
  const latestPeers = yield* transport.tailscalePeers();
  const verifiedHost = ready.host && isVerifiedTailscalePeerHost(latestPeers, ready.host, tailscaleTag)
    ? ready.host
    : undefined;

  if (!verifiedHost) {
    return yield* Effect.fail(new Fault({
      code: "POOL_WAKE_FAILED",
      message: `Adopted VM "${input.agentId}" did not establish a verified Tailscale SSH address.`,
    }));
  }

  const stamped = yield* stampAndRecordVmLease({
    host: verifiedHost,
    sshUser: launchedSshUser,
    connectTimeoutSeconds,
    ttlSeconds,
    agentId: input.agentId,
    expectedNonce,
    runId: input.runId,
    requestId: input.requestId,
    environmentName: input.envName,
    target: input.envName,
    vmName: input.vmName,
  });

  const nowEpoch = yield* currentEpochSeconds;
  const expiresAtEpoch = stamped.reachable
    ? stamped.expiresAtEpoch
    : (ready.readyMeta?.expiresAtEpoch ?? (nowEpoch + ttlSeconds));
  return {
    agentId: input.agentId,
    runId: input.runId,
    requestId: input.requestId,
    host: verifiedHost,
    ...(stamped.reachable && stamped.remoteHostname ? { hostname: stamped.remoteHostname } : {}),
    sshUser: launchedSshUser,
    syncDriver: stamped.reachable ? stamped.syncDriver : ("rsync" as const),
    expiresAtEpoch,
  };
});

function stampAndRecordVmLease(options: {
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
  readonly vmName?: string | undefined;
  readonly labels?: Readonly<Record<string, string>> | undefined;
  readonly startedAtEpoch?: number | undefined;
}) {
  return Effect.gen(function* () {
    const stamped = yield* stampVmLeaseOverSsh(options).pipe(
      Effect.provideService(UpRef, { ids: extractVmIdent(options) }),
    );
    if (stamped.reachable) {
      const store = yield* ReceiptStore;
      yield* Effect.ignore(store.recordVmByAgent(options.agentId, {
        host: options.host,
        hostname: stamped.remoteHostname,
        sshUser: options.sshUser,
        transport: "ssh",
        syncDriver: stamped.syncDriver,
        ...extractVmIdent({
          ...options,
          startedAtEpoch: options.startedAtEpoch ?? stamped.nowEpoch,
        }),
        expiresAtEpoch: stamped.expiresAtEpoch,
        ...(options.runId ? { leaseRunId: options.runId } : {}),
        idleSinceEpoch: undefined,
      }));
    }
    return stamped;
  });
}

export type VmPinOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly host?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly maxHours?: number | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly rolloverJitterSeconds?: number | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly connectTimeoutSeconds?: number | undefined;
  readonly preResolvedTarget?: ResolvedVmTarget | undefined;
};

const CALLER_KEY_FILE_NAME = `${["mag", "pie"].join("")}-ephem.key`;

function isExecutableRegularFile(path: string): boolean {
  try {
    const st = lstatSync(path);
    if (!st.isFile() || st.isSymbolicLink()) return false;
    return (st.mode & 0o111) !== 0;
  } catch {
    return false;
  }
}

export function resolveCallerKeyHelper(explicit?: string | undefined): string | undefined {
  const fromEnv = Option.getOrUndefined(readCursorUseEnvSync().callerKeyHelper);
  const candidates = [
    explicit?.trim(),
    fromEnv,
    join(homedir(), ".local", "bin", "cursor-use-caller-key"),
    join(homedir(), ".local", "bin", `${["mag", "pie"].join("")}-caller-key`),
  ].filter((value): value is string => Boolean(value));
  for (const candidate of candidates) {
    if (isExecutableRegularFile(candidate)) return candidate;
  }
  return undefined;
}

function runCallerKeyHelper(helper: string, args: ReadonlyArray<string>): { readonly ok: boolean; readonly stdout: string } {
  const res = Bun.spawnSync([helper, ...args], { stdout: "pipe", stderr: "pipe", stdin: "ignore" });
  return {
    ok: res.exitCode === 0,
    stdout: new TextDecoder().decode(res.stdout).trim(),
  };
}

export const DEFAULT_CALLER_KEY_TTL_SEC = 86_400;
export const DEFAULT_CALLER_KEY_GRACE_SEC = 120;

export function resolveCallerKeyHelperPath(explicit?: string | undefined): string | undefined {
  return resolveCallerKeyHelper(explicit);
}

export function callerKeyGraceSeconds(ttlSec: number | undefined): number {
  const ttl = ttlSec && ttlSec > 0 ? ttlSec : DEFAULT_CALLER_KEY_TTL_SEC;
  return Math.min(DEFAULT_CALLER_KEY_GRACE_SEC, Math.max(15, Math.floor(ttl / 3)));
}

export type MintedCallerKey = {
  readonly apiKey: Redacted.Redacted<string>;
  readonly keyId: string;
  readonly expiresAt: string;
};

export function mintCallerKey(helperPath: string, label: string, ttlSec: number, nowEpoch = liveClockEpochSecondsSync()): MintedCallerKey {
  const ttl = Math.max(60, Math.floor(ttlSec));
  const minted = runCallerKeyHelper(helperPath, ["mint", "--label", label, "--ttl", String(ttl)]);
  if (!minted.ok || minted.stdout.length === 0) {
    throw new Fault({ code: "CALLER_KEY_MINT_FAILED", message: "Caller-key helper mint failed." });
  }
  const text = minted.stdout.trim();
  if (text.startsWith("{")) {
    try {
      const parsed = JSON.parse(text) as { apiKey?: unknown; keyId?: unknown; expiresAt?: unknown };
      if (typeof parsed.apiKey === "string" && parsed.apiKey.length > 0) {
        const keyId = typeof parsed.keyId === "string" && parsed.keyId.length > 0 ? parsed.keyId : label;
        const expiresAt = typeof parsed.expiresAt === "string" && parsed.expiresAt.length > 0
          ? parsed.expiresAt
          : new Date((nowEpoch + ttl) * 1000).toISOString();
        return { apiKey: Redacted.make(parsed.apiKey), keyId, expiresAt };
      }
    } catch {
      // helper returned a raw key, not a JSON envelope
    }
  }
  return {
    apiKey: Redacted.make(text),
    keyId: label,
    expiresAt: new Date((nowEpoch + ttl) * 1000).toISOString(),
  };
}

export function installCallerKeyOnVm(input: {
  readonly host: string;
  readonly sshUser: string;
  readonly apiKey: SecretInput;
  readonly ephemeralRoot: string;
  readonly transport: typeof VmTransport.Service;
}) {
  const rawApiKey = unwrapSecret(input.apiKey);
  if (!rawApiKey) {
    return Effect.fail(new Fault({
      code: "CALLER_KEY_INSTALL_FAILED",
      message: "Refusing to install an empty or wiped ephemeral caller key.",
    }));
  }
  const body = rawApiKey.endsWith("\n") ? rawApiKey : `${rawApiKey}\n`;
  return input.transport.sshExec({
    host: input.host,
    user: input.sshUser,
    remoteCommand: buildCallerKeyInstallScript(input.ephemeralRoot),
    stdin: new TextEncoder().encode(body),
    connectTimeoutSeconds: 5,
    timeoutSeconds: 15,
  });
}

export function updateDelegatedMasterPinCallerKey(
  stateDir: string,
  agentId: string,
  patch: { readonly activeKeyId: string; readonly expiresAt?: string | undefined; readonly expiresAtEpoch?: number | undefined },
) {
  return Effect.gen(function* () {
    if (stateDir.trim().length === 0) {
      return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "stateDir is required to record the active caller key." }));
    }
    const store = yield* ReceiptStore;
    const pin = yield* store.getPin(agentId);
    if (!pin) {
      return yield* Effect.fail(new Fault({
        code: "NOT_FOUND",
        message: `No pin exists for ${agentId}.`,
      }));
    }
    const parsedExpires = patch.expiresAt !== undefined ? Math.floor(Date.parse(patch.expiresAt) / 1000) : undefined;
    const expiresAtEpoch = patch.expiresAtEpoch ?? (parsedExpires !== undefined && Number.isFinite(parsedExpires) ? parsedExpires : undefined);
    return yield* store.upsertPin({
      ...pin,
      callerKeyActiveLabel: patch.activeKeyId,
      ...(expiresAtEpoch !== undefined ? { callerKeyExpiresAtEpoch: expiresAtEpoch } : {}),
      updatedAt: yield* currentIsoTimestamp,
    });
  });
}

export function revokePinCallerKeys(pin: Pick<VmPin, "callerKeyHelper" | "callerKeyActiveLabel" | "previousCallerKeyLabel">): void {
  const helper = resolveCallerKeyHelper(pin.callerKeyHelper);
  if (!helper) return;
  for (const label of [pin.callerKeyActiveLabel, pin.previousCallerKeyLabel]) {
    if (!label) continue;
    try {
      runCallerKeyHelper(helper, ["revoke", "--label", label]);
    } catch {
      // best-effort key revocation
    }
  }
}

export function buildCallerKeyInstallScript(ephemeralRoot: string): string {
  const root = shellQuote(ephemeralRoot);
  return [
    "set -e",
    "umask 077",
    `EPHEM=${root}`,
    'if [ -L "$EPHEM" ]; then echo "refusing symlinked ephemeral root" >&2; exit 2; fi',
    'mkdir -p -m 0700 "$EPHEM"',
    `KEY_FILE="$EPHEM/${CALLER_KEY_FILE_NAME}"`,
    'TMP="$KEY_FILE.tmp.$$"',
    'cat > "$TMP"',
    'chmod 0600 "$TMP"',
    'mv -f "$TMP" "$KEY_FILE"',
  ].join("\n");
}

export function upsertDelegatedMasterPin(input: {
  readonly agentId: string;
  readonly vmName?: string | undefined;
  readonly host?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly envName?: string | undefined;
  readonly requestId?: string | undefined;
  readonly ttlSeconds: number;
  readonly maxHours?: number | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly callerKeyLabel?: string | undefined;
  readonly callerKeyTtlSeconds?: number | undefined;
  readonly callerKeyHelper?: string | undefined;
  readonly delegationEphemeralRoot?: string | undefined;
}) {
  return Effect.gen(function* () {
    const store = yield* ReceiptStore;
    const existing = yield* store.getPin(input.agentId);
    const nowEpoch = yield* currentEpochSeconds;
    const nowIso = new Date(nowEpoch * 1000).toISOString();
    const maxHours = input.maxHours ?? 48;
    const rolloverAfterSeconds = input.rolloverAfterSeconds ?? existing?.rolloverAfterSeconds ?? 84_600;
    const jitter = computeRolloverJitterOffsetSeconds(input.agentId, rolloverAfterSeconds);
    const maxExpiresAtEpoch = (existing?.status === "active" ? existing.pinnedAtEpoch : nowEpoch) + maxHours * 3600;
    return yield* store.upsertPin({
      agentId: input.agentId,
      ...(input.vmName || existing?.vmName ? { vmName: input.vmName ?? existing?.vmName } : {}),
      ...(existing?.labels ? { labels: existing.labels } : {}),
      ...(input.requestId || existing?.requestId ? { requestId: input.requestId ?? existing?.requestId } : {}),
      ...(input.envName || existing?.environmentName ? { environmentName: input.envName ?? existing?.environmentName } : {}),
      ...(existing?.target ? { target: existing.target } : {}),
      ...(input.host || existing?.host ? { host: input.host ?? existing?.host } : {}),
      ...(input.sshUser || existing?.sshUser ? { sshUser: input.sshUser ?? existing?.sshUser } : {}),
      ...(existing?.tailscaleTag ? { tailscaleTag: existing.tailscaleTag } : {}),
      ttlSeconds: input.ttlSeconds,
      maxHours,
      rolloverAfterSeconds,
      rolloverJitterSeconds: existing?.rolloverJitterSeconds ?? jitter,
      effectiveRolloverAfterSeconds: Math.max(60, rolloverAfterSeconds - (existing?.rolloverJitterSeconds ?? jitter)),
      status: "active",
      pinnedAt: existing?.status === "active" ? existing.pinnedAt : nowIso,
      pinnedAtEpoch: existing?.status === "active" ? existing.pinnedAtEpoch : nowEpoch,
      maxExpiresAt: new Date(maxExpiresAtEpoch * 1000).toISOString(),
      maxExpiresAtEpoch,
      updatedAt: nowIso,
      ...(existing?.rolloverCount !== undefined ? { rolloverCount: existing.rolloverCount } : {}),
      ...(input.callerKeyLabel ? { callerKeyLabel: input.callerKeyLabel } : {}),
      ...(input.callerKeyTtlSeconds !== undefined ? { callerKeyTtlSeconds: input.callerKeyTtlSeconds } : {}),
      ...(input.callerKeyHelper ? { callerKeyHelper: input.callerKeyHelper } : {}),
      ...(input.delegationEphemeralRoot ? { delegationEphemeralRoot: input.delegationEphemeralRoot } : {}),
      ...(existing?.callerKeyActiveLabel ? { callerKeyActiveLabel: existing.callerKeyActiveLabel } : {}),
      ...(existing?.callerKeyExpiresAtEpoch !== undefined ? { callerKeyExpiresAtEpoch: existing.callerKeyExpiresAtEpoch } : {}),
      ...(existing?.previousCallerKeyLabel ? { previousCallerKeyLabel: existing.previousCallerKeyLabel } : {}),
      ...(existing?.previousCallerKeyRevokeAfterEpoch !== undefined
        ? { previousCallerKeyRevokeAfterEpoch: existing.previousCallerKeyRevokeAfterEpoch }
        : {}),
    });
  });
}

export const vmPin = Effect.fn("vm.pin")(function* (options: VmPinOptions = {}) {
    const validName = options.name !== undefined ? yield* validateVmName(options.name) : undefined;
    const config = yield* loadUserConfig();
    const ttlSeconds = options.ttlSeconds ?? 3600;
    const maxHours = options.maxHours ?? 72;
    const rolloverAfterSeconds = options.rolloverAfterSeconds ?? 84_600;
    const maxJitterSeconds = options.rolloverJitterSeconds ?? DEFAULT_ROLLOVER_JITTER_WINDOW_SECONDS;

    const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      assertInput(
        Number.isInteger(maxHours) && maxHours >= 1 && maxHours <= 720,
        "--max-hours must be an integer between 1 and 720.",
      );
      assertInput(
        Number.isInteger(rolloverAfterSeconds) && rolloverAfterSeconds >= 60 && rolloverAfterSeconds <= 85_800,
        "--rollover-after must be an integer between 60 and 85800 seconds.",
      );
      assertInput(
        Number.isInteger(maxJitterSeconds) && maxJitterSeconds >= 0 && maxJitterSeconds <= 7_200,
        "--rollover-jitter must be an integer between 0 and 7200 seconds.",
      );
      return resolveVmDefaults(config, {
        ttlSeconds,
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
        connectTimeoutSeconds: options.connectTimeoutSeconds,
      });
    });

    const target = options.preResolvedTarget ?? (yield* resolveTargetVm({
      name: validName,
      host: options.host,
      agentId: options.agentId,
      requestId: options.requestId,
      sshUser,
      sshUsers,
      explicitSshUser,
      tailscaleTag,
      connectTimeoutSeconds,
      offOk: true,
    }));
    const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);

    if (!target.agentId) {
      return yield* Effect.fail(new Fault({
        code: "VM_IDENTITY_UNKNOWN",
        message: "Target Cloud VM has no known agentId; cannot persist a keeper pin.",
        details: { host: target.host, name: validName },
      }));
    }

    const store = yield* ReceiptStore;
    const existingPin = yield* store.getPin(target.agentId);
    const nowEpoch = yield* currentEpochSeconds;
    const nowIso = new Date(nowEpoch * 1000).toISOString();
    const maxExpiresAtEpoch = nowEpoch + maxHours * 3600;
    const maxExpiresAt = new Date(maxExpiresAtEpoch * 1000).toISOString();
    const vmName = validName ?? target.vmName ?? existingPin?.vmName;
    const labels = mergeLabels(existingPin?.labels, target.labels);
    const rolloverJitterOffset = computeRolloverJitterOffsetSeconds(
      target.agentId,
      rolloverAfterSeconds,
      maxJitterSeconds,
    );
    const effectiveRolloverAfterSeconds = Math.max(60, rolloverAfterSeconds - rolloverJitterOffset);

    let hotExtended = false;
    let expiresAtEpoch = target.expiresAtEpoch;
    let remainingSeconds = target.remainingSeconds;

    if (
      target.sshReachable
      && target.host
      && target.leased
      && target.remainingSeconds < Math.min(ttlSeconds, VM_LEASE_EXPIRING_THRESHOLD_SECONDS)
    ) {
      const stamped = yield* stampAndRecordVmLease({
        host: target.host,
        sshUser: targetSshUser,
        connectTimeoutSeconds,
        ttlSeconds,
        agentId: target.agentId,
        runId: target.runId,
        requestId: target.requestId,
        environmentName: target.environmentName,
        target: target.target,
        vmName,
        labels,
        startedAtEpoch: target.startedAtEpoch,
      });
      if (stamped.reachable) {
        hotExtended = true;
        expiresAtEpoch = stamped.expiresAtEpoch;
        remainingSeconds = Math.max(0, stamped.expiresAtEpoch - stamped.nowEpoch);
      }
    }

    const pin = yield* store.upsertPin({
      agentId: target.agentId,
      ...nameAndLabels(vmName, labels),
      ...(target.requestId ? { requestId: target.requestId } : {}),
      ...(target.environmentName ? { environmentName: target.environmentName } : {}),
      ...(target.target ? { target: target.target } : {}),
      ...(target.sshReachable && target.host ? { host: target.host } : {}),
      sshUser: targetSshUser,
      ...(tailscaleTag ? { tailscaleTag } : {}),
      ttlSeconds,
      maxHours,
      rolloverAfterSeconds,
      rolloverJitterSeconds: rolloverJitterOffset,
      effectiveRolloverAfterSeconds,
      status: "active",
      pinnedAt: nowIso,
      pinnedAtEpoch: nowEpoch,
      maxExpiresAt,
      maxExpiresAtEpoch,
      updatedAt: nowIso,
      ...(hotExtended ? { lastReconciledAt: nowIso, lastAction: "extended" } : {}),
      ...(existingPin?.status === "active" && existingPin.rolloverCount !== undefined
        ? { rolloverCount: existingPin.rolloverCount }
        : {}),
    });

    if (target.sshReachable && target.host && !isWindowsEnvName(target.environmentName ?? target.target)) {
      const transport = yield* VmTransport;
      const pinPayload = JSON.stringify({ agentId: target.agentId, pinnedAtEpoch: nowEpoch, maxExpiresAtEpoch });
      const pinCmd = [
        'mkdir -p -m 0700 "$HOME/.cursor-use"',
        `printf '%s\\n' ${shellQuote(pinPayload)} > "${VM_PIN_LOCK_PERSIST_PATH}.tmp.$$" && mv -f "${VM_PIN_LOCK_PERSIST_PATH}.tmp.$$" "${VM_PIN_LOCK_PERSIST_PATH}" && chmod 0600 "${VM_PIN_LOCK_PERSIST_PATH}"`,
        `printf '%s\\n' ${shellQuote(pinPayload)} > "${VM_PIN_LOCK_TMP_PATH}.tmp.$$" && mv -f "${VM_PIN_LOCK_TMP_PATH}.tmp.$$" "${VM_PIN_LOCK_TMP_PATH}" && chmod 0600 "${VM_PIN_LOCK_TMP_PATH}"`,
      ].join(" && ");
      yield* Effect.ignore(transport.sshExec({
        host: target.host,
        user: targetSshUser,
        remoteCommand: pinCmd,
        connectTimeoutSeconds: Math.min(connectTimeoutSeconds, 5),
        timeoutSeconds: 10,
      }));
    }

    return {
      pin,
      hotExtended,
      ...(hotExtended ? { tokensBurned: 0 } : {}),
      ...(expiresAtEpoch !== undefined ? { expiresAtEpoch, remainingSeconds } : {}),
    };
});

export type VmUnpinOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly all?: boolean | undefined;
  readonly reason?: string | undefined;
};

export const vmUnpin = Effect.fn("vm.unpin")(function* (options: VmUnpinOptions = {}) {
    const validName = options.name !== undefined ? yield* validateVmName(options.name) : undefined;
    yield* operations.validate(() => {
      const selectorCount = [
        validName !== undefined,
        options.agentId !== undefined,
        options.requestId !== undefined,
        options.all === true,
      ].filter(Boolean).length;
      assertInput(
        selectorCount <= 1,
        "Specify at most one of --name, --agent-id, --request-id, or --all.",
      );
      if (options.agentId !== undefined) validateAgentId(options.agentId);
      if (options.requestId !== undefined) {
        assertInput(/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(options.requestId), "Invalid --request-id.");
      }
    });

    const store = yield* ReceiptStore;
    const reason = options.reason ?? "manual";
    const formatResult = (items: ReadonlyArray<VmPin>) => {
      for (const pin of items) revokePinCallerKeys(pin);
      return {
        unpinnedCount: items.length,
        items,
      };
    };

    if (options.all) {
      return formatResult(yield* store.unpin({ all: true, reason }));
    }

    if (options.requestId !== undefined) {
      const matchingPin = (yield* store.listPins({ activeOnly: true })).find(
        (pin) => pin.requestId === options.requestId,
      );
      const targetAgentId = matchingPin
        ? matchingPin.agentId
        : (yield* store.get(options.requestId)).agentId;
      return formatResult(yield* store.unpin({ agentId: targetAgentId, reason }));
    }

    if (options.agentId !== undefined || validName !== undefined) {
      let items = yield* store.unpin({ agentId: options.agentId, vmName: validName, reason });
      if (items.length === 0 && validName !== undefined && options.agentId === undefined) {
        const mergedByAgent = activeReceiptsByAgent(yield* store.list());
        const receiptMatch = [...mergedByAgent.values()].find((r) => r.vm?.vmName === validName);
        if (receiptMatch) {
          items = yield* store.unpin({ agentId: receiptMatch.agentId, reason });
        }
      }
      return formatResult(items);
    }

    const activePins = yield* store.listPins({ activeOnly: true });
    if (activePins.length === 0) {
      return yield* Effect.fail(new Fault({
        code: "NOT_FOUND",
        message: "No active pinned Cloud VM was found.",
      }));
    }
    if (activePins.length > 1) {
      return yield* Effect.fail(new Fault({
        code: "AMBIGUOUS_VM",
        message: `Found ${activePins.length} active pinned Cloud VMs; pass --name, --agent-id, --request-id, or --all.`,
        details: {
          candidates: activePins.map((p) => ({ agentId: p.agentId, vmName: p.vmName })),
        },
      }));
    }
    return formatResult(yield* store.unpin({ agentId: activePins[0]!.agentId, reason }));
});

export type VmReconcileAction =
  | "healthy"
  | "extended"
  | "rolled-over"
  | "woken"
  | "expired-max-hours"
  | "cascade-reaped"
  | "dry-run"
  | "failed";

export type VmReconcileItem = {
  readonly agentId: string;
  readonly vmName?: string | undefined;
  readonly action: VmReconcileAction;
  readonly reason?: "phantom-lease-idle" | "dead-ssh-active-run" | undefined;
  readonly freezeStage?: VmFreezeStage | undefined;
  readonly runAgeSeconds?: number | undefined;
  readonly expiresAtEpoch?: number | undefined;
  readonly leaseRunId?: string | undefined;
  readonly error?: string | undefined;
};

export type VmReconcileOptions = {
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly extendBelowSeconds?: number | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly connectTimeoutSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
  readonly concurrency?: number | undefined;
  readonly verifyAgent?: boolean | undefined;
  readonly rolloverPollIntervalMs?: number | undefined;
  readonly rolloverPollTimeoutMs?: number | undefined;
  readonly __bridgeLauncher?: ((input: {
    readonly stateDir: string;
    readonly delegationId: string;
    readonly vmHost: string;
    readonly sshUser: string;
    readonly agentId?: string | undefined;
  }) => Effect.Effect<{ readonly endpoint: string; readonly bridgePid: number }, Fault>) | undefined;
};

function probeDelegatedWorkloadPid(
  transport: typeof VmTransport.Service,
  pin: VmPin,
  sshUser: string,
) {
  const ephem = pin.delegationEphemeralRoot ?? "/dev/shm/cursor-slot";
  const remoteCommand = [
    "set +e",
    `EPHEM=${shellQuote(ephem)}`,
    'PID_FILE="$EPHEM/workload.pid"',
    'if [ ! -f "$PID_FILE" ] || [ -L "$PID_FILE" ]; then echo ABSENT; exit 0; fi',
    'PID=$(tr -dc "0-9" < "$PID_FILE" 2>/dev/null || true)',
    'if [ -z "$PID" ]; then echo ABSENT; exit 0; fi',
    'if kill -0 "$PID" 2>/dev/null; then echo "ALIVE:$PID"; else echo "DEAD:$PID"; fi',
  ].join("\n");
  return Effect.gen(function* () {
    if (!pin.host) return { state: "absent" as const };
    const probed = yield* Effect.result(transport.sshExec({
      host: pin.host,
      user: sshUser,
      remoteCommand,
      connectTimeoutSeconds: 5,
      timeoutSeconds: 12,
    }));
    if (probed._tag === "Failure" || probed.success.exitCode !== 0) return { state: "absent" as const };
    const line = probed.success.stdout.split(/\r?\n/).map((item) => item.trim()).find((item) => /^(ALIVE|DEAD|ABSENT)(:\d+)?$/.test(item));
    if (!line || line === "ABSENT") return { state: "absent" as const };
    if (line.startsWith("ALIVE:")) return { state: "alive" as const, pid: Number(line.slice("ALIVE:".length)) };
    if (line.startsWith("DEAD:")) return { state: "dead" as const, pid: Number(line.slice("DEAD:".length)) };
    return { state: "absent" as const };
  });
}

function cascadeReapDelegatedMaster<RHook = never>(input: {
  readonly pin: VmPin;
  readonly stateDir?: string | undefined;
  readonly pid?: number | undefined;
  readonly completeDelegation: VmReconcileLifecycleHooks<RHook>["completeDelegation"];
}) {
  return Effect.gen(function* () {
    const dlgStore = yield* resolvePoolDelegationStore(input.stateDir);
    const delegations = yield* Effect.orElseSucceed(
      dlgStore.listActiveForParent({ parentAgentId: input.pin.agentId, includeExpired: true }),
      () => [],
    );
    for (const delegation of delegations) {
      stopReversePoolBridge(dlgStore.stateDir, delegation.delegationId);
    }
    if (delegations.length === 0) {
      revokePinCallerKeys(input.pin);
      const store = yield* ReceiptStore;
      yield* Effect.ignore(store.unpin({ agentId: input.pin.agentId, reason: "workload-complete" }));
      yield* emitLifecycleEventBestEffort(
        {
          eventType: "cascade_reap",
          agentId: input.pin.agentId,
          details: { reason: "workload-pid-dead", ...(input.pid !== undefined ? { pid: input.pid } : {}), releasedChildCount: 0 },
        },
        dlgStore.stateDir,
      );
      return;
    }
    for (const delegation of delegations) {
      yield* Effect.ignore(input.completeDelegation({
        delegationId: delegation.delegationId,
        ownerId: delegation.ownerId,
        parentAgentId: input.pin.agentId,
        ...(input.pid !== undefined ? { pid: input.pid } : {}),
        stateDir: dlgStore.stateDir ?? defaultStateDir(),
      }));
    }
  });
}

function maintainPinnedDelegation(input: {
  readonly pin: VmPin;
  readonly action: VmReconcileAction;
  readonly nowEpoch: number;
  readonly stateDir?: string | undefined;
  readonly transport: typeof VmTransport.Service;
  readonly bridgeLauncher?: VmReconcileOptions["__bridgeLauncher"];
}) {
  return Effect.gen(function* () {
    const dlgStore = yield* resolvePoolDelegationStore(input.stateDir);
    const effectiveStateDir = dlgStore.stateDir ?? defaultStateDir();
    yield* Effect.ignore(dlgStore.renewForParent({
      parentAgentId: input.pin.agentId,
      allowExpiredIfNotRevoked: true,
      nowMs: input.nowEpoch * 1000,
    }));
    const delegations = yield* Effect.orElseSucceed(
      dlgStore.listActiveForParent({ parentAgentId: input.pin.agentId, includeExpired: true }),
      () => [],
    );
    for (const delegation of delegations) {
      const endpoint = delegation.endpoint ?? "";
      const healable = endpoint === "reverse"
        || endpoint.startsWith("tcp://127.0.0.1:")
        || endpoint.startsWith("tcp://localhost:");
      if (!healable || !input.pin.host || !input.pin.sshUser) continue;
      if (!dlgStore.stateDir && !input.bridgeLauncher) continue;
      const meta = dlgStore.stateDir
        ? readReverseBridgeMetadata(dlgStore.stateDir, delegation.delegationId)
        : undefined;
      const healthy = yield* isReverseBridgeHealthyEffect(meta);
      if (healthy) continue;
      stopReversePoolBridge(dlgStore.stateDir, delegation.delegationId);
      const launcher = input.bridgeLauncher ?? ((spec) => startReversePoolBridge(spec));
      const healed = yield* Effect.result(launcher({
        stateDir: effectiveStateDir,
        delegationId: delegation.delegationId,
        vmHost: input.pin.host,
        sshUser: input.pin.sshUser,
        agentId: input.pin.agentId,
      }));
      if (healed._tag === "Failure") continue;
      yield* Effect.ignore(dlgStore.updateEndpoint(delegation.delegationId, healed.success.endpoint));
      const ephem = input.pin.delegationEphemeralRoot ?? "/dev/shm/cursor-slot";
      yield* Effect.ignore(input.transport.sshExec({
        host: input.pin.host,
        user: input.pin.sshUser,
        remoteCommand: buildDelegationEndpointHealScript(ephem, healed.success.endpoint),
        connectTimeoutSeconds: 5,
        timeoutSeconds: 15,
      }));
      yield* emitLifecycleEventBestEffort(
        {
          eventType: "bridge_heal",
          agentId: input.pin.agentId,
          vmName: input.pin.vmName,
          delegationId: delegation.delegationId,
          details: { endpoint: healed.success.endpoint, previousEndpoint: endpoint },
        },
        dlgStore.stateDir,
      );
    }
    yield* Effect.ignore(rotatePinnedCallerKey(input));
  });
}

function rotatePinnedCallerKey(input: {
  readonly pin: VmPin;
  readonly action: VmReconcileAction;
  readonly nowEpoch: number;
  readonly transport: typeof VmTransport.Service;
}) {
  return Effect.gen(function* () {
    const store = yield* ReceiptStore;
    const pin = (yield* Effect.orElseSucceed(store.getPin(input.pin.agentId), () => undefined)) ?? input.pin;
    let working: VmPin = pin;
    if (pin.previousCallerKeyLabel && input.nowEpoch >= (pin.previousCallerKeyRevokeAfterEpoch ?? 0)) {
      const helper = resolveCallerKeyHelper(pin.callerKeyHelper);
      if (helper) {
        try { runCallerKeyHelper(helper, ["revoke", "--label", pin.previousCallerKeyLabel]); } catch { /* best-effort */ }
      }
      const { previousCallerKeyLabel: _droppedLabel, previousCallerKeyRevokeAfterEpoch: _droppedEpoch, ...rest } = pin;
      working = rest;
      yield* Effect.ignore(store.upsertPin({ ...working, updatedAt: new Date(input.nowEpoch * 1000).toISOString() }));
    }
    if (!working.callerKeyLabel || !working.host || !working.sshUser) return;
    const helper = resolveCallerKeyHelper(working.callerKeyHelper);
    if (!helper) return;
    const keyTtl = Math.max(60, working.callerKeyTtlSeconds ?? 86_400);
    const refreshLead = Math.min(7_200, Math.max(30, Math.floor(keyTtl / 3)));
    const needsMint = !working.callerKeyActiveLabel
      || working.callerKeyExpiresAtEpoch === undefined
      || working.callerKeyExpiresAtEpoch - input.nowEpoch <= refreshLead
      || input.action === "rolled-over";
    if (!needsMint) return;
    const genLabel = `${working.callerKeyLabel}-g${(working.rolloverCount ?? 0) + 1}-${input.nowEpoch % 100000}`;
    const minted = yield* Effect.result(Effect.try({
      try: () => mintCallerKey(helper, genLabel, keyTtl, input.nowEpoch),
      catch: (error) => error instanceof Fault
        ? error
        : new Fault({ code: "CALLER_KEY_MINT_FAILED", message: "Caller-key helper mint failed." }),
    }));
    if (minted._tag === "Failure") return;
    const ephem = working.delegationEphemeralRoot ?? "/dev/shm/cursor-slot";
    const installed = yield* Effect.result(
      installCallerKeyOnVm({
        host: working.host,
        sshUser: working.sshUser,
        apiKey: minted.success.apiKey,
        ephemeralRoot: ephem,
        transport: input.transport,
      }).pipe(
        Effect.ensuring(Effect.sync(() => {
          Redacted.wipeUnsafe(minted.success.apiKey);
        })),
      ),
    );
    if (installed._tag === "Failure" || installed.success.exitCode !== 0) return;
    const previous = working.callerKeyActiveLabel;
    const graceSec = callerKeyGraceSeconds(working.callerKeyTtlSeconds);
    yield* store.upsertPin({
      ...working,
      callerKeyActiveLabel: minted.success.keyId,
      callerKeyExpiresAtEpoch: input.nowEpoch + keyTtl,
      ...(previous ? { previousCallerKeyLabel: previous, previousCallerKeyRevokeAfterEpoch: input.nowEpoch + graceSec } : {}),
      updatedAt: new Date(input.nowEpoch * 1000).toISOString(),
    });
  });
}

export const vmReconcileCore = Effect.fn("vm.reconcile")(function* <RHook = never>(
  options: VmReconcileOptions = {},
  hooks: VmReconcileLifecycleHooks<RHook>,
) {
    const filterName = options.name !== undefined ? yield* validateVmName(options.name) : undefined;
    const concurrency = options.concurrency ?? 5;
    const config = yield* loadUserConfig();
    const { sshUser: defaultSshUser, tailscaleTag: defaultTailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      assertInput(
        !(filterName !== undefined && options.agentId !== undefined),
        "Specify at most one selector (--name or --agent-id).",
      );
      assertInput(
        Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 20,
        "--concurrency on `vm reconcile` must be an integer between 1 and 20.",
      );
      if (options.agentId !== undefined) validateAgentId(options.agentId);
      if (options.rolloverAfterSeconds !== undefined) {
        assertInput(
          Number.isInteger(options.rolloverAfterSeconds)
            && options.rolloverAfterSeconds >= 60
            && options.rolloverAfterSeconds <= 85_800,
          "--rollover-after must be an integer between 60 and 85800 seconds.",
        );
      }
      if (options.extendBelowSeconds !== undefined) {
        assertInput(
          Number.isInteger(options.extendBelowSeconds)
            && options.extendBelowSeconds >= 60
            && options.extendBelowSeconds <= 86_400,
          "--extend-below must be an integer between 60 and 86400 seconds.",
        );
      }
      return resolveVmDefaults(config, {
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
        connectTimeoutSeconds: options.connectTimeoutSeconds,
      });
    });

    const store = yield* ReceiptStore;
    const activePins = (yield* store.listPins({ activeOnly: true })).filter(
      (pin) =>
        (options.agentId === undefined || pin.agentId === options.agentId)
        && (filterName === undefined || pin.vmName === filterName),
    );

    const items: VmReconcileItem[] = [];
    const summary = {
      activePinCount: activePins.length,
      reconciledCount: 0,
      extendedCount: 0,
      rolledOverCount: 0,
      wokenCount: 0,
      expiredPinCount: 0,
      failedCount: 0,
      items,
    };

    // Fast 0-token / 0-network short-circuit when no VMs are actively pinned.
    if (activePins.length === 0) {
      return summary;
    }

    const nowEpoch = yield* currentEpochSeconds;
    const nowIso = new Date(nowEpoch * 1000).toISOString();
    const livePins: VmPin[] = [];

    // Step 1: Expire pins that have reached their configured max-hours window.
    for (const pin of activePins) {
      if (nowEpoch >= pin.maxExpiresAtEpoch) {
        if (!options.dryRun) {
          yield* store.unpin({
            agentId: pin.agentId,
            status: "expired",
            reason: "max-hours-reached",
          });
        }
        summary.expiredPinCount++;
        summary.reconciledCount++;
        items.push({
          agentId: pin.agentId,
          ...(pin.vmName ? { vmName: pin.vmName } : {}),
          action: "expired-max-hours",
        });
      } else {
        livePins.push(pin);
      }
    }

    if (livePins.length === 0) {
      return summary;
    }

    // Step 2: Discover online Tailnet VMs once across all active pins.
    const discoveryTag = options.tailscaleTag
      ?? defaultTailscaleTag
      ?? livePins.find((p) => p.tailscaleTag !== undefined)?.tailscaleTag;
    const discovered = yield* listVms({
      tailscaleTag: discoveryTag,
      ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
      connectTimeoutSeconds,
      concurrency: Math.max(6, Math.min(20, concurrency * 2)),
    });
    const receiptsByAgent = activeReceiptsByAgent(yield* store.list());
    const transport = yield* VmTransport;
    const pollIntervalMs = options.rolloverPollIntervalMs ?? 1_000;
    const pollTimeoutMs = options.rolloverPollTimeoutMs ?? 15_000;
    const reconcileGate = yield* Semaphore.make(concurrency);

    const pinOutcomes = yield* Effect.forEach(
      livePins,
      (pin) =>
        reconcileGate.withPermits(1)(
          Effect.gen(function* () {
      const vm = discovered.items.find(
        (candidate) =>
          candidate.agentId === pin.agentId
          || Boolean(
            pin.vmName
              && candidate.vmName === pin.vmName
              && (!candidate.agentId || candidate.agentId === pin.agentId),
          ),
      );
      const cachedReceipt = receiptsByAgent.get(pin.agentId);
      const vmName = pin.vmName ?? vm?.vmName ?? cachedReceipt?.vm?.vmName;
      const labels = mergeLabels(pin.labels, vm?.labels ?? cachedReceipt?.vm?.labels);
      const sshUser = options.sshUser ?? vm?.sshUser ?? pin.sshUser ?? cachedReceipt?.vm?.sshUser ?? defaultSshUser;
      const tailscaleTag = options.tailscaleTag ?? pin.tailscaleTag ?? defaultTailscaleTag;
      const globalRolloverAfter = options.rolloverAfterSeconds ?? pin.rolloverAfterSeconds ?? 84_600;
      const pinSpecificRollover = pin.rolloverAfterSeconds > 0 ? pin.rolloverAfterSeconds : globalRolloverAfter;
      const baseRolloverAfter = Math.min(globalRolloverAfter, pinSpecificRollover);
      const jitterOffset = baseRolloverAfter >= 7_200
        ? (pin.rolloverJitterSeconds ?? computeRolloverJitterOffsetSeconds(pin.agentId, baseRolloverAfter))
        : 0;
      const rolloverAfter = Math.max(60, baseRolloverAfter - jitterOffset);
      const extendBelow = options.extendBelowSeconds ?? Math.max(900, Math.min(1800, Math.floor(pin.ttlSeconds / 2)));
      const requestId = pin.requestId ?? vm?.requestId ?? cachedReceipt?.requestId;
      const environmentName = pin.environmentName ?? vm?.environmentName ?? cachedReceipt?.environmentName;
      const targetDesc = pin.target ?? vm?.target ?? cachedReceipt?.target;
      const sshVm = vm && vm.online && vm.sshReachable && vm.host ? vm : undefined;

      const savePinProgress = (lastAction: string, extra?: Partial<VmPin>) =>
        store.upsertPin({
          ...pin,
          ...nameAndLabels(vmName, labels),
          ...extra,
          lastAction,
          lastReconciledAt: nowIso,
          updatedAt: nowIso,
        });

      const makeDryRunItem = (): VmReconcileItem => ({
        agentId: pin.agentId,
        ...(vmName ? { vmName } : {}),
        action: "dry-run",
        freezeStage: vm?.freezeStage ?? "FREEZE_IMMINENT",
        ...(vm?.runAgeSeconds !== undefined ? { runAgeSeconds: vm.runAgeSeconds } : {}),
        ...(vm?.expiresAtEpoch !== undefined ? { expiresAtEpoch: vm.expiresAtEpoch } : {}),
        ...(vm?.runId ? { leaseRunId: vm.runId } : {}),
      });

      const extendOverSsh = (liveVm: DiscoveredVm, leaseRunId?: string) =>
        Effect.gen(function* () {
          const stamped = yield* stampAndRecordVmLease({
            host: liveVm.host,
            sshUser,
            connectTimeoutSeconds,
            ttlSeconds: pin.ttlSeconds,
            agentId: pin.agentId,
            runId: leaseRunId,
            requestId,
            environmentName,
            target: targetDesc,
            vmName,
            labels,
            startedAtEpoch: liveVm.startedAtEpoch,
          });
          if (!stamped.reachable) return undefined;
          yield* savePinProgress("extended", { host: liveVm.host, sshUser });
          return {
            agentId: pin.agentId,
            ...(vmName ? { vmName } : {}),
            action: "extended" as const,
            freezeStage: "LOCKED" as const,
            ...(liveVm.startedAtEpoch
              ? { runAgeSeconds: Math.max(0, Math.floor(stamped.nowEpoch - liveVm.startedAtEpoch)) }
              : {}),
            expiresAtEpoch: stamped.expiresAtEpoch,
            ...(leaseRunId ? { leaseRunId } : {}),
          } satisfies VmReconcileItem;
        });

      const reconcileOne: Effect.Effect<VmReconcileItem, Fault, CursorApi | ReceiptStore | VmTransport | ArtifactDownloader | RHook> = Effect.gen(function* () {
        if (!options.dryRun && (sshVm?.host || pin.host)) {
          const dlgStore = yield* resolvePoolDelegationStore();
          const delegations = yield* Effect.orElseSucceed(
            dlgStore.listActiveForParent({ parentAgentId: pin.agentId, includeExpired: true }),
            () => [],
          );
          if (delegations.length > 0) {
            yield* Effect.ignore(dlgStore.renewForParent({
              parentAgentId: pin.agentId,
              allowExpiredIfNotRevoked: true,
              nowMs: nowEpoch * 1000,
            }));
            if (sshVm?.host) {
              const watched = yield* probeDelegatedWorkloadPid(transport, { ...pin, host: sshVm.host }, sshUser);
              if (watched.state === "dead") {
                yield* cascadeReapDelegatedMaster({
                  pin: { ...pin, host: sshVm.host, sshUser },
                  stateDir: dlgStore.stateDir,
                  ...(watched.pid !== undefined ? { pid: watched.pid } : {}),
                  completeDelegation: hooks.completeDelegation,
                });
                return {
                  agentId: pin.agentId,
                  ...(vmName ? { vmName } : {}),
                  action: "cascade-reaped" as const,
                } satisfies VmReconcileItem;
              }
            }
          }
        }
        const shouldVerifyCloudRun = (yield* hasConfiguredCursorApiKey)
          && (
            (!sshVm && Boolean(pin.host))
            || Boolean(
              sshVm
                && (
                  !sshVm.leased
                  || options.verifyAgent === true
                  || sshVm.runAgeSeconds === undefined
                  || sshVm.runAgeSeconds < VM_PHANTOM_LEASE_CHECK_WINDOW_SECONDS
                ),
            )
          );
        const cloudActivity = shouldVerifyCloudRun
          ? yield* inspectCloudRunActivity(pin.agentId)
          : { checked: false as const, active: true as const };
        const phantomLease = Boolean(sshVm && sshVm.leased && cloudActivity.checked && !cloudActivity.active);
        const activeRunCreatedMs = "run" in cloudActivity && cloudActivity.run?.createdAt
          ? Date.parse(cloudActivity.run.createdAt)
          : Number.NaN;
        const activeRunAgeSeconds = Number.isFinite(activeRunCreatedMs)
          ? Math.max(0, nowEpoch - Math.floor(activeRunCreatedMs / 1000))
          : undefined;
        const deadSshActiveRun = Boolean(
          !sshVm
            && Boolean(pin.host)
            && cloudActivity.checked
            && cloudActivity.active
            && activeRunAgeSeconds !== undefined
            && activeRunAgeSeconds >= VM_DEAD_SSH_RUN_GRACE_SECONDS,
        );

        // Step 4: Seamless 23.5h Epoch Rollover before Cursor's 24h single-run hard timeout.
        if (sshVm && !phantomLease && sshVm.runAgeSeconds !== undefined && sshVm.runAgeSeconds >= rolloverAfter) {
          if (options.dryRun) return makeDryRunItem();
          const rolloverEphem = pin.delegationEphemeralRoot ?? "/dev/shm/cursor-slot";
          const clearRolloverInProgress = Effect.ignore(
            transport.sshExec({
              host: sshVm.host,
              user: sshUser,
              connectTimeoutSeconds,
              timeoutSeconds: 8,
              remoteCommand: `rm -f ${shellQuote(`${rolloverEphem}/rollover-in-progress`)}`,
            }),
          );
          yield* emitLifecycleEventBestEffort({
            eventType: "rollover_start",
            agentId: pin.agentId,
            vmName,
            requestId,
            details: { runAgeSeconds: sshVm.runAgeSeconds, host: sshVm.host },
          });
          const releaseExec = yield* transport.sshExec({
            host: sshVm.host,
            user: sshUser,
            connectTimeoutSeconds,
            timeoutSeconds: Math.max(connectTimeoutSeconds + 12, 20),
            remoteCommand: `mkdir -p -m 0700 ${shellQuote(rolloverEphem)} && touch ${shellQuote(`${rolloverEphem}/rollover-in-progress`)} && ${buildIdleReleaseRemoteCommand({
              agentId: pin.agentId,
              runId: sshVm.runId ?? cachedReceipt?.vm?.leaseRunId,
              requestId,
              environmentName,
              target: targetDesc,
              vmName,
              labels,
              host: sshVm.host,
              startedAtEpoch: sshVm.startedAtEpoch,
            }, sshUser)}`,
          });
          if (releaseExec.exitCode !== 0) {
            yield* emitLifecycleEventBestEffort({
              eventType: "rollover_fail",
              agentId: pin.agentId,
              vmName,
              details: { stage: "release", host: sshVm.host },
            });
            return yield* Effect.fail(new Fault({
              code: "VM_SSH_ERROR",
              message: `Rollover SSH lease release failed on ${sshVm.host}.`,
            }));
          }

          return yield* Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              const recordInterrupted = Effect.gen(function* () {
                yield* clearRolloverInProgress;
                yield* emitLifecycleEventBestEffort({
                  eventType: "rollover_fail",
                  agentId: pin.agentId,
                  vmName,
                  details: { stage: "interrupted", host: sshVm.host },
                });
              });

              yield* restore(
                Effect.gen(function* () {
                  const pollDeadline = (yield* Clock.currentTimeMillis) + pollTimeoutMs;
                  let stillBusy = true;
                  let activeRunId = sshVm.runId ?? cachedReceipt?.vm?.leaseRunId;
                  while (true) {
                    const agent = yield* operations.getAgent(pin.agentId);
                    if (agent.status === "ARCHIVED") {
                      yield* operations.unarchiveAgent(pin.agentId);
                    }
                    if (!activeRunId && agent.latestRunId) activeRunId = agent.latestRunId;
                    const runOpt = agent.latestRunId
                      ? yield* Effect.option(operations.getRun(pin.agentId, agent.latestRunId))
                      : undefined;
                    stillBusy = agent.status === "RUNNING"
                      || Boolean(runOpt?._tag === "Some" && operations.activeRunStatuses.has(runOpt.value.status));
                    if (!stillBusy || (yield* Clock.currentTimeMillis) >= pollDeadline) break;
                    yield* Effect.sleep(pollIntervalMs);
                  }
                  if (stillBusy && activeRunId) {
                    yield* Effect.ignore(operations.cancelRun(pin.agentId, activeRunId));
                  }
                }),
              ).pipe(Effect.onInterrupt(() => recordInterrupted));

              const idGen = yield* resolveIdGen;
              const nonce = yield* idGen.nextUuid;
              const nextRolloverCount = (pin.rolloverCount ?? 0) + 1;
              const rolloverRequestId = `vm-rollover-${pin.agentId}-${nowEpoch}-${nextRolloverCount}`;
              const rolloverPrompt = buildVmLeasePrompt({
                ttlSeconds: pin.ttlSeconds,
                nonce,
                requestId: rolloverRequestId,
                agentId: pin.agentId,
                environmentName,
                target: targetDesc,
                vmName,
                labels,
              });
              const followed = yield* restore(
                operations.followUp({
                  agentId: pin.agentId,
                  requestId: rolloverRequestId,
                  prompt: rolloverPrompt,
                  wait: true,
                  timeoutSeconds: 30,
                  intervalSeconds: 1,
                }),
              ).pipe(Effect.onInterrupt(() => recordInterrupted));

              const newLeaseRunId = followed.receipt.runId;
              const stamped = yield* stampAndRecordVmLease({
                host: sshVm.host,
                sshUser,
                connectTimeoutSeconds,
                ttlSeconds: pin.ttlSeconds,
                agentId: pin.agentId,
                runId: newLeaseRunId,
                requestId: rolloverRequestId,
                environmentName,
                target: targetDesc,
                vmName,
                labels,
              });
              if (!stamped.reachable) {
                yield* clearRolloverInProgress;
                yield* emitLifecycleEventBestEffort({
                  eventType: "rollover_fail",
                  agentId: pin.agentId,
                  vmName,
                  details: { stage: "restamp", host: sshVm.host },
                });
                return yield* Effect.fail(new Fault({
                  code: "VM_SSH_ERROR",
                  message: `Rollover SSH lease re-stamp failed on ${sshVm.host}.`,
                }));
              }
              yield* clearRolloverInProgress;
              yield* savePinProgress("rolled-over", {
                host: sshVm.host,
                rolloverCount: nextRolloverCount,
              });
              yield* emitLifecycleEventBestEffort({
                eventType: "rollover_done",
                agentId: pin.agentId,
                vmName,
                requestId: rolloverRequestId,
                details: { leaseRunId: newLeaseRunId, expiresAtEpoch: stamped.expiresAtEpoch, rolloverCount: nextRolloverCount },
              });
              return {
                agentId: pin.agentId,
                ...(vmName ? { vmName } : {}),
                action: "rolled-over" as const,
                freezeStage: "LOCKED" as const,
                runAgeSeconds: 0,
                expiresAtEpoch: stamped.expiresAtEpoch,
                ...(newLeaseRunId ? { leaseRunId: newLeaseRunId } : {}),
              } satisfies VmReconcileItem;
            }),
          );
        }

        // Step 5: 0-token SSH hot-extension when lease TTL is below threshold or stage is LEASE_EXPIRING.
        if (sshVm && !phantomLease && sshVm.leased && (sshVm.remainingSeconds <= extendBelow || sshVm.freezeStage !== "LOCKED")) {
          if (options.dryRun) return makeDryRunItem();
          const extended = yield* extendOverSsh(sshVm, sshVm.runId);
          if (!extended) {
            return yield* Effect.fail(new Fault({
              code: "VM_SSH_ERROR",
              message: `0-token SSH hot-extension failed on ${sshVm.host}.`,
            }));
          }
          return extended;
        }

        // Step 7: Healthy active lease above extension threshold and below rollover threshold.
        if (sshVm && !phantomLease && sshVm.leased) {
          if (!options.dryRun && (!sshVm.agentId || pin.host !== sshVm.host || !cachedReceipt?.vm?.host)) {
            const activeRunId = sshVm.runId ?? cachedReceipt?.vm?.leaseRunId ?? cachedReceipt?.runId;
            const backfilled = yield* stampAndRecordVmLease({
              host: sshVm.host,
              sshUser,
              connectTimeoutSeconds,
              ttlSeconds: Math.max(60, sshVm.remainingSeconds),
              agentId: pin.agentId,
              runId: activeRunId,
              requestId,
              environmentName,
              target: targetDesc,
              vmName,
              labels,
              startedAtEpoch: sshVm.startedAtEpoch,
            });
            if (backfilled.reachable) {
              yield* Effect.ignore(savePinProgress("healthy", { host: sshVm.host }));
              return {
                agentId: pin.agentId,
                ...(vmName ? { vmName } : {}),
                action: "healthy",
                freezeStage: sshVm.freezeStage,
                ...(sshVm.runAgeSeconds !== undefined ? { runAgeSeconds: sshVm.runAgeSeconds } : {}),
                expiresAtEpoch: backfilled.expiresAtEpoch,
                ...(activeRunId ? { leaseRunId: activeRunId } : {}),
              };
            }
          }
          if (!options.dryRun) {
            yield* Effect.ignore(savePinProgress("healthy", { host: sshVm.host }));
          }
          return {
            agentId: pin.agentId,
            ...(vmName ? { vmName } : {}),
            action: "healthy",
            freezeStage: sshVm.freezeStage,
            ...(sshVm.runAgeSeconds !== undefined ? { runAgeSeconds: sshVm.runAgeSeconds } : {}),
            ...(sshVm.expiresAtEpoch !== undefined ? { expiresAtEpoch: sshVm.expiresAtEpoch } : {}),
            ...(sshVm.runId ? { leaseRunId: sshVm.runId } : {}),
          };
        }

        // Step 6: Phantom-lease self-heal (disk .expires active while Cloud Agent is IDLE), dead-SSH active-run self-heal, HOT_IDLE, or offline/frozen recovery.
        const relockReason = phantomLease
          ? ("phantom-lease-idle" as const)
          : deadSshActiveRun
            ? ("dead-ssh-active-run" as const)
            : undefined;
        if (options.dryRun) {
          return phantomLease
            ? { ...makeDryRunItem(), freezeStage: "HOT_IDLE", reason: "phantom-lease-idle" }
            : deadSshActiveRun
              ? { ...makeDryRunItem(), freezeStage: "FREEZE_IMMINENT", reason: "dead-ssh-active-run" }
              : makeDryRunItem();
        }
        if (sshVm && !sshVm.leased) {
          if (cloudActivity.active) {
            const activeLatestRun = "agent" in cloudActivity ? cloudActivity.agent?.latestRunId : undefined;
            const relocked = yield* extendOverSsh(sshVm, sshVm.runId ?? activeLatestRun);
            if (relocked) return relocked;
          }
        }

        if (vmName || labels) {
          yield* Effect.ignore(store.recordVmByAgent(pin.agentId, nameAndLabels(vmName, labels)));
        }
        const woken = yield* vmUp({
          agentId: pin.agentId,
          ...(labels ? { labels: Object.entries(labels).map(([k, v]) => `${k}=${v}`) } : {}),
          ttlSeconds: pin.ttlSeconds,
          tailscaleTag,
          ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
          skipDuplicateNameCheck: true,
          ...(relockReason ? { forceRelock: true, relockReason } : {}),
        });
        if (!("expiresAtEpoch" in woken)) {
          return yield* Effect.fail(new Fault({
            code: "INTERNAL_ERROR",
            message: "Unexpected dry-run preview result during vmReconcile wake.",
          }));
        }
        if (woken.mode === "extended") {
          const recoveredHost = "host" in woken && typeof woken.host === "string" ? woken.host : pin.host;
          yield* savePinProgress("extended", recoveredHost ? { host: recoveredHost } : {});
          return {
            agentId: pin.agentId,
            ...(vmName ? { vmName } : {}),
            action: "extended" as const,
            ...(relockReason ? { reason: relockReason } : {}),
            freezeStage: "LOCKED" as const,
            expiresAtEpoch: woken.expiresAtEpoch,
            ...(woken.runId ? { leaseRunId: woken.runId } : {}),
          } satisfies VmReconcileItem;
        }
        yield* savePinProgress("woken", "host" in woken && typeof woken.host === "string" ? { host: woken.host } : {});
        return {
          agentId: pin.agentId,
          ...(vmName ? { vmName } : {}),
          action: "woken",
          ...(relockReason ? { reason: relockReason } : {}),
          freezeStage: "LOCKED",
          runAgeSeconds: 0,
          expiresAtEpoch: woken.expiresAtEpoch,
          ...(woken.runId ? { leaseRunId: woken.runId } : {}),
        };
      });

      // Step 8: Per-pin error isolation so one failing VM never aborts sibling pins.
      const outcome = yield* Effect.result(reconcileOne);
      if (outcome._tag === "Failure") {
        if (!options.dryRun) {
          yield* Effect.ignore(savePinProgress("failed"));
        }
        return {
          agentId: pin.agentId,
          ...(vmName ? { vmName } : {}),
          action: "failed" as const,
          ...(vm?.freezeStage ? { freezeStage: vm.freezeStage } : {}),
          ...(vm?.runAgeSeconds !== undefined ? { runAgeSeconds: vm.runAgeSeconds } : {}),
          error: outcome.failure.message,
        } satisfies VmReconcileItem;
      }
      const item = outcome.success;
      if (
        !options.dryRun
        && (item.action === "healthy" || item.action === "extended" || item.action === "rolled-over" || item.action === "woken")
      ) {
        const refreshedPin = (yield* Effect.orElseSucceed(store.getPin(item.agentId), () => undefined)) ?? pin;
        yield* Effect.ignore(
          maintainPinnedDelegation({
            pin: refreshedPin,
            action: item.action,
            nowEpoch,
            transport,
            bridgeLauncher: options.__bridgeLauncher,
          }),
        );
      }
      return item;
          }),
        ),
      { concurrency: "unbounded" },
    );

    for (const item of pinOutcomes) {
      if (item.action === "failed") {
        summary.failedCount++;
      } else {
        summary.reconciledCount++;
        if (item.action === "extended") summary.extendedCount++;
        else if (item.action === "rolled-over") summary.rolledOverCount++;
        else if (item.action === "woken") summary.wokenCount++;
      }
      items.push(item);
    }

    return summary;
});
