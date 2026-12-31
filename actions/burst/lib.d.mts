export class BurstError extends Error {
  code: string;
  constructor(code: string, message?: string);
}

export function detectArchiveCompression(archiveFile: string): "zstd" | "gzip";
export function getInput(name: string, fallback?: string, env?: NodeJS.ProcessEnv): string;
export function saveState(key: string, value: string, env?: NodeJS.ProcessEnv): void;
export function getState(key: string, env?: NodeJS.ProcessEnv): string;
export function setOutput(key: string, value: string | number, env?: NodeJS.ProcessEnv): void;
export function appendStepSummary(markdown: string, env?: NodeJS.ProcessEnv): void;
export function buildOwnerId(env?: NodeJS.ProcessEnv): string;
export function localCleanupManifestPath(ownerId: string, baseTmp?: string): string;
export function globToRegExp(pattern: string): RegExp;
export function muxSocketPath(ownerId: string, slotId: string): string;
export function udsBrokerRpc(
  socketPath: string,
  verb: string,
  params: Record<string, unknown>,
  idempotencyKey: string,
  timeoutMs?: number,
  signal?: AbortSignal
): Promise<Record<string, unknown>>;
export function parseReverseForwards(raw: string): Array<{ remotePort: number; localPort: number }>;
export function resolveBurstAffinity(explicitRaw: string, env?: NodeJS.ProcessEnv): string;
export function parseCanonicalBuildSlot(raw: string): string;
export function parseSccacheWebdavConfig(
  portRaw: string,
  prefixRaw: string,
  env?: NodeJS.ProcessEnv
): { port: number; prefix: string } | null;
export function parseWarmUtilization(raw: string): "greedy" | "sla";
export function buildPrepareRemoteScript(opts: {
  remoteWsDir: string;
  remoteDir?: string;
  prepareCmd: string;
  canonicalSlotSlug: string;
  sccacheWebdav: { port: number; prefix: string } | null;
  priorTimingsB64?: string;
  env: NodeJS.ProcessEnv;
}): string;
export function formatFailureDigest(
  failures: Array<{ batchId: number; vmName: string; code: number; items: string[]; output: string }>,
  opts?: { maxLinesPerBatch?: number; maxCharsPerBatch?: number }
): { stderrDigest: string; markdownDigest: string };
export interface CargoTargetTiming {
  ewmaSlotCostSec: number;
  rawBytes?: number;
  strippedBytes?: number;
  testCount?: number;
}
export function resolvePersistentTimingsPath(workDir: string, timingsRel: string, env?: NodeJS.ProcessEnv): string;
export function loadTimingsLedger(
  timingsPath: string,
  persistentPath?: string
): { items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> };
export function saveTimingsLedger(
  timingsPath: string,
  prev: { items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> },
  observedItems: Record<string, number>,
  observedPrepSec?: number,
  alpha?: number,
  persistentPath?: string,
  observedCargoTargets?: Record<string, CargoTargetTiming>
): void;
export function parseDynamicShardsManifest(rawJson: string): {
  present: boolean;
  items: Array<{ item: string; estSec?: number }>;
  cargoTargets: Record<string, CargoTargetTiming>;
};

export interface BurstBatch {
  id: number;
  items: string[];
  itemWeights: number[];
  estSec: number;
  retries: number;
}

export interface BurstPlan {
  batches: BurstBatch[];
  totalWorkSec: number;
  maxItemSec: number;
  desiredTotalVms: number;
  wave1Count: number;
  wave2Count: number;
}

export function planAdaptiveBurst(cfg: {
  items: string[];
  timings: { items: Record<string, number>; prepSec?: number; cargoTargets?: Record<string, CargoTargetTiming> };
  batchTargetSec: number;
  batchMaxItems: number;
  sharding: string;
  minVms: number;
  maxVms: number;
  targetDurationSec: number;
  hotIdleCount: number;
  availableQuota: number;
  coldBurstPolicy: string;
  warmUtilization?: "greedy" | "sla" | string;
  hasPrepareCmd: boolean;
}): BurstPlan;

export function executeBurstAction(opts?: {
  env?: NodeJS.ProcessEnv;
  baseTmp?: string;
}): Promise<{
  ownerId: string;
  providerMode: "uds-broker" | "direct-cli";
  leasedVms: number;
  warmHitVms: number;
  itemsCount: number;
  wallClockSec: number;
  serialCpuSec: number;
}>;

export function executePostCleanup(opts?: {
  env?: NodeJS.ProcessEnv;
}): Promise<{
  skipped: boolean;
  ownerId?: string;
}>;
