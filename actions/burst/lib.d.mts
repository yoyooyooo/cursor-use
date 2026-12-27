export class BurstError extends Error {
  code: string;
  constructor(code: string, message?: string);
}

export function getInput(name: string, fallback?: string, env?: NodeJS.ProcessEnv): string;
export function saveState(key: string, value: string, env?: NodeJS.ProcessEnv): void;
export function getState(key: string, env?: NodeJS.ProcessEnv): string;
export function setOutput(key: string, value: string | number, env?: NodeJS.ProcessEnv): void;
export function appendStepSummary(markdown: string, env?: NodeJS.ProcessEnv): void;
export function buildOwnerId(env?: NodeJS.ProcessEnv): string;
export function localCleanupManifestPath(ownerId: string, baseTmp?: string): string;
export function globToRegExp(pattern: string): RegExp;
export function muxSocketPath(ownerId: string, slotId: string): string;
export function parseReverseForwards(raw: string): Array<{ remotePort: number; localPort: number }>;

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
  timings: { items: Record<string, number>; prepSec?: number };
  batchTargetSec: number;
  batchMaxItems: number;
  sharding: string;
  minVms: number;
  maxVms: number;
  targetDurationSec: number;
  hotIdleCount: number;
  availableQuota: number;
  coldBurstPolicy: string;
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
