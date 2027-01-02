import { Context, Effect, Schema } from "effect";
import type { Fault } from "../../kernel/errors.ts";

export const POOL_PLATFORMS = ["linux", "macos"] as const;
export type PoolPlatform = (typeof POOL_PLATFORMS)[number];

export const POOL_HIBERNATE_MODES = ["ram_and_disk", "disk_only"] as const;
export type PoolHibernateSemantics = (typeof POOL_HIBERNATE_MODES)[number];

export const POOL_SLOT_STATES = [
  "HOT_IDLE",
  "IDLE_WARM",
  "LEASED",
  "FROZEN",
  "ARCHIVING",
  "ARCHIVE_PENDING",
  "EVICTING",
  "ARCHIVED",
  "DEAD",
] as const;
export type PoolSlotState = (typeof POOL_SLOT_STATES)[number];

export const POOL_QUOTA_LANES = ["standard", "storage"] as const;
export type PoolQuotaLane = (typeof POOL_QUOTA_LANES)[number];

export const ROTATION_STATES = [
  "ACTIVE",
  "SPAWNING_NEXT",
  "WARMING_UP",
  "CUTOVER_INTENT",
  "DRAINING_OLD",
  "ARCHIVED",
] as const;
export type RotationState = (typeof ROTATION_STATES)[number];

export const POOL_PRIORITIES = ["high", "normal", "eco"] as const;
export type PoolPriority = (typeof POOL_PRIORITIES)[number];

export const DEFAULT_POOL_MAX_ACTIVE_VMS = 24;
export const MAX_POOL_ACTIVE_VMS = 120;
export const DEFAULT_POOL_KEEP_WARM_SECONDS = 900; // 15m
export const DEFAULT_POOL_LEASE_TTL_SECONDS = 1800; // 30m
export const DEFAULT_ROTATE_AFTER_SECONDS = 75_600; // 21h

export const PoolSlotDescriptorSchema = Schema.Struct({
  schema: Schema.Literal("cursor-use.pool.descriptor.v1"),
  slotId: Schema.String,
  agentId: Schema.String,
  requestId: Schema.String,
  leaseId: Schema.optional(Schema.String),
  envName: Schema.String,
  quotaLane: Schema.optional(Schema.Literals(POOL_QUOTA_LANES)),
  platform: Schema.Literals(POOL_PLATFORMS),
  hibernateSemantics: Schema.Literals(POOL_HIBERNATE_MODES),
  sshUser: Schema.String,
  tailscaleHost: Schema.String,
  host: Schema.String,
  dnsName: Schema.optional(Schema.String),
  ephemeralRoot: Schema.String,
  reposRoot: Schema.String,
  workDir: Schema.optional(Schema.String),
  expiresAt: Schema.String,
  leaseExpiresAt: Schema.String,
  syncDriver: Schema.Literals(["rsync", "scp", "artifacts"]),
  selfCompute: Schema.Boolean,
  preempted: Schema.Boolean,
});
export type PoolSlotDescriptor = typeof PoolSlotDescriptorSchema.Type;

export type PoolLifecycleEvent = {
  readonly schema: "v1";
  readonly type: "READY" | "DRAINING" | "LOST" | "HEARTBEAT";
  readonly observedAt: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly envName: string;
  readonly platform: PoolPlatform;
  readonly selfCompute: boolean;
  readonly preempted: boolean;
  readonly descriptor?: PoolSlotDescriptor | undefined;
  readonly reason?: string | undefined;
};

export type PoolSlotRecord = {
  readonly slotId: string;
  readonly agentId: string;
  readonly vmName?: string | undefined;
  readonly envName: string;
  readonly quotaLane?: PoolQuotaLane | undefined;
  readonly platform: PoolPlatform;
  readonly hibernateSemantics: PoolHibernateSemantics;
  readonly state: PoolSlotState;
  readonly host?: string | undefined;
  readonly dnsName?: string | undefined;
  readonly sshUser: string;
  readonly ephemeralRoot: string;
  readonly reposRoot: string;
  readonly syncDriver: "rsync" | "scp" | "artifacts";
  readonly freezeStage?: string | undefined;
  readonly vmLeaseExpiresAtMs?: number | undefined;
  readonly idleSinceMs?: number | undefined;
  readonly lastProbedAtMs?: number | undefined;
  readonly lastError?: string | undefined;
  readonly lastAffinityKey?: string | undefined;
  readonly enrolled?: boolean | undefined;
  readonly epochStartedAtMs?: number | undefined;
  readonly updatedAt: string;
};

export type PoolLeaseRecord = {
  readonly leaseId: string;
  readonly slotId: string;
  readonly agentId: string;
  readonly requestId: string;
  readonly ownerId: string;
  readonly affinity?: string | undefined;
  readonly purpose?: string | undefined;
  readonly priority: PoolPriority;
  readonly preempted: boolean;
  readonly keepWarmSeconds: number;
  readonly acquiredAtMs: number;
  readonly expiresAtMs: number;
  readonly releasedAtMs?: number | undefined;
  readonly releaseReason?: string | undefined;
  readonly descriptor?: PoolSlotDescriptor | undefined;
};

export type PoolRotationGroupRecord = {
  readonly groupId: string;
  readonly envName: string;
  readonly quotaLane: PoolQuotaLane;
  readonly state: RotationState;
  readonly generationEpoch: number;
  readonly attempt: number;
  readonly rotateAfterSeconds: number;
  readonly activeSlotId?: string | undefined;
  readonly activeAgentId?: string | undefined;
  readonly activeLeaseId?: string | undefined;
  readonly activeEpochStartedAtMs?: number | undefined;
  readonly nextSlotId?: string | undefined;
  readonly nextAgentId?: string | undefined;
  readonly nextLeaseId?: string | undefined;
  readonly nextRequestId?: string | undefined;
  readonly drainingSlotId?: string | undefined;
  readonly drainingAgentId?: string | undefined;
  readonly drainingLeaseId?: string | undefined;
  readonly drainingEpoch?: number | undefined;
  readonly lastError?: string | undefined;
  readonly updatedAt: string;
};

export type PoolArchiveTargetInspection =
  | { readonly status: "active"; readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }
  | { readonly status: "reentrant"; readonly slot: PoolSlotRecord; readonly lease?: PoolLeaseRecord | undefined }
  | { readonly status: "already_archived"; readonly slot: PoolSlotRecord; readonly lease?: PoolLeaseRecord | undefined }
  | { readonly status: "self_protected"; readonly slot: PoolSlotRecord; readonly lease?: PoolLeaseRecord | undefined }
  | { readonly status: "conflict"; readonly slot: PoolSlotRecord; readonly activeLeaseId: string }
  | { readonly status: "not_found" };

export type PoolOwnerArchiveTargetsResult = {
  readonly active: ReadonlyArray<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }>;
  readonly reentrant: ReadonlyArray<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }>;
  readonly alreadyArchived: ReadonlyArray<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }>;
  readonly selfProtected: ReadonlyArray<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }>;
};

export type ClaimedWarmSlotItem = {
  readonly slot: PoolSlotRecord;
  readonly lease: PoolLeaseRecord;
  readonly replayed: boolean;
  readonly previousState: PoolSlotState;
};

export class PoolStore extends Context.Service<PoolStore, {
  readonly stateDir?: string | undefined;
  readonly allocateSlotId: (agentId: string, preferredSlotId?: string) => Effect.Effect<string, Fault>;
  readonly upsertSlot: (slot: PoolSlotRecord) => Effect.Effect<PoolSlotRecord, Fault>;
  readonly discoverSlot: (input: {
    readonly slot: PoolSlotRecord;
    readonly externallyLeased: boolean;
  }) => Effect.Effect<PoolSlotRecord | null, Fault>;
  readonly listSlots: (filter?: {
    readonly envName?: string | undefined;
    readonly state?: PoolSlotState | undefined;
    readonly quotaLane?: PoolQuotaLane | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<PoolSlotRecord>, Fault>;
  readonly listActiveLeases: (ownerId?: string, nowMs?: number) => Effect.Effect<ReadonlyArray<PoolLeaseRecord>, Fault>;
  readonly findLeaseById: (leaseId: string) => Effect.Effect<PoolLeaseRecord | undefined, Fault>;
  readonly claimWarmSlots: (input: {
    readonly envName: string;
    readonly quotaLane?: PoolQuotaLane | undefined;
    readonly warmOnly?: boolean | undefined;
    readonly freshColdOnly?: boolean | undefined;
    readonly hostQuotaEnv?: Readonly<Record<string, string | undefined>> | undefined;
    readonly count?: number | undefined;
    readonly requestIdPrefix?: string | undefined;
    readonly requestIds?: ReadonlyArray<string> | undefined;
    readonly ownerId: string;
    readonly priority: PoolPriority;
    readonly ttlSeconds: number;
    readonly keepWarmSeconds: number;
    readonly maxActiveVms: number;
    readonly affinityKey?: string | undefined;
    readonly purpose?: string | undefined;
    readonly excludeAgentIds?: ReadonlySet<string> | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{
    readonly claimed: ReadonlyArray<ClaimedWarmSlotItem>;
    readonly unfilledRequestIds: ReadonlyArray<string>;
    readonly activeCloudLeases: number;
    readonly preemptedLeaseIds: ReadonlyArray<string>;
  }, Fault>;
  readonly reserveColdLaunch: (input: {
    readonly requestId: string;
    readonly ownerId: string;
    readonly envName: string;
    readonly quotaLane?: PoolQuotaLane | undefined;
    readonly hostQuotaEnv?: Readonly<Record<string, string | undefined>> | undefined;
    readonly maxActiveVms: number;
    readonly reservationTtlMs?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<
    | { readonly status: "replayed"; readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }
    | { readonly status: "reserved"; readonly vmName: string; readonly activeTotal: number }
    | { readonly status: "exhausted"; readonly activeTotal: number },
    Fault
  >;
  readonly clearColdReservation: (requestId: string, markUncertain?: boolean) => Effect.Effect<void, Fault>;
  readonly registerColdSlotLease: (input: {
    readonly slot: PoolSlotRecord;
    readonly requestId: string;
    readonly leaseId?: string | undefined;
    readonly quotaLane?: PoolQuotaLane | undefined;
    readonly ownerId: string;
    readonly priority: PoolPriority;
    readonly ttlSeconds: number;
    readonly keepWarmSeconds: number;
    readonly descriptor: PoolSlotDescriptor;
    readonly affinityKey?: string | undefined;
    readonly purpose?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{ readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord }, Fault>;
  readonly updateLeaseDescriptor: (leaseId: string, patch: {
    readonly host: string;
    readonly dnsName?: string | undefined;
    readonly sshUser: string;
    readonly ephemeralRoot?: string | undefined;
    readonly syncDriver?: "rsync" | "scp" | "artifacts" | undefined;
    readonly descriptor: PoolSlotDescriptor;
    readonly expiresAtMs?: number | undefined;
    readonly vmLeaseExpiresAtMs?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<void, Fault>;
  readonly selectLeasesForRelease: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly excludeSelfAgentId?: string | undefined;
    readonly protectArchiveForSelf?: boolean | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }>, Fault>;
  readonly inspectArchiveReleaseTarget: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly excludeSelfAgentId?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<PoolArchiveTargetInspection, Fault>;
  readonly selectOwnerArchiveTargets: (input: {
    readonly ownerId: string;
    readonly excludeSelfAgentId?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<PoolOwnerArchiveTargetsResult, Fault>;
  readonly beginLeaseTeardown: (input: {
    readonly leaseId: string;
    readonly archive?: boolean | undefined;
    readonly holdDurationMs?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{ readonly claimed: boolean; readonly previousExpiresAtMs?: number | undefined }, Fault>;
  readonly abortLeaseTeardown: (input: {
    readonly leaseId: string;
    readonly restoreExpiresAtMs: number;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<void, Fault>;
  readonly finalizeLeaseRelease: (input: {
    readonly leaseId: string;
    readonly nextSlotState: PoolSlotState;
    readonly reason: string;
    readonly vmLeaseExpiresAtMs?: number | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<boolean, Fault>;
  readonly rollbackFailedAcquireLeases: (items: ReadonlyArray<{
    readonly leaseId: string;
    readonly restoreState: PoolSlotState;
  }>, nowMs?: number, unpreemptLeaseIds?: ReadonlyArray<string>) => Effect.Effect<number, Fault>;
  readonly releaseLeases: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly nextSlotState: PoolSlotState;
    readonly reason: string;
    readonly excludeSelfAgentId?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }>, Fault>;
  readonly markArchivedByAgent: (agentId: string, nowMs?: number) => Effect.Effect<number, Fault>;
  readonly markUnarchivedByAgent: (agentId: string, nowMs?: number) => Effect.Effect<number, Fault>;
  readonly reapExpiredLeases: (nowMs?: number) => Effect.Effect<number, Fault>;
  readonly renewLease: (input: {
    readonly slotId?: string | undefined;
    readonly agentId?: string | undefined;
    readonly ownerId?: string | undefined;
    readonly leaseId?: string | undefined;
    readonly ttlSeconds: number;
    readonly purpose?: string | undefined;
    readonly enforceDelegatedOwner?: boolean | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<{ readonly lease: PoolLeaseRecord; readonly slot: PoolSlotRecord }, Fault>;
  readonly getRotationGroup: (groupId: string) => Effect.Effect<PoolRotationGroupRecord | undefined, Fault>;
  readonly listRotationGroups: (envName?: string) => Effect.Effect<ReadonlyArray<PoolRotationGroupRecord>, Fault>;
  readonly upsertRotationGroup: (group: PoolRotationGroupRecord) => Effect.Effect<PoolRotationGroupRecord, Fault>;
  readonly advanceRotationAttemptAndClearReservation: (input: {
    readonly groupId: string;
    readonly clearRequestId?: string | undefined;
    readonly lastError?: string | undefined;
    readonly nowMs?: number | undefined;
  }) => Effect.Effect<PoolRotationGroupRecord, Fault>;
}>()("cursor-use/PoolStore") {}
