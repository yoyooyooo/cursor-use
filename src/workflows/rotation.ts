import { Cause, Clock, Effect, Exit, Option } from "effect";
import { formatIsoTimestamp } from "../kernel/clock.ts";
import { assertInput, Fault } from "../kernel/errors.ts";
import * as operations from "../modules/agents/operations.ts";
import {
  acquireRemoteLockAndRegisterColdSlotLease,
  assertZeroKeyDescriptor,
  buildDeterministicPoolVmName,
  buildFencedLeaseLockClearScript,
  DEFAULT_POOL_KEEP_WARM_SECONDS,
  DEFAULT_POOL_LEASE_TTL_SECONDS,
  DEFAULT_POOL_MAX_ACTIVE_VMS,
  DEFAULT_ROTATE_AFTER_SECONDS,
  inferPlatformFromEnvOrUser,
  makePoolStore,
  POOL_QUOTA_LANES,
  poolReconcileCore,
  poolRelease,
  PoolStore,
  resolvePoolRemoteWorkDir,
  ROTATION_STATES,
  type PoolLeaseRecord,
  type PoolPriority,
  type PoolQuotaLane,
  type PoolReconcileOptions,
  type PoolReconcileResult,
  type PoolRotationGroupRecord,
  type PoolSlotDescriptor,
  type PoolSlotRecord,
  type RotationState,
} from "../modules/pool/service.ts";
import {
  adoptLaunchedVmReady,
  VmTransport,
  vmUp,
} from "../modules/vm/service.ts";
import type { ArtifactDownloader } from "../platform/artifact-downloader.ts";
import type { CursorApi } from "../platform/cursor-api.ts";
import { resolveEffectiveMaxActiveVms } from "../platform/host-quota.ts";
import { defaultStateDir } from "../platform/quota.ts";
import { ReceiptStore, type Receipt } from "../platform/receipts.ts";

export {
  DEFAULT_ROTATE_AFTER_SECONDS,
  ROTATION_STATES,
  type PoolRotationGroupRecord,
  type RotationState,
};

type RotationRuntimeEnv = PoolStore | CursorApi | ReceiptStore | VmTransport | ArtifactDownloader;

const ACTIVE_HOLD_RUN_STATUSES: ReadonlySet<string> = new Set([
  "CREATING",
  "RUNNING",
  "WAITING_FOR_BACKGROUND_WORK",
]);

const NON_HOLD_TERMINAL_AGENT_STATUSES: ReadonlySet<string> = new Set([
  "FINISHED",
  "ERROR",
  "IDLE",
  "FAILED",
  "CANCELLED",
  "EXPIRED",
  "ARCHIVED",
]);

export function buildRotationLaunchRequestId(
  groupId: string,
  targetEpoch: number,
  attempt: number,
): string {
  return `rot-${groupId}-e${targetEpoch}-a${attempt}`;
}

export function buildRotationDeterministicLeaseId(
  groupId: string,
  targetEpoch: number,
  attempt: number,
): string {
  return `sys-rot:${groupId}:e${targetEpoch}:a${attempt}`;
}

export interface RotationWarmHookContext {
  readonly group: PoolRotationGroupRecord;
  readonly targetEpoch: number;
  readonly nextSlot: PoolSlotRecord;
  readonly nextLease: PoolLeaseRecord;
  readonly nextDescriptor: PoolSlotDescriptor;
}

export interface RotationCutoverHookContext {
  readonly group: PoolRotationGroupRecord;
  readonly targetEpoch: number;
  readonly nextSlot: PoolSlotRecord;
  readonly nextLease: PoolLeaseRecord;
  readonly nextDescriptor: PoolSlotDescriptor;
  readonly previousSlotId?: string | undefined;
  readonly previousAgentId?: string | undefined;
  readonly previousLeaseId?: string | undefined;
}

export interface RotationDrainGuardContext {
  readonly group: PoolRotationGroupRecord;
  readonly drainingSlotId?: string | undefined;
  readonly drainingAgentId?: string | undefined;
  readonly drainingLeaseId?: string | undefined;
  readonly drainingEpoch?: number | undefined;
}

export interface RotationInspectEpochContext {
  readonly group: PoolRotationGroupRecord;
  readonly targetEpoch: number;
}

export interface RotationHooks<RHook = never> {
  readonly warmHook?: ((ctx: RotationWarmHookContext) => Effect.Effect<void, Fault, RHook>) | undefined;
  readonly cutoverHook?: ((ctx: RotationCutoverHookContext) => Effect.Effect<void, Fault, RHook>) | undefined;
  readonly drainGuard?: ((ctx: RotationDrainGuardContext) => Effect.Effect<boolean, Fault, RHook>) | undefined;
  readonly inspectActualEpoch?: ((ctx: RotationInspectEpochContext) => Effect.Effect<number | undefined, Fault, RHook>) | undefined;
}

export interface StepRotationGroupOptions<RHook = never> {
  readonly groupId: string;
  readonly envName: string;
  readonly quotaLane?: PoolQuotaLane | undefined;
  readonly ownerId?: string | undefined;
  readonly priority?: PoolPriority | undefined;
  readonly tier?: "cheap" | "tiny" | "auto" | undefined;
  readonly rotateAfterSeconds?: number | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly keepWarmSeconds?: number | undefined;
  readonly maxActiveVms?: number | undefined;
  readonly hostQuotaEnv?: Readonly<Record<string, string | undefined>> | undefined;
  readonly affinity?: string | undefined;
  readonly purpose?: string | undefined;
  readonly keepSimulator?: boolean | undefined;
  readonly forceRotate?: boolean | undefined;
  readonly waitUntilDue?: boolean | undefined;
  readonly retireGroup?: boolean | undefined;
  readonly drainPollIntervalMs?: number | undefined;
  readonly drainTimeoutMs?: number | undefined;
  readonly waitArtifactsTimeoutSeconds?: number | undefined;
  readonly requireFinishedArtifacts?: ReadonlyArray<string> | undefined;
  readonly allowDirty?: boolean | undefined;
  readonly maxSpawnAttempts?: number | undefined;
  readonly hooks?: RotationHooks<RHook> | undefined;
}

export interface StepRotationGroupResult {
  readonly rotated: boolean;
  readonly reason: "rotated" | "bootstrapped" | "not-due" | "retired" | "already-archived";
  readonly previousEpoch: number;
  readonly generationEpoch: number;
  readonly group: PoolRotationGroupRecord;
  readonly activeSlot?: PoolSlotRecord | undefined;
  readonly activeLease?: PoolLeaseRecord | undefined;
}

function resolvePoolStoreService() {
  return Effect.gen(function* () {
    const opt = yield* Effect.serviceOption(PoolStore);
    return Option.isSome(opt) ? opt.value : makePoolStore(defaultStateDir());
  });
}

function getOptionalReceipt(
  receiptStore: typeof ReceiptStore.Service,
  requestId: string,
): Effect.Effect<Receipt | undefined, Fault> {
  return Effect.result(receiptStore.get(requestId)).pipe(
    Effect.flatMap((res) => {
      if (res._tag === "Success") return Effect.succeed(res.success);
      if (res.failure.code === "NOT_FOUND") return Effect.succeed(undefined);
      return Effect.fail(res.failure);
    }),
  );
}

function loadSlotAndLease(
  poolStore: typeof PoolStore.Service,
  slotId: string,
  leaseId: string,
  nowMs: number,
): Effect.Effect<
  { readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord; readonly descriptor: PoolSlotDescriptor } | undefined,
  Fault
> {
  return Effect.gen(function* () {
    const lease = yield* poolStore.findLeaseById(leaseId);
    const slots = yield* poolStore.listSlots({ nowMs });
    const slot = slots.find((s) => s.slotId === slotId);
    if (!slot || !lease || lease.releasedAtMs !== undefined) {
      return undefined;
    }
    const descriptor = lease.descriptor ?? assertZeroKeyDescriptor({
      schema: "cursor-use.pool.descriptor.v1",
      slotId: slot.slotId,
      agentId: slot.agentId,
      requestId: lease.requestId,
      leaseId: lease.leaseId,
      envName: slot.envName,
      ...(slot.quotaLane ? { quotaLane: slot.quotaLane } : {}),
      platform: slot.platform,
      hibernateSemantics: slot.hibernateSemantics,
      sshUser: slot.sshUser,
      tailscaleHost: slot.host ?? "127.0.0.1",
      host: slot.host ?? "127.0.0.1",
      ...(slot.dnsName ? { dnsName: slot.dnsName } : {}),
      ephemeralRoot: slot.ephemeralRoot,
      reposRoot: slot.reposRoot,
      workDir: resolvePoolRemoteWorkDir(slot.platform, slot.sshUser, lease.affinity ?? slot.lastAffinityKey),
      expiresAt: formatIsoTimestamp(lease.expiresAtMs),
      leaseExpiresAt: formatIsoTimestamp(lease.expiresAtMs),
      syncDriver: slot.syncDriver,
      selfCompute: false,
      preempted: lease.preempted,
    });
    return { slot, lease, descriptor };
  });
}

function isPermanentRemoteLockRejection(fault: Fault): boolean {
  const msg = fault.message;
  return (
    msg.includes("HOLD_ABSENT")
    || msg.includes("HOLD_EXPIRED")
    || msg.includes("LOCK_HELD_BY_OTHER")
    || msg.includes("LOCK_OWNED_BY_OTHER")
    || msg.includes("LOCK_GUARD_CONTENDED")
    || /\bSSH exit (?:1|2|16|17|18|19)\b/.test(msg)
    || msg.includes("DISK_FULL")
    || msg.includes("SHM_FULL")
    || fault.code === "LOCAL_STORE_ERROR"
    || fault.code === "POOL_LEASE_CONFLICT"
    || /SQLITE_CONSTRAINT|UNIQUE constraint|PRIMARY KEY|FOREIGN KEY/i.test(msg)
  );
}

function spawnOrAdoptNextGenerationSlot(input: {
  readonly group: PoolRotationGroupRecord;
  readonly targetEpoch: number;
  readonly ownerId: string;
  readonly priority: PoolPriority;
  readonly tier: "cheap" | "tiny" | "auto";
  readonly ttlSeconds: number;
  readonly keepWarmSeconds: number;
  readonly maxActiveVms: number;
  readonly hostQuotaEnv: Readonly<Record<string, string | undefined>>;
  readonly affinity?: string | undefined;
  readonly purpose?: string | undefined;
  readonly keepSimulator?: boolean | undefined;
  readonly maxSpawnAttempts: number;
}): Effect.Effect<{
  readonly group: PoolRotationGroupRecord;
  readonly slot: PoolSlotRecord;
  readonly lease: PoolLeaseRecord;
  readonly descriptor: PoolSlotDescriptor;
}, Fault, RotationRuntimeEnv> {
  return Effect.gen(function* () {
    const poolStore = yield* PoolStore;
    const receiptStore = yield* ReceiptStore;
    let curGroup = input.group;
    const quarantineAndAdvanceFailedSlot = (params: {
      readonly groupId: string;
      readonly requestId: string;
      readonly candidateSlot: PoolSlotRecord;
      readonly errorMessage: string;
      readonly lastErrorTag: string;
      readonly remoteLockTarget?: { readonly leaseId: string; readonly host: string; readonly sshUser: string } | undefined;
    }) =>
      Effect.uninterruptible(
        Effect.gen(function* () {
          if (params.remoteLockTarget) {
            const transportOpt = yield* Effect.serviceOption(VmTransport);
            if (transportOpt._tag === "Some") {
              yield* Effect.ignore(
                transportOpt.value.sshExec({
                  host: params.remoteLockTarget.host,
                  user: params.remoteLockTarget.sshUser,
                  remoteCommand: buildFencedLeaseLockClearScript(params.remoteLockTarget.leaseId),
                  connectTimeoutSeconds: 2,
                  timeoutSeconds: 4,
                }),
              );
            }
          }
          yield* Effect.ignore(
            poolStore.releaseLeases({
              agentId: params.candidateSlot.agentId,
              nextSlotState: "ARCHIVE_PENDING",
              reason: "rotation-spawn-rollback",
            }),
          );
          const quarantineNowMs = yield* Clock.currentTimeMillis;
          yield* poolStore.upsertSlot({
            ...params.candidateSlot,
            state: "ARCHIVE_PENDING",
            lastError: params.errorMessage,
            updatedAt: formatIsoTimestamp(quarantineNowMs),
          });
          const archRes = yield* Effect.result(operations.archiveAgent(params.candidateSlot.agentId));
          if (archRes._tag === "Success") {
            yield* Effect.ignore(
              poolStore.markArchivedByAgent(params.candidateSlot.agentId, yield* Clock.currentTimeMillis),
            );
          }
          return yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: params.groupId,
            clearRequestId: params.requestId,
            lastError: params.lastErrorTag,
          });
        }),
      );

    for (let tries = 0; tries < input.maxSpawnAttempts; tries += 1) {
      const attempt = curGroup.attempt;
      const requestId = buildRotationLaunchRequestId(curGroup.groupId, input.targetEpoch, attempt);
      const deterministicLeaseId = buildRotationDeterministicLeaseId(curGroup.groupId, input.targetEpoch, attempt);
      const vmName = buildDeterministicPoolVmName(curGroup.envName, requestId);
      const exactFingerprint = operations.computeRotationLaunchFingerprint({
        requestId,
        envName: curGroup.envName,
        vmName,
      });

      const stepNowMs = yield* Clock.currentTimeMillis;
      if (curGroup.nextRequestId !== requestId || curGroup.state !== "SPAWNING_NEXT") {
        curGroup = yield* poolStore.upsertRotationGroup({
          ...curGroup,
          state: "SPAWNING_NEXT",
          nextRequestId: requestId,
          updatedAt: formatIsoTimestamp(stepNowMs),
        });
      }

      // Fast recovery if crash happened right after registerColdSlotLease committed deterministicLeaseId
      const preCommittedLease = yield* poolStore.findLeaseById(deterministicLeaseId);
      if (preCommittedLease && preCommittedLease.releasedAtMs === undefined && preCommittedLease.expiresAtMs > stepNowMs) {
        const pair = yield* loadSlotAndLease(poolStore, preCommittedLease.slotId, deterministicLeaseId, stepNowMs);
        if (pair) {
          const warmedGroup = yield* poolStore.upsertRotationGroup({
            ...curGroup,
            state: "WARMING_UP",
            nextSlotId: pair.slot.slotId,
            nextAgentId: pair.slot.agentId,
            nextLeaseId: pair.lease.leaseId,
            nextRequestId: requestId,
            updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
          });
          return { group: warmedGroup, ...pair };
        }
      }

      const existingReceipt = yield* getOptionalReceipt(receiptStore, requestId);
      if (existingReceipt) {
        // Crash Boundary 1a: prepared receipt or missing agentId (never dispatched upstream)
        if (!existingReceipt.agentId || existingReceipt.state === "prepared" || existingReceipt.state === "rejected") {
          curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: curGroup.groupId,
            clearRequestId: requestId,
            lastError: "crash-recovery:prepared-without-dispatch",
          });
          continue;
        }

        const trackedSlots = yield* poolStore.listSlots({ nowMs: stepNowMs });
        const trackedForReceipt = trackedSlots.find((s) => s.agentId === existingReceipt.agentId);
        if (
          trackedForReceipt
          && (
            trackedForReceipt.state === "ARCHIVE_PENDING"
            || trackedForReceipt.state === "ARCHIVED"
            || trackedForReceipt.state === "DEAD"
            || trackedForReceipt.state === "EVICTING"
          )
        ) {
          if (trackedForReceipt.state !== "ARCHIVED" && trackedForReceipt.state !== "DEAD") {
            const archRes = yield* Effect.result(operations.archiveAgent(existingReceipt.agentId));
            if (archRes._tag === "Success") {
              yield* Effect.ignore(
                poolStore.markArchivedByAgent(existingReceipt.agentId, yield* Clock.currentTimeMillis),
              );
            }
          }
          curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: curGroup.groupId,
            clearRequestId: requestId,
            lastError: `crash-recovery:quarantined-slot:${existingReceipt.agentId}`,
          });
          continue;
        }

        const agentRes = yield* Effect.result(operations.getAgent(existingReceipt.agentId));
        if (agentRes._tag === "Failure") {
          const code = agentRes.failure.code;
          const status = agentRes.failure.status;
          // Crash Boundary 1b: Cloud API 404 / NOT_FOUND / AGENT_ARCHIVED
          if (status === 404 || code === "NOT_FOUND" || code === "AGENT_ARCHIVED") {
            curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
              groupId: curGroup.groupId,
              clearRequestId: requestId,
              lastError: `crash-recovery:agent-404:${existingReceipt.agentId}`,
            });
            continue;
          }
          return yield* Effect.fail(agentRes.failure);
        }

        const liveAgent = agentRes.success;
        const normalizedStatus = (liveAgent.status ?? "").toUpperCase();

        // Crash Boundary 1c: Agent-level terminal/idle/archived status -> archive unarchived agent first, then clear reservation + attempt + 1
        if (liveAgent.archived === true || NON_HOLD_TERMINAL_AGENT_STATUSES.has(normalizedStatus)) {
          if (!liveAgent.archived && normalizedStatus !== "ARCHIVED") {
            yield* operations.archiveAgent(existingReceipt.agentId);
          }
          curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: curGroup.groupId,
            clearRequestId: requestId,
            lastError: `crash-recovery:terminal-${normalizedStatus || "unknown"}:${existingReceipt.agentId}`,
          });
          continue;
        }

        const adoptRunId = existingReceipt.runId ?? liveAgent.latestRunId;
        if (!adoptRunId) {
          if (!liveAgent.archived) {
            yield* operations.archiveAgent(existingReceipt.agentId);
          }
          curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: curGroup.groupId,
            clearRequestId: requestId,
            lastError: `crash-recovery:missing-run-id:${existingReceipt.agentId}`,
          });
          continue;
        }

        const runRes = yield* Effect.result(operations.getRun(existingReceipt.agentId, adoptRunId));
        if (runRes._tag === "Failure") {
          if (runRes.failure.status === 404 || runRes.failure.code === "NOT_FOUND") {
            if (!liveAgent.archived) {
              yield* operations.archiveAgent(existingReceipt.agentId);
            }
            curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
              groupId: curGroup.groupId,
              clearRequestId: requestId,
              lastError: `crash-recovery:run-404:${existingReceipt.agentId}`,
            });
            continue;
          }
          return yield* Effect.fail(runRes.failure);
        }

        const normalizedRunStatus = (runRes.success.status ?? "").toUpperCase();
        if (
          NON_HOLD_TERMINAL_AGENT_STATUSES.has(normalizedRunStatus)
          || !ACTIVE_HOLD_RUN_STATUSES.has(normalizedRunStatus)
        ) {
          if (!liveAgent.archived) {
            yield* operations.archiveAgent(existingReceipt.agentId);
          }
          curGroup = yield* poolStore.advanceRotationAttemptAndClearReservation({
            groupId: curGroup.groupId,
            clearRequestId: requestId,
            lastError: `crash-recovery:run-terminal-${normalizedRunStatus || "unknown"}:${existingReceipt.agentId}`,
          });
          continue;
        }

        // Crash Boundary 2: Active hold state (CREATING | RUNNING | WAITING_FOR_BACKGROUND_WORK) -> adopt directly
        if (existingReceipt.state !== "submitted") {
          yield* Effect.ignore(
            receiptStore.update(requestId, {
              state: "submitted",
              agentId: existingReceipt.agentId,
              runId: adoptRunId,
              runAttribution: existingReceipt.runAttribution ?? "latest-observed",
            }),
          );
        }

        const adopted = yield* adoptLaunchedVmReady({
          agentId: existingReceipt.agentId,
          runId: adoptRunId,
          requestId,
          createdAt: existingReceipt.createdAt,
          envName: curGroup.envName,
          vmName: existingReceipt.vm?.vmName ?? vmName,
          ttlSeconds: Math.max(input.ttlSeconds, input.keepWarmSeconds),
        });

        const adoptNowMs = yield* Clock.currentTimeMillis;
        const meta = inferPlatformFromEnvOrUser(curGroup.envName, adopted.sshUser);
        const slotId = yield* poolStore.allocateSlotId(adopted.agentId);
        const coldSshUser = adopted.sshUser === "lume" ? "lume" : meta.sshUser;
        const expIso = formatIsoTimestamp(adoptNowMs + input.ttlSeconds * 1000);

        // Crash Boundary 3: deterministic leaseId writes remote .lock FIRST, then commits pool_leases (never HOT_IDLE on failure)
        const candidateSlot: PoolSlotRecord = {
          slotId,
          agentId: adopted.agentId,
          vmName: existingReceipt.vm?.vmName ?? vmName,
          envName: curGroup.envName,
          quotaLane: curGroup.quotaLane,
          platform: meta.platform,
          hibernateSemantics: meta.hibernateSemantics,
          state: "LEASED",
          host: adopted.host,
          ...(adopted.hostname ? { dnsName: adopted.hostname } : {}),
          sshUser: coldSshUser,
          ephemeralRoot: meta.ephemeralRoot,
          reposRoot: meta.reposRoot,
          syncDriver: adopted.syncDriver,
          vmLeaseExpiresAtMs: adoptNowMs + input.ttlSeconds * 1000,
          epochStartedAtMs: adoptNowMs,
          lastProbedAtMs: adoptNowMs,
          updatedAt: formatIsoTimestamp(adoptNowMs),
        };
        let adoptRemoteLockTarget: { readonly leaseId: string; readonly host: string; readonly sshUser: string } | undefined;
        const regRes = yield* Effect.result(
          Effect.gen(function* () {
            const rawDesc = yield* operations.validate(() =>
              assertZeroKeyDescriptor({
                schema: "cursor-use.pool.descriptor.v1",
                slotId,
                agentId: adopted.agentId,
                requestId,
                leaseId: deterministicLeaseId,
                envName: curGroup.envName,
                quotaLane: curGroup.quotaLane,
                platform: meta.platform,
                hibernateSemantics: meta.hibernateSemantics,
                sshUser: coldSshUser,
                tailscaleHost: adopted.host,
                host: adopted.host,
                ...(adopted.hostname ? { dnsName: adopted.hostname } : {}),
                ephemeralRoot: meta.ephemeralRoot,
                reposRoot: meta.reposRoot,
                workDir: resolvePoolRemoteWorkDir(meta.platform, coldSshUser, input.affinity),
                expiresAt: expIso,
                leaseExpiresAt: expIso,
                syncDriver: adopted.syncDriver,
                selfCompute: false,
                preempted: false,
              }),
            );
            return yield* acquireRemoteLockAndRegisterColdSlotLease({
              slot: candidateSlot,
              requestId,
              leaseId: deterministicLeaseId,
              quotaLane: curGroup.quotaLane,
              ownerId: input.ownerId,
              priority: input.priority,
              ttlSeconds: input.ttlSeconds,
              keepWarmSeconds: input.keepWarmSeconds,
              descriptor: rawDesc,
              affinityKey: input.affinity,
              purpose: input.purpose,
              keepSimulator: input.keepSimulator,
              onRemoteLockWritten: (target) =>
                Effect.sync(() => {
                  adoptRemoteLockTarget = target;
                }),
            });
          }).pipe(
            Effect.onExit((exit) => {
              if (Exit.isSuccess(exit) || !Exit.hasInterrupts(exit)) return Effect.void;
              const errOpt = Cause.findErrorOption(exit.cause);
              const errMsg = Option.isSome(errOpt) && errOpt.value instanceof Fault
                ? errOpt.value.message
                : "rotation-adoption-registration-interrupted";
              return Effect.ignore(
                quarantineAndAdvanceFailedSlot({
                  groupId: curGroup.groupId,
                  requestId,
                  candidateSlot,
                  errorMessage: errMsg,
                  lastErrorTag: `crash-recovery:adopt-interrupted:${adopted.agentId}`,
                  remoteLockTarget: adoptRemoteLockTarget,
                }),
              );
            }),
          ),
        );
        if (regRes._tag === "Failure") {
          const retryableReject = isPermanentRemoteLockRejection(regRes.failure);
          curGroup = yield* quarantineAndAdvanceFailedSlot({
            groupId: curGroup.groupId,
            requestId,
            candidateSlot,
            errorMessage: regRes.failure.message,
            lastErrorTag: retryableReject
              ? `crash-recovery:permanent-lock-reject:${adopted.agentId}`
              : `crash-recovery:adopt-registration-failed:${adopted.agentId}`,
            remoteLockTarget: adoptRemoteLockTarget,
          });
          if (retryableReject) {
            continue;
          }
          return yield* Effect.fail(regRes.failure);
        }
        const registered = regRes.success;

        const warmedGroup = yield* poolStore.upsertRotationGroup({
          ...curGroup,
          state: "WARMING_UP",
          nextSlotId: registered.slot.slotId,
          nextAgentId: registered.slot.agentId,
          nextLeaseId: registered.lease.leaseId,
          nextRequestId: requestId,
          updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
        });
        return { group: warmedGroup, ...registered };
      }

      // Fresh cold launch (freshColdOnly: true — rotation never reuses aging warm slots)
      const reservation = yield* poolStore.reserveColdLaunch({
        requestId,
        ownerId: input.ownerId,
        envName: curGroup.envName,
        quotaLane: curGroup.quotaLane,
        hostQuotaEnv: input.hostQuotaEnv,
        maxActiveVms: input.maxActiveVms,
      });

      if (reservation.status === "exhausted") {
        return yield* Effect.fail(new Fault({
          code: "POOL_CAPACITY_EXHAUSTED",
          message: `Dual-lane host quota exhausted while spawning rotation epoch ${input.targetEpoch} for group "${curGroup.groupId}" (lane=${curGroup.quotaLane}).`,
          retryAfterSeconds: 15,
          details: {
            groupId: curGroup.groupId,
            quotaLane: curGroup.quotaLane,
            targetEpoch: input.targetEpoch,
            activeTotal: reservation.activeTotal,
          },
        }));
      }

      if (reservation.status === "replayed") {
        const replayNowMs = yield* Clock.currentTimeMillis;
        const pair = yield* loadSlotAndLease(poolStore, reservation.slot.slotId, reservation.lease.leaseId, replayNowMs);
        if (pair) {
          const warmedGroup = yield* poolStore.upsertRotationGroup({
            ...curGroup,
            state: "WARMING_UP",
            nextSlotId: pair.slot.slotId,
            nextAgentId: pair.slot.agentId,
            nextLeaseId: pair.lease.leaseId,
            nextRequestId: requestId,
            updatedAt: formatIsoTimestamp(replayNowMs),
          });
          return { group: warmedGroup, ...pair };
        }
      }

      const reservedVmName = reservation.status === "reserved" ? reservation.vmName : vmName;
      const launchFingerprint = operations.computeRotationLaunchFingerprint({
        requestId,
        envName: curGroup.envName,
        vmName: reservedVmName,
      });
      if (launchFingerprint !== exactFingerprint && reservedVmName === vmName) {
        return yield* Effect.fail(new Fault({
          code: "INTERNAL",
          message: "Deterministic rotation fingerprint mismatch.",
        }));
      }

      const upRes = yield* Effect.result(vmUp({
        name: reservedVmName,
        env: curGroup.envName,
        tier: input.tier,
        ttlSeconds: Math.max(input.ttlSeconds, input.keepWarmSeconds),
        requestId,
        exactFingerprint: launchFingerprint,
      }));

      if (upRes._tag === "Failure") {
        const persistedReceipt = yield* getOptionalReceipt(receiptStore, requestId);
        if (upRes.failure.uncertain) {
          yield* poolStore.clearColdReservation(requestId, true);
        } else if (!persistedReceipt || persistedReceipt.state === "prepared" || persistedReceipt.state === "rejected") {
          yield* poolStore.clearColdReservation(requestId, false);
        }
        return yield* Effect.fail(upRes.failure);
      }

      const up = upRes.success;
      if (!up.host || !up.agentId) {
        if (up.agentId) {
          const missingHostNowMs = yield* Clock.currentTimeMillis;
          const missingHostMeta = inferPlatformFromEnvOrUser(curGroup.envName, up.sshUser);
          const missingHostSlotId = yield* poolStore.allocateSlotId(up.agentId);
          const missingMsg = `Cold-launched rotation VM "${up.agentId}" did not establish a Tailscale SSH address.`;
          curGroup = yield* quarantineAndAdvanceFailedSlot({
            groupId: curGroup.groupId,
            requestId,
            candidateSlot: {
              slotId: missingHostSlotId,
              agentId: up.agentId,
              vmName: reservedVmName,
              envName: curGroup.envName,
              quotaLane: curGroup.quotaLane,
              platform: missingHostMeta.platform,
              hibernateSemantics: missingHostMeta.hibernateSemantics,
              state: "ARCHIVE_PENDING",
              sshUser: up.sshUser === "lume" ? "lume" : missingHostMeta.sshUser,
              ephemeralRoot: missingHostMeta.ephemeralRoot,
              reposRoot: missingHostMeta.reposRoot,
              syncDriver: up.syncDriver ?? "rsync",
              epochStartedAtMs: missingHostNowMs,
              updatedAt: formatIsoTimestamp(missingHostNowMs),
            },
            errorMessage: missingMsg,
            lastErrorTag: `crash-recovery:missing-host:${up.agentId}`,
          });
        } else {
          yield* poolStore.clearColdReservation(requestId, true);
        }
        return yield* Effect.fail(new Fault({
          code: "POOL_WAKE_FAILED",
          message: `Cold-launched rotation VM "${up.agentId ?? "unknown"}" did not establish a Tailscale SSH address.`,
        }));
      }
      const coldAgentId = up.agentId;
      const coldHost = up.host;

      const regNowMs = yield* Clock.currentTimeMillis;
      const meta = inferPlatformFromEnvOrUser(curGroup.envName, up.sshUser);
      const confirmedSyncDriver = up.syncDriver ?? "rsync";
      const slotId = yield* poolStore.allocateSlotId(coldAgentId);
      const coldSshUser = up.sshUser === "lume" ? "lume" : meta.sshUser;
      const expIso = formatIsoTimestamp(regNowMs + input.ttlSeconds * 1000);

      // Crash Boundary 3: write remote .lock FIRST over SSH, then commit pool_slots + pool_leases
      const coldCandidateSlot: PoolSlotRecord = {
        slotId,
        agentId: coldAgentId,
        vmName: reservedVmName,
        envName: curGroup.envName,
        quotaLane: curGroup.quotaLane,
        platform: meta.platform,
        hibernateSemantics: meta.hibernateSemantics,
        state: "LEASED",
        host: coldHost,
        ...(up.hostname ? { dnsName: up.hostname } : {}),
        sshUser: coldSshUser,
        ephemeralRoot: meta.ephemeralRoot,
        reposRoot: meta.reposRoot,
        syncDriver: confirmedSyncDriver,
        vmLeaseExpiresAtMs: regNowMs + input.ttlSeconds * 1000,
        epochStartedAtMs: regNowMs,
        lastProbedAtMs: regNowMs,
        updatedAt: formatIsoTimestamp(regNowMs),
      };
      let coldRemoteLockTarget: { readonly leaseId: string; readonly host: string; readonly sshUser: string } | undefined;
      const coldRegRes = yield* Effect.result(
        Effect.gen(function* () {
          const rawDesc = yield* operations.validate(() =>
            assertZeroKeyDescriptor({
              schema: "cursor-use.pool.descriptor.v1",
              slotId,
              agentId: coldAgentId,
              requestId,
              leaseId: deterministicLeaseId,
              envName: curGroup.envName,
              quotaLane: curGroup.quotaLane,
              platform: meta.platform,
              hibernateSemantics: meta.hibernateSemantics,
              sshUser: coldSshUser,
              tailscaleHost: coldHost,
              host: coldHost,
              ...(up.hostname ? { dnsName: up.hostname } : {}),
              ephemeralRoot: meta.ephemeralRoot,
              reposRoot: meta.reposRoot,
              workDir: resolvePoolRemoteWorkDir(meta.platform, coldSshUser, input.affinity),
              expiresAt: expIso,
              leaseExpiresAt: expIso,
              syncDriver: confirmedSyncDriver,
              selfCompute: false,
              preempted: false,
            }),
          );
          return yield* acquireRemoteLockAndRegisterColdSlotLease({
            slot: coldCandidateSlot,
            requestId,
            leaseId: deterministicLeaseId,
            quotaLane: curGroup.quotaLane,
            ownerId: input.ownerId,
            priority: input.priority,
            ttlSeconds: input.ttlSeconds,
            keepWarmSeconds: input.keepWarmSeconds,
            descriptor: rawDesc,
            affinityKey: input.affinity,
            purpose: input.purpose,
            keepSimulator: input.keepSimulator,
            onRemoteLockWritten: (target) =>
              Effect.sync(() => {
                coldRemoteLockTarget = target;
              }),
          });
        }).pipe(
          Effect.onExit((exit) => {
            if (Exit.isSuccess(exit) || !Exit.hasInterrupts(exit)) return Effect.void;
            const errOpt = Cause.findErrorOption(exit.cause);
            const errMsg = Option.isSome(errOpt) && errOpt.value instanceof Fault
              ? errOpt.value.message
              : "rotation-cold-registration-interrupted";
            return Effect.ignore(
              quarantineAndAdvanceFailedSlot({
                groupId: curGroup.groupId,
                requestId,
                candidateSlot: coldCandidateSlot,
                errorMessage: errMsg,
                lastErrorTag: `crash-recovery:cold-interrupted:${coldAgentId}`,
                remoteLockTarget: coldRemoteLockTarget,
              }),
            );
          }),
        ),
      );
      if (coldRegRes._tag === "Failure") {
        const retryableReject = isPermanentRemoteLockRejection(coldRegRes.failure);
        curGroup = yield* quarantineAndAdvanceFailedSlot({
          groupId: curGroup.groupId,
          requestId,
          candidateSlot: coldCandidateSlot,
          errorMessage: coldRegRes.failure.message,
          lastErrorTag: retryableReject
            ? `crash-recovery:permanent-lock-reject:${coldAgentId}`
            : `crash-recovery:cold-registration-failed:${coldAgentId}`,
          remoteLockTarget: coldRemoteLockTarget,
        });
        if (retryableReject) {
          continue;
        }
        return yield* Effect.fail(coldRegRes.failure);
      }
      const registered = coldRegRes.success;

      const warmedGroup = yield* poolStore.upsertRotationGroup({
        ...curGroup,
        state: "WARMING_UP",
        nextSlotId: registered.slot.slotId,
        nextAgentId: registered.slot.agentId,
        nextLeaseId: registered.lease.leaseId,
        nextRequestId: requestId,
        updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
      });
      return { group: warmedGroup, ...registered };
    }

    return yield* Effect.fail(new Fault({
      code: "POOL_WAKE_FAILED",
      message: `Exceeded maximum cold-spawn adoption attempts (${input.maxSpawnAttempts}) for rotation group "${curGroup.groupId}".`,
    }));
  });
}

/**
 * Advances a managed cross-slot make-before-break rotation group through:
 * `ACTIVE -> SPAWNING_NEXT -> WARMING_UP -> CUTOVER_INTENT -> DRAINING_OLD -> ACTIVE (epoch E+1)`
 * (or `-> ARCHIVED` when `retireGroup: true`).
 */
export function stepRotationGroup<RHook = never>(
  options: StepRotationGroupOptions<RHook>,
): Effect.Effect<StepRotationGroupResult, Fault, RotationRuntimeEnv | RHook> {
  return Effect.gen(function* () {
    const poolStore = yield* resolvePoolStoreService();
    const effectiveHostQuotaEnv = options.hostQuotaEnv ?? process.env;
    const validated = yield* operations.validate(() => {
      const groupId = options.groupId.trim();
      assertInput(
        /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(groupId),
        "groupId must be 1..64 alphanumeric/._- characters.",
      );
      assertInput(options.envName.trim().length > 0, "envName is required for stepRotationGroup.");
      const quotaLane: PoolQuotaLane = options.quotaLane ?? "standard";
      assertInput(
        (POOL_QUOTA_LANES as ReadonlyArray<string>).includes(quotaLane),
        "--quota-lane must be standard | storage.",
      );
      const rotateAfterSeconds = options.rotateAfterSeconds ?? DEFAULT_ROTATE_AFTER_SECONDS;
      assertInput(
        Number.isInteger(rotateAfterSeconds) && rotateAfterSeconds >= 60 && rotateAfterSeconds <= 85_800,
        "--rotate-after must be between 60 and 85800 seconds.",
      );
      const ttlSeconds = options.ttlSeconds ?? DEFAULT_POOL_LEASE_TTL_SECONDS;
      const keepWarmSeconds = options.keepWarmSeconds ?? DEFAULT_POOL_KEEP_WARM_SECONDS;
      const maxActiveVms = resolveEffectiveMaxActiveVms(
        options.maxActiveVms,
        DEFAULT_POOL_MAX_ACTIVE_VMS,
        effectiveHostQuotaEnv,
      );
      return {
        groupId,
        envName: options.envName.trim(),
        quotaLane,
        ownerId: (options.ownerId ?? `rot:${groupId}`).trim(),
        priority: options.priority ?? ("high" as const),
        tier: options.tier ?? ("cheap" as const),
        rotateAfterSeconds,
        ttlSeconds,
        keepWarmSeconds,
        maxActiveVms,
        drainPollIntervalMs: Math.max(10, options.drainPollIntervalMs ?? 1_000),
        drainTimeoutMs: Math.max(100, options.drainTimeoutMs ?? 300_000),
        maxSpawnAttempts: Math.max(1, options.maxSpawnAttempts ?? 8),
      };
    });

    const initialNowMs = yield* Clock.currentTimeMillis;
    let group = yield* poolStore.getRotationGroup(validated.groupId);
    if (!group) {
      group = yield* poolStore.upsertRotationGroup({
        groupId: validated.groupId,
        envName: validated.envName,
        quotaLane: validated.quotaLane,
        state: "SPAWNING_NEXT",
        generationEpoch: 0,
        attempt: 0,
        rotateAfterSeconds: validated.rotateAfterSeconds,
        updatedAt: formatIsoTimestamp(initialNowMs),
      });
    } else if (options.rotateAfterSeconds !== undefined && group.rotateAfterSeconds !== validated.rotateAfterSeconds) {
      group = yield* poolStore.upsertRotationGroup({
        ...group,
        rotateAfterSeconds: validated.rotateAfterSeconds,
        updatedAt: formatIsoTimestamp(initialNowMs),
      });
    }

    const startingEpoch = group.generationEpoch;

    if (group.state === "ARCHIVED") {
      return {
        rotated: false,
        reason: "already-archived" as const,
        previousEpoch: startingEpoch,
        generationEpoch: group.generationEpoch,
        group,
      };
    }

    // Retire an ACTIVE group directly into DRAINING_OLD -> ARCHIVED without spawning epoch E+1
    if (options.retireGroup && group.state === "ACTIVE") {
      group = yield* poolStore.upsertRotationGroup({
        ...group,
        state: "DRAINING_OLD",
        drainingSlotId: group.activeSlotId,
        drainingAgentId: group.activeAgentId,
        drainingLeaseId: group.activeLeaseId,
        drainingEpoch: group.generationEpoch,
        activeSlotId: undefined,
        activeAgentId: undefined,
        activeLeaseId: undefined,
        activeEpochStartedAtMs: undefined,
        updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
      });
    }

    if (group.state === "ACTIVE") {
      if (!group.activeSlotId || !group.activeLeaseId) {
        group = yield* poolStore.upsertRotationGroup({
          ...group,
          state: "SPAWNING_NEXT",
          updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
        });
      } else {
        const checkMs = yield* Clock.currentTimeMillis;
        const startedMs = group.activeEpochStartedAtMs ?? checkMs;
        const elapsedMs = Math.max(0, checkMs - startedMs);
        const rotateThresholdMs = group.rotateAfterSeconds * 1000;
        if (!options.forceRotate && elapsedMs < rotateThresholdMs) {
          if (!options.waitUntilDue) {
            const pair = yield* loadSlotAndLease(poolStore, group.activeSlotId, group.activeLeaseId, checkMs);
            return {
              rotated: false,
              reason: "not-due" as const,
              previousEpoch: startingEpoch,
              generationEpoch: group.generationEpoch,
              group,
              ...(pair ? { activeSlot: pair.slot, activeLease: pair.lease } : {}),
            };
          }
          yield* Effect.sleep(rotateThresholdMs - elapsedMs);
        }
        group = yield* poolStore.upsertRotationGroup({
          ...group,
          state: "SPAWNING_NEXT",
          updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
        });
      }
    }

    const targetEpoch = group.state === "DRAINING_OLD" ? group.generationEpoch : group.generationEpoch + 1;
    let nextBundle:
      | { readonly slot: PoolSlotRecord; readonly lease: PoolLeaseRecord; readonly descriptor: PoolSlotDescriptor }
      | undefined;

    if (group.state === "SPAWNING_NEXT") {
      const spawned = yield* spawnOrAdoptNextGenerationSlot({
        group,
        targetEpoch,
        ownerId: validated.ownerId,
        priority: validated.priority,
        tier: validated.tier,
        ttlSeconds: validated.ttlSeconds,
        keepWarmSeconds: validated.keepWarmSeconds,
        maxActiveVms: validated.maxActiveVms,
        hostQuotaEnv: effectiveHostQuotaEnv,
        affinity: options.affinity,
        purpose: options.purpose ?? `rotation:${validated.groupId}:e${targetEpoch}`,
        keepSimulator: options.keepSimulator,
        maxSpawnAttempts: validated.maxSpawnAttempts,
      }).pipe(Effect.provideService(PoolStore, poolStore));
      group = spawned.group;
      nextBundle = { slot: spawned.slot, lease: spawned.lease, descriptor: spawned.descriptor };
    }

    if (group.state === "WARMING_UP") {
      if (!nextBundle && group.nextSlotId && group.nextLeaseId) {
        nextBundle = yield* loadSlotAndLease(
          poolStore,
          group.nextSlotId,
          group.nextLeaseId,
          yield* Clock.currentTimeMillis,
        );
      }
      if (!nextBundle) {
        // Next lease expired or disappeared while crashed in WARMING_UP -> advance attempt & respawn cleanly
        group = yield* poolStore.advanceRotationAttemptAndClearReservation({
          groupId: group.groupId,
          clearRequestId: group.nextRequestId,
          lastError: "crash-recovery:warming-slot-missing",
        });
        group = yield* poolStore.upsertRotationGroup({
          ...group,
          state: "SPAWNING_NEXT",
          updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
        });
        return yield* stepRotationGroup(options);
      }

      if (options.hooks?.warmHook) {
        yield* options.hooks.warmHook({
          group,
          targetEpoch,
          nextSlot: nextBundle.slot,
          nextLease: nextBundle.lease,
          nextDescriptor: nextBundle.descriptor,
        });
      }

      group = yield* poolStore.upsertRotationGroup({
        ...group,
        state: "CUTOVER_INTENT",
        updatedAt: formatIsoTimestamp(yield* Clock.currentTimeMillis),
      });
    }

    if (group.state === "CUTOVER_INTENT") {
      // Crash Boundary 4: inspectActualEpoch() keyless forward push BEFORE attempting cutoverHook!
      const observedActualEpoch = options.hooks?.inspectActualEpoch
        ? yield* options.hooks.inspectActualEpoch({ group, targetEpoch })
        : undefined;
      const alreadySwitchedExternally =
        observedActualEpoch !== undefined && observedActualEpoch >= targetEpoch;

      if (!nextBundle && group.nextSlotId && group.nextLeaseId) {
        nextBundle = yield* loadSlotAndLease(
          poolStore,
          group.nextSlotId,
          group.nextLeaseId,
          yield* Clock.currentTimeMillis,
        );
      }

      if (!alreadySwitchedExternally) {
        if (!nextBundle) {
          return yield* Effect.fail(new Fault({
            code: "POOL_LEASE_EXPIRED",
            message: `Next-generation lease "${group.nextLeaseId ?? "unknown"}" missing during CUTOVER_INTENT for group "${group.groupId}".`,
          }));
        }
        if (options.hooks?.cutoverHook) {
          yield* options.hooks.cutoverHook({
            group,
            targetEpoch,
            nextSlot: nextBundle.slot,
            nextLease: nextBundle.lease,
            nextDescriptor: nextBundle.descriptor,
            previousSlotId: group.activeSlotId,
            previousAgentId: group.activeAgentId,
            previousLeaseId: group.activeLeaseId,
          });
        }
      }

      const cutoverNowMs = yield* Clock.currentTimeMillis;
      const nextStartedMs = nextBundle?.slot.epochStartedAtMs ?? cutoverNowMs;
      group = yield* poolStore.upsertRotationGroup({
        ...group,
        state: "DRAINING_OLD",
        generationEpoch: targetEpoch,
        drainingSlotId: group.activeSlotId,
        drainingAgentId: group.activeAgentId,
        drainingLeaseId: group.activeLeaseId,
        drainingEpoch: group.activeSlotId ? group.generationEpoch : undefined,
        activeSlotId: group.nextSlotId,
        activeAgentId: group.nextAgentId,
        activeLeaseId: group.nextLeaseId,
        activeEpochStartedAtMs: nextStartedMs,
        nextSlotId: undefined,
        nextAgentId: undefined,
        nextLeaseId: undefined,
        nextRequestId: undefined,
        lastError: undefined,
        updatedAt: formatIsoTimestamp(cutoverNowMs),
      });
    }

    if (group.state === "DRAINING_OLD") {
      if (group.drainingLeaseId || group.drainingSlotId || group.drainingAgentId) {
        if (options.hooks?.drainGuard) {
          const drainDeadlineMs = (yield* Clock.currentTimeMillis) + validated.drainTimeoutMs;
          while (true) {
            const drained = yield* options.hooks.drainGuard({
              group,
              drainingSlotId: group.drainingSlotId,
              drainingAgentId: group.drainingAgentId,
              drainingLeaseId: group.drainingLeaseId,
              drainingEpoch: group.drainingEpoch,
            });
            if (drained) break;
            const nowAfterDrainCheck = yield* Clock.currentTimeMillis;
            if (nowAfterDrainCheck >= drainDeadlineMs) {
              return yield* Effect.fail(new Fault({
                code: "WAIT_TIMEOUT",
                message: `Drain guard did not clear old slot "${group.drainingSlotId ?? group.drainingAgentId ?? "unknown"}" within ${validated.drainTimeoutMs}ms.`,
              }));
            }
            yield* Effect.sleep(validated.drainPollIntervalMs);
          }
        }

        yield* poolRelease({
          ...(group.drainingLeaseId
            ? { leaseId: group.drainingLeaseId }
            : group.drainingSlotId
              ? { slotId: group.drainingSlotId }
              : { agentId: group.drainingAgentId }),
          archive: true,
          waitArtifactsTimeoutSeconds: options.waitArtifactsTimeoutSeconds,
          requireFinishedArtifacts: options.requireFinishedArtifacts,
          allowDirty: options.allowDirty ?? true,
          __bypassDelegationProxy: true,
        }).pipe(Effect.provideService(PoolStore, poolStore));
      }

      const settledNowMs = yield* Clock.currentTimeMillis;
      const nextState: RotationState = options.retireGroup ? "ARCHIVED" : "ACTIVE";
      group = yield* poolStore.upsertRotationGroup({
        ...group,
        state: nextState,
        attempt: 0,
        drainingSlotId: undefined,
        drainingAgentId: undefined,
        drainingLeaseId: undefined,
        drainingEpoch: undefined,
        lastError: undefined,
        updatedAt: formatIsoTimestamp(settledNowMs),
      });
    }

    const finalNowMs = yield* Clock.currentTimeMillis;
    const activePair = group.activeSlotId && group.activeLeaseId
      ? yield* loadSlotAndLease(poolStore, group.activeSlotId, group.activeLeaseId, finalNowMs)
      : undefined;

    return {
      rotated: group.generationEpoch > startingEpoch || options.retireGroup === true,
      reason: options.retireGroup
        ? ("retired" as const)
        : startingEpoch === 0
          ? ("bootstrapped" as const)
          : ("rotated" as const),
      previousEpoch: startingEpoch,
      generationEpoch: group.generationEpoch,
      group,
      ...(activePair ? { activeSlot: activePair.slot, activeLease: activePair.lease } : {}),
    };
  });
}

export interface PoolReconcileWorkflowOptions<RHook = never> extends PoolReconcileOptions {
  readonly inspectActualEpoch?: ((ctx: RotationInspectEpochContext) => Effect.Effect<number | undefined, Fault, RHook>) | undefined;
}

export interface PoolReconcileWorkflowResult extends PoolReconcileResult {
  readonly advancedCutoverGroupIds: ReadonlyArray<string>;
}

/**
 * Reconciles pool leases, dual-branch SSH `.lock + .expires` holds, `ARCHIVE_PENDING` cloud retirements,
 * and keyless `CUTOVER_INTENT -> DRAINING_OLD` forward recovery.
 */
export function poolReconcile<RHook = never>(
  options: PoolReconcileWorkflowOptions<RHook> = {},
): Effect.Effect<PoolReconcileWorkflowResult, Fault, RotationRuntimeEnv | RHook> {
  return Effect.gen(function* () {
    const poolStore = yield* resolvePoolStoreService();
    const advancedCutoverGroupIds: string[] = [];

    if (!options.dryRun && options.inspectActualEpoch) {
      const groups = yield* poolStore.listRotationGroups(options.env);
      for (const group of groups) {
        if (group.state !== "CUTOVER_INTENT") continue;
        const targetEpoch = group.generationEpoch + 1;
        const actualEpoch = yield* options.inspectActualEpoch({ group, targetEpoch });
        if (actualEpoch !== undefined && actualEpoch >= targetEpoch) {
          const advanceNowMs = options.nowMs ?? (yield* Clock.currentTimeMillis);
          const slots = yield* poolStore.listSlots({ nowMs: advanceNowMs });
          const nextSlot = group.nextSlotId ? slots.find((s) => s.slotId === group.nextSlotId) : undefined;
          yield* poolStore.upsertRotationGroup({
            ...group,
            state: "DRAINING_OLD",
            generationEpoch: targetEpoch,
            drainingSlotId: group.activeSlotId,
            drainingAgentId: group.activeAgentId,
            drainingLeaseId: group.activeLeaseId,
            drainingEpoch: group.activeSlotId ? group.generationEpoch : undefined,
            activeSlotId: group.nextSlotId,
            activeAgentId: group.nextAgentId,
            activeLeaseId: group.nextLeaseId,
            activeEpochStartedAtMs: nextSlot?.epochStartedAtMs ?? advanceNowMs,
            nextSlotId: undefined,
            nextAgentId: undefined,
            nextLeaseId: undefined,
            nextRequestId: undefined,
            lastError: undefined,
            updatedAt: formatIsoTimestamp(advanceNowMs),
          });
          advancedCutoverGroupIds.push(group.groupId);
        }
      }
    }

    const base = yield* poolReconcileCore(options).pipe(Effect.provideService(PoolStore, poolStore));
    return {
      ...base,
      advancedCutoverGroupIds,
    };
  });
}
