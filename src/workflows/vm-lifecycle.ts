import { Clock, Effect, Option } from "effect";
import { formatIsoTimestamp } from "../kernel/clock.ts";
import { assertInput, Fault } from "../kernel/errors.ts";
import * as operations from "../modules/agents/operations.ts";
import { isDelegationProxyEnvActive, resolvePoolDelegationStore } from "../modules/bridge/delegation.ts";
import {
  buildFencedWarmReleaseScript,
  cascadeRevokeDelegationsForParent,
  DEFAULT_POOL_KEEP_WARM_SECONDS,
  inferPlatformFromEnvOrUser,
  makePoolStore,
  parsePoolDurationSeconds,
  poolComplete,
  poolRelease,
  poolStatus,
  PoolStore,
  resolvePoolRemoteWorkDir,
  type PoolLeaseRecord,
  type PoolSlotRecord,
} from "../modules/pool/service.ts";
import {
  isWindowsEnvName,
  resolveTargetVm,
  resolveVmDefaults,
  vmDownCore,
  vmExec as vmExecModule,
  vmReconcileCore,
  vmSsh as vmSshModule,
  vmSync as vmSyncModule,
  VmTransport,
  type VmDownOptions,
  type VmExecOptions,
  type VmReconcileOptions,
  type VmSshOptions,
  type VmSyncOptions,
  type ResolvedVmTarget,
} from "../modules/vm/service.ts";
import { loadUserConfig } from "../platform/config.ts";
import { defaultStateDir } from "../platform/quota.ts";
import { ReceiptStore } from "../platform/receipts.ts";

const LEASE_SELECTOR_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

function resolvePoolStoreService() {
  return Effect.gen(function* () {
    const opt = yield* Effect.serviceOption(PoolStore);
    return Option.isSome(opt) ? opt.value : makePoolStore(defaultStateDir());
  });
}

export function resolveFencedPoolLeaseTarget(leaseIdRaw: string) {
  return Effect.gen(function* () {
    const leaseId = leaseIdRaw.trim();
    yield* operations.validate(() => {
      assertInput(leaseId.length > 0 && LEASE_SELECTOR_RE.test(leaseId), "Invalid --lease-id.");
    });
    const nowMs = yield* Clock.currentTimeMillis;
    let lease: PoolLeaseRecord | undefined;
    let slot: PoolSlotRecord | undefined;

    if (isDelegationProxyEnvActive(process.env)) {
      const statusRes = yield* Effect.result(poolStatus({ syncLive: false }));
      if (statusRes._tag === "Success" && statusRes.success && typeof statusRes.success === "object") {
        const activeLeases = Array.isArray((statusRes.success as { activeLeases?: unknown }).activeLeases)
          ? ((statusRes.success as { activeLeases: ReadonlyArray<PoolLeaseRecord> }).activeLeases)
          : [];
        const slots = Array.isArray((statusRes.success as { slots?: unknown }).slots)
          ? ((statusRes.success as { slots: ReadonlyArray<PoolSlotRecord> }).slots)
          : [];
        lease = activeLeases.find((l) => l.leaseId === leaseId);
        if (lease) {
          slot = slots.find((s) => s.slotId === lease!.slotId);
        }
      }
    }

    if (!lease) {
      const poolStore = yield* resolvePoolStoreService();
      lease = yield* poolStore.findLeaseById(leaseId);
      if (lease) {
        const allSlots = yield* poolStore.listSlots({ nowMs });
        slot = allSlots.find((s) => s.slotId === lease!.slotId);
      }
    }

    if (!lease) {
      return yield* Effect.fail(new Fault({
        code: "POOL_LEASE_NOT_FOUND",
        message: `Pool lease "${leaseId}" was not found.`,
      }));
    }
    if (lease.releasedAtMs !== undefined || lease.expiresAtMs <= nowMs) {
      return yield* Effect.fail(new Fault({
        code: "POOL_LEASE_EXPIRED",
        message: `Pool lease "${leaseId}" is no longer active; refusing data-plane access to prevent cross-project interference.`,
        details: {
          leaseId,
          slotId: lease.slotId,
          agentId: lease.agentId,
          releasedAtMs: lease.releasedAtMs,
          expiresAtMs: lease.expiresAtMs,
        },
      }));
    }

    const host = lease.descriptor?.host ?? slot?.host;
    const sshUser = lease.descriptor?.sshUser ?? slot?.sshUser ?? "ubuntu";
    const envName = lease.descriptor?.envName ?? slot?.envName;
    const platform = lease.descriptor?.platform ?? slot?.platform ?? "linux";
    const syncDriver = lease.descriptor?.syncDriver ?? slot?.syncDriver ?? "rsync";
    const workDir = lease.descriptor?.workDir
      ?? resolvePoolRemoteWorkDir(platform, sshUser, lease.affinity ?? slot?.lastAffinityKey);
    const remainingSeconds = Math.max(1, Math.floor((lease.expiresAtMs - nowMs) / 1000));
    const expiresAtEpoch = Math.floor(lease.expiresAtMs / 1000);

    const preResolvedTarget: ResolvedVmTarget | undefined = host
      ? {
          agentId: lease.agentId,
          requestId: lease.requestId,
          ...(envName ? { environmentName: envName, target: envName } : {}),
          ...(slot?.vmName ? { vmName: slot.vmName } : {}),
          host,
          sshUser,
          sshReachable: true,
          syncDriver,
          leased: true,
          expiresAtEpoch,
          remainingSeconds,
          ...(lease.descriptor?.dnsName ?? slot?.dnsName
            ? { remoteHostname: lease.descriptor?.dnsName ?? slot?.dnsName }
            : {}),
        }
      : undefined;

    return {
      lease,
      slot,
      agentId: lease.agentId,
      sshUser,
      workDir,
      preResolvedTarget,
    };
  });
}

function assertNoConflictingSelectorsWithLease(options: {
  readonly leaseId?: string | undefined;
  readonly name?: string | undefined;
  readonly agentId?: string | undefined;
  readonly requestId?: string | undefined;
}) {
  return operations.validate(() => {
    if (!options.leaseId) return;
    assertInput(
      options.name === undefined && options.agentId === undefined && options.requestId === undefined,
      "Do not combine --lease-id with --name, --agent-id, or --request-id.",
    );
  });
}

export function vmExec(options: VmExecOptions & { readonly leaseId?: string | undefined }) {
  return Effect.gen(function* () {
    if (!options.leaseId) {
      return yield* vmExecModule(options);
    }
    yield* assertNoConflictingSelectorsWithLease(options);
    yield* operations.validate(() => {
      assertInput(
        !options.release,
        "Do not combine --lease-id with `vm exec --release`; return pooled leases via `cursor-use pool release <lease-id>`.",
      );
    });
    const resolved = yield* resolveFencedPoolLeaseTarget(options.leaseId);
    return yield* vmExecModule({
      ...options,
      agentId: resolved.agentId,
      sshUser: options.sshUser ?? resolved.sshUser,
      cwd: options.cwd ?? resolved.workDir,
      ensureCwdExists: options.cwd === undefined && Boolean(resolved.workDir),
      preResolvedTarget: resolved.preResolvedTarget,
    });
  });
}

export function vmSync(options: VmSyncOptions & { readonly leaseId?: string | undefined }) {
  return Effect.gen(function* () {
    if (!options.leaseId) {
      return yield* vmSyncModule(options);
    }
    yield* assertNoConflictingSelectorsWithLease(options);
    const resolved = yield* resolveFencedPoolLeaseTarget(options.leaseId);
    return yield* vmSyncModule({
      ...options,
      agentId: resolved.agentId,
      sshUser: options.sshUser ?? resolved.sshUser,
      preResolvedTarget: resolved.preResolvedTarget,
    });
  });
}

export function vmSsh(options: VmSshOptions & { readonly leaseId?: string | undefined }) {
  return Effect.gen(function* () {
    if (!options.leaseId) {
      return yield* vmSshModule(options);
    }
    yield* assertNoConflictingSelectorsWithLease(options);
    const resolved = yield* resolveFencedPoolLeaseTarget(options.leaseId);
    return yield* vmSshModule({
      ...options,
      agentId: resolved.agentId,
      sshUser: options.sshUser ?? resolved.sshUser,
      preResolvedTarget: resolved.preResolvedTarget,
    });
  });
}

export type VmDownWorkflowOptions = VmDownOptions & {
  readonly leaseId?: string | undefined;
  readonly keepWarm?: string | number | undefined;
};

export function vmDown(options: VmDownWorkflowOptions) {
  const hooks = {
    cascadeRevokeParent: ({ parentAgentId, stateDir }: { readonly parentAgentId: string; readonly stateDir: string }) =>
      cascadeRevokeDelegationsForParent({ parentAgentId, stateDir }),
  };

  return Effect.gen(function* () {
    if (options.leaseId) {
      yield* assertNoConflictingSelectorsWithLease(options);
      const poolStore = yield* resolvePoolStoreService();
      const rel = yield* poolRelease({
        leaseId: options.leaseId,
        keepWarm: options.keepWarm,
        archive: options.archive,
        waitArtifactsTimeoutSeconds: options.waitTimeoutSeconds,
        requireFinishedArtifacts: options.requireFinishedArtifacts,
        saveBundleDir: options.saveBundleDir,
        savePatchDir: options.savePatchDir,
        allowDirty: options.allowDirty,
      }).pipe(Effect.provideService(PoolStore, poolStore));
      const first = rel.items[0];
      const baseShape: {
        readonly runId?: string | undefined;
        readonly requestId?: string | undefined;
        readonly host?: string | undefined;
        readonly terminalStatus?: string | undefined;
        readonly usage?: unknown;
        readonly savedBundles?: ReadonlyArray<never> | undefined;
      } = {};
      return {
        ...baseShape,
        released: rel.releasedCount > 0,
        releaseMethod: "ssh-lease-file" as const,
        ...(first?.agentId ? { agentId: first.agentId } : {}),
        leaseId: options.leaseId,
        ...(first?.slotId ? { slotId: first.slotId } : {}),
        ...(rel.keepWarmSeconds !== undefined ? { keepWarmSeconds: rel.keepWarmSeconds } : {}),
        downloadedArtifacts: [],
        archived: rel.archivedCount > 0,
        ...(rel.revokedDelegationIds && rel.revokedDelegationIds.length > 0
          ? {
              revokedDelegationIds: rel.revokedDelegationIds,
              cascadeReleasedChildCount: rel.cascadeReleasedChildCount ?? 0,
            }
          : {}),
      };
    }

    const keepWarmSeconds = options.keepWarm !== undefined
      ? yield* operations.validate(() =>
          parsePoolDurationSeconds(options.keepWarm, DEFAULT_POOL_KEEP_WARM_SECONDS, "--keep-warm"),
        )
      : undefined;

    if (keepWarmSeconds !== undefined && keepWarmSeconds > 0) {
      yield* operations.validate(() => {
        assertInput(!options.archive, "Do not combine `--keep-warm` (> 0) with `--archive` on `vm down`.");
        assertInput(
          options.pullArtifactsDir === undefined,
          "Do not combine `--keep-warm` (> 0) with `--pull-artifacts` on `vm down` (S3 artifact finalization requires closing the run).",
        );
      });

      const config = yield* loadUserConfig();
      const { sshUser, sshUsers, explicitSshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() =>
        resolveVmDefaults(config, { sshUser: options.sshUser, tailscaleTag: options.tailscaleTag }),
      );
      const target = options.preResolvedTarget ?? (yield* resolveTargetVm({
        name: options.name,
        offOk: false,
        agentId: options.agentId,
        requestId: options.requestId,
        sshUser,
        sshUsers,
        explicitSshUser,
        tailscaleTag,
        connectTimeoutSeconds,
      }));
      const envName = target.environmentName ?? target.target ?? "";
      yield* operations.validate(() => {
        assertInput(Boolean(target.agentId && target.host && target.sshReachable), "Warm pool handoff (`vm down --keep-warm`) requires an online SSH-reachable Cloud VM with a known agentId.");
        assertInput(!isWindowsEnvName(envName), "Windows environments do not support SSH warm-pool handoff.");
      });

      const targetSshUser = explicitSshUser ? sshUser : (target.sshUser ?? sshUser);
      const transport = yield* VmTransport;
      const receiptStore = yield* ReceiptStore;
      const poolStore = yield* resolvePoolStoreService();
      const nowMs = yield* Clock.currentTimeMillis;
      const nowSec = Math.floor(nowMs / 1000);
      const expEpoch = nowSec + keepWarmSeconds;

      yield* Effect.ignore(receiptStore.unpin({ agentId: target.agentId!, reason: "warm-yield" }));
      const dlgStore = yield* resolvePoolDelegationStore();
      const activeForParent = yield* Effect.orElseSucceed(
        dlgStore.listActiveForParent({ parentAgentId: target.agentId! }),
        () => [] as const,
      );
      if (activeForParent.length > 0) {
        yield* hooks.cascadeRevokeParent({
          parentAgentId: target.agentId!,
          stateDir: dlgStore.stateDir ?? defaultStateDir(),
        });
      }

      const sshRes = yield* transport.sshExec({
        host: target.host!,
        user: targetSshUser,
        remoteCommand: buildFencedWarmReleaseScript(`vm-yield-${target.agentId}`, expEpoch),
        connectTimeoutSeconds,
        timeoutSeconds: Math.max(connectTimeoutSeconds + 10, 15),
      });
      if (sshRes.exitCode !== 0) {
        return yield* Effect.fail(new Fault({
          code: "VM_RELEASE_UNCONFIRMED",
          message: `Failed to hand off VM "${target.agentId}" to warm pool: ${sshRes.stderr.trim() || `SSH exit ${sshRes.exitCode}`}`,
        }));
      }
      if (sshRes.stdout.includes("SLOT_TAINTED")) {
        const retired = yield* vmDownCore({
          ...options,
          preResolvedTarget: target,
          archive: true,
          allowDirty: true,
        }, hooks);
        yield* Effect.ignore(poolStore.markArchivedByAgent(target.agentId!, nowMs));
        return { ...retired, releaseMethod: "archived-tainted" as const };
      }

      const holdConfirmed = sshRes.stdout.includes("HOLD_CONFIRMED");
      const effectiveEnv = envName || "env-linux";
      const meta = inferPlatformFromEnvOrUser(effectiveEnv, targetSshUser);
      const slotId = `slot-${target.agentId!.slice(3, 11)}`;
      yield* poolStore.upsertSlot({
        slotId,
        agentId: target.agentId!,
        ...(target.vmName ? { vmName: target.vmName } : {}),
        envName: effectiveEnv,
        platform: meta.platform,
        hibernateSemantics: meta.hibernateSemantics,
        state: holdConfirmed ? "IDLE_WARM" : "HOT_IDLE",
        host: target.host,
        ...(target.remoteHostname ? { dnsName: target.remoteHostname } : {}),
        sshUser: targetSshUser === "lume" ? "lume" : meta.sshUser,
        ephemeralRoot: meta.ephemeralRoot,
        reposRoot: meta.reposRoot,
        syncDriver: target.syncDriver === "artifacts" ? "rsync" : target.syncDriver,
        freezeStage: holdConfirmed ? "LOCKED" : "HOT_IDLE",
        vmLeaseExpiresAtMs: holdConfirmed ? expEpoch * 1000 : nowMs,
        idleSinceMs: nowMs,
        lastProbedAtMs: nowMs,
        enrolled: true,
        ...(target.startedAtEpoch ? { epochStartedAtMs: target.startedAtEpoch * 1000 } : {}),
        updatedAt: formatIsoTimestamp(nowMs),
      });

      return {
        ...({
          runId: target.runId,
          requestId: target.requestId,
          terminalStatus: undefined as string | undefined,
          usage: undefined as unknown,
          savedBundles: undefined as ReadonlyArray<never> | undefined,
        }),
        released: true,
        releaseMethod: holdConfirmed ? ("warm-pool-enrolled" as const) : ("hot-idle-enrolled" as const),
        enrolled: true,
        slotId,
        agentId: target.agentId!,
        ...(target.vmName ? { vmName: target.vmName } : {}),
        host: target.host!,
        keepWarmSeconds,
        downloadedArtifacts: [],
        archived: false,
      };
    }

    const res = yield* vmDownCore(options, hooks);
    if (res.archived && res.agentId) {
      const poolStore = yield* resolvePoolStoreService();
      yield* Effect.ignore(poolStore.markArchivedByAgent(res.agentId));
    }
    return res;
  });
}

export function vmReconcile(options: VmReconcileOptions = {}) {
  return vmReconcileCore(options, {
    completeDelegation: (input) =>
      poolComplete({ ...input, __bypassDelegationProxy: true }),
  });
}
