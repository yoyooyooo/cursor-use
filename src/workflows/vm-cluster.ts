import { vmDown } from "./vm-lifecycle.ts";
import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Clock, Effect, Option } from "effect";
import type { DownloadOptions } from "../modules/artifacts/download.ts";
import { loadUserConfig } from "../platform/config.ts";
import { hasConfiguredCursorApiKey, loadCursorUseEnv } from "../platform/env-config.ts";
import { assertInput, Fault } from "../kernel/errors.ts";
import * as operations from "../modules/agents/operations.ts";
import { ReceiptStore, type Receipt, type VmPin } from "../platform/receipts.ts";
import {
  activeReceiptsByAgent,
  listVms,
  parseVmLabels,
  previewVmUp,
  resolveVmDefaults,
  resolveVmExecStdin,
  shellQuote,
  vmPin,
  VmTransport,
  vmUp,
  withSlidingLeaseRenewal,
  type DiscoveredVm,
  type ResolvedVmTarget,
} from "../modules/vm/service.ts";

const CLUSTER_PREFIX_RE = /^[a-z0-9](?:[a-z0-9._-]{0,46}[a-z0-9])?$/;

export function validateClusterPrefix(prefix: string): string {
  assertInput(
    typeof prefix === "string" && CLUSTER_PREFIX_RE.test(prefix),
    `Invalid cluster --prefix "${String(prefix)}". Expected 1-48 lowercase DNS-label characters [a-z0-9._-].`,
  );
  return prefix;
}

export function formatShardName(prefix: string, index1Based: number, totalCount: number): string {
  const validPrefix = validateClusterPrefix(prefix);
  assertInput(
    Number.isInteger(totalCount) && totalCount >= 1 && totalCount <= 50,
    "--count must be an integer between 1 and 50.",
  );
  assertInput(
    Number.isInteger(index1Based) && index1Based >= 1 && index1Based <= totalCount,
    `Shard index ${index1Based} out of range 1..${totalCount}.`,
  );
  const width = Math.max(2, String(totalCount).length);
  return `${validPrefix}-${String(index1Based).padStart(width, "0")}`;
}

function isTransientBurstRateLimit(fault: Fault): boolean {
  const pcode = (fault.providerCode ?? "").toLowerCase();
  return (fault.code === "RATE_LIMITED" || fault.status === 429)
    && (pcode === "rate_limit_exceeded" || pcode === "too_many_requests");
}

function isQuotaOrCapacityFault(fault: Fault): boolean {
  if (isTransientBurstRateLimit(fault)) return false;
  if (fault.code === "RATE_LIMITED" || fault.code === "QUOTA_EXHAUSTED" || fault.code === "LOCAL_RATE_LIMITED") return true;
  if (fault.status === 429 || fault.status === 402) return true;
  const pcode = (fault.providerCode ?? "").toLowerCase();
  if (
    pcode.includes("limit")
    || pcode.includes("quota")
    || pcode.includes("capacity")
    || pcode.includes("concurren")
    || pcode.includes("max_agents")
  ) {
    return true;
  }
  if (
    (fault.status === 403 || fault.status === 409)
    && /limit|quota|concurren|maximum|capacity|slot/i.test(fault.message)
  ) {
    return true;
  }
  return false;
}

function matchesClusterSelector(
  candidate: {
    readonly vmName?: string | undefined;
    readonly labels?: Readonly<Record<string, string>> | undefined;
  },
  prefix?: string | undefined,
  requiredLabels?: Readonly<Record<string, string>> | undefined,
): boolean {
  if (prefix !== undefined) {
    const byPrefix = candidate.vmName !== undefined
      && (candidate.vmName === prefix || candidate.vmName.startsWith(`${prefix}-`));
    const byClusterLabel = candidate.labels?.cluster === prefix;
    if (!byPrefix && !byClusterLabel) return false;
  }
  if (requiredLabels !== undefined) {
    for (const [k, val] of Object.entries(requiredLabels)) {
      if (candidate.labels?.[k] !== val) return false;
    }
  }
  return true;
}

export type VmClusterUpOptions = {
  readonly prefix: string;
  readonly count: number;
  readonly env?: string | undefined;
  readonly repo?: string | undefined;
  readonly ref?: string | undefined;
  readonly pr?: string | undefined;
  readonly repos?: ReadonlyArray<{ url: string; startingRef?: string | undefined; prUrl?: string | undefined }> | undefined;
  readonly scratch?: boolean | undefined;
  readonly model?: string | undefined;
  readonly tier?: string | undefined;
  readonly modelParams?: ReadonlyArray<{ id: string; value: string }> | undefined;
  readonly labels?: ReadonlyArray<string> | undefined;
  readonly autoPr?: boolean | undefined;
  readonly pushToRef?: boolean | undefined;
  readonly skipReviewerRequest?: boolean | undefined;
  readonly requestIdPrefix?: string | undefined;
  readonly ttlSeconds?: number | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly concurrency?: number | undefined;
  readonly allowPartial?: boolean | undefined;
  readonly pin?: boolean | undefined;
  readonly maxHours?: number | undefined;
  readonly rolloverAfterSeconds?: number | undefined;
  readonly rolloverJitterSeconds?: number | undefined;
  readonly dryRun?: boolean | undefined;
};

export type VmClusterShardItem = {
  readonly shardIndex: number;
  readonly shardNumber: number;
  readonly vmName: string;
  readonly status: "ready" | "failed" | "skipped-ceiling" | "dry-run";
  readonly mode?: "launched" | "extended" | "woken" | "launch" | undefined;
  readonly agentId?: string | undefined;
  readonly runId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly host?: string | undefined;
  readonly hostname?: string | undefined;
  readonly transport?: "ssh" | "control-plane-only" | undefined;
  readonly expiresAtEpoch?: number | undefined;
  readonly remainingSeconds?: number | undefined;
  readonly pinned?: boolean | undefined;
  readonly effectiveRolloverAfterSeconds?: number | undefined;
  readonly rolloverJitterSeconds?: number | undefined;
  readonly errorCode?: string | undefined;
  readonly providerCode?: string | undefined;
  readonly error?: string | undefined;
};

export const vmClusterUp = Effect.fn("vmCluster.up")(function* (options: VmClusterUpOptions) {
    const config = yield* loadUserConfig();
    const concurrency = options.concurrency ?? 5;
    const extraLabels = options.labels && options.labels.length > 0
      ? yield* parseVmLabels(options.labels)
      : undefined;

    const { prefix, count, ttlSeconds, sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      const validPrefix = validateClusterPrefix(options.prefix);
      assertInput(
        Number.isInteger(options.count) && options.count >= 1 && options.count <= 50,
        "--count must be an integer between 1 and 50.",
      );
      assertInput(
        Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 16,
        "--concurrency on `vm cluster up` must be an integer between 1 and 16.",
      );
      if (options.requestIdPrefix !== undefined) {
        assertInput(
          /^[A-Za-z0-9][A-Za-z0-9._:-]{0,110}$/.test(options.requestIdPrefix),
          "Invalid --request-id prefix for cluster launch.",
        );
      }
      const hasTarget = [
        options.env !== undefined,
        options.repo !== undefined,
        options.repos !== undefined,
        options.pr !== undefined,
        options.scratch === true,
      ].some(Boolean);
      assertInput(
        hasTarget,
        "`vm cluster up` requires a launch target (--env, --repo, --repos-file, --pr, or --scratch).",
      );
      const defaults = resolveVmDefaults(config, {
        ttlSeconds: options.ttlSeconds ?? 3600,
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
      });
      return { prefix: validPrefix, count: options.count, ...defaults };
    });

    const width = Math.max(2, String(count).length);
    const shardSpecs = Array.from({ length: count }, (_, idx) => {
      const shardNumber = idx + 1;
      const padded = String(shardNumber).padStart(width, "0");
      const vmName = formatShardName(prefix, shardNumber, count);
      const mergedLabelEntries = [
        ...(extraLabels ? Object.entries(extraLabels).map(([k, v]) => `${k}=${v}`) : []),
        `cluster=${prefix}`,
        `shard=${padded}`,
      ];
      const shardRequestId = options.requestIdPrefix !== undefined
        ? `${options.requestIdPrefix}-${padded}`
        : undefined;
      return {
        shardIndex: idx,
        shardNumber,
        padded,
        vmName,
        labelEntries: mergedLabelEntries,
        requestId: shardRequestId,
      };
    });

    if (options.dryRun) {
      const previews = yield* operations.validate(() =>
        shardSpecs.map((spec) => {
          const p = previewVmUp({
            env: options.env,
            repo: options.repo,
            ref: options.ref,
            pr: options.pr,
            repos: options.repos,
            scratch: options.scratch,
            model: options.model,
            tier: options.tier,
            modelParams: options.modelParams,
            name: spec.vmName,
            labels: spec.labelEntries,
            autoPr: options.autoPr,
            pushToRef: options.pushToRef,
            skipReviewerRequest: options.skipReviewerRequest,
            requestId: spec.requestId,
            ttlSeconds,
            sshUser,
            tailscaleTag,
            dryRun: true,
          }, config);
          return {
            shardIndex: spec.shardIndex,
            shardNumber: spec.shardNumber,
            vmName: spec.vmName,
            status: "dry-run" as const,
            mode: "launch" as const,
            ...(spec.requestId ? { requestId: spec.requestId } : {}),
            preview: p,
          };
        }),
      );
      return {
        dryRun: true as const,
        remoteValidated: false as const,
        prefix,
        requestedCount: count,
        concurrency,
        allowPartial: Boolean(options.allowPartial),
        pin: Boolean(options.pin),
        ttlSeconds,
        items: previews,
      };
    }

    const startMs = yield* Clock.currentTimeMillis;
    const store = yield* ReceiptStore;
    const existingSnapshot = yield* listVms({
      tailscaleTag,
      ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
      connectTimeoutSeconds,
      concurrency: Math.max(6, Math.min(20, concurrency * 2)),
    });
    const onlineByName = new Map<string, DiscoveredVm>();
    for (const vm of existingSnapshot.items) {
      if (vm.online && vm.vmName && !onlineByName.has(vm.vmName)) {
        onlineByName.set(vm.vmName, vm);
      }
    }

    // Upfront duplicate-name conflict guard (1 sweep instead of N sweeps!)
    for (const spec of shardSpecs) {
      const existingOnline = onlineByName.get(spec.vmName);
      if (!existingOnline || !spec.requestId) continue;
      const receiptOpt = yield* Effect.option(store.get(spec.requestId));
      const replayReceipt = receiptOpt._tag === "Some" ? receiptOpt.value : undefined;
      const sameIdentity = (replayReceipt?.agentId && existingOnline.agentId === replayReceipt.agentId)
        || existingOnline.requestId === spec.requestId
        || (replayReceipt?.vm?.host && existingOnline.host === replayReceipt.vm.host);
      if (!sameIdentity) {
        return yield* Effect.fail(new Fault({
          code: "DUPLICATE_VM_NAME",
          message: `An online Cloud VM named "${spec.vmName}" already exists under a different request.`,
          details: { name: spec.vmName, existingAgentId: existingOnline.agentId, existingHost: existingOnline.host },
        }));
      }
    }

    let ceilingReached = false;
    let ceilingReason: string | undefined;

    const rawShardOutcomes = yield* Effect.forEach(shardSpecs, (spec) => Effect.gen(function* () {
      if (options.allowPartial && ceilingReached) {
        return {
          shardIndex: spec.shardIndex,
          shardNumber: spec.shardNumber,
          vmName: spec.vmName,
          status: "skipped-ceiling" as const,
          ...(spec.requestId ? { requestId: spec.requestId } : {}),
          ...(ceilingReason ? { errorCode: ceilingReason } : {}),
          error: "Skipped after an earlier shard reached the account concurrency or quota ceiling.",
        } satisfies VmClusterShardItem;
      }

      const existingOnline = onlineByName.get(spec.vmName);
      const reuseWithoutLaunchTarget = existingOnline !== undefined && spec.requestId === undefined;
      const upRes = yield* Effect.result(
        reuseWithoutLaunchTarget
          ? vmUp({
              name: spec.vmName,
              labels: spec.labelEntries,
              ttlSeconds,
              ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
              tailscaleTag,
              timeoutSeconds: options.timeoutSeconds,
              skipDuplicateNameCheck: true,
            })
          : vmUp({
              env: options.env,
              repo: options.repo,
              ref: options.ref,
              pr: options.pr,
              repos: options.repos,
              scratch: options.scratch,
              model: options.model,
              tier: options.tier,
              modelParams: options.modelParams,
              name: spec.vmName,
              labels: spec.labelEntries,
              autoPr: options.autoPr,
              pushToRef: options.pushToRef,
              skipReviewerRequest: options.skipReviewerRequest,
              requestId: spec.requestId,
              ttlSeconds,
              ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
              tailscaleTag,
              timeoutSeconds: options.timeoutSeconds,
              skipDuplicateNameCheck: true,
            }),
      );

      if (upRes._tag === "Failure") {
        const fault = upRes.failure;
        if (options.allowPartial && isQuotaOrCapacityFault(fault)) {
          ceilingReached = true;
          ceilingReason = ceilingReason ?? fault.providerCode ?? fault.code;
        }
        return {
          shardIndex: spec.shardIndex,
          shardNumber: spec.shardNumber,
          vmName: spec.vmName,
          status: "failed" as const,
          ...(spec.requestId ? { requestId: spec.requestId } : {}),
          errorCode: fault.code,
          ...(fault.providerCode ? { providerCode: fault.providerCode } : {}),
          error: fault.message,
        } satisfies VmClusterShardItem;
      }

      const val = upRes.success;
      if ("dryRun" in val) {
        return {
          shardIndex: spec.shardIndex,
          shardNumber: spec.shardNumber,
          vmName: spec.vmName,
          status: "dry-run" as const,
        } satisfies VmClusterShardItem;
      }

      let pinned = false;
      let effectiveRolloverAfterSeconds: number | undefined;
      let rolloverJitterSeconds: number | undefined;
      if (options.pin && "agentId" in val && typeof val.agentId === "string") {
        const valHost = "host" in val && typeof val.host === "string" ? val.host : undefined;
        const valHostname = "hostname" in val && typeof val.hostname === "string" ? val.hostname : undefined;
        const valRunId = "runId" in val && typeof val.runId === "string" ? val.runId : undefined;
        const valReqId = "requestId" in val && typeof val.requestId === "string" ? val.requestId : spec.requestId;
        const valSshUser = "sshUser" in val && typeof val.sshUser === "string" ? val.sshUser : sshUser;
        const valLabels = "labels" in val && val.labels && typeof val.labels === "object"
          ? (val.labels as Readonly<Record<string, string>>)
          : undefined;
        const pinRes = yield* Effect.result(vmPin({
          agentId: val.agentId,
          ttlSeconds,
          maxHours: options.maxHours,
          rolloverAfterSeconds: options.rolloverAfterSeconds,
          rolloverJitterSeconds: options.rolloverJitterSeconds,
          tailscaleTag,
          ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
          connectTimeoutSeconds,
          preResolvedTarget: {
            agentId: val.agentId,
            runId: valRunId,
            requestId: valReqId,
            environmentName: options.env,
            host: valHost,
            sshUser: valSshUser,
            sshReachable: val.transport === "ssh" && valHost !== undefined,
            syncDriver: val.syncDriver,
            leased: true,
            expiresAtEpoch: val.expiresAtEpoch,
            remainingSeconds: val.remainingSeconds,
            remoteHostname: valHostname,
            vmName: spec.vmName,
            ...(valLabels ? { labels: valLabels } : {}),
          },
        }));
        if (pinRes._tag === "Success") {
          pinned = true;
          effectiveRolloverAfterSeconds = pinRes.success.pin.effectiveRolloverAfterSeconds;
          rolloverJitterSeconds = pinRes.success.pin.rolloverJitterSeconds;
        }
      }

      return {
        shardIndex: spec.shardIndex,
        shardNumber: spec.shardNumber,
        vmName: spec.vmName,
        status: "ready" as const,
        mode: val.mode,
        ...("agentId" in val && typeof val.agentId === "string" ? { agentId: val.agentId } : {}),
        ...("runId" in val && typeof val.runId === "string" ? { runId: val.runId } : {}),
        ...("requestId" in val && typeof val.requestId === "string" ? { requestId: val.requestId } : {}),
        ...("host" in val && typeof val.host === "string" ? { host: val.host } : {}),
        ...("hostname" in val && typeof val.hostname === "string" ? { hostname: val.hostname } : {}),
        transport: val.transport,
        expiresAtEpoch: val.expiresAtEpoch,
        remainingSeconds: val.remainingSeconds,
        ...(options.pin ? { pinned } : {}),
        ...(effectiveRolloverAfterSeconds !== undefined ? { effectiveRolloverAfterSeconds } : {}),
        ...(rolloverJitterSeconds !== undefined ? { rolloverJitterSeconds } : {}),
      } satisfies VmClusterShardItem;
    }), { concurrency });

    const wallDurationMs = Math.max(0, (yield* Clock.currentTimeMillis) - startMs);
    const readyItems = rawShardOutcomes.filter((i) => i.status === "ready");
    const readyCount = readyItems.length;
    const launchedCount = readyItems.filter((i) => i.mode === "launched").length;
    const extendedCount = readyItems.filter((i) => i.mode === "extended").length;
    const wokenCount = readyItems.filter((i) => i.mode === "woken").length;
    const failedCount = rawShardOutcomes.filter((i) => i.status === "failed").length;
    const skippedCeilingCount = rawShardOutcomes.filter((i) => i.status === "skipped-ceiling").length;
    const pinnedCount = readyItems.filter((i) => i.pinned === true).length;
    const peers = readyItems
      .filter((i) => typeof i.host === "string" && i.host.length > 0)
      .map((i) => ({
        shardIndex: i.shardIndex,
        shardNumber: i.shardNumber,
        vmName: i.vmName,
        host: i.host!,
        ...(i.hostname ? { hostname: i.hostname } : {}),
        ...(i.agentId ? { agentId: i.agentId } : {}),
        ...(i.runId ? { runId: i.runId } : {}),
        ...(i.requestId ? { requestId: i.requestId } : {}),
      }));

    const summary = {
      prefix,
      requestedCount: count,
      readyCount,
      partial: readyCount < count,
      ceilingReached,
      ...(ceilingReason ? { ceilingReason } : {}),
      launchedCount,
      extendedCount,
      wokenCount,
      failedCount,
      skippedCeilingCount,
      ...(options.pin ? { pinnedCount } : {}),
      concurrency,
      wallDurationMs,
      peers,
      items: rawShardOutcomes,
    };

    if ((!options.allowPartial && readyCount < count) || readyCount === 0) {
      const firstFailure = rawShardOutcomes.find((i) => i.status === "failed");
      return yield* Effect.fail(new Fault({
        code: "CLUSTER_UP_FAILED",
        message: readyCount === 0
          ? `Cluster "${prefix}" failed to start any ready shards (${firstFailure?.error ?? "no ready VMs"}).`
          : `Cluster "${prefix}" readied ${readyCount}/${count} shards (pass --allow-partial to accept partial capacity).`,
        ...(firstFailure?.providerCode ? { providerCode: firstFailure.providerCode } : {}),
        details: summary,
      }));
    }

    return summary;
});

export type VmClusterExecOptions = {
  readonly prefix?: string | undefined;
  readonly labels?: ReadonlyArray<string> | undefined;
  readonly command?: string | undefined;
  readonly argv?: ReadonlyArray<string> | undefined;
  readonly cwd?: string | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly concurrency?: number | undefined;
  readonly allowNonZero?: boolean | undefined;
  readonly stdin?: boolean | Uint8Array | string | undefined;
  readonly stdinFile?: string | undefined;
};

export const vmClusterExec = Effect.fn("vmCluster.exec")(function* (options: VmClusterExecOptions) {
    const config = yield* loadUserConfig();
    const concurrency = options.concurrency ?? 8;
    const timeoutSeconds = options.timeoutSeconds ?? 600;
    const requiredLabels = options.labels && options.labels.length > 0
      ? yield* parseVmLabels(options.labels)
      : undefined;

    const { validPrefix, baseExpr, sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      const p = options.prefix !== undefined ? validateClusterPrefix(options.prefix) : undefined;
      assertInput(
        p !== undefined || requiredLabels !== undefined,
        "Specify at least one cluster selector (--prefix or --label) on `vm cluster exec`.",
      );
      assertInput(
        Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 32,
        "--concurrency on `vm cluster exec` must be an integer between 1 and 32.",
      );
      assertInput(
        Number.isInteger(timeoutSeconds) && timeoutSeconds >= 1 && timeoutSeconds <= 3600,
        "--timeout must be between 1 and 3600 seconds.",
      );
      const hasCmd = options.command !== undefined && options.command.trim().length > 0;
      const hasArgv = options.argv !== undefined && options.argv.length > 0;
      assertInput(
        hasCmd !== hasArgv,
        "Provide either `-- <cmd...>` positional arguments or `--command <shell-cmd>`, not both.",
      );
      if (options.cwd !== undefined) {
        assertInput(options.cwd.length > 0 && !/[\0\r\n]/.test(options.cwd), "Invalid --cwd path.");
      }
      const expr = hasCmd ? options.command! : options.argv!.map(shellQuote).join(" ");
      const defaults = resolveVmDefaults(config, {
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
      });
      return { validPrefix: p, baseExpr: expr, ...defaults };
    });
    const stdinBytes = yield* resolveVmExecStdin({ stdin: options.stdin, stdinFile: options.stdinFile });

    const startMs = yield* Clock.currentTimeMillis;
    const discovered = yield* listVms({
      tailscaleTag,
      ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
      connectTimeoutSeconds,
      concurrency: Math.max(8, Math.min(24, concurrency * 2)),
    });

    const matchedRaw = discovered.items
      .filter((vm) => vm.online && matchesClusterSelector(vm, validPrefix, requiredLabels))
      .sort((a, b) => (a.vmName ?? a.host).localeCompare(b.vmName ?? b.host, undefined, { numeric: true }));

    if (matchedRaw.length === 0) {
      return yield* Effect.fail(new Fault({
        code: "NOT_FOUND",
        message: validPrefix
          ? `No online Cloud VMs matched cluster prefix "${validPrefix}".`
          : "No online Cloud VMs matched the requested --label selector.",
        nextStep: "run-vm-cluster-up",
        details: { prefix: validPrefix, labels: requiredLabels },
      }));
    }

    // Ensure every matched shard is SSH-reachable & actively leased (auto-waking when CURSOR_API_KEY is available).
    const readyShards = yield* Effect.forEach(matchedRaw, (vm) => Effect.gen(function* () {
      if (vm.sshReachable && vm.leased && vm.host) {
        return {
          vmName: vm.vmName ?? vm.hostName ?? vm.host,
          host: vm.host,
          sshUser: options.sshUser ?? vm.sshUser ?? sshUser,
          agentId: vm.agentId,
          runId: vm.runId,
          requestId: vm.requestId,
          woken: false,
        };
      }
      if (vm.agentId && (yield* hasConfiguredCursorApiKey)) {
        const woken = yield* vmUp({
          agentId: vm.agentId,
          ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
          tailscaleTag,
          skipDuplicateNameCheck: true,
        });
        if ("transport" in woken && woken.transport === "ssh" && "host" in woken && typeof woken.host === "string") {
          return {
            vmName: vm.vmName ?? vm.hostName ?? woken.host,
            host: woken.host,
            sshUser: options.sshUser ?? woken.sshUser ?? sshUser,
            agentId: vm.agentId,
            runId: woken.runId,
            requestId: woken.requestId,
            woken: woken.mode === "woken",
          };
        }
      }
      return yield* Effect.fail(new Fault({
        code: vm.sshReachable ? "VM_LEASE_INACTIVE" : "VM_SSH_UNREACHABLE",
        message: `Cluster shard "${vm.vmName ?? vm.host}" is not actively leased and reachable over Tailscale SSH.`,
        nextStep: "run-vm-cluster-up",
        details: { vmName: vm.vmName, host: vm.host, agentId: vm.agentId, leased: vm.leased, sshReachable: vm.sshReachable },
      }));
    }), { concurrency: Math.min(concurrency, 8) });

    const shardCount = readyShards.length;
    const peerHostsCsv = readyShards.map((s) => s.host).join(",");
    const peerMapCsv = readyShards.map((s) => `${s.vmName}=${s.host}`).join(",");
    const transport = yield* VmTransport;

    const items = yield* Effect.forEach(readyShards, (shard, idx) => Effect.gen(function* () {
      const shardStartMs = yield* Clock.currentTimeMillis;
      const envExports = [
        'PATH="${PATH:-/usr/bin:/bin:/usr/sbin:/sbin}:/opt/homebrew/bin:/usr/local/bin:${HOME:-/tmp}/.local/bin:${HOME:-/tmp}/.bun/bin"; export PATH',
        `export CURSOR_VM_CLUSTER_SIZE=${shellQuote(String(shardCount))}`,
        `export CURSOR_VM_SHARD_INDEX=${shellQuote(String(idx))}`,
        `export CURSOR_VM_SHARD_NUMBER=${shellQuote(String(idx + 1))}`,
        `export CURSOR_VM_NAME=${shellQuote(shard.vmName)}`,
        `export CURSOR_VM_HOST=${shellQuote(shard.host)}`,
        `export CURSOR_VM_PEERS=${shellQuote(peerHostsCsv)}`,
        `export CURSOR_VM_PEER_MAP=${shellQuote(peerMapCsv)}`,
      ].join("; ");
      const fullShellExpr = options.cwd
        ? `${envExports}; cd -- ${shellQuote(options.cwd)} && ${baseExpr}`
        : `${envExports}; ${baseExpr}`;

      const execOutcome = yield* Effect.result(
        withSlidingLeaseRenewal(
          shard.host,
          shard.sshUser,
          connectTimeoutSeconds,
          transport.sshExec({
            host: shard.host,
            user: shard.sshUser,
            remoteCommand: `bash -lc ${shellQuote(fullShellExpr)}`,
            connectTimeoutSeconds,
            timeoutSeconds,
            stdin: stdinBytes,
          }),
        ),
      );
      const durationMs = Math.max(0, (yield* Clock.currentTimeMillis) - shardStartMs);

      if (execOutcome._tag === "Failure") {
        return {
          shardIndex: idx,
          shardNumber: idx + 1,
          vmName: shard.vmName,
          host: shard.host,
          ...(shard.agentId ? { agentId: shard.agentId } : {}),
          ...(shard.runId ? { runId: shard.runId } : {}),
          ...(shard.requestId ? { requestId: shard.requestId } : {}),
          sshUser: shard.sshUser,
          exitCode: -1,
          stdout: "",
          stderr: execOutcome.failure.message,
          errorCode: execOutcome.failure.code,
          durationMs,
          ...(stdinBytes !== undefined ? { stdinBytes: stdinBytes.byteLength } : {}),
          woken: shard.woken,
          ...(!shard.woken ? { tokensBurned: 0 } : {}),
        };
      }

      return {
        shardIndex: idx,
        shardNumber: idx + 1,
        vmName: shard.vmName,
        host: shard.host,
        ...(shard.agentId ? { agentId: shard.agentId } : {}),
        ...(shard.runId ? { runId: shard.runId } : {}),
        ...(shard.requestId ? { requestId: shard.requestId } : {}),
        sshUser: shard.sshUser,
        exitCode: execOutcome.success.exitCode,
        stdout: execOutcome.success.stdout,
        stderr: execOutcome.success.stderr,
        durationMs,
        ...(stdinBytes !== undefined ? { stdinBytes: stdinBytes.byteLength } : {}),
        woken: shard.woken,
        ...(!shard.woken ? { tokensBurned: 0 } : {}),
      };
    }), { concurrency });

    const wallDurationMs = Math.max(0, (yield* Clock.currentTimeMillis) - startMs);
    const succeededCount = items.filter((i) => i.exitCode === 0).length;
    const failedCount = items.length - succeededCount;
    const summary = {
      ...(validPrefix ? { prefix: validPrefix } : {}),
      shardCount,
      concurrency,
      succeededCount,
      failedCount,
      wallDurationMs,
      ...(stdinBytes !== undefined ? { stdinBytes: stdinBytes.byteLength } : {}),
      peers: readyShards.map((s, idx) => ({
        shardIndex: idx,
        shardNumber: idx + 1,
        vmName: s.vmName,
        host: s.host,
        ...(s.agentId ? { agentId: s.agentId } : {}),
      })),
      items,
    };

    if (failedCount > 0 && !options.allowNonZero) {
      return yield* Effect.fail(new Fault({
        code: "CLUSTER_COMMAND_FAILED",
        message: `Cluster command failed on ${failedCount}/${shardCount} shard(s).`,
        details: summary,
      }));
    }

    return summary;
});

export type VmClusterDownOptions = {
  readonly prefix?: string | undefined;
  readonly labels?: ReadonlyArray<string> | undefined;
  readonly archive?: boolean | undefined;
  readonly sshUser?: string | undefined;
  readonly tailscaleTag?: string | undefined;
  readonly waitTimeoutSeconds?: number | undefined;
  readonly concurrency?: number | undefined;
  readonly allowPartial?: boolean | undefined;
  readonly excludeSelfAgentId?: string | undefined;
  readonly saveBundleDir?: string | undefined;
  readonly savePatchDir?: string | undefined;
  readonly allowDirty?: boolean | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
};

function readSelfAgentIdFile(): string | undefined {
  try {
    const p = join(homedir(), ".cursor-use", "self-agent-id");
    if (!existsSync(p)) return undefined;
    const raw = readFileSync(p, "utf8").trim();
    return /^bc-[A-Za-z0-9-]+$/.test(raw) ? raw : undefined;
  } catch {
    return undefined;
  }
}

export const vmClusterDown = Effect.fn("vmCluster.down")(function* (options: VmClusterDownOptions) {
    const config = yield* loadUserConfig();
    const concurrency = options.concurrency ?? 6;
    const requiredLabels = options.labels && options.labels.length > 0
      ? yield* parseVmLabels(options.labels)
      : undefined;

    const { validPrefix, sshUser, tailscaleTag, connectTimeoutSeconds } = yield* operations.validate(() => {
      const p = options.prefix !== undefined ? validateClusterPrefix(options.prefix) : undefined;
      assertInput(
        p !== undefined || requiredLabels !== undefined,
        "Specify at least one cluster selector (--prefix or --label) on `vm cluster down`.",
      );
      assertInput(
        Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 16,
        "--concurrency on `vm cluster down` must be an integer between 1 and 16.",
      );
      const defaults = resolveVmDefaults(config, {
        sshUser: options.sshUser,
        tailscaleTag: options.tailscaleTag,
      });
      return { validPrefix: p, ...defaults };
    });

    const startMs = yield* Clock.currentTimeMillis;
    const store = yield* ReceiptStore;
    const discovered = yield* listVms({
      all: true,
      tailscaleTag,
      ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
      connectTimeoutSeconds,
      concurrency: Math.max(8, Math.min(24, concurrency * 2)),
    });
    const activePins = yield* Effect.orElseSucceed(
      store.listPins({ activeOnly: true }),
      () => [] as ReadonlyArray<VmPin>,
    );
    const receiptsByAgent = activeReceiptsByAgent(yield* store.list());

    const targetMap = new Map<string, ResolvedVmTarget>();

    // 1. Live & offline Tailnet peers matching selector
    for (const vm of discovered.items) {
      if (!matchesClusterSelector(vm, validPrefix, requiredLabels)) continue;
      const key = vm.agentId ?? vm.vmName ?? vm.host;
      targetMap.set(key, {
        agentId: vm.agentId,
        runId: vm.runId,
        requestId: vm.requestId,
        environmentName: vm.environmentName,
        target: vm.target,
        host: vm.online ? vm.host : undefined,
        sshUser: options.sshUser ?? vm.sshUser ?? sshUser,
        sshReachable: vm.sshReachable,
        syncDriver: vm.syncDriver,
        leased: vm.leased,
        expiresAtEpoch: vm.expiresAtEpoch,
        remainingSeconds: vm.remainingSeconds,
        remoteHostname: vm.remoteHostname,
        ...(vm.vmName ? { vmName: vm.vmName } : {}),
        ...(vm.labels ? { labels: vm.labels } : {}),
        ...(vm.startedAtEpoch ? { startedAtEpoch: vm.startedAtEpoch } : {}),
        ...(vm.idleSinceEpoch ? { idleSinceEpoch: vm.idleSinceEpoch } : {}),
      });
    }

    // 2. Active pins matching selector (even if already frozen offline)
    for (const pin of activePins) {
      if (!matchesClusterSelector(pin, validPrefix, requiredLabels)) continue;
      if (targetMap.has(pin.agentId) || (pin.vmName && targetMap.has(pin.vmName))) continue;
      const cached: Receipt | undefined = receiptsByAgent.get(pin.agentId);
      targetMap.set(pin.agentId, {
        agentId: pin.agentId,
        runId: cached?.vm?.leaseRunId ?? cached?.runId,
        requestId: pin.requestId ?? cached?.requestId,
        environmentName: pin.environmentName ?? cached?.environmentName,
        target: pin.target ?? cached?.target,
        host: undefined,
        sshUser: options.sshUser ?? pin.sshUser ?? cached?.vm?.sshUser ?? sshUser,
        sshReachable: false,
        syncDriver: "artifacts",
        leased: false,
        remainingSeconds: 0,
        ...(pin.vmName ? { vmName: pin.vmName } : {}),
        ...(pin.labels ? { labels: pin.labels } : {}),
      });
    }

    // 3. Unarchived local receipts matching selector (that still have an active/idle non-archived VM record)
    for (const r of receiptsByAgent.values()) {
      if (r.archived === true) continue;
      const ident = { vmName: r.vm?.vmName, labels: r.vm?.labels };
      if (!matchesClusterSelector(ident, validPrefix, requiredLabels)) continue;
      if (targetMap.has(r.agentId) || (r.vm?.vmName && targetMap.has(r.vm.vmName))) continue;
      if (!options.archive && !r.vm?.expiresAtEpoch) continue;
      targetMap.set(r.agentId, {
        agentId: r.agentId,
        runId: r.vm?.leaseRunId ?? r.runId,
        requestId: r.requestId,
        environmentName: r.environmentName,
        target: r.target,
        host: undefined,
        sshUser: options.sshUser ?? r.vm?.sshUser ?? sshUser,
        sshReachable: false,
        syncDriver: "artifacts",
        leased: false,
        remainingSeconds: 0,
        ...(r.vm?.vmName ? { vmName: r.vm.vmName } : {}),
        ...(r.vm?.labels ? { labels: r.vm.labels } : {}),
      });
    }

    const envCfg = yield* loadCursorUseEnv;
    const effectiveExcludeSelf =
      options.excludeSelfAgentId ?? Option.getOrUndefined(envCfg.agentId) ?? readSelfAgentIdFile();
    let skippedSelfAgentId: string | undefined;

    const targets = [...targetMap.values()]
      .filter((t) => {
        if (effectiveExcludeSelf && t.agentId && t.agentId === effectiveExcludeSelf) {
          skippedSelfAgentId = t.agentId;
          return false;
        }
        return true;
      })
      .sort((a, b) =>
        (a.vmName ?? a.agentId ?? a.host ?? "").localeCompare(
          b.vmName ?? b.agentId ?? b.host ?? "",
          undefined,
          { numeric: true },
        ),
      );

    if (targets.length === 0) {
      return {
        ...(validPrefix ? { prefix: validPrefix } : {}),
        ...(skippedSelfAgentId ? { skippedSelfAgentId } : {}),
        matchedCount: 0,
        releasedCount: 0,
        archivedCount: 0,
        unpinnedCount: 0,
        failedCount: 0,
        wallDurationMs: Math.max(0, (yield* Clock.currentTimeMillis) - startMs),
        items: [],
      };
    }

    const activePinIds = new Set(
      yield* Effect.orElseSucceed(store.listActivePinnedVmIds(), () => [] as ReadonlyArray<string>),
    );
    const items = yield* Effect.forEach(targets, (target) => Effect.gen(function* () {
      const wasPinned = Boolean(target.agentId && activePinIds.has(target.agentId));
      const downOutcome = yield* Effect.result(
        vmDown({
          name: target.vmName,
          agentId: target.agentId,
          requestId: target.requestId,
          archive: options.archive,
          saveBundleDir: options.saveBundleDir,
          savePatchDir: options.savePatchDir,
          allowDirty: options.allowDirty,
          ...(options.sshUser !== undefined ? { sshUser: options.sshUser } : {}),
          tailscaleTag,
          waitTimeoutSeconds: options.waitTimeoutSeconds,
          artifactOptions: options.artifactOptions,
          preResolvedTarget: target,
        }),
      );

      if (downOutcome._tag === "Failure") {
        return {
          ...(target.vmName ? { vmName: target.vmName } : {}),
          ...(target.agentId ? { agentId: target.agentId } : {}),
          ...(target.host ? { host: target.host } : {}),
          released: false,
          archived: false,
          unpinned: false,
          errorCode: downOutcome.failure.code,
          error: downOutcome.failure.message,
        };
      }

      let unpinned = wasPinned;
      if (target.agentId) {
        const unpinnedItems = yield* Effect.orElseSucceed(
          store.unpin({ agentId: target.agentId, reason: options.archive ? "cluster-archived" : "cluster-down" }),
          () => [] as ReadonlyArray<VmPin>,
        );
        unpinned = unpinned || unpinnedItems.length > 0;
      } else if (target.vmName) {
        const unpinnedItems = yield* Effect.orElseSucceed(
          store.unpin({ vmName: target.vmName, reason: options.archive ? "cluster-archived" : "cluster-down" }),
          () => [] as ReadonlyArray<VmPin>,
        );
        unpinned = unpinned || unpinnedItems.length > 0;
      }

      return {
        ...(target.vmName ? { vmName: target.vmName } : {}),
        ...(downOutcome.success.agentId ? { agentId: downOutcome.success.agentId } : {}),
        ...(downOutcome.success.runId ? { runId: downOutcome.success.runId } : {}),
        ...(downOutcome.success.host ? { host: downOutcome.success.host } : {}),
        released: downOutcome.success.released,
        releaseMethod: downOutcome.success.releaseMethod,
        ...(downOutcome.success.terminalStatus ? { terminalStatus: downOutcome.success.terminalStatus } : {}),
        archived: downOutcome.success.archived,
        unpinned,
        ...(downOutcome.success.savedBundles ? { savedBundles: downOutcome.success.savedBundles } : {}),
      };
    }), { concurrency });

    const wallDurationMs = Math.max(0, (yield* Clock.currentTimeMillis) - startMs);
    const releasedCount = items.filter((i) => i.released).length;
    const archivedCount = items.filter((i) => i.archived).length;
    const unpinnedCount = items.filter((i) => i.unpinned).length;
    const failedCount = items.filter((i) => !i.released).length;
    const summary = {
      ...(validPrefix ? { prefix: validPrefix } : {}),
      ...(skippedSelfAgentId ? { skippedSelfAgentId } : {}),
      matchedCount: targets.length,
      releasedCount,
      archivedCount,
      unpinnedCount,
      failedCount,
      wallDurationMs,
      items,
    };

    if (failedCount > 0 && !options.allowPartial) {
      return yield* Effect.fail(new Fault({
        code: "CLUSTER_DOWN_FAILED",
        message: `Cluster teardown failed on ${failedCount}/${targets.length} shard(s).`,
        details: summary,
      }));
    }

    return summary;
});
