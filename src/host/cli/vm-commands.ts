import { Argument, Command, Flag } from "effect/cli";
import * as vmOps from "../../modules/vm/service.ts";
import * as vmClusterOps from "../../workflows/vm-cluster.ts";
import { vmDown, vmExec, vmReconcile, vmSsh, vmSync } from "../../workflows/vm-lifecycle.ts";
import { respond } from "../output.ts";
import {
  booleanFlag,
  boundedIntFlag,
  boundedJsonFileFlag,
  delegatePoolFlags,
  durationFlag,
  durationStringFlag,
  ModelParamsFileSchema,
  optional,
  optionalString,
  ReposFileSchema,
  tierFlag,
  vmLabelFlag,
  waitTimeoutFlag,
} from "./flags.ts";

export const vmSelectorFlags = {
  name: optionalString("name").pipe(
    Flag.withDescription("Persistent VM name stored in ~/.cursor-use-vm.json across thaws and IP changes."),
  ),
  agentId: optionalString("agent-id").pipe(
    Flag.withDescription("Target Cloud Agent ID (bc-...). Omit to auto-select the sole online tagged VM."),
  ),
  requestId: optionalString("request-id").pipe(
    Flag.withDescription("Resolve target VM by request receipt ID across local state or live Tailnet tags."),
  ),
  sshUser: optionalString("ssh-user").pipe(
    Flag.withDescription("SSH POSIX user override (defaults to VM identity, config vm.sshUsers/sshUser, or ubuntu/lume)."),
  ),
  tailscaleTag: optionalString("tailscale-tag").pipe(
    Flag.withDescription("Tailscale peer tag for zero-ID cross-machine discovery (e.g. tag:cursor-cloud)."),
  ),
};

export const vmDataPlaneSelectorFlags = {
  ...vmSelectorFlags,
  leaseId: optionalString("lease-id").pipe(
    Flag.withDescription("Active pool lease ID (lease_...); enforces local active-lease fencing and defaults remote cwd to lease workDir."),
  ),
};

export const vmClusterCommand = Command.make("cluster").pipe(
  Command.withDescription("Provision, fan-out execute, and tear down multi-VM named Tailscale clusters."),
  Command.withSubcommands([
    Command.make(
      "up",
      {
        prefix: Flag.String("prefix").pipe(
          Flag.withDescription("Shard VM name prefix (<prefix>-01 .. <prefix>-NN) and automatic cluster=<prefix> label."),
        ),
        count: boundedIntFlag("count", 1, 50).pipe(
          Flag.withDescription("Target number of cluster shards to launch or reuse (1-50)."),
        ),
        env: optionalString("env"),
        repo: optionalString("repo"),
        ref: optionalString("ref"),
        pr: optionalString("pr"),
        scratch: booleanFlag("scratch"),
        repos: boundedJsonFileFlag("repos-file", ReposFileSchema).pipe(Flag.optional),
        model: optionalString("model"),
        tier: tierFlag,
        modelParams: boundedJsonFileFlag("model-params-file", ModelParamsFileSchema).pipe(Flag.optional),
        label: vmLabelFlag,
        autoPr: booleanFlag("auto-pr"),
        pushToRef: booleanFlag("push-to-ref"),
        skipReviewerRequest: booleanFlag("skip-reviewer-request"),
        requestId: optionalString("request-id").pipe(
          Flag.withDescription("Optional request ID prefix (<request-id>-01 .. <request-id>-NN) for idempotent replay."),
        ),
        ttl: durationFlag("ttl", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Warm lease TTL (e.g. 1h, 3600; 60-86400s; default 3600s)."),
        ),
        timeout: waitTimeoutFlag,
        concurrency: boundedIntFlag("concurrency", 1, 16).pipe(
          Flag.optional,
          Flag.withDescription("Max concurrent VM cold-boots (1-16; default 5)."),
        ),
        allowPartial: booleanFlag("allow-partial").pipe(
          Flag.withDescription("Succeed with available ready shards when account concurrency/quota ceiling is reached."),
        ),
        pin: booleanFlag("pin").pipe(
          Flag.withDescription("Automatically pin all ready shards with staggered 23.5h rollover jitter."),
        ),
        maxHours: boundedIntFlag("max-hours", 1, 720).pipe(
          Flag.optional,
          Flag.withDescription("Maximum autonomous keep-alive window in hours when --pin is set (1-720; default 72)."),
        ),
        rolloverAfter: durationFlag("rollover-after", { minSeconds: 60, maxSeconds: 85_800 }).pipe(
          Flag.optional,
          Flag.withDescription("Base run epoch rollover threshold when --pin is set (e.g. 23h30m, 84600; 60-85800s)."),
        ),
        rolloverJitter: boundedIntFlag("rollover-jitter", 0, 7200).pipe(
          Flag.optional,
          Flag.withDescription("Max deterministic per-agent rollover jitter window in seconds when --pin is set (0-7200; default 2700)."),
        ),
        sshUser: vmSelectorFlags.sshUser,
        tailscaleTag: vmSelectorFlags.tailscaleTag,
        dryRun: booleanFlag("dry-run"),
      },
      (args) =>
        respond(
          vmClusterOps.vmClusterUp({
            prefix: args.prefix,
            count: args.count,
            env: optional(args.env),
            repo: optional(args.repo),
            ref: optional(args.ref),
            pr: optional(args.pr),
            scratch: args.scratch,
            repos: optional(args.repos),
            model: optional(args.model),
            tier: optional(args.tier),
            modelParams: optional(args.modelParams),
            labels: args.label,
            autoPr: args.autoPr,
            pushToRef: args.pushToRef,
            skipReviewerRequest: args.skipReviewerRequest,
            requestIdPrefix: optional(args.requestId),
            ttlSeconds: optional(args.ttl),
            timeoutSeconds: optional(args.timeout),
            concurrency: optional(args.concurrency),
            allowPartial: args.allowPartial,
            pin: args.pin,
            maxHours: optional(args.maxHours),
            rolloverAfterSeconds: optional(args.rolloverAfter),
            rolloverJitterSeconds: optional(args.rolloverJitter),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            dryRun: args.dryRun,
          }),
        ),
    ).pipe(
      Command.withDescription(
        "Provision a multi-VM named cluster (<prefix>-01..NN) with bounded concurrency and optional --allow-partial ceiling discovery.",
      ),
    ),
    Command.make(
      "exec",
      {
        prefix: optionalString("prefix").pipe(
          Flag.withDescription("Target cluster prefix (<prefix>-* or label cluster=<prefix>)."),
        ),
        label: vmLabelFlag,
        command: Flag.String("command").pipe(
          Flag.withAlias("cmd"),
          Flag.optional,
          Flag.withDescription("Shell command string to run via bash -lc across all matched shards (--cmd alias)."),
        ),
        cwd: optionalString("cwd").pipe(
          Flag.withDescription("Remote working directory before running the command."),
        ),
        timeout: waitTimeoutFlag,
        concurrency: boundedIntFlag("concurrency", 1, 32).pipe(
          Flag.optional,
          Flag.withDescription("Max concurrent SSH executions (1-32; default 8)."),
        ),
        allowNonZero: booleanFlag("allow-non-zero").pipe(
          Flag.withDescription("Return ok:true even when one or more shards exit non-zero."),
        ),
        stdin: booleanFlag("stdin").pipe(
          Flag.withDescription(
            "Pipe local standard input (up to 16 MiB) to every matched shard over SSH (separate positional argv with `--` when preceded by boolean flags).",
          ),
        ),
        stdinFile: Flag.File("stdin-file").pipe(
          Flag.optional,
          Flag.withDescription("Pipe a local regular file (up to 16 MiB) to every matched shard over SSH."),
        ),
        sshUser: vmSelectorFlags.sshUser,
        tailscaleTag: vmSelectorFlags.tailscaleTag,
        argv: Argument.String("argv").pipe(Argument.variadic()),
      },
      (args) =>
        respond(
          vmClusterOps.vmClusterExec({
            prefix: optional(args.prefix),
            labels: args.label,
            command: optional(args.command),
            argv: args.argv,
            cwd: optional(args.cwd),
            timeoutSeconds: optional(args.timeout),
            concurrency: optional(args.concurrency),
            allowNonZero: args.allowNonZero,
            stdin: args.stdin,
            stdinFile: optional(args.stdinFile),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
          }),
        ),
    ).pipe(
      Command.withDescription(
        "Fan-out execute a command across all cluster shards at 0 LLM tokens with CURSOR_VM_SHARD_* and CURSOR_VM_PEERS injected.",
      ),
    ),
    Command.make(
      "down",
      {
        prefix: optionalString("prefix").pipe(
          Flag.withDescription("Target cluster prefix (<prefix>-* or label cluster=<prefix>)."),
        ),
        label: vmLabelFlag,
        archive: booleanFlag("archive").pipe(
          Flag.withDescription("Soft-archive all matched Cloud Agents and unpin them after releasing leases."),
        ),
        saveBundle: Flag.Directory("save-bundle").pipe(
          Flag.optional,
          Flag.withDescription("Save git bundles + uncommitted tarballs of dirty/unpushed repos locally before teardown."),
        ),
        savePatch: Flag.Directory("save-patch").pipe(
          Flag.optional,
          Flag.withDescription("Save git diff patches + uncommitted tarballs of dirty repos locally before teardown."),
        ),
        allowDirty: booleanFlag("allow-dirty").pipe(
          Flag.withDescription("Proceed with cluster teardown even if dirty/unpushed git worktrees are detected."),
        ),
        concurrency: boundedIntFlag("concurrency", 1, 16).pipe(
          Flag.optional,
          Flag.withDescription("Max concurrent VM teardowns (1-16; default 6)."),
        ),
        waitTimeout: durationFlag("wait-timeout", { minSeconds: 1, maxSeconds: 3600 }).pipe(
          Flag.optional,
          Flag.withDescription("Duration to wait per shard for terminal run status (e.g. 35s, 2m; default 35s)."),
        ),
        allowPartial: booleanFlag("allow-partial").pipe(
          Flag.withDescription("Return ok:true even if individual shards fail to release."),
        ),
        sshUser: vmSelectorFlags.sshUser,
        tailscaleTag: vmSelectorFlags.tailscaleTag,
      },
      (args) =>
        respond(
          vmClusterOps.vmClusterDown({
            prefix: optional(args.prefix),
            labels: args.label,
            archive: args.archive,
            saveBundleDir: optional(args.saveBundle),
            savePatchDir: optional(args.savePatch),
            allowDirty: args.allowDirty,
            concurrency: optional(args.concurrency),
            waitTimeoutSeconds: optional(args.waitTimeout),
            allowPartial: args.allowPartial,
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
          }),
        ),
    ).pipe(
      Command.withDescription("Release leases, unpin, and optionally soft-archive all shards of a multi-VM cluster in parallel."),
    ),
  ]),
);

export const vmCommand = Command.make("vm").pipe(
  Command.withDescription("Manage lease-locked warm Cloud VMs and zero-token Tailscale SSH execution/sync."),
  Command.withSubcommands([
    vmClusterCommand,
    Command.make(
      "up",
      {
        env: optionalString("env"),
        repo: optionalString("repo"),
        ref: optionalString("ref"),
        pr: optionalString("pr"),
        scratch: booleanFlag("scratch"),
        repos: boundedJsonFileFlag("repos-file", ReposFileSchema).pipe(Flag.optional),
        model: optionalString("model"),
        tier: tierFlag,
        modelParams: boundedJsonFileFlag("model-params-file", ModelParamsFileSchema).pipe(Flag.optional),
        label: vmLabelFlag,
        autoPr: booleanFlag("auto-pr"),
        pushToRef: booleanFlag("push-to-ref"),
        skipReviewerRequest: booleanFlag("skip-reviewer-request"),
        ...vmSelectorFlags,
        ttl: durationFlag("ttl", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Warm lease TTL (e.g. 30m, 1800; 60-86400s; default 1800s)."),
        ),
        timeout: waitTimeoutFlag,
        verifyAgent: booleanFlag("verify-agent").pipe(
          Flag.withDescription("Verify authoritative Cloud Agent run liveness via API before SSH hot-extension."),
        ),
        dryRun: booleanFlag("dry-run"),
        ...delegatePoolFlags,
        noAutoPin: booleanFlag("no-auto-pin").pipe(
          Flag.withDescription("Do not automatically pin the master VM when --delegate-pool is set."),
        ),
        maxHours: boundedIntFlag("max-hours", 1, 720).pipe(
          Flag.optional,
          Flag.withDescription("Auto-pin keep-alive window in hours when --delegate-pool is set (1-720; default 48)."),
        ),
        rolloverAfter: durationFlag("rollover-after", { minSeconds: 60, maxSeconds: 85_800 }).pipe(
          Flag.optional,
          Flag.withDescription("Auto-pin rollover threshold (e.g. 23h30m or 60s; 60-85800s)."),
        ),
        delegateHardTtl: durationFlag("delegate-hard-ttl", { minSeconds: 60, maxSeconds: 86_400 * 30 }).pipe(
          Flag.optional,
          Flag.withDescription("Delegated pool hard cap (minimum 60s; default 24h). Rollover extends by this same duration."),
        ),
        callerKeyLabel: optionalString("caller-key-label").pipe(
          Flag.withDescription("Stable label for ephemeral caller-key rotation on the delegated master."),
        ),
        callerKeyTtl: durationFlag("caller-key-ttl", { minSeconds: 60, maxSeconds: 86_400 * 30 }).pipe(
          Flag.optional,
          Flag.withDescription("Ephemeral caller-key lifetime (minimum 60s)."),
        ),
        callerKeyHelper: Flag.File("caller-key-helper").pipe(
          Flag.optional,
          Flag.withDescription("Executable that implements mint and revoke for ephemeral caller keys."),
        ),
      },
      (args) =>
        respond(
          vmOps.vmUp({
            env: optional(args.env),
            repo: optional(args.repo),
            ref: optional(args.ref),
            pr: optional(args.pr),
            scratch: args.scratch,
            repos: optional(args.repos),
            model: optional(args.model),
            tier: optional(args.tier),
            modelParams: optional(args.modelParams),
            name: optional(args.name),
            labels: args.label,
            autoPr: args.autoPr,
            pushToRef: args.pushToRef,
            skipReviewerRequest: args.skipReviewerRequest,
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            ttlSeconds: optional(args.ttl),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            timeoutSeconds: optional(args.timeout),
            verifyAgent: args.verifyAgent,
            dryRun: args.dryRun,
            delegatePool: optional(args.delegatePool),
            delegateEnvs: optional(args.delegateEnvs),
            delegateEndpoint: optional(args.delegateEndpoint),
            noAutoPin: args.noAutoPin,
            maxHours: optional(args.maxHours),
            rolloverAfterSeconds: optional(args.rolloverAfter),
            delegateHardTtlSeconds: optional(args.delegateHardTtl),
            callerKeyLabel: optional(args.callerKeyLabel),
            callerKeyTtlSeconds: optional(args.callerKeyTtl),
            callerKeyHelper: optional(args.callerKeyHelper),
          }),
        ),
    ).pipe(Command.withDescription("Launch, wake, or 0-token hot-extend a lease-locked Cloud VM against the 15m Firecracker freeze.")),
    Command.make(
      "list",
      {
        tailscaleTag: vmSelectorFlags.tailscaleTag,
        sshUser: vmSelectorFlags.sshUser,
        all: booleanFlag("all").pipe(Flag.withDescription("Include offline tagged peers as well as online VMs.")),
        name: vmSelectorFlags.name,
        label: vmLabelFlag,
        concurrency: boundedIntFlag("concurrency", 1, 32).pipe(
          Flag.optional,
          Flag.withDescription("Max concurrent SSH discovery probes (1-32; default 12)."),
        ),
      },
      (args) =>
        respond(
          vmOps.listVms({
            name: optional(args.name),
            labels: args.label,
            tailscaleTag: optional(args.tailscaleTag),
            sshUser: optional(args.sshUser),
            all: args.all,
            concurrency: optional(args.concurrency),
          }),
        ),
    ).pipe(
      Command.withDescription("Discover online Cloud VMs across machines via Tailscale tags and inspect live remaining lease TTLs."),
    ),
    Command.make(
      "exec",
      {
        ...vmDataPlaneSelectorFlags,
        command: Flag.String("command").pipe(
          Flag.withAlias("cmd"),
          Flag.optional,
          Flag.withDescription("Shell command string to run via bash -lc on the VM (--cmd alias)."),
        ),
        cwd: optionalString("cwd").pipe(Flag.withDescription("Remote working directory before running the command.")),
        timeout: waitTimeoutFlag,
        raw: booleanFlag("raw").pipe(Flag.withDescription("Mirror remote stdout/stderr live while executing.")),
        allowNonZero: booleanFlag("allow-non-zero").pipe(
          Flag.withDescription("Return ok:true even when remote exitCode is non-zero."),
        ),
        release: booleanFlag("release").pipe(
          Flag.withDescription("Release the VM lease immediately after this command exits."),
        ),
        stdin: booleanFlag("stdin").pipe(
          Flag.withDescription(
            "Pipe local standard input (up to 16 MiB) into the remote SSH command (separate positional argv with `--` when preceded by boolean flags).",
          ),
        ),
        stdinFile: Flag.File("stdin-file").pipe(
          Flag.optional,
          Flag.withDescription("Pipe a local regular file (up to 16 MiB) into the remote SSH command."),
        ),
        detach: booleanFlag("detach").pipe(
          Flag.withDescription(
            "Launch the remote command in a detached background session (closes SSH FDs and returns remotePid immediately).",
          ),
        ),
        logFile: optionalString("log-file").pipe(
          Flag.withDescription("Remote file path to append stdout/stderr when --detach is passed (defaults to /dev/null)."),
        ),
        argv: Argument.String("argv").pipe(Argument.variadic()),
      },
      (args) =>
        respond(
          vmExec({
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            leaseId: optional(args.leaseId),
            command: optional(args.command),
            argv: args.argv,
            cwd: optional(args.cwd),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            timeoutSeconds: optional(args.timeout),
            raw: args.raw,
            allowNonZero: args.allowNonZero,
            release: args.release,
            stdin: args.stdin,
            stdinFile: optional(args.stdinFile),
            detach: args.detach,
            logFile: optional(args.logFile),
          }),
        ),
    ).pipe(
      Command.withDescription("Run a command over Tailscale SSH at 0 LLM tokens with automatic sliding-lease renewal."),
    ),
    Command.make(
      "push",
      {
        ...vmDataPlaneSelectorFlags,
        delete: booleanFlag("delete").pipe(Flag.withDescription("Delete extraneous files on destination when using rsync.")),
        retries: boundedIntFlag("retries", 0, 5).pipe(
          Flag.optional,
          Flag.withDescription("Max transient transfer retries on rsync/scp disconnect (0-5; default 2)."),
        ),
        source: Argument.Path("local"),
        destination: Argument.String("remote"),
      },
      (args) =>
        respond(
          vmSync({
            direction: "push",
            source: args.source,
            destination: args.destination,
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            leaseId: optional(args.leaseId),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            deleteExtraneous: args.delete,
            maxRetries: optional(args.retries),
          }),
        ),
    ).pipe(Command.withDescription("Sync local file or directory to Cloud VM (rsync with automatic scp fallback).")),
    Command.make(
      "pull",
      {
        ...vmDataPlaneSelectorFlags,
        delete: booleanFlag("delete").pipe(Flag.withDescription("Delete extraneous files on destination when using rsync.")),
        retries: boundedIntFlag("retries", 0, 5).pipe(
          Flag.optional,
          Flag.withDescription("Max transient transfer retries on rsync/scp disconnect (0-5; default 2)."),
        ),
        source: Argument.String("remote"),
        destination: Argument.Path("local"),
      },
      (args) =>
        respond(
          vmSync({
            direction: "pull",
            source: args.source,
            destination: args.destination,
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            leaseId: optional(args.leaseId),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            deleteExtraneous: args.delete,
            maxRetries: optional(args.retries),
          }),
        ),
    ).pipe(Command.withDescription("Sync remote file or directory from Cloud VM (rsync -> scp -> S3 artifacts fallback).")),
    Command.make(
      "ssh",
      {
        ...vmDataPlaneSelectorFlags,
        print: booleanFlag("print").pipe(
          Flag.withDescription("Return SSH connection metadata JSON without opening an interactive PTY."),
        ),
      },
      (args) =>
        respond(
          vmSsh({
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            leaseId: optional(args.leaseId),
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            printOnly: args.print,
          }),
        ),
    ).pipe(
      Command.withDescription("Attach an interactive Tailscale SSH shell (with sliding-lease renewal) or print connection metadata."),
    ),
    Command.make(
      "down",
      {
        ...vmDataPlaneSelectorFlags,
        keepWarm: durationStringFlag("keep-warm", { minSeconds: 0, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Hand off a clean RUNNING VM into IDLE_WARM for cross-project reuse (e.g. 15m; 0 closes the hold)."),
        ),
        pullArtifacts: Flag.Directory("pull-artifacts").pipe(
          Flag.withAlias("out"),
          Flag.optional,
          Flag.withDescription("Download /opt/cursor/artifacts/* via v1 S3 API before closing (--out alias)."),
        ),
        archive: booleanFlag("archive").pipe(
          Flag.withDescription("Soft-archive the Cloud Agent after the lease run finishes."),
        ),
        saveBundle: Flag.Directory("save-bundle").pipe(
          Flag.optional,
          Flag.withDescription("Save git bundles + uncommitted tarballs of dirty/unpushed repos locally before teardown."),
        ),
        savePatch: Flag.Directory("save-patch").pipe(
          Flag.optional,
          Flag.withDescription("Save git diff patches + uncommitted tarballs of dirty repos locally before teardown."),
        ),
        allowDirty: booleanFlag("allow-dirty").pipe(
          Flag.withDescription("Proceed with VM teardown even if dirty/unpushed git worktrees are detected."),
        ),
        waitTimeout: durationFlag("wait-timeout", { minSeconds: 5, maxSeconds: 1800 }).pipe(
          Flag.optional,
          Flag.withDescription("Duration to wait for terminal run status (e.g. 35s, 30m; 5-1800s, default 35s)."),
        ),
        requireFinishedArtifacts: Flag.String("require-finished-artifacts").pipe(
          Flag.atLeast(0),
          Flag.withDescription(
            "Require finalized non-zero `/opt/cursor/artifacts/<path>` S3 upload(s) before archiving (repeatable or comma-separated).",
          ),
        ),
      },
      (args) =>
        respond(
          vmDown({
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            leaseId: optional(args.leaseId),
            keepWarm: optional(args.keepWarm),
            pullArtifactsDir: optional(args.pullArtifacts),
            archive: args.archive,
            saveBundleDir: optional(args.saveBundle),
            savePatchDir: optional(args.savePatch),
            allowDirty: args.allowDirty,
            sshUser: optional(args.sshUser),
            tailscaleTag: optional(args.tailscaleTag),
            waitTimeoutSeconds: optional(args.waitTimeout),
            ...(args.requireFinishedArtifacts.length > 0
              ? {
                  requireFinishedArtifacts: args.requireFinishedArtifacts
                    .flatMap((entry) => entry.split(","))
                    .map((s) => s.trim())
                    .filter(Boolean),
                }
              : {}),
          }),
        ),
    ).pipe(
      Command.withDescription("Release the VM lease cleanly, record run usage telemetry, optionally pull S3 artifacts, and archive."),
    ),
    Command.make(
      "pin",
      {
        ...vmSelectorFlags,
        host: optionalString("host").pipe(
          Flag.withDescription("Target Tailscale IP, MagicDNS name, or peer hostname."),
        ),
        ttl: durationFlag("ttl", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Pinned lease TTL (e.g. 1h, 3600; 60-86400s; default 3600s)."),
        ),
        maxHours: boundedIntFlag("max-hours", 1, 720).pipe(
          Flag.optional,
          Flag.withDescription("Maximum autonomous keep-alive window in hours (1-720; default 72)."),
        ),
        rolloverAfter: durationFlag("rollover-after", { minSeconds: 60, maxSeconds: 85_800 }).pipe(
          Flag.optional,
          Flag.withDescription("Seamless run epoch rollover threshold (e.g. 23h30m, 84600; 60-85800s)."),
        ),
        rolloverJitter: boundedIntFlag("rollover-jitter", 0, 7200).pipe(
          Flag.optional,
          Flag.withDescription("Max deterministic rollover jitter window in seconds to prevent 23.5h fleet thundering herds (0-7200; default 2700)."),
        ),
        connectTimeout: boundedIntFlag("connect-timeout", 1, 30).pipe(
          Flag.optional,
          Flag.withDescription("SSH connect timeout in seconds (1-30; default 8)."),
        ),
      },
      (args) =>
        respond(
          vmOps.vmPin({
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            host: optional(args.host),
            ttlSeconds: optional(args.ttl),
            maxHours: optional(args.maxHours),
            rolloverAfterSeconds: optional(args.rolloverAfter),
            rolloverJitterSeconds: optional(args.rolloverJitter),
            tailscaleTag: optional(args.tailscaleTag),
            sshUser: optional(args.sshUser),
            connectTimeoutSeconds: optional(args.connectTimeout),
          }),
        ),
    ).pipe(
      Command.withDescription("Pin a Cloud VM for autonomous multi-day keep-alive, hot-extension, and 23.5h epoch rollover."),
    ),
    Command.make(
      "unpin",
      {
        name: vmSelectorFlags.name,
        agentId: vmSelectorFlags.agentId,
        requestId: vmSelectorFlags.requestId,
        all: booleanFlag("all").pipe(Flag.withDescription("Unpin all currently active pinned Cloud VMs.")),
      },
      (args) =>
        respond(
          vmOps.vmUnpin({
            name: optional(args.name),
            agentId: optional(args.agentId),
            requestId: optional(args.requestId),
            all: args.all,
          }),
        ),
    ).pipe(Command.withDescription("Remove autonomous keeper pin(s) locally without requiring Tailscale or API access.")),
    Command.make(
      "reconcile",
      {
        name: vmSelectorFlags.name,
        agentId: vmSelectorFlags.agentId,
        rolloverAfter: durationFlag("rollover-after", { minSeconds: 60, maxSeconds: 85_800 }).pipe(
          Flag.optional,
          Flag.withDescription("Override run age threshold for seamless 23.5h epoch rollover (e.g. 23h30m, 84600; 60-85800s)."),
        ),
        extendBelow: durationFlag("extend-below", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Override remaining TTL threshold for 0-token SSH hot-extension (e.g. 15m, 900; 60-86400s)."),
        ),
        concurrency: boundedIntFlag("concurrency", 1, 20).pipe(
          Flag.optional,
          Flag.withDescription("Max concurrent pinned-VM reconciliations per tick (1-20; default 5)."),
        ),
        verifyAgent: booleanFlag("verify-agent").pipe(
          Flag.withDescription("Always verify Cloud Agent run liveness via GET /v1/agents/:id beyond the initial 30m phantom-lease guard window."),
        ),
        tailscaleTag: vmSelectorFlags.tailscaleTag,
        sshUser: vmSelectorFlags.sshUser,
        connectTimeout: boundedIntFlag("connect-timeout", 1, 30).pipe(
          Flag.optional,
          Flag.withDescription("SSH connect timeout in seconds (1-30; default 8)."),
        ),
        dryRun: booleanFlag("dry-run").pipe(
          Flag.withDescription("Inspect and classify pinned VMs without modifying leases or sending cloud requests."),
        ),
      },
      (args) =>
        respond(
          vmReconcile({
            name: optional(args.name),
            agentId: optional(args.agentId),
            rolloverAfterSeconds: optional(args.rolloverAfter),
            extendBelowSeconds: optional(args.extendBelow),
            concurrency: optional(args.concurrency),
            verifyAgent: args.verifyAgent,
            tailscaleTag: optional(args.tailscaleTag),
            sshUser: optional(args.sshUser),
            connectTimeoutSeconds: optional(args.connectTimeout),
            dryRun: args.dryRun,
          }),
        ),
    ).pipe(
      Command.withDescription("Idempotent keeper tick: 0-pin short-circuit, 0-token SSH hot-extend, 23.5h epoch rollover, and thaw recovery."),
    ),
  ]),
);
