import { Effect, Option } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { Fault } from "../../kernel/errors.ts";
import {
  DEFAULT_ARTIFACTS_DIR,
  DEFAULT_BUNDLE_CHUNK_MB,
  DEFAULT_BUNDLE_PULL_CONCURRENCY,
  DEFAULT_BUNDLE_PULL_MAX_BYTES,
  DEFAULT_BUNDLE_PULL_RETRIES,
  DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
} from "../../modules/artifacts/bundle.ts";
import {
  DEFAULT_ROTATE_AFTER_SECONDS,
  MAX_POOL_ACTIVE_VMS,
  POOL_PRIORITIES,
  POOL_QUOTA_LANES,
  POOL_SLOT_STATES,
} from "../../modules/pool/ports.ts";
import * as poolOps from "../../modules/pool/service.ts";
import { MAX_ARTIFACT_DOWNLOAD_BYTES } from "../../platform/artifact-downloader.ts";
import { inferCallerPoolContext } from "../../platform/caller-context.ts";
import * as jobOps from "../../workflows/job.ts";
import * as rotationOps from "../../workflows/rotation.ts";
import { respond, writeJson } from "../output.ts";
import {
  booleanFlag,
  boundedIntFlag,
  boundedJsonFileFlag,
  delegatePoolFlags,
  durationFlag,
  durationStringFlag,
  optional,
  optionalString,
  ReposFileSchema,
  tierFlag,
  waitIntervalFlag,
  waitTimeoutFlag,
} from "./flags.ts";

export const POOL_FORMATS = ["json", "ndjson"] as const;
const jobIdArg = Argument.String("job-id").pipe(Argument.optional);

const jobListCommand = Command.make(
  "list",
  {
    state: Flag.Literals("state", jobOps.JOB_STATES).pipe(
      Flag.optional,
      Flag.withDescription(
        "Filter by job state (submitted | running | paused_epoch | succeeded | failed | pulled | cancelled | archived).",
      ),
    ),
    limit: boundedIntFlag("limit", 1, 500).pipe(Flag.withDefault(20)),
  },
  (args) =>
    respond(
      jobOps.jobList({
        state: optional(args.state),
        limit: args.limit,
      }),
    ),
).pipe(
  Command.withAlias("ls"),
  Command.withDescription("List detached single-turn cloud batch jobs recorded in local SQLite state."),
);

export const jobCommand = Command.make("job").pipe(
  Command.withDescription("Detached single-turn Exit-0 cloud batch runner with bounded epoch checkpointing and verified bundle pull."),
  Command.withSubcommands([
    Command.make(
      "submit",
      {
        cmd: Flag.String("cmd").pipe(
          Flag.withAlias("command"),
          Flag.withDescription("Deterministic POSIX/Bash command to execute inside the single-turn Exit-0 wrapper (--command alias)."),
        ),
        env: optionalString("env"),
        repo: optionalString("repo"),
        ref: optionalString("ref"),
        pr: optionalString("pr"),
        repos: boundedJsonFileFlag("repos-file", ReposFileSchema).pipe(Flag.optional),
        scratch: booleanFlag("scratch"),
        tier: tierFlag,
        model: optionalString("model"),
        push: Flag.Directory("push").pipe(
          Flag.optional,
          Flag.withDescription("Local directory to stage into job workspace before executing --cmd."),
        ),
        artifacts: optionalString("artifacts").pipe(
          Flag.withDescription(`Remote artifacts directory (default: ${DEFAULT_ARTIFACTS_DIR}).`),
        ),
        bundleName: optionalString("bundle-name").pipe(
          Flag.withDescription("Logical bundle name when outputs are sharded into .tar.partNN."),
        ),
        chunkMb: boundedIntFlag("chunk-mb", 1, 512).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_CHUNK_MB),
          Flag.withDescription("Uncompressed shard ceiling in MiB (1-512; default: 90)."),
        ),
        drainAfter: durationStringFlag("drain-after", { minSeconds: 1, maxSeconds: 84_600 }).pipe(
          Flag.optional,
          Flag.withDescription("Bounded compute window before graceful checkpoint drain (e.g. 40m, 120s; default: 40m)."),
        ),
        maxEpochs: boundedIntFlag("max-epochs", 1, 64).pipe(
          Flag.withDefault(1),
          Flag.withDescription("Maximum supervisor-resumable epochs (1-64; default: 1)."),
        ),
        requestId: optionalString("request-id"),
        wait: booleanFlag("wait").pipe(Flag.withDescription("Wait synchronously for the single-turn run to finish.")),
        timeout: waitTimeoutFlag,
        interval: waitIntervalFlag,
        dryRun: booleanFlag("dry-run"),
        ...delegatePoolFlags,
      },
      (args) =>
        respond(
          jobOps.jobSubmit({
            command: args.cmd,
            env: optional(args.env),
            repo: optional(args.repo),
            ref: optional(args.ref),
            pr: optional(args.pr),
            repos: optional(args.repos),
            scratch: args.scratch,
            tier: optional(args.tier),
            model: optional(args.model),
            pushDir: optional(args.push),
            artifactsDir: optional(args.artifacts),
            bundleName: optional(args.bundleName),
            chunkMb: args.chunkMb,
            drainAfter: optional(args.drainAfter),
            maxEpochs: args.maxEpochs,
            requestId: optional(args.requestId),
            wait: args.wait,
            timeoutSeconds: optional(args.timeout),
            intervalSeconds: optional(args.interval),
            dryRun: args.dryRun,
            delegatePool: optional(args.delegatePool),
            delegateEnvs: optional(args.delegateEnvs),
            delegateEndpoint: optional(args.delegateEndpoint),
          }),
        ),
    ).pipe(Command.withDescription("Submit a detached single-turn Exit-0 cloud batch job without autonomous self-chaining.")),
    Command.make(
      "status",
      {
        positionalJobId: jobIdArg,
        jobId: optionalString("job-id"),
        requestId: optionalString("request-id"),
        noRefresh: booleanFlag("no-refresh").pipe(
          Flag.withDescription("Read cached local job state without polling remote API."),
        ),
      },
      (args) =>
        respond(
          jobOps.jobStatus({
            jobId: optional(args.jobId) ?? optional(args.positionalJobId),
            requestId: optional(args.requestId),
            refresh: !args.noRefresh,
          }),
        ),
    ).pipe(Command.withDescription("Inspect job state and restore true deterministic exitCode from job_result.json.")),
    Command.validate(
      Command.make(
        "resume",
        {
          positionalJobId: jobIdArg,
          jobId: optionalString("job-id"),
          requestId: optionalString("request-id"),
          maxEpochs: boundedIntFlag("max-epochs", 1, 64).pipe(
            Flag.optional,
            Flag.withDescription("Authorize additional epoch ceiling (1-64)."),
          ),
          drainAfter: durationStringFlag("drain-after", { minSeconds: 1, maxSeconds: 84_600 }).pipe(Flag.optional),
          wait: booleanFlag("wait"),
          timeout: waitTimeoutFlag,
          interval: waitIntervalFlag,
          dryRun: booleanFlag("dry-run"),
        },
        (args) =>
          respond(
            jobOps.jobResume({
              jobId: (optional(args.jobId) ?? optional(args.positionalJobId))!,
              requestId: optional(args.requestId),
              maxEpochs: optional(args.maxEpochs),
              drainAfter: optional(args.drainAfter),
              wait: args.wait,
              timeoutSeconds: optional(args.timeout),
              intervalSeconds: optional(args.interval),
              dryRun: args.dryRun,
            }),
          ),
      ),
      (args) =>
        Option.isNone(args.jobId) && Option.isNone(args.positionalJobId)
          ? Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide <jobId> or --job-id for `job resume`." }))
          : Effect.void,
    ).pipe(
      Command.withDescription("Supervisor-driven epoch continuation on the same agentId (with macOS tmpfs re-hydration)."),
    ),
    Command.make(
      "pull",
      {
        positionalJobId: jobIdArg,
        jobId: optionalString("job-id"),
        out: Flag.Directory("out").pipe(
          Flag.withAlias("dest"),
          Flag.withDescription("Local destination directory for job outputs and logs (--dest alias)."),
        ),
        concurrency: boundedIntFlag("concurrency", 1, 8).pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_CONCURRENCY)),
        maxBytes: boundedIntFlag("max-bytes", 1024, MAX_ARTIFACT_DOWNLOAD_BYTES).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_PULL_MAX_BYTES),
        ),
        timeout: durationFlag("timeout", { minSeconds: 1, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription(`Per-part download timeout (e.g. 15m, 900; default ${DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS}s).`),
        ),
        retries: boundedIntFlag("retries", 0, 5).pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_RETRIES)),
        archive: booleanFlag("archive").pipe(
          Flag.withDescription("Archive the Cloud Agent only after verified SHA-256 artifact pull."),
        ),
      },
      (args) =>
        respond(
          jobOps.jobPull({
            jobId: optional(args.jobId) ?? optional(args.positionalJobId),
            outDir: args.out,
            concurrency: args.concurrency,
            maxBytes: args.maxBytes,
            timeoutSeconds: optional(args.timeout) ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
            retries: args.retries,
            archive: args.archive,
          }),
        ),
    ).pipe(
      Command.withDescription("Pull job_result.json, run.log, and verified .tar.partNN bundles into a local directory."),
    ),
    jobListCommand,
    Command.make(
      "cancel",
      {
        positionalJobId: jobIdArg,
        jobId: optionalString("job-id"),
        archive: booleanFlag("archive"),
      },
      (args) =>
        respond(
          jobOps.jobCancel({
            jobId: optional(args.jobId) ?? optional(args.positionalJobId),
            archive: args.archive,
          }),
        ),
    ).pipe(Command.withDescription("Cancel an active detached job run and optionally archive the agent.")),
  ]),
);

const poolStatusCommand = Command.make(
  "status",
  {
    env: optionalString("env"),
    state: Flag.Literals("state", POOL_SLOT_STATES).pipe(
      Flag.optional,
      Flag.withDescription(
        "Filter by slot state (HOT_IDLE | IDLE_WARM | LEASED | FROZEN | ARCHIVING | ARCHIVE_PENDING | EVICTING | ARCHIVED | DEAD).",
      ),
    ),
    ownerId: optionalString("owner-id"),
    noSync: booleanFlag("no-sync").pipe(
      Flag.withDescription("Inspect local SQLite pool ledger without probing live Tailscale peers."),
    ),
  },
  (args) =>
    respond(
      poolOps.poolStatus({
        env: optional(args.env),
        state: optional(args.state),
        ownerId: optional(args.ownerId),
        syncLive: !args.noSync,
      }),
    ),
).pipe(
  Command.withAlias("ls"),
  Command.withDescription("Inspect warm-pool slot states, active leases, and cooperative preemption flags."),
);

export const poolCommand = Command.make("pool").pipe(
  Command.withDescription("Manage multi-platform warm Cloud VM pools, Slot-0 self-compute guards, and keyless data-plane descriptors."),
  Command.withSubcommands([
    Command.make(
      "acquire",
      {
        env: Flag.String("env").pipe(
          Flag.withDescription("Target saved Cloud Agent environment name (e.g. my-linux-env, my-macos-env, my-windows-env)."),
        ),
        quotaLane: Flag.Literals("quota-lane", POOL_QUOTA_LANES).pipe(
          Flag.optional,
          Flag.withDescription("Dual-lane host quota accounting bucket: standard | storage (default: standard)."),
        ),
        min: boundedIntFlag("min", 1, MAX_POOL_ACTIVE_VMS).pipe(
          Flag.withDefault(1),
          Flag.withDescription(`Minimum required compute slots (1-${MAX_POOL_ACTIVE_VMS}; default 1).`),
        ),
        max: boundedIntFlag("max", 1, MAX_POOL_ACTIVE_VMS).pipe(
          Flag.optional,
          Flag.withDescription(`Maximum elastic compute slots (1-${MAX_POOL_ACTIVE_VMS}; defaults to --min).`),
        ),
        keepWarm: durationStringFlag("keep-warm", { minSeconds: 0, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Warm retention window after release (e.g. 15m, 900s; default 15m)."),
        ),
        ttl: durationFlag("ttl", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Pool lease TTL (e.g. 30m, 1800; default 1800s)."),
        ),
        tier: tierFlag,
        includeSelf: booleanFlag("include-self").pipe(
          Flag.withDescription("Inside a Cloud VM, register current sandbox as Slot 0 (exempt from self-lock and --archive)."),
        ),
        allowHostSlot0: booleanFlag("allow-host-slot-0").pipe(
          Flag.withDescription("Allow Slot-0 registration even on a non-cloud host."),
        ),
        ownerId: optionalString("owner-id").pipe(Flag.withDescription("Caller lease owner identifier.")),
        affinity: optionalString("affinity").pipe(
          Flag.withDescription("Optional soft slot-affinity key (e.g. repo slug) to prefer warm disks from prior runs."),
        ),
        purpose: optionalString("purpose").pipe(
          Flag.withDescription("Optional short workload attribution shown in pool status (auto-inferred from Git repo@branch when omitted)."),
        ),
        priority: Flag.Literals("priority", POOL_PRIORITIES).pipe(
          Flag.optional,
          Flag.withDescription("Lease priority: high | normal | eco (default: normal)."),
        ),
        maxActiveVms: boundedIntFlag("max-active-vms", 1, MAX_POOL_ACTIVE_VMS).pipe(
          Flag.optional,
          Flag.withDescription(
            `Active standard-lane pool VM ceiling (1-${MAX_POOL_ACTIVE_VMS}; defaults to 18 under host-quota mode, 24 standalone).`,
          ),
        ),
        warmOnly: booleanFlag("warm-only").pipe(
          Flag.withDescription("Claim only already-warm pool slots without waking FROZEN slots or cold-launching new VMs."),
        ),
        freshCold: booleanFlag("fresh-cold").pipe(
          Flag.withDescription("Bypass warm/frozen slot reuse and cold-launch fresh generation VM(s) directly."),
        ),
        keepSimulator: booleanFlag("keep-simulator").pipe(
          Flag.withDescription("Pass MACOS_KEEP_SIMULATOR=1 during macOS wake self-healing."),
        ),
        requestId: optionalString("request-id"),
        exportDescriptor: booleanFlag("export-descriptor").pipe(
          Flag.withDescription("Include single-slot keyless descriptor at top level."),
        ),
        descriptorOut: Flag.File("descriptor-out").pipe(
          Flag.optional,
          Flag.withDescription("Write verified zero-key slot descriptor(s) atomically (0600) to file."),
        ),
        format: Flag.Literals("format", POOL_FORMATS).pipe(
          Flag.withDefault("json"),
          Flag.withDescription("Output format: json (default) or ndjson lifecycle events."),
        ),
        verbose: booleanFlag("verbose").pipe(
          Flag.withDescription("Include full lifecycle events[] array in JSON output (omitted by default to save tokens)."),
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
          Flag.withDescription("Auto-pin rollover threshold (e.g. 23h30m, 60s; 60-85800s)."),
        ),
        callerKeyLabel: optionalString("caller-key-label").pipe(
          Flag.withDescription("Stable label for ephemeral caller-key rotation on the delegated master."),
        ),
        callerKeyTtl: durationFlag("caller-key-ttl", { minSeconds: 60, maxSeconds: 86_400 * 30 }).pipe(
          Flag.optional,
          Flag.withDescription("Ephemeral caller-key lifetime (e.g. 24h; minimum 60s)."),
        ),
        callerKeyHelper: Flag.File("caller-key-helper").pipe(
          Flag.optional,
          Flag.withDescription("Executable that implements `mint` and `revoke` for ephemeral caller keys."),
        ),
      },
      (args) =>
        Effect.gen(function* () {
          const inferred = inferCallerPoolContext();
          const res = yield* poolOps.poolAcquire({
            env: args.env,
            quotaLane: optional(args.quotaLane),
            min: args.min,
            max: optional(args.max),
            keepWarm: optional(args.keepWarm),
            ttlSeconds: optional(args.ttl),
            tier: optional(args.tier),
            includeSelf: args.includeSelf,
            allowHostSlot0: args.allowHostSlot0,
            ownerId: optional(args.ownerId) ?? inferred.ownerId,
            affinity: optional(args.affinity) ?? inferred.affinity,
            purpose: optional(args.purpose) ?? inferred.purpose,
            priority: optional(args.priority),
            maxActiveVms: optional(args.maxActiveVms),
            warmOnly: args.warmOnly,
            freshColdOnly: args.freshCold,
            keepSimulator: args.keepSimulator,
            requestId: optional(args.requestId),
            exportDescriptor: args.exportDescriptor,
            descriptorOut: optional(args.descriptorOut),
            dryRun: args.dryRun,
            delegatePool: optional(args.delegatePool),
            delegateEnvs: optional(args.delegateEnvs),
            delegateEndpoint: optional(args.delegateEndpoint),
            noAutoPin: args.noAutoPin,
            maxHours: optional(args.maxHours),
            rolloverAfterSeconds: optional(args.rolloverAfter),
            callerKeyLabel: optional(args.callerKeyLabel),
            callerKeyTtlSeconds: optional(args.callerKeyTtl),
            callerKeyHelper: optional(args.callerKeyHelper),
          });
          if (args.format === "ndjson") {
            for (const ev of res.events) {
              yield* writeJson(ev);
            }
            return;
          }
          if (args.verbose) {
            return yield* writeJson({ ok: true, data: res });
          }
          const { events, ...compact } = res;
          return yield* writeJson({ ok: true, data: { ...compact, eventCount: events.length } });
        }),
    ).pipe(Command.withDescription("Acquire warm or elastic Cloud VM pool slots and emit zero-key descriptors.")),
    Command.validate(
      Command.make(
        "release",
        {
          positionalSelector: Argument.String("selector").pipe(Argument.optional),
          slotId: optionalString("slot-id"),
          agentId: optionalString("agent-id"),
          leaseId: optionalString("lease-id"),
          ownerId: optionalString("owner-id"),
          keepWarm: durationStringFlag("keep-warm", { minSeconds: 0, maxSeconds: 86_400 }).pipe(
            Flag.optional,
            Flag.withDescription("Warm retention window override (e.g. 15m, 0; defaults to each lease's saved keep-warm setting)."),
          ),
          archive: booleanFlag("archive").pipe(
            Flag.withDescription("Archive leased Cloud VMs instead of returning to warm pool (Slot 0 is always protected)."),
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
          waitArtifactsTimeout: durationFlag("wait-artifacts-timeout", { minSeconds: 5, maxSeconds: 1800 }).pipe(
            Flag.withAlias("wait-timeout"),
            Flag.optional,
            Flag.withDescription(
              "Duration to wait for terminal run status and finalized S3 artifacts before archiving (5-1800s; default 35s, --wait-timeout alias).",
            ),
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
            Effect.gen(function* () {
              const pos = optional(args.positionalSelector);
              const expSlotId = optional(args.slotId);
              const expAgentId = optional(args.agentId);
              const expLeaseId = optional(args.leaseId);
              const expOwnerId = optional(args.ownerId);
              const isLeasePositional = Boolean(pos && (pos.startsWith("lease_") || pos.startsWith("sys-rot:")));
              const slotId = expSlotId ?? (pos?.startsWith("slot-") ? pos : undefined);
              const agentId = expAgentId ?? (pos?.startsWith("bc-") ? pos : undefined);
              const leaseId = expLeaseId ?? (isLeasePositional ? pos : undefined);
              const ownerId =
                expOwnerId
                ?? (pos && !pos.startsWith("slot-") && !pos.startsWith("bc-") && !isLeasePositional ? pos : undefined);
              const requiredArtifacts = args.requireFinishedArtifacts
                .flatMap((entry) => entry.split(","))
                .map((s) => s.trim())
                .filter(Boolean);
              return yield* poolOps.poolRelease({
                slotId,
                agentId,
                leaseId,
                ownerId,
                keepWarm: optional(args.keepWarm),
                archive: args.archive,
                waitArtifactsTimeoutSeconds: optional(args.waitArtifactsTimeout),
                ...(requiredArtifacts.length > 0 ? { requireFinishedArtifacts: requiredArtifacts } : {}),
                saveBundleDir: optional(args.saveBundle),
                savePatchDir: optional(args.savePatch),
                allowDirty: args.allowDirty,
              });
            }),
          ),
      ),
      (args) =>
        Option.isSome(args.positionalSelector)
        && (Option.isSome(args.slotId) || Option.isSome(args.agentId) || Option.isSome(args.leaseId) || Option.isSome(args.ownerId))
          ? Effect.fail(
              new Fault({
                code: "INVALID_INPUT",
                message: "Do not combine a positional selector with explicit --slot-id, --agent-id, --lease-id, or --owner-id flags.",
              }),
            )
          : Effect.void,
    ).pipe(
      Command.withDescription("Release pool lease(s) back to HOT_IDLE/IDLE_WARM or optionally archive."),
    ),
    poolStatusCommand,
    Command.make(
      "renew",
      {
        slotId: optionalString("slot-id"),
        agentId: optionalString("agent-id"),
        ownerId: optionalString("owner-id"),
        leaseId: optionalString("lease-id"),
        ttl: durationFlag("ttl", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Renewed lease TTL (60-86400s; default 1800s), clamped to the 24h run ceiling."),
        ),
        purpose: optionalString("purpose").pipe(
          Flag.withDescription("Optional updated workload purpose/phase label recorded on the active lease."),
        ),
        recommendRolloverAfter: durationFlag("recommend-rollover-after", { minSeconds: 60, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Run-age threshold for rolloverRecommended (default 22h / 79200s)."),
        ),
      },
      (args) =>
        respond(
          poolOps.poolRenew({
            slotId: optional(args.slotId),
            agentId: optional(args.agentId),
            ownerId: optional(args.ownerId),
            leaseId: optional(args.leaseId),
            ttlSeconds: optional(args.ttl),
            purpose: optional(args.purpose),
            recommendRolloverAfterSeconds: optional(args.recommendRolloverAfter),
          }),
        ),
    ).pipe(
      Command.withDescription("Renew a child pool lease at 0 LLM tokens and report whether a 22h rollover is recommended."),
    ),
    Command.make(
      "reconcile",
      {
        env: optionalString("env").pipe(
          Flag.withDescription("Restrict reconciliation to a single Cloud Agent environment name."),
        ),
        keylessOnly: booleanFlag("keyless-only").pipe(
          Flag.withDescription("Run SSH hold maintenance and SQLite lease reaping only without calling Cursor Cloud API."),
        ),
        rotateAfter: durationFlag("rotate-after", { minSeconds: 60, maxSeconds: 85_800 }).pipe(
          Flag.withDefault(DEFAULT_ROTATE_AFTER_SECONDS),
          Flag.withDescription("Managed rotation age threshold in seconds or duration (60-85800s; default 75600s / 21h)."),
        ),
        dryRun: booleanFlag("dry-run"),
      },
      (args) =>
        respond(
          rotationOps.poolReconcile({
            env: optional(args.env),
            keylessOnly: args.keylessOnly,
            rotateAfterSeconds: args.rotateAfter,
            dryRun: args.dryRun,
          }),
        ),
    ).pipe(
      Command.withDescription("Reconcile pool leases, dual-branch SSH holds, and ARCHIVE_PENDING Cloud VM retirements."),
    ),
    Command.make(
      "heartbeat",
      {
        pid: Flag.Int("pid").pipe(
          Flag.optional,
          Flag.withDescription("Workload PID whose liveness this heartbeat represents."),
        ),
      },
      (args) =>
        respond(
          poolOps.poolHeartbeat({
            pid: optional(args.pid),
          }),
        ),
    ).pipe(Command.withDescription("Record a delegated liveness heartbeat and slide the parent delegation TTL.")),
    Command.make(
      "complete",
      {
        pid: Flag.Int("pid").pipe(
          Flag.optional,
          Flag.withDescription("Workload PID that exited; triggers cascade reap when watched."),
        ),
      },
      (args) =>
        respond(
          poolOps.poolComplete({
            pid: optional(args.pid),
          }),
        ),
    ).pipe(Command.withDescription("Mark a watched workload complete, cascade-reap its child leases, and unpin the parent.")),
    Command.make(
      "serve",
      {
        bridgeHost: optionalString("bridge-host").pipe(
          Flag.withDescription("Internal: target parent VM host for reverse loopback RPC bridge."),
        ),
        bridgeUser: optionalString("bridge-user").pipe(
          Flag.withDescription("Internal: SSH user on parent VM for reverse loopback RPC bridge."),
        ),
        delegationId: optionalString("delegation-id").pipe(
          Flag.withDescription("Internal: delegation ID monitored by reverse loopback RPC bridge."),
        ),
        stateDir: Flag.Directory("state-dir").pipe(
          Flag.optional,
          Flag.withDescription("Internal: state directory override for pool serve."),
        ),
        readyFile: Flag.File("ready-file").pipe(
          Flag.optional,
          Flag.withDescription("Internal: atomic readiness metadata file path."),
        ),
      },
      (args) =>
        poolOps.poolServe({
          stateDir: optional(args.stateDir),
          bridgeHost: optional(args.bridgeHost),
          bridgeUser: optional(args.bridgeUser),
          delegationId: optional(args.delegationId),
          readyFile: optional(args.readyFile),
        }),
    ).pipe(
      Command.withDescription("Run the bounded stdio JSON-RPC server (cursor-use.pool.rpc.v1) for delegated zero-key pool clients."),
    ),
  ]),
);
