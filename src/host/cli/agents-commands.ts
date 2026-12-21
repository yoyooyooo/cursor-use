import { Effect } from "effect";
import { Command, Flag } from "effect/cli";
import * as operations from "../../modules/agents/operations.ts";
import { streamAgent, streamRun } from "../../modules/agents/run-stream.ts";
import { loadUserConfig } from "../../platform/config.ts";
import { ReceiptStore } from "../../platform/receipts.ts";
import { previewRunTask, runTask } from "../../workflows/run-task.ts";
import { respond, writeJson } from "../output.ts";
import {
  afterEventFlag,
  agentIdFlag,
  booleanFlag,
  boundedIntFlag,
  buildLaunchInput,
  cursorFlag,
  delegatePoolFlags,
  launchModeFlag,
  launchTargetFlags,
  optional,
  optionalString,
  pageFlags,
  pageLimitFlag,
  promptFlags,
  readPrompt,
  runIdFlag,
  streamReconnectsFlag,
  streamTimeoutFlag,
  waitIntervalFlag,
  waitTimeoutFlag,
} from "./flags.ts";

export const RECEIPT_STATES = ["prepared", "dispatching", "submitted", "unknown", "rejected"] as const;
export const RECEIPT_OPERATIONS = ["launch", "follow-up", "steer"] as const;

export const oneShotRun = Command.make(
  "run",
  {
    ...launchTargetFlags,
    timeout: waitTimeoutFlag,
    interval: waitIntervalFlag,
    pullArtifacts: Flag.Directory("pull-artifacts").pipe(
      Flag.withAlias("artifacts-dir"),
      Flag.withAlias("out"),
      Flag.optional,
      Flag.withDescription("Download all produced artifacts into this local directory (--artifacts-dir, --out aliases)."),
    ),
    archiveOnFinish: booleanFlag("archive-on-finish").pipe(
      Flag.withDescription("Archive the Cloud Agent once the run finishes and artifacts are verified."),
    ),
    allowEmptyResult: booleanFlag("allow-empty-result"),
    ...delegatePoolFlags,
  },
  (args) =>
    respond(
      Effect.gen(function* () {
        const { input, config } = yield* buildLaunchInput(args);
        const taskInput = {
          launch: input,
          timeoutSeconds: optional(args.timeout) ?? config.wait?.timeoutSeconds ?? 900,
          intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
          pullArtifactsDir: optional(args.pullArtifacts),
          archiveOnFinish: args.archiveOnFinish,
          allowEmptyResult: args.allowEmptyResult,
          delegatePool: optional(args.delegatePool),
          delegateEnvs: optional(args.delegateEnvs),
          delegateEndpoint: optional(args.delegateEndpoint),
        };
        return yield* args.dryRun ? operations.validate(() => previewRunTask(taskInput)) : runTask(taskInput);
      }),
    ),
).pipe(
  Command.withDescription("One-shot batch lifecycle: idempotent launch, wait, artifact pull, and optional archive-on-finish."),
);

export const agentsCommand = Command.make("agents").pipe(
  Command.withSubcommands([
    Command.make(
      "list",
      {
        limit: pageLimitFlag,
        cursor: cursorFlag,
        ...pageFlags,
        excludeArchived: booleanFlag("exclude-archived"),
        prUrl: optionalString("pr-url"),
      },
      (args) =>
        respond(
          operations.listAgents(args.limit, optional(args.cursor), {
            ...args,
            includeArchived: args.excludeArchived ? false : undefined,
            prUrl: optional(args.prUrl),
          }),
        ),
    ),
    Command.make("show", { agentId: agentIdFlag }, (args) => respond(operations.getAgent(args.agentId))),
    Command.make(
      "result",
      { agentId: agentIdFlag, runId: optionalString("run-id") },
      (args) => respond(operations.agentResult(args.agentId, optional(args.runId))),
    ).pipe(
      Command.withDescription(
        "Summarize Agent, Run, usage and artifacts. emptyResult is true when result text is missing; FINISHED is not task acceptance.",
      ),
    ),
    Command.make("launch", launchTargetFlags, (args) =>
      respond(
        Effect.gen(function* () {
          const { input } = yield* buildLaunchInput(args);
          return yield* args.dryRun ? operations.validate(() => operations.previewLaunch(input)) : operations.launch(input);
        }),
      ),
    ).pipe(Command.withDescription("Start a paid Cloud Agent. Saves a recovery receipt before submission.")),
    Command.make(
      "follow-up",
      {
        agentId: agentIdFlag,
        ...promptFlags,
        requestId: optionalString("request-id"),
        mode: launchModeFlag,
        wait: booleanFlag("wait").pipe(
          Flag.withDescription("Wait until the agent is idle, then POST this follow-up once. Follow-up is never queued while busy."),
        ),
        timeout: waitTimeoutFlag,
        interval: waitIntervalFlag,
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const prompt = yield* readPrompt(args);
            const config = yield* loadUserConfig();
            return yield* operations.followUp({
              agentId: args.agentId,
              prompt,
              requestId: optional(args.requestId),
              mode: optional(args.mode),
              wait: args.wait,
              timeoutSeconds: optional(args.timeout) ?? config.wait?.timeoutSeconds ?? 600,
              intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
            });
          }),
        ),
    ).pipe(
      Command.withDescription(
        "Create a paid follow-up run. Busy agents never queue; prefer --wait, or treat 409 agent_busy as wait then a new --request-id.",
      ),
    ),
    Command.make(
      "steer",
      {
        agentId: agentIdFlag,
        ...promptFlags,
        requestId: optionalString("request-id"),
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const prompt = yield* readPrompt(args);
            return yield* operations.steer({ agentId: args.agentId, prompt, requestId: optional(args.requestId) });
          }),
        ),
    ).pipe(Command.withDescription("Steer an active or idle Cloud Agent turn in-flight (delivery=steer) with a recovery receipt.")),
    Command.make("archive", { agentId: agentIdFlag }, (args) => respond(operations.archiveAgent(args.agentId))).pipe(
      Command.withDescription("Idempotently soft-archive an Agent after work is complete."),
    ),
    Command.make("unarchive", { agentId: agentIdFlag }, (args) => respond(operations.unarchiveAgent(args.agentId))).pipe(
      Command.withDescription("Idempotently unarchive an Agent so it can accept new runs."),
    ),
    Command.make("delete", { agentId: agentIdFlag, confirm: booleanFlag("confirm") }, (args) =>
      respond(operations.deleteAgent(args.agentId, args.confirm)),
    ).pipe(Command.withDescription("Permanently delete an Agent, its transcript, and artifacts (requires --confirm).")),
    Command.make(
      "stream",
      {
        agentId: agentIdFlag,
        afterEvent: afterEventFlag,
        timeout: streamTimeoutFlag,
        reconnects: streamReconnectsFlag,
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const config = yield* loadUserConfig();
            return yield* streamAgent(
              args.agentId,
              {
                afterEvent: optional(args.afterEvent),
                timeoutSeconds: optional(args.timeout) ?? config.stream?.timeoutSeconds ?? 600,
                reconnects: optional(args.reconnects) ?? config.stream?.reconnects ?? 3,
              },
              (event) => writeJson({ ok: true, type: "event", agentId: args.agentId, ...event }),
            );
          }),
        ),
    ).pipe(Command.withDescription("Stream real-time SSE events across all runs of an Agent.")),
    Command.make(
      "usage",
      { agentId: agentIdFlag, runId: optionalString("run-id") },
      (args) => respond(operations.usage(args.agentId, optional(args.runId))),
    ).pipe(Command.withDescription("Read official v1 token usage and cost breakdown for an Agent or Run.")),
    Command.make("reconcile", { requestId: Flag.String("request-id") }, (args) =>
      respond(operations.reconcile(args.requestId)),
    ),
  ]),
);

export const runsCommand = Command.make("runs").pipe(
  Command.withSubcommands([
    Command.make(
      "list",
      { agentId: agentIdFlag, limit: pageLimitFlag, cursor: cursorFlag, ...pageFlags },
      (args) => respond(operations.listRuns(args.agentId, args.limit, optional(args.cursor), args)),
    ),
    Command.make("show", { agentId: agentIdFlag, runId: runIdFlag }, (args) =>
      respond(operations.getRun(args.agentId, args.runId)),
    ),
    Command.make(
      "wait",
      {
        agentId: agentIdFlag,
        runId: runIdFlag,
        timeout: waitTimeoutFlag,
        interval: waitIntervalFlag,
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const config = yield* loadUserConfig();
            return yield* operations.waitRun(
              args.agentId,
              args.runId,
              optional(args.timeout) ?? config.wait?.timeoutSeconds ?? 600,
              optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
            );
          }),
        ),
    ),
    Command.make("cancel", { agentId: agentIdFlag, runId: runIdFlag }, (args) =>
      respond(operations.cancelRun(args.agentId, args.runId)),
    ),
    Command.make(
      "stream",
      {
        agentId: agentIdFlag,
        runId: runIdFlag,
        afterEvent: afterEventFlag,
        timeout: streamTimeoutFlag,
        reconnects: streamReconnectsFlag,
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const config = yield* loadUserConfig();
            return yield* streamRun(
              args.agentId,
              args.runId,
              {
                afterEvent: optional(args.afterEvent),
                timeoutSeconds: optional(args.timeout) ?? config.stream?.timeoutSeconds ?? 600,
                reconnects: optional(args.reconnects) ?? config.stream?.reconnects ?? 3,
              },
              (event) => writeJson({ ok: true, type: "event", agentId: args.agentId, runId: args.runId, ...event }),
            );
          }),
        ),
    ),
  ]),
);

export const receiptsCommand = Command.make("receipts").pipe(
  Command.withSubcommands([
    Command.make(
      "list",
      {
        limit: boundedIntFlag("limit", 1, 1000).pipe(Flag.optional),
        state: Flag.Literals("state", RECEIPT_STATES).pipe(Flag.optional),
        operation: Flag.Literals("operation", RECEIPT_OPERATIONS).pipe(Flag.optional),
      },
      (args) =>
        respond(
          operations.listReceipts({
            limit: optional(args.limit),
            state: optional(args.state),
            operation: optional(args.operation),
          }),
        ),
    ),
    Command.make("show", { requestId: Flag.String("request-id") }, (args) =>
      respond(
        Effect.gen(function* () {
          return yield* (yield* ReceiptStore).get(args.requestId);
        }),
      ),
    ),
    Command.make(
      "bind-run",
      { requestId: Flag.String("request-id"), runId: runIdFlag, confirm: booleanFlag("confirm") },
      (args) => respond(operations.bindRun(args.requestId, args.runId, args.confirm)),
    ),
  ]),
);
