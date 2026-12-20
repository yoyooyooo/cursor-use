import { Cause, Console, Effect, Exit, FileSystem, Option, Schema } from "effect";
import { Argument, CliConfig, Command, Flag, GlobalFlag } from "effect/unstable/cli";
import { name, version } from "../package.json";
import { assertInput, Fault, formatErrorEnvelope } from "./errors.ts";
import { respond, writeJson, writeText } from "./output.ts";
import { ReceiptStore } from "./receipts.ts";
import * as operations from "./operations.ts";
import { previewRunTask, runTask } from "./run-task.ts";
import { resolveAfterEvent, streamAgent, streamRun } from "./run-stream.ts";
import { downloadArtifact } from "./artifact-download.ts";
import {
  bundlePull,
  bundlePush,
  DEFAULT_ARTIFACTS_DIR,
  DEFAULT_BUNDLE_CHUNK_MB,
  DEFAULT_BUNDLE_PULL_CONCURRENCY,
  DEFAULT_BUNDLE_PULL_MAX_BYTES,
  DEFAULT_BUNDLE_PULL_RETRIES,
  DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
} from "./artifact-bundle.ts";
import * as jobOps from "./job.ts";
import * as poolOps from "./pool.ts";
import { QuotaStore, type QuotaBarId } from "./quota.ts";
import { ModelParam } from "./schemas.ts";
import { loadUserConfig } from "./config.ts";
import { parseOptionalDurationSeconds } from "./duration.ts";
import * as vmOps from "./vm.ts";
import * as vmClusterOps from "./vm-cluster.ts";
import { getEmbeddedSkill, installBundledSkill, resolveBundledSkillPath, uninstallBundledSkill } from "./skill.ts";
import { traceEvents } from "./trace.ts";

const optionalString = (name: string) => Flag.string(name).pipe(Flag.optional);
const id = Flag.string("agent-id");
const runId = Flag.string("run-id");
const limit = Flag.integer("limit").pipe(Flag.withDefault(20));
const cursor = optionalString("cursor");
const promptFlags = { prompt: optionalString("prompt"), promptFile: optionalString("prompt-file") };
const optional = Option.getOrUndefined;
const pageFlags = { all: Flag.boolean("all"), maxPages: Flag.integer("max-pages").pipe(Flag.withDefault(10)) };
const waitTimeout = optionalString("timeout");
const waitInterval = Flag.integer("interval").pipe(Flag.optional);
const streamTimeout = optionalString("timeout");
const streamReconnects = Flag.integer("reconnects").pipe(Flag.optional);

function resolveAlias(
  values: ReadonlyArray<readonly [string, string | undefined]>,
): string | undefined {
  let chosen: { readonly name: string; readonly value: string } | undefined;
  for (const [name, value] of values) {
    if (value === undefined) continue;
    if (chosen === undefined) {
      chosen = { name, value };
    } else if (chosen.value !== value) {
      throw new Fault({
        code: "INVALID_INPUT",
        message: `Conflicting values provided for ${chosen.name} ("${chosen.value}") and ${name} ("${value}"). Pass only one.`,
      });
    }
  }
  return chosen?.value;
}

function parseDur(raw: Option.Option<string>, flagName: string, minSeconds = 1, maxSeconds = 86_400 * 30): number | undefined {
  return parseOptionalDurationSeconds(optional(raw), {
    flagName,
    minSeconds,
    maxSeconds,
    allowZero: minSeconds === 0,
  });
}

const launchTargetFlags = {
  ...promptFlags,
  env: optionalString("env"),
  repo: optionalString("repo"),
  ref: optionalString("ref"),
  pr: optionalString("pr").pipe(Flag.withDescription("Target an existing GitHub pull request URL.")),
  scratch: Flag.boolean("scratch").pipe(Flag.withDescription("Launch a no-repo agent on the universal cloud image.")),
  model: optionalString("model").pipe(Flag.withDescription("Model ID, @role from config.json modelRoles, or <model|@role>:<level>[:fast|slow].")),
  tier: optionalString("tier").pipe(Flag.withDescription("Low-cost quota tier guard (cheap | tiny | auto); cheap/tiny never escalate to @worker.")),
  name: optionalString("name"),
  autoPr: Flag.boolean("auto-pr"),
  pushToRef: Flag.boolean("push-to-ref").pipe(Flag.withDescription("Push commits directly to the PR branch or non-protected startingRef.")),
  skipReviewerRequest: Flag.boolean("skip-reviewer-request"),
  mode: optionalString("mode"),
  requestId: optionalString("request-id"),
  modelParams: optionalString("model-params-file"),
  repos: optionalString("repos-file"),
  dryRun: Flag.boolean("dry-run"),
};

function readInputFile(path: string, maxBytes: number) {
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const info = yield* fs.stat(path).pipe(Effect.mapError(() => new Fault({ code: "INVALID_INPUT", message: "Unable to inspect the input file." })));
    if (info.type !== "File" || info.size > maxBytes) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: `Input must be a regular file of at most ${maxBytes} bytes.` }));
    const text = yield* fs.readFileString(path).pipe(Effect.mapError(() => new Fault({ code: "INVALID_INPUT", message: "Unable to read the input file." })));
    if (Buffer.byteLength(text) > maxBytes) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Input grew beyond its size limit." }));
    return text;
  });
}

function readJson<A>(path: Option.Option<string>, schema: Schema.Codec<A>) {
  return Effect.gen(function* () {
    if (Option.isNone(path)) return undefined;
    const text = yield* readInputFile(Option.getOrThrow(path), 64 * 1024);
    return yield* operations.validate(() => Schema.decodeUnknownSync(schema, { onExcessProperty: "error" })(JSON.parse(text)));
  });
}

function readPrompt(args: { prompt: Option.Option<string>; promptFile: Option.Option<string> }) {
  return Effect.gen(function* () {
    if (Option.isSome(args.prompt) === Option.isSome(args.promptFile)) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide exactly one of --prompt or --prompt-file." }));
    if (Option.isSome(args.prompt)) return args.prompt.value;
    const promptPath = Option.getOrThrow(args.promptFile);
    if (promptPath === "-") {
      return yield* Effect.tryPromise({
        try: async () => {
          const maxBytes = 512 * 1024;
          const chunks: Uint8Array[] = [];
          let total = 0;
          for await (const chunk of process.stdin) {
            const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
            total += buf.byteLength;
            if (total > maxBytes) {
              throw new Fault({ code: "INVALID_INPUT", message: `Input from --prompt-file - exceeds ${maxBytes} bytes.` });
            }
            chunks.push(buf);
          }
          return Buffer.concat(chunks).toString("utf8");
        },
        catch: (err) => err instanceof Fault ? err : new Fault({ code: "INVALID_INPUT", message: "Unable to read prompt from stdin." }),
      });
    }
    return yield* readInputFile(promptPath, 512 * 1024);
  });
}

function buildLaunchInput(args: {
  prompt: Option.Option<string>;
  promptFile: Option.Option<string>;
  env: Option.Option<string>;
  repo: Option.Option<string>;
  ref: Option.Option<string>;
  pr: Option.Option<string>;
  scratch: boolean;
  model: Option.Option<string>;
  tier: Option.Option<string>;
  name: Option.Option<string>;
  autoPr: boolean;
  pushToRef: boolean;
  skipReviewerRequest: boolean;
  mode: Option.Option<string>;
  requestId: Option.Option<string>;
  modelParams: Option.Option<string>;
  repos: Option.Option<string>;
}) {
  return Effect.gen(function* () {
    const prompt = yield* readPrompt(args);
    const config = yield* loadUserConfig();
    const cliModel = optional(args.model);
    const modelParams = yield* readJson(args.modelParams, Schema.Array(ModelParam));
    const repos = yield* readJson(args.repos, Schema.Array(Schema.Struct({
      url: Schema.String,
      startingRef: Schema.optional(Schema.String),
      prUrl: Schema.optional(Schema.String),
    })));
    const input: operations.LaunchInput = {
      prompt,
      env: optional(args.env),
      repo: optional(args.repo),
      ref: optional(args.ref),
      pr: optional(args.pr),
      scratch: args.scratch,
      model: cliModel,
      tier: optional(args.tier),
      modelParams,
      configModel: config.model,
      modelRoles: config.modelRoles,
      defaultThinkingLevel: config.defaultThinkingLevel,
      name: optional(args.name),
      autoPr: args.autoPr,
      pushToRef: args.pushToRef,
      skipReviewerRequest: args.skipReviewerRequest,
      mode: optional(args.mode),
      requestId: optional(args.requestId),
      repos,
    };
    return { input, config };
  });
}

const oneShotRun = Command.make("run", {
  ...launchTargetFlags,
  timeout: waitTimeout,
  interval: waitInterval,
  pullArtifacts: optionalString("pull-artifacts").pipe(Flag.withDescription("Download all produced artifacts into this local directory.")),
  artifactsDir: optionalString("artifacts-dir").pipe(Flag.withDescription("Alias for --pull-artifacts.")),
  out: optionalString("out").pipe(Flag.withDescription("Normalized alias for --pull-artifacts.")),
  archiveOnFinish: Flag.boolean("archive-on-finish").pipe(Flag.withDescription("Archive the Cloud Agent once the run finishes and artifacts are verified.")),
  allowEmptyResult: Flag.boolean("allow-empty-result"),
  delegatePool: Flag.integer("delegate-pool").pipe(Flag.optional, Flag.withDescription("Mint a parent-lease-bound delegated pool capability allowing up to <N> (1-32) child VMs with zero CURSOR_API_KEY.")),
  delegateEnvs: optionalString("delegate-envs").pipe(Flag.withDescription("Comma-separated allowed environments for --delegate-pool (defaults to target --env).")),
  delegateEndpoint: optionalString("delegate-endpoint").pipe(Flag.withDescription("Control-plane SSH endpoint (ssh://user@host) for --delegate-pool (defaults to CURSOR_USE_POOL_ENDPOINT or auto-detected Tailscale host).")),
}, (args) => respond(Effect.gen(function* () {
  const { input, config } = yield* buildLaunchInput(args);
  const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
  const pullArtifactsDir = yield* operations.validate(() => resolveAlias([
    ["--pull-artifacts", optional(args.pullArtifacts)],
    ["--artifacts-dir", optional(args.artifactsDir)],
    ["--out", optional(args.out)],
  ]));
  const taskInput = {
    launch: input,
    timeoutSeconds: timeoutSeconds ?? config.wait?.timeoutSeconds ?? 900,
    intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
    pullArtifactsDir,
    archiveOnFinish: args.archiveOnFinish,
    allowEmptyResult: args.allowEmptyResult,
    delegatePool: optional(args.delegatePool),
    delegateEnvs: optional(args.delegateEnvs),
    delegateEndpoint: optional(args.delegateEndpoint),
  };
  return yield* args.dryRun ? operations.validate(() => previewRunTask(taskInput)) : runTask(taskInput);
}))).pipe(Command.withDescription("One-shot batch lifecycle: idempotent launch, wait, artifact pull, and optional archive-on-finish."));

const agents = Command.make("agents").pipe(Command.withSubcommands([
  Command.make("list", { limit, cursor, ...pageFlags, excludeArchived: Flag.boolean("exclude-archived"), prUrl: optionalString("pr-url") }, (args) => respond(operations.listAgents(args.limit, optional(args.cursor), { ...args, includeArchived: args.excludeArchived ? false : undefined, prUrl: optional(args.prUrl) }))),
  Command.make("show", { agentId: id }, (args) => respond(operations.getAgent(args.agentId))),
  Command.make("result", { agentId: id, runId: optionalString("run-id") }, args => respond(operations.agentResult(args.agentId, optional(args.runId)))).pipe(Command.withDescription("Summarize Agent, Run, usage and artifacts. emptyResult is true when result text is missing; FINISHED is not task acceptance.")),
  Command.make("launch", launchTargetFlags, (args) => respond(Effect.gen(function* () {
    const { input } = yield* buildLaunchInput(args);
    return yield* args.dryRun ? operations.validate(() => operations.previewLaunch(input)) : operations.launch(input);
  }))).pipe(Command.withDescription("Start a paid Cloud Agent. Saves a recovery receipt before submission.")),
  Command.make("follow-up", {
    agentId: id, ...promptFlags, requestId: optionalString("request-id"), mode: optionalString("mode"),
    wait: Flag.boolean("wait").pipe(Flag.withDescription("Wait until the agent is idle, then POST this follow-up once. Follow-up is never queued while busy.")),
    timeout: waitTimeout, interval: waitInterval,
  }, (args) => respond(Effect.gen(function* () {
    const prompt = yield* readPrompt(args);
    const config = yield* loadUserConfig();
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* operations.followUp({
      agentId: args.agentId, prompt, requestId: optional(args.requestId), mode: optional(args.mode),
      wait: args.wait,
      timeoutSeconds: timeoutSeconds ?? config.wait?.timeoutSeconds ?? 600,
      intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
    });
  }))).pipe(Command.withDescription("Create a paid follow-up run. Busy agents never queue; prefer --wait, or treat 409 agent_busy as wait then a new --request-id.")),
  Command.make("steer", {
    agentId: id, ...promptFlags, requestId: optionalString("request-id"),
  }, (args) => respond(Effect.gen(function* () {
    const prompt = yield* readPrompt(args);
    return yield* operations.steer({ agentId: args.agentId, prompt, requestId: optional(args.requestId) });
  }))).pipe(Command.withDescription("Steer an active or idle Cloud Agent turn in-flight (delivery=steer) with a recovery receipt.")),
  Command.make("archive", { agentId: id }, (args) => respond(operations.archiveAgent(args.agentId))).pipe(Command.withDescription("Idempotently soft-archive an Agent after work is complete.")),
  Command.make("unarchive", { agentId: id }, (args) => respond(operations.unarchiveAgent(args.agentId))).pipe(Command.withDescription("Idempotently unarchive an Agent so it can accept new runs.")),
  Command.make("delete", { agentId: id, confirm: Flag.boolean("confirm") }, (args) => respond(operations.deleteAgent(args.agentId, args.confirm))).pipe(Command.withDescription("Permanently delete an Agent, its transcript, and artifacts (requires --confirm).")),
  Command.make("stream", {
    agentId: id,
    afterEvent: optionalString("after-event"),
    cursor: optionalString("cursor"),
    timeout: streamTimeout,
    reconnects: streamReconnects,
  }, (args) => respond(Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const afterEvent = yield* operations.validate(() => resolveAfterEvent(optional(args.afterEvent), optional(args.cursor)));
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* streamAgent(
      args.agentId,
      {
        afterEvent,
        timeoutSeconds: timeoutSeconds ?? config.stream?.timeoutSeconds ?? 600,
        reconnects: optional(args.reconnects) ?? config.stream?.reconnects ?? 3,
      },
      (event) => writeJson({ ok: true, type: "event", agentId: args.agentId, ...event }),
    );
  }))).pipe(Command.withDescription("Stream real-time SSE events across all runs of an Agent.")),
  Command.make("usage", { agentId: id, runId: optionalString("run-id") }, (args) => respond(operations.usage(args.agentId, optional(args.runId)))).pipe(Command.withDescription("Read official v1 token usage and cost breakdown for an Agent or Run.")),
  Command.make("reconcile", { requestId: Flag.string("request-id") }, (args) => respond(operations.reconcile(args.requestId))),
]));

const runs = Command.make("runs").pipe(Command.withSubcommands([
  Command.make("list", { agentId: id, limit, cursor, ...pageFlags }, (args) => respond(operations.listRuns(args.agentId, args.limit, optional(args.cursor), args))),
  Command.make("show", { agentId: id, runId }, (args) => respond(operations.getRun(args.agentId, args.runId))),
  Command.make("wait", {
    agentId: id, runId,
    timeout: waitTimeout,
    interval: waitInterval,
  }, (args) => respond(Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* operations.waitRun(args.agentId, args.runId, timeoutSeconds ?? config.wait?.timeoutSeconds ?? 600, optional(args.interval) ?? config.wait?.intervalSeconds ?? 5);
  }))),
  Command.make("cancel", { agentId: id, runId }, (args) => respond(operations.cancelRun(args.agentId, args.runId))),
  Command.make("stream", {
    agentId: id,
    runId,
    afterEvent: optionalString("after-event"),
    cursor: optionalString("cursor"),
    timeout: streamTimeout,
    reconnects: streamReconnects,
  }, args => respond(Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const afterEvent = yield* operations.validate(() => resolveAfterEvent(optional(args.afterEvent), optional(args.cursor)));
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* streamRun(args.agentId, args.runId, { afterEvent, timeoutSeconds: timeoutSeconds ?? config.stream?.timeoutSeconds ?? 600, reconnects: optional(args.reconnects) ?? config.stream?.reconnects ?? 3 }, event => writeJson({ ok: true, type: "event", agentId: args.agentId, runId: args.runId, ...event }));
  }))),
]));

const receipts = Command.make("receipts").pipe(Command.withSubcommands([
  Command.make("list", {
    limit: Flag.integer("limit").pipe(Flag.optional),
    state: optionalString("state"),
    operation: optionalString("operation"),
  }, (args) => respond(operations.listReceipts({
    limit: optional(args.limit),
    state: optional(args.state),
    operation: optional(args.operation),
  }))),
  Command.make("show", { requestId: Flag.string("request-id") }, (args) => respond(Effect.gen(function* () { return yield* (yield* ReceiptStore).get(args.requestId); }))),
  Command.make("bind-run", { requestId: Flag.string("request-id"), runId, confirm: Flag.boolean("confirm") }, args => respond(operations.bindRun(args.requestId, args.runId, args.confirm))),
]));

const EnvRepoListSchema = Schema.Array(Schema.Union([
  Schema.String,
  Schema.Struct({ url: Schema.String }),
]));

function readEnvConfigInput(args: { config: Option.Option<string>; configFile: Option.Option<string> }) {
  return Effect.gen(function* () {
    if (Option.isSome(args.config) && Option.isSome(args.configFile)) {
      return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass at most one of --config or --config-file." }));
    }
    if (Option.isSome(args.config)) return args.config.value;
    if (Option.isSome(args.configFile)) return yield* readInputFile(args.configFile.value, 64 * 1024);
    return undefined;
  });
}

function readEnvReposInput(args: { repo: ReadonlyArray<string>; reposFile: Option.Option<string> }) {
  return Effect.gen(function* () {
    if (args.repo.length > 0 && Option.isSome(args.reposFile)) {
      return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass either --repo or --repos-file, not both." }));
    }
    if (Option.isSome(args.reposFile)) {
      return yield* readJson(args.reposFile, EnvRepoListSchema);
    }
    return args.repo.length > 0 ? args.repo : undefined;
  });
}

const envSecretsCommand = Command.make("secrets").pipe(
  Command.withDescription("Manage environment-scoped runtime secrets and environment variables without exposing secret values."),
  Command.withSubcommands([
    Command.make("list", {
      name: optionalString("name"),
      id: optionalString("id"),
    }, (args) => respond(operations.listEnvironmentSecrets({
      name: optional(args.name),
      id: optional(args.id),
    }))).pipe(Command.withDescription("List secret version metadata on a saved environment (values are never returned).")),
    Command.make("set", {
      name: optionalString("name"),
      id: optionalString("id"),
      secretName: Flag.string("secret-name").pipe(Flag.withDescription("Environment variable / secret name (1-255 ASCII letters, digits, underscores).")),
      valueStdin: Flag.boolean("value-stdin").pipe(Flag.withDescription("Read secret value from piped/redirected standard input (strips one trailing newline unless --raw-stdin).")),
      rawStdin: Flag.boolean("raw-stdin").pipe(Flag.withDescription("Preserve exact trailing newline bytes when reading --value-stdin.")),
      fromEnv: optionalString("from-env").pipe(Flag.withDescription("Read secret value directly from this caller environment variable name without exposing it in CLI argv.")),
      type: optionalString("type").pipe(Flag.withDescription("Secret type: runtime_secret (default) or environment_variable.")),
      repo: Flag.string("repo").pipe(Flag.atLeast(0), Flag.withDescription("Optional HTTPS GitHub repository URL scope (repeatable).")),
      versionId: optionalString("version-id").pipe(Flag.withDescription("Optional existing secret version ID to update.")),
    }, (args) => respond(Effect.gen(function* () {
      const value = yield* operations.resolveSecretValueInput({
        valueStdin: args.valueStdin,
        rawStdin: args.rawStdin,
        fromEnv: optional(args.fromEnv),
      });
      return yield* operations.setEnvironmentSecret({
        name: optional(args.name),
        id: optional(args.id),
        secretName: args.secretName,
        value,
        type: optional(args.type),
        repos: args.repo.length > 0 ? args.repo : undefined,
        versionId: optional(args.versionId),
      });
    }))).pipe(Command.withDescription("Create or update a runtime secret or environment variable safely via --value-stdin or --from-env.")),
    Command.make("delete", {
      name: optionalString("name"),
      id: optionalString("id"),
      secretName: Flag.string("secret-name"),
      versionId: optionalString("version-id"),
      confirm: Flag.boolean("confirm"),
    }, (args) => respond(operations.deleteEnvironmentSecret({
      name: optional(args.name),
      id: optional(args.id),
      secretName: args.secretName,
      versionId: optional(args.versionId),
      confirm: args.confirm,
    }))).pipe(Command.withDescription("Delete an environment secret or specific secret version (requires --confirm).")),
  ]),
);

const environments = Command.make("envs").pipe(Command.withSubcommands([
  Command.make("list", {
    limit,
    cursor,
    ...pageFlags,
    query: optionalString("query"),
    owner: optionalString("owner"),
    named: Flag.boolean("named"),
    repo: optionalString("repo"),
  }, (args) => respond(operations.listEnvironments(args.limit, optional(args.cursor), {
    ...args,
    query: optional(args.query),
    owner: optional(args.owner),
    named: args.named ? true : undefined,
    repo: optional(args.repo),
  }))).pipe(Command.withDescription("List saved Cloud Agent environments from the authoritative v1 catalog.")),
  Command.make("show", {
    name: optionalString("name"),
    id: optionalString("id"),
  }, (args) => respond(operations.showEnvironment({ name: optional(args.name), id: optional(args.id) }))).pipe(Command.withDescription("Show authoritative environment configuration, snapshot repositories, and active Build status by --name or --id.")),
  Command.make("create", {
    name: Flag.string("name").pipe(Flag.withDescription("Saved environment name (1-255 characters; unique per owner).")),
    owner: optionalString("owner").pipe(Flag.withDescription("Environment owner scope: personal (default) or team.")),
    repo: Flag.string("repo").pipe(Flag.atLeast(0), Flag.withDescription("HTTPS GitHub repository URL attached to the environment (repeatable, up to 300).")),
    reposFile: optionalString("repos-file").pipe(Flag.withDescription("JSON file listing repository URLs or {url} objects.")),
    noRepos: Flag.boolean("no-repos").pipe(Flag.withDescription("Explicitly create a repository-free environment (repos: []).")),
    config: optionalString("config").pipe(Flag.withDescription("Inline environment.json configuration object string.")),
    configFile: optionalString("config-file").pipe(Flag.withDescription("Path to a declarative environment.json file (<= 64 KiB).")),
    emptyConfig: Flag.boolean("empty-config").pipe(Flag.withDescription("Explicitly create with an empty {} environmentJson configuration.")),
    dryRun: Flag.boolean("dry-run").pipe(Flag.withDescription("Validate normalized environment payload offline without reading CURSOR_API_KEY.")),
  }, (args) => respond(Effect.gen(function* () {
    const repos = yield* readEnvReposInput({ repo: args.repo, reposFile: args.reposFile });
    const configJson = yield* readEnvConfigInput({ config: args.config, configFile: args.configFile });
    const input: operations.CreateEnvironmentInput = {
      owner: optional(args.owner),
      name: args.name,
      repos,
      noRepos: args.noRepos,
      configJson,
      emptyConfig: args.emptyConfig,
    };
    return yield* args.dryRun ? operations.validate(() => operations.previewCreateEnvironment(input)) : operations.createEnvironment(input);
  }))).pipe(Command.withDescription("Create a new named Cloud Agent environment from declarative environment.json config and repositories.")),
  Command.make("update", {
    name: optionalString("name"),
    id: optionalString("id"),
    rename: optionalString("rename").pipe(Flag.withDescription("Rename the saved environment.")),
    config: optionalString("config").pipe(Flag.withDescription("Replacement inline environment.json configuration object string.")),
    configFile: optionalString("config-file").pipe(Flag.withDescription("Path to replacement declarative environment.json file (<= 64 KiB).")),
    repo: Flag.string("repo").pipe(Flag.atLeast(0), Flag.withDescription("Replacement repository URL list for multi-repo environments (>= 2 repos; repeatable).")),
    reposFile: optionalString("repos-file").pipe(Flag.withDescription("JSON file with replacement repository URL list (>= 2 repos).")),
    pullLatestCode: optionalString("pull-latest-code").pipe(Flag.withDescription("Build setting pullLatestCode: when_stale, never, or default.")),
    stalenessHours: optionalString("staleness-hours").pipe(Flag.withDescription("Build setting stalenessThresholdHours: 0-8760, or default.")),
    installTimeoutMinutes: optionalString("install-timeout-minutes").pipe(Flag.withDescription("Build setting installTimeoutMinutes: 5-300, or default.")),
    dryRun: Flag.boolean("dry-run").pipe(Flag.withDescription("Validate normalized PATCH payload(s) offline without network requests.")),
  }, (args) => respond(Effect.gen(function* () {
    const repos = yield* readEnvReposInput({ repo: args.repo, reposFile: args.reposFile });
    const configJson = yield* readEnvConfigInput({ config: args.config, configFile: args.configFile });
    const input: operations.UpdateEnvironmentInput = {
      name: optional(args.name),
      id: optional(args.id),
      rename: optional(args.rename),
      configJson,
      repos,
      buildSettings: {
        pullLatestCode: optional(args.pullLatestCode),
        stalenessThresholdHours: optional(args.stalenessHours),
        installTimeoutMinutes: optional(args.installTimeoutMinutes),
      },
    };
    return yield* args.dryRun ? operations.validate(() => operations.previewUpdateEnvironment(input)) : operations.updateEnvironment(input);
  }))).pipe(Command.withDescription("Update environment configuration, name, multi-repo list, or buildSettings (--install-timeout-minutes, etc.).")),
  Command.make("delete", {
    name: optionalString("name"),
    id: optionalString("id"),
    confirm: Flag.boolean("confirm"),
  }, (args) => respond(operations.deleteEnvironment({
    name: optional(args.name),
    id: optional(args.id),
    confirm: args.confirm,
  }))).pipe(Command.withDescription("Permanently delete a saved Cloud Agent environment (requires --confirm).")),
  Command.make("history", {
    name: optionalString("name"),
    id: optionalString("id"),
    limit,
    cursor,
    ...pageFlags,
  }, (args) => respond(operations.listEnvironmentHistory(
    { name: optional(args.name), id: optional(args.id) },
    args.limit,
    optional(args.cursor),
    args,
  ))).pipe(Command.withDescription("List configuration change history for a saved environment.")),
  Command.make("builds", {
    name: optionalString("name"),
    id: optionalString("id"),
    cursor,
    ...pageFlags,
  }, (args) => respond(operations.listEnvironmentBuilds(
    { name: optional(args.name), id: optional(args.id) },
    optional(args.cursor),
    args,
  ))).pipe(Command.withDescription("List snapshot Builds for a saved environment.")),
  Command.make("rebuild", {
    name: optionalString("name"),
    id: optionalString("id"),
    draft: Flag.boolean("draft"),
    wait: Flag.boolean("wait"),
    timeout: waitTimeout,
    interval: waitInterval,
  }, (args) => respond(Effect.gen(function* () {
    const config = yield* loadUserConfig();
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* operations.rebuildEnvironment({
      name: optional(args.name),
      id: optional(args.id),
      draft: args.draft,
      wait: args.wait,
      timeoutSeconds: timeoutSeconds ?? config.wait?.timeoutSeconds ?? 900,
      intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
    });
  }))).pipe(Command.withDescription("Trigger a fresh snapshot Build for a saved environment (--name or --id) and optionally --wait.")),
  envSecretsCommand,
]));

const artifactBundleCommand = Command.make("bundle").pipe(
  Command.withDescription("Split large directories/files into uncompressed 90 MiB POSIX USTAR shards or pull & verify them in parallel."),
  Command.withSubcommands([
    Command.make("push", {
      src: Flag.string("src").pipe(Flag.withDescription("Local file or directory to package into uncompressed .tar.partNN shards.")),
      dest: Flag.string("dest").pipe(Flag.withDefault(DEFAULT_ARTIFACTS_DIR), Flag.withDescription("Destination artifact directory (or /opt/cursor/artifacts/<name>).")),
      name: optionalString("name").pipe(Flag.withDescription("Logical bundle name (<name>.tar.partNN.. + <name>.bundle.json).")),
      chunkMb: Flag.integer("chunk-mb").pipe(Flag.withDefault(DEFAULT_BUNDLE_CHUNK_MB), Flag.withDescription("Target uncompressed part size in MiB (default 90).")),
    }, (args) => respond(bundlePush({
      src: args.src,
      dest: args.dest,
      name: optional(args.name),
      chunkMb: args.chunkMb,
    }))).pipe(Command.withDescription("Package a directory or file into uncompressed .tar.partNN shards with an atomic Write-Ahead <name>.bundle.json manifest.")),
    Command.make("pull", {
      agentId: id,
      name: Flag.string("name").pipe(Flag.withDescription("Bundle name matching <name>.bundle.json in /opt/cursor/artifacts.")),
      dest: optionalString("dest").pipe(Flag.withDescription("Local directory where verified bundle contents will be extracted.")),
      out: optionalString("out").pipe(Flag.withDescription("Normalized alias for --dest.")),
      artifactPrefix: Flag.string("artifact-prefix").pipe(Flag.withDefault("artifacts"), Flag.withDescription("Provider artifact prefix (default: artifacts).")),
      concurrency: Flag.integer("concurrency").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_CONCURRENCY), Flag.withDescription("Parallel part downloads (1-8; default 3).")),
      maxBytes: Flag.integer("max-bytes").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_MAX_BYTES), Flag.withDescription("Maximum bytes per part (default 512 MiB; max 2 GiB).")),
      timeout: optionalString("timeout").pipe(Flag.withDescription(`Per-part download timeout (e.g. 15m, 900; default ${DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS}s).`)),
      retries: Flag.integer("retries").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_RETRIES), Flag.withDescription("Transient network/timeout retries per part (0-5; default 2).")),
    }, (args) => respond(Effect.gen(function* () {
      const dest = yield* operations.validate(() => resolveAlias([
        ["--dest", optional(args.dest)],
        ["--out", optional(args.out)],
      ]));
      if (!dest) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide --dest or --out for `artifacts bundle pull`." }));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      return yield* bundlePull({
        agentId: args.agentId,
        name: args.name,
        dest,
        artifactPrefix: args.artifactPrefix,
        concurrency: args.concurrency,
        maxBytes: args.maxBytes,
        timeoutSeconds: timeoutSeconds ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
        retries: args.retries,
      });
    }))).pipe(Command.withDescription("Concurrently pull, SHA-256 verify, and extract a sharded bundle with automatic .dl-* staging cleanup.")),
  ]),
);

const artifacts = Command.make("artifacts").pipe(Command.withSubcommands([
  Command.make("list", { agentId: id }, (args) => respond(operations.artifacts(args.agentId))),
  Command.make("url", { agentId: id, path: Flag.string("path") }, (args) => respond(operations.artifacts(args.agentId, args.path))),
  Command.make("download", {
    agentId: id,
    path: Flag.string("path"),
    output: optionalString("output"),
    out: optionalString("out").pipe(Flag.withDescription("Normalized alias for --output.")),
    dest: optionalString("dest").pipe(Flag.withDescription("Alias for --output.")),
    maxBytes: Flag.integer("max-bytes").pipe(Flag.withDefault(64 * 1024 * 1024)),
    timeout: optionalString("timeout").pipe(Flag.withDescription("Download timeout (e.g. 2m, 120; default 120s).")),
    sha256: optionalString("sha256"),
  }, args => respond(Effect.gen(function* () {
    const outputPath = yield* operations.validate(() => resolveAlias([
      ["--output", optional(args.output)],
      ["--out", optional(args.out)],
      ["--dest", optional(args.dest)],
    ]));
    if (!outputPath) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide --output, --out, or --dest for `artifacts download`." }));
    const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
    return yield* downloadArtifact(args.agentId, args.path, outputPath, {
      maxBytes: args.maxBytes,
      timeoutSeconds: timeoutSeconds ?? 120,
      expectedSha256: optional(args.sha256),
    });
  }))),
  artifactBundleCommand,
]));

const quotaCommand = Command.make("quota", {
  reset: Flag.boolean("reset").pipe(Flag.withDescription("Reset tripped low-cost quota bar circuit breaker(s) to healthy.")),
  bar: Flag.string("bar").pipe(Flag.withDefault("all"), Flag.withDescription("Target bar when used with --reset: bar1 | bar2 | all.")),
  trip: optionalString("trip").pipe(Flag.withDescription("Manually trip bar1 or bar2 circuit breaker for cooldown seconds.")),
  cooldown: optionalString("cooldown").pipe(Flag.withDescription("Cooldown duration when --trip is passed (e.g. 15m, 900; default 900s).")),
}, (args) => respond(Effect.gen(function* () {
  const quota = yield* QuotaStore;
  const tripTarget = optional(args.trip);
  const cooldownSeconds = yield* operations.validate(() => parseDur(args.cooldown, "--cooldown", 5, 86_400));
  yield* operations.validate(() => {
    assertInput(!(args.reset && tripTarget !== undefined), "Pass at most one of --reset or --trip.");
    assertInput(args.bar === "all" || args.bar === "bar1" || args.bar === "bar2", '--bar must be "bar1", "bar2", or "all".');
    if (tripTarget !== undefined) {
      assertInput(tripTarget === "bar1" || tripTarget === "bar2", '--trip must be "bar1" or "bar2".');
    }
  });
  if (args.reset) {
    return yield* quota.resetBars(args.bar as QuotaBarId | "all");
  }
  if (tripTarget !== undefined) {
    return yield* quota.tripBar({
      bar: tripTarget as QuotaBarId,
      errorCode: "manual_trip",
      cooldownSeconds,
    });
  }
  return yield* quota.inspect();
}))).pipe(
  Command.withDescription("Inspect or reset dual low-cost quota-bar circuit breakers and the shared 240/min, 4800/hr Cloud API token bucket."),
);

const statsCommand = Command.make("stats", {
  days: Flag.integer("days").pipe(Flag.withDefault(30)),
  remote: Flag.boolean("remote").pipe(Flag.withDescription("Also sample recent remote Agents from /v1/agents and aggregate /usage.")),
  limit: Flag.integer("limit").pipe(Flag.withDefault(20)),
}, (args) => respond(operations.stats({ days: args.days, remote: args.remote, limit: args.limit }))).pipe(
  Command.withDescription("Summarize local receipt token/cost telemetry and optional remote account usage."),
);

const jobIdArg = Argument.string("job-id").pipe(Argument.optional);
const jobListSubcommand = (subName: string) => Command.make(subName, {
  state: optionalString("state").pipe(Flag.withDescription("Filter by job state (submitted | running | paused_epoch | succeeded | failed | pulled | cancelled | archived).")),
  limit: Flag.integer("limit").pipe(Flag.withDefault(20)),
}, (args) => respond(jobOps.jobList({
  state: optional(args.state),
  limit: args.limit,
}))).pipe(Command.withDescription("List detached single-turn cloud batch jobs recorded in local SQLite state."));

const jobCommand = Command.make("job").pipe(
  Command.withDescription("Detached single-turn Exit-0 cloud batch runner with bounded epoch checkpointing and verified bundle pull."),
  Command.withSubcommands([
    Command.make("submit", {
      cmd: optionalString("cmd").pipe(Flag.withDescription("Deterministic POSIX/Bash command to execute inside the single-turn Exit-0 wrapper.")),
      command: optionalString("command").pipe(Flag.withDescription("Alias for --cmd.")),
      env: optionalString("env"),
      repo: optionalString("repo"),
      ref: optionalString("ref"),
      pr: optionalString("pr"),
      repos: optionalString("repos-file"),
      scratch: Flag.boolean("scratch"),
      tier: optionalString("tier").pipe(Flag.withDescription("Low-cost quota tier guard (default: cheap; never escalates to @worker).")),
      model: optionalString("model"),
      push: optionalString("push").pipe(Flag.withDescription("Local directory to stage into job workspace before executing --cmd.")),
      artifacts: optionalString("artifacts").pipe(Flag.withDescription(`Remote artifacts directory (default: ${DEFAULT_ARTIFACTS_DIR}).`)),
      bundleName: optionalString("bundle-name").pipe(Flag.withDescription("Logical bundle name when outputs are sharded into .tar.partNN.")),
      chunkMb: Flag.integer("chunk-mb").pipe(Flag.withDefault(DEFAULT_BUNDLE_CHUNK_MB), Flag.withDescription("Uncompressed shard ceiling in MiB (default: 90).")),
      drainAfter: optionalString("drain-after").pipe(Flag.withDescription("Bounded compute window before graceful checkpoint drain (e.g. 40m, 120s; default: 40m).")),
      maxEpochs: Flag.integer("max-epochs").pipe(Flag.withDefault(1), Flag.withDescription("Maximum supervisor-resumable epochs (default: 1).")),
      requestId: optionalString("request-id"),
      wait: Flag.boolean("wait").pipe(Flag.withDescription("Wait synchronously for the single-turn run to finish.")),
      timeout: waitTimeout,
      interval: waitInterval,
      dryRun: Flag.boolean("dry-run"),
      delegatePool: Flag.integer("delegate-pool").pipe(Flag.optional, Flag.withDescription("Mint a parent-lease-bound delegated pool capability allowing up to <N> (1-32) child VMs with zero CURSOR_API_KEY.")),
      delegateEnvs: optionalString("delegate-envs").pipe(Flag.withDescription("Comma-separated allowed environments for --delegate-pool (defaults to target --env).")),
      delegateEndpoint: optionalString("delegate-endpoint").pipe(Flag.withDescription("Control-plane SSH endpoint (ssh://user@host) for --delegate-pool (defaults to CURSOR_USE_POOL_ENDPOINT or auto-detected Tailscale host).")),
    }, (args) => respond(Effect.gen(function* () {
      const cmdStr = yield* operations.validate(() => resolveAlias([
        ["--cmd", optional(args.cmd)],
        ["--command", optional(args.command)],
      ]));
      if (!cmdStr) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide --cmd or --command for `job submit`." }));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      const repos = yield* readJson(args.repos, Schema.Array(Schema.Struct({
        url: Schema.String,
        startingRef: Schema.optional(Schema.String),
        prUrl: Schema.optional(Schema.String),
      })));
      return yield* jobOps.jobSubmit({
        command: cmdStr,
        env: optional(args.env),
        repo: optional(args.repo),
        ref: optional(args.ref),
        pr: optional(args.pr),
        repos,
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
        timeoutSeconds,
        intervalSeconds: optional(args.interval),
        dryRun: args.dryRun,
        delegatePool: optional(args.delegatePool),
        delegateEnvs: optional(args.delegateEnvs),
        delegateEndpoint: optional(args.delegateEndpoint),
      });
    }))).pipe(Command.withDescription("Submit a detached single-turn Exit-0 cloud batch job without autonomous self-chaining.")),
    Command.make("status", {
      positionalJobId: jobIdArg,
      jobId: optionalString("job-id"),
      requestId: optionalString("request-id"),
      noRefresh: Flag.boolean("no-refresh").pipe(Flag.withDescription("Read cached local job state without polling remote API.")),
    }, (args) => respond(jobOps.jobStatus({
      jobId: optional(args.jobId) ?? optional(args.positionalJobId),
      requestId: optional(args.requestId),
      refresh: !args.noRefresh,
    }))).pipe(Command.withDescription("Inspect job state and restore true deterministic exitCode from job_result.json.")),
    Command.make("resume", {
      positionalJobId: jobIdArg,
      jobId: optionalString("job-id"),
      requestId: optionalString("request-id"),
      maxEpochs: Flag.integer("max-epochs").pipe(Flag.optional, Flag.withDescription("Authorize additional epoch ceiling (1-64).")),
      drainAfter: optionalString("drain-after"),
      wait: Flag.boolean("wait"),
      timeout: waitTimeout,
      interval: waitInterval,
      dryRun: Flag.boolean("dry-run"),
    }, (args) => respond(Effect.gen(function* () {
      const idVal = optional(args.jobId) ?? optional(args.positionalJobId);
      if (!idVal) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide <jobId> or --job-id for `job resume`." }));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      return yield* jobOps.jobResume({
        jobId: idVal,
        requestId: optional(args.requestId),
        maxEpochs: optional(args.maxEpochs),
        drainAfter: optional(args.drainAfter),
        wait: args.wait,
        timeoutSeconds,
        intervalSeconds: optional(args.interval),
        dryRun: args.dryRun,
      });
    }))).pipe(Command.withDescription("Supervisor-driven epoch continuation on the same agentId (with macOS tmpfs re-hydration).")),
    Command.make("pull", {
      positionalJobId: jobIdArg,
      jobId: optionalString("job-id"),
      out: optionalString("out").pipe(Flag.withDescription("Local destination directory for job outputs and logs.")),
      dest: optionalString("dest").pipe(Flag.withDescription("Alias for --out.")),
      concurrency: Flag.integer("concurrency").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_CONCURRENCY)),
      maxBytes: Flag.integer("max-bytes").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_MAX_BYTES)),
      timeout: optionalString("timeout").pipe(Flag.withDescription(`Per-part download timeout (e.g. 15m, 900; default ${DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS}s).`)),
      retries: Flag.integer("retries").pipe(Flag.withDefault(DEFAULT_BUNDLE_PULL_RETRIES)),
      archive: Flag.boolean("archive").pipe(Flag.withDescription("Archive the Cloud Agent only after verified SHA-256 artifact pull.")),
    }, (args) => respond(Effect.gen(function* () {
      const outDir = yield* operations.validate(() => resolveAlias([
        ["--out", optional(args.out)],
        ["--dest", optional(args.dest)],
      ]));
      if (!outDir) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Provide --out <dir> for `job pull`." }));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      return yield* jobOps.jobPull({
        jobId: optional(args.jobId) ?? optional(args.positionalJobId),
        outDir,
        concurrency: args.concurrency,
        maxBytes: args.maxBytes,
        timeoutSeconds: timeoutSeconds ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
        retries: args.retries,
        archive: args.archive,
      });
    }))).pipe(Command.withDescription("Pull job_result.json, run.log, and verified .tar.partNN bundles into a local directory.")),
    jobListSubcommand("ls"),
    jobListSubcommand("list"),
    Command.make("cancel", {
      positionalJobId: jobIdArg,
      jobId: optionalString("job-id"),
      archive: Flag.boolean("archive"),
    }, (args) => respond(jobOps.jobCancel({
      jobId: optional(args.jobId) ?? optional(args.positionalJobId),
      archive: args.archive,
    }))).pipe(Command.withDescription("Cancel an active detached job run and optionally archive the agent.")),
  ]),
);

const poolStatusSubcommand = (subName: string) => Command.make(subName, {
  env: optionalString("env"),
  state: optionalString("state").pipe(Flag.withDescription("Filter by slot state (HOT_IDLE | IDLE_WARM | LEASED | FROZEN | ARCHIVED | DEAD).")),
  ownerId: optionalString("owner-id"),
  noSync: Flag.boolean("no-sync").pipe(Flag.withDescription("Inspect local SQLite pool ledger without probing live Tailscale peers.")),
}, (args) => respond(poolOps.poolStatus({
  env: optional(args.env),
  state: optional(args.state),
  ownerId: optional(args.ownerId),
  syncLive: !args.noSync,
}))).pipe(Command.withDescription("Inspect warm-pool slot states, active leases, and cooperative preemption flags."));

const poolCommand = Command.make("pool").pipe(
  Command.withDescription("Manage multi-platform warm Cloud VM pools, Slot-0 self-compute guards, and keyless data-plane descriptors."),
  Command.withSubcommands([
    Command.make("acquire", {
      env: Flag.string("env").pipe(Flag.withDescription("Target saved Cloud Agent environment name (e.g. my-linux-env, my-macos-env, my-windows-env).")),
      min: Flag.integer("min").pipe(Flag.withDefault(1), Flag.withDescription("Minimum required compute slots (1-50; default 1).")),
      max: Flag.integer("max").pipe(Flag.optional, Flag.withDescription("Maximum elastic compute slots (defaults to --min).")),
      keepWarm: optionalString("keep-warm").pipe(Flag.withDescription("Warm retention window after release (e.g. 15m, 900s; default 15m).")),
      ttl: optionalString("ttl").pipe(Flag.withDescription("Pool lease TTL (e.g. 30m, 1800; default 1800s).")),
      tier: optionalString("tier").pipe(Flag.withDescription("Low-cost quota tier guard (default: cheap; never escalates to @worker).")),
      includeSelf: Flag.boolean("include-self").pipe(Flag.withDescription("Inside a Cloud VM, register current sandbox as Slot 0 (exempt from self-lock and --archive).")),
      allowHostSlot0: Flag.boolean("allow-host-slot-0").pipe(Flag.withDescription("Allow Slot-0 registration even on a non-cloud host.")),
      ownerId: optionalString("owner-id").pipe(Flag.withDescription("Caller lease owner identifier.")),
      priority: optionalString("priority").pipe(Flag.withDescription("Lease priority: high | normal | eco (default: normal).")),
      maxActiveVms: Flag.integer("max-active-vms").pipe(Flag.withDefault(poolOps.DEFAULT_POOL_MAX_ACTIVE_VMS), Flag.withDescription("Global active pool VM ceiling (default 24).")),
      keepSimulator: Flag.boolean("keep-simulator").pipe(Flag.withDescription("Pass MACOS_KEEP_SIMULATOR=1 during macOS wake self-healing.")),
      requestId: optionalString("request-id"),
      exportDescriptor: Flag.boolean("export-descriptor").pipe(Flag.withDescription("Include single-slot keyless descriptor at top level.")),
      descriptorOut: optionalString("descriptor-out").pipe(Flag.withDescription("Write verified zero-key slot descriptor(s) atomically (0600) to file.")),
      format: Flag.string("format").pipe(Flag.withDefault("json"), Flag.withDescription("Output format: json (default) or ndjson lifecycle events.")),
      verbose: Flag.boolean("verbose").pipe(Flag.withDescription("Include full lifecycle events[] array in JSON output (omitted by default to save tokens).")),
      dryRun: Flag.boolean("dry-run"),
      delegatePool: Flag.integer("delegate-pool").pipe(Flag.optional, Flag.withDescription("Mint a parent-lease-bound delegated pool capability allowing up to <N> (1-32) child VMs with zero CURSOR_API_KEY.")),
      delegateEnvs: optionalString("delegate-envs").pipe(Flag.withDescription("Comma-separated allowed environments for --delegate-pool (defaults to target --env).")),
      delegateEndpoint: optionalString("delegate-endpoint").pipe(Flag.withDescription("Control-plane SSH endpoint (ssh://user@host) for --delegate-pool (defaults to CURSOR_USE_POOL_ENDPOINT or auto-detected Tailscale host).")),
      noAutoPin: Flag.boolean("no-auto-pin").pipe(Flag.withDescription("Do not automatically pin the master VM when --delegate-pool is set.")),
      maxHours: Flag.integer("max-hours").pipe(Flag.optional, Flag.withDescription("Auto-pin keep-alive window in hours when --delegate-pool is set (1-720; default 48).")),
      rolloverAfter: optionalString("rollover-after").pipe(Flag.withDescription("Auto-pin rollover threshold (e.g. 23h30m, 60s; 60-85800s).")),
      callerKeyLabel: optionalString("caller-key-label").pipe(Flag.withDescription("Stable label for ephemeral caller-key rotation on the delegated master.")),
      callerKeyTtl: optionalString("caller-key-ttl").pipe(Flag.withDescription("Ephemeral caller-key lifetime (e.g. 24h; minimum 60s).")),
      callerKeyHelper: optionalString("caller-key-helper").pipe(Flag.withDescription("Executable that implements `mint` and `revoke` for ephemeral caller keys.")),
    }, (args) => Effect.gen(function* () {
      yield* operations.validate(() => {
        assertInput(args.format === "json" || args.format === "ndjson", '--format must be "json" or "ndjson".');
      });
      const ttlSeconds = yield* operations.validate(() => parseDur(args.ttl, "--ttl", 60, 86_400));
      const rolloverAfterSeconds = yield* operations.validate(() => parseDur(args.rolloverAfter, "--rollover-after", 60, 85_800));
      const callerKeyTtlSeconds = yield* operations.validate(() => parseDur(args.callerKeyTtl, "--caller-key-ttl", 60, 86_400 * 30));
      const res = yield* poolOps.poolAcquire({
        env: args.env,
        min: args.min,
        max: optional(args.max),
        keepWarm: optional(args.keepWarm),
        ttlSeconds,
        tier: optional(args.tier),
        includeSelf: args.includeSelf,
        allowHostSlot0: args.allowHostSlot0,
        ownerId: optional(args.ownerId),
        priority: optional(args.priority) as poolOps.PoolPriority | undefined,
        maxActiveVms: args.maxActiveVms,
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
        rolloverAfterSeconds,
        callerKeyLabel: optional(args.callerKeyLabel),
        callerKeyTtlSeconds,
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
    })).pipe(Command.withDescription("Acquire warm or elastic Cloud VM pool slots and emit zero-key descriptors.")),
    Command.make("release", {
      positionalSelector: Argument.string("selector").pipe(Argument.optional),
      slotId: optionalString("slot-id"),
      agentId: optionalString("agent-id"),
      ownerId: optionalString("owner-id"),
      keepWarm: optionalString("keep-warm").pipe(Flag.withDescription("Warm retention window override (e.g. 15m, 0; defaults to each lease's saved keep-warm setting).")),
      archive: Flag.boolean("archive").pipe(Flag.withDescription("Archive leased Cloud VMs instead of returning to warm pool (Slot 0 is always protected).")),
      saveBundle: optionalString("save-bundle").pipe(Flag.withDescription("Save git bundles + uncommitted tarballs of dirty/unpushed repos locally before teardown.")),
      savePatch: optionalString("save-patch").pipe(Flag.withDescription("Save git diff patches + uncommitted tarballs of dirty repos locally before teardown.")),
      allowDirty: Flag.boolean("allow-dirty").pipe(Flag.withDescription("Proceed with VM teardown even if dirty/unpushed git worktrees are detected.")),
    }, (args) => respond(Effect.gen(function* () {
      const pos = optional(args.positionalSelector);
      const expSlotId = optional(args.slotId);
      const expAgentId = optional(args.agentId);
      const expOwnerId = optional(args.ownerId);
      yield* operations.validate(() => {
        assertInput(
          !(pos !== undefined && (expSlotId !== undefined || expAgentId !== undefined || expOwnerId !== undefined)),
          "Do not combine a positional selector with explicit --slot-id, --agent-id, or --owner-id flags.",
        );
      });
      const slotId = expSlotId ?? (pos?.startsWith("slot-") ? pos : undefined);
      const agentId = expAgentId ?? (pos?.startsWith("bc-") ? pos : undefined);
      const ownerId = expOwnerId ?? (pos && !pos.startsWith("slot-") && !pos.startsWith("bc-") ? pos : undefined);
      return yield* poolOps.poolRelease({
        slotId,
        agentId,
        ownerId,
        keepWarm: optional(args.keepWarm),
        archive: args.archive,
        saveBundleDir: optional(args.saveBundle),
        savePatchDir: optional(args.savePatch),
        allowDirty: args.allowDirty,
      });
    }))).pipe(Command.withDescription("Release pool lease(s) back to HOT_IDLE/IDLE_WARM or optionally archive.")),
    poolStatusSubcommand("status"),
    poolStatusSubcommand("ls"),
    Command.make("renew", {
      slotId: optionalString("slot-id"),
      agentId: optionalString("agent-id"),
      ownerId: optionalString("owner-id"),
      leaseId: optionalString("lease-id"),
      ttl: optionalString("ttl").pipe(Flag.withDescription("Renewed lease TTL (60-86400s; default 1800s), clamped to the 24h run ceiling.")),
      recommendRolloverAfter: optionalString("recommend-rollover-after").pipe(Flag.withDescription("Run-age threshold for rolloverRecommended (default 22h / 79200s).")),
    }, (args) => respond(Effect.gen(function* () {
      const ttlSeconds = yield* operations.validate(() => parseDur(args.ttl, "--ttl", 60, 86_400));
      const recommendRolloverAfterSeconds = yield* operations.validate(() => parseDur(args.recommendRolloverAfter, "--recommend-rollover-after", 60, 86_400));
      return yield* poolOps.poolRenew({
        slotId: optional(args.slotId),
        agentId: optional(args.agentId),
        ownerId: optional(args.ownerId),
        leaseId: optional(args.leaseId),
        ttlSeconds,
        recommendRolloverAfterSeconds,
      });
    }))).pipe(Command.withDescription("Renew a child pool lease at 0 LLM tokens and report whether a 22h rollover is recommended.")),
    Command.make("heartbeat", {
      pid: Flag.integer("pid").pipe(Flag.optional, Flag.withDescription("Workload PID whose liveness this heartbeat represents.")),
    }, (args) => respond(poolOps.poolHeartbeat({
      pid: optional(args.pid),
    }))).pipe(Command.withDescription("Record a delegated liveness heartbeat and slide the parent delegation TTL.")),
    Command.make("complete", {
      pid: Flag.integer("pid").pipe(Flag.optional, Flag.withDescription("Workload PID that exited; triggers cascade reap when watched.")),
    }, (args) => respond(poolOps.poolComplete({
      pid: optional(args.pid),
    }))).pipe(Command.withDescription("Mark a watched workload complete, cascade-reap its child leases, and unpin the parent.")),
    Command.make("serve", {
      bridgeHost: optionalString("bridge-host").pipe(Flag.withDescription("Internal: target parent VM host for reverse loopback RPC bridge.")),
      bridgeUser: optionalString("bridge-user").pipe(Flag.withDescription("Internal: SSH user on parent VM for reverse loopback RPC bridge.")),
      delegationId: optionalString("delegation-id").pipe(Flag.withDescription("Internal: delegation ID monitored by reverse loopback RPC bridge.")),
      stateDir: optionalString("state-dir").pipe(Flag.withDescription("Internal: state directory override for pool serve.")),
      readyFile: optionalString("ready-file").pipe(Flag.withDescription("Internal: atomic readiness metadata file path.")),
    }, (args) => poolOps.poolServe({
      stateDir: optional(args.stateDir),
      bridgeHost: optional(args.bridgeHost),
      bridgeUser: optional(args.bridgeUser),
      delegationId: optional(args.delegationId),
      readyFile: optional(args.readyFile),
    })).pipe(
      Command.withDescription("Run the bounded stdio JSON-RPC server (cursor-use.pool.rpc.v1) for delegated zero-key pool clients."),
    ),
  ]),
);

const vmLabelFlag = Flag.string("label").pipe(
  Flag.atLeast(0),
  Flag.withDescription("Persistent VM metadata label key=value (repeatable or comma-separated)."),
);
const vmSelectorFlags = {
  name: optionalString("name").pipe(Flag.withDescription("Persistent VM name stored in ~/.cursor-use-vm.json across thaws and IP changes.")),
  agentId: optionalString("agent-id").pipe(Flag.withDescription("Target Cloud Agent ID (bc-...). Omit to auto-select the sole online tagged VM.")),
  requestId: optionalString("request-id").pipe(Flag.withDescription("Resolve target VM by request receipt ID across local state or live Tailnet tags.")),
  sshUser: optionalString("ssh-user").pipe(Flag.withDescription("SSH POSIX user override (defaults to VM identity, config vm.sshUsers/sshUser, or ubuntu/lume).")),
  tailscaleTag: optionalString("tailscale-tag").pipe(Flag.withDescription("Tailscale peer tag for zero-ID cross-machine discovery (e.g. tag:cursor-cloud).")),
};

const vmClusterCommand = Command.make("cluster").pipe(
  Command.withDescription("Provision, fan-out execute, and tear down multi-VM named Tailscale clusters."),
  Command.withSubcommands([
    Command.make("up", {
      prefix: Flag.string("prefix").pipe(Flag.withDescription("Shard VM name prefix (<prefix>-01 .. <prefix>-NN) and automatic cluster=<prefix> label.")),
      count: Flag.integer("count").pipe(Flag.withDescription("Target number of cluster shards to launch or reuse (1-50).")),
      env: optionalString("env"),
      repo: optionalString("repo"),
      ref: optionalString("ref"),
      pr: optionalString("pr"),
      scratch: Flag.boolean("scratch"),
      repos: optionalString("repos-file"),
      model: optionalString("model"),
      tier: optionalString("tier").pipe(Flag.withDescription("Low-cost quota tier guard (cheap | tiny | auto).")),
      modelParams: optionalString("model-params-file"),
      label: vmLabelFlag,
      autoPr: Flag.boolean("auto-pr"),
      pushToRef: Flag.boolean("push-to-ref"),
      skipReviewerRequest: Flag.boolean("skip-reviewer-request"),
      requestId: optionalString("request-id").pipe(Flag.withDescription("Optional request ID prefix (<request-id>-01 .. <request-id>-NN) for idempotent replay.")),
      ttl: optionalString("ttl").pipe(Flag.withDescription("Warm lease TTL (e.g. 1h, 3600; 60-86400s; default 3600s).")),
      timeout: waitTimeout,
      concurrency: Flag.integer("concurrency").pipe(Flag.optional, Flag.withDescription("Max concurrent VM cold-boots (1-16; default 5).")),
      allowPartial: Flag.boolean("allow-partial").pipe(Flag.withDescription("Succeed with available ready shards when account concurrency/quota ceiling is reached.")),
      pin: Flag.boolean("pin").pipe(Flag.withDescription("Automatically pin all ready shards with staggered 23.5h rollover jitter.")),
      maxHours: Flag.integer("max-hours").pipe(Flag.optional, Flag.withDescription("Maximum autonomous keep-alive window in hours when --pin is set (1-720; default 72).")),
      rolloverAfter: optionalString("rollover-after").pipe(Flag.withDescription("Base run epoch rollover threshold when --pin is set (e.g. 23h30m, 84600; 60-85800s).")),
      rolloverJitter: Flag.integer("rollover-jitter").pipe(Flag.optional, Flag.withDescription("Max deterministic per-agent rollover jitter window in seconds when --pin is set (0-7200; default 2700).")),
      sshUser: vmSelectorFlags.sshUser,
      tailscaleTag: vmSelectorFlags.tailscaleTag,
      dryRun: Flag.boolean("dry-run"),
    }, (args) => respond(Effect.gen(function* () {
      const ttlSeconds = yield* operations.validate(() => parseDur(args.ttl, "--ttl", 60, 86_400));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      const rolloverAfterSeconds = yield* operations.validate(() => parseDur(args.rolloverAfter, "--rollover-after", 60, 85_800));
      const modelParams = yield* readJson(args.modelParams, Schema.Array(ModelParam));
      const repos = yield* readJson(args.repos, Schema.Array(Schema.Struct({
        url: Schema.String,
        startingRef: Schema.optional(Schema.String),
        prUrl: Schema.optional(Schema.String),
      })));
      return yield* vmClusterOps.vmClusterUp({
        prefix: args.prefix,
        count: args.count,
        env: optional(args.env),
        repo: optional(args.repo),
        ref: optional(args.ref),
        pr: optional(args.pr),
        scratch: args.scratch,
        repos,
        model: optional(args.model),
        tier: optional(args.tier),
        modelParams,
        labels: args.label,
        autoPr: args.autoPr,
        pushToRef: args.pushToRef,
        skipReviewerRequest: args.skipReviewerRequest,
        requestIdPrefix: optional(args.requestId),
        ttlSeconds,
        timeoutSeconds,
        concurrency: optional(args.concurrency),
        allowPartial: args.allowPartial,
        pin: args.pin,
        maxHours: optional(args.maxHours),
        rolloverAfterSeconds,
        rolloverJitterSeconds: optional(args.rolloverJitter),
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
        dryRun: args.dryRun,
      });
    }))).pipe(Command.withDescription("Provision a multi-VM named cluster (<prefix>-01..NN) with bounded concurrency and optional --allow-partial ceiling discovery.")),
    Command.make("exec", {
      prefix: optionalString("prefix").pipe(Flag.withDescription("Target cluster prefix (<prefix>-* or label cluster=<prefix>).")),
      label: vmLabelFlag,
      command: optionalString("command").pipe(Flag.withDescription("Shell command string to run via bash -lc across all matched shards.")),
      cmd: optionalString("cmd").pipe(Flag.withDescription("Normalized alias for --command.")),
      cwd: optionalString("cwd").pipe(Flag.withDescription("Remote working directory before running the command.")),
      timeout: waitTimeout,
      concurrency: Flag.integer("concurrency").pipe(Flag.optional, Flag.withDescription("Max concurrent SSH executions (1-32; default 8).")),
      allowNonZero: Flag.boolean("allow-non-zero").pipe(Flag.withDescription("Return ok:true even when one or more shards exit non-zero.")),
      stdin: Flag.boolean("stdin").pipe(Flag.withDescription("Pipe local standard input (up to 16 MiB) to every matched shard over SSH.")),
      stdinFile: optionalString("stdin-file").pipe(Flag.withDescription("Pipe a local regular file (up to 16 MiB) to every matched shard over SSH.")),
      sshUser: vmSelectorFlags.sshUser,
      tailscaleTag: vmSelectorFlags.tailscaleTag,
      argv: Argument.string("argv").pipe(Argument.variadic()),
    }, (args) => respond(Effect.gen(function* () {
      const command = yield* operations.validate(() => resolveAlias([
        ["--command", optional(args.command)],
        ["--cmd", optional(args.cmd)],
      ]));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      return yield* vmClusterOps.vmClusterExec({
        prefix: optional(args.prefix),
        labels: args.label,
        command,
        argv: args.argv,
        cwd: optional(args.cwd),
        timeoutSeconds,
        concurrency: optional(args.concurrency),
        allowNonZero: args.allowNonZero,
        stdin: args.stdin,
        stdinFile: optional(args.stdinFile),
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
      });
    }))).pipe(Command.withDescription("Fan-out execute a command across all cluster shards at 0 LLM tokens with CURSOR_VM_SHARD_* and CURSOR_VM_PEERS injected.")),
    Command.make("down", {
      prefix: optionalString("prefix").pipe(Flag.withDescription("Target cluster prefix (<prefix>-* or label cluster=<prefix>).")),
      label: vmLabelFlag,
      archive: Flag.boolean("archive").pipe(Flag.withDescription("Soft-archive all matched Cloud Agents and unpin them after releasing leases.")),
      saveBundle: optionalString("save-bundle").pipe(Flag.withDescription("Save git bundles + uncommitted tarballs of dirty/unpushed repos locally before teardown.")),
      savePatch: optionalString("save-patch").pipe(Flag.withDescription("Save git diff patches + uncommitted tarballs of dirty repos locally before teardown.")),
      allowDirty: Flag.boolean("allow-dirty").pipe(Flag.withDescription("Proceed with cluster teardown even if dirty/unpushed git worktrees are detected.")),
      concurrency: Flag.integer("concurrency").pipe(Flag.optional, Flag.withDescription("Max concurrent VM teardowns (1-16; default 6).")),
      waitTimeout: optionalString("wait-timeout").pipe(Flag.withDescription("Duration to wait per shard for terminal run status (e.g. 35s, 2m; default 35s).")),
      allowPartial: Flag.boolean("allow-partial").pipe(Flag.withDescription("Return ok:true even if individual shards fail to release.")),
      sshUser: vmSelectorFlags.sshUser,
      tailscaleTag: vmSelectorFlags.tailscaleTag,
    }, (args) => respond(Effect.gen(function* () {
      const waitTimeoutSeconds = yield* operations.validate(() => parseDur(args.waitTimeout, "--wait-timeout", 1, 3600));
      return yield* vmClusterOps.vmClusterDown({
        prefix: optional(args.prefix),
        labels: args.label,
        archive: args.archive,
        saveBundleDir: optional(args.saveBundle),
        savePatchDir: optional(args.savePatch),
        allowDirty: args.allowDirty,
        concurrency: optional(args.concurrency),
        waitTimeoutSeconds,
        allowPartial: args.allowPartial,
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
      });
    }))).pipe(Command.withDescription("Release leases, unpin, and optionally soft-archive all shards of a multi-VM cluster in parallel.")),
  ]),
);

const vmCommand = Command.make("vm").pipe(
  Command.withDescription("Manage lease-locked warm Cloud VMs and zero-token Tailscale SSH execution/sync."),
  Command.withSubcommands([
    vmClusterCommand,
    Command.make("up", {
      env: optionalString("env"),
      repo: optionalString("repo"),
      ref: optionalString("ref"),
      pr: optionalString("pr"),
      scratch: Flag.boolean("scratch"),
      repos: optionalString("repos-file"),
      model: optionalString("model"),
      tier: optionalString("tier").pipe(Flag.withDescription("Low-cost quota tier guard (cheap | tiny | auto).")),
      modelParams: optionalString("model-params-file"),
      label: vmLabelFlag,
      autoPr: Flag.boolean("auto-pr"),
      pushToRef: Flag.boolean("push-to-ref"),
      skipReviewerRequest: Flag.boolean("skip-reviewer-request"),
      ...vmSelectorFlags,
      ttl: optionalString("ttl").pipe(Flag.withDescription("Warm lease TTL (e.g. 30m, 1800; 60-86400s; default 1800s).")),
      timeout: waitTimeout,
      verifyAgent: Flag.boolean("verify-agent").pipe(Flag.withDescription("Verify authoritative Cloud Agent run liveness via API before SSH hot-extension.")),
      dryRun: Flag.boolean("dry-run"),
      delegatePool: Flag.integer("delegate-pool").pipe(Flag.optional, Flag.withDescription("Mint a parent-lease-bound delegated pool capability allowing up to <N> (1-32) child VMs with zero CURSOR_API_KEY.")),
      delegateEnvs: optionalString("delegate-envs").pipe(Flag.withDescription("Comma-separated allowed environments for --delegate-pool (defaults to target --env).")),
      delegateEndpoint: optionalString("delegate-endpoint").pipe(Flag.withDescription("Control-plane SSH endpoint (ssh://user@host) for --delegate-pool (defaults to CURSOR_USE_POOL_ENDPOINT or auto-detected Tailscale host).")),
      noAutoPin: Flag.boolean("no-auto-pin").pipe(Flag.withDescription("Do not automatically pin the master VM when --delegate-pool is set.")),
      maxHours: Flag.integer("max-hours").pipe(Flag.optional, Flag.withDescription("Auto-pin keep-alive window in hours when --delegate-pool is set (1-720; default 48).")),
      rolloverAfter: optionalString("rollover-after").pipe(Flag.withDescription("Auto-pin rollover threshold (e.g. 23h30m or 60s; 60-85800s).")),
      delegateHardTtl: optionalString("delegate-hard-ttl").pipe(Flag.withDescription("Delegated pool hard cap (minimum 60s; default 24h). Rollover extends by this same duration.")),
      callerKeyLabel: optionalString("caller-key-label").pipe(Flag.withDescription("Stable label for ephemeral caller-key rotation on the delegated master.")),
      callerKeyTtl: optionalString("caller-key-ttl").pipe(Flag.withDescription("Ephemeral caller-key lifetime (minimum 60s).")),
      callerKeyHelper: optionalString("caller-key-helper").pipe(Flag.withDescription("Executable that implements mint and revoke for ephemeral caller keys.")),
    }, (args) => respond(Effect.gen(function* () {
      const ttlSeconds = yield* operations.validate(() => parseDur(args.ttl, "--ttl", 60, 86_400));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      const rolloverAfterSeconds = yield* operations.validate(() => parseDur(args.rolloverAfter, "--rollover-after", 60, 85_800));
      const delegateHardTtlSeconds = yield* operations.validate(() => parseDur(args.delegateHardTtl, "--delegate-hard-ttl", 60, 86_400 * 30));
      const callerKeyTtlSeconds = yield* operations.validate(() => parseDur(args.callerKeyTtl, "--caller-key-ttl", 60, 86_400 * 30));
      const modelParams = yield* readJson(args.modelParams, Schema.Array(ModelParam));
      const repos = yield* readJson(args.repos, Schema.Array(Schema.Struct({
        url: Schema.String,
        startingRef: Schema.optional(Schema.String),
        prUrl: Schema.optional(Schema.String),
      })));
      return yield* vmOps.vmUp({
        env: optional(args.env),
        repo: optional(args.repo),
        ref: optional(args.ref),
        pr: optional(args.pr),
        scratch: args.scratch,
        repos,
        model: optional(args.model),
        tier: optional(args.tier),
        modelParams,
        name: optional(args.name),
        labels: args.label,
        autoPr: args.autoPr,
        pushToRef: args.pushToRef,
        skipReviewerRequest: args.skipReviewerRequest,
        agentId: optional(args.agentId),
        requestId: optional(args.requestId),
        ttlSeconds,
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
        timeoutSeconds,
        verifyAgent: args.verifyAgent,
        dryRun: args.dryRun,
        delegatePool: optional(args.delegatePool),
        delegateEnvs: optional(args.delegateEnvs),
        delegateEndpoint: optional(args.delegateEndpoint),
        noAutoPin: args.noAutoPin,
        maxHours: optional(args.maxHours),
        rolloverAfterSeconds,
        delegateHardTtlSeconds,
        callerKeyLabel: optional(args.callerKeyLabel),
        callerKeyTtlSeconds,
        callerKeyHelper: optional(args.callerKeyHelper),
      });
    }))).pipe(Command.withDescription("Launch, wake, or 0-token hot-extend a lease-locked Cloud VM against the 15m Firecracker freeze.")),
    Command.make("list", {
      tailscaleTag: vmSelectorFlags.tailscaleTag,
      sshUser: vmSelectorFlags.sshUser,
      all: Flag.boolean("all").pipe(Flag.withDescription("Include offline tagged peers as well as online VMs.")),
      name: vmSelectorFlags.name,
      label: vmLabelFlag,
      concurrency: Flag.integer("concurrency").pipe(Flag.optional, Flag.withDescription("Max concurrent SSH discovery probes (1-32; default 12).")),
    }, (args) => respond(vmOps.listVms({
      name: optional(args.name),
      labels: args.label,
      tailscaleTag: optional(args.tailscaleTag),
      sshUser: optional(args.sshUser),
      all: args.all,
      concurrency: optional(args.concurrency),
    }))).pipe(Command.withDescription("Discover online Cloud VMs across machines via Tailscale tags and inspect live remaining lease TTLs.")),
    Command.make("exec", {
      ...vmSelectorFlags,
      command: optionalString("command").pipe(Flag.withDescription("Shell command string to run via bash -lc on the VM.")),
      cmd: optionalString("cmd").pipe(Flag.withDescription("Normalized alias for --command.")),
      cwd: optionalString("cwd").pipe(Flag.withDescription("Remote working directory before running the command.")),
      timeout: waitTimeout,
      raw: Flag.boolean("raw").pipe(Flag.withDescription("Mirror remote stdout/stderr live while executing.")),
      allowNonZero: Flag.boolean("allow-non-zero").pipe(Flag.withDescription("Return ok:true even when remote exitCode is non-zero.")),
      release: Flag.boolean("release").pipe(Flag.withDescription("Release the VM lease immediately after this command exits.")),
      stdin: Flag.boolean("stdin").pipe(Flag.withDescription("Pipe local standard input (up to 16 MiB) into the remote SSH command.")),
      stdinFile: optionalString("stdin-file").pipe(Flag.withDescription("Pipe a local regular file (up to 16 MiB) into the remote SSH command.")),
      detach: Flag.boolean("detach").pipe(Flag.withDescription("Launch the remote command in a detached background session (closes SSH FDs and returns remotePid immediately).")),
      logFile: optionalString("log-file").pipe(Flag.withDescription("Remote file path to append stdout/stderr when --detach is passed (defaults to /dev/null).")),
      argv: Argument.string("argv").pipe(Argument.variadic()),
    }, (args) => respond(Effect.gen(function* () {
      const command = yield* operations.validate(() => resolveAlias([
        ["--command", optional(args.command)],
        ["--cmd", optional(args.cmd)],
      ]));
      const timeoutSeconds = yield* operations.validate(() => parseDur(args.timeout, "--timeout", 1, 86_400));
      return yield* vmOps.vmExec({
        name: optional(args.name),
        agentId: optional(args.agentId),
        requestId: optional(args.requestId),
        command,
        argv: args.argv,
        cwd: optional(args.cwd),
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
        timeoutSeconds,
        raw: args.raw,
        allowNonZero: args.allowNonZero,
        release: args.release,
        stdin: args.stdin,
        stdinFile: optional(args.stdinFile),
        detach: args.detach,
        logFile: optional(args.logFile),
      });
    }))).pipe(Command.withDescription("Run a command over Tailscale SSH at 0 LLM tokens with automatic sliding-lease renewal.")),
    Command.make("push", {
      ...vmSelectorFlags,
      delete: Flag.boolean("delete").pipe(Flag.withDescription("Delete extraneous files on destination when using rsync.")),
      retries: Flag.integer("retries").pipe(Flag.optional, Flag.withDescription("Max transient transfer retries on rsync/scp disconnect (0-5; default 2).")),
      source: Argument.string("local"),
      destination: Argument.string("remote"),
    }, (args) => respond(vmOps.vmSync({
      direction: "push",
      source: args.source,
      destination: args.destination,
      name: optional(args.name),
      agentId: optional(args.agentId),
      requestId: optional(args.requestId),
      sshUser: optional(args.sshUser),
      tailscaleTag: optional(args.tailscaleTag),
      deleteExtraneous: args.delete,
      maxRetries: optional(args.retries),
    }))).pipe(Command.withDescription("Sync local file or directory to Cloud VM (rsync with automatic scp fallback).")),
    Command.make("pull", {
      ...vmSelectorFlags,
      delete: Flag.boolean("delete").pipe(Flag.withDescription("Delete extraneous files on destination when using rsync.")),
      retries: Flag.integer("retries").pipe(Flag.optional, Flag.withDescription("Max transient transfer retries on rsync/scp disconnect (0-5; default 2).")),
      source: Argument.string("remote"),
      destination: Argument.string("local"),
    }, (args) => respond(vmOps.vmSync({
      direction: "pull",
      source: args.source,
      destination: args.destination,
      name: optional(args.name),
      agentId: optional(args.agentId),
      requestId: optional(args.requestId),
      sshUser: optional(args.sshUser),
      tailscaleTag: optional(args.tailscaleTag),
      deleteExtraneous: args.delete,
      maxRetries: optional(args.retries),
    }))).pipe(Command.withDescription("Sync remote file or directory from Cloud VM (rsync -> scp -> S3 artifacts fallback).")),
    Command.make("ssh", {
      ...vmSelectorFlags,
      print: Flag.boolean("print").pipe(Flag.withDescription("Return SSH connection metadata JSON without opening an interactive PTY.")),
    }, (args) => respond(vmOps.vmSsh({
      name: optional(args.name),
      agentId: optional(args.agentId),
      requestId: optional(args.requestId),
      sshUser: optional(args.sshUser),
      tailscaleTag: optional(args.tailscaleTag),
      printOnly: args.print,
    }))).pipe(Command.withDescription("Attach an interactive Tailscale SSH shell (with sliding-lease renewal) or print connection metadata.")),
    Command.make("down", {
      ...vmSelectorFlags,
      pullArtifacts: optionalString("pull-artifacts").pipe(Flag.withDescription("Download /opt/cursor/artifacts/* via v1 S3 API before closing.")),
      out: optionalString("out").pipe(Flag.withDescription("Normalized alias for --pull-artifacts.")),
      archive: Flag.boolean("archive").pipe(Flag.withDescription("Soft-archive the Cloud Agent after the lease run finishes.")),
      saveBundle: optionalString("save-bundle").pipe(Flag.withDescription("Save git bundles + uncommitted tarballs of dirty/unpushed repos locally before teardown.")),
      savePatch: optionalString("save-patch").pipe(Flag.withDescription("Save git diff patches + uncommitted tarballs of dirty repos locally before teardown.")),
      allowDirty: Flag.boolean("allow-dirty").pipe(Flag.withDescription("Proceed with VM teardown even if dirty/unpushed git worktrees are detected.")),
      waitTimeout: optionalString("wait-timeout").pipe(Flag.withDescription("Duration to wait for terminal run status (e.g. 35s, 2m; default 35s).")),
    }, (args) => respond(Effect.gen(function* () {
      const pullArtifactsDir = yield* operations.validate(() => resolveAlias([
        ["--pull-artifacts", optional(args.pullArtifacts)],
        ["--out", optional(args.out)],
      ]));
      const waitTimeoutSeconds = yield* operations.validate(() => parseDur(args.waitTimeout, "--wait-timeout", 1, 3600));
      return yield* vmOps.vmDown({
        name: optional(args.name),
        agentId: optional(args.agentId),
        requestId: optional(args.requestId),
        pullArtifactsDir,
        archive: args.archive,
        saveBundleDir: optional(args.saveBundle),
        savePatchDir: optional(args.savePatch),
        allowDirty: args.allowDirty,
        sshUser: optional(args.sshUser),
        tailscaleTag: optional(args.tailscaleTag),
        waitTimeoutSeconds,
      });
    }))).pipe(Command.withDescription("Release the VM lease cleanly, record run usage telemetry, optionally pull S3 artifacts, and archive.")),
    Command.make("pin", {
      ...vmSelectorFlags,
      host: optionalString("host").pipe(Flag.withDescription("Target Tailscale IP, MagicDNS name, or peer hostname.")),
      ttl: optionalString("ttl").pipe(Flag.withDescription("Pinned lease TTL (e.g. 1h, 3600; 60-86400s; default 3600s).")),
      maxHours: Flag.integer("max-hours").pipe(Flag.optional, Flag.withDescription("Maximum autonomous keep-alive window in hours (1-720; default 72).")),
      rolloverAfter: optionalString("rollover-after").pipe(Flag.withDescription("Seamless run epoch rollover threshold (e.g. 23h30m, 84600; 60-85800s).")),
      rolloverJitter: Flag.integer("rollover-jitter").pipe(Flag.optional, Flag.withDescription("Max deterministic rollover jitter window in seconds to prevent 23.5h fleet thundering herds (0-7200; default 2700).")),
      connectTimeout: Flag.integer("connect-timeout").pipe(Flag.optional, Flag.withDescription("SSH connect timeout in seconds (1-30; default 8).")),
    }, (args) => respond(Effect.gen(function* () {
      const ttlSeconds = yield* operations.validate(() => parseDur(args.ttl, "--ttl", 60, 86_400));
      const rolloverAfterSeconds = yield* operations.validate(() => parseDur(args.rolloverAfter, "--rollover-after", 60, 85_800));
      return yield* vmOps.vmPin({
        name: optional(args.name),
        agentId: optional(args.agentId),
        requestId: optional(args.requestId),
        host: optional(args.host),
        ttlSeconds,
        maxHours: optional(args.maxHours),
        rolloverAfterSeconds,
        rolloverJitterSeconds: optional(args.rolloverJitter),
        tailscaleTag: optional(args.tailscaleTag),
        sshUser: optional(args.sshUser),
        connectTimeoutSeconds: optional(args.connectTimeout),
      });
    }))).pipe(Command.withDescription("Pin a Cloud VM for autonomous multi-day keep-alive, hot-extension, and 23.5h epoch rollover.")),
    Command.make("unpin", {
      name: vmSelectorFlags.name,
      agentId: vmSelectorFlags.agentId,
      requestId: vmSelectorFlags.requestId,
      all: Flag.boolean("all").pipe(Flag.withDescription("Unpin all currently active pinned Cloud VMs.")),
    }, (args) => respond(vmOps.vmUnpin({
      name: optional(args.name),
      agentId: optional(args.agentId),
      requestId: optional(args.requestId),
      all: args.all,
    }))).pipe(Command.withDescription("Remove autonomous keeper pin(s) locally without requiring Tailscale or API access.")),
    Command.make("reconcile", {
      name: vmSelectorFlags.name,
      agentId: vmSelectorFlags.agentId,
      rolloverAfter: optionalString("rollover-after").pipe(Flag.withDescription("Override run age threshold for seamless 23.5h epoch rollover (e.g. 23h30m, 84600; 60-85800s).")),
      extendBelow: optionalString("extend-below").pipe(Flag.withDescription("Override remaining TTL threshold for 0-token SSH hot-extension (e.g. 15m, 900; 60-86400s).")),
      concurrency: Flag.integer("concurrency").pipe(Flag.optional, Flag.withDescription("Max concurrent pinned-VM reconciliations per tick (1-20; default 5).")),
      verifyAgent: Flag.boolean("verify-agent").pipe(Flag.withDescription("Always verify Cloud Agent run liveness via GET /v1/agents/:id beyond the initial 30m phantom-lease guard window.")),
      tailscaleTag: vmSelectorFlags.tailscaleTag,
      sshUser: vmSelectorFlags.sshUser,
      connectTimeout: Flag.integer("connect-timeout").pipe(Flag.optional, Flag.withDescription("SSH connect timeout in seconds (1-30; default 8).")),
      dryRun: Flag.boolean("dry-run").pipe(Flag.withDescription("Inspect and classify pinned VMs without modifying leases or sending cloud requests.")),
    }, (args) => respond(Effect.gen(function* () {
      const rolloverAfterSeconds = yield* operations.validate(() => parseDur(args.rolloverAfter, "--rollover-after", 60, 85_800));
      const extendBelowSeconds = yield* operations.validate(() => parseDur(args.extendBelow, "--extend-below", 60, 86_400));
      return yield* vmOps.vmReconcile({
        name: optional(args.name),
        agentId: optional(args.agentId),
        rolloverAfterSeconds,
        extendBelowSeconds,
        concurrency: optional(args.concurrency),
        verifyAgent: args.verifyAgent,
        tailscaleTag: optional(args.tailscaleTag),
        sshUser: optional(args.sshUser),
        connectTimeoutSeconds: optional(args.connectTimeout),
        dryRun: args.dryRun,
      });
    }))).pipe(Command.withDescription("Idempotent keeper tick: 0-pin short-circuit, 0-token SSH hot-extend, 23.5h epoch rollover, and thaw recovery.")),
  ]),
);

const rootCommand = Command.make(name).pipe(
  Command.withDescription("Control Cursor Cloud Agents with recoverable requests and JSON results."),
  Command.withSharedFlags({
    json: Flag.boolean("json").pipe(Flag.withDescription("JSON is the default for business commands.")),
    compact: Flag.boolean("compact").pipe(Flag.withDescription("Emit single-line compact JSON output (also CURSOR_USE_COMPACT=1).")),
    local: Flag.boolean("local").pipe(Flag.withDescription("Force local execution, overriding --host, CURSOR_USE_HOST, and config.json host.")),
    host: optionalString("host").pipe(Flag.withDescription("Forward control-plane command to remote hub ssh://[user@]host[:port].")),
  }),
);

const skillCommand = Command.make("skill", {
  path: Flag.boolean("path").pipe(Flag.withDescription("Print filesystem path to bundled SKILL.md (materializing a read-only cache copy for standalone compiled binaries).")),
  section: optionalString("section").pipe(Flag.withDescription("Print a specific embedded reference section: vm-pool | jobs-artifacts | envs-models | recovery | all.")),
  install: Flag.boolean("install").pipe(Flag.withDescription("Install bundled cursor-use skill and references into host skills directory.")),
  uninstall: Flag.boolean("uninstall").pipe(Flag.withDescription("Remove cursor-use-managed skill directory from host skills directory.")),
  dest: optionalString("dest").pipe(Flag.withDescription("Target skills directory for --install/--uninstall (default: ~/.agents/skills).")),
  force: Flag.boolean("force").pipe(Flag.withDescription("Replace or remove an existing unmanaged or symlinked skill entry on --install/--uninstall.")),
}, (args) => Effect.gen(function* () {
  const { json } = yield* rootCommand;
  const modeCount = Number(args.path) + Number(args.install) + Number(args.uninstall) + Number(Option.isSome(args.section));
  if (modeCount > 1) {
    return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass at most one of --path, --section, --install, or --uninstall." }));
  }
  if (!args.install && !args.uninstall && (Option.isSome(args.dest) || args.force)) {
    return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "--dest and --force apply only with --install or --uninstall." }));
  }
  if (args.install) {
    return yield* respond(installBundledSkill({ dest: optional(args.dest), force: args.force }));
  }
  if (args.uninstall) {
    return yield* respond(uninstallBundledSkill({ dest: optional(args.dest), force: args.force }));
  }
  if (args.path) {
    const info = yield* resolveBundledSkillPath();
    return yield* json ? writeJson({ ok: true, data: info }) : writeText(info.path);
  }
  const info = yield* operations.validate(() => getEmbeddedSkill(optional(args.section)));
  return yield* json ? writeJson({ ok: true, data: info }) : writeText(info.content);
})).pipe(Command.withDescription("Print or install the built-in cursor-use agent skill shipped with this CLI binary."));

const command = rootCommand.pipe(
  Command.withSubcommands([
    skillCommand,
    Command.make("capabilities", {}, () => respond(Effect.succeed(operations.capabilities))),
    Command.make("trace", {
      selector: Argument.string("selector").pipe(Argument.withDescription("Match agent, VM name, job, delegation, request, slot, or lease id.")),
      limit: Flag.integer("limit").pipe(Flag.optional, Flag.withDescription("Maximum events to return (1-5000; default 200).")),
      eventType: optionalString("event-type").pipe(Flag.withDescription("Filter to one lifecycle event type.")),
    }, (args) => respond(traceEvents({
      selector: args.selector,
      limit: optional(args.limit),
      eventType: optional(args.eventType),
    }))).pipe(Command.withDescription("Print the redacted append-only lifecycle flight recorder for one selector.")),
    Command.make("doctor", {}, () => respond(Effect.gen(function* () { return { identity: yield* operations.whoami(), runtime: { bun: Bun.version, version }, capabilities: operations.capabilities }; }))),
    Command.make("models", {}, () => respond(operations.models())),
    Command.make("repos", {}, () => respond(operations.repositories())),
    oneShotRun,
    vmCommand,
    agents, runs, receipts, environments, artifacts,
    Command.make("usage", { agentId: id, runId: optionalString("run-id") }, (args) => respond(operations.usage(args.agentId, optional(args.runId)))),
    statsCommand,
    quotaCommand,
    jobCommand,
    poolCommand,
    Command.make("projects").pipe(Command.withSubcommands([
      Command.make("list", {}, () => Effect.fail(new Fault({ code: "UNSUPPORTED", message: "Native Projects operations are out of cursor-use scope. Repositories and environment groups are not Projects.", details: { url: "https://cursor.com/docs/agent/projects" } }))),
    ])),
  ]),
);

export const cli = Effect.gen(function* () {
  const terminal = yield* Console.Console;
  const output: Array<ReadonlyArray<unknown>> = [];
  const diagnostics: Array<ReadonlyArray<unknown>> = [];

  // This beta prints parse-error help to stdout. Route it after the outcome is known.
  const result = yield* command.pipe(
    Command.run({ version }),
    Effect.provide(CliConfig.layer({ builtIns: [GlobalFlag.Help, GlobalFlag.Version] })),
    Effect.provideService(Console.Console, {
      ...terminal,
      log: (...args) => {
        output.push(args);
      },
      error: (...args) => {
        diagnostics.push(args);
      },
    }),
    Effect.catchTag("ShowHelp", (error) =>
      error.errors.length === 0 ? Effect.void : Effect.fail(error),
    ),
    Effect.exit,
  );

  if (Exit.isSuccess(result)) {
    for (const args of output) yield* Console.log(...args);
    return;
  }

  if (Cause.hasInterruptsOnly(result.cause)) return yield* Effect.failCause(result.cause);
  const error = optional(Cause.findErrorOption(result.cause));
  const fault = error instanceof Fault ? error : new Fault({
    code: error === undefined ? "INTERNAL_ERROR" : "INVALID_INPUT",
    message: error === undefined ? "Unexpected CLI defect." : "Invalid command arguments.",
    details: error === undefined ? Cause.pretty(result.cause) : { diagnostics: diagnostics.flat().map(String) },
  });
  yield* writeJson(formatErrorEnvelope(fault), "stderr");
  return yield* Effect.fail(fault);
});
