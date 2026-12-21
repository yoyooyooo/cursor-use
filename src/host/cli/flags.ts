import { Config, Effect, FileSystem, Option, Schema, Stdio, Stream } from "effect";
import { CliError, Flag, GlobalFlag } from "effect/cli";
import { parseDurationSeconds } from "../../kernel/duration.ts";
import { Fault } from "../../kernel/errors.ts";
import { ModelParam } from "../../kernel/schemas.ts";
import * as operations from "../../modules/agents/operations.ts";
import { parseVmLabels } from "../../modules/vm/service.ts";
import { loadUserConfig } from "../../platform/config.ts";

export const BUILT_IN_GLOBAL_FLAGS = [
  GlobalFlag.Help,
  GlobalFlag.Version,
  GlobalFlag.Completions,
] as const;

export const JsonSetting = GlobalFlag.Setting("json")({
  flag: Flag.Boolean("json").pipe(
    Flag.withDefault(false),
    Flag.withDescription("JSON is the default for business commands."),
  ),
});

export const CompactSetting = GlobalFlag.Setting("compact")({
  flag: Flag.Boolean("compact").pipe(
    Flag.withFallbackConfig(Config.Boolean("CURSOR_USE_COMPACT")),
    Flag.withDefault(false),
    Flag.withDescription("Emit single-line compact JSON output (also CURSOR_USE_COMPACT=1)."),
  ),
});

export const LocalSetting = GlobalFlag.Setting("local")({
  flag: Flag.Boolean("local").pipe(
    Flag.withDefault(false),
    Flag.withDescription("Force local execution, overriding --host, CURSOR_USE_HOST, and config.json host."),
  ),
});

export const HostSetting = GlobalFlag.Setting("host")({
  flag: Flag.String("host").pipe(
    Flag.withFallbackConfig(Config.NonEmptyString("CURSOR_USE_HOST")),
    Flag.optional,
    Flag.withDescription("Forward control-plane command to remote hub ssh://[user@]host[:port]."),
  ),
});

export const ROOT_GLOBAL_FLAGS = [
  JsonSetting,
  CompactSetting,
  LocalSetting,
  HostSetting,
] as const;

export const optional = Option.getOrUndefined;
export const optionalString = (flagName: string) => Flag.String(flagName).pipe(Flag.optional);
export const booleanFlag = (flagName: string) => Flag.Boolean(flagName).pipe(Flag.withDefault(false));

export function boundedIntFlag(flagName: string, min: number, max: number): Flag.Flag<number> {
  return Flag.Int(flagName).pipe(
    Flag.filter(
      (value) => Number.isInteger(value) && value >= min && value <= max,
      (value) => `--${flagName} must be an integer between ${min} and ${max} (received ${value}).`,
    ),
  );
}

export function durationFlag(
  flagName: string,
  options: { readonly minSeconds?: number; readonly maxSeconds?: number } = {},
): Flag.Flag<number> {
  const minSeconds = options.minSeconds ?? 1;
  const maxSeconds = options.maxSeconds ?? 86_400 * 30;
  return Flag.String(flagName).pipe(
    Flag.withMetavar("DURATION"),
    Flag.mapTryCatch(
      (raw) =>
        parseDurationSeconds(raw, {
          flagName: `--${flagName}`,
          minSeconds,
          maxSeconds,
          allowZero: minSeconds === 0,
        }),
      (err) => (err instanceof Error ? err.message : `Invalid duration for --${flagName}.`),
    ),
  );
}

export function durationStringFlag(
  flagName: string,
  options: { readonly minSeconds?: number; readonly maxSeconds?: number } = {},
): Flag.Flag<string> {
  const minSeconds = options.minSeconds ?? 1;
  const maxSeconds = options.maxSeconds ?? 86_400 * 30;
  return Flag.String(flagName).pipe(
    Flag.withMetavar("DURATION"),
    Flag.mapTryCatch(
      (raw) => {
        parseDurationSeconds(raw, {
          flagName: `--${flagName}`,
          minSeconds,
          maxSeconds,
          allowZero: minSeconds === 0,
        });
        return raw.trim();
      },
      (err) => (err instanceof Error ? err.message : `Invalid duration for --${flagName}.`),
    ),
  );
}

export function readInputFile(path: string, maxBytes: number): Effect.Effect<string, Fault, FileSystem.FileSystem> {
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const info = yield* fs.stat(path).pipe(
      Effect.mapError(() => new Fault({ code: "INVALID_INPUT", message: "Unable to inspect the input file." })),
    );
    if (info.type !== "File" || info.size > maxBytes) {
      return yield* Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: `Input must be a regular file of at most ${maxBytes} bytes.` }),
      );
    }
    const text = yield* fs.readFileString(path).pipe(
      Effect.mapError(() => new Fault({ code: "INVALID_INPUT", message: "Unable to read the input file." })),
    );
    if (Buffer.byteLength(text, "utf8") > maxBytes) {
      return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Input grew beyond its size limit." }));
    }
    return text;
  });
}

export function boundedFileTextFlag(flagName: string, maxBytes = 64 * 1024): Flag.Flag<string> {
  return Flag.File(flagName).pipe(
    Flag.mapEffect((path) =>
      readInputFile(path, maxBytes).pipe(
        Effect.mapError((fault) => new CliError.ValidationError({ message: fault.message })),
      ),
    ),
  );
}

export function boundedJsonFileFlag<A>(
  flagName: string,
  schema: Schema.Codec<A>,
  maxBytes = 64 * 1024,
): Flag.Flag<A> {
  return Flag.File(flagName).pipe(
    Flag.mapEffect((path) =>
      Effect.gen(function* () {
        const text = yield* readInputFile(path, maxBytes);
        return yield* operations.validate(() =>
          Schema.decodeUnknownSync(schema, { onExcessProperty: "error" })(JSON.parse(text)),
        );
      }).pipe(
        Effect.mapError((fault) => new CliError.ValidationError({ message: fault.message })),
      ),
    ),
  );
}

export const vmLabelFlag = Flag.String("label").pipe(
  Flag.mapEffect((entry) =>
    parseVmLabels([entry]).pipe(
      Effect.as(entry),
      Effect.mapError((fault) => new CliError.ValidationError({ message: fault.message })),
    ),
  ),
  Flag.atLeast(0),
  Flag.withDescription("Persistent VM metadata label key=value (repeatable or comma-separated)."),
);

export const agentIdFlag = Flag.String("agent-id");
export const runIdFlag = Flag.String("run-id");
export const pageLimitFlag = boundedIntFlag("limit", 1, 100).pipe(Flag.withDefault(20));
export const cursorFlag = optionalString("cursor");
export const pageFlags = {
  all: booleanFlag("all"),
  maxPages: boundedIntFlag("max-pages", 1, 100).pipe(Flag.withDefault(10)),
};

export const waitTimeoutFlag = durationFlag("timeout", { minSeconds: 1, maxSeconds: 86_400 }).pipe(Flag.optional);
export const waitIntervalFlag = boundedIntFlag("interval", 1, 60).pipe(Flag.optional);
export const streamTimeoutFlag = durationFlag("timeout", { minSeconds: 1, maxSeconds: 86_400 }).pipe(Flag.optional);
export const streamReconnectsFlag = boundedIntFlag("reconnects", 0, 10).pipe(Flag.optional);
export const afterEventFlag = Flag.String("after-event").pipe(
  Flag.withAlias("cursor"),
  Flag.optional,
  Flag.withDescription("Resume SSE stream after opaque Last-Event-ID (--cursor alias)."),
);

export const QUOTA_TIERS = ["cheap", "tiny", "auto"] as const;
export const LAUNCH_MODES = ["agent", "plan"] as const;
export const tierFlag = Flag.Literals("tier", QUOTA_TIERS).pipe(
  Flag.optional,
  Flag.withDescription("Low-cost quota tier guard (cheap | tiny | auto); cheap/tiny never escalate to @worker."),
);
export const launchModeFlag = Flag.Literals("mode", LAUNCH_MODES).pipe(Flag.optional);

export const delegatePoolFlags = {
  delegatePool: boundedIntFlag("delegate-pool", 1, 32).pipe(
    Flag.optional,
    Flag.withDescription("Mint a parent-lease-bound delegated pool capability allowing up to <N> (1-32) child VMs with zero CURSOR_API_KEY."),
  ),
  delegateEnvs: optionalString("delegate-envs").pipe(
    Flag.withDescription("Comma-separated allowed environments for --delegate-pool (defaults to target --env)."),
  ),
  delegateEndpoint: Flag.String("delegate-endpoint").pipe(
    Flag.withFallbackConfig(Config.NonEmptyString("CURSOR_USE_POOL_ENDPOINT")),
    Flag.optional,
    Flag.withDescription("Control-plane SSH endpoint (ssh://user@host) for --delegate-pool (defaults to CURSOR_USE_POOL_ENDPOINT or auto-detected Tailscale host)."),
  ),
};

export const promptFlags = {
  prompt: optionalString("prompt"),
  promptFile: Flag.String("prompt-file").pipe(
    Flag.withMetavar("FILE"),
    Flag.optional,
    Flag.withDescription("Read prompt text from a regular file (<= 512 KiB) or `-` for standard input."),
  ),
};

export const ReposFileSchema = Schema.Array(
  Schema.Struct({
    url: Schema.String,
    startingRef: Schema.optional(Schema.String),
    prUrl: Schema.optional(Schema.String),
  }),
);
export type ParsedRepoInput = (typeof ReposFileSchema.Type)[number];

export const ModelParamsFileSchema = Schema.Array(ModelParam);
export type ParsedModelParam = (typeof ModelParamsFileSchema.Type)[number];

export const launchTargetFlags = {
  ...promptFlags,
  env: optionalString("env"),
  repo: optionalString("repo"),
  ref: optionalString("ref"),
  pr: optionalString("pr").pipe(Flag.withDescription("Target an existing GitHub pull request URL.")),
  scratch: booleanFlag("scratch").pipe(Flag.withDescription("Launch a no-repo agent on the universal cloud image.")),
  model: optionalString("model").pipe(Flag.withDescription("Model ID, @role from config.json modelRoles, or <model|@role>:<level>[:fast|slow].")),
  tier: tierFlag,
  name: optionalString("name"),
  autoPr: booleanFlag("auto-pr"),
  pushToRef: booleanFlag("push-to-ref").pipe(Flag.withDescription("Push commits directly to the PR branch or non-protected startingRef.")),
  skipReviewerRequest: booleanFlag("skip-reviewer-request"),
  mode: launchModeFlag,
  requestId: optionalString("request-id"),
  modelParams: boundedJsonFileFlag("model-params-file", ModelParamsFileSchema).pipe(Flag.optional),
  repos: boundedJsonFileFlag("repos-file", ReposFileSchema).pipe(Flag.optional),
  dryRun: booleanFlag("dry-run"),
};

export function readPrompt(args: {
  readonly prompt: Option.Option<string>;
  readonly promptFile: Option.Option<string>;
}): Effect.Effect<string, Fault, FileSystem.FileSystem | Stdio.Stdio> {
  return Effect.gen(function* () {
    if (Option.isSome(args.prompt) === Option.isSome(args.promptFile)) {
      return yield* Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "Provide exactly one of --prompt or --prompt-file." }),
      );
    }
    if (Option.isSome(args.prompt)) return args.prompt.value;
    const promptPath = Option.getOrThrow(args.promptFile);
    if (promptPath === "-") {
      const stdio = yield* Stdio.Stdio;
      const maxBytes = 512 * 1024;
      const chunks: Array<Uint8Array> = [];
      let total = 0;
      yield* Stream.runForEach(stdio.stdin, (chunk) =>
        Effect.suspend(() => {
          total += chunk.byteLength;
          if (total > maxBytes) {
            return Effect.fail(
              new Fault({ code: "INVALID_INPUT", message: `Input from --prompt-file - exceeds ${maxBytes} bytes.` }),
            );
          }
          chunks.push(chunk);
          return Effect.void;
        }),
      ).pipe(
        Effect.mapError((err) =>
          err instanceof Fault ? err : new Fault({ code: "INVALID_INPUT", message: "Unable to read prompt from stdin." }),
        ),
      );
      return Buffer.concat(chunks).toString("utf8");
    }
    return yield* readInputFile(promptPath, 512 * 1024);
  });
}

export function buildLaunchInput(args: {
  readonly prompt: Option.Option<string>;
  readonly promptFile: Option.Option<string>;
  readonly env: Option.Option<string>;
  readonly repo: Option.Option<string>;
  readonly ref: Option.Option<string>;
  readonly pr: Option.Option<string>;
  readonly scratch: boolean;
  readonly model: Option.Option<string>;
  readonly tier: Option.Option<(typeof QUOTA_TIERS)[number]>;
  readonly name: Option.Option<string>;
  readonly autoPr: boolean;
  readonly pushToRef: boolean;
  readonly skipReviewerRequest: boolean;
  readonly mode: Option.Option<(typeof LAUNCH_MODES)[number]>;
  readonly requestId: Option.Option<string>;
  readonly modelParams: Option.Option<ReadonlyArray<ParsedModelParam>>;
  readonly repos: Option.Option<ReadonlyArray<ParsedRepoInput>>;
}) {
  return Effect.gen(function* () {
    const prompt = yield* readPrompt(args);
    const config = yield* loadUserConfig();
    const input: operations.LaunchInput = {
      prompt,
      env: optional(args.env),
      repo: optional(args.repo),
      ref: optional(args.ref),
      pr: optional(args.pr),
      scratch: args.scratch,
      model: optional(args.model),
      tier: optional(args.tier),
      modelParams: optional(args.modelParams),
      configModel: config.model,
      modelRoles: config.modelRoles,
      defaultThinkingLevel: config.defaultThinkingLevel,
      name: optional(args.name),
      autoPr: args.autoPr,
      pushToRef: args.pushToRef,
      skipReviewerRequest: args.skipReviewerRequest,
      mode: optional(args.mode),
      requestId: optional(args.requestId),
      repos: optional(args.repos),
    };
    return { input, config };
  });
}
