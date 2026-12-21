import { Effect, Option, Schema } from "effect";
import { Command, Flag } from "effect/cli";
import { Fault } from "../../kernel/errors.ts";
import * as operations from "../../modules/agents/operations.ts";
import {
  bundlePull,
  bundlePush,
  DEFAULT_ARTIFACTS_DIR,
  DEFAULT_BUNDLE_CHUNK_MB,
  DEFAULT_BUNDLE_PULL_CONCURRENCY,
  DEFAULT_BUNDLE_PULL_MAX_BYTES,
  DEFAULT_BUNDLE_PULL_RETRIES,
  DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
} from "../../modules/artifacts/bundle.ts";
import { downloadArtifact } from "../../modules/artifacts/download.ts";
import {
  DEFAULT_ARTIFACT_DOWNLOAD_MAX_BYTES,
  MAX_ARTIFACT_DOWNLOAD_BYTES,
} from "../../platform/artifact-downloader.ts";
import { loadUserConfig } from "../../platform/config.ts";
import { QUOTA_BAR_IDS, QuotaStore, type QuotaBarId } from "../../platform/quota.ts";
import { respond } from "../output.ts";
import {
  agentIdFlag,
  booleanFlag,
  boundedFileTextFlag,
  boundedIntFlag,
  boundedJsonFileFlag,
  cursorFlag,
  durationFlag,
  optional,
  optionalString,
  pageFlags,
  pageLimitFlag,
  waitIntervalFlag,
  waitTimeoutFlag,
} from "./flags.ts";

export const ENV_OWNERS = ["personal", "team"] as const;
export const SECRET_TYPES = ["runtime_secret", "environment_variable"] as const;
export const PULL_LATEST_CODE_VALUES = ["when_stale", "never", "default"] as const;
export const QUOTA_BAR_TARGETS = ["bar1", "bar2", "all"] as const;

const EnvRepoListSchema = Schema.Array(
  Schema.Union([
    Schema.String,
    Schema.Struct({ url: Schema.String }),
  ]),
);
type EnvRepoListEntry = (typeof EnvRepoListSchema.Type)[number];

function validateEnvConfigAndRepos<
  Input extends {
    readonly config: Option.Option<string>;
    readonly configFile: Option.Option<string>;
    readonly repo: ReadonlyArray<string>;
    readonly reposFile: Option.Option<ReadonlyArray<EnvRepoListEntry>>;
  },
>(args: Input): Effect.Effect<void, Fault> {
  if (Option.isSome(args.config) && Option.isSome(args.configFile)) {
    return Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass at most one of --config or --config-file." }));
  }
  if (args.repo.length > 0 && Option.isSome(args.reposFile)) {
    return Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass either --repo or --repos-file, not both." }));
  }
  return Effect.void;
}

const envSecretsCommand = Command.make("secrets").pipe(
  Command.withDescription("Manage environment-scoped runtime secrets and environment variables without exposing secret values."),
  Command.withSubcommands([
    Command.make(
      "list",
      {
        name: optionalString("name"),
        id: optionalString("id"),
      },
      (args) =>
        respond(
          operations.listEnvironmentSecrets({
            name: optional(args.name),
            id: optional(args.id),
          }),
        ),
    ).pipe(Command.withDescription("List secret version metadata on a saved environment (values are never returned).")),
    Command.make(
      "set",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        secretName: Flag.String("secret-name").pipe(
          Flag.withDescription("Environment variable / secret name (1-255 ASCII letters, digits, underscores)."),
        ),
        valueStdin: booleanFlag("value-stdin").pipe(
          Flag.withDescription("Read secret value from piped/redirected standard input (strips one trailing newline unless --raw-stdin)."),
        ),
        rawStdin: booleanFlag("raw-stdin").pipe(
          Flag.withDescription("Preserve exact trailing newline bytes when reading --value-stdin."),
        ),
        fromEnv: optionalString("from-env").pipe(
          Flag.withDescription("Read secret value directly from this caller environment variable name without exposing it in CLI argv."),
        ),
        type: Flag.Literals("type", SECRET_TYPES).pipe(
          Flag.optional,
          Flag.withDescription("Secret type: runtime_secret (default) or environment_variable."),
        ),
        repo: Flag.String("repo").pipe(
          Flag.atLeast(0),
          Flag.withDescription("Optional HTTPS GitHub repository URL scope (repeatable)."),
        ),
        versionId: optionalString("version-id").pipe(
          Flag.withDescription("Optional existing secret version ID to update."),
        ),
      },
      (args) =>
        respond(
          Effect.gen(function* () {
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
          }),
        ),
    ).pipe(
      Command.withDescription("Create or update a runtime secret or environment variable safely via --value-stdin or --from-env."),
    ),
    Command.make(
      "delete",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        secretName: Flag.String("secret-name"),
        versionId: optionalString("version-id"),
        confirm: booleanFlag("confirm"),
      },
      (args) =>
        respond(
          operations.deleteEnvironmentSecret({
            name: optional(args.name),
            id: optional(args.id),
            secretName: args.secretName,
            versionId: optional(args.versionId),
            confirm: args.confirm,
          }),
        ),
    ).pipe(Command.withDescription("Delete an environment secret or specific secret version (requires --confirm).")),
  ]),
);

export const environmentsCommand = Command.make("envs").pipe(
  Command.withSubcommands([
    Command.make(
      "list",
      {
        limit: pageLimitFlag,
        cursor: cursorFlag,
        ...pageFlags,
        query: optionalString("query"),
        owner: Flag.Literals("owner", ENV_OWNERS).pipe(Flag.optional),
        named: booleanFlag("named"),
        repo: optionalString("repo"),
      },
      (args) =>
        respond(
          operations.listEnvironments(args.limit, optional(args.cursor), {
            ...args,
            query: optional(args.query),
            owner: optional(args.owner),
            named: args.named ? true : undefined,
            repo: optional(args.repo),
          }),
        ),
    ).pipe(Command.withDescription("List saved Cloud Agent environments from the authoritative v1 catalog.")),
    Command.make(
      "show",
      {
        name: optionalString("name"),
        id: optionalString("id"),
      },
      (args) => respond(operations.showEnvironment({ name: optional(args.name), id: optional(args.id) })),
    ).pipe(
      Command.withDescription(
        "Show authoritative environment configuration, snapshot repositories, and active Build status by --name or --id.",
      ),
    ),
    Command.validate(
      Command.make(
        "create",
      {
        name: Flag.String("name").pipe(Flag.withDescription("Saved environment name (1-255 characters; unique per owner).")),
        owner: Flag.Literals("owner", ENV_OWNERS).pipe(
          Flag.optional,
          Flag.withDescription("Environment owner scope: personal (default) or team."),
        ),
        repo: Flag.String("repo").pipe(
          Flag.atLeast(0),
          Flag.withDescription("HTTPS GitHub repository URL attached to the environment (repeatable, up to 300)."),
        ),
        reposFile: boundedJsonFileFlag("repos-file", EnvRepoListSchema).pipe(
          Flag.optional,
          Flag.withDescription("JSON file listing repository URLs or {url} objects."),
        ),
        noRepos: booleanFlag("no-repos").pipe(
          Flag.withDescription("Explicitly create a repository-free environment (repos: [])."),
        ),
        config: optionalString("config").pipe(
          Flag.withDescription("Inline environment.json configuration object string."),
        ),
        configFile: boundedFileTextFlag("config-file", 64 * 1024).pipe(
          Flag.optional,
          Flag.withDescription("Path to a declarative environment.json file (<= 64 KiB)."),
        ),
        emptyConfig: booleanFlag("empty-config").pipe(
          Flag.withDescription("Explicitly create with an empty {} environmentJson configuration."),
        ),
        dryRun: booleanFlag("dry-run").pipe(
          Flag.withDescription("Validate normalized environment payload offline without reading CURSOR_API_KEY."),
        ),
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const repos = optional(args.reposFile) ?? (args.repo.length > 0 ? args.repo : undefined);
            const configJson = optional(args.config) ?? optional(args.configFile);
            const input: operations.CreateEnvironmentInput = {
              owner: optional(args.owner),
              name: args.name,
              repos,
              noRepos: args.noRepos,
              configJson,
              emptyConfig: args.emptyConfig,
            };
            return yield* args.dryRun
              ? operations.validate(() => operations.previewCreateEnvironment(input))
              : operations.createEnvironment(input);
          }),
        ),
      ),
      validateEnvConfigAndRepos,
    ).pipe(
      Command.withDescription("Create a new named Cloud Agent environment from declarative environment.json config and repositories."),
    ),
    Command.validate(
      Command.make(
        "update",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        rename: optionalString("rename").pipe(Flag.withDescription("Rename the saved environment.")),
        config: optionalString("config").pipe(
          Flag.withDescription("Replacement inline environment.json configuration object string."),
        ),
        configFile: boundedFileTextFlag("config-file", 64 * 1024).pipe(
          Flag.optional,
          Flag.withDescription("Path to replacement declarative environment.json file (<= 64 KiB)."),
        ),
        repo: Flag.String("repo").pipe(
          Flag.atLeast(0),
          Flag.withDescription("Replacement repository URL list for multi-repo environments (>= 2 repos; repeatable)."),
        ),
        reposFile: boundedJsonFileFlag("repos-file", EnvRepoListSchema).pipe(
          Flag.optional,
          Flag.withDescription("JSON file with replacement repository URL list (>= 2 repos)."),
        ),
        pullLatestCode: Flag.Literals("pull-latest-code", PULL_LATEST_CODE_VALUES).pipe(
          Flag.optional,
          Flag.withDescription("Build setting pullLatestCode: when_stale, never, or default."),
        ),
        stalenessHours: optionalString("staleness-hours").pipe(
          Flag.withDescription("Build setting stalenessThresholdHours: 0-8760, or default."),
        ),
        installTimeoutMinutes: optionalString("install-timeout-minutes").pipe(
          Flag.withDescription("Build setting installTimeoutMinutes: 5-300, or default."),
        ),
        dryRun: booleanFlag("dry-run").pipe(
          Flag.withDescription("Validate normalized PATCH payload(s) offline without network requests."),
        ),
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const repos = optional(args.reposFile) ?? (args.repo.length > 0 ? args.repo : undefined);
            const configJson = optional(args.config) ?? optional(args.configFile);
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
            return yield* args.dryRun
              ? operations.validate(() => operations.previewUpdateEnvironment(input))
              : operations.updateEnvironment(input);
          }),
        ),
      ),
      validateEnvConfigAndRepos,
    ).pipe(
      Command.withDescription("Update environment configuration, name, multi-repo list, or buildSettings (--install-timeout-minutes, etc.)."),
    ),
    Command.make(
      "delete",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        confirm: booleanFlag("confirm"),
      },
      (args) =>
        respond(
          operations.deleteEnvironment({
            name: optional(args.name),
            id: optional(args.id),
            confirm: args.confirm,
          }),
        ),
    ).pipe(Command.withDescription("Permanently delete a saved Cloud Agent environment (requires --confirm).")),
    Command.make(
      "history",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        limit: pageLimitFlag,
        cursor: cursorFlag,
        ...pageFlags,
      },
      (args) =>
        respond(
          operations.listEnvironmentHistory(
            { name: optional(args.name), id: optional(args.id) },
            args.limit,
            optional(args.cursor),
            args,
          ),
        ),
    ).pipe(Command.withDescription("List configuration change history for a saved environment.")),
    Command.make(
      "builds",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        cursor: cursorFlag,
        ...pageFlags,
      },
      (args) =>
        respond(
          operations.listEnvironmentBuilds(
            { name: optional(args.name), id: optional(args.id) },
            optional(args.cursor),
            args,
          ),
        ),
    ).pipe(Command.withDescription("List snapshot Builds for a saved environment.")),
    Command.make(
      "rebuild",
      {
        name: optionalString("name"),
        id: optionalString("id"),
        draft: booleanFlag("draft"),
        wait: booleanFlag("wait"),
        timeout: waitTimeoutFlag,
        interval: waitIntervalFlag,
      },
      (args) =>
        respond(
          Effect.gen(function* () {
            const config = yield* loadUserConfig();
            return yield* operations.rebuildEnvironment({
              name: optional(args.name),
              id: optional(args.id),
              draft: args.draft,
              wait: args.wait,
              timeoutSeconds: optional(args.timeout) ?? config.wait?.timeoutSeconds ?? 900,
              intervalSeconds: optional(args.interval) ?? config.wait?.intervalSeconds ?? 5,
            });
          }),
        ),
    ).pipe(Command.withDescription("Trigger a fresh snapshot Build for a saved environment (--name or --id) and optionally --wait.")),
    envSecretsCommand,
  ]),
);

const artifactBundleCommand = Command.make("bundle").pipe(
  Command.withDescription("Split large directories/files into uncompressed 90 MiB POSIX USTAR shards or pull & verify them in parallel."),
  Command.withSubcommands([
    Command.make(
      "push",
      {
        src: Flag.Path("src").pipe(
          Flag.withDescription("Local file or directory to package into uncompressed .tar.partNN shards."),
        ),
        dest: Flag.Directory("dest").pipe(
          Flag.withDefault(DEFAULT_ARTIFACTS_DIR),
          Flag.withDescription("Destination artifact directory (or /opt/cursor/artifacts/<name>)."),
        ),
        name: optionalString("name").pipe(
          Flag.withDescription("Logical bundle name (<name>.tar.partNN.. + <name>.bundle.json)."),
        ),
        chunkMb: boundedIntFlag("chunk-mb", 1, 512).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_CHUNK_MB),
          Flag.withDescription("Target uncompressed part size in MiB (1-512; default 90)."),
        ),
      },
      (args) =>
        respond(
          bundlePush({
            src: args.src,
            dest: args.dest,
            name: optional(args.name),
            chunkMb: args.chunkMb,
          }),
        ),
    ).pipe(
      Command.withDescription("Package a directory or file into uncompressed .tar.partNN shards with an atomic Write-Ahead <name>.bundle.json manifest."),
    ),
    Command.make(
      "pull",
      {
        agentId: agentIdFlag,
        name: Flag.String("name").pipe(
          Flag.withDescription("Bundle name matching <name>.bundle.json in /opt/cursor/artifacts."),
        ),
        dest: Flag.Directory("dest").pipe(
          Flag.withAlias("out"),
          Flag.withDescription("Local directory where verified bundle contents will be extracted (--out alias)."),
        ),
        artifactPrefix: Flag.String("artifact-prefix").pipe(
          Flag.withDefault("artifacts"),
          Flag.withDescription("Provider artifact prefix (default: artifacts)."),
        ),
        concurrency: boundedIntFlag("concurrency", 1, 8).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_PULL_CONCURRENCY),
          Flag.withDescription("Parallel part downloads (1-8; default 3)."),
        ),
        maxBytes: boundedIntFlag("max-bytes", 1024, MAX_ARTIFACT_DOWNLOAD_BYTES).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_PULL_MAX_BYTES),
          Flag.withDescription("Maximum bytes per part (default 512 MiB; max 2 GiB)."),
        ),
        timeout: durationFlag("timeout", { minSeconds: 1, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription(`Per-part download timeout (e.g. 15m, 900; default ${DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS}s).`),
        ),
        retries: boundedIntFlag("retries", 0, 5).pipe(
          Flag.withDefault(DEFAULT_BUNDLE_PULL_RETRIES),
          Flag.withDescription("Transient network/timeout retries per part (0-5; default 2)."),
        ),
      },
      (args) =>
        respond(
          bundlePull({
            agentId: args.agentId,
            name: args.name,
            dest: args.dest,
            artifactPrefix: args.artifactPrefix,
            concurrency: args.concurrency,
            maxBytes: args.maxBytes,
            timeoutSeconds: optional(args.timeout) ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS,
            retries: args.retries,
          }),
        ),
    ).pipe(
      Command.withDescription("Concurrently pull, SHA-256 verify, and extract a sharded bundle with automatic .dl-* staging cleanup."),
    ),
  ]),
);

export const artifactsCommand = Command.make("artifacts").pipe(
  Command.withSubcommands([
    Command.make("list", { agentId: agentIdFlag }, (args) => respond(operations.artifacts(args.agentId))),
    Command.make("url", { agentId: agentIdFlag, path: Flag.String("path") }, (args) =>
      respond(operations.artifacts(args.agentId, args.path)),
    ),
    Command.make(
      "download",
      {
        agentId: agentIdFlag,
        path: Flag.String("path"),
        output: Flag.File("output").pipe(
          Flag.withAlias("out"),
          Flag.withAlias("dest"),
          Flag.withDescription("Local destination file path (--out, --dest aliases)."),
        ),
        maxBytes: boundedIntFlag("max-bytes", 1, MAX_ARTIFACT_DOWNLOAD_BYTES).pipe(
          Flag.withDefault(DEFAULT_ARTIFACT_DOWNLOAD_MAX_BYTES),
        ),
        timeout: durationFlag("timeout", { minSeconds: 1, maxSeconds: 86_400 }).pipe(
          Flag.optional,
          Flag.withDescription("Download timeout (e.g. 2m, 120; default 120s)."),
        ),
        sha256: optionalString("sha256"),
      },
      (args) =>
        respond(
          downloadArtifact(args.agentId, args.path, args.output, {
            maxBytes: args.maxBytes,
            timeoutSeconds: optional(args.timeout) ?? 120,
            expectedSha256: optional(args.sha256),
          }),
        ),
    ),
    artifactBundleCommand,
  ]),
);

export const quotaCommand = Command.validate(
  Command.make(
    "quota",
    {
      reset: booleanFlag("reset").pipe(
        Flag.withDescription("Reset tripped low-cost quota bar circuit breaker(s) to healthy."),
      ),
      bar: Flag.Literals("bar", QUOTA_BAR_TARGETS).pipe(
        Flag.withDefault("all"),
        Flag.withDescription("Target bar when used with --reset: bar1 | bar2 | all."),
      ),
      trip: Flag.Literals("trip", QUOTA_BAR_IDS).pipe(
        Flag.optional,
        Flag.withDescription("Manually trip bar1 or bar2 circuit breaker for cooldown seconds."),
      ),
      cooldown: durationFlag("cooldown", { minSeconds: 5, maxSeconds: 86_400 }).pipe(
        Flag.optional,
        Flag.withDescription("Cooldown duration when --trip is passed (e.g. 15m, 900; default 900s)."),
      ),
    },
    (args) =>
      respond(
        Effect.gen(function* () {
          const quota = yield* QuotaStore;
          const tripTarget = optional(args.trip);
          if (args.reset) {
            return yield* quota.resetBars(args.bar as QuotaBarId | "all");
          }
          if (tripTarget !== undefined) {
            return yield* quota.tripBar({
              bar: tripTarget,
              errorCode: "manual_trip",
              cooldownSeconds: optional(args.cooldown),
            });
          }
          return yield* quota.inspect();
        }),
      ),
  ),
  (args) =>
    args.reset && Option.isSome(args.trip)
      ? Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Pass at most one of --reset or --trip." }))
      : Effect.void,
).pipe(
  Command.withDescription(
    "Inspect or reset dual low-cost quota-bar circuit breakers and the shared 240/min, 4800/hr Cloud API token bucket.",
  ),
);

export const statsCommand = Command.make(
  "stats",
  {
    days: boundedIntFlag("days", 1, 3650).pipe(Flag.withDefault(30)),
    remote: booleanFlag("remote").pipe(
      Flag.withDescription("Also sample recent remote Agents from /v1/agents and aggregate /usage."),
    ),
    limit: boundedIntFlag("limit", 1, 100).pipe(Flag.withDefault(20)),
  },
  (args) => respond(operations.stats({ days: args.days, remote: args.remote, limit: args.limit })),
).pipe(Command.withDescription("Summarize local receipt token/cost telemetry and optional remote account usage."));
