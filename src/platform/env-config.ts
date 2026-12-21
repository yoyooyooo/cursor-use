import { homedir } from "node:os";
import { join } from "node:path";
import { Config, ConfigProvider, Effect, Layer, Option, Redacted } from "effect";

export const ENV_DEFAULT_RATE_LIMIT_PER_MINUTE = 240;
export const ENV_DEFAULT_RATE_LIMIT_PER_HOUR = 4_800;
export const ENV_DEFAULT_QUOTA_COOLDOWN_SECONDS = 900;

export interface CursorUseEnv {
  readonly apiKey: Option.Option<Redacted.Redacted<string>>;
  readonly poolToken: Option.Option<Redacted.Redacted<string>>;
  readonly explicitStateDir: Option.Option<string>;
  readonly stateDir: string;
  readonly rateLimitPerMinute: number;
  readonly rateLimitPerHour: number;
  readonly quotaCooldownSeconds: number;
  readonly callerKeyHelper: Option.Option<string>;
  readonly sshBin: string;
  readonly recommendRolloverAfterSeconds: Option.Option<number>;
  readonly agentId: Option.Option<string>;
}

export function nonEmptyRedactedConfig(name: string): Config.Config<Option.Option<Redacted.Redacted<string>>> {
  return Config.option(Config.Redacted(name)).pipe(
    Config.map((opt) =>
      Option.flatMap(opt, (secret) => {
        const raw = Redacted.value(secret);
        const trimmed = raw.trim();
        if (trimmed.length === 0) {
          Redacted.wipeUnsafe(secret);
          return Option.none();
        }
        if (trimmed === raw) return Option.some(secret);
        Redacted.wipeUnsafe(secret);
        return Option.some(Redacted.make(trimmed));
      }),
    ),
    Config.orElse(() => Config.succeed(Option.none<Redacted.Redacted<string>>())),
  );
}

export function nonEmptyStringConfig(name: string): Config.Config<Option.Option<string>> {
  return Config.option(Config.String(name)).pipe(
    Config.map((opt) =>
      Option.flatMap(opt, (raw) => {
        const trimmed = raw.trim();
        return trimmed.length > 0 ? Option.some(trimmed) : Option.none();
      }),
    ),
    Config.orElse(() => Config.succeed(Option.none<string>())),
  );
}

export function boundedIntOptionConfig(
  name: string,
  min: number,
  max: number,
): Config.Config<Option.Option<number>> {
  return Config.option(Config.Int(name)).pipe(
    Config.map((opt) =>
      Option.filter(opt, (val) => Number.isInteger(val) && val >= min && val <= max),
    ),
    Config.orElse(() => Config.succeed(Option.none<number>())),
  );
}

export function boundedIntConfig(name: string, fallback: number, min: number, max: number): Config.Config<number> {
  return boundedIntOptionConfig(name, min, max).pipe(
    Config.map((opt) => Option.getOrElse(opt, () => fallback)),
  );
}

const RawCursorUseEnvConfig = Config.all({
  apiKey: nonEmptyRedactedConfig("CURSOR_API_KEY"),
  poolToken: nonEmptyRedactedConfig("CURSOR_USE_POOL_TOKEN"),
  explicitStateDir: nonEmptyStringConfig("CURSOR_USE_STATE_DIR"),
  homeDir: nonEmptyStringConfig("HOME"),
  rateLimitPerMinute: boundedIntConfig("CURSOR_USE_RATE_LIMIT_PER_MIN", ENV_DEFAULT_RATE_LIMIT_PER_MINUTE, 1, 10_000),
  rateLimitPerHour: boundedIntConfig("CURSOR_USE_RATE_LIMIT_PER_HOUR", ENV_DEFAULT_RATE_LIMIT_PER_HOUR, 1, 100_000),
  quotaCooldownSeconds: boundedIntConfig("CURSOR_USE_QUOTA_COOLDOWN_SEC", ENV_DEFAULT_QUOTA_COOLDOWN_SECONDS, 5, 86_400),
  callerKeyHelper: nonEmptyStringConfig("CURSOR_USE_CALLER_KEY_HELPER"),
  sshBinOpt: nonEmptyStringConfig("CURSOR_USE_SSH_BIN"),
  recommendRolloverAfterSeconds: boundedIntOptionConfig("CURSOR_USE_RECOMMEND_ROLLOVER_AFTER_SEC", 60, 86_400),
  agentId: nonEmptyStringConfig("CURSOR_AGENT_ID"),
});

export const CursorUseEnvConfig: Config.Config<CursorUseEnv> = RawCursorUseEnvConfig.pipe(
  Config.map((raw): CursorUseEnv => {
    const homeBase = Option.getOrElse(raw.homeDir, () => homedir());
    const stateDir = Option.getOrElse(raw.explicitStateDir, () => join(homeBase, ".local", "state", "cursor-use"));
    return {
      apiKey: raw.apiKey,
      poolToken: raw.poolToken,
      explicitStateDir: raw.explicitStateDir,
      stateDir,
      rateLimitPerMinute: raw.rateLimitPerMinute,
      rateLimitPerHour: raw.rateLimitPerHour,
      quotaCooldownSeconds: raw.quotaCooldownSeconds,
      callerKeyHelper: raw.callerKeyHelper,
      sshBin: Option.getOrElse(raw.sshBinOpt, () => "ssh"),
      recommendRolloverAfterSeconds: raw.recommendRolloverAfterSeconds,
      agentId: raw.agentId,
    };
  }),
);

function fallbackCursorUseEnv(): CursorUseEnv {
  return {
    apiKey: Option.none(),
    poolToken: Option.none(),
    explicitStateDir: Option.none(),
    stateDir: join(homedir(), ".local", "state", "cursor-use"),
    rateLimitPerMinute: ENV_DEFAULT_RATE_LIMIT_PER_MINUTE,
    rateLimitPerHour: ENV_DEFAULT_RATE_LIMIT_PER_HOUR,
    quotaCooldownSeconds: ENV_DEFAULT_QUOTA_COOLDOWN_SECONDS,
    callerKeyHelper: Option.none(),
    sshBin: "ssh",
    recommendRolloverAfterSeconds: Option.none(),
    agentId: Option.none(),
  };
}

const defaultProcessConfigProvider = Effect.runSync(
  Effect.gen(function* () {
    return yield* ConfigProvider.ConfigProvider;
  }),
);

const evaluateCursorUseEnvConfig: Effect.Effect<CursorUseEnv> = Effect.gen(function* () {
  return yield* CursorUseEnvConfig;
}).pipe(Effect.orElseSucceed(fallbackCursorUseEnv));

export const isCustomConfigProviderActive: Effect.Effect<boolean> = Effect.gen(function* () {
  const activeProvider = yield* ConfigProvider.ConfigProvider;
  return activeProvider !== defaultProcessConfigProvider;
});

export const loadCursorUseEnv: Effect.Effect<CursorUseEnv> = Effect.gen(function* () {
  const activeProvider = yield* ConfigProvider.ConfigProvider;
  if (activeProvider === defaultProcessConfigProvider) {
    return yield* evaluateCursorUseEnvConfig.pipe(Effect.provide(makeEnvConfigLayer(process.env)));
  }
  return yield* evaluateCursorUseEnvConfig;
}).pipe(Effect.orElseSucceed(fallbackCursorUseEnv));

export const loadCursorApiKey: Effect.Effect<Option.Option<Redacted.Redacted<string>>> = loadCursorUseEnv.pipe(
  Effect.map((cfg) => cfg.apiKey),
);

export const hasConfiguredCursorApiKey: Effect.Effect<boolean> = loadCursorApiKey.pipe(
  Effect.map(Option.isSome),
);

export function makeEnvConfigLayer(
  env: Readonly<Record<string, string | undefined>>,
): Layer.Layer<never> {
  const clean: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) {
    if (typeof value === "string") {
      clean[key] = value;
    }
  }
  return ConfigProvider.layer(ConfigProvider.fromEnv({ env: clean }));
}

export function readCursorUseEnvSync(
  env: Readonly<Record<string, string | undefined>> = process.env,
): CursorUseEnv {
  return Effect.runSync(loadCursorUseEnv.pipe(Effect.provide(makeEnvConfigLayer(env))));
}
