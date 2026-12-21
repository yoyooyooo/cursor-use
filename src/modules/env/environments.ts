import { createHash } from "node:crypto";
import { Clock, Effect, Schema } from "effect";
import { tryLoadUserConfigSync, type EnvironmentConfig, type UserConfig } from "../../platform/config.ts";
import { CursorApi, type Method } from "../../platform/cursor-api.ts";
import { currentIsoTimestamp } from "../../kernel/clock.ts";
import { assertInput, Fault, redact, updateFault } from "../../kernel/errors.ts";
import { validateRepository } from "./launch-input.ts";
import * as S from "../../kernel/schemas.ts";

export type EnvironmentPlatform = "linux" | "macos" | "windows";
export type ResolvedEnvironmentCapabilities = {
  readonly platform: EnvironmentPlatform | "unknown";
  readonly inboundSsh: boolean;
  readonly sshUser?: string | undefined;
  readonly ephemeralRoot?: string | undefined;
};

const MAX_ENVIRONMENT_JSON_BYTES = 64 * 1024;
const MAX_ENVIRONMENT_REPOS = 300;
const MAX_SECRET_VALUE_BYTES = 4096;
const RESERVED_PROXY_SECRETS = new Set(["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"]);

function validate<A>(thunk: () => A): Effect.Effect<A, Fault> {
  return Effect.try({
    try: thunk,
    catch: (error) => error instanceof Fault ? error : new Fault({ code: "INVALID_INPUT", message: "Invalid command input." }),
  });
}

function request<A>(method: Method, path: string, schema: Schema.Codec<A>, body?: unknown) {
  return Effect.gen(function* () {
    const api = yield* CursorApi;
    const raw = yield* api.request(method, path, body);
    return yield* S.decode(schema, raw, path).pipe(
      Effect.mapError((error) => updateFault(error, { uncertain: method !== "GET" })),
    );
  });
}

const envPath = (id: string) => `/v1/environments/${encodeURIComponent(id)}`;

export function validateEnvironmentId(id: string): string {
  assertInput(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(id), "Expected a valid environment ID.");
  return id;
}

export function validateEnvironmentName(name: string): string {
  assertInput(
    name.trim() === name && name.length > 0 && name.length <= 255,
    "Environment name must be 1 to 255 non-blank characters without leading or trailing whitespace.",
  );
  return name;
}

export function normalizeEnvironmentRepos(
  repos: ReadonlyArray<string | { readonly url: string }>,
  options: { readonly allowEmpty: boolean; readonly minCount?: number | undefined } = { allowEmpty: false },
): Array<{ url: string }> {
  const minCount = options.minCount ?? (options.allowEmpty ? 0 : 1);
  assertInput(
    repos.length >= minCount && repos.length <= MAX_ENVIRONMENT_REPOS,
    minCount === 0
      ? `Environment repositories must contain at most ${MAX_ENVIRONMENT_REPOS} entries.`
      : `Environment repositories must contain between ${minCount} and ${MAX_ENVIRONMENT_REPOS} entries.`,
  );
  const seen = new Set<string>();
  const out: Array<{ url: string }> = [];
  for (const entry of repos) {
    const rawUrl = typeof entry === "string" ? entry : entry.url;
    const trimmed = rawUrl.trim().replace(/\/+$/, "");
    validateRepository(trimmed);
    const key = trimmed.toLowerCase();
    assertInput(!seen.has(key), `Duplicate repository URL in environment configuration: ${trimmed}`);
    seen.add(key);
    out.push({ url: trimmed });
  }
  return out;
}

export function parseAndNormalizeEnvironmentJson(rawJson: string): {
  readonly environmentJson: string;
  readonly parsedConfiguration: Record<string, unknown>;
  readonly configBytes: number;
  readonly configSha256: string;
} {
  const rawBytes = Buffer.byteLength(rawJson, "utf8");
  assertInput(rawBytes > 0 && rawBytes <= MAX_ENVIRONMENT_JSON_BYTES, `Environment JSON configuration must be 1 to ${MAX_ENVIRONMENT_JSON_BYTES} UTF-8 bytes.`);
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawJson);
  } catch {
    assertInput(false, "Environment configuration must be valid JSON.");
  }
  assertInput(
    typeof parsed === "object" && parsed !== null && !Array.isArray(parsed),
    "Environment configuration must be a top-level JSON object.",
  );
  const environmentJson = JSON.stringify(parsed, null, 2);
  const configBytes = Buffer.byteLength(environmentJson, "utf8");
  assertInput(configBytes <= MAX_ENVIRONMENT_JSON_BYTES, `Canonicalized environment JSON exceeds ${MAX_ENVIRONMENT_JSON_BYTES} bytes.`);
  const configSha256 = createHash("sha256").update(environmentJson, "utf8").digest("hex");
  return {
    environmentJson,
    parsedConfiguration: parsed as Record<string, unknown>,
    configBytes,
    configSha256,
  };
}

function pagination(limit: number, cursor?: string) {
  assertInput(Number.isInteger(limit) && limit >= 1 && limit <= 100, "Limit must be an integer between 1 and 100.");
  const query = new URLSearchParams({ limit: String(limit) });
  if (cursor) query.set("cursor", cursor);
  return query.toString();
}

function collectPages<A extends { id: string }>(
  load: (cursor?: string) => Effect.Effect<{ readonly items: ReadonlyArray<A>; readonly nextCursor?: string | null | undefined }, Fault, CursorApi>,
  cursor: string | undefined,
  options: { all?: boolean | undefined; maxPages?: number | undefined },
) {
  return Effect.gen(function* () {
    const maxPages = options.maxPages ?? 10;
    yield* validate(() => assertInput(Number.isInteger(maxPages) && maxPages >= 1 && maxPages <= 100, "max-pages must be between 1 and 100."));
    const items = new Map<string, A>();
    const seen = new Set<string>();
    if (cursor) seen.add(cursor);
    let next = cursor;
    let pages = 0;
    do {
      const page = yield* load(next).pipe(Effect.mapError((error) => updateFault(error, {
        details: { provider: error.details, partial: { items: [...items.values()], pages, nextCursor: next, complete: false } },
      })));
      pages++;
      for (const item of page.items) if (!items.has(item.id)) items.set(item.id, item);
      next = page.nextCursor ?? undefined;
      if (next && seen.has(next)) {
        return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor repeated a pagination cursor.", details: { pages, nextCursor: next } }));
      }
      if (next) seen.add(next);
    } while (options.all && next && pages < maxPages);
    return {
      items: [...items.values()],
      ...(next ? { nextCursor: next } : {}),
      pages,
      hasMore: Boolean(next),
      complete: !cursor && !next,
      truncated: Boolean(options.all && next),
      snapshot: false,
      source: "authoritative" as const,
      observedAt: yield* currentIsoTimestamp,
    };
  });
}

function boundedPoll<A, R>(
  timeoutSeconds: number,
  intervalSeconds: number,
  step: () => Effect.Effect<{ done: true; value: A } | { done: false }, Fault, R>,
  onTimeout: () => Fault,
) {
  return Effect.gen(function* () {
    yield* validate(() => {
      assertInput(Number.isInteger(timeoutSeconds) && timeoutSeconds >= 1 && timeoutSeconds <= 3600, "Timeout must be an integer between 1 and 3600 seconds.");
      assertInput(Number.isInteger(intervalSeconds) && intervalSeconds >= 1 && intervalSeconds <= 60, "Interval must be an integer between 1 and 60 seconds.");
    });
    const deadline = (yield* Clock.currentTimeMillis) + timeoutSeconds * 1000;
    while (true) {
      const next = yield* step();
      if (next.done) return next.value;
      const remaining = deadline - (yield* Clock.currentTimeMillis);
      if (remaining <= 0) return yield* Effect.fail(onTimeout());
      yield* Effect.sleep(Math.min(intervalSeconds * 1000, remaining));
    }
  });
}

export type EnvSelector = {
  readonly id?: string | undefined;
  readonly name?: string | undefined;
};

export type EnvPageOptions = {
  all?: boolean | undefined;
  maxPages?: number | undefined;
  query?: string | undefined;
  owner?: string | undefined;
  named?: boolean | undefined;
  repo?: string | undefined;
};

function normalizePlatformValue(raw: unknown): EnvironmentPlatform | undefined {
  if (typeof raw !== "string") return undefined;
  const lower = raw.trim().toLowerCase();
  if (lower === "linux" || lower === "macos" || lower === "windows") return lower;
  return undefined;
}

function extractEnvOverrides(
  name: string | undefined,
  config?: Pick<UserConfig, "environments"> | UserConfig["environments"],
): EnvironmentConfig | undefined {
  if (!name || !config) return undefined;
  if ("environments" in config && config.environments && typeof config.environments === "object") {
    return (config.environments as Readonly<Record<string, EnvironmentConfig>>)[name];
  }
  return (config as Readonly<Record<string, EnvironmentConfig>>)[name];
}

export function resolveEnvironmentCapabilities(
  envDetailOrName:
    | string
    | {
        readonly name?: string | undefined;
        readonly parsedConfiguration?: unknown;
        readonly environmentJson?: string | undefined;
      }
    | undefined,
  config?: Pick<UserConfig, "environments"> | UserConfig["environments"],
): ResolvedEnvironmentCapabilities {
  const name = typeof envDetailOrName === "string" ? envDetailOrName : envDetailOrName?.name;
  let parsedConfig: Record<string, unknown> | undefined;
  if (typeof envDetailOrName === "object" && envDetailOrName !== null) {
    if (
      typeof envDetailOrName.parsedConfiguration === "object"
      && envDetailOrName.parsedConfiguration !== null
      && !Array.isArray(envDetailOrName.parsedConfiguration)
    ) {
      parsedConfig = envDetailOrName.parsedConfiguration as Record<string, unknown>;
    } else if (typeof envDetailOrName.environmentJson === "string") {
      try {
        const parsed = JSON.parse(envDetailOrName.environmentJson) as unknown;
        if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
          parsedConfig = parsed as Record<string, unknown>;
        }
      } catch { /* ignore malformed JSON */ }
    }
  }

  const override = extractEnvOverrides(name, config);
  let platform: EnvironmentPlatform | "unknown" = "unknown";
  if (override?.platform) {
    platform = override.platform;
  } else if (parsedConfig) {
    const explicit = normalizePlatformValue(parsedConfig.platform);
    if (explicit) {
      platform = explicit;
    } else if (parsedConfig.macos !== undefined && parsedConfig.macos !== null) {
      platform = "macos";
    } else if (typeof parsedConfig.user === "string" && parsedConfig.user.trim().length > 0) {
      platform = "linux";
    }
  }

  const inboundSsh = override?.inboundSsh !== undefined
    ? override.inboundSsh
    : platform === "linux" || platform === "macos";

  const sshUser = override?.sshUser
    ?? (typeof parsedConfig?.user === "string" && parsedConfig.user.trim().length > 0
      ? parsedConfig.user.trim()
      : undefined);

  const ephemeralRoot = override?.ephemeralRoot;

  return {
    platform,
    inboundSsh,
    ...(sshUser !== undefined ? { sshUser } : {}),
    ...(ephemeralRoot !== undefined ? { ephemeralRoot } : {}),
  };
}

export function listEnvironments(
  limit = 20,
  cursor?: string,
  options: EnvPageOptions = {},
  config?: Pick<UserConfig, "environments"> | UserConfig["environments"],
) {
  const effectiveConfig = config ?? tryLoadUserConfigSync()?.environments;
  return collectPages((next) => Effect.gen(function* () {
    const query = yield* validate(() => {
      const params = new URLSearchParams(pagination(limit, next));
      if (options.query !== undefined) {
        assertInput(options.query.trim().length > 0 && options.query.length <= 255, "Environment query must be 1 to 255 non-blank characters.");
        params.set("query", options.query);
      }
      if (options.owner !== undefined) {
        assertInput(options.owner === "personal" || options.owner === "team", "Environment owner filter must be personal or team.");
        params.set("owner", options.owner);
      }
      if (options.named !== undefined) params.set("named", String(options.named));
      if (options.repo !== undefined) {
        assertInput(options.repo.trim().length > 0, "Environment repo filter must be non-empty.");
        params.set("repo", options.repo);
      }
      return params;
    });
    return yield* request("GET", `/v1/environments?${query}`, S.EnvironmentPage);
  }), cursor, options).pipe(
    Effect.map((page) => ({
      ...page,
      items: page.items.map((item) => {
        const caps = resolveEnvironmentCapabilities(item, effectiveConfig);
        return {
          ...item,
          platform: caps.platform,
          inboundSsh: caps.inboundSsh,
        };
      }),
      catalogAvailable: true,
    })),
  );
}

export function validateSelector(selector: EnvSelector) {
  assertInput((selector.id !== undefined) !== (selector.name !== undefined), "Provide exactly one of --id or --name.");
  if (selector.id !== undefined) validateEnvironmentId(selector.id);
  if (selector.name !== undefined) validateEnvironmentName(selector.name);
}

export function resolveEnvironmentId(selector: EnvSelector) {
  return Effect.gen(function* () {
    yield* validate(() => validateSelector(selector));
    if (selector.id !== undefined) return selector.id;
    const name = selector.name!;
    const listing = yield* listEnvironments(100, undefined, { all: true, maxPages: 10, query: name });
    const matches = listing.items.filter((item) => item.name === name);
    if (matches.length > 1) {
      return yield* Effect.fail(new Fault({
        code: "CONFLICT",
        message: `Multiple saved environments match "${name}". Disambiguate with --id.`,
        details: { name, matchingIds: matches.map((m) => m.id) },
      }));
    }
    if (!listing.complete) {
      return yield* Effect.fail(new Fault({
        code: "INCOMPLETE_CATALOG",
        message: `Environment catalog was truncated before "${name}" could be uniquely verified. Pass --id explicitly.`,
        details: { name, matchCountSoFar: matches.length, pages: listing.pages, truncated: listing.truncated },
      }));
    }
    if (matches.length === 0) {
      return yield* Effect.fail(new Fault({ code: "NOT_FOUND", message: `Saved environment "${name}" was not found.`, details: { name } }));
    }
    return matches[0]!.id;
  });
}

export function showEnvironment(
  selector: EnvSelector,
  config?: Pick<UserConfig, "environments"> | UserConfig["environments"],
) {
  return Effect.gen(function* () {
    const effectiveConfig = config ?? tryLoadUserConfigSync()?.environments;
    const envId = yield* resolveEnvironmentId(selector);
    const { environment, activeBuild } = yield* Effect.all({
      environment: request("GET", envPath(envId), S.EnvironmentItem),
      activeBuild: request("GET", `${envPath(envId)}/builds/active`, S.ActiveBuild),
    }, { concurrency: 2 });
    let buildDetail: typeof S.BuildDetail.Type | undefined;
    if (activeBuild.buildId) {
      const detailResult = yield* Effect.result(request("GET", `${envPath(envId)}/builds/${encodeURIComponent(activeBuild.buildId)}`, S.BuildDetail));
      if (detailResult._tag === "Success") buildDetail = detailResult.success;
    }
    let parsedConfiguration: unknown;
    if (environment.environmentJson) {
      try { parsedConfiguration = JSON.parse(environment.environmentJson); } catch { /* leave raw string */ }
    }
    const capabilities = resolveEnvironmentCapabilities(
      { name: environment.name, parsedConfiguration, environmentJson: environment.environmentJson },
      effectiveConfig,
    );
    return {
      ...environment,
      platform: capabilities.platform,
      inboundSsh: capabilities.inboundSsh,
      capabilities,
      ...(parsedConfiguration !== undefined ? { parsedConfiguration } : {}),
      activeBuild,
      ...(buildDetail ? { activeBuildDetail: buildDetail } : {}),
      catalogAvailable: true,
      source: "authoritative" as const,
      git: {
        source: "named-environment-snapshot" as const,
        promptDoesNotReplaceSnapshotRepos: true,
        envExclusiveOfRepoAndRef: true,
        authoritativeAfterLaunch: "agent.repos",
      },
    };
  });
}

export type CreateEnvironmentInput = {
  readonly owner?: string | undefined;
  readonly name: string;
  readonly repos?: ReadonlyArray<string | { readonly url: string }> | undefined;
  readonly noRepos?: boolean | undefined;
  readonly configJson?: string | undefined;
  readonly emptyConfig?: boolean | undefined;
};

function resolveCreatePlan(input: CreateEnvironmentInput) {
  const owner = input.owner ?? "personal";
  assertInput(owner === "personal" || owner === "team", "Environment --owner must be personal or team.");
  const name = validateEnvironmentName(input.name);
  const hasRepos = input.repos !== undefined && input.repos.length > 0;
  assertInput(
    hasRepos !== Boolean(input.noRepos),
    "Provide one or more repositories (--repo / --repos-file), or pass --no-repos explicitly for a repository-free environment.",
  );
  const repos = input.noRepos ? [] : normalizeEnvironmentRepos(input.repos ?? [], { allowEmpty: false });
  const hasConfig = input.configJson !== undefined;
  assertInput(
    hasConfig !== Boolean(input.emptyConfig),
    "Provide --config / --config-file, or pass --empty-config explicitly for an empty {} configuration.",
  );
  const config = parseAndNormalizeEnvironmentJson(input.emptyConfig ? "{}" : input.configJson!);
  return { owner, name, repos, ...config };
}

export function previewCreateEnvironment(input: CreateEnvironmentInput) {
  const plan = resolveCreatePlan(input);
  return {
    dryRun: true as const,
    remoteValidated: false as const,
    request: {
      owner: plan.owner,
      name: plan.name,
      repos: plan.repos,
      parsedConfiguration: plan.parsedConfiguration,
      configBytes: plan.configBytes,
      configSha256: plan.configSha256,
    },
  };
}

export function createEnvironment(input: CreateEnvironmentInput) {
  return Effect.gen(function* () {
    const plan = yield* validate(() => resolveCreatePlan(input));
    const created = yield* request("POST", "/v1/environments", S.EnvironmentItem, {
      owner: plan.owner,
      name: plan.name,
      repos: plan.repos,
      environmentJson: plan.environmentJson,
    });
    let parsedConfiguration: unknown = plan.parsedConfiguration;
    if (created.environmentJson) {
      try { parsedConfiguration = JSON.parse(created.environmentJson); } catch { /* preserve validated object */ }
    }
    return {
      ...created,
      parsedConfiguration,
      created: true as const,
    };
  });
}

export type BuildSettingsPatchInput = {
  readonly pullLatestCode?: string | undefined;
  readonly stalenessThresholdHours?: string | undefined;
  readonly installTimeoutMinutes?: string | undefined;
};

export type UpdateEnvironmentInput = EnvSelector & {
  readonly rename?: string | undefined;
  readonly configJson?: string | undefined;
  readonly repos?: ReadonlyArray<string | { readonly url: string }> | undefined;
  readonly buildSettings?: BuildSettingsPatchInput | undefined;
};

function resolveBuildSettingsPatch(input?: BuildSettingsPatchInput): Record<string, string | number | null> | undefined {
  if (!input) return undefined;
  const out: Record<string, string | number | null> = {};
  if (input.pullLatestCode !== undefined) {
    if (input.pullLatestCode === "default") {
      out.pullLatestCode = null;
    } else {
      assertInput(
        input.pullLatestCode === "when_stale" || input.pullLatestCode === "never",
        "--pull-latest-code must be when_stale, never, or default.",
      );
      out.pullLatestCode = input.pullLatestCode;
    }
  }
  if (input.stalenessThresholdHours !== undefined) {
    if (input.stalenessThresholdHours === "default") {
      out.stalenessThresholdHours = null;
    } else {
      assertInput(/^\d+$/.test(input.stalenessThresholdHours), "--staleness-hours must be an integer between 0 and 8760, or default.");
      const hours = Number(input.stalenessThresholdHours);
      assertInput(Number.isInteger(hours) && hours >= 0 && hours <= 8760, "--staleness-hours must be between 0 and 8760, or default.");
      out.stalenessThresholdHours = hours;
    }
  }
  if (input.installTimeoutMinutes !== undefined) {
    if (input.installTimeoutMinutes === "default") {
      out.installTimeoutMinutes = null;
    } else {
      assertInput(/^\d+$/.test(input.installTimeoutMinutes), "--install-timeout-minutes must be an integer between 5 and 300, or default.");
      const minutes = Number(input.installTimeoutMinutes);
      assertInput(Number.isInteger(minutes) && minutes >= 5 && minutes <= 300, "--install-timeout-minutes must be between 5 and 300, or default.");
      out.installTimeoutMinutes = minutes;
    }
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

function resolveUpdatePlan(input: UpdateEnvironmentInput) {
  validateSelector({ id: input.id, name: input.name });
  const rename = input.rename !== undefined ? validateEnvironmentName(input.rename) : undefined;
  const config = input.configJson !== undefined ? parseAndNormalizeEnvironmentJson(input.configJson) : undefined;
  const repos = input.repos !== undefined
    ? normalizeEnvironmentRepos(input.repos, { allowEmpty: false, minCount: 2 })
    : undefined;
  const buildSettingsPatch = resolveBuildSettingsPatch(input.buildSettings);
  assertInput(
    rename !== undefined || config !== undefined || repos !== undefined || buildSettingsPatch !== undefined,
    "Provide at least one field to update (--rename, --config / --config-file, --repo / --repos-file, or build settings).",
  );
  return {
    selector: { ...(input.id !== undefined ? { id: input.id } : {}), ...(input.name !== undefined ? { name: input.name } : {}) },
    rename,
    config,
    repos,
    buildSettingsPatch,
  };
}

export function previewUpdateEnvironment(input: UpdateEnvironmentInput) {
  const plan = resolveUpdatePlan(input);
  return {
    dryRun: true as const,
    remoteValidated: false as const,
    selector: plan.selector,
    ...(plan.rename !== undefined || plan.config !== undefined || plan.repos !== undefined
      ? {
          configPatch: {
            ...(plan.rename !== undefined ? { name: plan.rename } : {}),
            ...(plan.repos !== undefined ? { repos: plan.repos, carriesExistingConfigWhenOmitted: plan.config === undefined } : {}),
            ...(plan.config !== undefined
              ? {
                  parsedConfiguration: plan.config.parsedConfiguration,
                  configBytes: plan.config.configBytes,
                  configSha256: plan.config.configSha256,
                }
              : {}),
          },
        }
      : {}),
    ...(plan.buildSettingsPatch !== undefined ? { buildSettingsPatch: plan.buildSettingsPatch } : {}),
  };
}

export function updateEnvironment(input: UpdateEnvironmentInput) {
  return Effect.gen(function* () {
    const plan = yield* validate(() => resolveUpdatePlan(input));
    const envId = yield* resolveEnvironmentId(plan.selector);

    if (plan.rename !== undefined || plan.config !== undefined || plan.repos !== undefined) {
      let environmentJson = plan.config?.environmentJson;
      if (plan.repos !== undefined && environmentJson === undefined) {
        const current = yield* request("GET", envPath(envId), S.EnvironmentItem);
        if (!current.environmentJson) {
          return yield* Effect.fail(new Fault({
            code: "INVALID_INPUT",
            message: "Updating repositories requires an environmentJson configuration; pass --config or --config-file explicitly.",
          }));
        }
        environmentJson = current.environmentJson;
      }
      const patchBody: Record<string, unknown> = {
        ...(plan.rename !== undefined ? { name: plan.rename } : {}),
        ...(environmentJson !== undefined ? { environmentJson } : {}),
        ...(plan.repos !== undefined ? { repos: plan.repos } : {}),
      };
      yield* request("PATCH", envPath(envId), S.ObjectResponse, patchBody);
    }

    if (plan.buildSettingsPatch !== undefined) {
      yield* request("PATCH", envPath(envId), S.ObjectResponse, {
        buildSettings: plan.buildSettingsPatch,
      });
    }

    const refreshed = yield* showEnvironment({ id: envId });
    return {
      ...refreshed,
      updated: true as const,
    };
  });
}

export function deleteEnvironment(input: EnvSelector & { readonly confirm: boolean }) {
  return Effect.gen(function* () {
    yield* validate(() => {
      validateSelector({ id: input.id, name: input.name });
      assertInput(input.confirm === true, "Permanent environment deletion requires --confirm.");
    });
    const envId = yield* resolveEnvironmentId({ id: input.id, name: input.name });
    const response = yield* request("DELETE", envPath(envId), S.ObjectResponse);
    if (response.id !== undefined && response.id !== envId) {
      return yield* Effect.fail(new Fault({
        code: "PROVIDER_CONTRACT",
        message: "Delete response did not confirm the requested environment.",
        uncertain: true,
      }));
    }
    return { id: envId, deleted: true as const, response };
  });
}

export function listEnvironmentHistory(
  selector: EnvSelector,
  limit = 20,
  cursor?: string,
  options: { all?: boolean | undefined; maxPages?: number | undefined } = {},
) {
  return Effect.gen(function* () {
    yield* validate(() => {
      validateSelector(selector);
      pagination(limit, cursor);
    });
    const envId = yield* resolveEnvironmentId(selector);
    const page = yield* collectPages(
      (next) => request("GET", `${envPath(envId)}/history?${pagination(limit, next)}`, S.EnvironmentHistoryPage),
      cursor,
      options,
    );
    return { environmentId: envId, ...page };
  });
}

export function listEnvironmentBuilds(
  selector: EnvSelector,
  cursor?: string,
  options: { all?: boolean | undefined; maxPages?: number | undefined } = {},
) {
  return Effect.gen(function* () {
    yield* validate(() => validateSelector(selector));
    const envId = yield* resolveEnvironmentId(selector);
    const page = yield* collectPages(
      (next) => {
        const suffix = next ? `?${new URLSearchParams({ cursor: next })}` : "";
        return request("GET", `${envPath(envId)}/builds${suffix}`, S.EnvironmentBuildsPage);
      },
      cursor,
      options,
    );
    return { environmentId: envId, ...page };
  });
}

export type RebuildEnvironmentInput = {
  id?: string | undefined;
  name?: string | undefined;
  draft?: boolean | undefined;
  wait?: boolean | undefined;
  timeoutSeconds?: number | undefined;
  intervalSeconds?: number | undefined;
};

export function rebuildEnvironment(input: RebuildEnvironmentInput) {
  return Effect.gen(function* () {
    const envId = yield* resolveEnvironmentId({ id: input.id, name: input.name });
    const triggered = yield* request(
      "POST",
      `${envPath(envId)}/builds`,
      S.TriggeredBuild,
      input.draft ? { draft: true } : {},
    );
    if (!input.wait) {
      return {
        environmentId: triggered.environmentId,
        buildId: triggered.id,
        draft: Boolean(input.draft),
        waited: false,
        status: "TRIGGERED" as const,
      };
    }
    let initialNotFoundPolls = 0;
    const build = yield* boundedPoll(
      input.timeoutSeconds ?? 900,
      input.intervalSeconds ?? 5,
      () => Effect.gen(function* () {
        const current = yield* Effect.result(request("GET", `${envPath(envId)}/builds/${encodeURIComponent(triggered.id)}`, S.BuildDetail));
        if (current._tag === "Failure") {
          if (current.failure.code === "NOT_FOUND" && initialNotFoundPolls < 4) {
            initialNotFoundPolls++;
            return { done: false as const };
          }
          return yield* Effect.fail(current.failure);
        }
        const detail = current.success;
        if (detail.status === "IN_PROGRESS") return { done: false as const };
        if (detail.status === "SUCCEEDED" || detail.status === "SKIPPED") {
          return { done: true as const, value: detail };
        }
        return yield* Effect.fail(new Fault({
          code: "BUILD_UNSUCCESSFUL",
          message: `Environment build ended with ${detail.status}.`,
          details: { build: detail },
        }));
      }),
      () => new Fault({
        code: "WAIT_TIMEOUT",
        message: "Stopped waiting locally for the environment build. The remote build continues.",
        details: { environmentId: envId, buildId: triggered.id },
      }),
    );
    return {
      environmentId: triggered.environmentId,
      buildId: triggered.id,
      draft: Boolean(input.draft),
      waited: true,
      status: build.status,
      build,
    };
  });
}

export function validateSecretName(secretName: string): string {
  assertInput(
    /^[A-Za-z_][A-Za-z0-9_]{0,254}$/.test(secretName),
    "Secret name must be 1 to 255 ASCII letters, digits, or underscores, and must not start with a digit.",
  );
  const upper = secretName.toUpperCase();
  assertInput(!upper.includes("CURSOR_SANDBOX"), "Secret names containing CURSOR_SANDBOX are reserved by Cursor.");
  assertInput(!RESERVED_PROXY_SECRETS.has(upper), "Proxy variable names (HTTP_PROXY, HTTPS_PROXY, ALL_PROXY) are reserved by Cursor.");
  return secretName;
}

function validateSecretValue(value: string): { readonly value: string; readonly valueBytes: number } {
  const valueBytes = Buffer.byteLength(value, "utf8");
  assertInput(
    valueBytes >= 1 && valueBytes <= MAX_SECRET_VALUE_BYTES,
    `Secret value must be non-empty and at most ${MAX_SECRET_VALUE_BYTES} UTF-8 bytes.`,
  );
  return { value, valueBytes };
}

export function resolveSecretValueInput(options: {
  readonly valueStdin?: boolean | undefined;
  readonly rawStdin?: boolean | undefined;
  readonly fromEnv?: string | undefined;
  readonly stdinOverride?: string | Uint8Array | undefined;
  readonly isStdinTty?: boolean | undefined;
  readonly envRecord?: Readonly<Record<string, string | undefined>> | undefined;
}): Effect.Effect<string, Fault> {
  return Effect.gen(function* () {
    const hasStdin = Boolean(options.valueStdin);
    const hasFromEnv = options.fromEnv !== undefined;
    yield* validate(() => {
      assertInput(
        hasStdin !== hasFromEnv,
        "Provide secret value safely via exactly one of --value-stdin or --from-env <ENV_VAR> (inline CLI --value flags are not supported).",
      );
      if (!hasStdin && options.rawStdin) {
        assertInput(false, "--raw-stdin applies only with --value-stdin.");
      }
    });

    if (hasFromEnv) {
      const envKey = options.fromEnv!;
      yield* validate(() => assertInput(/^[A-Za-z_][A-Za-z0-9_]{0,254}$/.test(envKey), "Expected a valid environment variable name for --from-env."));
      const raw = (options.envRecord ?? process.env)[envKey];
      if (raw === undefined || raw.length === 0) {
        return yield* Effect.fail(new Fault({
          code: "INVALID_INPUT",
          message: `Environment variable "${envKey}" is unset or empty in the caller process.`,
        }));
      }
      yield* validate(() => validateSecretValue(raw));
      return raw;
    }

    let rawText: string;
    if (options.stdinOverride !== undefined) {
      rawText = typeof options.stdinOverride === "string"
        ? options.stdinOverride
        : Buffer.from(options.stdinOverride).toString("utf8");
    } else {
      const isTty = options.isStdinTty ?? Boolean(process.stdin.isTTY);
      yield* validate(() => assertInput(!isTty, "--value-stdin requires piped or redirected standard input (stdin is a TTY)."));
      rawText = yield* Effect.tryPromise({
        try: async () => {
          const chunks: Buffer[] = [];
          let total = 0;
          for await (const chunk of process.stdin) {
            const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
            total += buf.byteLength;
            if (total > MAX_SECRET_VALUE_BYTES + 2) {
              throw new Fault({
                code: "INVALID_INPUT",
                message: `Secret value exceeds maximum allowed size (${MAX_SECRET_VALUE_BYTES} UTF-8 bytes).`,
              });
            }
            chunks.push(buf);
          }
          return Buffer.concat(chunks).toString("utf8");
        },
        catch: (error) => error instanceof Fault ? error : new Fault({ code: "INVALID_INPUT", message: "Failed to read secret value from standard input." }),
      });
    }

    const normalized = options.rawStdin ? rawText : rawText.replace(/\r?\n$/, "");
    yield* validate(() => validateSecretValue(normalized));
    return normalized;
  });
}

export function listEnvironmentSecrets(selector: EnvSelector) {
  return Effect.gen(function* () {
    const envId = yield* resolveEnvironmentId(selector);
    const page = yield* request("GET", `${envPath(envId)}/secrets`, S.EnvironmentSecretPage);
    const sanitizedItems = page.items.map((item) => {
      const clean: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(item)) {
        if (k !== "value") clean[k] = v;
      }
      return clean;
    });
    return {
      environmentId: envId,
      items: sanitizedItems,
      valuesExposed: false as const,
      source: "authoritative" as const,
    };
  });
}

export type SetEnvironmentSecretInput = EnvSelector & {
  readonly secretName: string;
  readonly value: string;
  readonly type?: string | undefined;
  readonly repos?: ReadonlyArray<string | { readonly url: string }> | undefined;
  readonly versionId?: string | undefined;
};

export function setEnvironmentSecret(input: SetEnvironmentSecretInput) {
  return Effect.gen(function* () {
    const validated = yield* validate(() => {
      validateSelector({ id: input.id, name: input.name });
      const secretName = validateSecretName(input.secretName);
      const secretType = input.type ?? "runtime_secret";
      assertInput(
        secretType === "runtime_secret" || secretType === "environment_variable",
        "Secret --type must be runtime_secret or environment_variable (build_secret writes are not supported by Cursor v1 API).",
      );
      const { value, valueBytes } = validateSecretValue(input.value);
      const repos = input.repos && input.repos.length > 0
        ? normalizeEnvironmentRepos(input.repos, { allowEmpty: false }).map((r) => r.url)
        : undefined;
      if (input.versionId !== undefined) {
        assertInput(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(input.versionId), "Expected a valid secret version ID.");
      }
      return { secretName, secretType, value, valueBytes, repos, versionId: input.versionId };
    });

    const envId = yield* resolveEnvironmentId({ id: input.id, name: input.name });
    const query = validated.versionId ? `?${new URLSearchParams({ id: validated.versionId })}` : "";
    const body: Record<string, unknown> = {
      value: validated.value,
      type: validated.secretType,
      ...(validated.repos ? { repos: validated.repos } : {}),
    };

    const response = yield* request(
      "PUT",
      `${envPath(envId)}/secrets/${encodeURIComponent(validated.secretName)}${query}`,
      S.ObjectResponse,
      body,
    ).pipe(
      Effect.mapError((err) => updateFault(err, { message: redact(err.message, validated.value) })),
    );

    const sanitizedResponse: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(response)) {
      if (k !== "value") sanitizedResponse[k] = v;
    }

    return {
      environmentId: envId,
      name: validated.secretName,
      type: validated.secretType,
      valueBytes: validated.valueBytes,
      ...(validated.repos ? { repos: validated.repos } : {}),
      ...(validated.versionId ? { versionId: validated.versionId } : {}),
      updated: true as const,
      valuesExposed: false as const,
      ...(Object.keys(sanitizedResponse).length > 0 ? { secret: sanitizedResponse } : {}),
    };
  });
}

export function deleteEnvironmentSecret(input: EnvSelector & {
  readonly secretName: string;
  readonly versionId?: string | undefined;
  readonly confirm: boolean;
}) {
  return Effect.gen(function* () {
    const validated = yield* validate(() => {
      validateSelector({ id: input.id, name: input.name });
      const secretName = validateSecretName(input.secretName);
      assertInput(input.confirm === true, "Environment secret deletion requires --confirm.");
      if (input.versionId !== undefined) {
        assertInput(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(input.versionId), "Expected a valid secret version ID.");
      }
      return { secretName, versionId: input.versionId };
    });
    const envId = yield* resolveEnvironmentId({ id: input.id, name: input.name });
    const query = validated.versionId ? `?${new URLSearchParams({ id: validated.versionId })}` : "";
    const response = yield* request(
      "DELETE",
      `${envPath(envId)}/secrets/${encodeURIComponent(validated.secretName)}${query}`,
      S.ObjectResponse,
    );
    return {
      environmentId: envId,
      name: validated.secretName,
      ...(validated.versionId ? { versionId: validated.versionId } : {}),
      deleted: true as const,
      response,
    };
  });
}
