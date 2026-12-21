import { lstatSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Effect, Schema } from "effect";
import { Fault, assertInput } from "../kernel/errors.ts";
import { THINKING_LEVELS, validateModelRolesConfig } from "../kernel/model-roles.ts";

const ConfigModelParam = Schema.Struct({ id: Schema.String, value: Schema.String });
const ConfigModel = Schema.Struct({
  id: Schema.String,
  params: Schema.optional(Schema.Array(ConfigModelParam)),
});
const ConfigWait = Schema.Struct({
  timeoutSeconds: Schema.optional(Schema.Number),
  intervalSeconds: Schema.optional(Schema.Number),
});
const ConfigStream = Schema.Struct({
  timeoutSeconds: Schema.optional(Schema.Number),
  reconnects: Schema.optional(Schema.Number),
});
const ConfigVm = Schema.Struct({
  tailscaleTag: Schema.optional(Schema.String),
  defaultTtlSeconds: Schema.optional(Schema.Number),
  sshUser: Schema.optional(Schema.String),
  sshUsers: Schema.optional(Schema.Array(Schema.String)),
  connectTimeoutSeconds: Schema.optional(Schema.Number),
});
const ConfigEnvironment = Schema.Struct({
  platform: Schema.optional(Schema.Literals(["linux", "macos", "windows"])),
  sshUser: Schema.optional(Schema.String),
  inboundSsh: Schema.optional(Schema.Boolean),
  ephemeralRoot: Schema.optional(Schema.String),
});
const ConfigQuotaPool = Schema.Struct({
  matchModels: Schema.optional(Schema.Array(Schema.String)),
  roles: Schema.optional(Schema.Array(Schema.String)),
});
const ConfigQuota = Schema.Struct({
  perMinuteLimit: Schema.optional(Schema.Number),
  perHourLimit: Schema.optional(Schema.Number),
  cooldownSeconds: Schema.optional(Schema.Number),
  pools: Schema.optional(Schema.Record(Schema.String, ConfigQuotaPool)),
});
const ModelRoleEntry = Schema.Union([Schema.String, Schema.Array(Schema.String)]);
export const UserConfigSchema = Schema.Struct({
  version: Schema.Literals([1, 2]),
  host: Schema.optional(Schema.String),
  defaultThinkingLevel: Schema.optional(Schema.Literals(THINKING_LEVELS)),
  model: Schema.optional(ConfigModel),
  modelRoles: Schema.optional(Schema.Record(Schema.String, ModelRoleEntry)),
  wait: Schema.optional(ConfigWait),
  stream: Schema.optional(ConfigStream),
  vm: Schema.optional(ConfigVm),
  environments: Schema.optional(Schema.Record(Schema.String, ConfigEnvironment)),
  quota: Schema.optional(ConfigQuota),
});
export type EnvironmentConfig = typeof ConfigEnvironment.Type;
export type QuotaPoolConfig = typeof ConfigQuotaPool.Type;
export type UserConfig = typeof UserConfigSchema.Type;
export type CursorUseConfig = UserConfig;

export const userConfigPath = (home = process.env.HOME || homedir()) => join(home, ".cursor-use", "config.json");

function validateInteger(value: number | undefined, name: string, minimum: number, maximum: number) {
  if (value === undefined) return;
  assertInput(Number.isInteger(value) && value >= minimum && value <= maximum, `${name} must be an integer from ${minimum} to ${maximum}.`);
}

export function validateTailscaleTag(tag: string, label = "tailscaleTag"): string {
  assertInput(
    /^tag:[A-Za-z0-9][A-Za-z0-9-]{0,62}$/.test(tag),
    `${label} must be a valid Tailscale tag like "tag:cursor-cloud".`,
  );
  return tag;
}

export const SSH_USER_RE = /^[A-Za-z_][A-Za-z0-9._-]{0,63}$/;

export function validateSshUser(user: string, label = "sshUser"): string {
  assertInput(
    SSH_USER_RE.test(user),
    `${label} must be a valid POSIX username.`,
  );
  return user;
}

export interface ParsedSshHost {
  readonly raw: string;
  readonly user?: string;
  readonly host: string;
  readonly port?: number;
  readonly target: string;
}

const SSH_HOST_NAME_RE = /^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$/;
const SSH_HOST_IPV6_RE = /^\[[0-9A-Fa-f:.]+\]$/;
const SSH_HOST_URL_RE = /^ssh:\/\/(?:([^@/\s?#]+)@)?(\[[0-9A-Fa-f:.]+\]|[^:/\s?#]+)(?::(\d{1,5}))?\/?$/;

export function parseSshHostUrl(raw: string, label = "--host"): ParsedSshHost {
  const trimmed = raw.trim();
  assertInput(
    trimmed.length > 0 && trimmed.length <= 512 && !/[\r\n\0\s]/.test(trimmed),
    `${label} must be a valid ssh://[user@]host[:port] URL without whitespace or control characters.`,
  );
  const match = SSH_HOST_URL_RE.exec(trimmed);
  assertInput(
    match !== null,
    `${label} must match ssh://[user@]host[:port] (got "${trimmed}").`,
  );
  const user = match![1];
  const host = match![2]!;
  const portStr = match![3];
  if (user !== undefined) {
    assertInput(
      SSH_USER_RE.test(user) && !user.startsWith("-"),
      `${label} username must be a valid POSIX username and must not start with "-".`,
    );
  }
  assertInput(
    !host.startsWith("-") && (SSH_HOST_NAME_RE.test(host) || SSH_HOST_IPV6_RE.test(host)),
    `${label} hostname "${host}" is invalid or contains disallowed characters.`,
  );
  let port: number | undefined;
  if (portStr !== undefined) {
    port = Number.parseInt(portStr, 10);
    assertInput(
      Number.isInteger(port) && port >= 1 && port <= 65535,
      `${label} port must be an integer between 1 and 65535.`,
    );
  }
  const normalizedHost = host.startsWith("[") ? host.slice(1, -1) : host;
  const target = user ? `${user}@${normalizedHost}` : normalizedHost;
  return {
    raw: trimmed,
    ...(user !== undefined ? { user } : {}),
    host: normalizedHost,
    ...(port !== undefined ? { port } : {}),
    target,
  };
}

export function validateSshHostUrl(raw: string, label = "host"): string {
  return parseSshHostUrl(raw, label).raw;
}

export function parseUserConfig(text: string, path = "~/.cursor-use/config.json"): UserConfig {
  try {
    const parsed = Schema.decodeUnknownSync(UserConfigSchema, { onExcessProperty: "error" })(JSON.parse(text));
    if (parsed.host !== undefined) {
      validateSshHostUrl(parsed.host, "Config host");
    }
    if (parsed.model) {
      assertInput(parsed.model.id.trim() === parsed.model.id && parsed.model.id.length > 0 && parsed.model.id.length <= 200, "Config model.id must be a non-empty exact model ID.");
      const params = parsed.model.params ?? [];
      assertInput(new Set(params.map((param) => param.id)).size === params.length && params.length <= 30, "Config model.params must contain at most 30 unique parameters.");
      for (const param of params) {
        assertInput(param.id.trim() === param.id && param.id.length > 0 && param.id.length <= 100, "Config model parameter IDs must be non-empty.");
        assertInput(param.value.length <= 500, "Config model parameter values must be at most 500 characters.");
      }
    }
    if (parsed.modelRoles) {
      validateModelRolesConfig(parsed.modelRoles);
    }
    validateInteger(parsed.wait?.timeoutSeconds, "Config wait.timeoutSeconds", 1, 3600);
    validateInteger(parsed.wait?.intervalSeconds, "Config wait.intervalSeconds", 1, 3600);
    validateInteger(parsed.stream?.timeoutSeconds, "Config stream.timeoutSeconds", 1, 3600);
    validateInteger(parsed.stream?.reconnects, "Config stream.reconnects", 0, 10);
    if (parsed.vm) {
      if (parsed.vm.tailscaleTag !== undefined) validateTailscaleTag(parsed.vm.tailscaleTag, "Config vm.tailscaleTag");
      validateInteger(parsed.vm.defaultTtlSeconds, "Config vm.defaultTtlSeconds", 60, 86400);
      if (parsed.vm.sshUser !== undefined) validateSshUser(parsed.vm.sshUser, "Config vm.sshUser");
      if (parsed.vm.sshUsers !== undefined) {
        assertInput(
          parsed.vm.sshUsers.length >= 1 && parsed.vm.sshUsers.length <= 8,
          "Config vm.sshUsers must contain between 1 and 8 usernames.",
        );
        for (const candidate of parsed.vm.sshUsers) {
          validateSshUser(candidate, "Config vm.sshUsers");
        }
        assertInput(
          new Set(parsed.vm.sshUsers).size === parsed.vm.sshUsers.length,
          "Config vm.sshUsers must not contain duplicate usernames.",
        );
      }
      validateInteger(parsed.vm.connectTimeoutSeconds, "Config vm.connectTimeoutSeconds", 1, 30);
    }
    if (parsed.environments) {
      const entries = Object.entries(parsed.environments);
      assertInput(entries.length <= 100, "Config environments must contain at most 100 entries.");
      for (const [envName, envCfg] of entries) {
        assertInput(
          envName.trim() === envName && envName.length > 0 && envName.length <= 255,
          `Config environments key "${envName}" must be 1 to 255 non-blank characters without leading or trailing whitespace.`,
        );
        if (envCfg.sshUser !== undefined) {
          validateSshUser(envCfg.sshUser, `Config environments.${envName}.sshUser`);
        }
        if (envCfg.ephemeralRoot !== undefined) {
          assertInput(
            envCfg.ephemeralRoot.trim() === envCfg.ephemeralRoot
              && envCfg.ephemeralRoot.length > 0
              && envCfg.ephemeralRoot.length <= 512
              && !/[\r\n\0]/.test(envCfg.ephemeralRoot),
            `Config environments.${envName}.ephemeralRoot must be a non-empty path of at most 512 characters.`,
          );
        }
      }
    }
    if (parsed.quota) {
      const checkQuotaInt = (val: number | undefined, label: string, min: number, max: number) => {
        if (val === undefined) return;
        if (!Number.isInteger(val) || val < min || val > max) {
          throw new Fault({ code: "INVALID_CONFIG", message: `${label} must be an integer from ${min} to ${max}.`, details: { path } });
        }
      };
      checkQuotaInt(parsed.quota.perMinuteLimit, "Config quota.perMinuteLimit", 1, 10000);
      checkQuotaInt(parsed.quota.perHourLimit, "Config quota.perHourLimit", 1, 100000);
      checkQuotaInt(parsed.quota.cooldownSeconds, "Config quota.cooldownSeconds", 5, 86400);
      if (parsed.quota.pools) {
        const poolEntries = Object.entries(parsed.quota.pools);
        if (poolEntries.length > 32) {
          throw new Fault({ code: "INVALID_CONFIG", message: "Config quota.pools must contain at most 32 entries.", details: { path } });
        }
        for (const [poolId, poolCfg] of poolEntries) {
          if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(poolId)) {
            throw new Fault({ code: "INVALID_CONFIG", message: `Config quota.pools key "${poolId}" must be a simple identifier.`, details: { path } });
          }
          if (poolCfg.matchModels !== undefined) {
            if (poolCfg.matchModels.length > 100) {
              throw new Fault({ code: "INVALID_CONFIG", message: `Config quota.pools.${poolId}.matchModels must contain at most 100 entries.`, details: { path } });
            }
            for (const pattern of poolCfg.matchModels) {
              if (pattern.trim() !== pattern || pattern.length === 0 || pattern.length > 200) {
                throw new Fault({ code: "INVALID_CONFIG", message: `Config quota.pools.${poolId}.matchModels entries must be non-empty strings of at most 200 characters.`, details: { path } });
              }
            }
          }
          if (poolCfg.roles !== undefined) {
            if (poolCfg.roles.length > 50) {
              throw new Fault({ code: "INVALID_CONFIG", message: `Config quota.pools.${poolId}.roles must contain at most 50 entries.`, details: { path } });
            }
            for (const role of poolCfg.roles) {
              if (role.trim() !== role || role.length === 0 || role.length > 100) {
                throw new Fault({ code: "INVALID_CONFIG", message: `Config quota.pools.${poolId}.roles entries must be non-empty strings of at most 100 characters.`, details: { path } });
              }
            }
          }
        }
      }
    }
    return parsed;
  } catch (error) {
    if (error instanceof Fault) throw error;
    throw new Fault({ code: "INVALID_CONFIG", message: "~/.cursor-use/config.json is not valid JSON or does not match version 1 or 2.", details: { path } });
  }
}

export function loadUserConfig(path = userConfigPath()): Effect.Effect<UserConfig, Fault> {
  return Effect.try({
    try: () => {
      let info: ReturnType<typeof lstatSync>;
      try {
        info = lstatSync(path);
      } catch (error) {
        if (error instanceof Error && "code" in error && error.code === "ENOENT") return { version: 1 } as UserConfig;
        throw error;
      }
      if (info.isSymbolicLink() || !info.isFile() || info.size > 64 * 1024) throw new Fault({ code: "INVALID_CONFIG", message: "~/.cursor-use/config.json must be a regular file of at most 64 KiB.", details: { path } });
      return parseUserConfig(readFileSync(path, "utf8"), path);
    },
    catch: (error) => error instanceof Fault ? error : new Fault({ code: "INVALID_CONFIG", message: "Unable to read ~/.cursor-use/config.json.", details: { path } }),
  });
}

export function tryLoadUserConfigSync(path = userConfigPath()): UserConfig | undefined {
  try {
    const info = lstatSync(path);
    if (info.isSymbolicLink() || !info.isFile() || info.size > 64 * 1024) return undefined;
    return parseUserConfig(readFileSync(path, "utf8"), path);
  } catch {
    return undefined;
  }
}

export function tryLoadQuotaConfigSync(path = userConfigPath()): UserConfig["quota"] | undefined {
  return tryLoadUserConfigSync(path)?.quota;
}
