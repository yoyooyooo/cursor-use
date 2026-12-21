import { describe, expect, test } from "bun:test";
import { Effect, Stream } from "effect";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";
import {
  createEnvironment,
  deleteEnvironment,
  deleteEnvironmentSecret,
  listEnvironmentBuilds,
  listEnvironmentHistory,
  listEnvironments,
  listEnvironmentSecrets,
  previewCreateEnvironment,
  previewUpdateEnvironment,
  resolveEnvironmentCapabilities,
  resolveSecretValueInput,
  setEnvironmentSecret,
  showEnvironment,
  updateEnvironment,
} from "../src/modules/env/environments.ts";

function makeEnvFixture() {
  const calls: Array<{ method: string; path: string; body?: unknown }> = [];
  const envs = new Map<string, Record<string, unknown>>([
    ["env-1", {
      id: "env-1",
      name: "tts",
      owner: "personal",
      repos: [{ url: "https://github.com/example/kit" }],
      environmentJson: JSON.stringify({ install: "bash install.sh", start: "bash start.sh" }, null, 2),
      buildSettings: { pullLatestCode: "when_stale", stalenessThresholdHours: null, installTimeoutMinutes: null },
    }],
    ["env-multi", {
      id: "env-multi",
      name: "multi",
      owner: "team",
      repos: [{ url: "https://github.com/example/a" }, { url: "https://github.com/example/b" }],
      environmentJson: JSON.stringify({ install: "bun install" }, null, 2),
      buildSettings: { pullLatestCode: "when_stale", stalenessThresholdHours: 24, installTimeoutMinutes: 90 },
    }],
  ]);

  const api: typeof CursorApi.Service = {
    events: () => Stream.die("unexpected"),
    request: (method, path, body) => Effect.gen(function* () {
      calls.push({ method, path, body });
      const url = new URL(`https://api.cursor.com${path}`);
      if (method === "GET" && url.pathname === "/v1/environments") {
        const q = url.searchParams.get("query");
        const items = [...envs.values()].filter((e) => !q || String(e.name ?? "").includes(q));
        return { items };
      }
      if (method === "POST" && url.pathname === "/v1/environments") {
        const b = body as Record<string, unknown>;
        const created = {
          id: "env-created",
          owner: b.owner,
          name: b.name,
          repos: b.repos,
          environmentJson: b.environmentJson,
          createdAt: "2026-12-16T00:00:00.000Z",
        };
        envs.set("env-created", created);
        return created;
      }
      const envMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)$/);
      if (envMatch) {
        const id = decodeURIComponent(envMatch[1]!);
        const existing = envs.get(id);
        if (!existing) return yield* Effect.fail(new Fault({ code: "NOT_FOUND", message: "Not found", status: 404 }));
        if (method === "GET") return existing;
        if (method === "PATCH") {
          const b = body as Record<string, unknown>;
          if (b.buildSettings) {
            existing.buildSettings = { ...(existing.buildSettings as Record<string, unknown>), ...(b.buildSettings as Record<string, unknown>) };
          } else {
            if (b.name !== undefined) existing.name = b.name;
            if (b.environmentJson !== undefined) existing.environmentJson = b.environmentJson;
            if (b.repos !== undefined) existing.repos = b.repos;
          }
          return {};
        }
        if (method === "DELETE") {
          envs.delete(id);
          return { id };
        }
      }
      const activeMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)\/builds\/active$/);
      if (method === "GET" && activeMatch) {
        return { type: "universal_image" };
      }
      const buildsMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)\/builds$/);
      if (method === "GET" && buildsMatch) {
        return {
          items: [{ id: "bld-1", environmentId: decodeURIComponent(buildsMatch[1]!), status: "SUCCEEDED" }],
        };
      }
      const historyMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)\/history$/);
      if (method === "GET" && historyMatch) {
        return {
          items: [{ id: "hist-1", kind: "created", source: "api", current: true }],
        };
      }
      const secretsListMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)\/secrets$/);
      if (method === "GET" && secretsListMatch) {
        return {
          items: [{ id: "secv_1", name: "MY_TOKEN", type: "runtime_secret", repos: [] }],
          nextCursor: null,
        };
      }
      const secretItemMatch = url.pathname.match(/^\/v1\/environments\/([^/]+)\/secrets\/([^/]+)$/);
      if (secretItemMatch) {
        const secretName = decodeURIComponent(secretItemMatch[2]!);
        if (method === "PUT") {
          const b = body as { value: string; type: string };
          if (secretName === "ECHO_FAIL") {
            return yield* Effect.fail(new Fault({
              code: "PROVIDER_ERROR",
              message: `400 PUT: rejected secret payload ${b.value}`,
              status: 400,
            }));
          }
          return { id: "secv_new", name: secretName, type: b.type, value: b.value };
        }
        if (method === "DELETE") {
          return { deleted: true, id: url.searchParams.get("id") ?? "secv_new" };
        }
      }
      return yield* Effect.fail(new Fault({ code: "NOT_FOUND", message: `Unhandled ${method} ${path}`, status: 404 }));
    }),
  };

  return {
    calls,
    envs,
    run: <A>(effect: Effect.Effect<A, Fault, CursorApi>) => Effect.runPromise(effect.pipe(Effect.provideService(CursorApi, api))),
  };
}

describe("environments full lifecycle & secrets", () => {
  test("previewCreateEnvironment and createEnvironment normalize repos and environmentJson", async () => {
    const preview = previewCreateEnvironment({
      name: "tts",
      repos: ["https://github.com/example/kit/"],
      configJson: `{"install":"bash ops/install.sh","start":"bash ops/start.sh"}`,
    });
    expect(preview).toMatchObject({
      dryRun: true,
      remoteValidated: false,
      request: {
        owner: "personal",
        name: "tts",
        repos: [{ url: "https://github.com/example/kit" }],
        parsedConfiguration: { install: "bash ops/install.sh", start: "bash ops/start.sh" },
      },
    });

    expect(() => previewCreateEnvironment({ name: "tts", configJson: "{}" })).toThrow();
    expect(() => previewCreateEnvironment({
      name: "tts",
      repos: ["https://github.com/example/kit", "https://github.com/Example/Kit"],
      configJson: "{}",
    })).toThrow();

    const f = makeEnvFixture();
    const created = await f.run(createEnvironment({
      owner: "personal",
      name: "tts-2",
      repos: ["https://github.com/example/kit"],
      configJson: `{"install":"bash ops/install.sh"}`,
    }));
    expect(created).toMatchObject({
      id: "env-created",
      name: "tts-2",
      created: true,
      parsedConfiguration: { install: "bash ops/install.sh" },
    });
  });

  test("updateEnvironment sequences config PATCH and buildSettings PATCH separately and preserves config on multi-repo edits", async () => {
    const preview = previewUpdateEnvironment({
      name: "tts",
      configJson: `{"install":"bash install-v2.sh"}`,
      buildSettings: { installTimeoutMinutes: "180", pullLatestCode: "when_stale" },
    });
    expect(preview).toMatchObject({
      dryRun: true,
      configPatch: { parsedConfiguration: { install: "bash install-v2.sh" } },
      buildSettingsPatch: { installTimeoutMinutes: 180, pullLatestCode: "when_stale" },
    });

    // Single-repo update rejected per Cursor v1 multi-repo constraint
    expect(() => previewUpdateEnvironment({
      name: "multi",
      repos: ["https://github.com/example/only-one"],
    })).toThrow();

    const f = makeEnvFixture();
    const updated = await f.run(updateEnvironment({
      name: "tts",
      configJson: `{"install":"bash install-v2.sh","start":"bash start.sh"}`,
      buildSettings: { installTimeoutMinutes: "150", stalenessThresholdHours: "default" },
    }));
    expect(updated).toMatchObject({
      id: "env-1",
      updated: true,
      parsedConfiguration: { install: "bash install-v2.sh", start: "bash start.sh" },
      buildSettings: { installTimeoutMinutes: 150, stalenessThresholdHours: null },
    });
    const patches = f.calls.filter((c) => c.method === "PATCH");
    expect(patches).toHaveLength(2);
    expect(patches[0]!.body).toHaveProperty("environmentJson");
    expect(patches[0]!.body).not.toHaveProperty("buildSettings");
    expect(patches[1]!.body).toEqual({ buildSettings: { installTimeoutMinutes: 150, stalenessThresholdHours: null } });

    // Multi-repo replacement without --config carries existing environmentJson automatically
    await f.run(updateEnvironment({
      id: "env-multi",
      repos: ["https://github.com/example/a", "https://github.com/example/c"],
    }));
    const lastPatch = f.calls.filter((c) => c.method === "PATCH").pop()!;
    expect(lastPatch.body).toMatchObject({
      repos: [{ url: "https://github.com/example/a" }, { url: "https://github.com/example/c" }],
      environmentJson: JSON.stringify({ install: "bun install" }, null, 2),
    });
  });

  test("history, builds, and deleteEnvironment (--confirm required) work deterministically", async () => {
    const f = makeEnvFixture();
    const hist = await f.run(listEnvironmentHistory({ name: "tts" }));
    expect(hist).toMatchObject({ environmentId: "env-1", items: [{ id: "hist-1", kind: "created" }] });

    const builds = await f.run(listEnvironmentBuilds({ id: "env-1" }));
    expect(builds).toMatchObject({ environmentId: "env-1", items: [{ id: "bld-1", status: "SUCCEEDED" }] });

    const noConfirm = await f.run(Effect.result(deleteEnvironment({ id: "env-1", confirm: false })));
    expect(noConfirm._tag).toBe("Failure");

    const del = await f.run(deleteEnvironment({ id: "env-1", confirm: true }));
    expect(del).toMatchObject({ id: "env-1", deleted: true });
  });

  test("secrets list/set/delete enforce zero-leakage redaction, reserved-name guards, and confirmation", async () => {
    const fromEnvVal = await Effect.runPromise(resolveSecretValueInput({
      fromEnv: "TEST_SECRET_VAR",
      envRecord: { TEST_SECRET_VAR: "super-secret-value-999" },
    }));
    expect(fromEnvVal).toBe("super-secret-value-999");

    const stdinVal = await Effect.runPromise(resolveSecretValueInput({
      valueStdin: true,
      stdinOverride: "piped-secret\n",
    }));
    expect(stdinVal).toBe("piped-secret");

    const f = makeEnvFixture();
    const listed = await f.run(listEnvironmentSecrets({ name: "tts" }));
    expect(listed).toMatchObject({ environmentId: "env-1", valuesExposed: false, items: [{ name: "MY_TOKEN" }] });

    // Reserved secret names and build_secret writes fail closed locally
    const badProxy = await f.run(Effect.result(setEnvironmentSecret({
      id: "env-1",
      secretName: "HTTPS_PROXY",
      value: "http://proxy",
    })));
    expect(badProxy._tag).toBe("Failure");

    const badSandbox = await f.run(Effect.result(setEnvironmentSecret({
      id: "env-1",
      secretName: "MY_CURSOR_SANDBOX_VAR",
      value: "abc",
    })));
    expect(badSandbox._tag).toBe("Failure");

    const badBuildType = await f.run(Effect.result(setEnvironmentSecret({
      id: "env-1",
      secretName: "VALID_KEY",
      value: "abc",
      type: "build_secret",
    })));
    expect(badBuildType._tag).toBe("Failure");

    // Response value is stripped and error messages redact secret values
    const saved = await f.run(setEnvironmentSecret({
      id: "env-1",
      secretName: "NOTION_TOKEN",
      value: "ntn_live_secret_123456",
      type: "runtime_secret",
    }));
    expect(JSON.stringify(saved)).not.toContain("ntn_live_secret_123456");
    expect(saved).toMatchObject({ environmentId: "env-1", name: "NOTION_TOKEN", valueBytes: 22, updated: true });

    const echoedErr = await f.run(Effect.result(setEnvironmentSecret({
      id: "env-1",
      secretName: "ECHO_FAIL",
      value: "ultra_sensitive_token_xyz",
    })));
    expect(echoedErr._tag).toBe("Failure");
    if (echoedErr._tag === "Failure") {
      expect(echoedErr.failure.message).not.toContain("ultra_sensitive_token_xyz");
      expect(echoedErr.failure.message).toContain("[REDACTED]");
    }

    const delSecret = await f.run(deleteEnvironmentSecret({
      id: "env-1",
      secretName: "NOTION_TOKEN",
      versionId: "secv_new",
      confirm: true,
    }));
    expect(delSecret).toMatchObject({ environmentId: "env-1", name: "NOTION_TOKEN", versionId: "secv_new", deleted: true });
  });

  test("resolveEnvironmentCapabilities enforces precedence and normalizes list/show output", async () => {
    // 1. Explicit config override wins over parsedConfiguration
    expect(resolveEnvironmentCapabilities(
      { name: "my-win", parsedConfiguration: { platform: "linux", user: "ubuntu" } },
      { "my-win": { platform: "windows", inboundSsh: false, sshUser: "winuser", ephemeralRoot: "C:/Temp/ephem" } },
    )).toEqual({
      platform: "windows",
      inboundSsh: false,
      sshUser: "winuser",
      ephemeralRoot: "C:/Temp/ephem",
    });

    // 2. parsedConfiguration.platform authoritative
    expect(resolveEnvironmentCapabilities({
      name: "win-env",
      parsedConfiguration: { platform: "windows" },
    })).toEqual({ platform: "windows", inboundSsh: false });

    // 3. parsedConfiguration.macos -> macos, inboundSsh true
    expect(resolveEnvironmentCapabilities({
      name: "mac-env",
      parsedConfiguration: { macos: { version: "15" } },
    })).toEqual({ platform: "macos", inboundSsh: true });

    // 4. parsedConfiguration.user without platform -> linux, inboundSsh true
    expect(resolveEnvironmentCapabilities({
      name: "lin-env",
      parsedConfiguration: { user: "ubuntu" },
    })).toEqual({ platform: "linux", inboundSsh: true, sshUser: "ubuntu" });

    // 5. Unknown when no hints
    expect(resolveEnvironmentCapabilities({ name: "plain", parsedConfiguration: {} })).toEqual({
      platform: "unknown",
      inboundSsh: false,
    });

    const f = makeEnvFixture();
    f.envs.set("env-mac", {
      id: "env-mac",
      name: "my-mac",
      owner: "personal",
      environmentJson: JSON.stringify({ macos: { image: "base" } }),
    });
    const list = await f.run(listEnvironments(20, undefined, {}, { tts: { platform: "linux", inboundSsh: true } }));
    const ttsItem = list.items.find((i) => i.id === "env-1");
    const macItem = list.items.find((i) => i.id === "env-mac");
    expect(ttsItem).toMatchObject({ platform: "linux", inboundSsh: true });
    expect(macItem).toMatchObject({ platform: "macos", inboundSsh: true });

    const shown = await f.run(showEnvironment({ id: "env-mac" }));
    expect(shown).toMatchObject({ platform: "macos", inboundSsh: true });
  });
});
