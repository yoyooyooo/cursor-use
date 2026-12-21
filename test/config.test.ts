import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect } from "effect";
import { loadUserConfig, parseUserConfig, userConfigPath } from "../src/platform/config.ts";

test("user config parses v1 selected model variant and wait limits", () => {
  const config = parseUserConfig(JSON.stringify({
    version: 1,
    model: { id: "grok-4.6", params: [{ id: "effort", value: "xhigh" }, { id: "fast", value: "false" }] },
    wait: { timeoutSeconds: 900, intervalSeconds: 5 },
  }));
  expect(config).toEqual({
    version: 1,
    model: { id: "grok-4.6", params: [{ id: "effort", value: "xhigh" }, { id: "fast", value: "false" }] },
    wait: { timeoutSeconds: 900, intervalSeconds: 5 },
  });
});

test("user config v2 parses OMP-style modelRoles, @role pointers, and defaultThinkingLevel", () => {
  const config = parseUserConfig(JSON.stringify({
    version: 2,
    defaultThinkingLevel: "high",
    modelRoles: {
      worker: ["grok-4.7:high"],
      planner: ["grok-4.7:high"],
      reviewer: ["grok-4.7:high"],
      flash: ["deepseek-v41-flash-1017:max"],
      default: "@worker",
      plan: "@planner",
      review: "@reviewer",
      smol: "@flash",
    },
    wait: { timeoutSeconds: 900, intervalSeconds: 5 },
  }));
  expect(config.version).toBe(2);
  expect(config.defaultThinkingLevel).toBe("high");
  expect(config.modelRoles?.default).toBe("@worker");
});

test("user config parses vm discovery defaults and rejects invalid Tailscale tags or POSIX usernames", () => {
  const config = parseUserConfig(JSON.stringify({
    version: 2,
    vm: {
      tailscaleTag: "tag:cursor-cloud",
      defaultTtlSeconds: 1800,
      sshUser: "ubuntu",
      connectTimeoutSeconds: 4,
    },
  }));
  expect(config.vm).toEqual({
    tailscaleTag: "tag:cursor-cloud",
    defaultTtlSeconds: 1800,
    sshUser: "ubuntu",
    connectTimeoutSeconds: 4,
  });
  expect(() => parseUserConfig(JSON.stringify({ version: 2, vm: { tailscaleTag: "cursor-cloud" } }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({ version: 2, vm: { sshUser: "-oProxyCommand=evil" } }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({ version: 2, vm: { defaultTtlSeconds: 10 } }))).toThrow();

  const multiUserCfg = parseUserConfig(JSON.stringify({
    version: 2,
    vm: {
      tailscaleTag: "tag:cursor-cloud",
      sshUser: "ubuntu",
      sshUsers: ["ubuntu", "lume"],
    },
  }));
  expect(multiUserCfg.vm?.sshUsers).toEqual(["ubuntu", "lume"]);
  expect(() => parseUserConfig(JSON.stringify({ version: 2, vm: { sshUsers: [] } }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({ version: 2, vm: { sshUsers: ["ubuntu", "-bad"] } }))).toThrow();
});

test("modelRoles rejects dangling @role pointers and circular references at parse time", () => {
  expect(() => parseUserConfig(JSON.stringify({
    version: 2,
    modelRoles: { default: "@missing" },
  }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({
    version: 2,
    modelRoles: { a: "@b", b: "@a" },
  }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({
    version: 2,
    modelRoles: { "@badkey": "grok-4.7" },
  }))).toThrow();
});

test("missing user config is an empty versioned configuration", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-config-test-"));
  const result = await Effect.runPromise(loadUserConfig(userConfigPath(home)));
  expect(result).toEqual({ version: 1 });
});

test("unknown fields and invalid values fail before command execution", () => {
  expect(() => parseUserConfig(JSON.stringify({ version: 1, apiKey: "secret" }))).toThrow();
  expect(() => parseUserConfig(JSON.stringify({ version: 1, model: { id: "grok-4.6", params: [{ id: "fast", value: "sometimes" }] } }))).not.toThrow();
  expect(() => parseUserConfig(JSON.stringify({ version: 1, wait: { timeoutSeconds: 0 } }))).toThrow();
});

test("config file is bounded and must be a regular file", async () => {
  const home = mkdtempSync(join(tmpdir(), "cursor-use-config-test-"));
  const directory = join(home, ".cursor-use");
  mkdirSync(directory);
  const path = join(directory, "config.json");
  writeFileSync(path, "x".repeat(64 * 1024 + 1));
  const result = await Effect.runPromise(Effect.result(loadUserConfig(path)));
  expect(result._tag).toBe("Failure");
});
