import { expect, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { Effect } from "effect";
import manifest from "../package.json";
import * as S from "../src/kernel/schemas.ts";

const catalog: Readonly<Record<string, string>> = manifest.workspaces.catalog;

test("dependency and override declarations resolve through exact catalog entries", () => {
  for (const [name, reference] of Object.entries({
    ...manifest.dependencies,
    ...manifest.devDependencies,
    ...manifest.overrides,
  })) {
    expect(reference).toBe("catalog:");
    expect(catalog[name]).toMatch(/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/);
  }
});

test("installed versions agree with the catalog, including the Effect transitive package", async () => {
  for (const [name, version] of Object.entries(catalog)) {
    const metadata: { name: string; version: string } = JSON.parse(
      await readFile(new URL(`../node_modules/${name}/package.json`, import.meta.url), "utf8"),
    );
    expect({ name: metadata.name, version: metadata.version }).toEqual({ name, version });
  }

  expect(catalog["@effect/platform-bun"]).toBe(catalog["effect"]);
  expect(catalog["@effect/platform-node-shared"]).toBe(catalog["effect"]);
  expect(catalog["effect"]).toMatch(/^4\.\d+\.\d+$/);
});

test("Effect v4 stable OpenStruct schemas preserve forward-compatible provider fields at top level and nested structs", async () => {
  const decoded = await Effect.runPromise(
    S.decode(
      S.CreatedAgent,
      {
        agent: {
          id: "bc-test-agent",
          futureAgentField: { tier: "enterprise" },
          env: { type: "cloud", id: "env-1", futureEnvFlag: true },
        },
        run: {
          id: "run-test-1",
          agentId: "bc-test-agent",
          status: "RUNNING",
          futureRunMetric: 42,
        },
        futureTopLevelEnvelopeField: "preserved",
      },
      "POST /v1/agents",
    ),
  );

  expect(decoded).toEqual({
    agent: {
      id: "bc-test-agent",
      futureAgentField: { tier: "enterprise" },
      env: { type: "cloud", id: "env-1", futureEnvFlag: true },
    },
    run: {
      id: "run-test-1",
      agentId: "bc-test-agent",
      status: "RUNNING",
      futureRunMetric: 42,
    },
    futureTopLevelEnvelopeField: "preserved",
  });
});

test("bun.lock uses canonical registry entries and THIRD_PARTY_NOTICES.md matches locked production closure", async () => {
  const lockRaw = await readFile(new URL("../bun.lock", import.meta.url), "utf8");
  expect(lockRaw).not.toContain("npmmirror");

  const lockJson = JSON.parse(lockRaw.replace(/,(\s*[}\]])/g, "$1")) as {
    workspaces: { "": { dependencies: Record<string, string> } };
    packages: Record<string, [string, string, { dependencies?: Record<string, string>; optionalDependencies?: Record<string, string> }?]>;
  };

  const prodClosure = new Map<string, string>();
  const queue = Object.keys(lockJson.workspaces[""].dependencies);
  while (queue.length > 0) {
    const pkgName = queue.shift()!;
    if (prodClosure.has(pkgName)) continue;
    const entry = lockJson.packages[pkgName];
    expect(entry).toBeDefined();
    const [ident, tarballUrl, meta] = entry!;
    expect(tarballUrl).toBe("");
    const atIdx = ident.lastIndexOf("@");
    prodClosure.set(pkgName, ident.slice(atIdx + 1));
    for (const dep of [
      ...Object.keys(meta?.dependencies ?? {}),
      ...Object.keys(meta?.optionalDependencies ?? {}),
    ]) {
      if (!prodClosure.has(dep)) queue.push(dep);
    }
  }

  const notices = await readFile(new URL("../THIRD_PARTY_NOTICES.md", import.meta.url), "utf8");
  const noticedPackages = new Map<string, string>();
  for (const line of notices.split("\n")) {
    const match = /^\|\s*`([^`]+)`\s*\|\s*([0-9A-Za-z.-]+)\s*\|/.exec(line);
    if (match) {
      noticedPackages.set(match[1]!, match[2]!);
    }
  }

  expect(Object.fromEntries([...noticedPackages.entries()].sort())).toEqual(
    Object.fromEntries([...prodClosure.entries()].sort()),
  );
});
