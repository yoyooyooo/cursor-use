import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, normalize, relative } from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = fileURLToPath(new URL("../", import.meta.url));
const srcRoot = join(repoRoot, "src");
const transpiler = new Bun.Transpiler({ loader: "ts" });

function collectTsFiles(dir: string): string[] {
  const results: string[] = [];
  for (const entry of readdirSync(dir)) {
    const full = join(dir, entry);
    const st = statSync(full);
    if (st.isDirectory()) {
      results.push(...collectTsFiles(full));
    } else if (entry.endsWith(".ts") || entry.endsWith(".tsx")) {
      results.push(relative(repoRoot, full).replaceAll("\\", "/"));
    }
  }
  return results.sort();
}

const LAYER_RANK: Readonly<Record<string, number>> = {
  kernel: 0,
  platform: 1,
  modules: 2,
  workflows: 3,
  host: 4,
  main: 5,
};

function layerOf(relPath: string): { readonly name: string; readonly rank: number } {
  if (relPath === "src/main.ts") return { name: "main", rank: LAYER_RANK.main! };
  const parts = relPath.split("/");
  const top = parts[1] ?? "";
  const rank = LAYER_RANK[top];
  if (rank === undefined) {
    throw new Error(`Unexpected top-level placement under src/: ${relPath}`);
  }
  return { name: top, rank };
}

const COMMENT_OR_STRING_RE =
  /\/\*[\s\S]*?\*\/|\/\/[^\r\n]*|\x22(?:\\.|[^\x22\\])*\x22|\x27(?:\\.|[^\x27\\])*\x27|\x60(?:\\.|[^\x60\\])*\x60/g;

function stripCommentsAndQuotedStrings(code: string): string {
  return code.replace(COMMENT_OR_STRING_RE, (match) => (match.startsWith("/") ? " " : '""'));
}

function resolveInternalTarget(fromFile: string, spec: string, fileSet: ReadonlySet<string>): string | undefined {
  if (!spec.startsWith(".")) return undefined;
  const base = normalize(join(dirname(fromFile), spec)).replaceAll("\\", "/");
  for (const candidate of [base, `${base}.ts`, `${base}.tsx`, `${base}/index.ts`, `${base}/index.tsx`]) {
    if (fileSet.has(candidate)) return candidate;
  }
  return undefined;
}

describe("five-layer unidirectional architecture & zero-cycle DAG", () => {
  const files = collectTsFiles(srcRoot);

  test("every src file resides in main.ts or one of the five canonical layers (kernel, platform, modules, workflows, host)", () => {
    expect(files.length).toBeGreaterThanOrEqual(30);
    const checkIgnore = Bun.spawnSync(["git", "check-ignore", ...files], {
      cwd: repoRoot,
      stdout: "pipe",
      stderr: "pipe",
    });
    const ignored = new TextDecoder().decode(checkIgnore.stdout).trim();
    expect(ignored).toBe("");
    for (const file of files) {
      const layer = layerOf(file);
      expect(layer.rank).toBeGreaterThanOrEqual(0);
    }
  });

  test("kernel layer remains pure (zero Node/Bun/platform runtime imports) and src contains zero dynamic imports", () => {
    const forbiddenKernelRuntimeSpecs = /^(?:node:|bun(?::|$)|@effect\/platform-)/;

    for (const file of files) {
      const content = readFileSync(join(repoRoot, file), "utf8").replace(/^#!.*\r?\n/, "");
      const imports = transpiler.scanImports(content);
      for (const imp of imports) {
        expect(imp.kind).not.toBe("dynamic-import");
        if (file.startsWith("src/kernel/")) {
          expect(forbiddenKernelRuntimeSpecs.test(imp.path)).toBe(false);
        }
      }
      const stripped = stripCommentsAndQuotedStrings(content);
      expect(/\bimport\s*\(/.test(stripped)).toBe(false);
      expect(/\brequire\s*\(/.test(stripped)).toBe(false);
    }
  });

  test("src internal import graph has zero circular dependencies (Tarjan SCC) and strictly obeys main -> host -> workflows -> modules -> platform -> kernel", () => {
    const fileSet = new Set(files);
    const adj = new Map<string, string[]>();
    const layerViolations: string[] = [];

    for (const file of files) {
      const content = readFileSync(join(repoRoot, file), "utf8").replace(/^#!.*\r?\n/, "");
      const fromLayer = layerOf(file);
      const deps = new Set<string>();

      for (const imp of transpiler.scanImports(content)) {
        if (!imp.path.startsWith(".")) continue;
        const target = resolveInternalTarget(file, imp.path, fileSet);
        if (!target) {
          if (!imp.path.endsWith(".json") && !imp.path.endsWith(".md")) {
            throw new Error(`Unresolved relative import in ${file}: ${imp.path}`);
          }
          continue;
        }
        deps.add(target);
        const toLayer = layerOf(target);
        if (toLayer.rank > fromLayer.rank) {
          layerViolations.push(`${file} (${fromLayer.name}:${fromLayer.rank}) -> ${target} (${toLayer.name}:${toLayer.rank})`);
        }
      }
      adj.set(file, [...deps].sort());
    }

    expect(layerViolations).toEqual([]);

    let index = 0;
    const indices = new Map<string, number>();
    const lowlink = new Map<string, number>();
    const stack: string[] = [];
    const onStack = new Set<string>();
    const cycles: string[][] = [];

    const strongConnect = (v: string) => {
      indices.set(v, index);
      lowlink.set(v, index);
      index += 1;
      stack.push(v);
      onStack.add(v);

      for (const w of adj.get(v) ?? []) {
        if (!indices.has(w)) {
          strongConnect(w);
          lowlink.set(v, Math.min(lowlink.get(v)!, lowlink.get(w)!));
        } else if (onStack.has(w)) {
          lowlink.set(v, Math.min(lowlink.get(v)!, indices.get(w)!));
        }
      }

      if (lowlink.get(v) === indices.get(v)) {
        const scc: string[] = [];
        while (true) {
          const w = stack.pop()!;
          onStack.delete(w);
          scc.push(w);
          if (w === v) break;
        }
        if (scc.length > 1 || (adj.get(v) ?? []).includes(v)) {
          cycles.push(scc.sort());
        }
      }
    };

    for (const file of files) {
      if (!indices.has(file)) strongConnect(file);
    }

    expect(cycles).toEqual([]);
  });

  test("zero raw timers across repository TypeScript files and zero raw wall-clock reads inside src/", () => {
    const allTsRoots = ["src", "test", "scripts", ".agents"]
      .map((sub) => join(repoRoot, sub))
      .filter((dir) => {
        try {
          return statSync(dir).isDirectory();
        } catch {
          return false;
        }
      });
    const allTsFiles = allTsRoots.flatMap((dir) => collectTsFiles(dir));
    expect(allTsFiles.length).toBeGreaterThanOrEqual(45);

    const forbiddenTimerPatterns: ReadonlyArray<{ readonly label: string; readonly re: RegExp }> = [
      {
        label: "raw global timer (setTimeout/setInterval/clearTimeout/clearInterval)",
        re: new RegExp("\\b(?:setTimeout|setInterval|clearTimeout|clearInterval)\\b"),
      },
      {
        label: "raw Bun.sleep/Bun.sleepSync",
        re: new RegExp("\\bBun\\.sleep(?:Sync)?\\b"),
      },
      {
        label: "raw socket/stream .setTimeout()",
        re: new RegExp("\\.setTimeout\\s*\\("),
      },
    ];
    const forbiddenSrcWallClockPatterns: ReadonlyArray<{ readonly label: string; readonly re: RegExp }> = [
      { label: "raw Date.now()", re: new RegExp("\\bDate\\.now\\s*\\(") },
      { label: "zero-arg new Date()", re: new RegExp("\\bnew\\s+Date\\s*\\(\\s*\\)") },
    ];

    const timerViolations: string[] = [];
    const wallClockViolations: string[] = [];

    for (const file of allTsFiles) {
      const content = readFileSync(join(repoRoot, file), "utf8").replace(/^#!.*\r?\n/, "");
      const stripped = stripCommentsAndQuotedStrings(content);
      for (const rule of forbiddenTimerPatterns) {
        if (rule.re.test(stripped)) {
          timerViolations.push(`${file}: ${rule.label}`);
        }
      }
      if (file.startsWith("src/")) {
        for (const rule of forbiddenSrcWallClockPatterns) {
          if (rule.re.test(stripped)) {
            wallClockViolations.push(`${file}: ${rule.label}`);
          }
        }
      }
    }

    expect(timerViolations).toEqual([]);
    expect(wallClockViolations).toEqual([]);
  });
});
