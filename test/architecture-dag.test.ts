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

const REGEX_PREFIX_KEYWORDS = new Set([
  "await",
  "case",
  "delete",
  "do",
  "else",
  "in",
  "instanceof",
  "new",
  "of",
  "return",
  "throw",
  "typeof",
  "void",
  "yield",
]);

/**
 * Strips comments, string literals, regex literal bodies, and static template-literal text chunks
 * while preserving executable `${...}` template interpolations for static AST-like rule scanning.
 */
function stripCommentsAndQuotedStrings(code: string): string {
  let i = 0;
  const len = code.length;

  const scanSegment = (stopOnCloseBrace: boolean): string => {
    const out: string[] = [];
    let braceDepth = 0;
    let canStartRegex = true;
    let prevNonWs = "";

    while (i < len) {
      const ch = code[i]!;
      const next = code[i + 1];

      if (ch === "/" && next === "/") {
        i += 2;
        while (i < len && code[i] !== "\n") i += 1;
        out.push(" ");
        continue;
      }
      if (ch === "/" && next === "*") {
        i += 2;
        while (i < len && !(code[i] === "*" && code[i + 1] === "/")) i += 1;
        i = Math.min(len, i + 2);
        out.push(" ");
        continue;
      }
      if (ch === '"' || ch === "'") {
        const quote = ch;
        i += 1;
        while (i < len) {
          if (code[i] === "\\") {
            i += 2;
            continue;
          }
          if (code[i] === quote) {
            i += 1;
            break;
          }
          i += 1;
        }
        out.push('""');
        canStartRegex = false;
        prevNonWs = quote;
        continue;
      }
      if (ch === "`") {
        i += 1;
        out.push('""');
        while (i < len) {
          if (code[i] === "\\") {
            i += 2;
            continue;
          }
          if (code[i] === "`") {
            i += 1;
            break;
          }
          if (code[i] === "$" && code[i + 1] === "{") {
            i += 2;
            out.push(" + (");
            out.push(scanSegment(true));
            out.push(') + ""');
            continue;
          }
          i += 1;
        }
        canStartRegex = false;
        prevNonWs = "`";
        continue;
      }
      if (ch === "/" && canStartRegex) {
        let j = i + 1;
        let inCharClass = false;
        let validRegex = false;
        while (j < len) {
          const rch = code[j]!;
          if (rch === "\n" || rch === "\r") break;
          if (rch === "\\") {
            j += 2;
            continue;
          }
          if (rch === "[") {
            inCharClass = true;
            j += 1;
            continue;
          }
          if (rch === "]" && inCharClass) {
            inCharClass = false;
            j += 1;
            continue;
          }
          if (rch === "/" && !inCharClass) {
            validRegex = true;
            j += 1;
            while (j < len && /[a-z]/i.test(code[j]!)) j += 1;
            break;
          }
          j += 1;
        }
        if (validRegex) {
          i = j;
          out.push("/ /");
          canStartRegex = false;
          prevNonWs = "/";
          continue;
        }
      }
      if (stopOnCloseBrace && ch === "}") {
        if (braceDepth === 0) {
          i += 1;
          return out.join("");
        }
        braceDepth -= 1;
      } else if (ch === "{") {
        braceDepth += 1;
      }
      if (/[A-Za-z_$]/.test(ch)) {
        const start = i;
        i += 1;
        while (i < len && /[A-Za-z0-9_$]/.test(code[i]!)) i += 1;
        const word = code.slice(start, i);
        out.push(word);
        canStartRegex = prevNonWs !== "." && REGEX_PREFIX_KEYWORDS.has(word);
        prevNonWs = word;
        continue;
      }
      out.push(ch);
      i += 1;
      if (!/\s/.test(ch)) {
        canStartRegex = "([{};,:?!~=+-*%&|^<>".includes(ch);
        prevNonWs = ch;
      }
    }
    return out.join("");
  };

  return scanSegment(false);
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

    // Scanner self-checks: mask regex literals & static template text, but catch `${...}` interpolations
    const maskedRegexAndStatic = stripCommentsAndQuotedStrings(
      ["const r = /", "set", "Timeout", "/; const s = `", "Date", ".now()`;"].join(""),
    );
    expect(forbiddenTimerPatterns[0]!.re.test(maskedRegexAndStatic)).toBe(false);
    expect(forbiddenSrcWallClockPatterns[0]!.re.test(maskedRegexAndStatic)).toBe(false);

    const executableInterpolation = stripCommentsAndQuotedStrings(
      ["const s = `${", "Date", ".now()}`;"].join(""),
    );
    expect(forbiddenSrcWallClockPatterns[0]!.re.test(executableInterpolation)).toBe(true);
  });

  test("segmented-morpheme private-domain blacklist scan passes across src/, skills/, docs/, .agents/, and README*", () => {
    const ls = Bun.spawnSync(["git", "ls-files"], { cwd: repoRoot, stdout: "pipe", stderr: "pipe" });
    expect(ls.exitCode).toBe(0);
    const tracked = new TextDecoder().decode(ls.stdout).split("\n").map((s) => s.trim()).filter(Boolean);
    const scoped = tracked.filter((rel) =>
      rel.startsWith("src/")
      || rel.startsWith("skills/")
      || rel.startsWith("docs/")
      || rel.startsWith(".agents/")
      || /^README/i.test(rel),
    );
    expect(scoped.length).toBeGreaterThan(25);

    const exactBoundaryTokens = [
      ["p", "om"].join(""),
      ["agent", "-kit"].join(""),
      ["cursor", "-ephemeral"].join(""),
      ["O", "MP"].join(""),
      ["Da", "gu"].join(""),
      ["CURSOR_USE_", "REMOTE_HUB"].join(""),
    ];
    const substringTokens = [
      ["ops", "/hosts"].join(""),
      ["mag", "pie"].join(""),
      ["tail", "9146e0"].join(""),
      ["dev", "Space"].join(""),
      ["ntn", "-skills"].join(""),
      ["phy", "jjy"].join(""),
      ["imi", "le"].join(""),
      ["100.126", ".6.125"].join(""),
      ["gdrive", ":fleet-us"].join(""),
    ];
    const boundaryRe = new RegExp(`\\b(?:${exactBoundaryTokens.join("|")})\\b`, "i");
    const violations: string[] = [];

    for (const rel of scoped) {
      const text = readFileSync(join(repoRoot, rel), "utf8");
      const bMatch = text.match(boundaryRe);
      if (bMatch) {
        violations.push(`${rel}: ${bMatch[0]}`);
      }
      const lower = text.toLowerCase();
      for (const sub of substringTokens) {
        if (lower.includes(sub.toLowerCase())) {
          violations.push(`${rel}: ${sub}`);
        }
      }
    }
    expect(violations).toEqual([]);
  });
});
