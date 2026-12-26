import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseSshHostUrl, parseUserConfig } from "../src/platform/config.ts";
import { parseDurationSeconds } from "../src/kernel/duration.ts";
import {
  buildSshBaseArgs,
  forwardToRemoteHost,
  resolveForwardDecision,
  resolveForwardedCommandTimeoutMs,
  stripBenignSshMuxFallbackWarnings,
} from "../src/host/remote-host.ts";
import { getEmbeddedSkill, installBundledSkill } from "../src/modules/skill/service.ts";

describe("human duration parser", () => {
  test("parses compound human durations and plain integer seconds", () => {
    expect(parseDurationSeconds("30m")).toBe(1800);
    expect(parseDurationSeconds("15m")).toBe(900);
    expect(parseDurationSeconds("2h")).toBe(7200);
    expect(parseDurationSeconds("23h30m")).toBe(84600);
    expect(parseDurationSeconds("45s")).toBe(45);
    expect(parseDurationSeconds("3d")).toBe(259200);
    expect(parseDurationSeconds("1800")).toBe(1800);
    expect(parseDurationSeconds("0", { allowZero: true })).toBe(0);
    expect(parseDurationSeconds(900)).toBe(900);
  });

  test("rejects malformed or out-of-range durations", () => {
    expect(() => parseDurationSeconds("")).toThrow();
    expect(() => parseDurationSeconds("abc")).toThrow();
    expect(() => parseDurationSeconds("0")).toThrow();
    expect(() => parseDurationSeconds("5s", { minSeconds: 60 })).toThrow();
    expect(() => parseDurationSeconds("5d", { maxSeconds: 86400 })).toThrow();
  });
});

describe("config.host and SSH host URL validation", () => {
  test("validates ssh://[user@]host[:port] URLs and rejects unsafe values", () => {
    expect(parseSshHostUrl("ssh://hub.example.ts.net")).toMatchObject({
      host: "hub.example.ts.net",
      target: "hub.example.ts.net",
    });
    expect(parseSshHostUrl("ssh://alice@hub.example.com:2222")).toMatchObject({
      user: "alice",
      host: "hub.example.com",
      port: 2222,
      target: "alice@hub.example.com",
    });
    expect(parseSshHostUrl("ssh://[::1]:22")).toMatchObject({
      host: "::1",
      port: 22,
      target: "::1",
    });

    expect(() => parseSshHostUrl("https://hub.example.com")).toThrow();
    expect(() => parseSshHostUrl("ssh://-oProxyCommand=id@hub")).toThrow();
    expect(() => parseSshHostUrl("ssh://-oProxyCommand=id")).toThrow();
    expect(() => parseSshHostUrl("ssh://alice@hub;rm -rf /")).toThrow();
    expect(() => parseSshHostUrl("ssh://alice@hub:99999")).toThrow();

    const cfg = parseUserConfig(JSON.stringify({ version: 2, host: "ssh://dev@remote-hub:2200" }));
    expect(cfg.host).toBe("ssh://dev@remote-hub:2200");
    expect(() => parseUserConfig(JSON.stringify({ version: 2, host: "http://evil" }))).toThrow();
  });
});

describe("remote host forwarding precedence & local-only bypass", () => {
  test("enforces --local > --host > CURSOR_USE_HOST > config.json host > local", () => {
    const d1 = resolveForwardDecision(["agents", "list", "--local", "--host", "ssh://flag-hub"], {
      env: { CURSOR_USE_HOST: "ssh://env-hub" },
      configHost: "ssh://cfg-hub",
    });
    expect(d1.shouldForward).toBe(false);

    const d2 = resolveForwardDecision(["agents", "list", "--host", "ssh://flag-hub"], {
      env: { CURSOR_USE_HOST: "ssh://env-hub" },
      configHost: "ssh://cfg-hub",
    });
    expect(d2.shouldForward).toBe(true);
    expect(d2.host?.host).toBe("flag-hub");
    expect(d2.strippedArgs).toEqual(["agents", "list"]);

    const d3 = resolveForwardDecision(["agents", "list"], {
      env: { CURSOR_USE_HOST: "ssh://env-hub" },
      configHost: "ssh://cfg-hub",
    });
    expect(d3.shouldForward).toBe(true);
    expect(d3.host?.host).toBe("env-hub");

    const d4 = resolveForwardDecision(["agents", "list"], {
      env: {},
      configHost: "ssh://cfg-hub",
    });
    expect(d4.shouldForward).toBe(true);
    expect(d4.host?.host).toBe("cfg-hub");

    const d5 = resolveForwardDecision(["agents", "list"], { env: {}, configHost: "" });
    expect(d5.shouldForward).toBe(false);
  });

  test("bypasses forwarding for offline commands and preserves vm pin --host <ip>", () => {
    expect(resolveForwardDecision(["--help"], { configHost: "ssh://cfg-hub" }).shouldForward).toBe(false);
    expect(resolveForwardDecision(["skill", "--section", "vm-pool"], { configHost: "ssh://cfg-hub" }).shouldForward).toBe(false);
    expect(resolveForwardDecision(["run", "--dry-run", "--prompt", "hi"], { configHost: "ssh://cfg-hub" }).shouldForward).toBe(false);
    expect(resolveForwardDecision(["trace", "slot-1"], { configHost: "ssh://cfg-hub" }).shouldForward).toBe(true);
    expect(resolveForwardDecision(["pool", "renew", "--slot-id", "slot-1"], { configHost: "ssh://cfg-hub" }).shouldForward).toBe(true);

    const pinDecision = resolveForwardDecision(["vm", "pin", "--name", "box", "--host", "100.64.0.10"], {
      env: {},
      configHost: "",
    });
    expect(pinDecision.shouldForward).toBe(false);
    expect(pinDecision.strippedArgs).toEqual(["vm", "pin", "--name", "box", "--host", "100.64.0.10"]);
  });
});

describe("fake-ssh end-to-end forwarding & data-plane relay", () => {
  test("streams --prompt-file over stdin, injects --local, and runs offline dry-run via fake ssh", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-remote-test-"));
    try {
      const promptPath = join(sandbox, "prompt.txt");
      writeFileSync(promptPath, "Hello from local prompt file\n");

      const argsLog = join(sandbox, "ssh-args.log");
      const fakeSsh = join(sandbox, "fake-ssh");
      writeFileSync(
        fakeSsh,
        `#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> ${JSON.stringify(argsLog)}
# Skip ssh flags (-T -o BatchMode=yes [-p port] target) and run the remote command string locally
while [ $# -gt 1 ]; do
  shift
done
exec /bin/sh -c "$1"
`,
      );
      chmodSync(fakeSsh, 0o755);

      const host = parseSshHostUrl("ssh://tester@remote-hub:2222");
      const remoteCmd = `${process.execPath} run ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))}`;
      const res = forwardToRemoteHost(host, ["run", "--env", "sandbox-env", "--prompt-file", promptPath, "--dry-run"], {
        sshBin: fakeSsh,
        remoteBin: "nonexistent-cursor-use-bin",
      });
      // Because remoteBin "cursor-use" may not be on PATH, use a wrapper script for real src/main.ts:
      const fakeRemoteBin = join(sandbox, "cursor-use");
      writeFileSync(
        fakeRemoteBin,
        `#!/usr/bin/env bash
exec ${remoteCmd} "$@"
`,
      );
      chmodSync(fakeRemoteBin, 0o755);

      const res2 = forwardToRemoteHost(
        host,
        ["run", "--env", "sandbox-env", "--prompt-file", promptPath, "--dry-run"],
        { sshBin: fakeSsh, remoteBin: fakeRemoteBin, env: { ...process.env, HOME: sandbox } },
      );
      expect(res.exitCode).not.toBe(0);
      expect(res2.exitCode).toBe(0);
      const parsed = JSON.parse(res2.stdout) as { ok: boolean; data: { payload?: unknown } };
      expect(parsed.ok).toBe(true);
      const logged = readFileSync(argsLog, "utf8");
      expect(logged).toContain("--local");
      expect(logged).toContain("--prompt-file");
      expect(logged).toContain("'-'");
      expect(logged).toContain("-p 2222 tester@remote-hub");
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("stages job submit --push and materializes --out artifacts with relay cleanup in finally", () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-relay-test-"));
    try {
      const pushDir = join(sandbox, "src-dir");
      mkdirSync(pushDir, { recursive: true });
      writeFileSync(join(pushDir, "input.txt"), "payload-123\n");
      const outDir = join(sandbox, "local-out");
      const seenRelayDirs: string[] = [];

      const fakeSsh = join(sandbox, "fake-ssh");
      const seenFile = join(sandbox, "seen.log");
      writeFileSync(
        fakeSsh,
        `#!/usr/bin/env bash
set -eu
while [ $# -gt 1 ]; do shift; done
printf '%s\\n' "$1" >> ${JSON.stringify(seenFile)}
exec /bin/sh -c "$1"
`,
      );
      chmodSync(fakeSsh, 0o755);

      // Fake remote cursor-use that verifies staged push file exists and writes an output artifact.
      const fakeRemoteBin = join(sandbox, "cursor-use-fake");
      writeFileSync(
        fakeRemoteBin,
        `#!/usr/bin/env bash
set -eu
PUSH_DIR=""
OUT_DIR=""
PREV=""
for a in "$@"; do
  if [ "$PREV" = "--push" ]; then PUSH_DIR="$a"; fi
  if [ "$PREV" = "--out" ]; then OUT_DIR="$a"; fi
  PREV="$a"
done
if [ -n "$PUSH_DIR" ]; then
  test -f "$PUSH_DIR/input.txt"
fi
if [ -n "$OUT_DIR" ]; then
  mkdir -p "$OUT_DIR"
  printf 'result-ok\\n' > "$OUT_DIR/result.txt"
fi
printf '{"ok":true,"data":{"out":"%s","push":"%s"}}\\n' "$OUT_DIR" "$PUSH_DIR"
`,
      );
      chmodSync(fakeRemoteBin, 0o755);

      const host = parseSshHostUrl("ssh://remote-hub");
      const pushRes = forwardToRemoteHost(
        host,
        ["job", "submit", "--cmd", "echo ok", "--push", pushDir],
        { sshBin: fakeSsh, remoteBin: fakeRemoteBin },
      );
      expect(pushRes.exitCode).toBe(0);
      const pushParsed = JSON.parse(pushRes.stdout) as { ok: boolean; data: { push: string } };
      expect(pushParsed.ok).toBe(true);
      expect(pushParsed.data.push).toContain("cursor-use-relay/");

      const pullRes = forwardToRemoteHost(
        host,
        ["job", "pull", "job-1", "--out", outDir],
        { sshBin: fakeSsh, remoteBin: fakeRemoteBin },
      );
      expect(pullRes.exitCode).toBe(0);
      expect(readFileSync(join(outDir, "result.txt"), "utf8")).toBe("result-ok\n");
      const pullParsed = JSON.parse(pullRes.stdout) as { ok: boolean; data: { out: string } };
      expect(pullParsed.ok).toBe(true);
      expect(pullParsed.data.out).toBe(outDir);

      // Confirm every relay root was cleaned up
      const seen = readFileSync(seenFile, "utf8");
      const matches = [...seen.matchAll(/rm -rf '([^']+cursor-use-relay\/[^']+)'/g)];
      expect(matches.length).toBeGreaterThanOrEqual(2);
      for (const m of matches) {
        seenRelayDirs.push(m[1]!);
        expect(existsSync(m[1]!)).toBe(false);
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});

describe("skill slimming and section embedding", () => {
  test("SKILL.md is <= 8000 bytes and all 4 sections embed cleanly", async () => {
    const base = getEmbeddedSkill();
    expect(base.bytes).toBeLessThanOrEqual(8000);
    expect(base.references).toEqual(["vm-pool", "jobs-artifacts", "envs-models", "recovery"]);

    for (const sec of ["vm-pool", "jobs-artifacts", "envs-models", "recovery", "all"] as const) {
      const info = getEmbeddedSkill(sec);
      expect(info.section).toBe(sec);
      expect(info.bytes).toBeGreaterThan(200);
    }
    expect(() => getEmbeddedSkill("nonexistent")).toThrow();

    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-skill-refs-"));
    try {
      const { Effect } = await import("effect");
      const res = await Effect.runPromise(installBundledSkill({ dest: sandbox }));
      expect(res.references.length).toBe(4);
      for (const rel of res.references) {
        expect(existsSync(join(res.targetDir, rel))).toBe(true);
      }
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("rejects symlinked --push directory in remote host forwarding", () => {
    const tmp = mkdtempSync(join(tmpdir(), "cursor-use-rh-sym-"));
    try {
      const realDir = join(tmp, "real-dir");
      const symDir = join(tmp, "sym-dir");
      mkdirSync(realDir, { recursive: true });
      const { symlinkSync } = require("node:fs") as typeof import("node:fs");
      symlinkSync(realDir, symDir);
      const fakeSsh = join(tmp, "fake-ssh.sh");
      writeFileSync(fakeSsh, '#!/usr/bin/env bash\nprintf "/tmp/cursor-use-relay/mock-id\\n"\n', { mode: 0o755 });
      const host = parseSshHostUrl("ssh://hub@remote.example", "--host");
      expect(() =>
        forwardToRemoteHost(host, ["job", "submit", "--env", "my-linux-env", `--push=${symDir}`, "--cmd", "echo hi"], {
          sshBin: fakeSsh,
        }),
      ).toThrow(/non-symlinked directory/);
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  test("sources remote ~/.config/cursor-use/env.sh over non-interactive /bin/sh SSH forwarding", () => {
    const tmp = mkdtempSync(join(tmpdir(), "cursor-use-rh-envsh-"));
    try {
      const cfgDir = join(tmp, ".config", "cursor-use");
      mkdirSync(cfgDir, { recursive: true });
      writeFileSync(join(cfgDir, "env.sh"), 'CURSOR_API_KEY="hydrated_from_xdg_env_sh"; export CURSOR_API_KEY\n', { mode: 0o600 });
      const fakeSsh = join(tmp, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        '#!/usr/bin/env bash\nset -eu\nwhile [ $# -gt 1 ]; do shift; done\nexec /bin/sh -c "$1"\n',
        { mode: 0o755 },
      );
      const fakeRemoteBin = join(tmp, "fake-cursor-use.sh");
      writeFileSync(
        fakeRemoteBin,
        `#!/usr/bin/env bash
if [ "\${CURSOR_API_KEY:-}" = "hydrated_from_xdg_env_sh" ]; then echo '{"ok":true,"keyPresent":true}'; else echo '{"ok":true,"keyPresent":false}'; fi
`,
        { mode: 0o755 },
      );
      const host = parseSshHostUrl("ssh://hub@remote.example", "--host");
      const res = forwardToRemoteHost(host, ["whoami", "--json"], {
        sshBin: fakeSsh,
        remoteBin: fakeRemoteBin,
        env: { ...process.env, HOME: tmp, CURSOR_API_KEY: "" },
      });
      expect(res.exitCode).toBe(0);
      expect(JSON.parse(res.stdout)).toEqual({ ok: true, keyPresent: true });
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  test("falls back to materialized-cache with complete referencesDir when package-tree lacks references/", () => {
    const simRoot = mkdtempSync(join(tmpdir(), "cursor-use-npm-sim-"));
    try {
      const distDir = join(simRoot, "dist");
      const skillDir = join(simRoot, "skills", "cursor-use");
      const cacheDir = join(simRoot, "cache");
      mkdirSync(distDir, { recursive: true });
      mkdirSync(skillDir, { recursive: true });
      writeFileSync(join(distDir, "main.js"), readFileSync(join(import.meta.dir, "../dist/main.js")));
      writeFileSync(join(skillDir, "SKILL.md"), readFileSync(join(import.meta.dir, "../skills/cursor-use/SKILL.md")));
      const proc = Bun.spawnSync([process.execPath, join(distDir, "main.js"), "skill", "--path", "--json"], {
        env: { ...process.env, HOME: simRoot, XDG_CACHE_HOME: cacheDir },
        stdout: "pipe",
        stderr: "pipe",
      });
      expect(proc.exitCode).toBe(0);
      const payload = JSON.parse(new TextDecoder().decode(proc.stdout)) as {
        ok: boolean;
        data: { source: string; referencesDir: string };
      };
      expect(payload.ok).toBe(true);
      expect(payload.data.source).toBe("materialized-cache");
      expect(existsSync(join(payload.data.referencesDir, "vm-pool.md"))).toBe(true);
      expect(existsSync(join(payload.data.referencesDir, "jobs-artifacts.md"))).toBe(true);
      expect(existsSync(join(payload.data.referencesDir, "envs-models.md"))).toBe(true);
      expect(existsSync(join(payload.data.referencesDir, "recovery.md"))).toBe(true);
    } finally {
      rmSync(simRoot, { recursive: true, force: true });
    }
  });
  test("pre-creates relay parent directories on remote hub for vm pull and single-file artifacts download", () => {
    const tmp = mkdtempSync(join(tmpdir(), "cursor-use-rh-vmpull-"));
    try {
      const fakeSsh = join(tmp, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        '#!/usr/bin/env bash\nset -eu\nwhile [ $# -gt 1 ]; do shift; done\nexec /bin/sh -c "$1"\n',
        { mode: 0o755 },
      );
      const fakeRemoteBin = join(tmp, "fake-cursor-use.sh");
      writeFileSync(
        fakeRemoteBin,
        [
          "#!/usr/bin/env bash",
          "set -eu",
          'if [ "$2" = "vm" ] && [ "$3" = "pull" ]; then',
          '  dst="${@: -2:1}"',
          '  parent="$(dirname "$dst")"',
          '  if [ ! -d "$parent" ]; then',
          '    echo "missing parent: $parent" >&2',
          "    exit 3",
          "  fi",
          '  printf "M4B-BYTES" > "$dst"',
          '  printf \'{"ok":true,"data":{"dst":"%s"}}\\n\' "$dst"',
          "  exit 0",
          "fi",
          'if [ "$2" = "artifacts" ] && [ "$3" = "download" ]; then',
          '  dst=""',
          '  prev=""',
          '  for arg in "$@"; do',
          '    if [ "$prev" = "--output" ]; then dst="$arg"; fi',
          '    prev="$arg"',
          "  done",
          '  parent="$(dirname "$dst")"',
          '  if [ ! -d "$parent" ]; then',
          '    echo "missing artifact parent: $parent" >&2',
          "    exit 3",
          "  fi",
          '  printf "ART-BYTES" > "$dst"',
          '  printf \'{"ok":true,"data":{"output":"%s"}}\\n\' "$dst"',
          "  exit 0",
          "fi",
          "exit 1",
        ].join("\n") + "\n",
        { mode: 0o755 },
      );
      const host = parseSshHostUrl("ssh://hub@remote.example", "--host");
      const localM4b = join(tmp, "pulled", "book.m4b");
      const pullRes = forwardToRemoteHost(
        host,
        ["vm", "pull", "--name", "demo-vm", "/home/ubuntu/out/book.m4b", localM4b, "--json"],
        { sshBin: fakeSsh, remoteBin: fakeRemoteBin, env: { ...process.env, HOME: tmp, CURSOR_USE_RELAY_BASE: join(tmp, "relay") } },
      );
      expect(pullRes.exitCode).toBe(0);
      expect(readFileSync(localM4b, "utf8")).toBe("M4B-BYTES");

      const localArtifact = join(tmp, "pulled", "single.bin");
      const dlRes = forwardToRemoteHost(
        host,
        ["artifacts", "download", "--agent-id", "bc-demo", "--path", "out.bin", "--output", localArtifact, "--json"],
        { sshBin: fakeSsh, remoteBin: fakeRemoteBin, env: { ...process.env, HOME: tmp, CURSOR_USE_RELAY_BASE: join(tmp, "relay") } },
      );
      expect(dlRes.exitCode).toBe(0);
      expect(readFileSync(localArtifact, "utf8")).toBe("ART-BYTES");
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  test("hardens SSH transport keepalives and strips benign OpenSSH mux MaxSessions fallback lines without corrupting JSON stderr", () => {
    const host = parseSshHostUrl("ssh://tester@remote-hub:2222");
    const sshArgs = buildSshBaseArgs(host);
    expect(sshArgs).toEqual([
      "-T",
      "-o", "BatchMode=yes",
      "-o", "ConnectTimeout=10",
      "-o", "ServerAliveInterval=15",
      "-o", "ServerAliveCountMax=3",
      "-p", "2222",
      "tester@remote-hub",
    ]);

    // Standalone port-forward administrative refusal (without mux fallback) is preserved intact
    const realRefusal = "channel 3: open failed: administratively prohibited: open failed\n";
    expect(stripBenignSshMuxFallbackWarnings(realRefusal)).toBe(realRefusal);
    const mixedRefusalAndMux = [
      "channel 3: open failed: administratively prohibited: open failed",
      "some real ssh port-forward diagnostic",
      "channel 11: open failed: administratively prohibited: open failed",
      "mux_client_request_session: session request failed: Session open refused by peer",
      "ControlSocket /tmp/mux.sock already exists, disabling multiplexing",
      "",
    ].join("\n");
    expect(stripBenignSshMuxFallbackWarnings(mixedRefusalAndMux)).toBe(
      "channel 3: open failed: administratively prohibited: open failed\nsome real ssh port-forward diagnostic\n",
    );

    // Long forwarded wait timeout scales transport deadline above default 960s instead of truncating at 930s
    expect(resolveForwardedCommandTimeoutMs(["runs", "wait", "--agent-id", "bc-1", "--run-id", "r-1", "--timeout", "1800"])).toBe(1_860_000);
    expect(resolveForwardedCommandTimeoutMs(["run", "--env", "env-linux", "--wait-timeout=30m"])).toBe(1_860_000);
    expect(resolveForwardedCommandTimeoutMs(["pool", "acquire", "--env", "env-linux", "--ttl", "2h"])).toBe(960_000);

    const tmp = mkdtempSync(join(tmpdir(), "cursor-use-rh-muxwarn-"));
    try {
      const fakeSsh = join(tmp, "fake-ssh-mux.sh");
      writeFileSync(
        fakeSsh,
        [
          "#!/usr/bin/env bash",
          "set -eu",
          "while [ $# -gt 1 ]; do shift; done",
          'printf "channel 11: open failed: administratively prohibited: open failed\\n" >&2',
          'printf "mux_client_request_session: session request failed: Session open refused by peer\\n" >&2',
          'printf "ControlSocket /tmp/mux.sock already exists, disabling multiplexing\\n" >&2',
          'exec /bin/sh -c "$1"',
        ].join("\n") + "\n",
        { mode: 0o755 },
      );
      const fakeRemoteErrBin = join(tmp, "fake-cursor-use-err.sh");
      writeFileSync(
        fakeRemoteErrBin,
        [
          "#!/usr/bin/env bash",
          'printf \'{"ok":false,"error":{"code":"POOL_CAPACITY_EXHAUSTED","message":"no free slots"}}\\n\' >&2',
          "exit 1",
        ].join("\n") + "\n",
        { mode: 0o755 },
      );
      const errRes = forwardToRemoteHost(
        host,
        ["pool", "acquire", "--env", "env-linux", "--min", "1"],
        { sshBin: fakeSsh, remoteBin: fakeRemoteErrBin },
      );
      expect(errRes.exitCode).toBe(1);
      expect(JSON.parse(errRes.stderr)).toEqual({
        ok: false,
        error: { code: "POOL_CAPACITY_EXHAUSTED", message: "no free slots" },
      });
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  test("streams vm push and vm pull payloads via disk-backed fds without memory maxBuffer cap or leftover temp files", () => {
    const tmp = mkdtempSync(join(tmpdir(), "cursor-use-stream-relay-"));
    try {
      const fakeSsh = join(tmp, "fake-ssh.sh");
      writeFileSync(
        fakeSsh,
        [
          "#!/usr/bin/env bash",
          "set -eu",
          "while [ $# -gt 1 ]; do shift; done",
          'exec /bin/sh -c "$1"',
        ].join("\n") + "\n",
        { mode: 0o755 },
      );
      const fakeRemote = join(tmp, "fake-cursor-use.sh");
      writeFileSync(
        fakeRemote,
        [
          "#!/usr/bin/env bash",
          "set -eu",
          'cmd="${2:-}"',
          'sub="${3:-}"',
          'if [ "$cmd" = "vm" ] && [ "$sub" = "push" ]; then',
          '  src="${@: -2:1}"',
          '  dst="${@: -1:1}"',
          '  mkdir -p "$(dirname "$dst")"',
          '  cp "$src" "$dst"',
          `printf '{"ok":true,"pushed":"%s"}\n' "$dst"`,
          'elif [ "$cmd" = "vm" ] && [ "$sub" = "pull" ]; then',
          '  src="${@: -2:1}"',
          '  dst="${@: -1:1}"',
          '  mkdir -p "$dst"',
          '  cp "$src" "$dst/payload.bin"',
          `printf '{"ok":true,"pulled":"%s"}\n' "$dst"`,
          'else',
          `printf '{"ok":true}\n'`,
          'fi',
        ].join("\n") + "\n",
        { mode: 0o755 },
      );

      const host = parseSshHostUrl("ssh://tester@127.0.0.1");
      const srcFile = join(tmp, "src.bin");
      const payload = Buffer.alloc(2 * 1024 * 1024, 0x5a);
      writeFileSync(srcFile, payload);

      const stagedRemoteFile = join(tmp, "remote-vm", "copied.bin");
      const pushRes = forwardToRemoteHost(
        host,
        ["vm", "push", "--timeout", "40m", srcFile, stagedRemoteFile],
        { sshBin: fakeSsh, remoteBin: fakeRemote },
      );
      expect(pushRes.exitCode).toBe(0);
      expect(readFileSync(stagedRemoteFile).equals(payload)).toBe(true);

      const pulledDir = join(tmp, "pulled-dir");
      const pullRes = forwardToRemoteHost(
        host,
        ["vm", "pull", "--timeout", "40m", stagedRemoteFile, `${pulledDir}/`],
        { sshBin: fakeSsh, remoteBin: fakeRemote },
      );
      expect(pullRes.exitCode).toBe(0);
      expect(readFileSync(join(pulledDir, "payload.bin")).equals(payload)).toBe(true);
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });
});
