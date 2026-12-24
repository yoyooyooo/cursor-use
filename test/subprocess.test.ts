import { describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Fiber } from "effect";
import { runScopedCommand } from "../src/platform/subprocess.ts";

function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

describe("scoped ChildProcessSpawner subprocess boundary", () => {
  test("pipes stdin bytes and collects stdout, stderr, and exitCode", async () => {
    const res = await Effect.runPromise(
      runScopedCommand(
        ["/bin/sh", "-c", 'cat; printf "warn-line\\n" >&2; exit 7'],
        { stdin: new TextEncoder().encode("hello-scoped-process") },
      ),
    );
    expect(res).toEqual({
      exitCode: 7,
      stdout: "hello-scoped-process",
      stderr: "warn-line\n",
    });
  });

  test("terminates spawned OS child process immediately when parent Effect Fiber is interrupted", async () => {
    const dir = mkdtempSync(join(tmpdir(), "cu-subproc-int-"));
    const pidFile = join(dir, "child.pid");
    try {
      const childPid = await Effect.runPromise(
        Effect.gen(function* () {
          const fiber = yield* Effect.forkChild(
            runScopedCommand([
              "/bin/sh",
              "-c",
              `printf '%s' "$$" > "${pidFile}"; exec sleep 30`,
            ]),
          );
          while (!existsSync(pidFile)) {
            yield* Effect.sleep("15 millis");
          }
          const pid = Number(readFileSync(pidFile, "utf8").trim());
          expect(Number.isInteger(pid) && pid > 1).toBe(true);
          expect(isPidAlive(pid)).toBe(true);
          yield* Fiber.interrupt(fiber);
          return pid;
        }),
      );
      expect(isPidAlive(childPid)).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("escalates to SIGKILL on SIGTERM-trapping child upon timeout and enforces bounded output bytes", async () => {
    const dir = mkdtempSync(join(tmpdir(), "cu-subproc-kill-"));
    const pidFile = join(dir, "trapped.pid");
    try {
      const timedOut = await Effect.runPromise(
        Effect.result(
          runScopedCommand(
            ["/bin/sh", "-c", `trap "" TERM; printf '%s' "$$" > "${pidFile}"; sleep 30`],
            { timeoutMs: 150 },
          ),
        ),
      );
      expect(timedOut._tag).toBe("Failure");
      if (timedOut._tag === "Failure") {
        expect(timedOut.failure.code).toBe("WAIT_TIMEOUT");
      }
      if (existsSync(pidFile)) {
        const pid = Number(readFileSync(pidFile, "utf8").trim());
        if (Number.isInteger(pid) && pid > 1) {
          expect(isPidAlive(pid)).toBe(false);
        }
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }

    const tooLarge = await Effect.runPromise(
      Effect.result(
        runScopedCommand(["/bin/sh", "-c", 'head -c 2048 /dev/zero | tr "\\0" "a"'], {
          maxOutputBytes: 512,
        }),
      ),
    );
    expect(tooLarge._tag).toBe("Failure");
    if (tooLarge._tag === "Failure") {
      expect(tooLarge.failure.code).toBe("VM_OUTPUT_TOO_LARGE");
    }
  });

  test("does not hang when a background grandchild (such as OpenSSH ControlPersist mux) inherits stdout/stderr FDs", async () => {
    const dir = mkdtempSync(join(tmpdir(), "cu-subproc-bgfd-"));
    const bgPidFile = join(dir, "bg.pid");
    const t0 = performance.now();
    try {
      const res = await Effect.runPromise(
        runScopedCommand(
          [
            "/bin/sh",
            "-c",
            `printf 'foreground-done\\n'; (sleep 30) & printf '%s' "$!" > "${bgPidFile}"; exit 0`,
          ],
          { timeoutMs: 5_000 },
        ),
      );
      const elapsedMs = performance.now() - t0;
      expect(res.exitCode).toBe(0);
      expect(res.stdout).toBe("foreground-done\n");
      expect(res.stderr).toBe("");
      expect(elapsedMs).toBeLessThan(2_000);
    } finally {
      if (existsSync(bgPidFile)) {
        const bgPid = Number(readFileSync(bgPidFile, "utf8").trim());
        if (Number.isInteger(bgPid) && bgPid > 1) {
          try {
            process.kill(bgPid, "SIGKILL");
          } catch {
            // already exited
          }
        }
      }
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
