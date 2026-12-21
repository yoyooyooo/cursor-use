import { BunServices } from "@effect/platform-bun";
import { Effect, Option, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { Fault } from "../kernel/errors.ts";

export interface ScopedCommandResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

export interface ScopedCommandOptions {
  readonly timeoutMs?: number | undefined;
  readonly streamRaw?: boolean | undefined;
  readonly stdin?: Uint8Array | undefined;
  readonly maxOutputBytes?: number | undefined;
  readonly timeoutCode?: string | undefined;
  readonly timeoutMessage?: string | undefined;
  readonly outputTooLargeCode?: string | undefined;
  readonly outputTooLargeMessage?: string | undefined;
  readonly errorCode?: string | undefined;
  readonly errorMessage?: string | undefined;
}

function resolveSpawnerEffect(): Effect.Effect<ChildProcessSpawner.ChildProcessSpawner["Service"]> {
  return Effect.gen(function* () {
    const existing = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
    if (Option.isSome(existing)) return existing.value;
    return yield* ChildProcessSpawner.ChildProcessSpawner.pipe(Effect.provide(BunServices.layer));
  });
}

function collectBoundedStream(
  stream: Stream.Stream<Uint8Array, unknown>,
  maxBytes: number,
  mirror: NodeJS.WriteStream | undefined,
  tooLargeFault: () => Fault,
  readFault: (err: unknown) => Fault,
): Effect.Effect<string, Fault> {
  return Stream.runFoldEffect(
    stream.pipe(Stream.mapError(readFault)),
    () => ({ chunks: [] as Array<Uint8Array>, bytes: 0 }),
    (state, chunk) => {
      const nextBytes = state.bytes + chunk.byteLength;
      if (nextBytes > maxBytes) {
        return Effect.fail(tooLargeFault());
      }
      if (mirror) {
        mirror.write(chunk);
      }
      state.chunks.push(chunk);
      state.bytes = nextBytes;
      return Effect.succeed(state);
    },
  ).pipe(Effect.map((state) => Buffer.concat(state.chunks, state.bytes).toString("utf8")));
}

export function runScopedCommand(
  argv: ReadonlyArray<string>,
  options: ScopedCommandOptions = {},
): Effect.Effect<ScopedCommandResult, Fault> {
  const maxOutputBytes = options.maxOutputBytes ?? 16 * 1024 * 1024;
  const makeReadFault = (err: unknown) =>
    err instanceof Fault
      ? err
      : new Fault({
          code: options.errorCode ?? "SUBPROCESS_ERROR",
          message: options.errorMessage ?? (err instanceof Error ? err.message : "Failed to execute child process."),
        });
  const makeTooLargeFault = () =>
    new Fault({
      code: options.outputTooLargeCode ?? "VM_OUTPUT_TOO_LARGE",
      message: options.outputTooLargeMessage ?? "VM command output exceeded 16 MiB.",
    });

  const program = Effect.scoped(
    Effect.gen(function* () {
      const programName = argv[0];
      if (!programName) {
        return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Missing subprocess executable name." }));
      }
      const spawner = yield* resolveSpawnerEffect();
      const command = ChildProcess.make(programName, argv.slice(1), {
        stdin: options.stdin !== undefined ? Stream.make(options.stdin) : "ignore",
        stdout: "pipe",
        stderr: "pipe",
      });
      const handle = yield* Effect.acquireRelease(
        spawner.spawn(command).pipe(Effect.mapError(makeReadFault)),
        (spawned) => spawned.kill({ forceKillAfter: "1500 millis" }).pipe(Effect.ignore),
      );
      const [exitCode, stdout, stderr] = yield* Effect.all(
        [
          handle.exitCode.pipe(Effect.map(Number), Effect.mapError(makeReadFault)),
          collectBoundedStream(
            handle.stdout,
            maxOutputBytes,
            options.streamRaw ? process.stdout : undefined,
            makeTooLargeFault,
            makeReadFault,
          ),
          collectBoundedStream(
            handle.stderr,
            maxOutputBytes,
            options.streamRaw ? process.stderr : undefined,
            makeTooLargeFault,
            makeReadFault,
          ),
        ],
        { concurrency: "unbounded" },
      );
      return { exitCode, stdout, stderr };
    }),
  );

  if (options.timeoutMs === undefined) {
    return program;
  }
  return program.pipe(
    Effect.timeoutOrElse({
      duration: options.timeoutMs,
      orElse: () =>
        Effect.fail(
          new Fault({
            code: options.timeoutCode ?? "WAIT_TIMEOUT",
            message: options.timeoutMessage ?? "Local command execution timed out.",
          }),
        ),
    }),
  );
}

export function runInteractiveCommand(
  argv: ReadonlyArray<string>,
  errorCode = "VM_SSH_ERROR",
  errorMessage = "Interactive SSH session failed.",
): Effect.Effect<number, Fault> {
  const mapErr = (err: unknown) =>
    err instanceof Fault ? err : new Fault({ code: errorCode, message: errorMessage });
  return Effect.scoped(
    Effect.gen(function* () {
      const programName = argv[0];
      if (!programName) {
        return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Missing subprocess executable name." }));
      }
      const spawner = yield* resolveSpawnerEffect();
      const handle = yield* Effect.acquireRelease(
        spawner
          .spawn(
            ChildProcess.make(programName, argv.slice(1), {
              stdin: "inherit",
              stdout: "inherit",
              stderr: "inherit",
            }),
          )
          .pipe(Effect.mapError(mapErr)),
        (spawned) => spawned.kill({ forceKillAfter: "1500 millis" }).pipe(Effect.ignore),
      );
      return yield* handle.exitCode.pipe(Effect.map(Number), Effect.mapError(mapErr));
    }),
  );
}
