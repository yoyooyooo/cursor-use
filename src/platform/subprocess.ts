import { BunServices } from "@effect/platform-bun";
import { Effect, Fiber, Option, Stream } from "effect";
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

const POST_EXIT_STREAM_DRAIN_WINDOW = "200 millis";
const STREAM_READER_INTERRUPT_TIMEOUT = "50 millis";

type StreamBuffer = {
  readonly chunks: Array<Uint8Array>;
  bytes: number;
};

function resolveSpawnerEffect(): Effect.Effect<ChildProcessSpawner.ChildProcessSpawner["Service"]> {
  return Effect.gen(function* () {
    const existing = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
    if (Option.isSome(existing)) return existing.value;
    return yield* ChildProcessSpawner.ChildProcessSpawner.pipe(Effect.provide(BunServices.layer));
  });
}

function pumpBoundedStream(
  stream: Stream.Stream<Uint8Array, unknown>,
  state: StreamBuffer,
  maxBytes: number,
  mirror: NodeJS.WriteStream | undefined,
  tooLargeFault: () => Fault,
  readFault: (err: unknown) => Fault,
): Effect.Effect<void, Fault> {
  return Stream.runForEach(stream.pipe(Stream.mapError(readFault)), (chunk) => {
    const nextBytes = state.bytes + chunk.byteLength;
    if (nextBytes > maxBytes) {
      return Effect.fail(tooLargeFault());
    }
    if (mirror) {
      mirror.write(chunk);
    }
    state.chunks.push(chunk);
    state.bytes = nextBytes;
    return Effect.void;
  });
}

function failOnly<E>(fiber: Fiber.Fiber<void, E>): Effect.Effect<never, E> {
  return Fiber.join(fiber).pipe(Effect.andThen(Effect.never));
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
      const stdoutState: StreamBuffer = { chunks: [], bytes: 0 };
      const stderrState: StreamBuffer = { chunks: [], bytes: 0 };
      let streamFibers: ReadonlyArray<Fiber.Fiber<void, Fault>> = [];
      yield* Effect.addFinalizer(() =>
        streamFibers.length === 0
          ? Effect.void
          : Fiber.interruptAll(streamFibers).pipe(
              Effect.timeoutOption(STREAM_READER_INTERRUPT_TIMEOUT),
              Effect.ignore,
            ),
      );
      const handle = yield* Effect.acquireRelease(
        spawner.spawn(command).pipe(Effect.mapError(makeReadFault)),
        (spawned) => spawned.kill({ forceKillAfter: "1500 millis" }).pipe(Effect.ignore),
      );
      const [stdoutFiber, stderrFiber] = yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const outFiber = yield* Effect.forkDetach(
            pumpBoundedStream(
              handle.stdout,
              stdoutState,
              maxOutputBytes,
              options.streamRaw ? process.stdout : undefined,
              makeTooLargeFault,
              makeReadFault,
            ),
          );
          const errFiber = yield* Effect.forkDetach(
            pumpBoundedStream(
              handle.stderr,
              stderrState,
              maxOutputBytes,
              options.streamRaw ? process.stderr : undefined,
              makeTooLargeFault,
              makeReadFault,
            ),
          );
          streamFibers = [outFiber, errFiber];
          return [outFiber, errFiber] as const;
        }),
      );

      // Race process exit against stream overflow/errors so maxOutputBytes fails immediately,
      // while detached grandchildren (such as OpenSSH ControlPersist [mux]) inheriting pipe FDs
      // cannot block completion indefinitely once the direct child process exits.
      const exitCode = yield* Effect.raceFirst(
        handle.exitCode.pipe(Effect.map(Number), Effect.mapError(makeReadFault)),
        Effect.raceFirst(failOnly(stdoutFiber), failOnly(stderrFiber)),
      );
      const drained = yield* Fiber.joinAll(streamFibers).pipe(
        Effect.timeoutOption(POST_EXIT_STREAM_DRAIN_WINDOW),
      );
      if (Option.isNone(drained)) {
        yield* Fiber.interruptAll(streamFibers).pipe(
          Effect.timeoutOption(STREAM_READER_INTERRUPT_TIMEOUT),
          Effect.ignore,
        );
      }
      return {
        exitCode,
        stdout: Buffer.concat(stdoutState.chunks, stdoutState.bytes).toString("utf8"),
        stderr: Buffer.concat(stderrState.chunks, stderrState.bytes).toString("utf8"),
      };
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
