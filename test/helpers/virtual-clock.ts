import { setImmediate } from "node:timers";
import { Clock, Duration, Effect, Fiber, Ref } from "effect";
import { TestClock } from "effect/testing";

export interface VirtualClockDriveOptions {
  readonly initialTimeMs?: number | undefined;
  readonly stepMs?: number | undefined;
  readonly maxSteps?: number | undefined;
  readonly microtaskTurnsPerStep?: number | undefined;
  readonly onStep?: ((virtualNowMs: number) => void) | undefined;
}

/**
 * Drives an Effect containing `Effect.sleep` / `Effect.timeout*` / `Schedule` delays
 * deterministically under `effect/testing` `TestClock` without real wall-clock waiting.
 * Flushes Effect scheduler yields and JS Promise microtasks before each virtual time step.
 */
export function driveWithTestClock<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  options: VirtualClockDriveOptions = {},
): Effect.Effect<A, E, R> {
  const stepMs = options.stepMs ?? 500;
  const maxSteps = options.maxSteps ?? 200;
  const microtaskTurns = options.microtaskTurnsPerStep ?? 6;

  return Effect.gen(function* () {
    if (options.initialTimeMs !== undefined) {
      yield* TestClock.setTime(options.initialTimeMs);
    }
    const doneRef = yield* Ref.make(false);
    const fiber = yield* Effect.forkChild(
      effect.pipe(Effect.ensuring(Ref.set(doneRef, true))),
    );

    for (let step = 0; step < maxSteps; step += 1) {
      for (let turn = 0; turn < microtaskTurns; turn += 1) {
        yield* Effect.yieldNow;
        yield* Effect.promise(() => new Promise<void>((resolveTurn) => setImmediate(resolveTurn)));
        if (yield* Ref.get(doneRef)) break;
      }
      if (yield* Ref.get(doneRef)) break;
      yield* TestClock.adjust(Duration.millis(stepMs));
      const virtualNowMs = yield* Clock.currentTimeMillis;
      options.onStep?.(virtualNowMs);
    }

    return yield* Fiber.join(fiber);
  }).pipe(Effect.provide(TestClock.layer()));
}
