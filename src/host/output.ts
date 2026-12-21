import { Context, Effect, Layer, Option } from "effect";
import { Fault, redact } from "../kernel/errors.ts";

export interface CliOutputTapService {
  readonly write: (line: string, stream: "stdout" | "stderr") => Effect.Effect<void, Fault>;
}

export class CliOutputTap extends Context.Service<CliOutputTap, CliOutputTapService>()("cursor-use/CliOutputTap") {}

export function makeOutputCapture(): {
  readonly layer: Layer.Layer<CliOutputTap>;
  readonly stdout: Array<string>;
  readonly stderr: Array<string>;
} {
  const stdout: Array<string> = [];
  const stderr: Array<string> = [];
  const layer = Layer.succeed(CliOutputTap, {
    write: (line, stream) =>
      Effect.sync(() => {
        if (stream === "stdout") stdout.push(line);
        else stderr.push(line);
      }),
  });
  return { layer, stdout, stderr };
}

function writeProcessStream(line: string, stream: "stdout" | "stderr", failureMessage: string): Effect.Effect<void, Fault> {
  return Effect.tryPromise({
    try: () =>
      new Promise<void>((resolve, reject) => {
        const target = stream === "stdout" ? process.stdout : process.stderr;
        const onError = (error: Error) => reject(error);
        target.once("error", onError);
        target.write(line, (error) => {
          if (error) reject(error);
          else {
            target.off("error", onError);
            resolve();
          }
        });
      }),
    catch: () => new Fault({ code: "OUTPUT_ERROR", message: failureMessage }),
  }).pipe(Effect.asVoid);
}

export function writeJson(value: unknown, stream: "stdout" | "stderr" = "stdout") {
  return Effect.gen(function* () {
    const line = `${redact(JSON.stringify(value))}\n`;
    const tap = yield* Effect.serviceOption(CliOutputTap);
    if (Option.isSome(tap)) {
      return yield* tap.value.write(line, stream);
    }
    return yield* writeProcessStream(
      line,
      stream,
      `Unable to write ${stream}. Preserve the request ID before retrying any cloud operation.`,
    );
  });
}

export function writeText(text: string, stream: "stdout" | "stderr" = "stdout") {
  return Effect.gen(function* () {
    const line = text.endsWith("\n") ? text : `${text}\n`;
    const tap = yield* Effect.serviceOption(CliOutputTap);
    if (Option.isSome(tap)) {
      return yield* tap.value.write(line, stream);
    }
    return yield* writeProcessStream(line, stream, `Unable to write ${stream}.`);
  });
}

export const respond = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(
  Effect.flatMap((data) => writeJson({ ok: true, data })),
);
