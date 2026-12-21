import { Cause, Effect, Exit } from "effect";
import { CliConfig, type CliError, CliOutput, Command } from "effect/cli";
import { version } from "../../package.json";
import { Fault, formatErrorEnvelope } from "../kernel/errors.ts";
import {
  BUILT_IN_GLOBAL_FLAGS,
  CompactSetting,
  HostSetting,
  JsonSetting,
  LocalSetting,
  optional,
  ROOT_GLOBAL_FLAGS,
} from "./cli/flags.ts";
import { command, rootCommand, skillCommand } from "./cli/root.ts";
import {
  collectCommandSpecs,
  resolveCommandSpec,
  resolveSubcommandPath,
  specAcceptsFlag,
} from "./cli/spec.ts";
import { writeJson } from "./output.ts";

export {
  BUILT_IN_GLOBAL_FLAGS,
  collectCommandSpecs,
  command,
  CompactSetting,
  HostSetting,
  JsonSetting,
  LocalSetting,
  resolveCommandSpec,
  resolveSubcommandPath,
  ROOT_GLOBAL_FLAGS,
  rootCommand,
  skillCommand,
  specAcceptsFlag,
};

function executeCliProgram<R>(
  runEffect: Effect.Effect<void, Fault | CliError.CliError, R>,
) {
  return Effect.gen(function* () {
    const diagnostics: Array<string> = [];
    const plainFormatter = CliOutput.defaultFormatter({ colors: false });
    const presenterLayer = CliOutput.layerPresenter({
      present: (event) => {
        if (event._tag === "InvalidInvocation") {
          diagnostics.push(plainFormatter.formatErrors(event.errors));
          return Effect.void;
        }
        return CliOutput.defaultPresenter.present(event);
      },
    });

    const result = yield* runEffect.pipe(
      Effect.provide(CliConfig.layer({ builtIns: BUILT_IN_GLOBAL_FLAGS })),
      Effect.provide(presenterLayer),
      Effect.catchTag("ShowHelp", (error) =>
        error.errors.length === 0 ? Effect.void : Effect.fail(error),
      ),
      Effect.exit,
    );

    if (Exit.isSuccess(result)) {
      return;
    }

    if (Cause.hasInterruptsOnly(result.cause)) return yield* Effect.failCause(result.cause);
    const error = optional(Cause.findErrorOption(result.cause));
    const fault = error instanceof Fault
      ? error
      : new Fault({
          code: error === undefined ? "INTERNAL_ERROR" : "INVALID_INPUT",
          message: error === undefined ? "Unexpected CLI defect." : "Invalid command arguments.",
          details: error === undefined ? Cause.pretty(result.cause) : { diagnostics },
        });
    yield* writeJson(formatErrorEnvelope(fault), "stderr");
    return yield* Effect.fail(fault);
  });
}

export const cli = executeCliProgram(Command.run(command, { version }));

export const runCliWithArgs = (argv: ReadonlyArray<string>) =>
  executeCliProgram(Command.runWith(command, { version })(argv));
