import { Effect, Option } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { name, version } from "../../../package.json";
import { Fault } from "../../kernel/errors.ts";
import * as operations from "../../modules/agents/operations.ts";
import {
  getEmbeddedSkill,
  installBundledSkill,
  resolveBundledSkillPath,
  SKILL_SECTIONS,
  uninstallBundledSkill,
} from "../../modules/skill/service.ts";
import { traceEvents } from "../../platform/trace.ts";
import { respond, writeJson, writeText } from "../output.ts";
import {
  agentsCommand,
  oneShotRun,
  receiptsCommand,
  runsCommand,
} from "./agents-commands.ts";
import {
  artifactsCommand,
  environmentsCommand,
  quotaCommand,
  statsCommand,
} from "./envs-artifacts-commands.ts";
import {
  agentIdFlag,
  booleanFlag,
  boundedIntFlag,
  JsonSetting,
  optional,
  optionalString,
  ROOT_GLOBAL_FLAGS,
} from "./flags.ts";
import { jobCommand, poolCommand } from "./jobs-pool-commands.ts";
import { vmCommand } from "./vm-commands.ts";

export const rootCommand = Command.make(name).pipe(
  Command.withDescription("Control Cursor Cloud Agents with recoverable requests and JSON results."),
);

export const skillCommand = Command.validate(
  Command.make(
    "skill",
    {
      path: booleanFlag("path").pipe(
        Flag.withDescription("Print filesystem path to bundled SKILL.md (materializing a read-only cache copy for standalone compiled binaries)."),
      ),
      section: Flag.Literals("section", SKILL_SECTIONS).pipe(
        Flag.optional,
        Flag.withDescription("Print a specific embedded reference section: vm-pool | jobs-artifacts | envs-models | recovery | all."),
      ),
      install: booleanFlag("install").pipe(
        Flag.withDescription("Install bundled cursor-use skill and references into host skills directory."),
      ),
      uninstall: booleanFlag("uninstall").pipe(
        Flag.withDescription("Remove cursor-use-managed skill directory from host skills directory."),
      ),
      dest: Flag.Directory("dest").pipe(
        Flag.optional,
        Flag.withDescription("Target skills directory for --install/--uninstall (default: ~/.agents/skills)."),
      ),
      force: booleanFlag("force").pipe(
        Flag.withDescription("Replace or remove an existing unmanaged or symlinked skill entry on --install/--uninstall."),
      ),
    },
    (args) =>
      Effect.gen(function* () {
        const json = yield* JsonSetting;
        if (args.install) {
          return yield* respond(installBundledSkill({ dest: optional(args.dest), force: args.force }));
        }
        if (args.uninstall) {
          return yield* respond(uninstallBundledSkill({ dest: optional(args.dest), force: args.force }));
        }
        if (args.path) {
          const info = yield* resolveBundledSkillPath();
          return yield* json ? writeJson({ ok: true, data: info }) : writeText(info.path);
        }
        const info = yield* operations.validate(() => getEmbeddedSkill(optional(args.section)));
        return yield* json ? writeJson({ ok: true, data: info }) : writeText(info.content);
      }),
  ),
  (args) => {
    const modeCount = Number(args.path) + Number(args.install) + Number(args.uninstall) + Number(Option.isSome(args.section));
    if (modeCount > 1) {
      return Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "Pass at most one of --path, --section, --install, or --uninstall." }),
      );
    }
    if (!args.install && !args.uninstall && (Option.isSome(args.dest) || args.force)) {
      return Effect.fail(
        new Fault({ code: "INVALID_INPUT", message: "--dest and --force apply only with --install or --uninstall." }),
      );
    }
    return Effect.void;
  },
).pipe(
  Command.withDescription("Print or install the built-in cursor-use agent skill shipped with this CLI binary."),
);

export const command = rootCommand.pipe(
  Command.withSubcommands([
    skillCommand,
    Command.make("capabilities", {}, () => respond(Effect.succeed(operations.capabilities))),
    Command.make(
      "trace",
      {
        selector: Argument.String("selector").pipe(
          Argument.withDescription("Match agent, VM name, job, delegation, request, slot, or lease id."),
        ),
        limit: boundedIntFlag("limit", 1, 5000).pipe(
          Flag.optional,
          Flag.withDescription("Maximum events to return (1-5000; default 200)."),
        ),
        eventType: optionalString("event-type").pipe(
          Flag.withDescription("Filter to one lifecycle event type."),
        ),
      },
      (args) =>
        respond(
          traceEvents({
            selector: args.selector,
            limit: optional(args.limit),
            eventType: optional(args.eventType),
          }),
        ),
    ).pipe(Command.withDescription("Print the redacted append-only lifecycle flight recorder for one selector.")),
    Command.make("doctor", {}, () =>
      respond(
        Effect.gen(function* () {
          return {
            identity: yield* operations.whoami(),
            runtime: { bun: Bun.version, version },
            capabilities: operations.capabilities,
          };
        }),
      ),
    ),
    Command.make("models", {}, () => respond(operations.models())),
    Command.make("repos", {}, () => respond(operations.repositories())),
    oneShotRun,
    vmCommand,
    agentsCommand,
    runsCommand,
    receiptsCommand,
    environmentsCommand,
    artifactsCommand,
    Command.make(
      "usage",
      { agentId: agentIdFlag, runId: optionalString("run-id") },
      (args) => respond(operations.usage(args.agentId, optional(args.runId))),
    ),
    statsCommand,
    quotaCommand,
    jobCommand,
    poolCommand,
    Command.make("projects").pipe(
      Command.withSubcommands([
        Command.make("list", {}, () =>
          Effect.fail(
            new Fault({
              code: "UNSUPPORTED",
              message: "Native Projects operations are out of cursor-use scope. Repositories and environment groups are not Projects.",
              details: { url: "https://cursor.com/docs/agent/projects" },
            }),
          ),
        ),
      ]),
    ),
  ]),
  Command.withGlobalFlags(ROOT_GLOBAL_FLAGS),
);
