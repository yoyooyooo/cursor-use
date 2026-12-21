import { Option } from "effect";
import { CommandSpec } from "effect/cli";
import { BUILT_IN_GLOBAL_FLAGS } from "./flags.ts";
import { command as defaultRootCommand } from "./root.ts";

type AnyCommand = Parameters<typeof CommandSpec.resolve>[0];

export function resolveCommandSpec(
  path: ReadonlyArray<string>,
  root: AnyCommand = defaultRootCommand,
): Option.Option<CommandSpec.Spec> {
  return CommandSpec.resolve(root, path, { builtIns: BUILT_IN_GLOBAL_FLAGS });
}

export function collectCommandSpecs(root: AnyCommand = defaultRootCommand): ReadonlyArray<CommandSpec.Spec> {
  const specs: Array<CommandSpec.Spec> = [];
  const queue: Array<ReadonlyArray<string>> = [[root.name]];

  while (queue.length > 0) {
    const currentPath = queue.shift()!;
    const resolved = resolveCommandSpec(currentPath, root);
    if (Option.isNone(resolved)) continue;
    const spec = resolved.value;
    specs.push(spec);
    for (const sub of spec.subcommands) {
      queue.push([...currentPath, sub.name]);
    }
  }

  return specs;
}

export function resolveSubcommandPath(
  subcommandTokens: ReadonlyArray<string>,
  root: AnyCommand = defaultRootCommand,
): Option.Option<CommandSpec.Spec> {
  const canonicalPath: Array<string> = [root.name];
  let current = resolveCommandSpec(canonicalPath, root);
  if (Option.isNone(current)) return Option.none();

  for (const token of subcommandTokens) {
    const matched = current.value.subcommands.find((sub) => sub.name === token || sub.alias === token);
    if (!matched) return Option.none();
    canonicalPath.push(matched.name);
    current = resolveCommandSpec(canonicalPath, root);
    if (Option.isNone(current)) return Option.none();
  }

  return current;
}

export function specAcceptsFlag(spec: CommandSpec.Spec, rawFlagName: string): boolean {
  const normalized = rawFlagName.replace(/^--/, "");
  return spec.flags.some((flag) => flag.name === normalized || flag.aliases.includes(normalized) || flag.negation === normalized);
}
