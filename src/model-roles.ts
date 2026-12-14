import { assertInput, Fault } from "./errors.ts";
import type * as S from "./schemas.ts";

export const THINKING_LEVELS = ["none", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
export type ThinkingLevel = (typeof THINKING_LEVELS)[number];
export type SpeedPreference = "fast" | "slow";
export type ModelRolesMap = Readonly<Record<string, string | ReadonlyArray<string>>>;

export type ParsedModelSpec = {
  readonly kind: "role" | "model";
  readonly target: string;
  readonly level?: ThinkingLevel | undefined;
  readonly speed?: SpeedPreference | undefined;
};

export type ResolvedCandidate = {
  readonly id: string;
  readonly level?: ThinkingLevel | undefined;
  readonly levelFromOverride?: boolean | undefined;
  readonly speed?: SpeedPreference | undefined;
  readonly speedFromOverride?: boolean | undefined;
  readonly explicitParams?: ReadonlyArray<typeof S.ModelParam.Type> | undefined;
};

export type ResolvedModelChoice = {
  readonly id: string;
  readonly params?: ReadonlyArray<typeof S.ModelParam.Type> | undefined;
  readonly requested: string;
};

export type ModelSelectionPlan = {
  readonly requested: string;
  readonly fromRole: boolean;
  readonly applyDefaultThinking: boolean;
  readonly candidates: ReadonlyArray<ResolvedCandidate>;
};

const ROLE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const MODEL_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$/;

export function isThinkingLevel(value: string): value is ThinkingLevel {
  return (THINKING_LEVELS as ReadonlyArray<string>).includes(value);
}

export function parseModelSpec(raw: string, errorCode: "INVALID_INPUT" | "INVALID_CONFIG" = "INVALID_INPUT"): ParsedModelSpec {
  const fail = (message: string): never => {
    throw new Fault({ code: errorCode, message });
  };
  if (!raw || raw.trim() !== raw) fail("Model or @role specifier cannot be blank or contain surrounding whitespace.");
  const parts = raw.split(":");
  const head = parts[0]!;
  if (!head) fail("Missing model ID or @role name.");
  const isRole = head.startsWith("@");
  const target = isRole ? head.slice(1) : head;
  if (isRole) {
    if (!ROLE_NAME_RE.test(target)) fail(`Invalid role reference "${head}". Expected @<role-name>.`);
  } else if (!MODEL_ID_RE.test(target)) {
    fail(`Invalid model ID "${target}".`);
  }
  let level: ThinkingLevel | undefined;
  let speed: SpeedPreference | undefined;
  for (const mod of parts.slice(1)) {
    if (isThinkingLevel(mod)) {
      if (level !== undefined) fail(`Duplicate thinking level modifier in "${raw}".`);
      level = mod;
    } else if (mod === "fast" || mod === "slow") {
      if (speed !== undefined) fail(`Duplicate speed modifier in "${raw}".`);
      speed = mod;
    } else {
      fail(`Unsupported model modifier "${mod}" in "${raw}". Use none|minimal|low|medium|high|xhigh|max or fast|slow.`);
    }
  }
  return { kind: isRole ? "role" : "model", target, ...(level ? { level } : {}), ...(speed ? { speed } : {}) };
}

export function expandRoleCandidates(
  roleName: string,
  roles: ModelRolesMap,
  overrideLevel?: ThinkingLevel,
  overrideSpeed?: SpeedPreference,
  errorCode: "INVALID_INPUT" | "INVALID_CONFIG" = "INVALID_INPUT",
): ReadonlyArray<ResolvedCandidate> {
  const fail = (message: string): never => {
    throw new Fault({ code: errorCode, message });
  };
  const expand = (
    name: string,
    stack: ReadonlyArray<string>,
    lvl?: ThinkingLevel,
    lvlFromOverride?: boolean,
    spd?: SpeedPreference,
    spdFromOverride?: boolean,
  ): ResolvedCandidate[] => {
    if (stack.includes(name)) fail(`Circular modelRoles reference: ${[...stack, name].map((r) => `@${r}`).join(" -> ")}.`);
    if (stack.length >= 8) fail(`modelRoles indirection exceeded maximum depth (8) at @${name}.`);
    const entry = roles[name];
    if (entry === undefined) return fail(`Model role "@${name}" is not defined in modelRoles.`);
    const items: ReadonlyArray<string> = typeof entry === "string" ? [entry] : entry;
    if (items.length === 0 || items.length > 10) fail(`modelRoles.${name} must contain 1 to 10 candidates.`);
    const out: ResolvedCandidate[] = [];
    for (const raw of items) {
      const spec = parseModelSpec(raw, errorCode);
      const nextLevel = lvl ?? spec.level;
      const nextLevelOverride = lvl !== undefined ? Boolean(lvlFromOverride) : false;
      const nextSpeed = spd ?? spec.speed;
      const nextSpeedOverride = spd !== undefined ? Boolean(spdFromOverride) : false;
      if (spec.kind === "role") {
        out.push(...expand(spec.target, [...stack, name], nextLevel, nextLevelOverride, nextSpeed, nextSpeedOverride));
      } else {
        out.push({
          id: spec.target,
          ...(nextLevel ? { level: nextLevel, ...(nextLevelOverride ? { levelFromOverride: true } : {}) } : {}),
          ...(nextSpeed ? { speed: nextSpeed, ...(nextSpeedOverride ? { speedFromOverride: true } : {}) } : {}),
        });
      }
    }
    return out;
  };
  const deduped: ResolvedCandidate[] = [];
  const seen = new Set<string>();
  for (const cand of expand(roleName, [], overrideLevel, overrideLevel !== undefined, overrideSpeed, overrideSpeed !== undefined)) {
    const key = `${cand.id}:${cand.level ?? ""}:${cand.speed ?? ""}`;
    if (!seen.has(key)) {
      seen.add(key);
      deduped.push(cand);
    }
  }
  return deduped;
}

export function validateModelRolesConfig(roles: ModelRolesMap): void {
  const names = Object.keys(roles);
  if (names.length > 64) throw new Fault({ code: "INVALID_CONFIG", message: "modelRoles supports at most 64 roles." });
  for (const name of names) {
    if (!ROLE_NAME_RE.test(name)) {
      throw new Fault({ code: "INVALID_CONFIG", message: `Invalid modelRoles key "${name}". Role keys must not start with @.` });
    }
  }
  for (const name of names) {
    expandRoleCandidates(name, roles, undefined, undefined, "INVALID_CONFIG");
  }
}

export function planModelSelection(input: {
  cliModel?: string | undefined;
  explicitParams?: ReadonlyArray<typeof S.ModelParam.Type> | undefined;
  configModel?: { readonly id: string; readonly params?: ReadonlyArray<typeof S.ModelParam.Type> | undefined } | undefined;
  modelRoles?: ModelRolesMap | undefined;
}): ModelSelectionPlan | undefined {
  if (input.cliModel !== undefined) {
    const spec = parseModelSpec(input.cliModel, "INVALID_INPUT");
    if ((spec.level || spec.speed) && input.explicitParams !== undefined) {
      throw new Fault({ code: "INVALID_INPUT", message: "Do not combine :level/:fast modifiers on --model with --model-params-file." });
    }
    if (spec.kind === "role") {
      const roles = input.modelRoles ?? {};
      const candidates = expandRoleCandidates(spec.target, roles, spec.level, spec.speed, "INVALID_INPUT");
      return {
        requested: input.cliModel,
        fromRole: true,
        applyDefaultThinking: input.explicitParams === undefined,
        candidates: input.explicitParams ? candidates.map((c) => ({ id: c.id, explicitParams: input.explicitParams })) : candidates,
      };
    }
    return {
      requested: input.cliModel,
      fromRole: false,
      applyDefaultThinking: false,
      candidates: [{
        id: spec.target,
        ...(spec.level ? { level: spec.level } : {}),
        ...(spec.speed ? { speed: spec.speed } : {}),
        ...(input.explicitParams ? { explicitParams: input.explicitParams } : {}),
      }],
    };
  }
  if (input.modelRoles && input.modelRoles.default !== undefined) {
    const candidates = expandRoleCandidates("default", input.modelRoles, undefined, undefined, "INVALID_INPUT");
    return {
      requested: "@default",
      fromRole: true,
      applyDefaultThinking: input.explicitParams === undefined,
      candidates: input.explicitParams ? candidates.map((c) => ({ id: c.id, explicitParams: input.explicitParams })) : candidates,
    };
  }
  if (input.configModel !== undefined) {
    const params = input.explicitParams ?? input.configModel.params;
    return {
      requested: input.configModel.id,
      fromRole: false,
      applyDefaultThinking: false,
      candidates: [{ id: input.configModel.id, ...(params ? { explicitParams: params } : {}) }],
    };
  }
  if (input.explicitParams !== undefined) {
    assertInput(false, "Model parameters require --model.");
  }
  return undefined;
}

function parseContextK(params: ReadonlyArray<typeof S.ModelParam.Type>): number {
  const ctx = params.find((p) => p.id === "context")?.value;
  if (!ctx) return 0;
  const match = ctx.toLowerCase().match(/^(\d+(?:\.\d+)?)\s*(k|m)?$/);
  if (!match) return 0;
  const n = Number(match[1]);
  return match[2] === "m" ? n * 1000 : n;
}

function variantLevelIndex(params: ReadonlyArray<typeof S.ModelParam.Type>): number | undefined {
  for (const key of ["reasoning_effort", "reasoning", "effort"]) {
    const found = params.find((p) => p.id === key)?.value;
    if (found && isThinkingLevel(found)) return THINKING_LEVELS.indexOf(found);
  }
  const thinking = params.find((p) => p.id === "thinking")?.value;
  if (thinking === "true") return THINKING_LEVELS.indexOf("high");
  if (thinking === "false") return THINKING_LEVELS.indexOf("none");
  return undefined;
}

function pickBestVariant(
  model: typeof S.Model.Type,
  targetLevel: ThinkingLevel | undefined,
  targetSpeed: SpeedPreference | undefined,
  strict: { readonly requireLevel: boolean; readonly requireSpeed: boolean },
): ReadonlyArray<typeof S.ModelParam.Type> | undefined | null {
  const variants = (model.variants ?? []).filter((v) => v.params.length > 0);
  const targetIdx = targetLevel !== undefined ? THINKING_LEVELS.indexOf(targetLevel) : undefined;
  const hasEffortVariants = variants.some((v) => variantLevelIndex(v.params) !== undefined);
  const hasFastVariants = variants.some((v) => v.params.some((p) => p.id === "fast"));
  if (strict.requireLevel && !hasEffortVariants) return null;
  if (strict.requireSpeed && !hasFastVariants) return null;
  if (variants.length === 0) return undefined;

  const pool = targetIdx !== undefined && hasEffortVariants
    ? variants.filter((v) => variantLevelIndex(v.params) !== undefined)
    : variants;

  const scored = pool.map((variant) => {
    const vIdx = variantLevelIndex(variant.params);
    const effortPenalty = targetIdx !== undefined && hasEffortVariants && vIdx !== undefined
      ? Math.abs(vIdx - targetIdx) * 10_000 + (vIdx < targetIdx ? 500 : 0)
      : 0;
    const thinkingParam = variant.params.find((p) => p.id === "thinking")?.value;
    const thinkingPenalty = targetIdx !== undefined && thinkingParam !== undefined
      ? (targetIdx >= 2 ? (thinkingParam === "true" ? 0 : 300) : (thinkingParam === "false" ? 0 : 300))
      : 0;
    const fastParam = variant.params.find((p) => p.id === "fast")?.value;
    let speedPenalty = 0;
    if (hasFastVariants) {
      if (targetSpeed === "fast") speedPenalty = fastParam === "true" ? 0 : 1_000;
      else if (targetSpeed === "slow") speedPenalty = fastParam === "false" ? 0 : 1_000;
      else if (fastParam !== undefined) speedPenalty = variant.isDefault ? 0 : (fastParam === "false" ? 2 : 4);
    }
    const contextBonus = Math.min(parseContextK(variant.params) / 100, 50);
    const defaultBonus = variant.isDefault ? 1.5 : 0;
    const maxBonus = variant.isMaxMode ? 0.5 : 0;
    const score = -(effortPenalty + thinkingPenalty + speedPenalty) + contextBonus + defaultBonus + maxBonus;
    return { variant, score };
  });
  scored.sort((a, b) => b.score - a.score);
  return scored[0]?.variant.params;
}

export function resolveModelsAgainstCatalog(
  plan: ModelSelectionPlan,
  catalogItems: ReadonlyArray<typeof S.Model.Type>,
  defaultThinkingLevel?: ThinkingLevel,
): ReadonlyArray<ResolvedModelChoice> {
  const choices: ResolvedModelChoice[] = [];
  let modifierFailure: string | undefined;
  for (const cand of plan.candidates) {
    const matched = catalogItems.find((item) => item.id === cand.id || (item.aliases ?? []).includes(cand.id));
    if (!matched) continue;
    if (cand.explicitParams !== undefined) {
      for (const param of cand.explicitParams) {
        const definition = matched.parameters?.find((p) => p.id === param.id);
        const supported = definition
          ? definition.values.some((v) => v.value === param.value)
          : matched.variants?.some((v) => v.params.some((p) => p.id === param.id && p.value === param.value));
        if (!supported) throw new Fault({ code: "INVALID_INPUT", message: `Unsupported model parameter: ${param.id}.` });
      }
      if (
        cand.explicitParams.length &&
        matched.variants?.length &&
        !matched.variants.some((v) => cand.explicitParams!.every((p) => v.params.some((vp) => vp.id === p.id && vp.value === p.value)))
      ) {
        throw new Fault({ code: "INVALID_INPUT", message: "The requested model parameter combination is not a listed variant." });
      }
      choices.push({ id: matched.id, ...(cand.explicitParams.length ? { params: cand.explicitParams } : {}), requested: plan.requested });
      continue;
    }
    const effectiveLevel = cand.level ?? (plan.applyDefaultThinking ? defaultThinkingLevel : undefined);
    const effectiveSpeed = cand.speed;
    if (!effectiveLevel && !effectiveSpeed) {
      choices.push({ id: matched.id, requested: plan.requested });
      continue;
    }
    const requireLevel = cand.level !== undefined && !cand.levelFromOverride;
    const requireSpeed = cand.speed !== undefined && !cand.speedFromOverride;
    const variantParams = pickBestVariant(matched, effectiveLevel, effectiveSpeed, { requireLevel, requireSpeed });
    if (variantParams === null) {
      modifierFailure ??= `Model "${matched.id}" does not support requested modifier "${[cand.level, cand.speed].filter(Boolean).join(":")}".`;
      continue;
    }
    choices.push({ id: matched.id, ...(variantParams && variantParams.length ? { params: variantParams } : {}), requested: plan.requested });
  }
  if (choices.length > 0) return choices;
  if (modifierFailure) throw new Fault({ code: "INVALID_INPUT", message: modifierFailure });
  throw new Fault({
    code: "INVALID_INPUT",
    message: plan.candidates.length === 1
      ? "The requested model ID is not in this account's model catalog."
      : `None of the candidate models for ${plan.requested} are in this account's model catalog (${plan.candidates.map((c) => c.id).join(", ")}).`,
  });
}

export function resolveModelAgainstCatalog(
  plan: ModelSelectionPlan,
  catalogItems: ReadonlyArray<typeof S.Model.Type>,
  defaultThinkingLevel?: ThinkingLevel,
): ResolvedModelChoice {
  return resolveModelsAgainstCatalog(plan, catalogItems, defaultThinkingLevel)[0]!;
}
