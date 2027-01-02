import { createHash } from "node:crypto";
import { assertInput, Fault } from "../../kernel/errors.ts";
import {
  parseModelSpec,
  planModelSelection,
  type ModelRolesMap,
  type ModelSelectionPlan,
  type ResolvedCandidate,
  type ThinkingLevel,
} from "../../kernel/model-roles.ts";
import {
  allowedBarsForTier,
  classifyModelQuotaBar,
  DEFAULT_CHEAP_TIER_SPECS,
  DEFAULT_TINY_TIER_SPECS,
  inferLowCostTier,
  type LowCostTier,
} from "../../platform/quota.ts";

export type RepositoryInput = {
  url: string;
  startingRef?: string | undefined;
  prUrl?: string | undefined;
};
export type ModelParam = { id: string; value: string };
export type LaunchInput = {
  prompt: string;
  env?: string | undefined;
  repo?: string | undefined;
  ref?: string | undefined;
  pr?: string | undefined;
  repos?: ReadonlyArray<RepositoryInput> | undefined;
  scratch?: boolean | undefined;
  model?: string | undefined;
  tier?: string | undefined;
  modelParams?: ReadonlyArray<ModelParam> | undefined;
  configModel?: { readonly id: string; readonly params?: ReadonlyArray<ModelParam> | undefined } | undefined;
  modelRoles?: ModelRolesMap | undefined;
  defaultThinkingLevel?: ThinkingLevel | undefined;
  name?: string | undefined;
  autoPr?: boolean | undefined;
  pushToRef?: boolean | undefined;
  skipReviewerRequest?: boolean | undefined;
  mode?: string | undefined;
  requestId?: string | undefined;
  exactFingerprint?: string | undefined;
};

const PROTECTED_BRANCHES = new Set(["main", "master", "trunk", "prod", "production"]);

export function validateRepository(repository: string) {
  let url: URL;
  try {
    url = new URL(repository);
  } catch {
    assertInput(false, "Use an HTTPS GitHub repository URL without credentials, port, query or fragment.");
  }
  assertInput(url.protocol === "https:" && url.hostname === "github.com" && !url.port && /^\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/?$/.test(url.pathname) && !url.username && !url.password && !url.search && !url.hash, "Use an HTTPS GitHub repository URL without credentials, port, query or fragment.");
  return repository;
}

export function parsePullRequestUrl(prUrl: string): { repoUrl: string; prUrl: string } {
  let url: URL;
  try {
    url = new URL(prUrl);
  } catch {
    assertInput(false, "Use an HTTPS GitHub pull request URL (https://github.com/<owner>/<repo>/pull/<number>).");
  }
  const match = url.pathname.match(/^\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pull\/(\d+)\/?$/);
  assertInput(
    url.protocol === "https:" && url.hostname === "github.com" && !url.port && Boolean(match) && !url.username && !url.password && !url.search && !url.hash,
    "Use an HTTPS GitHub pull request URL (https://github.com/<owner>/<repo>/pull/<number>).",
  );
  const owner = match![1]!;
  const repo = match![2]!;
  const num = match![3]!;
  return {
    repoUrl: `https://github.com/${owner}/${repo}`,
    prUrl: `https://github.com/${owner}/${repo}/pull/${num}`,
  };
}

function assertNonProtectedBranch(ref: string | undefined, context: string) {
  assertInput(ref !== undefined && ref.trim().length > 0, `${context} requires an explicit non-protected branch reference.`);
  const normalized = ref.trim().replace(/^refs\/heads\//i, "").toLowerCase();
  assertInput(!PROTECTED_BRANCHES.has(normalized), `--push-to-ref refuses protected mainline branch "${ref}".`);
}

export function validatePrompt(prompt: string) {
  assertInput(prompt.trim().length > 0 && Buffer.byteLength(prompt) <= 512 * 1024, "Prompt must be non-empty and at most 512 KiB.");
}

export function resolveLaunchPlan(input: LaunchInput): {
  readonly body: Record<string, unknown>;
  readonly modelPlan?: ModelSelectionPlan | undefined;
  readonly lowCostTier?: LowCostTier | undefined;
} {
  validatePrompt(input.prompt);
  assertInput(
    [input.env !== undefined, input.repo !== undefined, input.repos !== undefined, input.pr !== undefined, input.scratch === true].filter(Boolean).length === 1,
    "Choose exactly one of --env, --repo, --repos-file, --pr or --scratch.",
  );
  assertInput(
    input.ref === undefined || (Boolean(input.repo) && input.ref.trim().length > 0),
    "--ref requires --repo and a non-empty reference, not --env, --pr or --repos-file (Cursor resolves PR refs directly from --pr).",
  );
  assertInput(input.mode === undefined || input.mode === "agent" || input.mode === "plan", "Mode must be agent or plan.");
  assertInput(input.name === undefined || (input.name.trim().length > 0 && input.name.length <= 100), "Agent name must contain 1-100 characters.");
  assertInput(!input.skipReviewerRequest || input.autoPr === true, "--skip-reviewer-request requires --auto-pr.");
  if (input.env !== undefined) assertInput(input.env.trim() === input.env && input.env.length > 0 && input.env.length <= 200, "Use the exact saved environment name without surrounding whitespace.");
  if (input.requestId !== undefined) assertInput(/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(input.requestId), "Request ID must be 1-128 simple identifier characters.");

  const parsedPr = input.pr !== undefined ? parsePullRequestUrl(input.pr) : undefined;
  const repos: ReadonlyArray<RepositoryInput> | undefined = input.repos
    ?? (parsedPr ? [{ url: parsedPr.repoUrl, prUrl: parsedPr.prUrl }] : undefined)
    ?? (input.repo !== undefined ? [{ url: input.repo, ...(input.ref ? { startingRef: input.ref } : {}) }] : undefined);

  if (input.pushToRef) {
    assertInput(!input.scratch && !input.env, "--push-to-ref is only valid with --pr, --repo (with --ref), or --repos-file.");
    assertInput(repos !== undefined && repos.length > 0, "--push-to-ref requires at least one repository or pull request target.");
    for (const repo of repos) {
      if (repo.prUrl === undefined || repo.startingRef !== undefined) {
        assertNonProtectedBranch(repo.startingRef, "--push-to-ref");
      }
    }
  }

  if (repos) {
    assertInput(repos.length > 0 && repos.length <= 20, "Provide between 1 and 20 repositories.");
    const seen = new Set<string>();
    for (const repo of repos) {
      validateRepository(repo.url);
      assertInput(repo.startingRef === undefined || repo.startingRef.trim().length > 0, "Repository references cannot be empty.");
      if (repo.prUrl !== undefined) {
        const checkPr = parsePullRequestUrl(repo.prUrl);
        assertInput(
          checkPr.repoUrl.toLowerCase() === repo.url.toLowerCase().replace(/\/$/, "").replace(/\.git$/, ""),
          "prUrl must belong to the same repository as url.",
        );
      }
      const key = repo.url.toLowerCase().replace(/\/$/, "").replace(/\.git$/, "");
      assertInput(!seen.has(key), "Duplicate repository URLs are not allowed.");
      seen.add(key);
    }
  }

  const params = input.modelParams ? [...input.modelParams].sort((a, b) => a.id.localeCompare(b.id)) : undefined;
  if (params) {
    assertInput(params.length <= 30 && new Set(params.map(p => p.id)).size === params.length, "Model parameter IDs must be unique (maximum 30).");
    for (const p of params) assertInput(p.id.length > 0 && p.id.length <= 100 && p.value.length <= 500, "Invalid model parameter ID or value.");
  }

  const lowCostTier = inferLowCostTier(input.tier, input.model);
  let effectiveCliModel = input.model;
  let effectiveRoles = input.modelRoles;
  if (lowCostTier !== undefined && effectiveCliModel === undefined) {
    effectiveCliModel = `@${lowCostTier}`;
    if (!effectiveRoles || !Object.prototype.hasOwnProperty.call(effectiveRoles, lowCostTier)) {
      effectiveRoles = {
        ...(effectiveRoles ?? {}),
        [lowCostTier]: lowCostTier === "cheap" ? [...DEFAULT_CHEAP_TIER_SPECS] : [...DEFAULT_TINY_TIER_SPECS],
      };
    }
  } else if (lowCostTier !== undefined && effectiveCliModel?.startsWith(`@${lowCostTier}`)) {
    if (!effectiveRoles || !Object.prototype.hasOwnProperty.call(effectiveRoles, lowCostTier)) {
      effectiveRoles = {
        ...(effectiveRoles ?? {}),
        [lowCostTier]: lowCostTier === "cheap" ? [...DEFAULT_CHEAP_TIER_SPECS] : [...DEFAULT_TINY_TIER_SPECS],
      };
    }
  }

  let modelPlan = planModelSelection({
    cliModel: effectiveCliModel,
    explicitParams: params,
    configModel: input.configModel,
    modelRoles: effectiveRoles,
  });

  if (lowCostTier !== undefined && modelPlan !== undefined) {
    const allowedBars = allowedBarsForTier(lowCostTier);
    const rejected: string[] = [];
    const kept: ResolvedCandidate[] = [];
    for (const cand of modelPlan.candidates) {
      const cls = classifyModelQuotaBar(cand.id);
      if (cls === "premium" || !allowedBars.has(cls)) {
        rejected.push(cand.id);
      } else {
        kept.push(cand);
      }
    }
    if (kept.length === 0) {
      throw new Fault({
        code: "TIER_ESCALATION_BLOCKED",
        message: `Refusing to escalate --tier ${lowCostTier} to non-low-cost model candidates [${rejected.join(", ")}].`,
        status: 400,
        uncertain: false,
        nextStep: "select-low-cost-model-or-omit-tier",
        details: { tier: lowCostTier, allowEscalationToWorker: false, rejectedPremiumModels: rejected },
      });
    }
    modelPlan = { ...modelPlan, candidates: kept };
  } else if (lowCostTier !== undefined && modelPlan === undefined) {
    const specs = lowCostTier === "cheap" ? DEFAULT_CHEAP_TIER_SPECS : DEFAULT_TINY_TIER_SPECS;
    const cands: ResolvedCandidate[] = specs.map((raw) => {
      const p = parseModelSpec(raw, "INVALID_INPUT");
      return {
        id: p.target,
        ...(p.level ? { level: p.level } : {}),
        ...(p.speed ? { speed: p.speed } : {}),
        ...(params ? { explicitParams: params } : {}),
      };
    });
    modelPlan = {
      requested: `@${lowCostTier}`,
      fromRole: true,
      applyDefaultThinking: params === undefined,
      candidates: cands,
    };
  }

  const primary = modelPlan?.candidates[0];
  const staticParams = primary?.explicitParams
    ? [...primary.explicitParams].map((p) => ({ id: p.id, value: p.value }))
    : undefined;

  const body: Record<string, unknown> = {
    prompt: { text: input.prompt },
    autoCreatePR: input.autoPr ?? false,
    workOnCurrentBranch: input.pushToRef ?? false,
    ...(input.skipReviewerRequest ? { skipReviewerRequest: true } : {}),
    ...(input.env ? { env: { type: "cloud", name: input.env } } : {}),
    ...(repos ? {
      repos: repos.map((r) => ({
        url: r.url,
        ...(r.startingRef ? { startingRef: r.startingRef } : {}),
        ...(r.prUrl ? { prUrl: r.prUrl } : {}),
      })),
    } : {}),
    ...(primary ? { model: { id: primary.id, ...(staticParams && staticParams.length > 0 ? { params: staticParams } : {}) } } : {}),
    ...(input.name ? { name: input.name } : {}),
    ...(input.mode ? { mode: input.mode } : {}),
  };
  return { body, modelPlan, lowCostTier };
}

export function launchBody(input: LaunchInput): Record<string, unknown> {
  return resolveLaunchPlan(input).body;
}

export type LaunchGitPreview = {
  readonly source: "named-environment-snapshot" | "explicit-repos" | "pull-request" | "scratch";
  readonly repos: ReadonlyArray<RepositoryInput>;
  readonly reposProvenance: "request" | "unavailable";
  readonly requestIncludesRepos: boolean;
  readonly promptDoesNotReplaceSnapshotRepos: boolean;
  readonly envExclusiveOfRepoAndRef: boolean;
  readonly inspectWith: ReadonlyArray<string>;
  readonly authoritativeAfterLaunch: string;
};

export function launchGitPreview(input: LaunchInput, request: Record<string, unknown>): LaunchGitPreview {
  if (input.env) {
    return {
      source: "named-environment-snapshot",
      repos: [],
      reposProvenance: "unavailable",
      requestIncludesRepos: false,
      promptDoesNotReplaceSnapshotRepos: true,
      envExclusiveOfRepoAndRef: true,
      inspectWith: [`envs show --name ${input.env} --json`, "agents show / launch response field repos"],
      authoritativeAfterLaunch: "agent.repos",
    };
  }
  const repos = Array.isArray(request.repos) ? request.repos as ReadonlyArray<RepositoryInput> : [];
  return {
    source: input.scratch ? "scratch" : input.pr ? "pull-request" : "explicit-repos",
    repos,
    reposProvenance: "request",
    requestIncludesRepos: repos.length > 0,
    promptDoesNotReplaceSnapshotRepos: true,
    envExclusiveOfRepoAndRef: true,
    inspectWith: ["agents show / launch response field repos"],
    authoritativeAfterLaunch: "agent.repos",
  };
}

export function previewLaunch(input: LaunchInput) {
  const { body, modelPlan } = resolveLaunchPlan(input);
  const { prompt: _, ...request } = body;
  const primary = modelPlan?.candidates[0];
  const needsCatalogResolution = Boolean(
    modelPlan && (
      modelPlan.fromRole ||
      modelPlan.candidates.length > 1 ||
      primary?.level !== undefined ||
      primary?.speed !== undefined ||
      (modelPlan.applyDefaultThinking && input.defaultThinkingLevel !== undefined)
    ),
  );
  return {
    dryRun: true,
    remoteValidated: false,
    receiptCreated: false,
    request,
    ...(modelPlan ? {
      modelSelection: {
        requested: modelPlan.requested,
        fromRole: modelPlan.fromRole,
        candidates: modelPlan.candidates.map((c) => ({
          id: c.id,
          ...(c.level ? { level: c.level } : {}),
          ...(c.speed ? { speed: c.speed } : {}),
        })),
        remoteVariantResolutionRequired: needsCatalogResolution,
      },
    } : {}),
    git: launchGitPreview(input, request),
    promptBytes: Buffer.byteLength(input.prompt),
    promptSha256: createHash("sha256").update(input.prompt).digest("hex"),
  };
}
