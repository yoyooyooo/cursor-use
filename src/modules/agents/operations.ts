import { createHash, randomUUID } from "node:crypto";
import { Clock, Effect, Option, Schema } from "effect";
import { CursorApi, type Method } from "../../platform/cursor-api.ts";
import { currentIsoTimestamp, formatIsoTimestamp, liveClockMillisSync } from "../../kernel/clock.ts";
import { assertInput, Fault, FOLLOW_UP_BUSY_NEXT_STEP, updateFault, validate, validateAgentId, validateRunId } from "../../kernel/errors.ts";
import { ReceiptStore, type Receipt, type ReceiptUsage } from "../../platform/receipts.ts";
import * as S from "../../kernel/schemas.ts";
import { PoolStore } from "../pool/ports.ts";
import { resolveModelsAgainstCatalog, type ResolvedModelChoice } from "../../kernel/model-roles.ts";
import {
  classifyModelQuotaBar,
  filterPlanForLowCostTier,
  isQuotaExhaustionError,
  QuotaStore,
} from "../../platform/quota.ts";
import {
  parsePullRequestUrl,
  resolveLaunchPlan,
  validatePrompt,
  validateRepository,
  type LaunchInput,
} from "../env/launch-input.ts";
export { launchBody, previewLaunch, resolveLaunchPlan, type LaunchInput } from "../env/launch-input.ts";
export {
  createEnvironment,
  deleteEnvironment,
  deleteEnvironmentSecret,
  listEnvironmentBuilds,
  listEnvironmentHistory,
  listEnvironments,
  listEnvironmentSecrets,
  previewCreateEnvironment,
  previewUpdateEnvironment,
  rebuildEnvironment,
  resolveEnvironmentCapabilities,
  resolveEnvironmentId,
  resolveSecretValueInput,
  setEnvironmentSecret,
  showEnvironment,
  updateEnvironment,
  type BuildSettingsPatchInput,
  type CreateEnvironmentInput,
  type EnvironmentPlatform,
  type EnvPageOptions,
  type EnvSelector,
  type RebuildEnvironmentInput,
  type ResolvedEnvironmentCapabilities,
  type SetEnvironmentSecretInput,
  type UpdateEnvironmentInput,
} from "../env/environments.ts";

export const activeRunStatuses = new Set(["CREATING", "RUNNING", "WAITING_FOR_BACKGROUND_WORK"]);
export const terminalRunStatuses = new Set(["FINISHED", "ERROR", "CANCELLED", "EXPIRED"]);

export { validate };

function request<A>(method: Method, path: string, schema: Schema.Codec<A>, body?: unknown) {
  return Effect.gen(function* () {
    const api = yield* CursorApi;
    const raw = yield* api.request(method, path, body);
    return yield* S.decode(schema, raw, path).pipe(Effect.mapError((error) => updateFault(error, { uncertain: method !== "GET" })));
  });
}

const agentPath = (id: string) => `/v1/agents/${encodeURIComponent(id)}`;
const runPath = (agentId: string, runId: string) => `${agentPath(agentId)}/runs/${encodeURIComponent(runId)}`;

export const whoami = () => request("GET", "/v1/me", S.Me);
export const models = () =>
  Effect.gen(function* () {
    const data = yield* request("GET", "/v1/models", S.Models);
    const observedAt = yield* currentIsoTimestamp;
    return { ...data, source: "authoritative", observedAt, complete: true };
  });
export const repositories = () =>
  Effect.gen(function* () {
    const data = yield* request("GET", "/v1/repositories", S.Repositories);
    const observedAt = yield* currentIsoTimestamp;
    return { ...data, source: "authoritative", observedAt, complete: true };
  });

export const capabilities = {
  provider: "Cursor Cloud Agents v1",
  implemented: [
    "skill (print/path/install/uninstall bundled CLI agent skill)",
    "doctor",
    "models",
    "repos",
    "run (one-shot launch + wait + pull-artifacts + archive-on-finish)",
    "vm up/list/exec/push/pull/ssh/down/pin/unpin/reconcile (Linux & macOS dual-platform warm Cloud VMs with multi-user SSH discovery, --detach background exec, rsync --partial transient retry, 4-tier freeze confidence, bounded-parallel 0-token Tailscale SSH keeper & jittered 23.5h epoch rollover)",
    "vm cluster up/exec/down (bounded-parallel multi-VM fleet provisioning with --allow-partial quota ceiling discovery, zero-key sharded SSH command fan-out with CURSOR_VM_PEERS env injection, and zero-orphan teardown)",
    "agents list/show/result/launch/follow-up/steer/archive/unarchive/delete/stream/usage/reconcile",
    "runs list/show/wait/stream/cancel",
    "receipts list (--limit/--state/--operation)/show/bind-run",
    "envs list/show/create/update/delete/history/builds/rebuild",
    "envs secrets list/set/delete (zero-argv secret writes via --value-stdin or --from-env)",
    "usage",
    "stats (local receipt + remote usage telemetry)",
    "quota (dual low-cost quota-bar circuit breaker with non-escalation guard + shared 240/min, 4800/hr SQLite token bucket)",
    "artifacts list/url/download (up to 2 GiB per file via --max-bytes)",
    "artifacts bundle push/pull (cross-platform uncompressed 90 MiB POSIX USTAR .tar.partNN splitter & verified parallel puller)",
    "job submit/status/resume/pull/ls/cancel (single-turn Exit-0 deterministic detached runner with 40m epoch checkpointing & non-self-chaining resume)",
    "pool acquire/release/status/ls (HOT_IDLE warm-pool pickup, Slot-0 self-compute anti-deadlock guard, dual-platform wake self-healing & keyless slot descriptors)",
    "bounded pagination",
    "modelRoles (@role aliases, :level/:fast variant matching, fallback chains)",
    "PR targeting (--pr, mainline-guarded --push-to-ref)",
    "multiple repositories",
    "launch dry-run",
    "follow-up wait",
  ],
  environmentCatalog: { available: "authoritative", sources: ["authoritative"], complete: true, buildsApi: true },
  nativeProjects: { available: false, reason: "Native Project workflows stay out of cursor-use scope; use single/multi-repo agents or named environments." },
  deferred: ["native Project operations", "envVars (beta may silently ignore values and conflicts with client agentId)"],
  outOfScope: ["desktop and terminal interoperability", "worker and pool administration", "inline MCP and custom subagents"],
  mutations: [
    "run",
    "vm up",
    "vm exec",
    "vm push",
    "vm pull",
    "vm down",
    "vm pin",
    "vm unpin (local)",
    "vm reconcile",
    "vm cluster up",
    "vm cluster exec",
    "vm cluster down",
    "agents launch",
    "agents follow-up",
    "agents steer",
    "agents archive",
    "agents unarchive",
    "agents delete (--confirm)",
    "runs cancel",
    "envs create",
    "envs update",
    "envs delete (--confirm)",
    "envs rebuild",
    "envs secrets set",
    "envs secrets delete (--confirm)",
    "receipts bind-run (local)",
    "quota --reset/--trip (local)",
    "artifacts download (local file)",
    "artifacts bundle push/pull (artifact directory / local directory)",
    "job submit",
    "job resume",
    "job pull",
    "job cancel",
    "pool acquire",
    "pool release",
    "skill --install/--uninstall (local skill directory)",
  ],
};

export function getAgent(id: string) {
  return Effect.gen(function* () {
    yield* validate(() => validateAgentId(id));
    const agent = yield* request("GET", agentPath(id), S.Agent);
    if (agent.id !== id) return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor returned a different agent ID." }));
    return agent;
  });
}

export function getRun(agentId: string, runId: string) {
  return Effect.gen(function* () {
    yield* validate(() => { validateAgentId(agentId); validateRunId(runId); });
    const run = yield* request("GET", runPath(agentId, runId), S.Run);
    if (run.agentId !== agentId || run.id !== runId) return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor returned a different agent/run pair." }));
    return run;
  });
}

function pagination(limit: number, cursor?: string) {
  assertInput(Number.isInteger(limit) && limit >= 1 && limit <= 100, "Limit must be an integer between 1 and 100.");
  const query = new URLSearchParams({ limit: String(limit) });
  if (cursor) query.set("cursor", cursor);
  return query.toString();
}

export type PageOptions = { all?: boolean | undefined; maxPages?: number | undefined; includeArchived?: boolean | undefined; prUrl?: string | undefined };

function collectPages<A extends { id: string }>(
  load: (cursor?: string) => Effect.Effect<{ readonly items: ReadonlyArray<A>; readonly nextCursor?: string | null | undefined }, Fault, CursorApi>,
  cursor: string | undefined,
  options: { all?: boolean | undefined; maxPages?: number | undefined },
) {
  return Effect.gen(function* () {
    const maxPages = options.maxPages ?? 10;
    yield* validate(() => assertInput(Number.isInteger(maxPages) && maxPages >= 1 && maxPages <= 100, "max-pages must be between 1 and 100."));
    const items = new Map<string, A>();
    const seen = new Set<string>();
    if (cursor) seen.add(cursor);
    let next = cursor;
    let pages = 0;
    do {
      const page = yield* load(next).pipe(Effect.mapError(error => updateFault(error, { details: { provider: error.details, partial: { items: [...items.values()], pages, nextCursor: next, complete: false } } })));
      pages++;
      for (const item of page.items) if (!items.has(item.id)) items.set(item.id, item);
      next = page.nextCursor ?? undefined;
      if (next && seen.has(next)) return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor repeated a pagination cursor.", details: { pages, nextCursor: next } }));
      if (next) seen.add(next);
    } while (options.all && next && pages < maxPages);
    const observedAt = yield* currentIsoTimestamp;
    return { items: [...items.values()], ...(next ? { nextCursor: next } : {}), pages, hasMore: Boolean(next), complete: !cursor && !next, truncated: Boolean(options.all && next), snapshot: false, source: "authoritative", observedAt };
  });
}

export function listAgents(limit = 20, cursor?: string, options: PageOptions = {}) {
  return collectPages(next => Effect.gen(function* () {
    const query = yield* validate(() => new URLSearchParams(pagination(limit, next)));
    if (options.includeArchived !== undefined) query.set("includeArchived", String(options.includeArchived));
    if (options.prUrl) {
      yield* validate(() => assertInput(/^https:\/\/github\.com\/[^/]+\/[^/]+\/pull\/\d+$/.test(options.prUrl!), "Use a GitHub pull request URL."));
      query.set("prUrl", options.prUrl);
    }
    return yield* request("GET", `/v1/agents?${query}`, S.AgentPage);
  }), cursor, options);
}

export function listRuns(agentId: string, limit = 20, cursor?: string, options: PageOptions = {}) {
  return Effect.gen(function* () {
    yield* validate(() => { validateAgentId(agentId); pagination(limit, cursor); });
    return yield* collectPages(next => request("GET", `${agentPath(agentId)}/runs?${pagination(limit, next)}`, S.RunPage), cursor, options);
  });
}

export function deriveSubRequestId(requestId: string | undefined, suffix: string): string | undefined {
  if (!requestId) return undefined;
  const cleanSuffix = suffix.trim().replace(/[^A-Za-z0-9._:-]+/g, "-").replace(/^-+|-+$/g, "");
  if (!cleanSuffix) return requestId;
  const combined = `${requestId}-${cleanSuffix}`;
  if (combined.length <= 128) return combined;
  const hash = createHash("sha256").update(combined).digest("hex").slice(0, 12);
  const maxPrefix = Math.max(1, 128 - cleanSuffix.length - hash.length - 2);
  return `${requestId.slice(0, maxPrefix)}-${hash}-${cleanSuffix}`.slice(0, 128);
}

export function computeRotationLaunchFingerprint(input: {
  readonly requestId: string;
  readonly envName: string;
  readonly vmName: string;
}): string {
  return createHash("sha256")
    .update(JSON.stringify({
      requestId: input.requestId,
      envName: input.envName,
      vmName: input.vmName,
    }))
    .digest("hex");
}

function newReceipt(input: {
  requestId?: string | undefined;
  operation: Receipt["operation"];
  account: string;
  agentId: string;
  fingerprintPayload: unknown;
  exactFingerprint?: string | undefined;
  target?: string | undefined;
  environmentName?: string | undefined;
  baselineRunId?: string | undefined;
  expectedRepos?: Receipt["expectedRepos"];
  scratch?: boolean | undefined;
  nowIso?: string | undefined;
}): Receipt {
  const requestId = input.requestId ?? randomUUID();
  assertInput(/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(requestId), "Request ID must be 1-128 simple identifier characters.");
  const now = input.nowIso ?? formatIsoTimestamp(liveClockMillisSync());
  return {
    requestId,
    operation: input.operation,
    account: input.account,
    fingerprint: input.exactFingerprint ?? createHash("sha256").update(JSON.stringify({
      operation: input.operation,
      body: input.fingerprintPayload,
      ...(input.operation !== "launch" ? { agentId: input.agentId } : {}),
    })).digest("hex"),
    agentId: input.agentId,
    state: "prepared",
    createdAt: now,
    updatedAt: now,
    ...(input.target ? { target: input.target } : {}),
    ...(input.environmentName ? { environmentName: input.environmentName } : {}),
    ...(input.expectedRepos ? { expectedRepos: input.expectedRepos } : {}),
    ...(input.scratch ? { scratch: true } : {}),
    ...(input.baselineRunId ? { baselineRunId: input.baselineRunId } : {}),
  };
}

function normalizeRepoKey(value: string): string {
  const candidate = /^https?:\/\//i.test(value) ? value : `https://${value}`;
  try {
    const url = new URL(validateRepository(candidate));
    return `${url.host}${url.pathname}`.toLowerCase().replace(/\/$/, "").replace(/\.git$/, "");
  } catch {
    return "";
  }
}

function normalizePrKey(value: string): string {
  try {
    return parsePullRequestUrl(value).prUrl.toLowerCase();
  } catch {
    return "";
  }
}

function targetMatches(
  agent: typeof S.Agent.Type,
  receipt: Receipt,
  options: { readonly run?: typeof S.Run.Type | undefined; readonly requirePrProof?: boolean | undefined } = {},
) {
  if (agent.id !== receipt.agentId || agent.env?.type !== "cloud") return false;
  if (receipt.environmentName && (agent.env?.type !== "cloud" || agent.env.name !== receipt.environmentName)) return false;
  const scratch = receipt.scratch || receipt.target === "scratch";
  if (!receipt.environmentName && !scratch && !receipt.expectedRepos) return false;
  if (scratch && ((agent.repos?.length ?? 0) !== 0 || Boolean(agent.env?.name))) return false;
  if (receipt.expectedRepos) {
    if (agent.repos?.length !== receipt.expectedRepos.length) return false;
    if (!receipt.expectedRepos.every((expected, i) => {
      const actual = agent.repos![i]!;
      const expectedRepo = normalizeRepoKey(expected.url);
      if (!expectedRepo || expectedRepo !== normalizeRepoKey(actual.url)) return false;
      if (!expected.prUrl && expected.startingRef && expected.startingRef !== actual.startingRef) return false;
      if (!expected.prUrl && actual.prUrl !== undefined) return false;
      if (expected.prUrl) {
        const expectedPr = normalizePrKey(expected.prUrl);
        if (!expectedPr) return false;
        if (actual.prUrl !== undefined && normalizePrKey(actual.prUrl) !== expectedPr) return false;
        const branch = options.run?.git?.branches?.find((b) => normalizeRepoKey(b.repoUrl) === expectedRepo);
        if (branch !== undefined && (!branch.prUrl || normalizePrKey(branch.prUrl) !== expectedPr)) return false;
        const proven = actual.prUrl !== undefined || (branch?.prUrl !== undefined && normalizePrKey(branch.prUrl) === expectedPr);
        if (options.requirePrProof && !proven) return false;
      }
      return true;
    })) return false;
  }
  return true;
}

function reconcileReceipt(receipt: Receipt) {
  return Effect.gen(function* () {
    const store = yield* ReceiptStore;
    if (receipt.state === "submitted") return { receipt, replayed: true };
    if (receipt.state === "rejected") return yield* Effect.fail(new Fault({ code: "REQUEST_REJECTED", message: receipt.error ?? "The original request was rejected. Use a new request ID only after correcting its cause.", details: { receipt } }));
    if (receipt.operation !== "launch") return yield* Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: `${receipt.operation === "steer" ? "Steer" : "Follow-up"} may already have been accepted. Inspect runs using baselineRunId; do not resend automatically.`, uncertain: true, details: { receipt } }));
    const result = yield* Effect.result(getAgent(receipt.agentId));
    if (result._tag === "Failure") return yield* Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: "Unable to prove whether the launch exists. No new request was sent.", uncertain: true, details: { receipt, lookupCode: result.failure.code } }));
    const agent = result.success;
    const needsRunPrProof = Boolean(receipt.expectedRepos?.some((r) => Boolean(r.prUrl))) && Boolean(agent.latestRunId);
    let observedRun: typeof S.Run.Type | undefined;
    if (needsRunPrProof && agent.latestRunId) {
      const runRes = yield* Effect.result(getRun(agent.id, agent.latestRunId));
      if (runRes._tag === "Success") observedRun = runRes.success;
    }
    if (!targetMatches(agent, receipt, { run: observedRun, requirePrProof: true })) return yield* Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: "The observed agent does not confirm the recorded identity and target. No new request was sent.", uncertain: true, details: { receipt, agent } }));
    if (!agent.latestRunId) return yield* Effect.fail(new Fault({ code: "OUTCOME_UNKNOWN", message: "Agent exists but its run ID is not yet available. Query again later.", uncertain: true, details: { receipt, agent } }));
    const updated = yield* store.update(receipt.requestId, { state: "submitted", runId: agent.latestRunId, runAttribution: "latest-observed" });
    return { receipt: updated, agent, recovered: true, runAttribution: updated.runAttribution === "latest-observed" ? "latest_observed_not_proven_initial" : updated.runAttribution ?? "legacy-unclassified" };
  });
}

export const reconcile = Effect.fn("agents.reconcile")(function* (requestId: string) {
    const store = yield* ReceiptStore;
    const receipt = yield* store.get(requestId);
    const me = yield* whoami();
    if (receipt.account !== String(me.userId)) return yield* Effect.fail(new Fault({ code: "ACCOUNT_MISMATCH", message: "The receipt belongs to a different Cursor account." }));
    return yield* reconcileReceipt(receipt);
});

function saveOutcome<A extends { run: typeof S.Run.Type }>(
  receipt: Receipt,
  operation: Effect.Effect<A, Fault, CursorApi>,
  extraPatch?: Partial<Pick<Receipt, "resolvedModel">>,
) {
  return Effect.gen(function* () {
    const store = yield* ReceiptStore;
    const result = yield* Effect.result(operation);
    if (result._tag === "Failure") {
      const error = result.failure;
      const uncertain = error.uncertain ?? true;
      const saved = yield* Effect.result(store.update(receipt.requestId, { state: uncertain ? "unknown" : "rejected", error: error.message }));
      const priorDetails = error.details !== null && typeof error.details === "object" && !Array.isArray(error.details)
        ? error.details as Record<string, unknown>
        : { providerDetails: error.details };
      return yield* Effect.fail(updateFault(error, {
        code: uncertain ? "OUTCOME_UNKNOWN" : error.code,
        uncertain,
        nextStep: error.nextStep ?? (error.providerCode === "agent_busy" ? FOLLOW_UP_BUSY_NEXT_STEP : error.nextStep),
        details: { ...priorDetails, receipt: saved._tag === "Success" ? saved.success : receipt, receiptSaved: saved._tag === "Success", providerDetails: error.details },
      }));
    }
    const value = result.success;
    const saved = yield* Effect.result(store.update(receipt.requestId, {
      state: "submitted",
      runId: value.run.id,
      runAttribution: "confirmed",
      ...extraPatch,
    }));
    if (saved._tag === "Failure") return yield* Effect.fail(new Fault({ code: "RECEIPT_UPDATE_FAILED", message: "Cursor accepted the operation, but the receipt update failed. Preserve these IDs and do not resend.", uncertain: true, details: { requestId: receipt.requestId, agentId: value.run.agentId, runId: value.run.id } }));
    return { ...value, receipt: saved.success };
  });
}

export const launch = Effect.fn("agents.launch")(function* (input: LaunchInput) {
    const { body, modelPlan: initialPlan, lowCostTier } = yield* validate(() => resolveLaunchPlan(input));
    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    const fingerprintPayload = initialPlan
      ? { ...body, modelSelection: { requested: initialPlan.requested, candidates: initialPlan.candidates } }
      : body;
    const me = yield* whoami();
    const nowIso = yield* currentIsoTimestamp;
    const candidate = yield* validate(() => newReceipt({
      requestId: input.requestId,
      operation: "launch",
      account: String(me.userId),
      agentId: `bc-${randomUUID()}`,
      fingerprintPayload,
      exactFingerprint: input.exactFingerprint,
      target: input.env ?? input.pr ?? input.repo ?? (input.repos ? "multiple-repositories" : "scratch"),
      environmentName: input.env,
      scratch: input.scratch,
      expectedRepos: body.repos as Receipt["expectedRepos"],
      nowIso,
    }));
    const existing = yield* existingReceipt(candidate);
    if (existing && existing.state !== "prepared") return yield* reconcileReceipt(existing);

    let modelPlan = initialPlan;
    if (lowCostTier !== undefined && modelPlan !== undefined && Option.isSome(quotaOpt)) {
      const liveReport = yield* quotaOpt.value.inspect();
      const filtered = yield* validate(() => filterPlanForLowCostTier(modelPlan!, lowCostTier, liveReport));
      modelPlan = filtered.filteredPlan;
    }

    let modelChoices: ReadonlyArray<ResolvedModelChoice | undefined> = [undefined];
    if (modelPlan) {
      const catalog = yield* models();
      modelChoices = yield* validate(() => resolveModelsAgainstCatalog(modelPlan, catalog.items, input.defaultThinkingLevel));
    }

    const store = yield* ReceiptStore;
    let receipt = yield* store.prepare(candidate);
    if (!(yield* store.claim(receipt.requestId))) return yield* reconcileReceipt(yield* store.get(receipt.requestId));

    const attemptChoice = (choice: ResolvedModelChoice | undefined, targetReceipt: Receipt) => {
      const payloadBody: Record<string, unknown> = choice
        ? {
            ...body,
            model: {
              id: choice.id,
              ...(choice.params && choice.params.length > 0
                ? { params: choice.params.map((p) => ({ id: p.id, value: p.value })) }
                : {}),
            },
          }
        : body;
      return request("POST", "/v1/agents", S.CreatedAgent, { ...payloadBody, agentId: targetReceipt.agentId }).pipe(
        Effect.flatMap((created) => targetMatches(created.agent, targetReceipt, { run: created.run }) && created.run.agentId === targetReceipt.agentId
          ? Effect.succeed({ created, resolvedModelId: choice?.id })
          : Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor did not confirm the requested agent ID and target. Preserve returned IDs; do not retry.", uncertain: true, details: created }))),
      );
    };

    let chosenModelId: string | undefined;
    const dispatchWithQuotaFallback = Effect.gen(function* () {
      const exhaustedBars: string[] = [];
      const locallyTrippedBars = new Set<string>();
      for (let i = 0; i < modelChoices.length; i++) {
        const currentChoice = modelChoices[i];
        if (lowCostTier !== undefined && currentChoice) {
          const candidateBar = classifyModelQuotaBar(currentChoice.id);
          if ((candidateBar === "bar1" || candidateBar === "bar2") && locallyTrippedBars.has(candidateBar)) {
            exhaustedBars.push(`${candidateBar}:${currentChoice.id}(skipped-tripped)`);
            if (i + 1 < modelChoices.length) continue;
            return yield* Effect.fail(new Fault({
              code: "QUOTA_EXHAUSTED",
              message: `All eligible low-cost candidates for --tier ${lowCostTier} exhausted (${exhaustedBars.join(", ")}); refusing escalation to high-cost @worker tier.`,
              status: 402,
              uncertain: false,
              providerCode: "quota_exceeded",
              retryAfterSeconds: 300,
              nextStep: "inspect-or-reset-quota-bars",
              details: { tier: lowCostTier, allowEscalationToWorker: false, exhaustedCandidates: exhaustedBars },
            }));
          }
        }
        if (i > 0) {
          receipt = yield* store.update(receipt.requestId, {
            state: "dispatching",
            agentId: `bc-${randomUUID()}`,
          });
        }
        const attemptStartedMs = yield* Clock.currentTimeMillis;
        const outcome = yield* Effect.result(attemptChoice(currentChoice, receipt));
        if (outcome._tag === "Success") {
          chosenModelId = outcome.success.resolvedModelId;
          if (chosenModelId && Option.isSome(quotaOpt)) {
            const barCls = classifyModelQuotaBar(chosenModelId);
            if (barCls === "bar1" || barCls === "bar2") {
              yield* Effect.ignore(quotaOpt.value.recordSuccess(barCls, chosenModelId, attemptStartedMs));
            }
          }
          return outcome.success.created;
        }
        const err = outcome.failure;
        const quotaExhausted = isQuotaExhaustionError(err);
        if (quotaExhausted && err.uncertain === false && currentChoice) {
          const barCls = classifyModelQuotaBar(currentChoice.id);
          if (barCls === "bar1" || barCls === "bar2") {
            locallyTrippedBars.add(barCls);
            exhaustedBars.push(`${barCls}:${currentChoice.id}`);
            if (Option.isSome(quotaOpt)) {
              yield* Effect.ignore(quotaOpt.value.tripBar({
                bar: barCls,
                modelId: currentChoice.id,
                errorCode: err.providerCode ?? String(err.status ?? "quota_exceeded"),
              }));
            }
          }
        }
        const canFallback = i + 1 < modelChoices.length
          && err.uncertain === false
          && quotaExhausted;
        if (!canFallback) {
          if (lowCostTier !== undefined && quotaExhausted && err.uncertain === false) {
            return yield* Effect.fail(new Fault({
              code: "QUOTA_EXHAUSTED",
              message: `All eligible low-cost candidates for --tier ${lowCostTier} exhausted (${exhaustedBars.join(", ")}); refusing escalation to high-cost @worker tier.`,
              status: 402,
              uncertain: false,
              providerCode: err.providerCode ?? "quota_exceeded",
              retryAfterSeconds: err.retryAfterSeconds ?? 300,
              nextStep: "inspect-or-reset-quota-bars",
              details: {
                tier: lowCostTier,
                allowEscalationToWorker: false,
                exhaustedCandidates: exhaustedBars,
                providerDetails: err.details,
              },
            }));
          }
          return yield* Effect.fail(err);
        }
      }
      return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "No model candidates available." }));
    });

    return yield* saveOutcome(
      receipt,
      dispatchWithQuotaFallback,
    ).pipe(
      Effect.flatMap((res) => chosenModelId && res.receipt.resolvedModel !== chosenModelId
        ? store.update(res.receipt.requestId, { state: "submitted", resolvedModel: chosenModelId }).pipe(
            Effect.map((updatedReceipt) => ({ ...res, receipt: updatedReceipt })),
            Effect.orElseSucceed(() => res),
          )
        : Effect.succeed(res)),
    );
});

export type FollowUpInput = {
  agentId: string;
  prompt: string;
  requestId?: string | undefined;
  mode?: string | undefined;
  wait?: boolean | undefined;
  timeoutSeconds?: number | undefined;
  intervalSeconds?: number | undefined;
};

export type SteerInput = {
  agentId: string;
  prompt: string;
  requestId?: string | undefined;
};

type FollowUpReadiness = { agent: typeof S.Agent.Type; run?: typeof S.Run.Type; busy: boolean };

function describeRunResult(result: string | null | undefined) {
  const text = result === undefined ? null : result;
  return { result: text, emptyResult: text === null || text.trim() === "" };
}

function followUpBusyFault(readiness: FollowUpReadiness, options: { newRequestIdRequired: boolean; cause?: Fault }) {
  const cause = options.cause;
  return new Fault({
    code: cause?.code ?? "CONFLICT",
    message: cause?.message ?? "Follow-up is not queued while the agent is busy. Wait until the active run is terminal, then submit with a new --request-id.",
    status: cause?.status ?? 409,
    uncertain: false,
    providerCode: cause?.providerCode ?? "agent_busy",
    providerRequestId: cause?.providerRequestId,
    retryAfterSeconds: cause?.retryAfterSeconds,
    nextStep: FOLLOW_UP_BUSY_NEXT_STEP,
    details: {
      activeRunId: readiness.run?.id ?? readiness.agent.latestRunId,
      activeRunStatus: readiness.run?.status,
      agentStatus: readiness.agent.status,
      followUpQueued: false,
      newRequestIdRequired: options.newRequestIdRequired,
      nextStep: FOLLOW_UP_BUSY_NEXT_STEP,
      ...(cause?.details ? { providerDetails: cause.details } : {}),
    },
  });
}

function inspectFollowUpReadiness(agent: typeof S.Agent.Type) {
  return Effect.gen(function* () {
    if (!agent.latestRunId) return { agent, busy: false } satisfies FollowUpReadiness;
    const run = yield* getRun(agent.id, agent.latestRunId);
    if (!activeRunStatuses.has(run.status) && !terminalRunStatuses.has(run.status)) {
      return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: `Unknown run status: ${run.status}`, details: { run } }));
    }
    return { agent, run, busy: activeRunStatuses.has(run.status) } satisfies FollowUpReadiness;
  });
}

function boundedPoll<A, R>(timeoutSeconds: number, intervalSeconds: number, tick: () => Effect.Effect<{ readonly done: true; readonly value: A } | { readonly done: false }, Fault, R>, timeout: () => Fault) {
  return Effect.gen(function* () {
    yield* validate(() => {
      assertInput(Number.isFinite(timeoutSeconds) && timeoutSeconds > 0 && timeoutSeconds <= 3600, "Timeout must be between 0 and 3600 seconds.");
      assertInput(Number.isFinite(intervalSeconds) && intervalSeconds > 0 && intervalSeconds <= 60, "Interval must be between 0 and 60 seconds.");
    });
    const deadline = (yield* Clock.currentTimeMillis) + timeoutSeconds * 1000;
    const timedOut = () => Effect.fail(timeout());
    while (true) {
      const budget = deadline - (yield* Clock.currentTimeMillis);
      if (budget <= 0) return yield* timedOut();
      const step = yield* tick().pipe(Effect.timeoutOrElse({ duration: budget, orElse: timedOut }));
      if (step.done) return step.value;
      const remaining = deadline - (yield* Clock.currentTimeMillis);
      if (remaining <= 0) return yield* timedOut();
      yield* Effect.sleep(Math.min(intervalSeconds * 1000, remaining));
    }
  });
}

function waitUntilFollowUpIdle(agentId: string, timeoutSeconds: number, intervalSeconds: number) {
  return boundedPoll(timeoutSeconds, intervalSeconds, () => Effect.gen(function* () {
    const readiness = yield* inspectFollowUpReadiness(yield* getAgent(agentId));
    if (!readiness.busy) return { done: true as const, value: readiness };
    return { done: false as const };
  }), () => new Fault({ code: "WAIT_TIMEOUT", message: "Stopped waiting locally. The follow-up was not sent.", details: { agentId } }));
}

function checkQuotaCircuitBreaker(quotaOpt: Option.Option<typeof QuotaStore.Service>, operation: "follow-up" | "steer") {
  return Effect.gen(function* () {
    if (Option.isNone(quotaOpt)) return;
    const report = yield* quotaOpt.value.inspect();
    const bar1Tripped = report.bars.bar1.status === "tripped" && report.bars.bar1.cooldownRemainingSec > 0;
    const bar2Tripped = report.bars.bar2.status === "tripped" && report.bars.bar2.cooldownRemainingSec > 0;
    if (bar1Tripped && bar2Tripped) {
      const minWait = Math.max(1, Math.min(report.bars.bar1.cooldownRemainingSec, report.bars.bar2.cooldownRemainingSec));
      return yield* Effect.fail(new Fault({
        code: "QUOTA_EXHAUSTED",
        message: `All quota bars are currently tripped (bar1, bar2); refusing to dispatch ${operation}.`,
        status: 402,
        uncertain: false,
        providerCode: "quota_exceeded",
        retryAfterSeconds: minWait,
        nextStep: "inspect-or-reset-quota-bars",
        details: { operation, bars: report.bars },
      }));
    }
  });
}

function recordQuotaExhaustionError(
  quotaOpt: Option.Option<typeof QuotaStore.Service>,
  error: Fault,
  modelId?: string,
) {
  return Effect.gen(function* () {
    if (Option.isNone(quotaOpt)) return;
    if (!isQuotaExhaustionError(error) || error.uncertain !== false) return;
    const errorCode = error.providerCode ?? String(error.status ?? "quota_exceeded");
    if (modelId) {
      const barCls = classifyModelQuotaBar(modelId);
      if (barCls === "bar1" || barCls === "bar2") {
        yield* Effect.ignore(quotaOpt.value.tripBar({ bar: barCls, modelId, errorCode }));
      }
      return;
    }
    yield* Effect.ignore(quotaOpt.value.tripBar({ bar: "bar1", errorCode }));
    yield* Effect.ignore(quotaOpt.value.tripBar({ bar: "bar2", errorCode }));
  });
}

export const followUp = Effect.fn("agents.followUp")(function* (input: FollowUpInput) {
    yield* validate(() => {
      validateAgentId(input.agentId);
      validatePrompt(input.prompt);
      assertInput(input.mode === undefined || input.mode === "agent" || input.mode === "plan", "Mode must be agent or plan.");
      if (input.wait) assertInput(input.timeoutSeconds !== undefined && input.intervalSeconds !== undefined, "--wait requires timeout and interval.");
    });
    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    const body = { prompt: { text: input.prompt }, ...(input.mode ? { mode: input.mode } : {}) };
    const me = yield* whoami();
    const nowIso = yield* currentIsoTimestamp;
    const candidate = yield* validate(() => newReceipt({ requestId: input.requestId, operation: "follow-up", account: String(me.userId), agentId: input.agentId, fingerprintPayload: body, nowIso }));
    const existing = yield* existingReceipt(candidate);
    if (existing && existing.state !== "prepared") return yield* reconcileReceipt(existing);
    yield* checkQuotaCircuitBreaker(quotaOpt, "follow-up");
    const readiness = input.wait && input.timeoutSeconds !== undefined && input.intervalSeconds !== undefined
      ? yield* waitUntilFollowUpIdle(input.agentId, input.timeoutSeconds, input.intervalSeconds)
      : yield* inspectFollowUpReadiness(yield* getAgent(input.agentId));
    if (readiness.busy) return yield* Effect.fail(followUpBusyFault(readiness, { newRequestIdRequired: false }));
    const store = yield* ReceiptStore;
    const receipt = yield* store.prepare({ ...candidate, ...(readiness.agent.latestRunId ? { baselineRunId: readiness.agent.latestRunId } : {}) });
    if (!(yield* store.claim(receipt.requestId))) return yield* reconcileReceipt(yield* store.get(receipt.requestId));
    return yield* saveOutcome(receipt, request("POST", `${agentPath(input.agentId)}/runs`, S.CreatedRun, body).pipe(
      Effect.flatMap((created) => created.run.agentId === input.agentId ? Effect.succeed(created) : Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor returned a run for another agent.", uncertain: true }))),
      Effect.catch((error) => Effect.gen(function* () {
        if (error instanceof Fault) {
          yield* recordQuotaExhaustionError(quotaOpt, error);
        }
        if (!(error instanceof Fault) || error.providerCode !== "agent_busy") return yield* Effect.fail(error);
        const current = yield* Effect.result(inspectFollowUpReadiness(yield* getAgent(input.agentId)));
        const latest = current._tag === "Success" ? current.success : readiness;
        return yield* Effect.fail(followUpBusyFault(latest, { newRequestIdRequired: true, cause: error }));
      })),
    ));
});

export const steer = Effect.fn("agents.steer")(function* (input: SteerInput) {
    yield* validate(() => {
      validateAgentId(input.agentId);
      validatePrompt(input.prompt);
    });
    const quotaOpt = yield* Effect.serviceOption(QuotaStore);
    const body = { prompt: { text: input.prompt }, delivery: "steer" as const };
    const me = yield* whoami();
    const nowIso = yield* currentIsoTimestamp;
    const candidate = yield* validate(() => newReceipt({
      requestId: input.requestId,
      operation: "steer",
      account: String(me.userId),
      agentId: input.agentId,
      fingerprintPayload: body,
      nowIso,
    }));
    const existing = yield* existingReceipt(candidate);
    if (existing && existing.state !== "prepared") return yield* reconcileReceipt(existing);
    yield* checkQuotaCircuitBreaker(quotaOpt, "steer");
    const store = yield* ReceiptStore;
    const receipt = yield* store.prepare(candidate);
    if (!(yield* store.claim(receipt.requestId))) return yield* reconcileReceipt(yield* store.get(receipt.requestId));
    const result = yield* Effect.result(request("POST", `${agentPath(input.agentId)}/runs`, S.SteeredRun, body));
    if (result._tag === "Failure") {
      const error = result.failure;
      yield* recordQuotaExhaustionError(quotaOpt, error);
      const uncertain = error.uncertain ?? true;
      const saved = yield* Effect.result(store.update(receipt.requestId, { state: uncertain ? "unknown" : "rejected", error: error.message }));
      return yield* Effect.fail(updateFault(error, {
        code: uncertain ? "OUTCOME_UNKNOWN" : error.code,
        uncertain,
        details: { receipt: saved._tag === "Success" ? saved.success : receipt, providerDetails: error.details },
      }));
    }
    const steered = result.success;
    const saved = yield* Effect.result(store.update(receipt.requestId, {
      state: "submitted",
      delivery: steered.delivery,
      ...(steered.runId ? { runId: steered.runId, runAttribution: "confirmed" as const } : {}),
    }));
    if (saved._tag === "Failure") {
      return yield* Effect.fail(new Fault({
        code: "RECEIPT_UPDATE_FAILED",
        message: "Cursor accepted the steer, but the receipt update failed. Do not resend.",
        uncertain: true,
        details: { requestId: receipt.requestId, agentId: input.agentId, ...steered },
      }));
    }
    return { agentId: input.agentId, ...steered, receipt: saved.success };
});

export function archiveAgent(agentId: string) {
  return Effect.gen(function* () {
    yield* validate(() => validateAgentId(agentId));
    const response = yield* request("POST", `${agentPath(agentId)}/archive`, S.AgentLifecycle);
    if (response.id !== agentId) {
      return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Archive response did not confirm the requested agent.", uncertain: true }));
    }
    const store = yield* ReceiptStore;
    yield* Effect.ignore(store.recordTelemetryByAgent(agentId, undefined, { archived: true }));
    const poolOpt = yield* Effect.serviceOption(PoolStore);
    if (Option.isSome(poolOpt)) {
      yield* Effect.ignore(
        poolOpt.value.markArchivedByAgent(agentId).pipe(Effect.retry({ times: 2 })),
      );
    }
    return { id: agentId, archived: true };
  });
}

export function unarchiveAgent(agentId: string) {
  return Effect.gen(function* () {
    yield* validate(() => validateAgentId(agentId));
    const response = yield* request("POST", `${agentPath(agentId)}/unarchive`, S.AgentLifecycle);
    if (response.id !== agentId) {
      return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Unarchive response did not confirm the requested agent.", uncertain: true }));
    }
    const store = yield* ReceiptStore;
    yield* Effect.ignore(store.recordTelemetryByAgent(agentId, undefined, { archived: false }));
    const poolOpt = yield* Effect.serviceOption(PoolStore);
    if (Option.isSome(poolOpt)) {
      yield* Effect.ignore(
        poolOpt.value.markUnarchivedByAgent(agentId).pipe(Effect.retry({ times: 2 })),
      );
    }
    return { id: agentId, archived: false };
  });
}

export function deleteAgent(agentId: string, confirmed: boolean) {
  return Effect.gen(function* () {
    yield* validate(() => {
      validateAgentId(agentId);
      assertInput(confirmed, "Permanent agent deletion requires --confirm.");
    });
    const response = yield* request("DELETE", agentPath(agentId), S.ObjectResponse);
    if (response.id !== undefined && response.id !== agentId) {
      return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Delete response did not confirm the requested agent.", uncertain: true }));
    }
    const store = yield* ReceiptStore;
    yield* Effect.ignore(store.recordTelemetryByAgent(agentId, undefined, { terminalStatus: "DELETED" }));
    yield* Effect.ignore(store.unpin({ agentId, reason: "deleted" }));
    const poolOpt = yield* Effect.serviceOption(PoolStore);
    if (Option.isSome(poolOpt)) {
      yield* Effect.ignore(
        poolOpt.value.markArchivedByAgent(agentId).pipe(Effect.retry({ times: 2 })),
      );
    }
    return { id: agentId, deleted: true, response };
  });
}

export type ListReceiptsOptions = {
  limit?: number | undefined;
  state?: string | undefined;
  operation?: string | undefined;
};

const VALID_RECEIPT_STATES = new Set(["prepared", "dispatching", "submitted", "unknown", "rejected"]);
const VALID_RECEIPT_OPERATIONS = new Set(["launch", "follow-up", "steer"]);

export function listReceipts(options: ListReceiptsOptions = {}) {
  return Effect.gen(function* () {
    yield* validate(() => {
      if (options.limit !== undefined) {
        assertInput(Number.isInteger(options.limit) && options.limit >= 1 && options.limit <= 1000, "--limit must be an integer between 1 and 1000.");
      }
      if (options.state !== undefined) {
        assertInput(VALID_RECEIPT_STATES.has(options.state), `--state must be one of: ${[...VALID_RECEIPT_STATES].join(", ")}.`);
      }
      if (options.operation !== undefined) {
        assertInput(VALID_RECEIPT_OPERATIONS.has(options.operation), `--operation must be one of: ${[...VALID_RECEIPT_OPERATIONS].join(", ")}.`);
      }
    });
    const store = yield* ReceiptStore;
    const all = yield* store.list();
    const filtered = all.filter((r) =>
      (options.state === undefined || r.state === options.state)
      && (options.operation === undefined || r.operation === options.operation),
    );
    return options.limit !== undefined ? filtered.slice(0, options.limit) : filtered;
  });
}

function existingReceipt(candidate: Receipt) {
  return Effect.gen(function* () {
    const store = yield* ReceiptStore;
    const result = yield* Effect.result(store.get(candidate.requestId));
    if (result._tag === "Failure") {
      if (result.failure.code === "NOT_FOUND") return undefined;
      return yield* Effect.fail(result.failure);
    }
    if (result.success.account !== candidate.account || result.success.fingerprint !== candidate.fingerprint) return yield* Effect.fail(new Fault({ code: "REQUEST_CONFLICT", message: "This request ID belongs to a different account or task. No cloud operation was sent." }));
    return result.success;
  });
}

export function bindRun(requestId: string, runId: string, confirmed: boolean) {
  return Effect.gen(function* () {
    yield* validate(() => { validateRunId(runId); assertInput(confirmed, "Manual run attribution requires --confirm after inspecting the candidate run."); });
    const store = yield* ReceiptStore;
    const receipt = yield* store.get(requestId);
    const me = yield* whoami();
    if (receipt.account !== String(me.userId)) return yield* Effect.fail(new Fault({ code: "ACCOUNT_MISMATCH", message: "The receipt belongs to another account." }));
    if (receipt.state !== "unknown" && receipt.state !== "dispatching" && !(receipt.state === "submitted" && receipt.runAttribution === "latest-observed")) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "Only unresolved attempts or latest-observed attribution can be manually attributed." }));
    if (runId === receipt.baselineRunId) return yield* Effect.fail(new Fault({ code: "INVALID_INPUT", message: "The baseline run predates this follow-up." }));
    const run = yield* getRun(receipt.agentId, runId);
    const updated = yield* store.update(requestId, { state: "submitted", runId: run.id, runAttribution: "operator-selected" });
    return { receipt: updated, run, attributionVerifiedByProvider: false };
  });
}

export const waitRun = Effect.fn("agents.waitRun")(function* (
  agentId: string,
  runId: string,
  timeoutSeconds = 600,
  intervalSeconds = 5,
) {
  return yield* boundedPoll(timeoutSeconds, intervalSeconds, () => Effect.gen(function* () {
    const run = yield* getRun(agentId, runId);
    if (terminalRunStatuses.has(run.status)) {
      if (run.status !== "FINISHED") return yield* Effect.fail(new Fault({ code: "RUN_UNSUCCESSFUL", message: `Run ended with ${run.status}.`, details: { run } }));
      return { done: true as const, value: { run, ...describeRunResult(run.result), taskAccepted: false, note: "FINISHED is an execution result, not independent task acceptance." } };
    }
    if (!activeRunStatuses.has(run.status)) return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: `Unknown run status: ${run.status}`, details: { run } }));
    return { done: false as const };
  }), () => new Fault({ code: "WAIT_TIMEOUT", message: "Stopped waiting locally. The cloud run was not cancelled.", details: { agentId, runId } }));
});

export const cancelRun = Effect.fn("agents.cancelRun")(function* (agentId: string, runId: string) {
    yield* validate(() => { validateAgentId(agentId); validateRunId(runId); });
    const response = yield* request("POST", `${runPath(agentId, runId)}/cancel`, S.ObjectResponse);
    if (response.id !== runId) return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Cancellation response did not confirm the requested run.", uncertain: true, details: { agentId, runId } }));
    return { agentId, runId, cancellationRequested: true, response };
});

export function usage(agentId: string, runId?: string) {
  return Effect.gen(function* () {
    yield* validate(() => { validateAgentId(agentId); if (runId) validateRunId(runId); });
    return yield* request("GET", `${agentPath(agentId)}/usage${runId ? `?${new URLSearchParams({ runId })}` : ""}`, S.ObjectResponse);
  });
}

export function extractReceiptUsage(raw: unknown): ReceiptUsage | undefined {
  const decoded = Schema.decodeUnknownOption(S.UsageSummary)(raw);
  if (decoded._tag === "None") return undefined;
  const val = decoded.value;
  const u = val.totalUsage;
  const c = val.cost;
  if (!u && !c) return undefined;
  return {
    ...(u?.inputTokens !== undefined ? { inputTokens: u.inputTokens } : {}),
    ...(u?.outputTokens !== undefined ? { outputTokens: u.outputTokens } : {}),
    ...(u?.cacheWriteTokens !== undefined ? { cacheWriteTokens: u.cacheWriteTokens } : {}),
    ...(u?.cacheReadTokens !== undefined ? { cacheReadTokens: u.cacheReadTokens } : {}),
    ...(u?.totalTokens !== undefined ? { totalTokens: u.totalTokens } : {}),
    ...(c?.rawCostCents !== undefined ? { rawCostCents: c.rawCostCents } : {}),
    ...(c?.chargedCents !== undefined ? { chargedCents: c.chargedCents } : {}),
  };
}

export function listArtifacts(agentId: string) {
  return Effect.gen(function* () {
    yield* validate(() => validateAgentId(agentId));
    return yield* request("GET", `${agentPath(agentId)}/artifacts`, S.ArtifactPage);
  });
}

export function artifactUrl(agentId: string, path: string) {
  return Effect.gen(function* () {
    yield* validate(() => {
      validateAgentId(agentId);
      assertInput(path.startsWith("artifacts/") && path.length > 10 && !path.endsWith("/") && !path.split("/").some(p => p === ".." || p === "." || p === "") && !/[\\\0\r\n]/.test(path), "Use the exact relative artifacts/ file path returned by artifacts list.");
    });
    return yield* request("GET", `${agentPath(agentId)}/artifacts/download?${new URLSearchParams({ path })}`, S.ArtifactUrl);
  });
}

export function artifacts(agentId: string): Effect.Effect<typeof S.ArtifactPage.Type, Fault, CursorApi>;
export function artifacts(agentId: string, path: string): Effect.Effect<typeof S.ArtifactUrl.Type, Fault, CursorApi>;
export function artifacts(agentId: string, path?: string): Effect.Effect<typeof S.ArtifactPage.Type | typeof S.ArtifactUrl.Type, Fault, CursorApi> {
  return path !== undefined ? artifactUrl(agentId, path) : listArtifacts(agentId);
}

export const agentResult = Effect.fn("agents.result")(function* (agentId: string, runId?: string) {
    const agent = yield* getAgent(agentId);
    const selected = runId ?? agent.latestRunId;
    if (!selected) return yield* Effect.fail(new Fault({ code: "NOT_FOUND", message: "This agent has no known run yet." }));
    const collected = yield* Effect.all({ run: getRun(agentId, selected), usage: usage(agentId, selected), artifacts: listArtifacts(agentId) }, { concurrency: 2 });
    const described = describeRunResult(collected.run.result);
    const isTerminal = terminalRunStatuses.has(collected.run.status);
    if (isTerminal) {
      const store = yield* ReceiptStore;
      const extracted = extractReceiptUsage(collected.usage);
      yield* Effect.ignore(store.recordTelemetryByAgent(agentId, selected, {
        terminalStatus: collected.run.status,
        ...(extracted ? { usage: extracted } : {}),
      }));
    }
    return {
      agent, ...collected, ...described,
      runSelection: runId ? "explicit" : "latest-observed",
      terminal: isTerminal,
      executionSucceeded: collected.run.status === "FINISHED",
      taskAccepted: false,
      artifactsScope: "agent",
      gitScope: "agent-snapshot",
      note: described.emptyResult ? "FINISHED with missing result text is not accepted work." : "FINISHED is an execution result, not independent task acceptance.",
    };
});

export type StatsOptions = {
  days?: number | undefined;
  remote?: boolean | undefined;
  limit?: number | undefined;
};

export function stats(options: StatsOptions = {}) {
  return Effect.gen(function* () {
    const days = options.days ?? 30;
    const limit = options.limit ?? 20;
    yield* validate(() => {
      assertInput(Number.isInteger(days) && days >= 1 && days <= 3650, "days must be an integer between 1 and 3650.");
      assertInput(Number.isInteger(limit) && limit >= 1 && limit <= 100, "limit must be an integer between 1 and 100.");
    });
    const cutoffMs = (yield* Clock.currentTimeMillis) - days * 86_400_000;
    const store = yield* ReceiptStore;
    const allReceipts = yield* store.list();
    const windowReceipts = allReceipts.filter((r) => {
      const ts = Date.parse(r.createdAt);
      return !Number.isFinite(ts) || ts >= cutoffMs;
    });
    const byState: Record<string, number> = {};
    const byOperation: Record<string, number> = {};
    let localTokens = 0;
    let localRawCents = 0;
    let localChargedCents = 0;
    let receiptsWithUsage = 0;
    for (const r of windowReceipts) {
      byState[r.state] = (byState[r.state] ?? 0) + 1;
      byOperation[r.operation] = (byOperation[r.operation] ?? 0) + 1;
      if (r.usage) {
        receiptsWithUsage++;
        localTokens += r.usage.totalTokens ?? 0;
        localRawCents += r.usage.rawCostCents ?? 0;
        localChargedCents += r.usage.chargedCents ?? 0;
      }
    }
    const localSummary = {
      windowDays: days,
      receiptCount: windowReceipts.length,
      receiptsWithRecordedUsage: receiptsWithUsage,
      byOperation,
      byState,
      totalTokens: localTokens,
      rawCostCents: Number(localRawCents.toFixed(4)),
      rawCostUsd: Number((localRawCents / 100).toFixed(4)),
      chargedCents: Number(localChargedCents.toFixed(4)),
      chargedUsd: Number((localChargedCents / 100).toFixed(4)),
      overageDetected: localChargedCents > 0,
    };
    if (!options.remote) {
      return { local: localSummary, remoteSampled: false };
    }
    const page = yield* listAgents(limit, undefined, { includeArchived: true });
    const recentAgents = page.items.filter((a) => {
      const refIso = a.updatedAt ?? a.createdAt;
      if (!refIso) return true;
      const ts = Date.parse(refIso);
      return !Number.isFinite(ts) || ts >= cutoffMs;
    });
    const agentUsages = yield* Effect.forEach(recentAgents, (agent) =>
      usage(agent.id).pipe(
        Effect.map((raw) => ({ agent, extracted: extractReceiptUsage(raw) })),
      ), { concurrency: 4 });
    let remoteTokens = 0;
    let remoteRawCents = 0;
    let remoteChargedCents = 0;
    const agentsSummary = agentUsages.map(({ agent, extracted }) => {
      remoteTokens += extracted?.totalTokens ?? 0;
      remoteRawCents += extracted?.rawCostCents ?? 0;
      remoteChargedCents += extracted?.chargedCents ?? 0;
      return {
        id: agent.id,
        name: agent.name,
        status: agent.status,
        updatedAt: agent.updatedAt ?? agent.createdAt,
        totalTokens: extracted?.totalTokens ?? 0,
        rawCostCents: extracted?.rawCostCents ?? 0,
        chargedCents: extracted?.chargedCents ?? 0,
      };
    });
    return {
      local: localSummary,
      remoteSampled: true,
      remote: {
        sampledAgents: agentsSummary.length,
        hasMoreRemoteAgents: page.hasMore,
        totalTokens: remoteTokens,
        rawCostCents: Number(remoteRawCents.toFixed(4)),
        rawCostUsd: Number((remoteRawCents / 100).toFixed(4)),
        chargedCents: Number(remoteChargedCents.toFixed(4)),
        chargedUsd: Number((remoteChargedCents / 100).toFixed(4)),
        overageDetected: remoteChargedCents > 0,
        agents: agentsSummary,
      },
    };
  });
}
