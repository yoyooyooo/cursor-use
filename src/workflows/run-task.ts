import { resolve } from "node:path";
import { Effect } from "effect";
import { downloadArtifact, prepareArtifactsRoot, resolveSafeArtifactOutput, type DownloadOptions, type DownloadReceipt } from "../modules/artifacts/download.ts";
export { prepareArtifactsRoot, resolveSafeArtifactOutput };
import { assertInput, Fault } from "../kernel/errors.ts";
import {
  agentResult,
  archiveAgent,
  launch,
  previewLaunch,
  validate,
  waitRun,
  type LaunchInput,
} from "../modules/agents/operations.ts";
import {
  buildDelegationEnvSnippetForPrompt,
  resolvePoolDelegationStore,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
} from "../modules/bridge/delegation.ts";
import { cascadeRevokeDelegationsForParent } from "../modules/pool/service.ts";
import { VmTransportLive } from "../modules/vm/service.ts";

export type RunTaskInput = {
  readonly launch: LaunchInput;
  readonly timeoutSeconds?: number | undefined;
  readonly intervalSeconds?: number | undefined;
  readonly pullArtifactsDir?: string | undefined;
  readonly artifactOptions?: DownloadOptions | undefined;
  readonly archiveOnFinish?: boolean | undefined;
  readonly allowEmptyResult?: boolean | undefined;
  readonly delegatePool?: number | undefined;
  readonly delegateEnvs?: string | ReadonlyArray<string> | undefined;
  readonly delegateEndpoint?: string | undefined;
};

export function previewRunTask(input: RunTaskInput) {
  const launchPreview = previewLaunch(input.launch);
  if (input.pullArtifactsDir !== undefined) {
    assertInput(input.pullArtifactsDir.trim().length > 0, "--pull-artifacts requires a non-empty directory path.");
  }
  return {
    ...launchPreview,
    lifecycle: {
      mode: "one-shot-run",
      timeoutSeconds: input.timeoutSeconds ?? 900,
      intervalSeconds: input.intervalSeconds ?? 5,
      pullArtifactsDir: input.pullArtifactsDir ? resolve(input.pullArtifactsDir) : null,
      archiveOnFinish: Boolean(input.archiveOnFinish),
      requireNonEmptyResult: !input.allowEmptyResult,
    },
  };
}

export function runTask(input: RunTaskInput) {
  return Effect.gen(function* () {
    const artifactsRoot = input.pullArtifactsDir !== undefined
      ? yield* validate(() => prepareArtifactsRoot(input.pullArtifactsDir!))
      : undefined;

    let delegationInfo: DelegationPublicInfo | undefined;
    let effectiveLaunch = input.launch;
    if (input.delegatePool !== undefined) {
      const dlgSpec = yield* validate(() => validateDelegatePoolOptions({
        delegatePool: input.delegatePool!,
        delegateEnvs: input.delegateEnvs,
        delegateEndpoint: input.delegateEndpoint,
        defaultEnv: input.launch.env,
      }));
      const dlgStore = yield* resolvePoolDelegationStore();
      const minted = yield* dlgStore.mint({
        endpoint: dlgSpec.endpoint,
        maxVms: dlgSpec.maxVms,
        allowedEnvs: dlgSpec.allowedEnvs,
        parentLeaseId: input.launch.requestId,
        slidingTtlSeconds: dlgSpec.slidingTtlSeconds,
        parentTtlSeconds: input.timeoutSeconds ?? 900,
      });
      delegationInfo = minted.info;
      const envSetup = buildDelegationEnvSnippetForPrompt(minted.rawToken, dlgSpec.endpoint);
      effectiveLaunch = {
        ...input.launch,
        prompt: `${input.launch.prompt}\n\nTo use delegated pool capacity (zero CURSOR_API_KEY), run:\n\`\`\`bash\n${envSetup}\n\`\`\``,
      };
    }

    const revokeRunDelegation = (knownAgentId?: string) =>
      delegationInfo
        ? Effect.gen(function* () {
            const dlgStore = yield* resolvePoolDelegationStore();
            yield* cascadeRevokeDelegationsForParent({
              delegationId: delegationInfo.delegationId,
              parentAgentId: knownAgentId,
              parentLeaseId: input.launch.requestId,
              ...(dlgStore.stateDir ? { stateDir: dlgStore.stateDir } : {}),
            }).pipe(Effect.provide(VmTransportLive));
          })
        : Effect.void;

    const launched = yield* launch(effectiveLaunch).pipe(
      Effect.onError(() => Effect.ignore(revokeRunDelegation())),
    );
    const receipt = launched.receipt;
    const agentId = receipt.agentId;
    const runId = receipt.runId;
    if (delegationInfo && agentId) {
      const dlgStore = yield* resolvePoolDelegationStore();
      yield* Effect.ignore(
        dlgStore.bindParent({
          delegationId: delegationInfo.delegationId,
          parentAgentId: agentId,
          parentLeaseId: input.launch.requestId,
        }),
      );
    }

    if (!runId) {
      yield* revokeRunDelegation(agentId);
      return yield* Effect.fail(new Fault({
        code: "OUTCOME_UNKNOWN",
        message: "Launch receipt has no confirmed runId yet; reconcile before waiting.",
        uncertain: true,
        details: { receipt },
      }));
    }
    yield* Effect.ensuring(
      Effect.gen(function* () {
        yield* waitRun(agentId, runId, input.timeoutSeconds ?? 900, input.intervalSeconds ?? 5);
      }),
      revokeRunDelegation(agentId),
    );
    const summary = yield* agentResult(agentId, runId);
    if (!input.allowEmptyResult && summary.emptyResult) {
      return yield* Effect.fail(new Fault({
        code: "EMPTY_RESULT",
        message: "Cloud Agent finished with an empty result. Skipping archive so you can inspect the agent.",
        details: { agentId, runId, summary },
      }));
    }
    const downloadedArtifacts: Array<{ artifactPath: string } & DownloadReceipt> = [];
    if (artifactsRoot !== undefined) {
      for (const item of summary.artifacts.items) {
        const outputPath = yield* validate(() => resolveSafeArtifactOutput(artifactsRoot, item.path));
        const downloaded = yield* downloadArtifact(agentId, item.path, outputPath, input.artifactOptions ?? {});
        downloadedArtifacts.push({
          artifactPath: downloaded.artifactPath,
          output: downloaded.output,
          bytes: downloaded.bytes,
          sha256: downloaded.sha256,
        });
      }
    }
    let archived = false;
    if (input.archiveOnFinish) {
      yield* archiveAgent(agentId);
      archived = true;
    }
    return {
      requestId: receipt.requestId,
      replayed: Boolean("replayed" in launched && launched.replayed),
      resolvedModel: receipt.resolvedModel,
      agent: summary.agent,
      run: summary.run,
      result: summary.result,
      emptyResult: summary.emptyResult,
      usage: summary.usage,
      artifacts: summary.artifacts,
      downloadedArtifacts,
      archived,
      ...(delegationInfo ? { delegation: delegationInfo } : {}),
      executionSucceeded: summary.executionSucceeded,
      taskAccepted: !summary.emptyResult,
    };
  });
}
