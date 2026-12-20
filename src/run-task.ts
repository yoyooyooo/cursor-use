import { lstatSync, mkdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { Effect } from "effect";
import { downloadArtifact, type DownloadOptions, type DownloadReceipt } from "./artifact-download.ts";
import { assertInput, Fault } from "./errors.ts";
import {
  agentResult,
  archiveAgent,
  launch,
  previewLaunch,
  validate,
  waitRun,
  type LaunchInput,
} from "./operations.ts";
import {
  buildDelegationEnvSnippetForPrompt,
  makePoolDelegationStore,
  validateDelegatePoolOptions,
  type DelegationPublicInfo,
} from "./pool-delegation.ts";
import { defaultStateDir } from "./quota.ts";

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

export function prepareArtifactsRoot(rawDir: string): string {
  assertInput(rawDir.trim().length > 0, "--pull-artifacts requires a non-empty directory path.");
  const target = resolve(rawDir);
  try {
    const info = lstatSync(target);
    assertInput(!info.isSymbolicLink() && info.isDirectory(), "--pull-artifacts must point to a regular directory, not a file or symlink.");
  } catch (error) {
    if (error instanceof Fault) throw error;
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      mkdirSync(target, { recursive: true, mode: 0o700 });
      return target;
    }
    throw new Fault({ code: "LOCAL_FILE_ERROR", message: "Unable to prepare --pull-artifacts directory." });
  }
  return target;
}

export function resolveSafeArtifactOutput(rootDir: string, artifactPath: string): string {
  assertInput(
    artifactPath.startsWith("artifacts/") && artifactPath.length > "artifacts/".length && !artifactPath.endsWith("/"),
    `Unexpected provider artifact path "${artifactPath}".`,
  );
  const relative = artifactPath.slice("artifacts/".length);
  const segments = relative.split("/");
  assertInput(
    segments.every((seg) => seg.length > 0 && seg !== "." && seg !== ".." && !/[\\\0\r\n]/.test(seg)),
    `Unsafe provider artifact path "${artifactPath}".`,
  );
  let cursor = rootDir;
  for (let i = 0; i < segments.length - 1; i++) {
    cursor = join(cursor, segments[i]!);
    try {
      const info = lstatSync(cursor);
      assertInput(!info.isSymbolicLink() && info.isDirectory(), "Refusing to write artifact through a symlink or non-directory component.");
    } catch (error) {
      if (error instanceof Fault) throw error;
      if (error instanceof Error && "code" in error && error.code === "ENOENT") {
        mkdirSync(cursor, { mode: 0o700 });
        continue;
      }
      throw new Fault({ code: "LOCAL_FILE_ERROR", message: "Unable to prepare artifact subdirectory safely." });
    }
  }
  const destination = join(rootDir, ...segments);
  try {
    const destInfo = lstatSync(destination);
    if (destInfo.isSymbolicLink()) {
      throw new Fault({ code: "OUTPUT_EXISTS", message: "Refusing to overwrite an existing symlink at artifact destination." });
    }
  } catch (error) {
    if (error instanceof Fault) throw error;
  }
  return destination;
}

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
      const dlgStore = makePoolDelegationStore(defaultStateDir());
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
            const [poolMod, vmMod] = yield* Effect.promise(() =>
              Promise.all([import("./pool.ts"), import("./vm.ts")]),
            );
            yield* poolMod.cascadeRevokeDelegationsForParent({
              delegationId: delegationInfo.delegationId,
              parentAgentId: knownAgentId,
              parentLeaseId: input.launch.requestId,
              stateDir: defaultStateDir(),
            }).pipe(Effect.provide(vmMod.VmTransportLive));
          })
        : Effect.void;

    const launched = yield* launch(effectiveLaunch).pipe(
      Effect.onError(() => Effect.ignore(revokeRunDelegation())),
    );
    const receipt = launched.receipt;
    const agentId = receipt.agentId;
    const runId = receipt.runId;
    if (delegationInfo && agentId) {
      yield* Effect.ignore(
        makePoolDelegationStore(defaultStateDir()).bindParent({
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
