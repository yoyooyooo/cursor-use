import { Effect, Layer, Option } from "effect";
import { Fault, type SecretInput, toRedactedSecret } from "../kernel/errors.ts";
import { ArtifactDownloader, ArtifactDownloaderLive } from "../modules/artifacts/download.ts";
import {
  makePoolBridgeRegistryTestLayer,
  PoolBridgeRegistry,
  PoolBridgeRegistryLive,
  PoolBridgeRpcTransport,
  PoolDelegationStore,
  PoolDelegationStoreLive,
  type PoolDelegationRpcTransport,
} from "../modules/bridge/delegation.ts";
import { PoolStore } from "../modules/pool/ports.ts";
import { PoolStoreLive } from "../modules/pool/service.ts";
import { VmTransport, VmTransportLive } from "../modules/vm/service.ts";
import { CursorApi, CursorApiLive, makeCursorApi } from "../platform/cursor-api.ts";
import { isCustomConfigProviderActive, loadCursorUseEnv } from "../platform/env-config.ts";
import type { CustomFetch } from "../platform/http-boundary.ts";
import { IdGen, IdGenLive, makeDeterministicIdGenLayer } from "../platform/id-gen.ts";
import { makeQuotaStore, QuotaStore, QuotaStoreLive, type QuotaLimitsConfig } from "../platform/quota.ts";
import { ReceiptStore, ReceiptStoreLive } from "../platform/receipts.ts";
import {
  makeMemoryStateDbLayer,
  makeScopedFileStateDbLayer,
  StateDb,
  StateDbLive,
} from "../platform/sqlite.ts";
import { TraceStore, TraceStoreLive } from "../platform/trace.ts";
import { JobStore, JobStoreLive } from "../workflows/job.ts";

const CoreStoresLive = Layer.mergeAll(
  IdGenLive,
  TraceStoreLive,
  ReceiptStoreLive,
  QuotaStoreLive,
  PoolStoreLive,
  PoolDelegationStoreLive,
  JobStoreLive,
).pipe(Layer.provideMerge(StateDbLive));

export const RuntimeLiveLayer = Layer.mergeAll(
  CursorApiLive,
  ArtifactDownloaderLive,
  VmTransportLive,
  PoolBridgeRegistryLive,
).pipe(Layer.provideMerge(CoreStoresLive));

export interface RuntimeTestLayerOptions {
  /** When omitted, uses pure in-memory `:memory:` SQLite with zero filesystem side effects. */
  readonly stateDir?: string | undefined;
  readonly onDbClose?: (() => void) | undefined;
  readonly idSeedPrefix?: string | undefined;
  readonly quotaConfig?: QuotaLimitsConfig | undefined;
  readonly apiKey?: SecretInput;
  readonly fetch?: CustomFetch | undefined;
  readonly cursorApi?: typeof CursorApi.Service | undefined;
  readonly vmTransport?: typeof VmTransport.Service | undefined;
  readonly artifactDownloader?: typeof ArtifactDownloader.Service | undefined;
  readonly rpcTransport?: PoolDelegationRpcTransport | undefined;
}

const unconfiguredVmTransport: typeof VmTransport.Service = {
  tailscalePeers: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "VmTransport.tailscalePeers not stubbed." })),
  hasLocalBinary: () => Effect.succeed(false),
  sshExec: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "VmTransport.sshExec not stubbed." })),
  sshInteractive: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "VmTransport.sshInteractive not stubbed." })),
  rsyncTransfer: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "VmTransport.rsyncTransfer not stubbed." })),
  scpTransfer: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "VmTransport.scpTransfer not stubbed." })),
  isInteractiveTty: () => false,
};

const unconfiguredArtifactDownloader: typeof ArtifactDownloader.Service = {
  download: () =>
    Effect.fail(new Fault({ code: "TEST_STUB_UNCONFIGURED", message: "ArtifactDownloader.download not stubbed." })),
};

export function makeRuntimeTestLayer(
  options: RuntimeTestLayerOptions = {},
): Layer.Layer<
  | StateDb
  | IdGen
  | TraceStore
  | ReceiptStore
  | QuotaStore
  | PoolStore
  | PoolDelegationStore
  | JobStore
  | CursorApi
  | ArtifactDownloader
  | VmTransport
  | PoolBridgeRegistry
> {
  const stateDbLayer = options.stateDir !== undefined
    ? makeScopedFileStateDbLayer(options.stateDir, { onClose: options.onDbClose })
    : makeMemoryStateDbLayer({ onClose: options.onDbClose });

  const quotaLayer = options.quotaConfig !== undefined
    ? Layer.effect(
        QuotaStore,
        Effect.map(StateDb, (db) => makeQuotaStore(db, options.quotaConfig)),
      )
    : QuotaStoreLive;

  const coreStores = Layer.mergeAll(
    makeDeterministicIdGenLayer(options.idSeedPrefix),
    TraceStoreLive,
    ReceiptStoreLive,
    quotaLayer,
    PoolStoreLive,
    PoolDelegationStoreLive,
    JobStoreLive,
  ).pipe(Layer.provideMerge(stateDbLayer));

  const cursorApiLayer = options.cursorApi
    ? Layer.succeed(CursorApi, options.cursorApi)
    : Layer.effect(
        CursorApi,
        Effect.gen(function* () {
          const quota = yield* QuotaStore;
          const hasCustomProvider = yield* isCustomConfigProviderActive;
          const providerApiKey = hasCustomProvider
            ? Option.getOrUndefined((yield* loadCursorUseEnv).apiKey)
            : undefined;
          const effectiveKey = toRedactedSecret(
            options.apiKey ?? providerApiKey ?? "unit-test-key",
          );
          return makeCursorApi({
            apiKey: effectiveKey,
            fetch:
              options.fetch
              ?? (async () =>
                new Response(JSON.stringify({ message: "CursorApi fetch not stubbed in test layer." }), {
                  status: 503,
                  headers: { "content-type": "application/json" },
                })),
            retryBaseDelayMs: 0,
            beforeRequest: (method, path) => quota.acquireRateSlot(method, path).pipe(Effect.asVoid),
          });
        }),
      );

  const baseAdapters = Layer.mergeAll(
    cursorApiLayer,
    Layer.succeed(VmTransport, options.vmTransport ?? unconfiguredVmTransport),
    Layer.succeed(ArtifactDownloader, options.artifactDownloader ?? unconfiguredArtifactDownloader),
    makePoolBridgeRegistryTestLayer(),
  );

  const withRpc = options.rpcTransport
    ? Layer.merge(baseAdapters, Layer.succeed(PoolBridgeRpcTransport, { call: options.rpcTransport }))
    : baseAdapters;

  return withRpc.pipe(Layer.provideMerge(coreStores));
}
