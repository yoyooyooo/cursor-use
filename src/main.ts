#!/usr/bin/env bun
import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Effect } from "effect";
import { cli } from "./cli.ts";
import { CursorApiLive } from "./cursor-api.ts";
import { ReceiptStoreLive } from "./receipts.ts";
import { ArtifactDownloaderLive } from "./artifact-download.ts";
import { JobStoreLive } from "./job.ts";
import { PoolStoreLive } from "./pool.ts";
import { QuotaStoreLive } from "./quota.ts";
import { VmTransportLive } from "./vm.ts";

cli.pipe(
  Effect.provide(BunServices.layer),
  Effect.provide(CursorApiLive),
  Effect.provide(ReceiptStoreLive),
  Effect.provide(QuotaStoreLive),
  Effect.provide(JobStoreLive),
  Effect.provide(PoolStoreLive),
  Effect.provide(ArtifactDownloaderLive),
  Effect.provide(VmTransportLive),
  BunRuntime.runMain({ disableErrorReporting: true }),
);
