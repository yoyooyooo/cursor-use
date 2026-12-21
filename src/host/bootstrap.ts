import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Effect } from "effect";
import { cli } from "./cli.ts";
import { CursorApiLive } from "../platform/cursor-api.ts";
import { ReceiptStoreLive } from "../platform/receipts.ts";
import { ArtifactDownloaderLive } from "../modules/artifacts/download.ts";
import { Fault, formatErrorEnvelope } from "../kernel/errors.ts";
import { JobStoreLive } from "../workflows/job.ts";
import { PoolStoreLive } from "../modules/pool/service.ts";
import { QuotaStoreLive } from "../platform/quota.ts";
import { forwardToRemoteHost, resolveForwardDecision } from "./remote-host.ts";
import { VmTransportLive } from "../modules/vm/service.ts";

const rawArgv = process.argv.slice(2);
let forwarded = false;

try {
  const decision = resolveForwardDecision(rawArgv);
  if (decision.shouldForward && decision.host) {
    forwarded = true;
    const res = forwardToRemoteHost(decision.host, decision.strippedArgs);
    if (res.stdout) process.stdout.write(res.stdout);
    if (res.stderr) process.stderr.write(res.stderr);
    process.exit(res.exitCode);
  }
} catch (err) {
  const fault = err instanceof Fault
    ? err
    : new Fault({
        code: "REMOTE_HOST_ERROR",
        message: err instanceof Error ? err.message : "Remote host forwarding failed.",
      });
  process.stderr.write(`${JSON.stringify(formatErrorEnvelope(fault))}\n`);
  process.exit(1);
}

if (!forwarded) {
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
}
