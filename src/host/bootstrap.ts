import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Effect, Layer } from "effect";
import { cli } from "./cli.ts";
import { Fault, formatErrorEnvelope } from "../kernel/errors.ts";
import { RuntimeLiveLayer } from "./layers.ts";
import { forwardToRemoteHost, resolveForwardDecision } from "./remote-host.ts";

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
    Effect.provide(Layer.merge(BunServices.layer, RuntimeLiveLayer)),
    BunRuntime.runMain({ disableErrorReporting: true }),
  );
}
