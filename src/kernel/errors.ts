import { Data, Effect, Redacted } from "effect";

export type SecretInput = string | Redacted.Redacted<string> | undefined;

export function unwrapSecret(secret: SecretInput): string | undefined {
  if (secret === undefined) return undefined;
  if (Redacted.isRedacted(secret)) {
    try {
      const raw = Redacted.value(secret);
      return raw.length > 0 ? raw : undefined;
    } catch {
      return undefined;
    }
  }
  return secret.length > 0 ? secret : undefined;
}

export function toRedactedSecret(secret: SecretInput): Redacted.Redacted<string> | undefined {
  if (secret === undefined) return undefined;
  if (Redacted.isRedacted(secret)) {
    return unwrapSecret(secret) !== undefined ? secret : undefined;
  }
  return secret.length > 0 ? Redacted.make(secret) : undefined;
}

export type FaultFields = {
  readonly code: string;
  readonly message: string;
  readonly status?: number | undefined;
  readonly uncertain?: boolean | undefined;
  readonly details?: unknown;
  readonly providerCode?: string | undefined;
  readonly retryAfterSeconds?: number | undefined;
  readonly providerRequestId?: string | undefined;
  readonly nextStep?: string | undefined;
};
export class Fault extends Data.TaggedError("Fault")<FaultFields> {}

export const FOLLOW_UP_BUSY_NEXT_STEP = "wait-then-new-request-id" as const;

export function updateFault(error: Fault, patch: Partial<FaultFields>): Fault {
  // Error.message is not enumerable; object spread alone loses it.
  return new Fault({
    code: error.code, message: error.message, status: error.status, uncertain: error.uncertain, details: error.details,
    providerCode: error.providerCode, retryAfterSeconds: error.retryAfterSeconds, providerRequestId: error.providerRequestId,
    nextStep: error.nextStep, ...patch,
  });
}

export function redact(text: string, key: SecretInput = process.env.CURSOR_API_KEY): string {
  const raw = unwrapSecret(key);
  return raw ? text.split(raw).join("[REDACTED]") : text;
}

export function validate<A>(thunk: () => A): Effect.Effect<A, Fault> {
  return Effect.try({
    try: thunk,
    catch: (error) =>
      error instanceof Fault
        ? error
        : new Fault({ code: "INVALID_INPUT", message: "Invalid command input." }),
  });
}

export function assertInput(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Fault({ code: "INVALID_INPUT", message });
}

export function validateAgentId(id: string): string {
  assertInput(/^bc-[A-Za-z0-9-]+$/.test(id), "Expected a v1 agent ID beginning with bc-.");
  return id;
}

export function validateRunId(id: string): string {
  assertInput(/^run-[A-Za-z0-9-]+$/.test(id), "Expected a v1 run ID beginning with run-.");
  return id;
}

export type ErrorRecoveryEnvelope = {
  readonly schema: "v1";
  readonly ok: false;
  readonly error: {
    readonly code: string;
    readonly message: string;
    readonly retryable: boolean;
    readonly status?: number | undefined;
    readonly uncertain?: boolean | undefined;
    readonly providerCode?: string | undefined;
    readonly retryAfterSeconds?: number | undefined;
    readonly providerRequestId?: string | undefined;
    readonly nextStep?: string | undefined;
    readonly details?: unknown;
  };
  readonly hints: ReadonlyArray<string>;
  readonly nextCommand?: string | undefined;
  readonly pollAfterSec?: number | undefined;
};

export function formatErrorEnvelope(fault: Fault): ErrorRecoveryEnvelope {
  const uncertain = fault.uncertain === true;
  let retryable = false;
  let nextCommand: string | undefined;
  let pollAfterSec: number | undefined = fault.retryAfterSeconds;
  const hints: string[] = [];

  if (uncertain || fault.code === "OUTCOME_UNKNOWN" || fault.code === "RECEIPT_UPDATE_FAILED") {
    retryable = false;
    hints.push("Outcome is uncertain; do NOT automatically resend with a new request ID before reconciling the recorded receipt.");
    const reqId = (fault.details as { receipt?: { requestId?: string }; requestId?: string } | undefined)?.receipt?.requestId
      ?? (fault.details as { requestId?: string } | undefined)?.requestId;
    if (reqId) {
      nextCommand = `cursor-use agents reconcile --request-id ${reqId} --json`;
    }
  } else if (fault.code === "QUOTA_EXHAUSTED") {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 300;
    nextCommand = "cursor-use quota --json";
    hints.push("Low-cost quota bars are exhausted or tripped; escalation to high-cost @worker coding models is blocked by policy.");
    hints.push("Inspect bar cooldowns via `cursor-use quota --json` or reset after replenishing quota via `cursor-use quota --reset`.");
  } else if (fault.code === "TIER_ESCALATION_BLOCKED") {
    retryable = false;
    hints.push("The requested model conflicts with the non-escalating --tier guard (cheap/tiny). Select a low-cost model or omit --tier.");
  } else if (fault.code === "JOB_NOT_FOUND") {
    retryable = false;
    nextCommand = "cursor-use job ls --json";
    hints.push("Inspect known local job records via `cursor-use job ls --json`.");
  } else if (fault.code === "JOB_STATE_CONFLICT") {
    retryable = Boolean(fault.retryAfterSeconds);
    hints.push("Inspect current job state via `cursor-use job status <jobId> --json` before retrying.");
  } else if (fault.code === "EPOCH_CEILING") {
    retryable = false;
    const jobId = (fault.details as { jobId?: string } | undefined)?.jobId;
    if (jobId) nextCommand = `cursor-use job resume ${jobId} --max-epochs <N> --json`;
    hints.push("Explicit supervisor authorization (`--max-epochs`) is required to continue past the configured epoch budget.");
  } else if (fault.code === "JOB_CHECKPOINT_CORRUPT") {
    retryable = false;
    hints.push("Remote job_result.json failed schema validation; inspect `run.log` via `cursor-use artifacts download`.");
  } else if (fault.code === "POOL_CAPACITY_EXHAUSTED") {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 15;
    nextCommand = "cursor-use pool status --json";
    hints.push("Active pool leases reached maxActiveVms; wait for micro-lease drain or inspect `cursor-use pool status --json`.");
  } else if (fault.code === "POOL_LEASE_CONFLICT") {
    retryable = false;
    hints.push("Supply a fresh --request-id when acquiring a new warm-pool lease after a previous lease expired or released.");
  } else if (fault.code === "POOL_LEASE_EXPIRED") {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 1;
    hints.push("The claimed pool lease expired before post-claim verification completed; retry with a fresh --request-id or larger --ttl.");
  } else if (fault.code === "POOL_RESERVATION_UNCERTAIN") {
    retryable = false;
    nextCommand = "cursor-use receipts list --state unknown --json";
    hints.push("A prior cold-launch reservation with this --request-id ended with an uncertain provider outcome; reconcile receipts before retrying.");
  } else if (fault.code === "POOL_RELEASE_FAILED") {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 5;
    hints.push("One or more remote VM release actions did not confirm; unconfirmed leases remain active so you can safely retry `cursor-use pool release`.");
  } else if (fault.code === "POOL_SELF_IDENTITY_UNKNOWN") {
    retryable = false;
    hints.push("Running inside a Cloud VM without a verified CURSOR_AGENT_ID; refusing `pool release --archive` to prevent archiving the calling sandbox.");
  } else if (fault.code === "POOL_WAKE_FAILED") {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 10;
    nextCommand = "cursor-use pool status --json";
    hints.push("Warm slot wake or Tailscale SSH probe failed; inspect peer reachability via `cursor-use vm list --json`.");
  } else if (fault.code === "DESCRIPTOR_SECRET_LEAK") {
    retryable = false;
    hints.push("Pool slot descriptors exported for zero-key data-plane hosts must never contain API keys or credential tokens.");
  } else if (fault.code === "LOCAL_RATE_LIMITED" || fault.code === "RATE_LIMITED" || fault.status === 429) {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 5;
    nextCommand = "cursor-use quota --json";
    hints.push("API request rate limit reached; wait for pollAfterSec before retrying.");
  } else if (fault.providerCode === "agent_busy" || fault.nextStep === FOLLOW_UP_BUSY_NEXT_STEP) {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 10;
    hints.push("Agent has an active run; wait until the active run reaches a terminal status, then submit with a new --request-id.");
  } else if (
    fault.code === "WAIT_TIMEOUT"
    || fault.code === "DOWNLOAD_TIMEOUT"
    || fault.code === "ARTIFACT_NETWORK_ERROR"
    || fault.code === "ARTIFACT_TRUNCATED"
    || (fault.status !== undefined && fault.status >= 500)
  ) {
    retryable = true;
    pollAfterSec = pollAfterSec ?? 5;
    hints.push("Transient network or deadline failure; safe to retry idempotent reads or replay with the same --request-id.");
  } else if (fault.code === "AUTH_REQUIRED") {
    retryable = false;
    hints.push("Export CURSOR_API_KEY in the control-plane environment before invoking Cloud API commands.");
  }

  return {
    schema: "v1",
    ok: false,
    error: {
      code: fault.code,
      message: fault.message,
      retryable,
      status: fault.status,
      uncertain: fault.uncertain,
      providerCode: fault.providerCode,
      retryAfterSeconds: fault.retryAfterSeconds,
      providerRequestId: fault.providerRequestId,
      nextStep: fault.nextStep,
      details: fault.details,
    },
    hints,
    ...(nextCommand !== undefined ? { nextCommand } : {}),
    ...(pollAfterSec !== undefined ? { pollAfterSec } : {}),
  };
}
