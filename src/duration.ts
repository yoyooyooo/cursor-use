import { assertInput } from "./errors.ts";

export interface ParseDurationOptions {
  readonly flagName?: string;
  readonly minSeconds?: number;
  readonly maxSeconds?: number;
  readonly allowZero?: boolean;
}

const COMPOUND_DURATION_RE = /^(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/i;
const PLAIN_INT_RE = /^\d+$/;

/**
 * Parse a human duration string (e.g. "30m", "2h", "23h30m", "45s", "3d")
 * or plain integer seconds (e.g. "1800", 1800) into integer seconds.
 */
export function parseDurationSeconds(
  raw: string | number,
  options: ParseDurationOptions = {},
): number {
  const flagName = options.flagName ?? "duration";
  const allowZero = options.allowZero ?? false;
  const minSeconds = options.minSeconds ?? (allowZero ? 0 : 1);
  const maxSeconds = options.maxSeconds ?? 86_400 * 30;

  let seconds: number;
  if (typeof raw === "number") {
    assertInput(
      Number.isInteger(raw) && raw >= 0,
      `Invalid duration ${raw} for ${flagName}. Expected a non-negative integer number of seconds.`,
    );
    seconds = raw;
  } else {
    const trimmed = raw.trim();
    assertInput(
      trimmed.length > 0,
      `Invalid duration "${raw}" for ${flagName}. Expected e.g. "30m", "2h", "23h30m", "45s", "3d", or integer seconds.`,
    );
    if (PLAIN_INT_RE.test(trimmed)) {
      seconds = Number.parseInt(trimmed, 10);
    } else {
      const match = COMPOUND_DURATION_RE.exec(trimmed);
      assertInput(
        match !== null && (match[1] !== undefined || match[2] !== undefined || match[3] !== undefined || match[4] !== undefined),
        `Invalid duration "${raw}" for ${flagName}. Expected e.g. "30m", "2h", "23h30m", "45s", "3d", or integer seconds.`,
      );
      const days = match![1] ? Number.parseInt(match![1], 10) : 0;
      const hours = match![2] ? Number.parseInt(match![2], 10) : 0;
      const mins = match![3] ? Number.parseInt(match![3], 10) : 0;
      const secs = match![4] ? Number.parseInt(match![4], 10) : 0;
      seconds = days * 86_400 + hours * 3_600 + mins * 60 + secs;
    }
  }

  assertInput(
    Number.isSafeInteger(seconds) && seconds >= minSeconds && seconds <= maxSeconds,
    `${flagName} must resolve to between ${minSeconds} and ${maxSeconds} seconds (got ${seconds}).`,
  );
  return seconds;
}

export function parseOptionalDurationSeconds(
  raw: string | number | undefined,
  options: ParseDurationOptions = {},
): number | undefined {
  if (raw === undefined) return undefined;
  return parseDurationSeconds(raw, options);
}
