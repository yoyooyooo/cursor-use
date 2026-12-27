#!/usr/bin/env node
// @ts-check
import { executeBurstAction } from "./lib.mjs";

try {
  await executeBurstAction();
} catch (err) {
  const msg = err instanceof Error ? err.message : String(err);
  process.stderr.write(`::error::[cursor-burst] ${msg}\n`);
  process.exitCode = 1;
}
