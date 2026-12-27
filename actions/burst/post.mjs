#!/usr/bin/env node
// @ts-check
import { executePostCleanup } from "./lib.mjs";

try {
  const res = await executePostCleanup();
  if (!res.skipped) {
    process.stdout.write(`[cursor-burst:post] verified zero-orphan tombstone cleanup for ${res.ownerId}\n`);
  }
} catch (err) {
  const msg = err instanceof Error ? err.message : String(err);
  process.stderr.write(`[cursor-burst:post] warning during post cleanup: ${msg}\n`);
}
