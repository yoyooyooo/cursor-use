import { lstatSync, mkdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { Effect } from "effect";
import { assertInput, Fault } from "../../kernel/errors.ts";
import {
  ArtifactDownloader,
  type DownloadOptions,
} from "../../platform/artifact-downloader.ts";
import { artifacts } from "../agents/operations.ts";

export * from "../../platform/artifact-downloader.ts";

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

export const downloadArtifact = Effect.fn("artifacts.download")(function* (
  agentId: string,
  artifactPath: string,
  output: string,
  options: DownloadOptions = {},
) {
    const signed = yield* artifacts(agentId, artifactPath);
    if (!("url" in signed) || typeof signed.url !== "string") return yield* Effect.fail(new Fault({ code: "PROVIDER_CONTRACT", message: "Missing artifact URL." }));
    const downloader = yield* ArtifactDownloader;
    return { agentId, artifactPath, ...(yield* downloader.download(signed.url, output, options)) };
});
