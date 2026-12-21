import { createHash } from "node:crypto";
import { open } from "node:fs/promises";
import { resolve } from "node:path";
import { Context, Effect, Layer, Stream } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";
import { assertInput, Fault, updateFault, validate } from "../kernel/errors.ts";
import { type CustomFetch, makeFetchHttpClientLayer } from "./http-boundary.ts";

export const DEFAULT_ARTIFACT_DOWNLOAD_MAX_BYTES = 64 * 1024 * 1024;
export const MAX_ARTIFACT_DOWNLOAD_BYTES = 2 * 1024 * 1024 * 1024;

export type DownloadOptions = {
  maxBytes?: number | undefined;
  timeoutSeconds?: number | undefined;
  expectedSha256?: string | undefined;
};
export type DownloadReceipt = { output: string; bytes: number; sha256: string };

export class ArtifactDownloader extends Context.Service<ArtifactDownloader, {
  readonly download: (url: string, output: string, options: DownloadOptions) => Effect.Effect<DownloadReceipt, Fault>;
}>()("cursor-use/ArtifactDownloader") {}

export function validateArtifactUrl(value: string) {
  const url = new URL(value);
  const bucketHost = /^(?:cloud-agent-artifacts|agent-stores)\.s3(?:\.[a-z0-9-]+)?\.amazonaws\.com$/.test(url.hostname);
  const pathStyle = url.hostname === "s3.amazonaws.com" && /^\/(?:cloud-agent-artifacts|agent-stores)\//.test(url.pathname);
  assertInput(
    url.protocol === "https:"
      && !url.username
      && !url.password
      && !url.port
      && !url.hash
      && (bucketHost || pathStyle),
    "Artifact downloads require a verified Cursor artifact S3 HTTPS URL.",
  );
  return url.href;
}

export function makeArtifactDownloader(transport: CustomFetch = fetch): typeof ArtifactDownloader.Service {
  const httpLayer = makeFetchHttpClientLayer(transport, { referrerPolicy: "no-referrer" });

  return {
    download: (value, output, options) =>
      Effect.scoped(
        Effect.gen(function* () {
          const maxBytes = options.maxBytes ?? DEFAULT_ARTIFACT_DOWNLOAD_MAX_BYTES;
          const timeoutSeconds = options.timeoutSeconds ?? 120;
          const url = yield* validate(() => {
            assertInput(
              Number.isInteger(maxBytes) && maxBytes > 0 && maxBytes <= MAX_ARTIFACT_DOWNLOAD_BYTES,
              `max-bytes must be between 1 and ${MAX_ARTIFACT_DOWNLOAD_BYTES}.`,
            );
            assertInput(
              Number.isFinite(timeoutSeconds) && timeoutSeconds > 0 && timeoutSeconds <= 3600,
              "Download timeout must be between 0 and 3600 seconds.",
            );
            assertInput(output.length > 0, "An explicit output file is required.");
            assertInput(
              !options.expectedSha256 || /^[a-fA-F0-9]{64}$/.test(options.expectedSha256),
              "Expected SHA-256 must contain 64 hexadecimal characters.",
            );
            return validateArtifactUrl(value);
          });
          const target = resolve(output);
          let bytes = 0;
          let created = false;

          const transfer = Effect.gen(function* () {
            const client = (yield* HttpClient.HttpClient).pipe(HttpClient.withScope);
            const response = yield* client.execute(HttpClientRequest.get(url)).pipe(
              Effect.mapError(
                () =>
                  new Fault({
                    code: "ARTIFACT_NETWORK_ERROR",
                    message: "Unable to fetch the artifact. Obtain a fresh URL if it expired.",
                  }),
              ),
            );
            if (response.status < 200 || response.status >= 300) {
              return yield* Effect.fail(
                new Fault({
                  code: "ARTIFACT_HTTP_ERROR",
                  message: `Artifact server returned HTTP ${response.status}.`,
                  status: response.status,
                }),
              );
            }
            const declared = response.headers["content-length"] ?? null;
            if (declared !== null && Number(declared) > maxBytes) {
              return yield* Effect.fail(
                new Fault({ code: "ARTIFACT_TOO_LARGE", message: "Artifact exceeds max-bytes." }),
              );
            }

            const file = yield* Effect.acquireRelease(
              Effect.tryPromise({
                try: async () => {
                  const handle = await open(target, "wx", 0o600);
                  created = true;
                  return handle;
                },
                catch: (error) =>
                  new Fault({
                    code: (error as NodeJS.ErrnoException).code === "EEXIST" ? "OUTPUT_EXISTS" : "LOCAL_FILE_ERROR",
                    message: "Output must be a new file in an existing directory; no file was overwritten.",
                  }),
              }),
              (handle) => Effect.promise(() => handle.close()),
            );

            const hash = createHash("sha256");
            yield* Stream.runForEach(
              response.stream.pipe(
                Stream.mapError(
                  () =>
                    new Fault({
                      code: "ARTIFACT_NETWORK_ERROR",
                      message: "Artifact transfer was interrupted.",
                    }),
                ),
              ),
              (chunk) =>
                Effect.gen(function* () {
                  if (bytes + chunk.byteLength > maxBytes) {
                    return yield* Effect.fail(
                      new Fault({
                        code: "ARTIFACT_TOO_LARGE",
                        message: "Artifact exceeded max-bytes while downloading.",
                      }),
                    );
                  }
                  yield* Effect.tryPromise({
                    try: async () => {
                      let offset = 0;
                      while (offset < chunk.byteLength) {
                        const written = await file.write(chunk, offset, chunk.byteLength - offset);
                        if (written.bytesWritten === 0) throw new Error("No write progress");
                        offset += written.bytesWritten;
                        bytes += written.bytesWritten;
                      }
                    },
                    catch: () =>
                      new Fault({ code: "LOCAL_FILE_ERROR", message: "Unable to write the artifact output." }),
                  });
                  hash.update(chunk);
                }),
            );

            const sha256 = hash.digest("hex");
            if (
              declared !== null
              && !response.headers["content-encoding"]
              && /^\d+$/.test(declared)
              && bytes !== Number(declared)
            ) {
              return yield* Effect.fail(
                new Fault({ code: "ARTIFACT_TRUNCATED", message: "Artifact length does not match Content-Length." }),
              );
            }
            if (options.expectedSha256 && options.expectedSha256.toLowerCase() !== sha256) {
              return yield* Effect.fail(
                new Fault({
                  code: "CHECKSUM_MISMATCH",
                  message: "Artifact SHA-256 does not match the expected digest.",
                }),
              );
            }
            yield* Effect.tryPromise({
              try: () => file.sync(),
              catch: () =>
                new Fault({ code: "LOCAL_FILE_ERROR", message: "Unable to flush artifact output to disk." }),
            });
            return { output: target, bytes, sha256 };
          }).pipe(Effect.provide(httpLayer));

          return yield* transfer.pipe(
            Effect.timeoutOrElse({
              duration: timeoutSeconds * 1000,
              orElse: () =>
                Effect.fail(
                  new Fault({
                    code: "DOWNLOAD_TIMEOUT",
                    message: "Artifact download exceeded its local deadline.",
                  }),
                ),
            }),
            Effect.mapError((error) =>
              updateFault(error, {
                details: { output: target, bytesWritten: bytes, partialFileRetained: created },
              }),
            ),
          );
        }),
      ),
  };
}

export const ArtifactDownloaderLive = Layer.sync(ArtifactDownloader, () => makeArtifactDownloader());
