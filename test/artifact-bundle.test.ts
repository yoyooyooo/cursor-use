import { describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Layer } from "effect";
import { bundlePull, bundlePush } from "../src/modules/artifacts/bundle.ts";
import { ArtifactDownloader } from "../src/modules/artifacts/download.ts";
import { CursorApi } from "../src/platform/cursor-api.ts";
import { Fault } from "../src/kernel/errors.ts";

const sha256Hex = (buf: Uint8Array) => createHash("sha256").update(buf).digest("hex");

describe("artifacts bundle push & pull (cross-platform uncompressed POSIX USTAR sharding)", () => {
  test("splits multi-file UTF-8/long-path directory into uncompressed .tar.partNN shards, excludes macOS ._* noise, retries transient pull errors, verifies SHA-256, and cleans .dl-* staging", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-bundle-e2e-"));
    try {
      const srcDir = join(sandbox, "source-tree");
      const remoteArtifacts = join(sandbox, "remote-artifacts");
      const pulledDir = join(sandbox, "pulled-out");
      mkdirSync(join(srcDir, "chapters", "卷一_龙族", "deeply-nested-long-directory-segment-for-pax-header-validation-0123456789"), { recursive: true });

      const binA = randomBytes(150 * 1024); // 150 KiB binary payload
      const binB = randomBytes(195 * 1024); // 195 KiB binary payload
      const textUtf8 = Buffer.from("第一章：跨平台无损分卷测试\nLine 2\n", "utf8");

      const relA = "chapters/卷一_龙族/ch001.flac";
      const relB = "chapters/卷一_龙族/deeply-nested-long-directory-segment-for-pax-header-validation-0123456789/segment_audio_payload_002.flac";
      const relTxt = "manifest_notes.txt";

      writeFileSync(join(srcDir, relA), binA);
      writeFileSync(join(srcDir, relB), binB);
      writeFileSync(join(srcDir, relTxt), textUtf8);
      // Simulated macOS Finder/AppleDouble noise that MUST be stripped automatically
      writeFileSync(join(srcDir, ".DS_Store"), "finder-noise");
      writeFileSync(join(srcDir, "chapters", "._ch001.flac"), "appledouble-noise");

      const pushed = await Effect.runPromise(
        bundlePush({
          src: srcDir,
          dest: remoteArtifacts,
          name: "audiobook-shard",
          chunkBytes: 128 * 1024, // 128 KiB per part -> produces 3 parts
        }),
      );

      expect(pushed.schema).toBe("v1");
      expect(pushed.manifest.partCount).toBe(3);
      expect(pushed.manifest.compression).toBe("none");
      expect(pushed.manifest.format).toBe("ustar");
      expect(existsSync(pushed.manifestPath)).toBe(true);
      for (const part of pushed.manifest.parts) {
        const diskPart = readFileSync(join(remoteArtifacts, part.filename));
        expect(diskPart.byteLength).toBe(part.bytes);
        expect(sha256Hex(diskPart)).toBe(part.sha256);
      }

      // Also verify standard system `tar -tf` can read the concatenated parts!
      const concatTar = Buffer.concat(
        pushed.manifest.parts.map((p) => readFileSync(join(remoteArtifacts, p.filename))),
      );
      expect(sha256Hex(concatTar)).toBe(pushed.manifest.tarSha256);
      const concatFile = join(sandbox, "concat-check.tar");
      writeFileSync(concatFile, concatTar);
      const sysTar = Bun.spawnSync(["tar", "-tf", concatFile], { stdout: "pipe", stderr: "pipe" });
      expect(sysTar.exitCode).toBe(0);
      const sysTarList = new TextDecoder().decode(sysTar.stdout);
      expect(sysTarList).not.toContain(".DS_Store");
      expect(sysTarList).not.toContain("._ch001.flac");

      // Simulate S3 artifact listing/URL endpoints + 1 transient network failure on part01
      let injectedTransientFailure = false;
      const fakeApi = Layer.succeed(CursorApi, {
        request: (method, path) => Effect.gen(function* () {
          if (method === "GET" && path.startsWith("/v1/agents/bc-bundle-test/artifacts")) {
            const u = new URL(`https://api.cursor.com${path}`);
            const artPath = u.searchParams.get("path") ?? "";
            const fileName = artPath.replace(/^artifacts\//, "");
            return {
              url: `https://agent-stores.s3.us-east-1.amazonaws.com/bc-bundle-test/${encodeURIComponent(fileName)}`,
            };
          }
          return yield* Effect.fail(new Fault({ code: "UNEXPECTED", message: path }));
        }),
        events: () => {
          throw new Error("unused");
        },
      });

      const fakeDownloader = Layer.succeed(ArtifactDownloader, {
        download: (url, output, options) => Effect.gen(function* () {
          const fileName = decodeURIComponent(url.split("/").pop()!);
          if (fileName.endsWith(".part01") && !injectedTransientFailure) {
            injectedTransientFailure = true;
            // Write partial garbage before failing to prove retry cleans it up!
            writeFileSync(output, "partial-corrupt-bytes");
            return yield* Effect.fail(new Fault({
              code: "ARTIFACT_NETWORK_ERROR",
              message: "Simulated S3 stream reset",
              uncertain: false,
            }));
          }
          const srcBytes = readFileSync(join(remoteArtifacts, fileName));
          const digest = sha256Hex(srcBytes);
          if (options.expectedSha256 && options.expectedSha256.toLowerCase() !== digest) {
            return yield* Effect.fail(new Fault({ code: "CHECKSUM_MISMATCH", message: "bad digest", uncertain: false }));
          }
          writeFileSync(output, srcBytes);
          return { output, bytes: srcBytes.byteLength, sha256: digest };
        }),
      });

      const pulled = await Effect.runPromise(
        bundlePull({
          agentId: "bc-bundle-test",
          name: "audiobook-shard",
          dest: pulledDir,
          concurrency: 2,
          retries: 2,
        }).pipe(Effect.provide(Layer.mergeAll(fakeApi, fakeDownloader))),
      );

      expect(injectedTransientFailure).toBe(true);
      expect(pulled.partCount).toBe(3);
      expect(pulled.tarSha256).toBe(pushed.manifest.tarSha256);
      expect(sha256Hex(readFileSync(join(pulledDir, relA)))).toBe(sha256Hex(binA));
      expect(sha256Hex(readFileSync(join(pulledDir, relB)))).toBe(sha256Hex(binB));
      expect(readFileSync(join(pulledDir, relTxt), "utf8")).toBe(textUtf8.toString("utf8"));
      expect(existsSync(join(pulledDir, ".DS_Store"))).toBe(false);
      // Verify zero .dl-* staging residue remains!
      expect(readdirSync(pulledDir).filter((n) => n.startsWith(".dl-"))).toEqual([]);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  test("cleans up .dl-* staging directory even when checksum verification fails and refuses symlink sources", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), "cursor-use-bundle-fail-"));
    try {
      const badSrc = join(sandbox, "bad-src");
      mkdirSync(badSrc);
      writeFileSync(join(badSrc, "real.txt"), "hello");
      symlinkSync(join(badSrc, "real.txt"), join(badSrc, "link.txt"));

      const symRes = await Effect.runPromise(
        Effect.result(bundlePush({ src: badSrc, dest: join(sandbox, "out"), name: "bad" })),
      );
      expect(symRes._tag).toBe("Failure");

      const outDest = join(sandbox, "pull-dest");
      mkdirSync(outDest);
      const fakeApi = Layer.succeed(CursorApi, {
        request: () => Effect.succeed({ url: "https://agent-stores.s3.us-east-1.amazonaws.com/bc-1/corrupt" }),
        events: () => {
          throw new Error("unused");
        },
      });
      const corruptDownloader = Layer.succeed(ArtifactDownloader, {
        download: (_url, output) => {
          writeFileSync(output, "{not-valid-manifest");
          return Effect.succeed({ output, bytes: 19, sha256: "0".repeat(64) });
        },
      });

      const pullFail = await Effect.runPromise(
        Effect.result(
          bundlePull({
            agentId: "bc-corrupt-agent",
            name: "broken",
            dest: outDest,
            retries: 0,
          }).pipe(Effect.provide(Layer.mergeAll(fakeApi, corruptDownloader))),
        ),
      );
      expect(pullFail._tag).toBe("Failure");
      expect(readdirSync(outDest).filter((n) => n.startsWith(".dl-"))).toEqual([]);
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
