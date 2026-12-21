import { createHash, randomUUID } from "node:crypto";
import { open, readdir, lstat, stat, mkdir, rename, rm, chmod, realpath } from "node:fs/promises";
import { basename, dirname, join, posix, resolve } from "node:path";
import { Clock, Effect, Schema } from "effect";
import { ArtifactDownloader, downloadArtifact, MAX_ARTIFACT_DOWNLOAD_BYTES } from "./download.ts";
import type { CursorApi } from "../../platform/cursor-api.ts";
import { formatIsoTimestamp } from "../../kernel/clock.ts";
import { assertInput, Fault, validateAgentId } from "../../kernel/errors.ts";
import { validate } from "../agents/operations.ts";

export const DEFAULT_BUNDLE_CHUNK_MB = 90;
export const DEFAULT_BUNDLE_PULL_MAX_BYTES = 512 * 1024 * 1024;
export const DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS = 900;
export const DEFAULT_BUNDLE_PULL_CONCURRENCY = 3;
export const DEFAULT_BUNDLE_PULL_RETRIES = 2;
export const DEFAULT_ARTIFACTS_DIR = "/opt/cursor/artifacts";
export const MAX_BUNDLE_PARTS = 4096;
const MAX_TAR_METADATA_BYTES = 64 * 1024;

const BUNDLE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const PART_FILENAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,140}\.tar\.part\d{2,4}$/;
const TAR_BLOCK_SIZE = 512;

export const BundlePartSchema = Schema.Struct({
  index: Schema.Number,
  filename: Schema.String,
  artifactPath: Schema.String,
  bytes: Schema.Number,
  sha256: Schema.String,
});
export type BundlePart = typeof BundlePartSchema.Type;

export const BundleManifestSchema = Schema.Struct({
  schema: Schema.Literal("v1"),
  name: Schema.String,
  format: Schema.Literal("ustar"),
  compression: Schema.Literal("none"),
  sourceKind: Schema.Literals(["file", "directory"]),
  rootEntryName: Schema.optional(Schema.String),
  chunkBytes: Schema.Number,
  totalBytes: Schema.Number,
  payloadBytes: Schema.Number,
  tarSha256: Schema.String,
  entryCount: Schema.Number,
  partCount: Schema.Number,
  createdAt: Schema.String,
  parts: Schema.Array(BundlePartSchema),
});
export type BundleManifest = typeof BundleManifestSchema.Type;

export type BundlePushInput = {
  readonly src: string;
  readonly dest?: string | undefined;
  readonly name?: string | undefined;
  readonly chunkMb?: number | undefined;
  readonly chunkBytes?: number | undefined;
  readonly includeMacosMetadata?: boolean | undefined;
};

export type BundlePullInput = {
  readonly agentId: string;
  readonly name: string;
  readonly dest: string;
  readonly artifactPrefix?: string | undefined;
  readonly concurrency?: number | undefined;
  readonly maxBytes?: number | undefined;
  readonly timeoutSeconds?: number | undefined;
  readonly retries?: number | undefined;
};

function isMacosMetadataNoise(entryName: string): boolean {
  return entryName === ".DS_Store" || entryName.startsWith("._");
}

export function validateBundleName(name: string): string {
  assertInput(
    BUNDLE_NAME_RE.test(name) && !name.includes(".."),
    'Bundle --name must match /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/ without "..".',
  );
  return name;
}

function resolvePushDestination(input: BundlePushInput, srcResolved: string): { readonly destDir: string; readonly bundleName: string } {
  const rawDest = (input.dest ?? DEFAULT_ARTIFACTS_DIR).trim();
  assertInput(rawDest.length > 0, "--dest must not be empty.");
  const resolvedDest = resolve(rawDest);

  if (input.name !== undefined && input.name.trim().length > 0) {
    return { destDir: resolvedDest, bundleName: validateBundleName(input.name.trim()) };
  }

  // Support both `--dest /opt/cursor/artifacts` (derives name from --src)
  // and `--dest /opt/cursor/artifacts/<bundle-name>` (derives destDir=/opt/cursor/artifacts, bundleName=<bundle-name>).
  if (resolvedDest !== DEFAULT_ARTIFACTS_DIR && dirname(resolvedDest) === DEFAULT_ARTIFACTS_DIR) {
    return { destDir: DEFAULT_ARTIFACTS_DIR, bundleName: validateBundleName(basename(resolvedDest)) };
  }
  const fallbackName = basename(srcResolved).replace(/[^A-Za-z0-9._-]/g, "_").replace(/^[^A-Za-z0-9]+/, "") || "bundle";
  return { destDir: resolvedDest, bundleName: validateBundleName(fallbackName) };
}

async function ensureWritableArtifactsDir(dirPath: string): Promise<void> {
  const normalizedDir = resolve(dirPath);
  const insideArtifactsRoot = normalizedDir === DEFAULT_ARTIFACTS_DIR || normalizedDir.startsWith(`${DEFAULT_ARTIFACTS_DIR}/`);
  try {
    const existing = await lstat(normalizedDir);
    if (existing.isSymbolicLink()) {
      if (insideArtifactsRoot) {
        const targetReal = await realpath(normalizedDir).catch(() => "");
        const resolvedStat = targetReal ? await stat(targetReal).catch(() => null) : null;
        if (
          resolvedStat?.isDirectory()
          && (
            targetReal === "/cursor/stores/self/artifacts"
            || targetReal.startsWith("/cursor/stores/self/artifacts/")
            || /^\/cursor\/stores\/[A-Za-z0-9._-]+\/artifacts(?:\/|$)/.test(targetReal)
            || targetReal === DEFAULT_ARTIFACTS_DIR
            || targetReal.startsWith(`${DEFAULT_ARTIFACTS_DIR}/`)
          )
        ) {
          return;
        }
      }
      throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Bundle destination "${dirPath}" must be a real directory (not a symlink).`, uncertain: false });
    }
    if (!existing.isDirectory()) {
      throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Bundle destination "${dirPath}" must be a real directory (not a symlink).`, uncertain: false });
    }
    return;
  } catch (err) {
    if (err instanceof Fault) throw err;
    if ((err as NodeJS.ErrnoException).code !== "ENOENT") {
      throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Unable to inspect bundle destination "${dirPath}".`, uncertain: false });
    }
  }

  try {
    await mkdir(normalizedDir, { recursive: true, mode: 0o755 });
  } catch (err) {
    // On macOS VirtualMac2,1, /opt is root:wheel while guest pod-daemon watches /opt/cursor/artifacts.
    if ((err as NodeJS.ErrnoException).code === "EACCES" && insideArtifactsRoot) {
      const uid = typeof process.getuid === "function" ? String(process.getuid()) : "self";
      const proc = Bun.spawnSync(["sudo", "-n", "install", "-d", "-m", "0755", "-o", uid, normalizedDir], {
        stdout: "ignore",
        stderr: "ignore",
      });
      if (proc.exitCode === 0) return;
    }
    throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Unable to create bundle destination "${dirPath}".`, uncertain: false });
  }
}

function writeOctalField(buf: Uint8Array, offset: number, length: number, value: number): void {
  const octal = Math.max(0, Math.floor(value)).toString(8);
  const digits = length - 1;
  assertInput(octal.length <= digits, `TAR header numeric field overflow (${value}).`);
  const padded = octal.padStart(digits, "0");
  for (let i = 0; i < digits; i++) {
    buf[offset + i] = padded.charCodeAt(i);
  }
  buf[offset + digits] = 0;
}

function writeAsciiField(buf: Uint8Array, offset: number, length: number, text: string): void {
  const encoded = Buffer.from(text, "utf8");
  const count = Math.min(length, encoded.length);
  buf.set(encoded.subarray(0, count), offset);
}

function finalizeTarChecksum(header: Uint8Array): void {
  header.fill(0x20, 148, 156);
  let sum = 0;
  for (let i = 0; i < TAR_BLOCK_SIZE; i++) sum += header[i]!;
  const octal = sum.toString(8).padStart(6, "0");
  for (let i = 0; i < 6; i++) header[148 + i] = octal.charCodeAt(i);
  header[154] = 0;
  header[155] = 0x20;
}

function encodePaxRecord(key: string, value: string): Buffer {
  const body = ` ${key}=${value}\n`;
  const bodyBytes = Buffer.byteLength(body, "utf8");
  let totalLen = bodyBytes + String(bodyBytes).length;
  while (String(totalLen).length + bodyBytes !== totalLen) {
    totalLen = String(totalLen).length + bodyBytes;
  }
  return Buffer.from(`${totalLen}${body}`, "utf8");
}

function buildTarHeaders(entry: {
  readonly relPath: string;
  readonly isDirectory: boolean;
  readonly size: number;
  readonly mode: number;
  readonly mtimeSec: number;
}): Uint8Array {
  const normalizedPath = entry.isDirectory && !entry.relPath.endsWith("/") ? `${entry.relPath}/` : entry.relPath;
  const pathBytes = Buffer.from(normalizedPath, "utf8");
  const isAscii = /^[\x20-\x7e]+$/.test(normalizedPath);
  const needsPaxPath = !isAscii || pathBytes.length > 100;
  const needsPaxSize = entry.size > 0o77777777777; // > 8 GiB - 1

  const blocks: Uint8Array[] = [];
  if (needsPaxPath || needsPaxSize) {
    const records: Buffer[] = [];
    if (needsPaxPath) records.push(encodePaxRecord("path", normalizedPath));
    if (needsPaxSize) records.push(encodePaxRecord("size", String(entry.size)));
    const paxPayload = Buffer.concat(records);
    const paxHeader = new Uint8Array(TAR_BLOCK_SIZE);
    writeAsciiField(paxHeader, 0, 100, `PaxHeaders.0/${ posix.basename(normalizedPath.replace(/\/$/, "")) || "entry" }`.slice(0, 99));
    writeOctalField(paxHeader, 100, 8, 0o644);
    writeOctalField(paxHeader, 108, 8, 0);
    writeOctalField(paxHeader, 116, 8, 0);
    writeOctalField(paxHeader, 124, 12, paxPayload.length);
    writeOctalField(paxHeader, 136, 12, entry.mtimeSec);
    paxHeader[156] = "x".charCodeAt(0);
    writeAsciiField(paxHeader, 257, 6, "ustar\0");
    writeAsciiField(paxHeader, 263, 2, "00");
    finalizeTarChecksum(paxHeader);
    blocks.push(paxHeader);

    const paddedPaxLen = Math.ceil(paxPayload.length / TAR_BLOCK_SIZE) * TAR_BLOCK_SIZE;
    const paxDataBlock = new Uint8Array(paddedPaxLen);
    paxDataBlock.set(paxPayload, 0);
    blocks.push(paxDataBlock);
  }

  const header = new Uint8Array(TAR_BLOCK_SIZE);
  const fallbackAsciiName = isAscii && pathBytes.length <= 100
    ? normalizedPath
    : normalizedPath.replace(/[^\x20-\x7e]/g, "_").slice(-99);
  writeAsciiField(header, 0, 100, fallbackAsciiName);
  writeOctalField(header, 100, 8, entry.isDirectory ? 0o755 : (entry.mode & 0o111 ? 0o755 : 0o644));
  writeOctalField(header, 108, 8, 0);
  writeOctalField(header, 116, 8, 0);
  writeOctalField(header, 124, 12, needsPaxSize ? 0 : entry.size);
  writeOctalField(header, 136, 12, entry.mtimeSec);
  header[156] = (entry.isDirectory ? "5" : "0").charCodeAt(0);
  writeAsciiField(header, 257, 6, "ustar\0");
  writeAsciiField(header, 263, 2, "00");
  finalizeTarChecksum(header);
  blocks.push(header);

  if (blocks.length === 1) return blocks[0]!;
  const total = blocks.reduce((acc, b) => acc + b.byteLength, 0);
  const merged = new Uint8Array(total);
  let off = 0;
  for (const b of blocks) {
    merged.set(b, off);
    off += b.byteLength;
  }
  return merged;
}

type CollectedEntry = {
  readonly absPath: string;
  readonly relPath: string;
  readonly isDirectory: boolean;
  readonly size: number;
  readonly mode: number;
  readonly mtimeSec: number;
};

function assertSafeBundleEntryRelPath(relPath: string): void {
  assertInput(
    relPath.length > 0
      && !relPath.startsWith("/")
      && !relPath.includes("\\")
      && !relPath.includes("\0")
      && relPath.split("/").every((seg) => seg.length > 0 && seg !== "." && seg !== ".."),
    `Unsupported or unsafe entry filename "${relPath}" in bundle source.`,
  );
}

async function collectSourceEntries(srcResolved: string, includeMacosMetadata: boolean): Promise<{
  readonly sourceKind: "file" | "directory";
  readonly rootEntryName?: string | undefined;
  readonly entries: ReadonlyArray<CollectedEntry>;
}> {
  const rootStat = await lstat(srcResolved).catch(() => {
    throw new Fault({ code: "INVALID_INPUT", message: `Bundle --src "${srcResolved}" does not exist.`, uncertain: false });
  });
  if (rootStat.isSymbolicLink()) {
    throw new Fault({ code: "INVALID_INPUT", message: "Bundle --src must not be a symbolic link.", uncertain: false });
  }
  if (rootStat.isFile()) {
    const fileName = basename(srcResolved);
    assertSafeBundleEntryRelPath(fileName);
    return {
      sourceKind: "file",
      rootEntryName: fileName,
      entries: [{
        absPath: srcResolved,
        relPath: fileName,
        isDirectory: false,
        size: rootStat.size,
        mode: rootStat.mode,
        mtimeSec: Math.max(0, Math.floor(rootStat.mtimeMs / 1000)),
      }],
    };
  }
  if (!rootStat.isDirectory()) {
    throw new Fault({ code: "INVALID_INPUT", message: "Bundle --src must be a regular file or directory.", uncertain: false });
  }

  const entries: CollectedEntry[] = [];
  const walk = async (absDir: string, relPrefix: string): Promise<void> => {
    const children = (await readdir(absDir)).sort();
    for (const child of children) {
      if (!includeMacosMetadata && isMacosMetadataNoise(child)) continue;
      const childAbs = join(absDir, child);
      const childRel = relPrefix ? `${relPrefix}/${child}` : child;
      assertSafeBundleEntryRelPath(childRel);
      const st = await lstat(childAbs);
      if (st.isSymbolicLink()) {
        throw new Fault({ code: "INVALID_INPUT", message: `Refusing symbolic link inside bundle source: "${childRel}".`, uncertain: false });
      }
      const mtimeSec = Math.max(0, Math.floor(st.mtimeMs / 1000));
      if (st.isDirectory()) {
        entries.push({ absPath: childAbs, relPath: childRel, isDirectory: true, size: 0, mode: st.mode, mtimeSec });
        await walk(childAbs, childRel);
      } else if (st.isFile()) {
        entries.push({ absPath: childAbs, relPath: childRel, isDirectory: false, size: st.size, mode: st.mode, mtimeSec });
      }
    }
  };
  await walk(srcResolved, "");
  return { sourceKind: "directory", entries };
}

class PartStreamSplitter {
  private partIndex = 0;
  private currentHandle: Awaited<ReturnType<typeof open>> | null = null;
  private currentFilename = "";
  private currentTmpPath = "";
  private currentFinalPath = "";
  private currentBytes = 0;
  private currentHash = createHash("sha256");
  private readonly wholeHash = createHash("sha256");
  private totalBytes = 0;
  private readonly finalizedParts: BundlePart[] = [];
  private readonly activeTmps = new Set<string>();
  private readonly committedFinals = new Set<string>();

  constructor(
    private readonly destDir: string,
    private readonly bundleName: string,
    private readonly chunkBytes: number,
    private readonly artifactRelPrefix: string,
    private readonly generationTag: string,
  ) {}

  private formatPartName(idx: number): string {
    const pad = idx < 100 ? String(idx).padStart(2, "0") : String(idx).padStart(4, "0");
    return `${this.bundleName}.${this.generationTag}.tar.part${pad}`;
  }

  private async openNextPart(): Promise<void> {
    if (this.partIndex >= MAX_BUNDLE_PARTS) {
      throw new Fault({
        code: "INVALID_INPUT",
        message: `Bundle exceeds maximum supported shard count (${MAX_BUNDLE_PARTS}). Increase --chunk-mb.`,
        uncertain: false,
      });
    }
    const filename = this.formatPartName(this.partIndex);
    const finalPath = join(this.destDir, filename);
    const existing = await lstat(finalPath).catch(() => null);
    if (existing?.isSymbolicLink()) {
      throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Refusing symlinked bundle part path "${finalPath}".`, uncertain: false });
    }
    const tmpPath = join(this.destDir, `.${filename}.tmp-${process.pid}-${randomUUID().slice(0, 8)}`);
    const handle = await open(tmpPath, "wx", 0o644);
    this.activeTmps.add(tmpPath);
    this.currentHandle = handle;
    this.currentFilename = filename;
    this.currentTmpPath = tmpPath;
    this.currentFinalPath = finalPath;
    this.currentBytes = 0;
    this.currentHash = createHash("sha256");
  }

  private async closeCurrentPart(): Promise<void> {
    if (!this.currentHandle) return;
    const handle = this.currentHandle;
    this.currentHandle = null;
    await handle.sync();
    await handle.close();
    await rename(this.currentTmpPath, this.currentFinalPath);
    this.activeTmps.delete(this.currentTmpPath);
    this.committedFinals.add(this.currentFinalPath);
    this.finalizedParts.push({
      index: this.partIndex,
      filename: this.currentFilename,
      artifactPath: posix.join(this.artifactRelPrefix, this.currentFilename),
      bytes: this.currentBytes,
      sha256: this.currentHash.digest("hex"),
    });
    this.partIndex++;
  }

  async write(chunk: Uint8Array): Promise<void> {
    let offset = 0;
    while (offset < chunk.byteLength) {
      if (!this.currentHandle) {
        await this.openNextPart();
      }
      const spaceLeft = this.chunkBytes - this.currentBytes;
      const sliceLen = Math.min(spaceLeft, chunk.byteLength - offset);
      const slice = chunk.subarray(offset, offset + sliceLen);
      let writtenOff = 0;
      while (writtenOff < slice.byteLength) {
        const res = await this.currentHandle!.write(slice, writtenOff, slice.byteLength - writtenOff);
        if (res.bytesWritten === 0) throw new Error("Zero write progress in bundle part");
        writtenOff += res.bytesWritten;
      }
      this.currentHash.update(slice);
      this.wholeHash.update(slice);
      this.currentBytes += slice.byteLength;
      this.totalBytes += slice.byteLength;
      offset += sliceLen;
      if (this.currentBytes >= this.chunkBytes) {
        await this.closeCurrentPart();
      }
    }
  }

  async finish(): Promise<{ readonly parts: ReadonlyArray<BundlePart>; readonly totalBytes: number; readonly tarSha256: string }> {
    if (this.currentHandle) {
      await this.closeCurrentPart();
    }
    return {
      parts: this.finalizedParts,
      totalBytes: this.totalBytes,
      tarSha256: this.wholeHash.digest("hex"),
    };
  }

  async abortCleanup(): Promise<void> {
    if (this.currentHandle) {
      await this.currentHandle.close().catch(() => undefined);
      this.currentHandle = null;
    }
    for (const tmp of this.activeTmps) {
      await rm(tmp, { force: true }).catch(() => undefined);
    }
    this.activeTmps.clear();
    for (const committed of this.committedFinals) {
      await rm(committed, { force: true }).catch(() => undefined);
    }
    this.committedFinals.clear();
  }
}

function computeArtifactRelPrefix(destDir: string): string {
  const normalized = destDir.replace(/\\/g, "/").replace(/\/+$/, "");
  if (normalized === DEFAULT_ARTIFACTS_DIR) return "artifacts";
  if (normalized.startsWith(`${DEFAULT_ARTIFACTS_DIR}/`)) {
    return `artifacts/${normalized.slice(DEFAULT_ARTIFACTS_DIR.length + 1)}`;
  }
  return "artifacts";
}

export const bundlePush: (input: BundlePushInput) => Effect.Effect<{
  readonly schema: "v1";
  readonly manifestPath: string;
  readonly destDir: string;
  readonly manifest: BundleManifest;
}, Fault> = Effect.fn("artifacts.bundlePush")(function* (input: BundlePushInput) {
  const startedAtMs = yield* Clock.currentTimeMillis;
  return yield* Effect.tryPromise({
    try: async () => {
      process.env.COPYFILE_DISABLE = "1";
      assertInput(input.src.trim().length > 0, "--src is required.");
      const srcResolved = resolve(input.src);
      const { destDir, bundleName } = resolvePushDestination(input, srcResolved);
      const chunkBytes = input.chunkBytes !== undefined
        ? input.chunkBytes
        : (input.chunkMb ?? DEFAULT_BUNDLE_CHUNK_MB) * 1024 * 1024;
      assertInput(
        Number.isInteger(chunkBytes) && chunkBytes >= 4096 && chunkBytes <= 1024 * 1024 * 1024,
        "Bundle chunk size must be between 4096 bytes and 1 GiB.",
      );

      const collected = await collectSourceEntries(srcResolved, Boolean(input.includeMacosMetadata));
      await ensureWritableArtifactsDir(destDir);

      const manifestFilename = `${bundleName}.bundle.json`;
      const manifestFinalPath = join(destDir, manifestFilename);
      const existingManifest = await lstat(manifestFinalPath).catch(() => null);
      if (existingManifest?.isSymbolicLink()) {
        throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Refusing symlinked manifest path "${manifestFinalPath}".`, uncertain: false });
      }

      const artifactPrefix = computeArtifactRelPrefix(destDir);
      const generationTag = `g${startedAtMs.toString(36)}${randomUUID().slice(0, 6)}`;
      const splitter = new PartStreamSplitter(destDir, bundleName, chunkBytes, artifactPrefix, generationTag);
      let payloadBytes = 0;
      const readBuf = new Uint8Array(256 * 1024);
      const zeroBlock = new Uint8Array(TAR_BLOCK_SIZE);

      try {
        for (const entry of collected.entries) {
          const headerBytes = buildTarHeaders(entry);
          await splitter.write(headerBytes);
          if (!entry.isDirectory && entry.size > 0) {
            const fh = await open(entry.absPath, "r");
            let remaining = entry.size;
            try {
              while (remaining > 0) {
                const toRead = Math.min(readBuf.byteLength, remaining);
                const { bytesRead } = await fh.read(readBuf, 0, toRead, null);
                if (bytesRead === 0) {
                  throw new Fault({ code: "LOCAL_FILE_ERROR", message: `File "${entry.relPath}" truncated while bundling.`, uncertain: false });
                }
                await splitter.write(readBuf.subarray(0, bytesRead));
                remaining -= bytesRead;
                payloadBytes += bytesRead;
              }
            } finally {
              await fh.close();
            }
            const remainder = entry.size % TAR_BLOCK_SIZE;
            if (remainder !== 0) {
              await splitter.write(zeroBlock.subarray(0, TAR_BLOCK_SIZE - remainder));
            }
          }
        }
        // Standard POSIX TAR end-of-archive marker: two 512-byte zero blocks
        await splitter.write(zeroBlock);
        await splitter.write(zeroBlock);
        const finished = await splitter.finish();

        const manifest: BundleManifest = {
          schema: "v1",
          name: bundleName,
          format: "ustar",
          compression: "none",
          sourceKind: collected.sourceKind,
          ...(collected.rootEntryName ? { rootEntryName: collected.rootEntryName } : {}),
          chunkBytes,
          totalBytes: finished.totalBytes,
          payloadBytes,
          tarSha256: finished.tarSha256,
          entryCount: collected.entries.length,
          partCount: finished.parts.length,
          createdAt: formatIsoTimestamp(startedAtMs),
          parts: [...finished.parts],
        };

        // Write-Ahead Commit: manifest is written atomically ONLY after all part files are synced and renamed.
        const tmpManifest = join(destDir, `.${manifestFilename}.tmp-${process.pid}-${randomUUID().slice(0, 8)}`);
        const mHandle = await open(tmpManifest, "wx", 0o644);
        try {
          await mHandle.writeFile(`${JSON.stringify(manifest, null, 2)}\n`, "utf8");
          await mHandle.sync();
        } finally {
          await mHandle.close();
        }
        await rename(tmpManifest, manifestFinalPath);

        return {
          schema: "v1" as const,
          manifestPath: manifestFinalPath,
          destDir,
          manifest,
        };
      } catch (err) {
        await splitter.abortCleanup();
        throw err;
      }
    },
    catch: (error) => error instanceof Fault
      ? error
      : new Fault({ code: "BUNDLE_PUSH_ERROR", message: error instanceof Error ? error.message : "Unable to create artifact bundle.", uncertain: false }),
  });
});

function parseOctalField(block: Uint8Array, offset: number, length: number): number {
  let str = "";
  for (let i = 0; i < length; i++) {
    const b = block[offset + i]!;
    if (b === 0 || b === 0x20) {
      if (str.length > 0) break;
      continue;
    }
    str += String.fromCharCode(b);
  }
  if (!str) return 0;
  const val = Number.parseInt(str, 8);
  if (!Number.isFinite(val) || val < 0) {
    throw new Fault({ code: "BUNDLE_CORRUPT", message: `Invalid octal field "${str}" in TAR header.`, uncertain: false });
  }
  return val;
}

function parseNullTerminatedString(block: Uint8Array, offset: number, length: number): string {
  let end = offset;
  const limit = offset + length;
  while (end < limit && block[end] !== 0) end++;
  return Buffer.from(block.subarray(offset, end)).toString("utf8");
}

function verifyTarHeaderChecksum(block: Uint8Array): void {
  const expected = parseOctalField(block, 148, 8);
  let unsignedSum = 0;
  for (let i = 0; i < TAR_BLOCK_SIZE; i++) {
    unsignedSum += (i >= 148 && i < 156) ? 0x20 : block[i]!;
  }
  if (unsignedSum !== expected) {
    throw new Fault({ code: "BUNDLE_CORRUPT", message: "TAR header checksum verification failed.", uncertain: false });
  }
}

function parsePaxRecords(buf: Uint8Array): Record<string, string> {
  const text = Buffer.from(buf).toString("utf8");
  const out: Record<string, string> = {};
  let idx = 0;
  while (idx < text.length) {
    const spaceIdx = text.indexOf(" ", idx);
    if (spaceIdx === -1) break;
    const byteLen = Number.parseInt(text.slice(idx, spaceIdx), 10);
    if (!Number.isFinite(byteLen) || byteLen <= 0) break;
    const recBuf = Buffer.from(text.slice(idx), "utf8").subarray(0, byteLen);
    const recStr = recBuf.toString("utf8");
    const body = recStr.slice(recStr.indexOf(" ") + 1).replace(/\n$/, "");
    const eq = body.indexOf("=");
    if (eq > 0) {
      out[body.slice(0, eq)] = body.slice(eq + 1);
    }
    idx += recStr.length;
  }
  return out;
}

async function resolveSafeExtractPath(destReal: string, rawEntryPath: string): Promise<string> {
  const trimmed = rawEntryPath.replace(/\/+$/, "");
  assertInput(
    trimmed.length > 0 && !rawEntryPath.startsWith("/") && !rawEntryPath.includes("\\") && !rawEntryPath.includes("\0"),
    `Unsafe archive entry path "${rawEntryPath}".`,
  );
  const segments = trimmed.split("/").filter(Boolean);
  assertInput(
    segments.length > 0 && segments.every((s) => s !== "." && s !== ".."),
    `Unsafe archive path traversal in "${rawEntryPath}".`,
  );
  let cur = destReal;
  for (let i = 0; i < segments.length - 1; i++) {
    cur = join(cur, segments[i]!);
    const st = await lstat(cur).catch(() => null);
    if (st) {
      if (st.isSymbolicLink() || !st.isDirectory()) {
        throw new Fault({ code: "BUNDLE_UNSAFE_PATH", message: `Refusing extraction through non-directory or symlink "${cur}".`, uncertain: false });
      }
    } else {
      await mkdir(cur, { mode: 0o755 });
    }
  }
  const target = join(cur, segments[segments.length - 1]!);
  const existing = await lstat(target).catch(() => null);
  if (existing?.isSymbolicLink()) {
    throw new Fault({ code: "BUNDLE_UNSAFE_PATH", message: `Refusing to overwrite symbolic link "${target}".`, uncertain: false });
  }
  return target;
}

class MultiPartByteReader {
  private partIdx = 0;
  private handle: Awaited<ReturnType<typeof open>> | null = null;
  private readonly wholeHash = createHash("sha256");
  public totalBytesRead = 0;

  constructor(private readonly partPaths: ReadonlyArray<string>) {}

  async readExact(length: number): Promise<Uint8Array | null> {
    const out = new Uint8Array(length);
    let filled = 0;
    while (filled < length) {
      if (!this.handle) {
        if (this.partIdx >= this.partPaths.length) {
          if (filled === 0) return null;
          throw new Fault({ code: "BUNDLE_CORRUPT", message: "Unexpected EOF across bundle TAR parts.", uncertain: false });
        }
        this.handle = await open(this.partPaths[this.partIdx]!, "r");
      }
      const { bytesRead } = await this.handle.read(out, filled, length - filled, null);
      if (bytesRead === 0) {
        await this.handle.close();
        this.handle = null;
        this.partIdx++;
        continue;
      }
      filled += bytesRead;
    }
    this.wholeHash.update(out);
    this.totalBytesRead += length;
    return out;
  }

  async streamToFileAndPad(targetPath: string, fileSize: number, mode: number): Promise<void> {
    const fileMode = mode & 0o111 ? 0o755 : 0o644;
    const tmpTarget = join(dirname(targetPath), `.extract-${process.pid}-${randomUUID().slice(0, 10)}`);
    const outHandle = await open(tmpTarget, "wx", fileMode);
    let remaining = fileSize;
    const buf = new Uint8Array(256 * 1024);
    try {
      while (remaining > 0) {
        const chunkLen = Math.min(buf.byteLength, remaining);
        const slice = await this.readExact(chunkLen);
        if (!slice) throw new Fault({ code: "BUNDLE_CORRUPT", message: "Unexpected EOF while extracting bundled file.", uncertain: false });
        let off = 0;
        while (off < slice.byteLength) {
          const w = await outHandle.write(slice, off, slice.byteLength - off);
          if (w.bytesWritten === 0) throw new Error("Zero write progress while extracting");
          off += w.bytesWritten;
        }
        remaining -= chunkLen;
      }
      await outHandle.sync();
    } catch (err) {
      await outHandle.close().catch(() => undefined);
      await rm(tmpTarget, { force: true }).catch(() => undefined);
      throw err;
    }
    await outHandle.close();
    await chmod(tmpTarget, fileMode).catch(() => undefined);
    await rename(tmpTarget, targetPath);
    const rem = fileSize % TAR_BLOCK_SIZE;
    if (rem !== 0) {
      const pad = await this.readExact(TAR_BLOCK_SIZE - rem);
      if (!pad) throw new Fault({ code: "BUNDLE_CORRUPT", message: "Missing TAR block padding.", uncertain: false });
    }
  }

  async close(): Promise<void> {
    if (this.handle) {
      await this.handle.close().catch(() => undefined);
      this.handle = null;
    }
  }

  async drainRemainingAndClose(): Promise<string> {
    try {
      while (true) {
        const blk = await this.readExact(TAR_BLOCK_SIZE);
        if (!blk) break;
      }
      return this.wholeHash.digest("hex");
    } finally {
      await this.close();
    }
  }
}

async function preverifyConcatenatedTarParts(
  partPaths: ReadonlyArray<string>,
  expectedTotalBytes: number,
  expectedTarSha256: string,
): Promise<void> {
  const wholeHash = createHash("sha256");
  let totalBytes = 0;
  const buf = new Uint8Array(256 * 1024);
  for (const partPath of partPaths) {
    const fh = await open(partPath, "r");
    try {
      while (true) {
        const { bytesRead } = await fh.read(buf, 0, buf.byteLength, null);
        if (bytesRead === 0) break;
        wholeHash.update(buf.subarray(0, bytesRead));
        totalBytes += bytesRead;
      }
    } finally {
      await fh.close();
    }
  }
  if (totalBytes !== expectedTotalBytes) {
    throw new Fault({
      code: "ARTIFACT_TRUNCATED",
      message: `Concatenated TAR byte count (${totalBytes}) does not match manifest totalBytes (${expectedTotalBytes}).`,
      uncertain: false,
    });
  }
  const digest = wholeHash.digest("hex");
  if (digest !== expectedTarSha256.toLowerCase()) {
    throw new Fault({
      code: "CHECKSUM_MISMATCH",
      message: `Concatenated TAR SHA-256 (${digest}) does not match manifest tarSha256 (${expectedTarSha256}).`,
      uncertain: false,
    });
  }
}

async function extractConcatenatedTarParts(
  partPaths: ReadonlyArray<string>,
  destDir: string,
  expectedTotalBytes: number,
  expectedTarSha256: string,
): Promise<number> {
  await preverifyConcatenatedTarParts(partPaths, expectedTotalBytes, expectedTarSha256);
  await mkdir(destDir, { recursive: true, mode: 0o755 });
  const destSt = await lstat(destDir);
  if (destSt.isSymbolicLink() || !destSt.isDirectory()) {
    throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Extraction destination "${destDir}" must be a real directory (not a symlink).`, uncertain: false });
  }
  const destReal = await realpath(destDir);
  const reader = new MultiPartByteReader(partPaths);
  let extractedEntries = 0;
  let pendingPax: Record<string, string> = {};
  let pendingLongName: string | undefined;

  try {
    while (true) {
      const header = await reader.readExact(TAR_BLOCK_SIZE);
      if (!header) break;
      if (header.every((b) => b === 0)) {
        continue;
      }
      verifyTarHeaderChecksum(header);
      const typeFlag = header[156] === 0 ? "0" : String.fromCharCode(header[156]!);
      const prefix = parseNullTerminatedString(header, 345, 155);
      const baseName = parseNullTerminatedString(header, 0, 100);
      let entryPath = pendingLongName ?? pendingPax.path ?? (prefix ? `${prefix}/${baseName}` : baseName);
      const size = pendingPax.size !== undefined ? Number(pendingPax.size) : parseOctalField(header, 124, 12);
      const mode = parseOctalField(header, 100, 8);

      if (typeFlag === "x" || typeFlag === "g") {
        if (!Number.isInteger(size) || size < 0 || size > MAX_TAR_METADATA_BYTES) {
          throw new Fault({ code: "BUNDLE_CORRUPT", message: `Oversized or invalid PAX header (${size} bytes).`, uncertain: false });
        }
        const padded = Math.ceil(size / TAR_BLOCK_SIZE) * TAR_BLOCK_SIZE;
        const paxBytes = padded > 0 ? await reader.readExact(padded) : new Uint8Array(0);
        if (!paxBytes) throw new Fault({ code: "BUNDLE_CORRUPT", message: "Truncated PAX extended header.", uncertain: false });
        const parsed = parsePaxRecords(paxBytes.subarray(0, size));
        if (typeFlag === "x") pendingPax = { ...pendingPax, ...parsed };
        continue;
      }
      if (typeFlag === "L") {
        if (!Number.isInteger(size) || size < 0 || size > MAX_TAR_METADATA_BYTES) {
          throw new Fault({ code: "BUNDLE_CORRUPT", message: `Oversized or invalid GNU LongLink header (${size} bytes).`, uncertain: false });
        }
        const padded = Math.ceil(size / TAR_BLOCK_SIZE) * TAR_BLOCK_SIZE;
        const nameBytes = padded > 0 ? await reader.readExact(padded) : new Uint8Array(0);
        if (!nameBytes) throw new Fault({ code: "BUNDLE_CORRUPT", message: "Truncated GNU LongLink header.", uncertain: false });
        pendingLongName = parseNullTerminatedString(nameBytes, 0, size);
        continue;
      }

      pendingPax = {};
      pendingLongName = undefined;

      if (typeFlag === "5") {
        const dirTarget = await resolveSafeExtractPath(destReal, entryPath);
        await mkdir(dirTarget, { recursive: true, mode: 0o755 });
        extractedEntries++;
      } else if (typeFlag === "0") {
        const fileTarget = await resolveSafeExtractPath(destReal, entryPath);
        await reader.streamToFileAndPad(fileTarget, size, mode);
        extractedEntries++;
      } else {
        throw new Fault({
          code: "BUNDLE_UNSAFE_ENTRY",
          message: `Unsupported or unsafe TAR entry type "${typeFlag}" for "${entryPath}" (links and special files are forbidden).`,
          uncertain: false,
        });
      }
    }

    const actualTarSha = await reader.drainRemainingAndClose();
    if (reader.totalBytesRead !== expectedTotalBytes) {
      throw new Fault({
        code: "ARTIFACT_TRUNCATED",
        message: `Concatenated TAR byte count (${reader.totalBytesRead}) does not match manifest totalBytes (${expectedTotalBytes}).`,
        uncertain: false,
      });
    }
    if (actualTarSha !== expectedTarSha256.toLowerCase()) {
      throw new Fault({
        code: "CHECKSUM_MISMATCH",
        message: `Concatenated TAR SHA-256 (${actualTarSha}) does not match manifest tarSha256 (${expectedTarSha256}).`,
        uncertain: false,
      });
    }
    return extractedEntries;
  } catch (err) {
    await reader.close();
    throw err;
  }
}

function isTransientDownloadFault(error: Fault): boolean {
  if (error.code === "ARTIFACT_NETWORK_ERROR" || error.code === "DOWNLOAD_TIMEOUT" || error.code === "ARTIFACT_TRUNCATED") {
    return true;
  }
  if (error.code === "ARTIFACT_HTTP_ERROR" && error.status !== undefined && (error.status === 429 || error.status >= 500)) {
    return true;
  }
  return false;
}

function downloadWithTransientRetry(
  agentId: string,
  artifactPath: string,
  outputPath: string,
  options: { readonly maxBytes: number; readonly timeoutSeconds: number; readonly expectedSha256?: string | undefined; readonly retries: number },
): Effect.Effect<{ readonly bytes: number; readonly sha256: string }, Fault, CursorApi | ArtifactDownloader> {
  return Effect.gen(function* () {
    for (let attempt = 0; ; attempt++) {
      yield* Effect.promise(() => rm(outputPath, { force: true }).catch(() => undefined));
      const res = yield* Effect.result(
        downloadArtifact(agentId, artifactPath, outputPath, {
          maxBytes: options.maxBytes,
          timeoutSeconds: options.timeoutSeconds,
          expectedSha256: options.expectedSha256,
        }),
      );
      if (res._tag === "Success") {
        return { bytes: res.success.bytes, sha256: res.success.sha256 };
      }
      const err = res.failure;
      yield* Effect.promise(() => rm(outputPath, { force: true }).catch(() => undefined));
      if (attempt >= options.retries || !isTransientDownloadFault(err)) {
        return yield* Effect.fail(err);
      }
      yield* Effect.sleep(500 * 3 ** attempt);
    }
  });
}

export const bundlePull: (input: BundlePullInput) => Effect.Effect<{
  readonly schema: "v1";
  readonly agentId: string;
  readonly name: string;
  readonly destDir: string;
  readonly partCount: number;
  readonly extractedEntries: number;
  readonly totalBytes: number;
  readonly payloadBytes: number;
  readonly tarSha256: string;
}, Fault, CursorApi | ArtifactDownloader> = Effect.fn("artifacts.bundlePull")(function* (input: BundlePullInput) {
    const validated = yield* validate(() => {
      validateAgentId(input.agentId);
      const bundleName = validateBundleName(input.name.trim());
      assertInput(input.dest.trim().length > 0, "--dest is required.");
      const destDir = resolve(input.dest);
      const maxBytes = input.maxBytes ?? DEFAULT_BUNDLE_PULL_MAX_BYTES;
      const timeoutSeconds = input.timeoutSeconds ?? DEFAULT_BUNDLE_PULL_TIMEOUT_SECONDS;
      const concurrency = input.concurrency ?? DEFAULT_BUNDLE_PULL_CONCURRENCY;
      const retries = input.retries ?? DEFAULT_BUNDLE_PULL_RETRIES;
      assertInput(Number.isInteger(maxBytes) && maxBytes >= 1024 && maxBytes <= MAX_ARTIFACT_DOWNLOAD_BYTES, `--max-bytes must be between 1024 and ${MAX_ARTIFACT_DOWNLOAD_BYTES}.`);
      assertInput(Number.isInteger(timeoutSeconds) && timeoutSeconds >= 1 && timeoutSeconds <= 3600, "--timeout must be between 1 and 3600 seconds.");
      assertInput(Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 8, "--concurrency must be between 1 and 8.");
      assertInput(Number.isInteger(retries) && retries >= 0 && retries <= 5, "--retries must be between 0 and 5.");
      const rawPrefix = (input.artifactPrefix ?? "artifacts").trim().replace(/^\/+|\/+$/g, "");
      assertInput(rawPrefix.length > 0 && !rawPrefix.includes(".."), "Invalid --artifact-prefix.");
      return { bundleName, destDir, maxBytes, timeoutSeconds, concurrency, retries, artifactPrefix: rawPrefix };
    });

    yield* Effect.tryPromise({
      try: async () => {
        await mkdir(validated.destDir, { recursive: true, mode: 0o755 });
        const st = await lstat(validated.destDir);
        if (st.isSymbolicLink() || !st.isDirectory()) {
          throw new Fault({ code: "LOCAL_FILE_ERROR", message: `Bundle --dest "${validated.destDir}" must be a real directory (not a symlink).`, uncertain: false });
        }
      },
      catch: (e) => e instanceof Fault ? e : new Fault({ code: "LOCAL_FILE_ERROR", message: `Unable to prepare destination "${validated.destDir}".`, uncertain: false }),
    });

    const stagingDir = join(validated.destDir, `.dl-${validated.bundleName}-${randomUUID().slice(0, 12)}`);
    yield* Effect.tryPromise({
      try: () => mkdir(stagingDir, { mode: 0o700 }),
      catch: () => new Fault({ code: "LOCAL_FILE_ERROR", message: "Unable to create temporary bundle staging directory.", uncertain: false }),
    });

    const workflow = Effect.gen(function* () {
      const manifestArtifactPath = posix.join(validated.artifactPrefix, `${validated.bundleName}.bundle.json`);
      const manifestStagePath = join(stagingDir, "manifest.json");
      yield* downloadWithTransientRetry(input.agentId, manifestArtifactPath, manifestStagePath, {
        maxBytes: 16 * 1024 * 1024,
        timeoutSeconds: Math.min(validated.timeoutSeconds, 120),
        retries: validated.retries,
      });

      const manifest = yield* Effect.tryPromise({
        try: async () => {
          const rawText = await Bun.file(manifestStagePath).text();
          return Schema.decodeUnknownSync(BundleManifestSchema)(JSON.parse(rawText));
        },
        catch: () => new Fault({ code: "BUNDLE_CORRUPT", message: "Downloaded bundle manifest is invalid or incompatible.", uncertain: false }),
      });

      yield* validate(() => {
        assertInput(manifest.name === validated.bundleName, `Bundle manifest name "${manifest.name}" does not match requested "${validated.bundleName}".`);
        assertInput(manifest.parts.length === manifest.partCount && manifest.partCount >= 1 && manifest.partCount <= MAX_BUNDLE_PARTS, "Invalid bundle partCount in manifest.");
        assertInput(/^[a-fA-F0-9]{64}$/.test(manifest.tarSha256), "Invalid tarSha256 in bundle manifest.");
        let sumBytes = 0;
        const seenFilenames = new Set<string>();
        for (let i = 0; i < manifest.parts.length; i++) {
          const p = manifest.parts[i]!;
          assertInput(p.index === i, `Bundle parts out of order at index ${i}.`);
          assertInput(PART_FILENAME_RE.test(p.filename) && !p.filename.includes(".."), `Unsafe part filename "${p.filename}" in bundle manifest.`);
          assertInput(!seenFilenames.has(p.filename), `Duplicate part filename "${p.filename}" in bundle manifest.`);
          seenFilenames.add(p.filename);
          assertInput(p.artifactPath.startsWith("artifacts/") && !p.artifactPath.includes(".."), `Unsafe part artifactPath "${p.artifactPath}" in bundle manifest.`);
          assertInput(Number.isInteger(p.bytes) && p.bytes > 0 && p.bytes <= validated.maxBytes, `Part "${p.filename}" size (${p.bytes}) exceeds --max-bytes (${validated.maxBytes}).`);
          assertInput(/^[a-fA-F0-9]{64}$/.test(p.sha256), `Invalid SHA-256 on part "${p.filename}".`);
          sumBytes += p.bytes;
        }
        assertInput(sumBytes === manifest.totalBytes, `Sum of bundle part bytes (${sumBytes}) does not match totalBytes (${manifest.totalBytes}).`);
      });

      const stagedParts = yield* Effect.forEach(
        manifest.parts,
        (part) => Effect.gen(function* () {
          const outFile = join(stagingDir, `part-${String(part.index).padStart(4, "0")}.tar`);
          const dl = yield* downloadWithTransientRetry(input.agentId, part.artifactPath, outFile, {
            maxBytes: validated.maxBytes,
            timeoutSeconds: validated.timeoutSeconds,
            expectedSha256: part.sha256,
            retries: validated.retries,
          });
          if (dl.bytes !== part.bytes) {
            return yield* Effect.fail(new Fault({
              code: "ARTIFACT_TRUNCATED",
              message: `Part "${part.filename}" byte length (${dl.bytes}) did not match expected (${part.bytes}).`,
              uncertain: false,
            }));
          }
          return outFile;
        }),
        { concurrency: validated.concurrency },
      );

      const extractedEntries = yield* Effect.tryPromise({
        try: () => extractConcatenatedTarParts(stagedParts, validated.destDir, manifest.totalBytes, manifest.tarSha256),
        catch: (e) => e instanceof Fault ? e : new Fault({ code: "BUNDLE_EXTRACT_ERROR", message: e instanceof Error ? e.message : "Failed to extract bundle parts.", uncertain: false }),
      });

      return {
        schema: "v1" as const,
        agentId: input.agentId,
        name: validated.bundleName,
        destDir: validated.destDir,
        partCount: manifest.partCount,
        extractedEntries,
        totalBytes: manifest.totalBytes,
        payloadBytes: manifest.payloadBytes,
        tarSha256: manifest.tarSha256.toLowerCase(),
      };
    });

    return yield* workflow.pipe(
      Effect.ensuring(
        Effect.promise(() => rm(stagingDir, { recursive: true, force: true }).catch(() => undefined)),
      ),
    );
});
