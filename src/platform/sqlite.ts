import { Database } from "bun:sqlite";
import { chmodSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { Context, Effect, Layer, Schedule, Scope, Semaphore, SynchronizedRef } from "effect";
import { resolveNowMillis } from "../kernel/clock.ts";
import { loadCursorUseEnv, readCursorUseEnvSync } from "./env-config.ts";
import { Fault } from "../kernel/errors.ts";

const STATE_DB_BRAND = Symbol.for("cursor-use/StateDbInstance");

export interface StateDbService {
  readonly [STATE_DB_BRAND]: true;
  readonly stateDir?: string | undefined;
  readonly databasePath: string;
  readonly isMemory: boolean;
  readonly using: <A>(
    errorMessage: string,
    schemaKey: string,
    ensureSchema: (db: Database) => void,
    body: (db: Database) => A,
  ) => Effect.Effect<A, Fault>;
  readonly usingAt: <A>(
    errorMessage: string,
    schemaKey: string,
    ensureSchema: (db: Database) => void,
    explicitNowMs: number | undefined,
    body: (db: Database, nowMs: number) => A,
  ) => Effect.Effect<A, Fault>;
  readonly writeTx: <A>(
    errorMessage: string,
    schemaKey: string,
    ensureSchema: (db: Database) => void,
    body: (db: Database) => A,
  ) => Effect.Effect<A, Fault>;
}

export class StateDb extends Context.Service<StateDb, StateDbService>()("cursor-use/StateDb") {}

export function isStateDb(value: unknown): value is StateDbService {
  return typeof value === "object" && value !== null && STATE_DB_BRAND in value;
}

export function resolveDefaultStateDir(explicit?: string | undefined): string {
  const trimmed = explicit?.trim();
  if (trimmed) return trimmed;
  return readCursorUseEnvSync().stateDir;
}

export function toSqliteFault(error: unknown, message: string): Fault {
  if (error instanceof Fault) return error;
  const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "UNKNOWN";
  return new Fault({
    code: code.startsWith("SQLITE_BUSY") || code === "SQLITE_LOCKED" ? "LOCAL_STORE_BUSY" : "LOCAL_STORE_ERROR",
    message,
    uncertain: false,
    details: { storageCode: code },
  });
}

const busyRetryPolicy = {
  times: 6,
  while: (error: Fault) => error.code === "LOCAL_STORE_BUSY",
  schedule: Schedule.spaced("50 millis"),
};

function openConfiguredFileDatabase(directory: string, databasePath: string): Database {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const db = new Database(databasePath, { create: true });
  try {
    chmodSync(databasePath, 0o600);
    db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;");
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

/**
 * Short-lived per-operation file gate with intra-process Semaphore serialization and cross-process WAL busy retry.
 * Safe for direct `make*Store(directory)` callers that execute outside a long-lived Layer Scope.
 */
export function makeDirectoryStateDb(directory: string = resolveDefaultStateDir()): StateDbService {
  const databasePath = join(directory, "state.sqlite");
  const writeGate = Semaphore.makeUnsafe(1);

  const usingAt = <A>(
    errorMessage: string,
    _schemaKey: string,
    ensureSchema: (db: Database) => void,
    explicitNowMs: number | undefined,
    body: (db: Database, nowMs: number) => A,
  ): Effect.Effect<A, Fault> =>
    writeGate.withPermits(1)(
      Effect.acquireUseRelease(
        Effect.try({
          try: () => {
            const db = openConfiguredFileDatabase(directory, databasePath);
            try {
              ensureSchema(db);
              return db;
            } catch (error) {
              db.close();
              throw error;
            }
          },
          catch: (error) => toSqliteFault(error, errorMessage),
        }),
        (db) =>
          Effect.flatMap(resolveNowMillis(explicitNowMs), (nowMs) =>
            Effect.try({ try: () => body(db, nowMs), catch: (error) => toSqliteFault(error, errorMessage) }),
          ),
        (db) => Effect.sync(() => db.close()),
      ),
    ).pipe(Effect.retry(busyRetryPolicy));

  const using = <A>(
    errorMessage: string,
    schemaKey: string,
    ensureSchema: (db: Database) => void,
    body: (db: Database) => A,
  ): Effect.Effect<A, Fault> => usingAt(errorMessage, schemaKey, ensureSchema, undefined, (db) => body(db));

  return {
    [STATE_DB_BRAND]: true,
    stateDir: directory,
    databasePath,
    isMemory: false,
    using,
    usingAt,
    writeTx: (errorMessage, schemaKey, ensureSchema, body) =>
      using(errorMessage, schemaKey, ensureSchema, (db) => db.transaction(() => body(db)).immediate()),
  };
}

export function resolveStateDbTarget(target?: string | StateDbService | undefined): StateDbService {
  if (isStateDb(target)) return target;
  return makeDirectoryStateDb(resolveDefaultStateDir(target));
}

function makeManagedHandleStateDb(params: {
  readonly stateDir?: string | undefined;
  readonly databasePath: string;
  readonly isMemory: boolean;
  readonly acquireConnection: Effect.Effect<Database, Fault>;
}): Effect.Effect<StateDbService> {
  return Effect.gen(function* () {
    const gate = yield* Semaphore.make(1);
    const migratedSchemas = new Set<string>();

    const usingAt = <A>(
      errorMessage: string,
      schemaKey: string,
      ensureSchema: (db: Database) => void,
      explicitNowMs: number | undefined,
      body: (db: Database, nowMs: number) => A,
    ): Effect.Effect<A, Fault> =>
      gate.withPermits(1)(
        Effect.gen(function* () {
          const db = yield* params.acquireConnection.pipe(
            Effect.mapError((err) => toSqliteFault(err, errorMessage)),
          );
          const nowMs = yield* resolveNowMillis(explicitNowMs);
          return yield* Effect.try({
            try: () => {
              if (!migratedSchemas.has(schemaKey)) {
                ensureSchema(db);
                migratedSchemas.add(schemaKey);
              }
              return body(db, nowMs);
            },
            catch: (error) => toSqliteFault(error, errorMessage),
          });
        }),
      ).pipe(Effect.retry(busyRetryPolicy));

    const using = <A>(
      errorMessage: string,
      schemaKey: string,
      ensureSchema: (db: Database) => void,
      body: (db: Database) => A,
    ): Effect.Effect<A, Fault> => usingAt(errorMessage, schemaKey, ensureSchema, undefined, (db) => body(db));

    return {
      [STATE_DB_BRAND]: true as const,
      stateDir: params.stateDir,
      databasePath: params.databasePath,
      isMemory: params.isMemory,
      using,
      usingAt,
      writeTx: (errorMessage, schemaKey, ensureSchema, body) =>
        using(errorMessage, schemaKey, ensureSchema, (db) => db.transaction(() => body(db)).immediate()),
    };
  });
}

/**
 * Scoped file-backed StateDb Layer. Lazily opens `state.sqlite` on first store access so offline commands
 * (`--help`, `--version`, `--dry-run`) perform zero disk I/O, and closes deterministically on Scope exit.
 */
export function makeScopedFileStateDbLayer(
  explicitDirectory?: string | undefined,
  options?: { readonly onClose?: (() => void) | undefined },
): Layer.Layer<StateDb> {
  return Layer.effect(
    StateDb,
    Effect.gen(function* () {
      const layerScope = yield* Effect.scope;
      const envCfg = yield* loadCursorUseEnv;
      const effectiveDir = explicitDirectory?.trim() || envCfg.stateDir;
      const effectiveDbPath = join(effectiveDir, "state.sqlite");
      const handleRef = yield* SynchronizedRef.make<Database | undefined>(undefined);

      const acquireConnection: Effect.Effect<Database, Fault> = SynchronizedRef.modifyEffect(handleRef, (current) => {
        if (current) {
          return Effect.succeed([current, current] as const);
        }
        return Effect.gen(function* () {
          const db = yield* Effect.try({
            try: () => openConfiguredFileDatabase(effectiveDir, effectiveDbPath),
            catch: (err) => toSqliteFault(err, "Unable to initialize cursor-use SQLite state database."),
          });
          yield* Scope.addFinalizer(
            layerScope,
            Effect.sync(() => {
              try {
                db.close();
              } finally {
                options?.onClose?.();
              }
            }),
          );
          return [db, db] as const;
        });
      });

      return yield* makeManagedHandleStateDb({
        stateDir: effectiveDir,
        databasePath: effectiveDbPath,
        isMemory: false,
        acquireConnection,
      });
    }),
  );
}

/**
 * Pure in-memory `:memory:` StateDb Test Layer. Zero filesystem side effects; closes handle when Scope exits.
 */
export function makeMemoryStateDbLayer(options?: {
  readonly onClose?: (() => void) | undefined;
}): Layer.Layer<StateDb> {
  return Layer.effect(
    StateDb,
    Effect.gen(function* () {
      const db = yield* Effect.acquireRelease(
        Effect.sync(() => {
          const mem = new Database(":memory:");
          mem.exec("PRAGMA foreign_keys = ON;");
          return mem;
        }),
        (mem) =>
          Effect.sync(() => {
            try {
              mem.close();
            } finally {
              options?.onClose?.();
            }
          }),
      );
      return yield* makeManagedHandleStateDb({
        stateDir: undefined,
        databasePath: ":memory:",
        isMemory: true,
        acquireConnection: Effect.succeed(db),
      });
    }),
  );
}

export const StateDbLive: Layer.Layer<StateDb> = makeScopedFileStateDbLayer();
