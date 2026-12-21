import { randomBytes, randomInt as nodeRandomInt, randomUUID } from "node:crypto";
import { Context, Effect, Layer, Option, SynchronizedRef } from "effect";

export interface IdGenService {
  readonly nextUuid: Effect.Effect<string>;
  readonly randomHex: (byteLength: number) => Effect.Effect<string>;
  readonly randomInt: (maxExclusive: number) => Effect.Effect<number>;
}

export class IdGen extends Context.Service<IdGen, IdGenService>()("cursor-use/IdGen") {}

export const liveIdGenService: IdGenService = {
  nextUuid: Effect.sync(() => randomUUID()),
  randomHex: (byteLength) => Effect.sync(() => randomBytes(Math.max(1, byteLength)).toString("hex")),
  randomInt: (maxExclusive) => Effect.sync(() => nodeRandomInt(Math.max(1, maxExclusive))),
};

export const IdGenLive: Layer.Layer<IdGen> = Layer.succeed(IdGen, liveIdGenService);

export function makeDeterministicIdGenLayer(seedPrefix = "00000000"): Layer.Layer<IdGen> {
  const cleanHex = seedPrefix.replace(/[^0-9a-f]/gi, "").padEnd(8, "0").slice(0, 8).toLowerCase();
  return Layer.effect(
    IdGen,
    Effect.gen(function* () {
      const seqRef = yield* SynchronizedRef.make(0);
      const nextSeq = SynchronizedRef.modify(seqRef, (n) => {
        const next = n + 1;
        return [next, next] as const;
      });
      return {
        nextUuid: Effect.map(nextSeq, (seq) => {
          const tail = seq.toString(16).padStart(12, "0").slice(-12);
          return `${cleanHex}-0000-4000-8000-${tail}`;
        }),
        randomHex: (byteLength) =>
          Effect.map(nextSeq, (seq) => {
            const hexLen = Math.max(2, byteLength * 2);
            const unit = `${cleanHex}${seq.toString(16).padStart(8, "0")}`;
            return unit.repeat(Math.ceil(hexLen / unit.length)).slice(0, hexLen);
          }),
        randomInt: (maxExclusive) =>
          Effect.map(nextSeq, (seq) => (maxExclusive <= 1 ? 0 : (seq - 1) % maxExclusive)),
      };
    }),
  );
}

export const resolveIdGen: Effect.Effect<IdGenService> = Effect.map(
  Effect.serviceOption(IdGen),
  (opt) => (Option.isSome(opt) ? opt.value : liveIdGenService),
);
