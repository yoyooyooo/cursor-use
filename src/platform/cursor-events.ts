import { Clock, Effect, Stream } from "effect";
import { Sse } from "effect/encoding";
import { Fault } from "../kernel/errors.ts";
import {
  type ClientOptions,
  cursorRequestTimeoutFault,
  executeScopedCursorRequest,
  httpResponseFailure,
  readBoundedResponseText,
  transportFailure,
} from "./http-boundary.ts";

export type WireEvent = {
  event: string;
  id?: string | undefined;
  data: Record<string, unknown>;
  retentionSeconds?: number | undefined;
};

const MAX_SSE_EVENT_BYTES = 1024 * 1024;
const MAX_SSE_CHUNK_BYTES = 8 * 1024 * 1024;
const MAX_SSE_CONNECTION_BYTES = 64 * 1024 * 1024;

export function cursorEvents(
  options: ClientOptions,
  path: string,
  lastEventId?: string,
): Stream.Stream<WireEvent, Fault> {
  const timeoutMs = options.timeoutMs ?? 3_600_000;
  return Stream.unwrap(
    Effect.gen(function* () {
      const response = yield* executeScopedCursorRequest(
        { ...options, timeoutMs },
        "GET",
        path,
        undefined,
        lastEventId,
        "text/event-stream",
      );
      if (response.status < 200 || response.status >= 300) {
        const text = yield* readBoundedResponseText(response, 64 * 1024, false, "GET", options.apiKey).pipe(
          Effect.timeoutOrElse({
            duration: Math.min(timeoutMs, 30_000),
            orElse: () => Effect.fail(cursorRequestTimeoutFault("GET")),
          }),
        );
        const nowMs = yield* Clock.currentTimeMillis;
        return yield* Effect.fail(httpResponseFailure(response, "GET", path, text, options.apiKey, nowMs));
      }
      const contentType = response.headers["content-type"]?.toLowerCase() ?? "";
      if (!contentType.startsWith("text/event-stream")) {
        return yield* Effect.fail(
          new Fault({ code: "PROVIDER_CONTRACT", message: "Expected an SSE response body." }),
        );
      }
      const retention = Number(response.headers["x-cursor-stream-retention-seconds"]);
      const retentionSeconds = Number.isFinite(retention) && retention > 0 ? retention : undefined;

      return Stream.suspend(() => {
        let receivedBytes = 0;
        const pending: Array<Sse.AnyEvent> = [];
        const parser = Sse.makeParser((ev) => pending.push(ev), { maxEventSize: MAX_SSE_EVENT_BYTES });

        return response.stream.pipe(
          Stream.mapError((err) => transportFailure(err, "GET", options.apiKey)),
          Stream.mapEffect((chunk) => {
            receivedBytes += chunk.byteLength;
            if (receivedBytes > MAX_SSE_CONNECTION_BYTES || chunk.byteLength > MAX_SSE_CHUNK_BYTES) {
              return Effect.fail(
                new Fault({
                  code: "STREAM_TOO_LARGE",
                  message: "SSE connection exceeded its bounded byte budget.",
                }),
              );
            }
            return Effect.succeed(chunk);
          }),
          Stream.decodeText(),
          Stream.mapEffect((text) =>
            Effect.try({
              try: () => {
                pending.length = 0;
                const parseErr = parser.feed(text);
                if (parseErr) {
                  throw new Fault({ code: "STREAM_TOO_LARGE", message: "SSE event exceeded 1 MiB." });
                }
                const decoded: Array<WireEvent> = [];
                for (const event of pending) {
                  if (event._tag !== "Event") continue;
                  if (Buffer.byteLength(event.data, "utf8") > MAX_SSE_EVENT_BYTES) {
                    throw new Fault({ code: "STREAM_TOO_LARGE", message: "SSE event exceeded 1 MiB." });
                  }
                  const data: unknown = JSON.parse(event.data);
                  if (!data || typeof data !== "object" || Array.isArray(data)) {
                    throw new Fault({ code: "PROVIDER_CONTRACT", message: "SSE payload must be a JSON object." });
                  }
                  decoded.push({
                    event: event.event,
                    id: event.id,
                    data: data as Record<string, unknown>,
                    retentionSeconds,
                  });
                }
                return decoded;
              },
              catch: (error) =>
                error instanceof Fault
                  ? error
                  : new Fault({ code: "PROVIDER_CONTRACT", message: "Cursor emitted malformed SSE JSON." }),
            }),
          ),
          Stream.flatMap((events) => Stream.fromIterable(events)),
        );
      });
    }),
  );
}
