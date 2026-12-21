import { Effect, Schema } from "effect";
import { Fault } from "./errors.ts";

const OpenRecord = Schema.Record(Schema.String, Schema.Unknown);
const OpenStruct = <Fields extends Schema.Struct.Fields>(fields: Fields) =>
  Schema.StructWithRest(Schema.Struct(fields), [OpenRecord]);

export const Me = OpenStruct({
  userId: Schema.Union([Schema.String, Schema.Number]),
  apiKeyName: Schema.optional(Schema.String),
});

export const Agent = OpenStruct({
  id: Schema.String,
  name: Schema.optional(Schema.String),
  status: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  latestRunId: Schema.optional(Schema.String),
  workOnCurrentBranch: Schema.optional(Schema.Boolean),
  autoCreatePR: Schema.optional(Schema.Boolean),
  skipReviewerRequest: Schema.optional(Schema.Boolean),
  createdAt: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
  repos: Schema.optional(Schema.Array(OpenStruct({
    url: Schema.String,
    startingRef: Schema.optional(Schema.String),
    prUrl: Schema.optional(Schema.String),
  }))),
  env: Schema.optional(OpenStruct({
    type: Schema.String,
    id: Schema.optional(Schema.String),
    name: Schema.optional(Schema.String),
  })),
});

export const GitBranch = OpenStruct({
  repoUrl: Schema.String,
  branch: Schema.optional(Schema.String),
  prUrl: Schema.optional(Schema.String),
});

export const Run = OpenStruct({
  id: Schema.String,
  agentId: Schema.String,
  status: Schema.String,
  durationMs: Schema.optional(Schema.Number),
  createdAt: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
  result: Schema.optional(Schema.NullOr(Schema.String)),
  git: Schema.optional(OpenStruct({
    branches: Schema.optional(Schema.Array(GitBranch)),
  })),
});

export const CreatedAgent = OpenStruct({ agent: Agent, run: Run });
export const CreatedRun = OpenStruct({ run: Run });
export const SteeredRun = OpenStruct({
  delivery: Schema.Literals(["steered", "queued"]),
  runId: Schema.optional(Schema.String),
});
export const AgentLifecycle = OpenStruct({ id: Schema.String });
export const AgentPage = OpenStruct({
  items: Schema.Array(Agent),
  nextCursor: Schema.optional(Schema.String),
});
export const RunPage = OpenStruct({
  items: Schema.Array(Run),
  nextCursor: Schema.optional(Schema.String),
});
export const ModelParam = OpenStruct({ id: Schema.String, value: Schema.String });
export const ModelVariant = OpenStruct({
  params: Schema.Array(ModelParam),
  displayName: Schema.optional(Schema.String),
  isDefault: Schema.optional(Schema.Boolean),
  isMaxMode: Schema.optional(Schema.Boolean),
});
export const Model = OpenStruct({
  id: Schema.String,
  displayName: Schema.optional(Schema.String),
  aliases: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
  parameters: Schema.optional(Schema.Array(OpenStruct({ id: Schema.String, values: Schema.Array(OpenStruct({ value: Schema.String })) }))),
  variants: Schema.optional(Schema.Array(ModelVariant)),
});
export const Models = OpenStruct({ items: Schema.Array(Model) });
export const Repositories = OpenStruct({ items: Schema.Array(OpenStruct({ url: Schema.String })) });
export const ArtifactPage = OpenStruct({
  items: Schema.Array(OpenStruct({
    path: Schema.String,
    sizeBytes: Schema.optional(Schema.Number),
    updatedAt: Schema.optional(Schema.String),
  })),
});
export const ArtifactUrl = OpenStruct({ url: Schema.String, expiresAt: Schema.optional(Schema.String) });

export const EnvironmentRepoFile = OpenStruct({
  url: Schema.String,
  path: Schema.optional(Schema.String),
});
export const EnvironmentItem = OpenStruct({
  id: Schema.String,
  name: Schema.optional(Schema.String),
  owner: Schema.optional(Schema.String),
  repos: Schema.optional(Schema.Array(OpenStruct({ url: Schema.String }))),
  repoFile: Schema.optional(Schema.NullOr(EnvironmentRepoFile)),
  environmentJson: Schema.optional(Schema.String),
  versionId: Schema.optional(Schema.String),
  buildSettings: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  createdAt: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
});
export const EnvironmentPage = OpenStruct({
  items: Schema.Array(EnvironmentItem),
  nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
});
export const ActiveBuild = OpenStruct({
  type: Schema.String,
  buildId: Schema.optional(Schema.String),
});
export const TriggeredBuild = OpenStruct({
  id: Schema.String,
  environmentId: Schema.String,
});
export const BuildDetail = OpenStruct({
  id: Schema.String,
  environmentId: Schema.String,
  status: Schema.String,
  trigger: Schema.optional(Schema.String),
  source: Schema.optional(Schema.String),
  draft: Schema.optional(Schema.Boolean),
  snapshotState: Schema.optional(Schema.String),
  failure: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  repoCommits: Schema.optional(Schema.Array(OpenStruct({ repoUrl: Schema.String, commitSha: Schema.String }))),
  createdAt: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
  completedAt: Schema.optional(Schema.String),
});
export const EnvironmentBuildsPage = OpenStruct({
  items: Schema.Array(BuildDetail),
  nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
});
export const EnvironmentHistoryItem = OpenStruct({
  id: Schema.String,
  kind: Schema.optional(Schema.String),
  source: Schema.optional(Schema.String),
  current: Schema.optional(Schema.Boolean),
  environmentJson: Schema.optional(Schema.String),
  createdAt: Schema.optional(Schema.String),
});
export const EnvironmentHistoryPage = OpenStruct({
  items: Schema.Array(EnvironmentHistoryItem),
  nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
});
export const EnvironmentSecretItem = OpenStruct({
  id: Schema.optional(Schema.String),
  name: Schema.String,
  type: Schema.optional(Schema.String),
  repos: Schema.optional(Schema.Array(Schema.Unknown)),
  createdAt: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
});
export const EnvironmentSecretPage = OpenStruct({
  items: Schema.Array(EnvironmentSecretItem),
  nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
});

export const TokenCounts = OpenStruct({
  inputTokens: Schema.optional(Schema.Number),
  outputTokens: Schema.optional(Schema.Number),
  cacheWriteTokens: Schema.optional(Schema.Number),
  cacheReadTokens: Schema.optional(Schema.Number),
  totalTokens: Schema.optional(Schema.Number),
});
export const UsageCost = OpenStruct({
  rawCostCents: Schema.optional(Schema.Number),
  chargedCents: Schema.optional(Schema.Number),
});
export const UsageSummary = OpenStruct({
  totalUsage: Schema.optional(TokenCounts),
  cost: Schema.optional(UsageCost),
  runs: Schema.optional(Schema.Array(OpenStruct({
    id: Schema.String,
    usageUuid: Schema.optional(Schema.String),
    usage: Schema.optional(TokenCounts),
  }))),
});
export const ObjectResponse = Schema.Record(Schema.String, Schema.Unknown);

export function decode<A>(schema: Schema.Codec<A>, input: unknown, source: string) {
  return Schema.decodeUnknownEffect(schema)(input).pipe(
    Effect.mapError(() => new Fault({
      code: "PROVIDER_CONTRACT",
      message: `Unexpected response from ${source}.`,
    })),
  );
}
