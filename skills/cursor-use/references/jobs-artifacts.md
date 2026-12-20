# Detached Batch Jobs & Sharded Artifacts

Use this reference for single-turn detached cloud batch jobs and multi-part artifact transfers up to 2 GiB per part.

## Detached Batch Jobs

- `cursor-use job submit --env <env> --cmd '<command>' --push $HOME/work/<project> --drain-after 40m --max-epochs 1` submits a deterministic Exit-0 batch job without autonomous self-chaining.
- On Windows environments (`platform: "windows"`), `job submit` and `job resume` automatically emit a PowerShell 5.1 native entrypoint and default `--artifacts` to `C:/opt/cursor/artifacts`.
- `cursor-use job status <job-id>` refreshes remote status and restores the true deterministic `exitCode` from `job_result.json`.
- `cursor-use job resume <job-id> --max-epochs 2 --drain-after 40m` continues a `paused_epoch` job on the same `agentId`.
- `cursor-use job pull <job-id> --out ./out --archive` downloads `job_result.json`, `run.log`, and verified `.tar.partNN` bundles before optionally archiving the Cloud Agent.
- `cursor-use job list --state running` lists detached jobs tracked in local SQLite state.
- `cursor-use job cancel <job-id> --archive` cancels an active job and optionally archives the agent.

## Artifact Inspection & Downloads

- `cursor-use artifacts list --agent-id <bc-...>` lists all produced artifact paths and sizes.
- `cursor-use artifacts url --agent-id <bc-...> --path <path>` returns a signed download URL.
- `cursor-use artifacts download --agent-id <bc-...> --path <path> --out ./file --sha256 <hex>` downloads and verifies a single artifact.

## Sharded Artifact Bundles

- `cursor-use artifacts bundle push --src $HOME/work/<project>/out --dest /opt/cursor/artifacts --name <bundle> --chunk-mb 90` splits large directories/files into uncompressed POSIX USTAR `.tar.partNN` shards with an atomic `<name>.bundle.json` manifest.
- `cursor-use artifacts bundle pull --agent-id <bc-...> --name <bundle> --out ./extracted --concurrency 3` concurrently downloads, SHA-256 verifies, and extracts shards with automatic `.dl-*` staging cleanup (supports up to 2 GiB per part).

## Remote `--host` File Relay

- When forwarding via `--host ssh://[user@]host[:port]`:
  - `--prompt-file <local>` streams bytes over SSH stdin via `--prompt-file -`.
  - `job submit --push <localDir>` stages files to `/var/tmp/cursor-use-relay/<uuid>` (fallback `/tmp/cursor-use-relay/<uuid>`) and cleans up in `finally`.
  - `--out` / `--dest` / `--pull-artifacts` / `--save-bundle` / `--save-patch` materialize outputs back to caller paths and rewrite JSON receipt paths before deleting the remote staging directory.
