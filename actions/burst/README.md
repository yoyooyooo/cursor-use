# `cursor-use/actions/burst`

Zero-dependency Node 24 GitHub Action for adaptive multi-VM build and test sharding on Cursor Cloud warm pools.

## Highlights

- **Dual pool backend**: Automatically uses a local privilege-separated Unix domain socket broker when `CURSOR_USE_BROKER_SOCK` (or `broker-socket`) is present on a self-hosted runner (`0` GitHub Secrets required), or falls back to `cursor-use pool` with `CURSOR_API_KEY`.
- **Adaptive two-wave sizing & persistent EWMA timings**: Combines out-of-workspace persistent EWMA per-item historical timings (`~/.cache/cursor-burst/timings/`), soft repository slot affinity (`affinity`), live `HOT_IDLE` warm-pool counts, and LPT (Longest Processing Time first) micro-batching.
- **Two-stage lazy `Slot-0` build + snapshot fan-out**: Acquires only `1` `Slot-0` VM during `prepare-cmd` (supporting built-in `canonical-build-slot` + `sccache-webdav-port` loopback multilevel cache and `exclude-git`), then lazily acquires peer worker VMs right as the prepared tree is ready to broadcast.
- **CLI-friendly failure digest & SSH-255 quarantine**: Replays all failing shard items and tail stack traces at the bottom of the step log and `$GITHUB_STEP_SUMMARY`, while automatically quarantining SSH-255 drops (`keepWarm: 0s` -> `FROZEN`) and re-queuing affected batches.
- **Four-layer zero-orphan cancellation**: Pre-registers a deterministic `ci-*` `ownerId` in `GITHUB_STATE` before acquiring any slot, pairs `SIGINT`/`SIGTERM` draining with an independent `runs.post` tombstone sweep (`post-if: always()`), and maintains short sliding lease heartbeats.

## Example

```yaml
- uses: yoyooyooo/cursor-use/actions/burst@v0.11
  with:
    env: env-linux
    exclude-git: "true"
    canonical-build-slot: "true"
    sccache-webdav-port: "18921"
    prepare-cmd: "bun install --frozen-lockfile && bun run build"
    shard-globs: "test/**/*.test.ts"
    shard-cmd: 'bun test $BURST_SHARD_ITEMS'
    target-duration-sec: "75"
    max-vms: "8"
```

Back to [README](../../README.md).
