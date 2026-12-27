# `cursor-use/actions/burst`

Zero-dependency Node 24 GitHub Action for adaptive multi-VM build and test sharding on Cursor Cloud warm pools.

## Highlights

- **Dual pool backend**: Automatically uses a local privilege-separated Unix domain socket broker when `CURSOR_USE_BROKER_SOCK` (or `broker-socket`) is present on a self-hosted runner (`0` GitHub Secrets required), or falls back to `cursor-use pool` with `CURSOR_API_KEY`.
- **Adaptive two-wave sizing**: Combines EWMA per-item historical timings (`timings.json`), live `HOT_IDLE` warm-pool counts, LPT (Longest Processing Time first) micro-batching, and a cold-boot marginal-gain gate so warm VMs start immediately while cold VMs join the work-stealing queue asynchronously.
- **One-shot `Slot-0` build + snapshot fan-out**: Runs `prepare-cmd` once on `Slot-0`, broadcasts the prepared tree to peer VMs, and isolates each micro-batch `TMPDIR`.
- **Four-layer zero-orphan cancellation**: Pre-registers a deterministic `ci-*` `ownerId` in `GITHUB_STATE` before acquiring any slot, pairs `SIGINT`/`SIGTERM` draining with an independent `runs.post` tombstone sweep (`post-if: always()`), and maintains short sliding lease heartbeats.

## Example

```yaml
- uses: yoyooyooo/cursor-use/actions/burst@v0.10.0
  with:
    env: env-linux
    prepare-cmd: "bun install --frozen-lockfile && bun run build"
    shard-globs: "test/**/*.test.ts"
    shard-cmd: 'bun test $BURST_SHARD_ITEMS'
    target-duration-sec: "75"
    max-vms: "8"
```

Back to [README](../../README.md).
