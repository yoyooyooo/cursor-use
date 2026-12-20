# Zero data loss and dirty gate

A bundler failure must not destroy the staged artifact. `vm down --archive` and `pool release --archive` must refuse a dirty or remote-less unpushed repository unless the operator opts in, and `--save-bundle` must produce a cloneable bundle.

## Sub-features

- Single-turn job staging uses `$HOME/.cursor-use-jobs/$JOB_ID/stage`.
- A bundler fault that prints quotes, backslashes, and tabs still leaves the source artifact and a parseable `job_result.json` with `hasBundle: false`.
- Dirty and remote-less `git init` worktrees fail with `VM_DIRTY_WORKTREE`.
- `--save-bundle` exports a `.bundle` whose clone SHA matches, plus the uncommitted tar contents.

## How to get to it (user POV)

```sh
cursor-use job submit --env <env> --cmd '<command>' --push <dir>
cursor-use vm down --name <vm> --archive
cursor-use vm down --name <vm> --archive --save-bundle <dir>
cursor-use pool release --archive --allow-dirty
```

The refusal is the success condition for the gate. Adding `--allow-dirty` to make a teardown pass is a different test, not this one.

## Driving it with cursor-use

Offline: `twin-02-job-persistent-staging-zero-data-loss` runs the generated entrypoint with a `>1 MiB` artifact and a fake `cursor-use` / `python3` that fail the bundle step. `twin-03-dirty-worktree-gate-and-save-bundle` uses real `git` in a temp repository with one unpushed commit and a dirty file.

There is no live case. `run-live-e2e.ts` does not push a repository, and its teardown passes `--allow-dirty --archive`. Do not treat `cleanupSession`'s `--allow-dirty` teardown as a proof of the gate. That flag is only there so teardown of the harness VM cannot be blocked by an unrelated dirty tree.

## Gotchas

Twin-02 stubs the bundler. A real target still runs the real bundler and a real S3 upload. The twin proves the staging path and the fault record, not S3.

Twin-03's repository has no remote by construction. A real VM with a clean pushed tree will not trip `VM_DIRTY_WORKTREE`. If the fixture cannot create a commit, the twin fails; the journey is not weakened.

These twins do not run for 5% of a 30-hour canary. Artifact retention across a rollover is not what they measure. Life-support rollover is a different feature.
