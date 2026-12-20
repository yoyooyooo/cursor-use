# Three-OS detached jobs

Windows environments (`inboundSsh: false`) fail closed on SSH and pool commands with `UNSUPPORTED` and a `nextCommand`. Linux and macOS keep detached `job submit` / `vm exec --detach`. Transient `GET` network errors retry twice. `POST` does not retry.

## Sub-features

- `pool acquire`, `vm ssh`, `vm exec`, `vm sync` push, and `job submit --push` fast-fail on Windows.
- `makeCursorApi` retries a transient `GET` `NETWORK_ERROR` twice and does not retry `POST`.
- Detached Linux `vm exec --detach` returns `remotePid` without holding the SSH session open.
- Job entrypoints stay on the persistent stage path from the zero-data-loss feature.

## How to get to it (user POV)

```sh
cursor-use pool acquire --env <windows-env> --min 1
cursor-use vm exec --name <windows-vm> --cmd 'echo hi'
cursor-use job submit --env <linux-env> --cmd 'echo ok' --push <dir>
cursor-use vm exec --name <linux-vm> --detach --cmd 'sleep 3600'
```

The Windows commands should fail before any SSH attempt. The Linux detach should return immediately with `remotePid`.

## Driving it with cursor-use

Offline: `twin-05-three-os-windows-and-get-retry` points the client at the local HTTP twin, marks the Windows environment `inboundSsh: false`, and drops one transient `GET`. `twin-02` covers the Linux entrypoint that a detached job runs.

Live `run-live-e2e.ts` drives a Linux `env-tts` master only. It uses `vm exec --detach` for `PID_0`. It does not provision Windows or macOS, and it does not call `job submit`. A green live report is not a 3-OS proof.

## Gotchas

The HTTP twin answers `GET /v1/environments` with a synthetic Windows row. A real target will not. Windows fast-fail on a real account still needs an environment whose `parsedConfiguration.platform` is `windows`. If that environment is missing, do not retarget the assertion at Linux to make it pass.

`GET` retry is counted on the twin. A live 429 or disconnect is not part of this map's live script. The suite does not burn 5% of a 30-hour canary on Windows jobs. Long Windows runs stay unverified until someone drives this feature against a real Windows environment and keeps the evidence.
