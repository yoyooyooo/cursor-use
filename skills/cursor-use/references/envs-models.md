# Environments, Secrets, Models & Quota

Use this reference for saved Cloud Agent environments, runtime secrets, model role aliases, and dual quota-bar protection.

## Environments

- `cursor-use envs list --named` lists saved environments from the authoritative v1 catalog.
- `cursor-use envs show --name <env>` inspects configuration, snapshot repositories, and active Build status.
- Prompt clone URLs do not replace the saved environment's configured `agent.repos` snapshot; verify with `envs show` before launching.
- `cursor-use envs create --name <env> --config-file ./env.json --repo https://github.com/org/repo` creates a named environment.
- `cursor-use envs update --name <env> --config-file ./env.json --install-timeout-minutes 30` updates config or build settings.
- `cursor-use envs rebuild --name <env> --wait --timeout 15m` triggers and waits for a fresh snapshot Build.
- `cursor-use envs history --name <env>` and `cursor-use envs builds --name <env>` inspect change and build history.
- `cursor-use envs delete --name <env> --confirm` permanently deletes an environment.

## Environment Secrets

- `cursor-use envs secrets list --name <env>` lists secret version metadata (values are never returned).
- `cursor-use envs secrets set --name <env> --secret-name API_TOKEN --from-env API_TOKEN` or `--value-stdin` sets a secret without exposing it in CLI argv.
- `cursor-use envs secrets delete --name <env> --secret-name API_TOKEN --confirm` removes a secret.

## Models, Roles & Config

Configure `~/.cursor-use/config.json` (version 2):

- `host`: optional default `ssh://[user@]host[:port]` remote control-plane host.
- `modelRoles`: map `@role` aliases (e.g. `@worker`, `@fast`) to exact model IDs or fallback arrays.
- `defaultThinkingLevel`: default reasoning effort level.
- `vm`: `tailscaleTag`, `defaultTtlSeconds`, `sshUser`, `sshUsers`, `connectTimeoutSeconds`.
- `quota`: `perMinuteLimit`, `perHourLimit`, `cooldownSeconds`, and custom `pools`.
- Select models at launch via `--model <id|@role[:level][:fast|slow]>` and constrain spend with `--tier cheap|tiny|auto`.

## Quota & Usage Telemetry

- `cursor-use quota` inspects dual low-cost quota-bar circuit breakers and the shared Cloud API token bucket.
- `cursor-use quota --reset --bar all` resets tripped circuit breakers after cooldown or manual investigation.
- `cursor-use quota --trip bar1 --cooldown 15m` manually trips a bar for testing or load shedding.
- On `QUOTA_EXHAUSTED`, switch tiers or wait for cooldown rather than tight-retrying paid launches.
- `cursor-use stats --days 30 --remote` summarizes local receipt usage and optional remote account telemetry.
