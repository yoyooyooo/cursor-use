# cursor-use verification features

Drive these from the user-facing CLI, not from an unlisted setter. Offline proof is `run-wire-twins.ts`. Live proof is `run-live-e2e.ts`. Neither spends 5% of a 30-hour canary's wall clock.

| Feature | Map | Offline | Live |
| --- | --- | --- | --- |
| Delegated master life support | [delegated-master-life-support.md](delegated-master-life-support.md) | `twin-10-out-of-band-4line-rollover-and-bridge-heal` | `E2E-A`, `E2E-B`, `E2E-D` |
| Pool renew and preemption | [pool-renew-and-preemption.md](pool-renew-and-preemption.md) | `twin-09-pool-renew-and-22h-rollover-hint` | `E2E-A` renew, `E2E-C` |
| Remote hub and trace forensics | [remote-hub-and-trace-forensics.md](remote-hub-and-trace-forensics.md) | `twin-06-remote-host-ssh-control-and-data-plane`, `twin-11-trace-flight-recorder-and-zero-key-scrub` | `E2E-A` trace, `E2E-E` |
| Zero data loss and dirty gate | [zero-data-loss-and-dirty-gate.md](zero-data-loss-and-dirty-gate.md) | `twin-02-job-persistent-staging-zero-data-loss`, `twin-03-dirty-worktree-gate-and-save-bundle` | not in the 90s live script |
| Three-OS detached jobs | [three-os-detached-jobs.md](three-os-detached-jobs.md) | `twin-05-three-os-windows-and-get-retry` | not in the Linux live script |
