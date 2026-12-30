# canary-rollout

Shows a canary rollout with a health gate. Two agents enroll with labels (`tier=canary`, `tier=stable`); a group rolls its release to the canary first, then to the rest one at a time. A second release that the canary rejects (its sink path does not exist) stops the rollout: the failure is counted and the stable agent is never offered the bad release, so it keeps serving release 1.

Run: `bash examples/canary-rollout/test.sh`. Exits non-zero on any failed check.

Features shown: groups and selectors, canary cohort by label, bake time, health gate, automatic stop on failure. See [fleet](../../docs/fleet.md) and [use cases](../../docs/use-cases.md#fleet-config-by-group-and-labels).
