Deploys the release to the ${config.target} target environment.

Outcomes:

- exit `0`: the target answered and the release is live; the next step may run.
- exit `2`: the deploy script itself is broken (in this reference pack it always is, so the
  Agent Watchdog's repair publishes a patched copy of the script).

<!-- if: target == "production" -->
Retry guidance: retry once when the target is busy, never when credentials are refused.
<!-- else -->
Retry guidance: retry freely on a non-production target; a refused credential is still final.
<!-- fi -->
