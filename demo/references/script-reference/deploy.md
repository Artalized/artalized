Deploys the release to the demo target.

Outcomes:

- exit `0`: the target answered and the release is live; `announce` may run.
- exit `2`: the installed deploy script is broken. The demo's `flaky-deploy.sh` always exits `2`, so
  the Agent Watchdog starts the bound repair pipeline with this text beside the failure.

Retry guidance: retry once when the target is busy, never when credentials are refused.
