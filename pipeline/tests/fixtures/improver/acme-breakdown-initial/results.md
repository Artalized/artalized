# Offload target: acme-breakdown dispatch (baseline evidence)

No live before/after run was executed: real-agent runs need the oauth grant and sandbox kill
switch, and back-to-back live runs would log out the interactive session. The after column is
therefore NOT measured. The baseline below is copied from the committed REQ-EXTENSION-044 run
data (`requirements/acme/REQ-EXTENSION-044-boundary-cost-data/*-node-runs.csv`).

| node | run | output tokens | thinking tokens | cache read | reported cost |
| --- | --- | --- | --- | --- | --- |
| dispatch | primary-baseline | 3140 | 1844 | 549854 | 0.4703502 |
| dispatch | primary-reduced | 4003 | 2339 | 698172 | 0.5482596 |

Tool-call counts are absent from that data (no node_run_turns capture then). REQ-EXTENSION-044
classified 73% of this node's output as administration arguments, making it the offload target.
The offload mechanism itself (propose, keep rule, backport, regeneration match) is covered by
deterministic tests TC-001..TC-004.
