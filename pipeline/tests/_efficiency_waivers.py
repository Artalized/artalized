# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Topology waivers for synthetic manifests whose agent fragments declare no output (REQ-PIPELINE-114).

The generator refuses an agent node that declares no outputs unless its topology states a
reason. A synthetic manifest built to exercise an unrelated projection construct declares no
outputs on its agent fragments, so its topology waives that finding for exactly the nodes the
generator names in its refusal, the same way the committed topologies do.
"""

import json
import re
from pathlib import Path

_SYNTHETIC_REASON = (
    "A synthetic manifest fragment that exercises another construct and declares no output."
)
_RULE = "agent-node-with-nothing-to-do"
_REFUSED_NODE = re.compile(rf"node '([^']+)' breaks rule '{_RULE}'")


def waivers_for_refusal(stderr: str, topology: dict | None) -> dict | None:
    """Return ``topology`` waiving every node the generator's efficiency refusal names, or ``None``.

    ``None`` means ``stderr`` is not an unwaived-output refusal, so the caller keeps its result.
    """
    refused_nodes = _REFUSED_NODE.findall(stderr)
    if not refused_nodes:
        return None
    merged = dict(topology or {})
    merged["efficiency_waivers"] = {
        **{node: {_RULE: _SYNTHETIC_REASON} for node in refused_nodes},
        **merged.get("efficiency_waivers", {}),
    }
    return merged


def write_exempt_ratchet(topology_dir: Path, workflow_id: str) -> Path:
    """Write the efficiency waiver ratchet of a synthetic topology directory exempting ``workflow_id``.

    The synthetic fragments only state, so the statement-node rule would refuse the waivers
    ``waivers_for_refusal`` adds; those tests exercise another projection construct, not the ratchet.
    """
    ratchet_path = topology_dir / "efficiency-waiver-ratchet.json"
    ratchet_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "exempt_workflows": {
                    workflow_id: "Synthetic manifest exercising another projection construct."
                },
                "entries": {},
            }
        )
    )
    return ratchet_path
