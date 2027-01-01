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


"""The branch statuses of a run's fan-outs, as `runs.get` reports them (REQ-BUG-035).

A fan-out records each branch's lifecycle on its instance rows (`pending`,
`running`, `complete`, `failed`, `not_started`, and `cancelled` for a parallel
branch ended because a sibling failed under fail_fast); several branches of a
parallel fan-out may be `running` at once. The engine of a
cancelled run dies on SIGTERM before it can rewrite a row, so a terminal run's
rows are projected here: a branch that never started reads `not_started`, and
the branch that was in progress reads the run's own terminal status.
"""

from collections.abc import Iterable, Mapping

_TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "incomplete"})


def project_fan_out_branches(
    rows: Iterable[Mapping[str, object]], run_status: str | None
) -> list[dict[str, object]]:
    """Return the `fan_out_branches` list for a run in *run_status* from its instance *rows*."""
    run_is_terminal = run_status in _TERMINAL_RUN_STATUSES
    in_progress_status = "cancelled" if run_status == "cancelled" else "failed"
    branches: list[dict[str, object]] = []
    for row in rows:
        status = str(row["status"])
        if run_is_terminal and status == "pending":
            status = "not_started"
        elif run_is_terminal and status == "running":
            status = in_progress_status
        branches.append(
            {
                "node_id": row["node_id"],
                "short_id": row["short_id"],
                "variable_scope": row["run_id"],
                "index": row["instance_index"],
                "item": row["output"],
                "status": status,
            }
        )
    return branches
