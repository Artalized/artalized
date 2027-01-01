#!/usr/bin/env python3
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

"""Evidence stage (AC-003, AC-004): gather the recorded evidence of a failed or stalled run.

Inputs: ``target_run_id``, ``stall`` (the watch record, optional). Reads ``runs status --json``,
``runs dag --json``, ``runs output --json`` and ``runs incidents --json`` through the CLI.
Output: ``evidence`` (JSON; every string taken from run state sits under ``quoted_run_state``),
``watchdog_pending``. Capabilities: ``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def evidence(inputs: dict[str, str], run_command: sv.CommandRunner) -> dict[str, Any]:
    run_id = inputs.get("target_run_id", "").strip()
    if not run_id:
        raise sv.SupervisionError("input 'target_run_id' is required")
    run = sv.read_json_command(run_command, ["artalized", "runs", "status", run_id, "--json"])
    dag = sv.read_json_command(run_command, ["artalized", "runs", "dag", run_id, "--json"])
    output = _optional_json(run_command, ["artalized", "runs", "output", run_id, "--json"])
    incidents_message = sv.read_json_command(
        run_command, ["artalized", "runs", "incidents", run_id, "--json"]
    )
    collected = sv.collect_evidence(
        run,
        dag,
        output,
        incidents_message.get("incidents", []),
        stall=sv.parse_json_input(inputs.get("stall", ""), "stall", None) or None,
    )
    return {"evidence": collected, "watchdog_pending": collected["watchdog_pending"]}


def _optional_json(run_command: sv.CommandRunner, argv: list[str]) -> dict[str, Any] | None:
    """A run that has not finished has no output; that is evidence, not an error."""
    try:
        return sv.read_json_command(run_command, argv)
    except sv.SupervisionError:
        return None


def main() -> int:
    return sv.run_stage(lambda inputs: evidence(inputs, sv.default_run_command), "evidence")


if __name__ == "__main__":
    raise SystemExit(main())
