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

"""Watch stage (AC-002, AC-007): poll a live run and report the first stall or the terminal state.

Inputs: ``target_run_id``, ``poll_interval_seconds`` (default 30, at most 30),
``dialog_threshold_seconds`` (default 300), ``progress_threshold_seconds`` (default 300).
Reads only the CLI's JSON (``runs status --json``, ``server info --json``), which speaks the
public server API; it never opens a state database or a log file. Refuses at startup, naming
each field, when the server does not serve one a stall kind needs. Outputs: ``outcome``
(``stall`` or ``terminal``), ``stall`` (JSON record or empty), ``run_status``.
Capabilities: ``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def settings_from_inputs(inputs: dict[str, str]) -> sv.WatchSettings:
    return sv.WatchSettings(
        poll_interval_seconds=sv.parse_non_negative_int(
            inputs.get("poll_interval_seconds"),
            "poll_interval_seconds",
            sv.DEFAULT_POLL_INTERVAL_SECONDS,
        ),
        dialog_threshold_seconds=sv.parse_non_negative_int(
            inputs.get("dialog_threshold_seconds"),
            "dialog_threshold_seconds",
            sv.DEFAULT_DIALOG_THRESHOLD_SECONDS,
        ),
        progress_threshold_seconds=sv.parse_non_negative_int(
            inputs.get("progress_threshold_seconds"),
            "progress_threshold_seconds",
            sv.DEFAULT_PROGRESS_THRESHOLD_SECONDS,
        ),
    )


def watch(
    inputs: dict[str, str], run_command: sv.CommandRunner, **watch_options: Any
) -> dict[str, Any]:
    run_id = inputs.get("target_run_id", "").strip()
    if not run_id:
        raise sv.SupervisionError("input 'target_run_id' is required")
    settings = settings_from_inputs(inputs)
    result = sv.watch_run(
        run_id,
        run_command,
        settings,
        server_api_version=sv.read_server_api_version(run_command),
        **watch_options,
    )
    return {
        "outcome": result["outcome"],
        "stall": result["stall"] or "",
        "run_status": result["run_status"] or "",
    }


def main() -> int:
    return sv.run_stage(lambda inputs: watch(inputs, sv.default_run_command), "watch")


if __name__ == "__main__":
    raise SystemExit(main())
