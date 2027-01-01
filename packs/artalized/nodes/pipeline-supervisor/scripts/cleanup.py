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

"""Cleanup stage (AC-005, D-7): end the run, restore what it overwrote, report every residue.

Inputs: ``target_run_id``, ``snapshot`` (the snapshot stage JSON), ``override_files`` (list),
``keep_dir`` (a path outside the tracked tree for the failed copy of an overwritten artifact;
default a temp directory). The run is ended only through ``artalized runs cancel``; no process
is signalled. A residue left exits non-zero naming it, after the report is written.
Outputs: ``clean``, ``residue_report``. Capabilities: ``executables: [artalized, git]`` and the
server-address credential.
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def cleanup(
    inputs: dict[str, str], run_command: sv.CommandRunner, **cleanup_options: Any
) -> dict[str, Any]:
    run_id = inputs.get("target_run_id", "").strip()
    if not run_id:
        raise sv.SupervisionError("input 'target_run_id' is required")
    snapshot = sv.parse_json_input(inputs.get("snapshot", ""), "snapshot", None)
    if not isinstance(snapshot, dict) or "repo_root" not in snapshot:
        raise sv.SupervisionError("input 'snapshot' (from the snapshot stage) is required")
    keep_dir = Path(
        inputs.get("keep_dir") or Path(tempfile.gettempdir()) / "artalized-supervision" / run_id
    )
    report = sv.cleanup_run(
        run_id,
        snapshot,
        run_command=run_command,
        keep_dir=keep_dir,
        override_files=sv.split_list_input(inputs.get("override_files", "")),
        **cleanup_options,
    )
    for residue in report["residue"]:
        print(f"residue: {residue}", file=sys.stderr)
    return {
        "clean": report["clean"],
        "residue_report": report,
        "_exit": 0 if report["clean"] else 1,
    }


def main() -> int:
    return sv.run_stage(lambda inputs: cleanup(inputs, sv.default_run_command), "cleanup")


if __name__ == "__main__":
    raise SystemExit(main())
