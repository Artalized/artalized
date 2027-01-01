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

"""Snapshot stage (AC-005): record the pre-run state cleanup compares against.

Inputs: ``repo_root`` (default: the workspace root), ``override_files`` (comma- or
newline-separated paths of temporary install or pin overrides). Output: ``snapshot`` (JSON of
HEAD, ``git status --porcelain`` and override hashes). Capabilities: ``executables: [git]``.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def snapshot(inputs: dict[str, str], run_command: sv.CommandRunner) -> dict[str, Any]:
    repo_root = Path(inputs.get("repo_root") or os.environ.get("ARTALIZED_WORKSPACE_ROOT", "."))
    taken = sv.take_snapshot(
        run_command, repo_root, sv.split_list_input(inputs.get("override_files", ""))
    )
    return {"snapshot": taken}


def main() -> int:
    return sv.run_stage(lambda inputs: snapshot(inputs, sv.default_run_command), "snapshot")


if __name__ == "__main__":
    raise SystemExit(main())
