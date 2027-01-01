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

"""Launch stage: start the target run through ``artalized run -d`` and return its id.

Only reached after the preflight gate. Inputs: ``target``, ``target_inputs`` (JSON object),
``binding_profile`` (optional). Output: ``target_run_id``. Capabilities:
``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def launch(inputs: dict[str, str], run_command: sv.CommandRunner) -> dict[str, Any]:
    target_inputs = sv.parse_json_input(inputs.get("target_inputs", ""), "target_inputs", {})
    if not isinstance(target_inputs, dict):
        raise sv.SupervisionError("input 'target_inputs' must be a JSON object")
    run_id = sv.launch_target(
        run_command,
        inputs.get("target", "").strip(),
        target_inputs,
        binding_profile=inputs.get("binding_profile", "").strip(),
    )
    return {"target_run_id": run_id}


def main() -> int:
    return sv.run_stage(lambda inputs: launch(inputs, sv.default_run_command), "launch")


if __name__ == "__main__":
    raise SystemExit(main())
