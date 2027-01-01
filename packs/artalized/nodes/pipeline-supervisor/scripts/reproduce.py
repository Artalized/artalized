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

"""Reproduce stage (AC-003, D-6): run the zero-spend reproduction of a product defect once.

Inputs: ``verdict`` (the classify final message: a JSON object with ``classification``, bare or fenced), ``evidence`` (the evidence
stage JSON), ``target``, ``target_inputs`` (JSON), ``workspace_root`` (optional). A
classification other than ``product`` is passed through untouched. A product defect with no
zero-spend route (no script node, no mock-bound run, no mock binding) is downgraded to
``unclassified`` with ``no_zero_spend_reproduction``. Outputs: ``classification``,
``downgrade_reason``, ``reproduction`` (JSON). Capabilities: ``network: true``,
``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def has_mock_binding(workspace_root: Path, reference: str) -> bool:
    name = reference.rsplit(":", 1)[-1].strip()
    return any(workspace_root.glob(f"**/bindings/{name}.mock.binding.yaml"))


def reproduce(
    inputs: dict[str, str],
    run_command: sv.CommandRunner,
    *,
    mock_binding_available: bool | None = None,
) -> dict[str, Any]:
    verdict = sv.parse_verdict(inputs.get("verdict", ""))
    evidence = sv.parse_json_input(inputs.get("evidence", ""), "evidence", {})
    reproduction = None
    downgrade_reason = ""
    if verdict.get("classification") == sv.CLASS_PRODUCT:
        reference = inputs.get("target", "").strip()
        workspace_root = Path(
            inputs.get("workspace_root") or os.environ.get("ARTALIZED_WORKSPACE_ROOT", ".")
        )
        failing = next(iter(evidence.get("failing_nodes", [])), {})
        plan = sv.choose_reproduction(
            failing,
            reference,
            sv.parse_json_input(inputs.get("target_inputs", ""), "target_inputs", {}),
            run_binding_profile=evidence.get("binding_profile"),
            has_mock_binding=(
                has_mock_binding(workspace_root, reference)
                if mock_binding_available is None
                else mock_binding_available
            ),
        )
        if plan is None:
            downgrade_reason = sv.REASON_NO_ZERO_SPEND_REPRODUCTION
        else:
            reproduction = sv.run_reproduction(plan, run_command)
    return sv.finalize_classification(verdict, reproduction, downgrade_reason)


def main() -> int:
    return sv.run_stage(lambda inputs: reproduce(inputs, sv.default_run_command), "reproduce")


if __name__ == "__main__":
    raise SystemExit(main())
