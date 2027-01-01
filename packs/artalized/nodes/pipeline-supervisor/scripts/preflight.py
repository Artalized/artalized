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

"""Preflight stage (AC-001): print what the target run will spend and need, launch nothing.

Inputs: ``target`` (pipeline reference), ``spend_ceiling`` (tokens, optional),
``binding_profile`` (optional override), ``session_credentials`` (names the session holds),
``workspace_root`` (optional). Reads per-node history through ``artalized pipeline-audit``
and the target's YAML from the workspace or a pack source; sets no credential and calls no launching verb.
Capabilities: ``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def preflight(
    inputs: dict[str, str],
    run_command: sv.CommandRunner,
    *,
    load_yaml: Callable[[Path], Any] = lambda path: yaml.safe_load(
        path.read_text(encoding="utf-8")
    ),
) -> dict[str, Any]:
    """Build the preflight report; raise when the ceiling refuses the run."""
    reference = inputs.get("target", "").strip()
    if not reference:
        raise sv.SupervisionError("input 'target' (the pipeline to supervise) is required")
    workspace_root = Path(
        inputs.get("workspace_root") or os.environ.get("ARTALIZED_WORKSPACE_ROOT", ".")
    )
    pipeline_file = sv.locate_pipeline_file(
        workspace_root, reference, sv.pack_source_directories(os.environ)
    )
    if pipeline_file is None:
        raise sv.SupervisionError(
            f"could not find the definition of '{reference}' under {workspace_root}"
        )
    stages = sv.plan_stages(
        load_yaml(pipeline_file), binding_profile=inputs.get("binding_profile", "").strip()
    )
    rollup = sv.read_json_command(
        run_command, ["artalized", "pipeline-audit", reference, "--json"]
    )
    report = sv.build_preflight(
        stages,
        sv.measured_tokens_by_node(rollup),
        spend_ceiling=sv.parse_non_negative_int(inputs.get("spend_ceiling"), "spend_ceiling", None),
        session_credentials=sv.split_list_input(inputs.get("session_credentials", "")),
    )
    print("\n".join(report.table_lines()))
    if report.ceiling_refused:
        raise sv.SupervisionError(report.ceiling_message)
    return report.as_outputs()


def main() -> int:
    return sv.run_stage(lambda inputs: preflight(inputs, sv.default_run_command), "preflight")


if __name__ == "__main__":
    raise SystemExit(main())
