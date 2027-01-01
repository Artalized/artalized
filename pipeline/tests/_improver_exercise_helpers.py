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

"""Shared helper for pipeline-improver tests: write a pipeline's sibling exercises file."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

SEED_RECIPE: dict[str, Any] = {
    "commits": [{"message": "seed", "files": {"README.md": "hello\n"}}],
}


def exercise_body(
    checks: list[dict[str, Any]] | None = None,
    answers: list[dict[str, str]] | None = None,
    intent: str | None = None,
    trigger_inputs: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "trigger_inputs": trigger_inputs or {},
        "workspace_snapshot": {"recipe": SEED_RECIPE},
        "checks": checks or [{"type": "run_status", "equals": "completed"}],
    }
    if answers:
        body["answers"] = answers
    if intent:
        body["intent"] = intent
    body.update(extra)
    return body


def write_exercises(
    pipeline_path: Path, exercises: dict[str, dict[str, Any]] | None = None
) -> Path:
    """Write ``<stem>.exercises.json`` beside ``pipeline_path`` (default: one passing exercise)."""
    document = {"schema_version": 1, "exercises": exercises or {"default": exercise_body()}}
    sibling = pipeline_path.parent / f"{pipeline_path.stem}.exercises.json"
    sibling.write_text(json.dumps(document, indent=2), encoding="utf-8")
    return sibling
