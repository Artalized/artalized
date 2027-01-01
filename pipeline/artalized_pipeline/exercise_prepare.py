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

"""The preparation hook of a pipeline exercise (REQ-EXTENSION-130).

A snapshot recipe describes files, commits and branches, so it cannot write the refs a tool keeps outside
branches, or what a scripted agent leaves behind. An exercise's ``prepare`` field declares that state, and :func:`apply_preparation` applies it in the scratch repository the
exercise runs in, never in the caller's checkout:

- ``refs`` writes git refs outside ``refs/heads/`` and publishes them to the scratch origin;
- ``git_identity`` makes the scratch repository commit as one identity, recipe commits and the run's own;
- ``mock_overrides`` replaces what a scripted mock agent answers and leaves behind for this exercise
  alone, by writing an overriding mock workflow into the scratch workspace's own
  ``.artalized/mock-workflows/``, which wins over the pack's committed one.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import yaml

from .binding import mock_workflow_path
from .config_root import default_config_root
from .exercises import (
    Exercise,
    ExerciseError,
    MockOverride,
    PreparedRef,
    run_git,
)

MOCK_EFFECT_TOOL = "mock_effect"
WRITE_OUTPUT_TOOL = "write_output"
_JSON_FENCE_OPEN = "```json"
_JSON_FENCE_CLOSE = "```"


def apply_preparation(exercise: Exercise, repo: Path, own_pack: str | None) -> None:
    """Apply the exercise's ``prepare`` hook in the scratch repository ``repo``; a no-op without one."""
    if exercise.prepare is None:
        return
    if exercise.prepare.git_identity is not None:
        run_git(repo, "config", "user.name", exercise.prepare.git_identity.name)
        run_git(repo, "config", "user.email", exercise.prepare.git_identity.email)
    _write_refs(exercise.name, repo, exercise.prepare.refs)
    for override in exercise.prepare.mock_overrides:
        _write_mock_override(exercise.name, repo, own_pack, override)


def _write_refs(exercise_name: str, repo: Path, refs: tuple[PreparedRef, ...]) -> None:
    """Write each declared ref in the scratch repository and publish them all to its origin."""
    if not refs:
        return
    for prepared in refs:
        try:
            if prepared.merge_base is not None:
                target = run_git(repo, "merge-base", *prepared.merge_base)
            else:
                target = run_git(repo, "hash-object", "-w", "--stdin", input_text=prepared.content)
            run_git(repo, "update-ref", prepared.ref, target)
        except ExerciseError as error:
            raise ExerciseError(
                f"exercise '{exercise_name}' prepare ref '{prepared.ref}' cannot be written: {error}"
            ) from error
    refspecs = [f"{prepared.ref}:{prepared.ref}" for prepared in refs]
    run_git(repo, "push", "-q", "--force", "origin", *refspecs)


def _write_mock_override(
    exercise_name: str, repo: Path, own_pack: str | None, override: MockOverride
) -> None:
    committed = mock_workflow_path(repo, override.workflow, own_pack)
    if committed is None:
        raise ExerciseError(
            f"exercise '{exercise_name}' prepare overrides mock workflow '{override.workflow}', "
            "which no pack or workspace ships"
        )
    document = yaml.safe_load(committed.read_text(encoding="utf-8"))
    overridden = _override_document(exercise_name, document, override)
    bare_name = override.workflow.split(":", 1)[-1]
    target_directory = default_config_root(repo) / "mock-workflows"
    target_directory.mkdir(parents=True, exist_ok=True)
    (target_directory / f"{bare_name}.yaml").write_text(
        yaml.safe_dump(overridden, sort_keys=False, width=100), encoding="utf-8"
    )


def _override_document(
    exercise_name: str, document: dict[str, Any], override: MockOverride
) -> dict[str, Any]:
    """Return the mock workflow with the override's outputs set and its effects run before every branch."""
    overridden = copy.deepcopy(document)
    applied: set[str] = set()
    for stdout_owner in (overridden, *overridden.get("branches", [])):
        if "stdout" in stdout_owner:
            stdout_owner["stdout"] = _override_fenced_outputs(
                stdout_owner["stdout"], override.outputs, applied
            )
    for branch in overridden.get("branches", []):
        for step in branch.get("steps", []):
            if (
                step.get("tool") == WRITE_OUTPUT_TOOL
                and step["args"].get("name") in override.outputs
            ):
                step["args"]["value"] = override.outputs[step["args"]["name"]]
                applied.add(step["args"]["name"])
        branch["steps"] = [*_effect_steps(override), *branch.get("steps", [])]
    unscripted = sorted(set(override.outputs) - applied)
    if unscripted:
        raise ExerciseError(
            f"exercise '{exercise_name}' prepare mock override '{override.workflow}' names "
            f"output(s) {unscripted} that the committed mock does not script"
        )
    return overridden


def _override_fenced_outputs(
    lines: list[str], outputs: dict[str, Any], applied: set[str]
) -> list[str]:
    """Return the final-message ``lines`` with each fenced JSON block's overridden outputs replaced."""
    result: list[str] = []
    position = 0
    while position < len(lines):
        if lines[position].strip() != _JSON_FENCE_OPEN:
            result.append(lines[position])
            position += 1
            continue
        close = next(
            (
                index
                for index in range(position + 1, len(lines))
                if lines[index].strip() == _JSON_FENCE_CLOSE
            ),
            None,
        )
        if close is None:
            result.extend(lines[position:])
            break
        block = json.loads("\n".join(lines[position + 1 : close]))
        for name in outputs:
            if name in block:
                block[name] = outputs[name]
                applied.add(name)
        result.append(lines[position])
        result.extend(json.dumps(block, indent=2).split("\n"))
        result.append(lines[close])
        position = close + 1
    return result


def _effect_steps(override: MockOverride) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = [
        {"tool": MOCK_EFFECT_TOOL, "args": {"path": path, "content": content}}
        for path, content in override.files.items()
    ]
    if override.git:
        steps.append({"tool": MOCK_EFFECT_TOOL, "args": {"git": override.git}})
    return steps
