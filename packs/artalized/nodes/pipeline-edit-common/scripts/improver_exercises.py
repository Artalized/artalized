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

"""Adapter between the pipeline improver and the engine's named exercises.

A pipeline's named exercises (``<pipeline>.exercises.json``, REQ-PLATFORM-060)
are the improver's objective pass/fail signal. Exercise parsing, snapshot
materialization, run execution and check evaluation all live in the engine;
this module only lists a target's exercises and invokes
``artalized-engine exercise run`` for one run, so the improver never carries a
second copy of the exercise contract. Self-contained (stdlib only) so improver
script nodes can import it standalone.
"""

from __future__ import annotations

import copy
import hashlib
import json
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

EXERCISES_SUFFIX = ".exercises.json"
_ENGINE = "artalized-engine"


class ExerciseError(Exception):
    """Raised when a target's exercises cannot be listed or run, with a readable message."""


class ExerciseRejected(ExerciseError):
    """Raised when the exercise runner produced no report, so no run started.

    The engine refuses a pipeline that fails startup validation before any
    node runs; nothing was spent, and the message carries the runner's own
    output (the validation errors).
    """


@dataclass
class ExerciseInfo:
    """One exercise as reported by ``artalized-engine exercise list``."""

    name: str
    branch: str | None
    mode: str | None
    intent: str | None
    inputs: dict[str, Any]
    binding_profile: str | None = None


@dataclass
class ExerciseSelection:
    """The exercises a measurement runs: names, and the pipeline that declares them."""

    source_pipeline_path: Path
    names: list[str]


def exercises_file_for(pipeline_path: str | Path) -> Path:
    """The sibling ``<stem>.exercises.json`` of a pipeline file."""
    path = Path(pipeline_path)
    return path.parent / f"{path.stem}{EXERCISES_SUFFIX}"


def exercises_content_hash(pipeline_path: str | Path) -> str:
    """Content hash of the pipeline's exercises file, keying cached baselines."""
    file_path = exercises_file_for(pipeline_path)
    if not file_path.is_file():
        raise ExerciseError(f"exercises file not found: {file_path}")
    return f"sha256:{hashlib.sha256(file_path.read_bytes()).hexdigest()}"


def _pack_options(pack: str | None, pack_pipeline_id: str | None) -> list[str]:
    """The engine's explicit pack-identity options for a file that sits outside its pack."""
    options: list[str] = []
    if pack:
        options += ["--pack", pack]
        if pack_pipeline_id:
            options += ["--pack-pipeline-id", pack_pipeline_id]
    return options


def list_exercises(
    pipeline_path: str | Path, workspace: str | Path, pack: str | None = None,
    pack_pipeline_id: str | None = None,
) -> list[ExerciseInfo]:
    """List the target's declared exercises through the engine."""
    completed = subprocess.run(
        [_ENGINE, "exercise", "list", str(pipeline_path), "--workspace", str(workspace),
         "--format", "json", *_pack_options(pack, pack_pipeline_id)],
        capture_output=True, text=True, check=False,
    )
    if completed.returncode != 0:
        raise ExerciseError(
            f"could not list exercises of {pipeline_path}: "
            f"{(completed.stderr or completed.stdout).strip()}"
        )
    try:
        rows = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise ExerciseError(f"exercise list output was not JSON: {exc}") from exc
    return [
        ExerciseInfo(
            name=row["name"], branch=row.get("branch"), mode=row.get("mode"),
            intent=row.get("intent"), inputs=row.get("inputs") or {},
            binding_profile=row.get("binding_profile"),
        )
        for row in rows
    ]


def placed_exercises_text(document: dict[str, Any], source_directory: Path) -> str:
    """The text of an exercises file placed away from its source.

    A relative ``workspace_snapshot.path`` is resolved against the exercises file's own
    directory, so it is made absolute: the copy sits elsewhere.
    """
    relocated = copy.deepcopy(document)
    for body in relocated.get("exercises", {}).values():
        snapshot = body.get("workspace_snapshot", {})
        if "path" in snapshot and not Path(snapshot["path"]).is_absolute():
            snapshot["path"] = str((source_directory / snapshot["path"]).resolve())
    return json.dumps(relocated, indent=2)


def place_exercises_sibling(
    source_pipeline_path: str | Path,
    destination_pipeline_path: str | Path,
    keep_branch: bool = True,
) -> None:
    """Copy the source pipeline's exercises file beside a scratch pipeline copy.

    Relative snapshot paths are made absolute on the way (see
    ``placed_exercises_text``). ``keep_branch=False`` drops each exercise's declared ``branch``,
    for a touched-nodes-only harness whose DAG lacks the routing nodes the
    branches name and whose runs assert nothing.
    """
    source = exercises_file_for(source_pipeline_path)
    destination = exercises_file_for(destination_pipeline_path)
    if not source.is_file():
        raise ExerciseError(f"exercises file not found: {source}")
    if source.resolve() == destination.resolve():
        return
    document = json.loads(source.read_text(encoding="utf-8"))
    for body in document.get("exercises", {}).values():
        if not keep_branch:
            body.pop("branch", None)
    destination.write_text(placed_exercises_text(document, source.parent), encoding="utf-8")


def run_exercise(
    pipeline_path: str | Path,
    name: str,
    workspace: str | Path,
    binding_profile: str,
    scratch_root: str | Path,
    assert_outcomes: bool,
    overlays: list[Path],
    timeout_seconds: int,
    pack: str | None = None,
    pack_pipeline_id: str | None = None,
    preparations: Sequence[str] = (),
) -> dict[str, Any]:
    """Run one exercise through ``artalized-engine exercise run`` and return its JSON report.

    ``pack`` runs a file that sits outside its pack (a scratch variant of a
    pack-registered pipeline) under that pack's identity; ``pack_pipeline_id``
    names the shipped pipeline it stands in for when its own id differs.

    Commit signing is off in the fixture repo. Each operator-supplied command in
    ``preparations`` runs through the engine's ``--prepare`` route (a command line
    the engine runs with the repo path appended and the exercise identity exported);
    the engine refuses it for a step inside the sandbox.

    The scratch workspace is always kept: the caller reads the run's state
    database (usage ledger) and workspace back from the report.
    """
    command = [
        _ENGINE, "exercise", "run", str(pipeline_path), name,
        "--workspace", str(workspace),
        "--scratch-root", str(scratch_root),
        "--keep-workspace",
        "--unsigned-commits",
        "--format", "json",
    ]
    if binding_profile:
        command += ["--binding-profile", binding_profile]
    command += _pack_options(pack, pack_pipeline_id)
    if not assert_outcomes:
        command.append("--no-assert")
    for overlay in overlays:
        command += ["--overlay", str(overlay)]
    for preparation in preparations:
        command += ["--prepare", preparation]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, check=False, timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        raise ExerciseError(f"exercise {name!r} exceeded {timeout_seconds}s wall-clock cap") from exc
    try:
        reports = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise ExerciseRejected(
            f"exercise {name!r} produced no report: {(completed.stderr or completed.stdout).strip()}"
        ) from exc
    return reports[0]
