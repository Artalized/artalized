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

"""Driver for the skill-to-pipeline pipeline's script nodes.

Each node names its step through the `step` input, read the way the improver's driver reads it.
Steps:

- `validate`: refuse a skill path without `SKILL.md`, a missing or unreadable exercises file, or an
  exercises file with a node-scoped assertion (one the node-less baseline could never pass), an
  improver input the nested improver would refuse, or a blank token budget it could not derive; output the seed text and destination for the
  pipeline generator.
- `stage`: after the generator wrote the pipeline, place the exercises file beside it, synthesize
  the baseline pipeline and stage the skill beside it.
- `report`: render the closing report from the improver's findings file.

A node-scoped assertion is a check whose body carries a `node` or `nodes` key, or an exercise's
`branch` (it names a decision node). Nothing here names any
framework other than Artalized.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_budget as budget_mod  # noqa: E402
import improver_exercises as exercises_mod  # noqa: E402
import improver_findings as findings_mod  # noqa: E402
import improver_inputs as inputs_mod  # noqa: E402
import skill_baseline as baseline_mod  # noqa: E402
import skill_report as report_mod  # noqa: E402

_PIPELINES_DIRECTORY = Path(".artalized") / "pipelines"
_REPORT_SUFFIX = ".skill-vetting-report.md"


class DriverError(Exception):
    """A refusal reported on stderr with a non-zero exit."""


def _read_inputs() -> dict[str, str]:
    input_file = os.environ.get("ARTALIZED_INPUT_FILE")
    return json.loads(Path(input_file).read_text(encoding="utf-8")) if input_file else {}


def _write_outputs(outputs: dict[str, Any]) -> None:
    output_file = os.environ.get("ARTALIZED_OUTPUT_FILE")
    if not output_file:
        raise DriverError("$ARTALIZED_OUTPUT_FILE is not set")
    Path(output_file).write_text(json.dumps(outputs), encoding="utf-8")


def _workspace() -> Path:
    root = os.environ.get("ARTALIZED_WORKSPACE_ROOT")
    if not root:
        raise DriverError("$ARTALIZED_WORKSPACE_ROOT is not set")
    return Path(root).resolve()


def _resolve(workspace: Path, value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else workspace / path


def _skill_directory(workspace: Path, skill_path: str) -> Path:
    if not skill_path:
        raise DriverError("skill_path is required")
    directory = _resolve(workspace, skill_path)
    if not (directory / baseline_mod.SKILL_FILE_NAME).is_file():
        raise DriverError(f"skill_path {skill_path!r} holds no {baseline_mod.SKILL_FILE_NAME}")
    return directory


def node_scoped_checks(exercises_document: dict[str, Any]) -> list[str]:
    """`<exercise>: <check type>` or `<exercise>: branch` for every assertion that names a node."""
    found = []
    for name, body in (exercises_document.get("exercises") or {}).items():
        if body.get("branch") is not None:
            found.append(f"{name}: branch")
        for check in body.get("checks", []):
            if "node" in check or "nodes" in check:
                found.append(f"{name}: {check.get('type')}")
    return found


def _exercises_document(workspace: Path, exercises_path: str) -> tuple[Path, dict[str, Any]]:
    if not exercises_path:
        raise DriverError("exercises_path is required")
    path = _resolve(workspace, exercises_path)
    if not path.is_file():
        raise DriverError(f"exercises_path {exercises_path!r} is not an existing file")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise DriverError(f"exercises_path {exercises_path!r} is not valid JSON: {exc}") from exc
    scoped = node_scoped_checks(document)
    if scoped:
        raise DriverError(
            f"exercises_path {exercises_path!r} has node-scoped checks a node-less baseline can never "
            f"pass ({'; '.join(scoped)}); use run status, file, git or gh-call checks"
        )
    return path, document


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "skill"


def _require_derivable_budget(
    exercises_path: Path, exercises_document: dict[str, Any], destination: Path,
    *, iteration_cap: int, runs_per_variant: int,
) -> None:
    """Refuse a blank token budget the improver would refuse after the generator dialogue was paid for.

    The improver derives a blank budget from the measured costs of an earlier vetting of the same
    pipeline with the same exercises. A script node is not told the binding it runs on, so a mock
    run needs an explicit budget too.
    """
    budget, reason = None, "this skill's pipeline has not been vetted before"
    if destination.is_file():
        placed = exercises_mod.placed_exercises_text(exercises_document, exercises_path.parent)
        selection = {
            "exercises_hash": f"sha256:{hashlib.sha256(placed.encode('utf-8')).hexdigest()}",
            "runs_per_variant": runs_per_variant,
        }
        budget, reason = budget_mod.derive_budget(
            selection, findings_mod.load(findings_mod.findings_path(destination)),
            baseline_cached=False, iteration_cap=iteration_cap, target_measurement=True,
        )
    if budget is None:
        raise DriverError(f"token_budget is required: a blank budget cannot be derived, because {reason}")


def cmd_validate() -> int:
    inputs = _read_inputs()
    workspace = _workspace()
    skill_directory = _skill_directory(workspace, inputs.get("skill_path", ""))
    exercises_path, exercises_document = _exercises_document(workspace, inputs.get("exercises_path", ""))
    destination = (_PIPELINES_DIRECTORY / f"{_slug(baseline_mod.skill_name(skill_directory))}.yaml").as_posix()
    iteration_cap = inputs_mod.iteration_cap(inputs.get("iteration_cap", ""))
    runs_per_variant = inputs_mod.runs_per_variant(inputs.get("runs_per_variant", ""))
    if inputs_mod.token_budget(inputs.get("token_budget", "")) is None:
        _require_derivable_budget(
            exercises_path, exercises_document, workspace / destination,
            iteration_cap=iteration_cap, runs_per_variant=runs_per_variant,
        )
    seed_text = (
        f"Design a pipeline from the skill at {skill_directory}. "
        f"Write the pipeline to {destination} (workspace-relative) when it is approved."
    )
    _write_outputs({"seed_text": seed_text, "destination": destination})
    return 0


def _write_bindings(workspace: Path, baseline_id: str) -> None:
    """Wire the baseline's one agent node: the real tool on `default`, the scripted mock agent on `mock`."""
    directory = workspace / ".artalized" / "bindings"
    directory.mkdir(parents=True, exist_ok=True)
    for profile, ai_tool in (("default", "claude"), ("mock", "artalized-mock-agent")):
        binding = {"binding": {"pipeline": baseline_id, "profile": profile, "ai_tool": ai_tool}}
        (directory / f"{baseline_id}.{profile}.binding.yaml").write_text(
            yaml.safe_dump(binding, sort_keys=False), encoding="utf-8"
        )


def cmd_stage() -> int:
    inputs = _read_inputs()
    workspace = _workspace()
    skill_directory = _skill_directory(workspace, inputs.get("skill_path", ""))
    exercises_path, exercises_document = _exercises_document(workspace, inputs.get("exercises_path", ""))
    generated_path = _resolve(workspace, inputs.get("destination", ""))
    if not generated_path.is_file():
        raise DriverError(f"the pipeline generator wrote no pipeline at {inputs.get('destination')!r}")
    generated_document = yaml.safe_load(generated_path.read_text(encoding="utf-8"))
    exercises_mod.exercises_file_for(generated_path).write_text(
        exercises_mod.placed_exercises_text(exercises_document, exercises_path.parent), encoding="utf-8"
    )

    baseline = baseline_mod.synthesize_baseline(skill_directory, generated_document)
    baseline_path = generated_path.parent / f"{baseline.pipeline_id}.yaml"
    baseline_path.write_text(baseline.yaml_text, encoding="utf-8")
    staged = workspace / baseline_mod.staged_skill_directory(baseline.pipeline_id)
    if staged.exists():
        shutil.rmtree(staged)
    shutil.copytree(skill_directory, staged)
    _write_bindings(workspace, baseline.pipeline_id)
    _write_outputs({
        "target_id": generated_document["pipeline"]["id"],
        "baseline_id": baseline.pipeline_id,
        "generated_path": str(generated_path),
        "baseline_path": str(baseline_path),
        "target_hash": findings_mod.content_hash(generated_path),
        "baseline_tier": baseline.model_tier or "",
        "baseline_tiers": json.dumps(list(baseline.tiers_seen)),
    })
    return 0


def cmd_report() -> int:
    inputs = _read_inputs()
    generated_path = Path(inputs["generated_path"])
    findings_path = findings_mod.findings_path(generated_path)
    if not findings_path.is_file():
        raise DriverError(f"the improver left no findings file at {findings_path}")
    try:
        comparison = findings_mod.delivered_comparison(
            findings_mod.load(findings_path),
            target_hash=inputs["target_hash"],
            baseline_hash=findings_mod.content_hash(inputs["baseline_path"]),
            delivered_hash=findings_mod.content_hash(generated_path),
            applied=inputs["applied"] == "true",
        )
    except ValueError as exc:
        raise DriverError(str(exc)) from exc
    report = report_mod.render_report(
        yaml.safe_load(generated_path.read_text(encoding="utf-8")), comparison,
        baseline_tiers=json.loads(inputs["baseline_tiers"]), baseline_tier=inputs["baseline_tier"],
    )
    generated_path.with_name(generated_path.stem + _REPORT_SUFFIX).write_text(report, encoding="utf-8")
    _write_outputs({"report": report})
    return 0


_COMMANDS = {"validate": cmd_validate, "stage": cmd_stage, "report": cmd_report}


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    command = argv[0] if argv else os.environ.get("ARTALIZED_INPUT_step", "")
    if command not in _COMMANDS:
        print(f"skill_to_pipeline: unknown command {command!r}", file=sys.stderr)
        return 1
    try:
        return _COMMANDS[command]()
    except (DriverError, inputs_mod.InputError) as exc:
        print(f"skill_to_pipeline {command}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
