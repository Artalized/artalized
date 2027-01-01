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

"""Pipeline-node driver for the run-fix-helper pipeline (REQ-PLATFORM-083).

Every `script` node of `packs/artalized/pipelines/run-fix-helper.yaml` calls this one file and
names its step through the ``step`` input key, as the editor fix helper's driver does. Each
step reads the node's resolved ``input:`` map from ``$ARTALIZED_INPUT_FILE`` and writes its
typed ``outputs:`` as JSON to ``$ARTALIZED_OUTPUT_FILE``.

Only ``apply`` writes to the workspace, and only after the review gate approved, so a rejected
or abandoned run leaves the workspace byte-identical. ``apply`` writes a ``diff`` remedy and
nothing else: an ``inputs`` remedy writes nothing and a ``grant`` remedy only carries the
command the owner runs.

The helper's result JSON (the ``proposal`` the gate shows and the ``result`` ``apply`` emits) is
the contract the CLI consumes::

    {label, cause, remedy: {kind: diff|inputs|grant, ...} | null, applied, file,
     followup: {kind: continue|new_trigger, ...} | null}
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
from pathlib import Path
from typing import Any

_PACK_NODES_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_PACK_NODES_DIR / "editor-fix-helper" / "scripts"))
sys.path.insert(0, str(_PACK_NODES_DIR / "pipeline-edit-common" / "scripts"))

import fix_helper_pipeline as editor_driver  # noqa: E402
import pipeline_edit_common as edit_common_mod  # noqa: E402

DriverError = editor_driver.DriverError

_LABEL_FIX = "fix_proposed"
_LABEL_EXPLANATION = "explanation_only"
_KIND_DIFF = "diff"
_KIND_INPUTS = "inputs"
_KIND_GRANT = "grant"
_KIND_NONE = "none"
_REMEDY_KINDS = (_KIND_DIFF, _KIND_INPUTS, _KIND_GRANT)
_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]+$")
_COPIES_PREFIX = ".artalized/pipelines/"
_PACK_PREFIXES = (".artalized/packs/", ".artalized/packs-fetched/")


def _workspace_root() -> Path:
    return editor_driver._workspace_root()


def _read_failure_context(workspace: Path, context_file: str) -> dict[str, Any]:
    """Load the failure context file; it must be a regular file inside the workspace."""
    if not context_file:
        raise DriverError("failure_context_file is empty")
    candidate = Path(context_file)
    resolved = (candidate if candidate.is_absolute() else workspace / candidate).resolve()
    try:
        resolved.relative_to(workspace)
    except ValueError as error:
        raise DriverError(
            f"failure_context_file {context_file!r} is outside the workspace"
        ) from error
    if not resolved.is_file():
        raise DriverError(f"failure context file not found: {context_file}")
    try:
        context = json.loads(resolved.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise DriverError(f"failure context file is not valid JSON: {error}") from error
    if not isinstance(context, dict):
        raise DriverError("failure context file does not hold a JSON object")
    return context


def cmd_stage() -> int:
    inputs = editor_driver._read_inputs()
    context = _read_failure_context(_workspace_root(), inputs.get("failure_context_file", ""))
    editor_driver._write_outputs(
        {
            "failure_context": json.dumps(context),
            "failure_reason": str(context.get("failure_reason") or ""),
        }
    )
    print(f"staged failure context for node {context.get('node_id')}")
    return 0


def _relative_to_workspace(workspace: Path, raw_path: str | None) -> str | None:
    """The workspace-relative posix form of ``raw_path``, or None when it lies outside."""
    relative = None
    if raw_path:
        candidate = Path(raw_path)
        absolute = candidate if candidate.is_absolute() else workspace / candidate
        try:
            relative = absolute.resolve().relative_to(workspace).as_posix()
        except ValueError:
            relative = None
    return relative


def _is_pack_path(relative: str | None) -> bool:
    return relative is not None and relative.startswith(_PACK_PREFIXES)


def _resolve_write_target(workspace: Path, relative_path: str) -> tuple[Path, str]:
    """Validate a diff target and return ``(absolute path, workspace-relative posix path)``.

    Refuses anything that could write outside the editable project files: empty, absolute,
    ``..``, pack addresses, symlink escapes, directories and the read-only pack locations.
    """
    if not relative_path:
        raise DriverError("the remedy names no file")
    candidate = Path(relative_path)
    if (
        candidate.is_absolute()
        or ".." in candidate.parts
        or re.match(r"^[A-Za-z0-9_.-]+:", relative_path)
    ):
        raise DriverError(f"remedy file {relative_path!r} must be workspace-relative without '..'")
    resolved = (workspace / candidate).resolve()
    try:
        relative = resolved.relative_to(workspace).as_posix()
    except ValueError as error:
        raise DriverError(
            f"remedy file {relative_path!r} resolves outside the workspace"
        ) from error
    if _is_pack_path(relative):
        raise DriverError(f"remedy file {relative_path!r} is inside a read-only pack")
    if resolved.is_dir():
        raise DriverError(f"remedy file {relative_path!r} is a directory")
    return resolved, relative


def _decoded_edit(edit_text: str) -> list[Any] | None:
    return editor_driver._decode_edit_operations(edit_text) if edit_text else None


def _decoded_inputs(corrected_text: str) -> dict[str, Any] | None:
    decoded = None
    if corrected_text:
        try:
            parsed = json.loads(corrected_text)
        except json.JSONDecodeError:
            parsed = None
        decoded = parsed if isinstance(parsed, dict) and parsed else None
    return decoded


def _valid_name(value: str) -> bool:
    return bool(value) and bool(_NAME_PATTERN.match(value))


def _present_remedies(inputs: dict[str, str]) -> set[str]:
    """The remedy kinds whose payload the agent actually wrote.

    An unwritten optional output can arrive as stray text, so each payload is recognized only
    in its own strict shape: a non-empty edit list, a non-empty object, or a capability and a
    pack that are both plain names.
    """
    present: set[str] = set()
    if _decoded_edit(inputs.get("edit", "")):
        present.add(_KIND_DIFF)
    if _decoded_inputs(inputs.get("corrected_inputs", "")):
        present.add(_KIND_INPUTS)
    if _valid_name(inputs.get("capability", "")) and _valid_name(inputs.get("pack", "")):
        present.add(_KIND_GRANT)
    return present


def _validated_remedy_kind(inputs: dict[str, str]) -> tuple[str, str]:
    """Return ``(label, remedy_kind)``, refusing an answer that is not exactly one remedy or none."""
    label = inputs.get("label", "")
    kind = inputs.get("remedy_kind", "")
    if label not in (_LABEL_FIX, _LABEL_EXPLANATION):
        raise DriverError(f"label must be {_LABEL_FIX} or {_LABEL_EXPLANATION}, got {label!r}")
    present = _present_remedies(inputs)
    if label == _LABEL_EXPLANATION:
        if present:
            raise DriverError("an explanation_only result carries no remedy")
        kind = _KIND_NONE
    else:
        if kind not in _REMEDY_KINDS:
            raise DriverError(
                f"remedy_kind must be one of {', '.join(_REMEDY_KINDS)}, got {kind!r}"
            )
        if present - {kind}:
            raise DriverError(
                f"a result carries exactly one remedy; got {kind} and {', '.join(sorted(present - {kind}))}"
            )
    return label, kind


def _explanation(cause: str, note: str) -> dict[str, Any]:
    return {
        "label": _LABEL_EXPLANATION,
        "cause": f"{cause}\n\n{note}".strip(),
        "remedy": None,
        "followup": None,
    }


def _diff_target(
    inputs: dict[str, str], context: dict[str, Any], workspace: Path
) -> dict[str, Any]:
    """Where a diff remedy is written, and the text it applies to.

    A first-party pack's pipeline YAML has an editable copy under ``.artalized/pipelines/``
    (the diff goes there, never to the pack); a first-party pack's script has none, so the
    result becomes an explanation naming it.
    """
    pipeline = context.get("pipeline") or {}
    script = context.get("script") or {}
    target_kind = inputs.get("target", "")
    if target_kind not in ("pipeline", "script"):
        target_kind = "script" if script.get("path") else "pipeline"
    source = script if target_kind == "script" else pipeline
    source_relative = _relative_to_workspace(workspace, source.get("path"))
    pack_owned = bool(source.get("first_party_pack")) or _is_pack_path(source_relative)
    outcome: dict[str, Any] = {"pack_owned": pack_owned, "target_kind": target_kind}
    if target_kind == "script" and pack_owned:
        outcome["refusal"] = (
            f"The script {source.get('path')} belongs to a first-party pack and has no editable copy."
        )
    elif not source.get("path"):
        raise DriverError(f"the failed run recorded no {target_kind} file to change")
    elif pack_owned:
        relative = _COPIES_PREFIX + Path(str(source["path"])).name
        outcome.update(relative=relative, redirected=True, context_text=source.get("yaml") or "")
    elif source_relative is None:
        raise DriverError(f"the {target_kind} file {source.get('path')} is outside the workspace")
    else:
        outcome.update(
            relative=source_relative,
            redirected=False,
            context_text=(source.get("yaml") if target_kind == "pipeline" else source.get("text"))
            or "",
        )
    return outcome


def _followup(kind: str, context: dict[str, Any], remedy: dict[str, Any]) -> dict[str, Any]:
    """What the person is offered after the remedy, because a continuation inherits the source
    run's inputs and pipeline: a diff to the file the run resolved continues it; everything
    else is a new trigger."""
    run_inputs = context.get("run_inputs") or {}
    config = (context.get("pipeline") or {}).get("config")
    followup: dict[str, Any]
    if kind == _KIND_DIFF and not remedy.get("redirected"):
        followup = {
            "kind": "continue",
            "run_id": context.get("failed_run_id"),
            "expected_difference": remedy["file"],
            "accept_workspace_changes": False,
            "requires_confirmation": True,
        }
    elif kind == _KIND_DIFF:
        followup = {"kind": "new_trigger", "pipeline": remedy["file"], "inputs": run_inputs}
    elif kind == _KIND_INPUTS:
        followup = {
            "kind": "new_trigger",
            "pipeline": config,
            "inputs": {**run_inputs, **remedy["inputs"]},
        }
    else:
        followup = {
            "kind": "new_trigger",
            "pipeline": config,
            "inputs": run_inputs,
            "after": remedy["command"],
        }
    return followup


def _diff_remedy(
    inputs: dict[str, str], context: dict[str, Any], workspace: Path
) -> dict[str, Any]:
    """Build the diff remedy and the text ``apply`` writes, or an explanation when none is safe."""
    target = _diff_target(inputs, context, workspace)
    if "refusal" in target:
        return _explanation(inputs.get("cause", ""), target["refusal"])
    resolved, relative = _resolve_write_target(workspace, target["relative"])
    base_text = ""
    base_sha256 = editor_driver._ABSENT_SHA
    if resolved.is_file():
        raw = resolved.read_bytes()
        base_text = raw.decode("utf-8")
        base_sha256 = editor_driver._sha256(raw)
    document = base_text if resolved.is_file() else target["context_text"]

    feedback = editor_driver._reviewer_feedback()
    edited_content = editor_driver._edited_content_from_feedback(feedback)
    if edited_content is not None:
        proposed_content = edited_content
    else:
        proposed_content = editor_driver._initial_proposed_content(inputs, document, relative)
    if proposed_content == base_text and resolved.is_file():
        raise DriverError("the proposed diff changes nothing")

    labels = {"fromfile": f"a/{relative}", "tofile": f"b/{relative}"}
    remedy = {
        "kind": _KIND_DIFF,
        "file": relative,
        "summary": inputs.get("summary", ""),
        "diff": edit_common_mod.unified_diff_from_text(base_text, proposed_content, **labels),
        "redirected": target["redirected"],
        "target": target["target_kind"],
    }
    return {
        "remedy": remedy,
        "proposed_content": proposed_content,
        "base_sha256": base_sha256,
        "edited": edited_content is not None,
    }


def _other_remedy(kind: str, inputs: dict[str, str]) -> dict[str, Any]:
    if kind == _KIND_INPUTS:
        remedy = {
            "kind": _KIND_INPUTS,
            "summary": inputs.get("summary", ""),
            "inputs": _decoded_inputs(inputs.get("corrected_inputs", "")),
        }
    else:
        command = "artalized pack grant --capability {} --pack {}".format(
            shlex.quote(inputs["capability"]), shlex.quote(inputs["pack"])
        )
        remedy = {
            "kind": _KIND_GRANT,
            "summary": inputs.get("summary", ""),
            "capability": inputs["capability"],
            "pack": inputs["pack"],
            "command": command,
        }
    return {"remedy": remedy}


def cmd_render() -> int:
    inputs = editor_driver._read_inputs()
    workspace = _workspace_root()
    context = json.loads(inputs["failure_context"])
    label, kind = _validated_remedy_kind(inputs)
    cause = inputs.get("cause", "")

    proposal: dict[str, Any]
    if kind == _KIND_NONE:
        proposal = _explanation(cause, "No safe automatic fix exists for this failure.")
    else:
        if kind == _KIND_DIFF:
            built = _diff_remedy({**inputs, "cause": cause}, context, workspace)
        else:
            built = _other_remedy(kind, inputs)
        if built.get("remedy") is None:
            proposal = built
        else:
            proposal = {
                "label": label,
                "cause": cause,
                "remedy": built["remedy"],
                "followup": _followup(kind, context, built["remedy"]),
                **{key: value for key, value in built.items() if key != "remedy"},
            }
    proposal["failed_run_id"] = context.get("failed_run_id")
    proposal["node_id"] = context.get("node_id")
    editor_driver._write_outputs({"proposal": json.dumps(proposal)})
    print(f"rendered {proposal['label']} proposal for node {context.get('node_id')}")
    return 0


def _result(proposal: dict[str, Any], applied: bool, file: str) -> dict[str, Any]:
    return {
        "label": proposal.get("label"),
        "cause": proposal.get("cause"),
        "remedy": proposal.get("remedy"),
        "applied": applied,
        "file": file,
        "followup": proposal.get("followup"),
    }


def _parse_proposal(upstream_output: str) -> dict[str, Any]:
    """Accept the proposal JSON itself or the `{"proposal": "<json>"}` wrapper the gate may forward."""
    try:
        parsed = json.loads(upstream_output)
        if isinstance(parsed, dict) and isinstance(parsed.get("proposal"), str):
            parsed = json.loads(parsed["proposal"])
    except json.JSONDecodeError as error:
        raise DriverError(f"approved proposal is not valid JSON: {error}") from error
    if not isinstance(parsed, dict) or "label" not in parsed:
        raise DriverError("approved proposal has no label")
    return parsed


def cmd_apply() -> int:
    inputs = editor_driver._read_inputs()
    workspace = _workspace_root()
    proposal = _parse_proposal(inputs.get("upstream_output", ""))
    remedy = proposal.get("remedy") or {}
    applied = False
    file = ""

    if remedy.get("kind") == _KIND_DIFF:
        if not isinstance(proposal.get("proposed_content"), str):
            raise DriverError("approved proposal has no proposed_content")
        target, relative = _resolve_write_target(workspace, remedy.get("file", ""))
        current_sha = (
            editor_driver._sha256(target.read_bytes())
            if target.is_file()
            else editor_driver._ABSENT_SHA
        )
        if current_sha != proposal.get("base_sha256"):
            raise DriverError(
                f"target changed since the proposal was made: {relative} (nothing written)"
            )
        editor_driver._write_atomically(target, proposal["proposed_content"])
        applied, file = True, relative

    result = _result(proposal, applied, file)
    editor_driver._write_outputs(
        {
            "result": json.dumps(result),
            "applied": "true" if applied else "false",
            "file": file,
        }
    )
    print(f"applied fix to {file}" if applied else "nothing written")
    return 0


_COMMANDS = {"stage": cmd_stage, "render": cmd_render, "apply": cmd_apply}


def main(argv: list[str] | None = None) -> int:
    """Dispatch to a step named by argv (direct/test use) or the ``step`` input key."""
    argv = argv if argv is not None else sys.argv[1:]
    command = argv[0] if argv else os.environ.get("ARTALIZED_INPUT_step", "")
    if command not in _COMMANDS:
        print(f"run_fix_helper_pipeline: unknown command {command!r}", file=sys.stderr)
        return 1
    try:
        return _COMMANDS[command]()
    except DriverError as error:
        print(f"run_fix_helper_pipeline {command}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
