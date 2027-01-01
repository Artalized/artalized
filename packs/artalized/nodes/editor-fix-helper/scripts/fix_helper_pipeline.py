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

"""Pipeline-node driver for the editor-fix-helper pipeline (REQ-UI-104).

Every `script` node of `packs/artalized/pipelines/editor-fix-helper.yaml` calls
this one file and names its step through the ``step`` input key, exactly as the
pipeline improver's driver does. Each step reads the node's resolved ``input:``
map from ``$ARTALIZED_INPUT_FILE`` and writes its typed ``outputs:`` as JSON to
``$ARTALIZED_OUTPUT_FILE``.

Only ``apply`` writes to the workspace, and only after the review gate approved.
``stage`` and ``render`` are read-only, which is what keeps a rejected or
abandoned run byte-identical.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import pipeline_edit_common as edit_common_mod  # noqa: E402

_WORKSPACE_ENV = "ARTALIZED_WORKSPACE_ROOT"
_ADDITIONAL_CONTEXT_ENV = "ARTALIZED_ADDITIONAL_CONTEXT"
_INPUT_FILE_ENV = "ARTALIZED_INPUT_FILE"
_OUTPUT_FILE_ENV = "ARTALIZED_OUTPUT_FILE"

_ERROR_CLASSES = ("schema_validation", "malformed_mapping_json", "invalid_edge_target", "read_only_pack")
_READ_ONLY_CLASS = "read_only_pack"
_ABSENT_SHA = "absent"
_EDITABLE_PIPELINES_PREFIX = ".artalized/pipelines/"
_PACK_PREFIXES = (".artalized/packs/", ".artalized/packs-fetched/")
_PACK_ADDRESS_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+:")
_PIPELINE_SUFFIXES = (".yaml", ".yml")


class DriverError(Exception):
    """Raised for any refusal this driver reports on stderr with a non-zero exit."""


def _read_inputs() -> dict[str, str]:
    input_file = os.environ.get(_INPUT_FILE_ENV)
    if not input_file:
        return {}
    return json.loads(Path(input_file).read_text(encoding="utf-8"))


def _write_outputs(outputs: dict[str, Any]) -> None:
    output_file = os.environ.get(_OUTPUT_FILE_ENV)
    if not output_file:
        raise DriverError(f"${_OUTPUT_FILE_ENV} is not set")
    Path(output_file).write_text(json.dumps(outputs), encoding="utf-8")


def _workspace_root() -> Path:
    root = os.environ.get(_WORKSPACE_ENV)
    if not root:
        raise DriverError(f"${_WORKSPACE_ENV} is not set")
    return Path(root).resolve()


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _resolve_target(workspace: Path, error_class: str, target_path: str) -> tuple[Path, str]:
    """Validate ``target_path`` and return ``(absolute path, workspace-relative posix path)``.

    Refuses anything that could write outside the editable project files: empty,
    absolute, ``..``, pack addresses, symlink escapes, and the read-only pack
    locations. A ``read_only_pack`` fix may only target the user's own copy.
    """
    if error_class not in _ERROR_CLASSES:
        raise DriverError(f"unknown error_class {error_class!r}; expected one of {', '.join(_ERROR_CLASSES)}")
    if not target_path:
        raise DriverError("target_path is empty")
    if _PACK_ADDRESS_PATTERN.match(target_path):
        raise DriverError(f"target_path {target_path!r} is a pack address, not a workspace file")
    candidate = Path(target_path)
    if candidate.is_absolute() or ".." in candidate.parts:
        raise DriverError(f"target_path {target_path!r} must be workspace-relative without '..'")

    resolved = (workspace / candidate).resolve()
    try:
        relative = resolved.relative_to(workspace).as_posix()
    except ValueError as error:
        raise DriverError(f"target_path {target_path!r} resolves outside the workspace") from error

    if any(relative.startswith(prefix) for prefix in _PACK_PREFIXES):
        raise DriverError(f"target_path {target_path!r} is inside a read-only pack; fix the editable copy instead")
    if error_class == _READ_ONLY_CLASS and not relative.startswith(_EDITABLE_PIPELINES_PREFIX):
        raise DriverError(
            f"a read_only_pack fix must target the editable copy under {_EDITABLE_PIPELINES_PREFIX}, got {relative!r}"
        )
    if resolved.is_dir():
        raise DriverError(f"target_path {target_path!r} is a directory")
    return resolved, relative


def cmd_stage() -> int:
    inputs = _read_inputs()
    workspace = _workspace_root()
    error_class = inputs.get("error_class", "")
    resolved, relative = _resolve_target(workspace, error_class, inputs.get("target_path", ""))

    if resolved.is_file():
        raw = resolved.read_bytes()
        base_text = raw.decode("utf-8")
        base_sha256 = _sha256(raw)
    else:
        base_text = ""
        base_sha256 = _ABSENT_SHA

    _write_outputs({
        "target_path": relative,
        "base_text": base_text,
        "base_sha256": base_sha256,
        "document": inputs.get("document") or base_text,
        "error_class": error_class,
        "error_message": inputs.get("error_message", ""),
    })
    print(f"staged fix for {relative}")
    return 0


def _navigate(container: Any, key_path: list[Any]) -> Any:
    current = container
    for key in key_path:
        try:
            current = current[key]
        except (KeyError, IndexError, TypeError) as error:
            raise DriverError(f"edit path {key_path!r} does not exist in the document") from error
    return current


def _parse_structured(text: str, relative_path: str) -> Any:
    import yaml

    try:
        return json.loads(text) if relative_path.endswith(".json") else yaml.safe_load(text)
    except Exception as error:  # noqa: BLE001 - any parse failure is reported as an unusable document
        raise DriverError(f"cannot apply a structured edit: {relative_path} does not parse ({error})") from error


def _serialize_structured(document: Any, relative_path: str) -> str:
    import yaml

    if relative_path.endswith(".json"):
        return json.dumps(document, indent=2) + "\n"
    return yaml.safe_dump(document, sort_keys=False)


def _apply_set_or_delete(text: str, operation: dict[str, Any], relative_path: str) -> str:
    key_path = operation.get("path")
    if not isinstance(key_path, list) or not key_path:
        raise DriverError(f"{operation.get('op')} requires a non-empty 'path' list")
    document = _parse_structured(text, relative_path)
    parent = _navigate(document, key_path[:-1])
    last_key = key_path[-1]
    if operation["op"] == "delete":
        _navigate(parent, [last_key])
        del parent[last_key]
    elif isinstance(parent, (dict, list)):
        if isinstance(parent, list):
            _navigate(parent, [last_key])
        parent[last_key] = operation.get("value")
    else:
        raise DriverError(f"edit path {key_path!r} does not address a mapping or list")
    return _serialize_structured(document, relative_path)


def _apply_operation(text: str, operation: Any, relative_path: str) -> str:
    if not isinstance(operation, dict) or "op" not in operation:
        raise DriverError(f"malformed edit operation: {operation!r}")
    kind = operation["op"]
    if kind == "replace_text":
        old, new = operation.get("old"), operation.get("new")
        if not isinstance(old, str) or not isinstance(new, str) or not old:
            raise DriverError("replace_text requires non-empty string 'old' and string 'new'")
        occurrences = text.count(old)
        if occurrences != 1:
            raise DriverError(f"replace_text 'old' must occur exactly once in the document, found {occurrences}")
        return text.replace(old, new)
    if kind in ("set", "delete"):
        return _apply_set_or_delete(text, operation, relative_path)
    raise DriverError(f"unknown edit op {kind!r}")


def _apply_edit(document: str, operations: list[Any], relative_path: str) -> str:
    text = document
    for operation in operations:
        text = _apply_operation(text, operation, relative_path)
    return text


_FEEDBACK_MARKER = "revise your output accordingly:\n\n"


def _reviewer_feedback() -> str:
    """The reviewer's own text. The engine may wrap it in a directive; strip that wrapper."""
    context = os.environ.get(_ADDITIONAL_CONTEXT_ENV, "")
    return context.split(_FEEDBACK_MARKER, 1)[1] if _FEEDBACK_MARKER in context else context


def _edited_content_from_feedback(feedback: str) -> str | None:
    """The reviewer's hand-edited text from the reject loop-back, or None for anything else."""
    decoder = json.JSONDecoder()
    for start, character in enumerate(feedback):
        if character != "{":
            continue
        try:
            parsed, _ = decoder.raw_decode(feedback, start)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and isinstance(parsed.get("edited_content"), str):
            return parsed["edited_content"]
    return None


def _decode_edit_operations(edit_text: str) -> list[Any] | None:
    """Decode ``edit`` into its list of operations, or None when it carries none.

    The contract types ``edit`` as a list, and ``$ARTALIZED_INPUT_FILE`` carries
    every resolved value as text, so a written ``edit`` arrives as the JSON
    encoding of that list and is decoded exactly once. Node-exit validation
    refuses any other value an agent writes, so text that is not a JSON list
    can only be an unwritten optional output resolved to the agent's stdout. A
    JSON string holding JSON text (a double-encoded list) is not a list either,
    and is never decoded a second time.
    """
    try:
        decoded = json.loads(edit_text)
    except json.JSONDecodeError:
        return None
    return decoded if isinstance(decoded, list) else None


def _initial_proposed_content(inputs: dict[str, str], document: str, relative_path: str) -> str:
    """Resolve the agent's proposal into full file text.

    A decoded ``edit`` list is authoritative, and an empty list proposes no
    change. Otherwise ``proposed_content`` is used, and when that is absent too
    the refusal names the shape ``edit`` must have.
    """
    proposed_content = inputs.get("proposed_content", "")
    edit_text = inputs.get("edit", "")
    operations = _decode_edit_operations(edit_text) if edit_text else None
    if operations is not None:
        return _apply_edit(document, operations, relative_path)
    if proposed_content:
        return proposed_content
    if edit_text:
        raise DriverError("edit must be a list of operations; nothing proposed")
    raise DriverError("the propose agent returned neither proposed_content nor edit")


def cmd_render() -> int:
    inputs = _read_inputs()
    relative_path = inputs["target_path"]
    document = inputs.get("document", "")
    base_text = inputs.get("base_text", "")

    feedback = _reviewer_feedback()
    edited_content = _edited_content_from_feedback(feedback)
    rationale = inputs.get("rationale", "")
    if edited_content is not None:
        proposed_content = edited_content
    else:
        proposed_content = _initial_proposed_content(inputs, document, relative_path)
        if feedback:
            rationale = f"{rationale}\n\nReviewer feedback: {feedback}"

    labels = {"fromfile": f"a/{relative_path}", "tofile": f"b/{relative_path}"}
    proposal = {
        "error_class": inputs.get("error_class", ""),
        "error_message": inputs.get("error_message", ""),
        "file": relative_path,
        "field": inputs.get("field", ""),
        "summary": inputs.get("summary", ""),
        "rationale": rationale,
        "diff": edit_common_mod.unified_diff_from_text(document, proposed_content, **labels),
        "write_diff": edit_common_mod.unified_diff_from_text(base_text, proposed_content, **labels),
        "proposed_content": proposed_content,
        "base_sha256": inputs.get("base_sha256", ""),
        "edited": edited_content is not None,
    }
    _write_outputs({"proposal": json.dumps(proposal)})
    print(f"rendered proposal for {relative_path}")
    return 0


def _parse_proposal(upstream_output: str) -> dict[str, Any]:
    """Accept the proposal JSON itself or the `{"proposal": "<json>"}` wrapper the gate may forward."""
    try:
        parsed = json.loads(upstream_output)
        if isinstance(parsed, dict) and isinstance(parsed.get("proposal"), str):
            parsed = json.loads(parsed["proposal"])
    except json.JSONDecodeError as error:
        raise DriverError(f"approved proposal is not valid JSON: {error}") from error
    if not isinstance(parsed, dict) or not isinstance(parsed.get("proposed_content"), str):
        raise DriverError("approved proposal has no proposed_content")
    return parsed


def _write_atomically(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="") as stream:
            stream.write(content)
        if target.exists():
            os.chmod(temporary_name, target.stat().st_mode & 0o777)
        os.replace(temporary_name, target)
    finally:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)


def cmd_apply() -> int:
    inputs = _read_inputs()
    workspace = _workspace_root()
    proposal = _parse_proposal(inputs.get("upstream_output", ""))
    target, relative = _resolve_target(workspace, proposal.get("error_class", ""), proposal.get("file", ""))

    current_sha = _sha256(target.read_bytes()) if target.is_file() else _ABSENT_SHA
    if current_sha != proposal.get("base_sha256"):
        raise DriverError(f"target changed since the proposal was made: {relative} (nothing written)")

    _write_atomically(target, proposal["proposed_content"])

    revalidation = ""
    if relative.endswith(_PIPELINE_SUFFIXES):
        ok, report = edit_common_mod.revalidate_pipeline(target, workspace)
        revalidation = json.dumps({"ok": ok, "report": report})

    _write_outputs({"applied": "true", "file": relative, "revalidation": revalidation})
    print(f"applied fix to {relative}")
    return 0


_COMMANDS = {"stage": cmd_stage, "render": cmd_render, "apply": cmd_apply}


def main(argv: list[str] | None = None) -> int:
    """Dispatch to a step named by argv (direct/test use) or the ``step`` input key."""
    argv = argv if argv is not None else sys.argv[1:]
    command = argv[0] if argv else os.environ.get("ARTALIZED_INPUT_step", "")
    if command not in _COMMANDS:
        print(f"fix_helper_pipeline: unknown command {command!r}", file=sys.stderr)
        return 1
    try:
        return _COMMANDS[command]()
    except DriverError as error:
        print(f"fix_helper_pipeline {command}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
