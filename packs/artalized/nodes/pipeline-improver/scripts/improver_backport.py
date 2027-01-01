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

"""Carry an approved improvement of a generated pipeline back to its source.

The provenance requirement: a pipeline that declares a top-level ``provenance:`` block
(generator, sources, ``backport_handler``) is regenerated from those sources,
so an improvement applied to the generated YAML would be silently overwritten
on the next regeneration. After approval the improver hands the change to the
declared handler pipeline, has the target regenerated through the declared
provenance, and records the outcome in the findings file.

Genericity: this module only reads the provenance block. It never embeds
generator-specific logic -- the handler pipeline and the optional
``regenerate`` command are the only things that know what the generator is.

Backport contract (enforced at pipeline startup by the engine): the handler
declares inputs ``diff`` and ``findings_entry`` and outputs ``source_changes``,
``overlay`` and ``status`` (``backported`` | ``overlay-only`` |
``inexpressible``). It may also declare an optional ``regenerated_pipeline``
output holding the regenerated pipeline YAML.
"""

from __future__ import annotations

import difflib
import json
import os
import re
import sqlite3
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import yaml
from improver_blobs import resolve_output_text

STATUS_BACKPORTED = "backported"
STATUS_OVERLAY_ONLY = "overlay-only"
STATUS_INEXPRESSIBLE = "inexpressible"
VALID_STATUSES = (STATUS_BACKPORTED, STATUS_OVERLAY_ONLY, STATUS_INEXPRESSIBLE)

REGENERATION_MATCHED = "matched"
REGENERATION_MISMATCH = "mismatch"
REGENERATION_UNVERIFIED = "unverified"
REGENERATION_NOT_APPLICABLE = "not-applicable"

_OUTPUT_REFERENCE_RE = re.compile(r"^\$\{nodes\.([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\}$")
SOURCE_PATCH_ENV = "ARTALIZED_BACKPORT_SOURCE_PATCH"
_HANDLER_TIMEOUT_SECONDS = 900
# Wide context so a handler can attribute a change to the node it sits in.
_DIFF_CONTEXT_LINES = 12


class BackportError(Exception):
    """Raised when the handler or regeneration cannot be run at all."""


def read_provenance(pipeline_text: str) -> dict[str, Any] | None:
    """Return the ``provenance:`` mapping of a pipeline document, or None when it declares none."""
    document = yaml.safe_load(pipeline_text)
    pipeline = document.get("pipeline") if isinstance(document, dict) else None
    provenance = pipeline.get("provenance") if isinstance(pipeline, dict) else None
    return provenance if isinstance(provenance, dict) else None


def unified_diff(before_text: str, after_text: str, label: str) -> str:
    """Return the unified diff of the approved change to the generated pipeline."""
    return "".join(
        difflib.unified_diff(
            before_text.splitlines(keepends=True),
            after_text.splitlines(keepends=True),
            fromfile=f"a/{label}",
            tofile=f"b/{label}",
            n=_DIFF_CONTEXT_LINES,
        )
    )


def canonical_yaml(text: str) -> str:
    """Normalise YAML text so formatting-only differences do not read as a mismatch."""
    return yaml.safe_dump(yaml.safe_load(text), sort_keys=True, default_flow_style=False)


def resolve_handler_path(workspace: Path, reference: str) -> Path:
    """Resolve the handler reference through the engine's shared pack-layer resolver."""
    result = subprocess.run(
        ["artalized-engine", "resolve-pipeline", reference, "--workspace", str(workspace)],
        capture_output=True, text=True, check=False,
    )
    if result.returncode != 0:
        raise BackportError(f"backport handler {reference!r} did not resolve: {result.stderr.strip()}")
    return Path(result.stdout.strip())


def _declared_outputs(handler_path: Path) -> dict[str, str]:
    """Map each declared top-level output name to its binding expression."""
    document = yaml.safe_load(handler_path.read_text(encoding="utf-8"))
    raw_outputs = (document.get("pipeline") or {}).get("outputs") or {}
    expressions: dict[str, str] = {}
    for name, entry in raw_outputs.items():
        expressions[name] = str(entry.get("value", "") if isinstance(entry, dict) else entry).strip()
    return expressions


def _node_output_value(raw_output: str | None, key: str) -> str:
    """Read one named channel from a node's persisted output."""
    if raw_output is None:
        return ""
    try:
        parsed = json.loads(raw_output)
    except (json.JSONDecodeError, ValueError):
        return raw_output if key == "output" else ""
    if isinstance(parsed, dict):
        value = parsed.get(key, "")
        return value if isinstance(value, str) else json.dumps(value)
    return raw_output if key == "output" else ""


def _resolve_declared_outputs(
    expressions: dict[str, str], database_path: Path, run_id: str
) -> dict[str, str]:
    """Resolve the handler's declared outputs from the node outputs of one completed run.

    The caller has already established completion from the worker's exit code: the
    worker never stamps a run it did not create, so the run row's own status is not
    the signal here.
    """
    connection = sqlite3.connect(str(database_path))
    connection.row_factory = sqlite3.Row
    try:
        run_row = connection.execute("SELECT id FROM runs WHERE id = ?", (run_id,)).fetchone()
        if run_row is None:
            raise BackportError("handler run left no run record")
        node_outputs = {
            row["short_id"]: resolve_output_text(database_path, row["output"])
            for row in connection.execute(
                "SELECT short_id, output FROM node_runs WHERE run_id = ? ORDER BY rowid",
                (run_id,),
            ).fetchall()
        }
    finally:
        connection.close()
    resolved: dict[str, str] = {}
    for name, expression in expressions.items():
        match = _OUTPUT_REFERENCE_RE.match(expression)
        resolved[name] = (
            _node_output_value(node_outputs.get(match.group(1)), match.group(2)) if match else expression
        )
    return resolved


def _create_handler_run(
    workspace: Path,
    handler_path: Path,
    database_path: Path,
    diff_text: str,
    findings_entry: dict[str, Any],
) -> str:
    """Create the handler's run row through the engine and return its run id.

    The worker only executes against an existing row. This module is stdlib-only
    (it runs under the sandbox's bare interpreter), so it shells out to the
    engine's internal ``create-test-run`` command instead of importing the library.
    """
    created = subprocess.run(
        [
            "artalized-engine", "create-test-run", str(handler_path),
            "--workspace", str(workspace), "--db", str(database_path),
            "--input", f"diff={diff_text}",
            "--input", f"findings_entry={json.dumps(findings_entry, sort_keys=True)}",
        ],
        cwd=workspace, capture_output=True, text=True, check=False,
        timeout=_HANDLER_TIMEOUT_SECONDS,
    )
    if created.returncode != 0:
        raise BackportError(f"handler run could not be created: {created.stderr.strip()}")
    return created.stdout.strip()


def invoke_handler(
    workspace: Path, provenance: dict[str, Any], diff_text: str, findings_entry: dict[str, Any]
) -> dict[str, str]:
    """Run the declared handler pipeline and return its declared outputs as text."""
    handler_path = resolve_handler_path(workspace, str(provenance["backport_handler"]))
    expressions = _declared_outputs(handler_path)
    with tempfile.TemporaryDirectory(prefix="backport-") as scratch:
        database_path = Path(scratch) / "state.db"
        run_id = _create_handler_run(workspace, handler_path, database_path, diff_text, findings_entry)
        command = [
            "artalized-engine", "run", str(handler_path),
            "--workspace", str(workspace), "--db", str(database_path),
            "--run-id", run_id,
            "--input", f"diff={diff_text}",
            "--input", f"findings_entry={json.dumps(findings_entry, sort_keys=True)}",
        ]
        try:
            completed = subprocess.run(
                command, cwd=workspace, capture_output=True, text=True,
                check=False, timeout=_HANDLER_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as exc:
            raise BackportError(f"handler run exceeded {_HANDLER_TIMEOUT_SECONDS}s") from exc
        if completed.returncode != 0:
            raise BackportError(f"handler run failed: {completed.stderr.strip() or completed.stdout.strip()}")
        return _resolve_declared_outputs(expressions, database_path, run_id)


def regenerate_pipeline(
    workspace: Path, provenance: dict[str, Any], handler_outputs: dict[str, str]
) -> str | None:
    """Return the regenerated pipeline text, or None when provenance offers no way to regenerate.

    The ``regenerate`` command named by the provenance takes precedence; the
    handler's optional ``regenerated_pipeline`` output is the fallback. When the
    handler emitted a source patch (``source_changes.patch_file``) its absolute
    path reaches the command as ``ARTALIZED_BACKPORT_SOURCE_PATCH``, so the
    command can verify the unpatched sources plus that patch rather than the
    sources alone, which can never reproduce a content improvement.
    """
    command_text = provenance.get("regenerate")
    if isinstance(command_text, str) and command_text.strip():
        environment = dict(os.environ)
        patch_file = _source_changes_field(handler_outputs.get("source_changes", ""), "patch_file")
        if patch_file:
            environment[SOURCE_PATCH_ENV] = str((workspace / patch_file).resolve())
        completed = subprocess.run(
            command_text.split(), cwd=workspace, capture_output=True, text=True,
            check=False, timeout=_HANDLER_TIMEOUT_SECONDS, env=environment,
        )
        if completed.returncode != 0:
            raise BackportError(f"regenerate command failed: {completed.stderr.strip()}")
        return completed.stdout
    regenerated = handler_outputs.get("regenerated_pipeline", "")
    return regenerated if regenerated.strip() else None


def compare_regeneration(improved_text: str, regenerated_text: str | None) -> str:
    """Classify a regenerated pipeline against the improved one after canonical normalisation."""
    if regenerated_text is None:
        return REGENERATION_UNVERIFIED
    return (
        REGENERATION_MATCHED
        if canonical_yaml(improved_text) == canonical_yaml(regenerated_text)
        else REGENERATION_MISMATCH
    )


def _source_changes_field(source_changes: str, key: str) -> str:
    """Read one string field of the handler's JSON ``source_changes``; blank when absent or not JSON."""
    try:
        parsed = json.loads(source_changes)
    except (json.JSONDecodeError, ValueError):
        return ""
    return str(parsed.get(key) or "") if isinstance(parsed, dict) else ""


def _upstream_reference(source_changes: str) -> str:
    """Pull the upstream reference (feedback item, else patch file) out of ``source_changes``."""
    return _source_changes_field(source_changes, "feedback_item") or _source_changes_field(
        source_changes, "patch_file"
    )


def _inexpressible_reason(source_changes: str) -> str:
    """The reasons the handler gave for an inexpressible change, or a generic sentence when it gave none."""
    try:
        parsed = json.loads(source_changes)
    except (json.JSONDecodeError, ValueError):
        parsed = None
    gaps = parsed.get("fragment_format_gap") if isinstance(parsed, dict) else None
    reasons = [str(gap) for gap in gaps if gap] if isinstance(gaps, list) else []
    return "; ".join(reasons) or "neither an overlay nor a fragment patch can express the change"


def backport(
    workspace: Path,
    provenance: dict[str, Any],
    *,
    before_text: str,
    improved_text: str,
    label: str,
    findings_entry: dict[str, Any],
) -> dict[str, Any]:
    """Route one approved change through the declared provenance and return the findings record.

    Never raises for a handler or regeneration failure: the improved pipeline
    is what the reviewer approved and is already written, so a failure is
    recorded as a failed backport and the loss on next regeneration stays visible.
    """
    record: dict[str, Any] = {
        "generator": provenance.get("generator"),
        "backport_handler": provenance.get("backport_handler"),
        "status": "failed",
        "regeneration": REGENERATION_NOT_APPLICABLE,
        "overlay": "",
        "source_changes": "",
        "upstream_reference": "",
        "fragment_format_gap": False,
        "reason": "",
    }
    try:
        outputs = invoke_handler(
            workspace, provenance, unified_diff(before_text, improved_text, label), findings_entry
        )
        status = outputs.get("status", "").strip()
        if status not in VALID_STATUSES:
            raise BackportError(f"handler returned unknown status {status!r}; expected one of {VALID_STATUSES}")
        record.update(
            overlay=outputs.get("overlay", ""),
            source_changes=outputs.get("source_changes", ""),
            upstream_reference=_upstream_reference(outputs.get("source_changes", "")),
        )
        if status == STATUS_INEXPRESSIBLE:
            record.update(status=status, fragment_format_gap=True, reason=_inexpressible_reason(outputs.get("source_changes", "")))
            return record
        regeneration = compare_regeneration(improved_text, regenerate_pipeline(workspace, provenance, outputs))
        record["regeneration"] = regeneration
        if regeneration == REGENERATION_MISMATCH:
            record["reason"] = f"regenerated pipeline differs from the improved pipeline (handler status {status})"
        elif regeneration == REGENERATION_UNVERIFIED:
            # Only a regeneration that reproduces the improved pipeline shows the carried change is read back.
            record["reason"] = (
                f"no regeneration verified the carried change (handler status {status}); "
                "it is not recorded as applied until the regenerated pipeline matches the improved one"
            )
        else:
            record["status"] = status
    except (BackportError, subprocess.SubprocessError, OSError, yaml.YAMLError) as exc:
        record["reason"] = str(exc)
    return record
