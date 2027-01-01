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

"""The evidence a deep audit reads, assembled in one place (REQ-PIPELINE-152).

`DeepAuditEvidence` returns exactly what the auditor receives: the texts a node is defined by and
the record of each chosen execution, blob references resolved and every text clipped with a visible
marker. The planner records the sizes of that payload and the service sends the same payload, so the
plan a person approves describes what is read.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.binding import contract_file_path
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.node_definition_hash import WORKSPACE_PACK_NAME

from .node_type_names import with_current_node_type_names
from .pack_resolution import resolve_pack_file
from .run_audit import ExecutionEvidenceCollector, clip_text
from .run_monitor import RunMonitorStore
from .script_read import ScriptRefusal, resolve_script_file

EVIDENCE_TEXT_LIMIT = 20000
_GIT_TIMEOUT_SECONDS = 10
_COMMIT_PATTERN = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


@dataclass(frozen=True)
class NodeSource:
    """One text that defines a node; `content` is None when the file could not be read."""

    kind: str
    path: str | None
    content: str | None
    file: Path | None = None

    @property
    def text(self) -> str | None:
        """The text the auditor reads."""
        return clip_text(self.content, EVIDENCE_TEXT_LIMIT)

    def to_plan(self) -> dict:
        """The plan entry: `size` counts what the auditor reads, `full_size` the whole text."""
        digest = None
        if self.content is not None:
            digest = hashlib.sha256(self.content.encode("utf-8")).hexdigest()
        return {
            "kind": self.kind,
            "path": self.path,
            "size": len(self.text or ""),
            "full_size": len(self.content or ""),
            "digest": digest,
        }


@dataclass(frozen=True)
class ExecutionEvidence:
    """The record of one execution as the auditor receives it."""

    evidence: dict
    citations: list[dict]
    missing: list[str]

    def sizes(self) -> dict[str, int]:
        """The characters the auditor reads, in total and per recorded text."""
        return {
            "transcript_size": len(self.evidence.get("transcript", "")),
            "rendered_prompt_size": len(self.evidence.get("rendered_prompt", "")),
            "log_size": len(self.evidence.get("log", "")),
            "evidence_size": len(json.dumps(self.evidence)),
        }


class DeepAuditEvidence:
    """Assembles the evidence of a node; reads history and files, calls no model."""

    def __init__(self, store: RunMonitorStore, db_path: Path) -> None:
        self._collector = ExecutionEvidenceCollector(store, db_path)
        self._blob_root = blob_root_for(db_path)

    def of_execution(self, conn: sqlite3.Connection, node_run_id: str) -> ExecutionEvidence:
        """The recorded facts of one execution plus its transcript and prompt, or its log."""
        execution = conn.execute("SELECT * FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        evidence, citations, missing = self._collector.collect(conn, execution)
        if execution["node_type"] == "agent":
            texts = {
                "transcript": self._joined(
                    conn, "transcript", "node_run_transcripts", node_run_id, "attempt_number, rowid"
                ),
                "rendered_prompt": self._joined(
                    conn, "rendered_prompt", "node_run_replay_snapshots", node_run_id, "rowid"
                ),
            }
        else:
            detail = {"output_detail": self._resolved(dict(execution), "output_detail")}
            texts = {"log": with_current_node_type_names(detail)["output_detail"]}
        for name, text in texts.items():
            if text:
                evidence[name] = clip_text(text, EVIDENCE_TEXT_LIMIT)
        evidence["missing_evidence"] = missing
        return ExecutionEvidence(evidence, citations, missing)

    def missing(self, conn: sqlite3.Connection, node_run_id: str) -> list[str]:
        """What one execution lacks of the evidence a node of its class records."""
        execution = conn.execute("SELECT * FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        return self._collector.missing_evidence(conn, execution)

    def _joined(
        self, conn: sqlite3.Connection, column: str, table: str, node_run_id: str, order: str
    ) -> str:
        rows = conn.execute(
            f"SELECT {column} FROM {table} WHERE node_run_id = ? ORDER BY {order}", (node_run_id,)
        ).fetchall()
        return "\n".join(self._resolved(dict(row), column) for row in rows)

    def _resolved(self, row: dict, column: str) -> str:
        """A text column with its blob reference replaced by the stored text."""
        return resolve_blob_fields(self._blob_root, row, (column,))[column] or ""


def node_sources(workspace_root: Path, identity: str, definition: dict) -> list[NodeSource]:
    """The texts that define the node: prompt, script, contract and instruction files."""
    sources: list[NodeSource] = []
    for field in ("prompt_file", "script"):
        reference = definition.get(field)
        if isinstance(reference, str) and reference:
            if field == "script" and len(reference.split()) != 1:
                sources.append(NodeSource("inline_script", None, reference))
            else:
                sources.extend(_referenced_file(workspace_root, field, reference))
    prompt = definition.get("prompt")
    if isinstance(prompt, str) and prompt:
        sources.append(NodeSource("inline_prompt", None, prompt))
    sources.extend(_contract_sources(workspace_root, identity, definition.get("contract")))
    sources.extend(_instruction_sources(workspace_root, definition))
    return sources


def changed_since(workspace_root: Path, source: NodeSource, commit: str | None) -> bool | None:
    """Whether a workspace file differs from the commit a judged execution ran on.

    None when that cannot be determined: inline text, a file outside the workspace or not in
    that commit, or an execution that recorded no commit.
    """
    root = workspace_root.resolve()
    changed = None
    if (
        source.file is not None
        and source.content is not None
        and commit is not None
        and _COMMIT_PATTERN.fullmatch(commit)
        and source.file.resolve().is_relative_to(root)
    ):
        relative = source.file.resolve().relative_to(root).as_posix()
        try:
            recorded = subprocess.run(
                ["git", "show", f"{commit}:./{relative}"],
                cwd=root,
                capture_output=True,
                timeout=_GIT_TIMEOUT_SECONDS,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            recorded = None
        if recorded is not None and recorded.returncode == 0:
            changed = recorded.stdout != source.content.encode("utf-8")
    return changed


def _read_text(path: Path) -> str | None:
    try:
        # Bytes, not read_text: newline translation would change the digest and the comparison.
        content = path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        content = None
    return content


def _file_source(kind: str, display_path: str, file: Path) -> NodeSource:
    return NodeSource(kind, display_path, _read_text(file), file)


def _referenced_file(workspace_root: Path, kind: str, reference: str) -> list[NodeSource]:
    try:
        resolved = resolve_script_file(workspace_root, reference)
    except ScriptRefusal:
        return []
    return [_file_source(kind, resolved.display_path, resolved.path)]


def _is_plain_name(name: str) -> bool:
    return bool(name) and "/" not in name and "\\" not in name and ".." not in name


def _contract_sources(workspace_root: Path, identity: str, contract: object) -> list[NodeSource]:
    pack = identity.split(":", 1)[0] if ":" in identity else None
    if pack is None or not isinstance(contract, str) or not _is_plain_name(contract):
        return []
    sources: list[NodeSource] = []
    if pack == WORKSPACE_PACK_NAME:
        file = contract_file_path(workspace_root, contract)
        if file.is_file() and file.is_relative_to(workspace_root):
            display_path = file.relative_to(workspace_root).as_posix()
            sources.append(_file_source("workspace_contract", display_path, file))
    else:
        for filename in ("context.md", "contract.json"):
            file = resolve_pack_file(workspace_root, pack, "nodes", contract, filename)
            if file is not None:
                kind = f"contract_{filename.split('.')[0]}"
                sources.append(_file_source(kind, f"{pack}:nodes/{contract}/{filename}", file))
    return sources


def _instruction_sources(workspace_root: Path, definition: dict) -> list[NodeSource]:
    """Workspace instruction files the node loads, confined to the workspace."""
    root = workspace_root.resolve()
    patterns = [
        *(definition.get("instruction_files") or []),
        *(definition.get("optional_instruction_files") or []),
    ]
    sources: list[NodeSource] = []
    for pattern in patterns:
        if (
            not isinstance(pattern, str)
            or Path(pattern).is_absolute()
            or ".." in Path(pattern).parts
        ):
            continue
        for path in sorted(root.glob(pattern)):
            file = path.resolve()
            if file.is_file() and file.is_relative_to(root):
                display_path = file.relative_to(root).as_posix()
                sources.append(_file_source("instruction_file", display_path, file))
    return sources
