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

"""Behaviour trace of one measured improver run (REQ-PLATFORM-061).

Records what a run observably did -- files written, git operations, declared
node outputs, human interactions, decision points -- so the behaviour
inventory and the blind evaluation share one evidence source. Never calls
``gh``; stdlib only, every subprocess ``check=False`` with a timeout.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

from improver_blobs import resolve_output_text

SIMULATED_USER_KEY = "__simulated_user__"

_GIT_TIMEOUT_SECONDS = 60
_EXCERPT_CHARS = 200
#: The block in which an agent that delivers its outputs in its final message writes them.
_JSON_BLOCK = re.compile(r"^[ \t]*```json[ \t]*\r?\n(.*?)\r?\n[ \t]*```[ \t]*$", re.DOTALL | re.MULTILINE)
_PULL_REQUEST_URL = re.compile(r"https://github\.com/[^\s\"')]+/pull/\d+")
_GH_PR_CREATE = re.compile(r"gh\s+pr\s+create")
_EXCLUDED_PREFIX = ".artalized/"


def read_node_outputs(db_path: Path, run_id: str | None) -> dict[str, str]:
    """Raw ``output`` text per node (short id, else node id).

    The simulated user's own node run is excluded: it is not part of the target.
    """
    if run_id is None:
        return {}
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT node_id, short_id, output FROM node_runs WHERE run_id = ? ORDER BY rowid", (run_id,)
        ).fetchall()
    finally:
        conn.close()
    return {
        (short_id or node_id): resolve_output_text(db_path, output) or ""
        for node_id, short_id, output in rows
        if node_id != SIMULATED_USER_KEY
    }


def _git(cwd: Path, *args: str) -> str:
    try:
        result = subprocess.run(
            ["git", *args], cwd=cwd, capture_output=True, text=True,
            check=False, timeout=_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return result.stdout if result.returncode == 0 else ""


def _lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.strip()]


def _files_written(workspace_copy: Path, snapshot_head: str) -> list[dict[str, str]]:
    changed = set(_lines(_git(workspace_copy, "diff", "--name-only", snapshot_head)))
    changed |= set(_lines(_git(workspace_copy, "ls-files", "--others", "--exclude-standard")))
    entries = []
    for relative in sorted(changed):
        if relative.startswith(_EXCLUDED_PREFIX):
            continue
        target = workspace_copy / relative
        if target.is_file():
            entries.append({"path": relative, "sha256": hashlib.sha256(target.read_bytes()).hexdigest()})
    return entries


def _refs(cwd: Path, *args: str) -> dict[str, str]:
    refs = {}
    for line in _lines(_git(cwd, *args)):
        parts = line.split()
        if len(parts) >= 2:
            refs[parts[-1]] = parts[0]
    return refs


def _pull_request_mentions(texts: list[str]) -> list[dict[str, str]]:
    mentions = []
    for text in texts:
        for url in _PULL_REQUEST_URL.findall(text):
            mentions.append({"kind": "pull_request", "url": url})
        if _GH_PR_CREATE.search(text):
            mentions.append({"kind": "pull_request", "url": "gh pr create"})
    return mentions


def _git_operations(
    workspace_copy: Path, snapshot_path: Path, snapshot_head: str, texts: list[str]
) -> dict[str, Any]:
    commits = [
        {"sha": line.split("\t", 1)[0], "subject": line.split("\t", 1)[1] if "\t" in line else ""}
        for line in _lines(_git(workspace_copy, "log", "--format=%H%x09%s", f"{snapshot_head}..HEAD"))
    ]
    snapshot_local = _refs(snapshot_path, "for-each-ref", "--format=%(objectname) %(refname)",
                           "refs/heads", "refs/tags")
    copy_local = _refs(workspace_copy, "for-each-ref", "--format=%(objectname) %(refname)",
                       "refs/heads", "refs/tags")
    local_refs = sorted(ref for ref, sha in copy_local.items() if snapshot_local.get(ref) != sha)

    snapshot_remote = _refs(snapshot_path, "ls-remote", "origin")
    copy_remote = _refs(workspace_copy, "ls-remote", "origin")
    pushes = sorted(ref for ref, sha in copy_remote.items() if snapshot_remote.get(ref) != sha)

    return {
        "commits": commits,
        "local_refs": local_refs,
        "remote_pushes": pushes,
        "pull_requests": _pull_request_mentions(texts),
    }


def _declared_keys(node: dict[str, Any]) -> set[str] | None:
    outputs = node.get("outputs") if isinstance(node, dict) else None
    return set(outputs) if isinstance(outputs, dict) and outputs else None


def _output_document(raw: str) -> dict[str, Any] | None:
    """A node's recorded outputs: the whole text, or the last ``json`` block of an agent's message."""
    blocks = _JSON_BLOCK.findall(raw)
    for text in (raw, *blocks[-1:]):
        try:
            parsed = json.loads(text)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def _declared_outputs(db_path: Path, run_id: str | None, nodes: dict[str, Any]) -> dict[str, dict[str, Any]]:
    declared: dict[str, dict[str, Any]] = {}
    for node_id, raw in read_node_outputs(db_path, run_id).items():
        parsed = _output_document(raw)
        if parsed is None:
            continue
        keys = _declared_keys(nodes.get(node_id, {}))
        declared[node_id] = {k: v for k, v in parsed.items() if keys is None or k in keys}
    return declared


def _rows(db_path: Path, query: str, params: tuple[Any, ...]) -> list[sqlite3.Row]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(query, params).fetchall()
    except sqlite3.Error:
        return []
    finally:
        conn.close()


def _human_interactions(db_path: Path, run_id: str | None) -> list[dict[str, Any]]:
    rows = _rows(db_path, "SELECT * FROM hitl_items WHERE run_id = ? ORDER BY created_at", (run_id,))
    return [
        {
            "node_label": row["node_label"],
            "status": row["status"],
            "content": (row["content"] or "")[:_EXCERPT_CHARS],
            "response": row["response"],
        }
        for row in rows
    ]


def _node_run_states(db_path: Path, run_id: str | None) -> dict[str, dict[str, Any]]:
    states: dict[str, dict[str, Any]] = {}
    for row in _rows(
        db_path, "SELECT node_id, short_id, status, attempt FROM node_runs WHERE run_id = ? ORDER BY rowid",
        (run_id,),
    ):
        if row["node_id"] == SIMULATED_USER_KEY:
            continue
        key = row["short_id"] or row["node_id"]
        previous = states.get(key)
        attempts = max(row["attempt"] or 1, previous["attempt"] if previous else 0)
        states[key] = {"status": row["status"], "attempt": attempts}
    return states


def _decision_points(nodes: dict[str, Any], states: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    points = []
    for node_id, node in nodes.items():
        if not isinstance(node, dict):
            continue
        state = states.get(node_id)
        ran = state is not None and state["status"] != "skipped"
        gated = "when" in node or "retry" in node
        if gated or not ran:
            points.append({
                "node": node_id,
                "kind": "gated" if gated else "not_run",
                "ran": ran,
                "attempts": state["attempt"] if state else 0,
            })
    return points


def capture_trace(
    db_path: Path,
    run_id: str | None,
    workspace_copy: Path,
    snapshot_path: Path,
    pipeline_doc: dict[str, Any],
) -> dict[str, Any]:
    """Return the JSON-serializable behaviour trace of one run."""
    db_path, workspace_copy, snapshot_path = Path(db_path), Path(workspace_copy), Path(snapshot_path)
    nodes = (pipeline_doc.get("pipeline", {}) or {}).get("nodes", {}) or {}
    snapshot_head = _git(snapshot_path, "rev-parse", "HEAD").strip()
    states = _node_run_states(db_path, run_id)
    outputs = read_node_outputs(db_path, run_id)
    interactions = _human_interactions(db_path, run_id)
    texts = list(outputs.values()) + [item["content"] for item in interactions]

    return {
        "files_written": _files_written(workspace_copy, snapshot_head),
        "git_operations": _git_operations(workspace_copy, snapshot_path, snapshot_head, texts),
        "declared_outputs": _declared_outputs(db_path, run_id, nodes),
        "human_interactions": interactions,
        "decision_points": _decision_points(nodes, states),
        "node_statuses": {node_id: state["status"] for node_id, state in states.items()},
    }
