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

"""Group a project's runs into lines of work from pack declarations (REQ-PLATFORM-059).

A pack declares in `manifest.json` which run input or invocation-context field
names the line a run belongs to (see `artalized_pipeline.pack_line_of_work`).
This module reads those declarations and the persisted run facts; no pack code
runs. A run whose pack declares nothing, whose pipeline is in no stage, or whose
key does not resolve forms a single-run line, so every run is in exactly one line.

A list-valued key input (breakdown's `identifiers` may carry several ids,
whitespace or comma separated) resolves to its first token.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

from artalized_pipeline.pack_line_of_work import (
    EDGE_SOURCE_INPUT,
    EDGE_SOURCE_WORKSPACE_FILE,
    KEY_PLACEHOLDER,
    KEY_SOURCE_INPUT,
    LineOfWorkDeclaration,
    LineOfWorkDeclarationError,
    parse_line_of_work,
)
from artalized_server.pack_resolution import (
    resolve_pack_directory,
    resolve_pack_file,
    split_pack_address,
)

logger = logging.getLogger(__name__)

STATE_WAITING_ON_HUMAN = "waiting_on_human"
STATE_RUNNING = "running"
STATE_FAILED = "failed"
STATE_DONE = "done"
STATE_IDLE = "idle"

_ACTIVE_STATUSES = frozenset({"pending", "running", "paused"})
_TOKEN_SEPARATORS = re.compile(r"[\s,]+")
_FRONTMATTER_RE = re.compile(r"\A---\s*\n(.*?)\n---\s*(?:\n|\Z)", re.DOTALL)

_DeclarationCache = dict[tuple[str, str], LineOfWorkDeclaration | None]


def _loads_object(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _pipeline_id_from_address(relative_parts: tuple[str, ...]) -> str:
    return Path(relative_parts[-1]).stem


def _load_declaration(
    workspace_root: Path, pack_name: str, cache: _DeclarationCache
) -> LineOfWorkDeclaration | None:
    cache_key = (str(workspace_root), pack_name)
    if cache_key in cache:
        return cache[cache_key]
    declaration: LineOfWorkDeclaration | None = None
    manifest_path = resolve_pack_file(workspace_root, pack_name, "manifest.json")
    if manifest_path is not None:
        try:
            manifest = json.loads(manifest_path.read_text())
            pipelines_dir = resolve_pack_directory(workspace_root, pack_name, "pipelines")
            shipped = (
                {entry.stem for entry in pipelines_dir.glob("*.yaml")}
                if pipelines_dir is not None
                else set()
            )
            declaration = parse_line_of_work(manifest, shipped)
        except (OSError, ValueError, LineOfWorkDeclarationError) as error:
            logger.warning(
                "Pack '%s' line_of_work declaration ignored (treated as undeclared): %s",
                pack_name,
                error,
            )
    cache[cache_key] = declaration
    return declaration


def _first_token(value: Any) -> str | None:
    if isinstance(value, list):
        value = value[0] if value else None
    if not isinstance(value, str):
        return None
    tokens = [token for token in _TOKEN_SEPARATORS.split(value) if token]
    return tokens[0] if tokens else None


def _normalise(token: str, pattern: str | None) -> str | None:
    if pattern is None:
        return token
    match = re.search(pattern, token)
    return match.group(1) if match else None


def _resolve_key(run: dict, declaration: LineOfWorkDeclaration, pipeline_id: str) -> str | None:
    source = declaration.key_for_pipeline(pipeline_id)
    facts = run["_inputs"] if source.source == KEY_SOURCE_INPUT else run["_context"]
    token = _first_token(facts.get(source.name))
    return _normalise(token, source.pattern) if token is not None else None


def _classify(run: dict, cache: _DeclarationCache, workspace_for: Callable[[str], Path]) -> dict:
    """Attach declaration, stage and resolved key to a copy of *run*."""
    classified = {
        **run,
        "_inputs": _loads_object(run.get("trigger_metadata")),
        "_context": _loads_object(run.get("invocation_context")),
        "_pack": None,
        "_stage": None,
        "_key": None,
        "_declaration": None,
    }
    split = split_pack_address(run.get("pipeline_config") or "")
    if split is None:
        return classified
    pack_name, relative_parts = split
    declaration = _load_declaration(workspace_for(run["workspace_path"]), pack_name, cache)
    if declaration is None:
        return classified
    pipeline_id = _pipeline_id_from_address(relative_parts)
    stage = declaration.stage_for_pipeline(pipeline_id)
    key = _resolve_key(classified, declaration, pipeline_id) if stage is not None else None
    if stage is not None and key is not None:
        classified.update(_pack=pack_name, _stage=stage, _key=key, _declaration=declaration)
    return classified


def _line_state(members: list[dict], last_stage: str | None) -> str:
    latest = members[0]
    if any(member.get("has_open_hitl") for member in members):
        return STATE_WAITING_ON_HUMAN
    if any(member["status"] in _ACTIVE_STATUSES for member in members):
        return STATE_RUNNING
    if latest["status"] == "failed":
        return STATE_FAILED
    if latest["status"] == "completed" and (last_stage is None or latest["_stage"] == last_stage):
        return STATE_DONE
    return STATE_IDLE


def _last_activity(members: list[dict]) -> str | None:
    stamps = [
        stamp
        for member in members
        for stamp in (
            member.get("start_timestamp"),
            member.get("end_timestamp"),
            member.get("last_node_transition"),
        )
        if stamp
    ]
    return max(stamps) if stamps else None


def _worktree(latest: dict) -> str | None:
    context = latest["_context"]
    return context.get("worktree") or context.get("exec_cwd") or None


def _as_key_list(value: Any) -> list[str]:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith("["):
            try:
                value = json.loads(stripped)
            except ValueError:
                pass
    if isinstance(value, str):
        return [token for token in _TOKEN_SEPARATORS.split(value) if token]
    if isinstance(value, list):
        return [item.strip() for item in value if isinstance(item, str) and item.strip()]
    return []


def _input_edge_keys(members: list[dict], declaration: LineOfWorkDeclaration) -> list[str]:
    keys: list[str] = []
    for member in members:
        pipeline_id = _pipeline_id_from_address(
            split_pack_address(member["pipeline_config"])[1]  # type: ignore[index]
        )
        pattern = declaration.key_for_pipeline(pipeline_id).pattern
        for raw in _as_key_list(member["_inputs"].get(declaration.edges.name)):  # type: ignore[union-attr]
            normalised = _normalise(raw, pattern)
            if normalised is not None:
                keys.append(normalised)
    return keys


def _frontmatter_edge_keys(
    workspace_root: Path, declaration: LineOfWorkDeclaration, key: str
) -> list[str]:
    edges = declaration.edges
    resolved_root = workspace_root.resolve()
    pattern = edges.path.replace(KEY_PLACEHOLDER, key)  # type: ignore[union-attr]
    for candidate in sorted(workspace_root.glob(pattern)):
        resolved = candidate.resolve()
        if not resolved.is_relative_to(resolved_root) or not resolved.is_file():
            continue
        try:
            match = _FRONTMATTER_RE.match(resolved.read_text())
            frontmatter = yaml.safe_load(match.group(1)) if match else None
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            return []
        value = frontmatter.get(edges.field) if isinstance(frontmatter, dict) else None
        return _as_key_list(value)
    return []


def _edge_keys(
    members: list[dict], declaration: LineOfWorkDeclaration, key: str, workspace_root: Path
) -> list[str]:
    edges = declaration.edges
    if edges is None:
        return []
    if edges.source == EDGE_SOURCE_INPUT:
        raw_keys = _input_edge_keys(members, declaration)
    elif edges.source == EDGE_SOURCE_WORKSPACE_FILE:
        raw_keys = _frontmatter_edge_keys(workspace_root, declaration, key)
    else:
        raw_keys = []
    return [target for target in dict.fromkeys(raw_keys) if target != key]


def _wire_run(member: dict) -> dict:
    return {
        "run_id": member["id"],
        "pipeline_id": member["pipeline_id"],
        "run_number": member["run_number"],
        "status": member["status"],
        "stage": member["_stage"],
        "start_timestamp": member["start_timestamp"],
        "end_timestamp": member.get("end_timestamp"),
    }


def _build_line(line_id: str, members: list[dict], workspace_for: Callable[[str], Path]) -> dict:
    members = sorted(members, key=lambda m: (m["start_timestamp"], m["run_number"]), reverse=True)
    latest = members[0]
    declaration: LineOfWorkDeclaration | None = latest["_declaration"]
    declared = declaration is not None
    last_stage = declaration.stages[-1].name if declaration else None
    state = _line_state(members, last_stage)
    last_activity = _last_activity(members)
    return {
        "line_id": line_id,
        "key": latest["_key"] if declared else None,
        "pack": latest["_pack"],
        "stages": [stage.name for stage in declaration.stages] if declaration else [],
        "current_stage": latest["_stage"],
        "state": state,
        "idle_since": last_activity if state == STATE_IDLE else None,
        "last_activity": last_activity,
        "worktree": _worktree(latest),
        "runs": [_wire_run(member) for member in members],
        "_edge_keys": (
            _edge_keys(
                members, declaration, latest["_key"], workspace_for(latest["workspace_path"])
            )
            if declaration
            else []
        ),
    }


def compute_lines_of_work(
    runs: list[dict], workspace_root_for: Callable[[str], Path] = Path
) -> list[dict]:
    """Group *runs* into wire-ready lines of work.

    Args:
        runs: Rows from `RunMonitorStore.list_project_runs_for_lines`.
        workspace_root_for: Maps a run's `workspace_path` to the workspace root.

    Returns:
        Lines, most recently active first. Every input run is a member of
        exactly one line.
    """
    cache: _DeclarationCache = {}
    grouped: dict[str, list[dict]] = {}
    for run in runs:
        classified = _classify(run, cache, workspace_root_for)
        line_id = (
            f"{classified['_pack']}:{classified['_key']}"
            if classified["_key"] is not None
            else f"run:{run['id']}"
        )
        grouped.setdefault(line_id, []).append(classified)
    lines = [
        _build_line(line_id, members, workspace_root_for) for line_id, members in grouped.items()
    ]
    declared_ids = {line["line_id"] for line in lines if line["pack"] is not None}
    for line in lines:
        edge_keys = line.pop("_edge_keys")
        line["edges"] = [
            {
                "to": f"{line['pack']}:{target}",
                "key": target,
                "has_runs": f"{line['pack']}:{target}" in declared_ids,
            }
            for target in edge_keys
        ]
    lines.sort(key=lambda line: line["last_activity"] or "", reverse=True)
    return lines
