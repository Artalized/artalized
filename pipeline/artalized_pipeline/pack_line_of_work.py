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

"""Pack `line_of_work` declaration: schema, parser and install-time validator.

A pack may declare, in `manifest.json`, how the runs of its pipelines group into
lines of work. The declaration is data only -- no pack code runs to resolve it.

    "line_of_work": {
      "key": {"from": "input" | "context", "name": "...", "pattern": "<regex>"},
      "key_overrides": {"<pipeline id>": {<same shape as key>}},
      "stages": [{"name": "...", "pipelines": ["<pipeline id>", ...]}],
      "edges": {"from": "input", "name": "..."}
             | {"from": "workspace_file", "path": "<glob with {key}>", "field": "..."}
    }

The server imports `parse_line_of_work` so the declaration has a single parser.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

MANIFEST_FILENAME = "manifest.json"
LINE_OF_WORK_FIELD = "line_of_work"
KEY_SOURCE_INPUT = "input"
KEY_SOURCE_CONTEXT = "context"
CONTEXT_FIELD_NAMES = frozenset({"branch", "worktree", "cwd", "repo_root"})
EDGE_SOURCE_INPUT = "input"
EDGE_SOURCE_WORKSPACE_FILE = "workspace_file"
KEY_PLACEHOLDER = "{key}"


class LineOfWorkDeclarationError(Exception):
    """Raised when a manifest `line_of_work` declaration is malformed."""


@dataclass(frozen=True)
class KeySource:
    """Where a run's line-of-work key comes from."""

    source: str
    name: str
    pattern: str | None = None


@dataclass(frozen=True)
class StageDeclaration:
    name: str
    pipelines: tuple[str, ...]


@dataclass(frozen=True)
class EdgeSource:
    """Where a line's dependency keys come from."""

    source: str
    name: str | None = None
    path: str | None = None
    field: str | None = None


@dataclass(frozen=True)
class LineOfWorkDeclaration:
    key: KeySource
    stages: tuple[StageDeclaration, ...]
    key_overrides: tuple[tuple[str, KeySource], ...] = ()
    edges: EdgeSource | None = None

    def key_for_pipeline(self, pipeline_id: str) -> KeySource:
        """Key source for a pipeline: its override, else the pack-wide default."""
        return dict(self.key_overrides).get(pipeline_id, self.key)

    def stage_for_pipeline(self, pipeline_id: str) -> str | None:
        for stage in self.stages:
            if pipeline_id in stage.pipelines:
                return stage.name
        return None


def _fail(path: str, problem: str) -> LineOfWorkDeclarationError:
    return LineOfWorkDeclarationError(f"Invalid {path}: {problem}")


def _require_object(value: Any, path: str) -> dict:
    if not isinstance(value, dict):
        raise _fail(path, "must be an object")
    return value


def _require_name(mapping: dict, path: str) -> str:
    name = mapping.get("name")
    if not isinstance(name, str) or not name.strip():
        raise _fail(f"{path}.name", "must be a non-empty string")
    return name


def _parse_pattern(mapping: dict, path: str) -> str | None:
    pattern = mapping.get("pattern")
    if pattern is None:
        return None
    if not isinstance(pattern, str):
        raise _fail(f"{path}.pattern", "must be a string")
    try:
        compiled = re.compile(pattern)
    except re.error as error:
        raise _fail(f"{path}.pattern", f"does not compile ({error})") from error
    if compiled.groups < 1:
        raise _fail(f"{path}.pattern", "must contain a capture group (group 1 is the key)")
    return pattern


def _parse_key_source(raw: Any, path: str) -> KeySource:
    mapping = _require_object(raw, path)
    source = mapping.get("from")
    if source not in (KEY_SOURCE_INPUT, KEY_SOURCE_CONTEXT):
        raise _fail(f"{path}.from", f"unknown key source {source!r}; expected 'input' or 'context'")
    name = _require_name(mapping, path)
    if source == KEY_SOURCE_CONTEXT and name not in CONTEXT_FIELD_NAMES:
        allowed = ", ".join(sorted(CONTEXT_FIELD_NAMES))
        raise _fail(f"{path}.name", f"unknown context field {name!r}; expected one of {allowed}")
    return KeySource(source=source, name=name, pattern=_parse_pattern(mapping, path))


def _parse_stages(raw: Any, shipped_pipeline_ids: set[str]) -> tuple[StageDeclaration, ...]:
    if not isinstance(raw, list) or not raw:
        raise _fail("line_of_work.stages", "must be a non-empty list")
    stages: list[StageDeclaration] = []
    seen_names: set[str] = set()
    owner_by_pipeline: dict[str, str] = {}
    for index, raw_stage in enumerate(raw):
        path = f"line_of_work.stages[{index}]"
        mapping = _require_object(raw_stage, path)
        name = _require_name(mapping, path)
        if name in seen_names:
            raise _fail(f"{path}.name", f"duplicate stage name {name!r}")
        seen_names.add(name)
        pipelines = mapping.get("pipelines")
        if not isinstance(pipelines, list) or not pipelines:
            raise _fail(f"{path}.pipelines", "must be a non-empty list")
        for pipeline_index, pipeline_id in enumerate(pipelines):
            pipeline_path = f"{path}.pipelines[{pipeline_index}]"
            if not isinstance(pipeline_id, str) or not pipeline_id:
                raise _fail(pipeline_path, "must be a non-empty string")
            if pipeline_id in owner_by_pipeline:
                raise _fail(
                    pipeline_path,
                    f"pipeline {pipeline_id!r} is already in stage {owner_by_pipeline[pipeline_id]!r}",
                )
            if pipeline_id not in shipped_pipeline_ids:
                raise _fail(pipeline_path, f"pack does not ship pipeline {pipeline_id!r}")
            owner_by_pipeline[pipeline_id] = name
        stages.append(StageDeclaration(name=name, pipelines=tuple(pipelines)))
    return tuple(stages)


def _parse_key_overrides(
    raw: Any, staged_pipeline_ids: set[str]
) -> tuple[tuple[str, KeySource], ...]:
    if raw is None:
        return ()
    mapping = _require_object(raw, "line_of_work.key_overrides")
    overrides: list[tuple[str, KeySource]] = []
    for pipeline_id, raw_override in mapping.items():
        path = f"line_of_work.key_overrides.{pipeline_id}"
        if pipeline_id not in staged_pipeline_ids:
            raise _fail(path, f"pipeline {pipeline_id!r} is in no stage")
        overrides.append((pipeline_id, _parse_key_source(raw_override, path)))
    return tuple(overrides)


def _parse_edges(raw: Any) -> EdgeSource | None:
    if raw is None:
        return None
    path = "line_of_work.edges"
    mapping = _require_object(raw, path)
    source = mapping.get("from")
    if source == EDGE_SOURCE_INPUT:
        return EdgeSource(source=source, name=_require_name(mapping, path))
    if source != EDGE_SOURCE_WORKSPACE_FILE:
        raise _fail(
            f"{path}.from", f"unknown edge source {source!r}; expected 'input' or 'workspace_file'"
        )
    file_path = mapping.get("path")
    if not isinstance(file_path, str) or KEY_PLACEHOLDER not in file_path:
        raise _fail(f"{path}.path", f"must be a string containing {KEY_PLACEHOLDER}")
    posix = PurePosixPath(file_path)
    if posix.is_absolute() or ".." in posix.parts or re.match(r"^[A-Za-z]:", file_path):
        raise _fail(f"{path}.path", "must be relative to the workspace and contain no '..'")
    field = mapping.get("field")
    if not isinstance(field, str) or not field.strip():
        raise _fail(f"{path}.field", "must be a non-empty string")
    return EdgeSource(source=source, path=file_path, field=field)


def parse_line_of_work(
    manifest: dict, shipped_pipeline_ids: set[str]
) -> LineOfWorkDeclaration | None:
    """Parse the manifest's `line_of_work` object; None when the pack declares none.

    Raises:
        LineOfWorkDeclarationError: Naming the offending field path.
    """
    raw = manifest.get(LINE_OF_WORK_FIELD)
    if raw is None:
        return None
    mapping = _require_object(raw, LINE_OF_WORK_FIELD)
    if "key" not in mapping:
        raise _fail("line_of_work.key", "is required")
    key = _parse_key_source(mapping["key"], "line_of_work.key")
    stages = _parse_stages(mapping.get("stages"), shipped_pipeline_ids)
    staged_ids = {pipeline for stage in stages for pipeline in stage.pipelines}
    overrides = _parse_key_overrides(mapping.get("key_overrides"), staged_ids)
    edges = _parse_edges(mapping.get("edges"))
    return LineOfWorkDeclaration(key=key, stages=stages, key_overrides=overrides, edges=edges)


def validate_pack_line_of_work(pack_dir: Path, pack_name: str) -> LineOfWorkDeclaration | None:
    """Read a pack's manifest and validate its `line_of_work` declaration.

    Raises:
        LineOfWorkDeclarationError: If the declaration is malformed; the message
            names the pack and the offending field path.
    """
    manifest_path = pack_dir / MANIFEST_FILENAME
    if not manifest_path.is_file():
        return None
    manifest = json.loads(manifest_path.read_text())
    pipelines_dir = pack_dir / "pipelines"
    shipped = (
        {entry.stem for entry in pipelines_dir.glob("*.yaml")} if pipelines_dir.is_dir() else set()
    )
    try:
        return parse_line_of_work(manifest, shipped)
    except LineOfWorkDeclarationError as error:
        raise LineOfWorkDeclarationError(f"Pack '{pack_name}': {error}") from error
