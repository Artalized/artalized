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

"""The judged node of an audit patch as it is installed now (REQ-PIPELINE-109).

`InstalledNodeLocator` leads from a deep audit and one of its executions to the installed node, the
files a patched copy of it may replace and its present definition hash. Planning, proving and
publishing a patch all start from it. `newest_binding_profile` names the profile a paid run for such
executions follows.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.binding import Binding
from artalized_pipeline.engine import (
    NodeHistoryStamper,
    PipelineStartupError,
    validate_pipeline_startup,
)
from artalized_pipeline.models import PipelineConfig, PipelineNode
from artalized_pipeline.patched_assets import (
    PATCHABLE_CONTEXT_FILENAME,
    PATCHABLE_CONTRACT_FILENAME,
    installed_helper_files,
    installed_script_pack_path,
    patchable_file_names,
)
from artalized_pipeline.replay_preflight import ReplayRefused, classify_dispatch
from artalized_pipeline.watchdog_repair import installed_source_paths

from .deep_audit import node_path
from .pack_resolution import (
    pack_of_pipeline_path,
    pipeline_yaml_path,
    resolve_pipeline_reference,
)
from .run_monitor import RunMonitorStore, known_record

# What a patchable file is to its node; the author pipeline picks the test cases by it.
SCRIPT_KIND = "script"
HELPER_KIND = "helper"
BRIEF_KIND = "brief"
CONTRACT_KIND = "contract"


class InstalledNodeError(Exception):
    """The judged node or its pipeline cannot be found as installed now."""


@dataclass(frozen=True)
class PatchableFile:
    """One installed file a patched copy may replace, as the author pipeline names it."""

    name: str
    kind: str
    path: Path
    pack_path: str | None = None


@dataclass(frozen=True)
class InstalledNode:
    """A judged node as it is installed now, with the pipeline file that declares it."""

    workspace_root: Path
    pipeline_path: Path
    config: PipelineConfig
    node: PipelineNode
    definition_hash: str

    def patchable_files(self) -> dict[str, PatchableFile]:
        """What a patched copy may replace, by file name; existing files only."""
        sources = installed_source_paths(
            self.workspace_root,
            self.node,
            pack_of_pipeline_path(self.workspace_root, self.pipeline_path),
        )
        candidates = {
            path.name: PatchableFile(path.name, HELPER_KIND, path, pack_path)
            for pack_path, path in installed_helper_files(self.workspace_root, self.node).items()
        }
        if sources["script"] is not None:
            own_file = Path(sources["script"])
            is_script = self.node.script is not None
            candidates[own_file.name] = PatchableFile(
                own_file.name,
                SCRIPT_KIND if is_script else BRIEF_KIND,
                own_file,
                installed_script_pack_path(self.workspace_root, self.node) if is_script else None,
            )
        for name, kind, source in (
            (PATCHABLE_CONTEXT_FILENAME, BRIEF_KIND, sources["context"]),
            (PATCHABLE_CONTRACT_FILENAME, CONTRACT_KIND, sources["contract"]),
        ):
            if source is not None:
                candidates[name] = PatchableFile(name, kind, Path(source))
        allowed = patchable_file_names(self.workspace_root, self.node)
        return {name: file for name, file in sorted(candidates.items()) if name in allowed}

    def invokes_model(self) -> bool:
        """Whether a replay sample of the node runs a model session."""
        binding = Binding(
            pipeline=self.config.id,
            profile=self.config.binding_profile,
            ai_tool=self.config.ai_tool or None,
        )
        try:
            sampled = classify_dispatch(self.node, binding) == "sampled"
        except ReplayRefused:
            sampled = False
        return sampled


def resolve_installed_node(
    workspace_root: Path, pipeline_path: Path, node_identity: str, binding_profile: str | None
) -> InstalledNode:
    """Find the node of a recorded identity in the installed pipeline, stepping into callees.

    The definition hash is computed under `binding_profile`, the profile the judged execution ran
    on: the profile is part of the hash. Generated packs resolve as they are now, not as the
    audited run recorded them, so a regenerated node counts as changed.

    Raises:
        InstalledNodeError: the pipeline does not start as installed, or lacks the node.
    """
    path = node_path(node_identity)
    if not path:
        raise InstalledNodeError(f"the execution recorded no usable identity: {node_identity!r}")
    config = _startable_config(workspace_root, pipeline_path, binding_profile)
    for caller in path[:-1]:
        call = _node_named(config, caller).pipeline_node_config
        resolution = resolve_pipeline_reference(workspace_root, call.name) if call else None
        if resolution is None:
            raise InstalledNodeError(f"node '{caller}' calls no pipeline that is installed now")
        pipeline_path = resolution.path
        config = _startable_config(workspace_root, pipeline_path, binding_profile)
    node = _node_named(config, path[-1])
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    stamper = NodeHistoryStamper(config, workspace_root, pack, config.id, None, None)
    return InstalledNode(workspace_root, pipeline_path, config, node, stamper.definition_hash(node))


def _startable_config(
    workspace_root: Path, pipeline_path: Path, binding_profile: str | None
) -> PipelineConfig:
    try:
        return validate_pipeline_startup(
            workspace_root, pipeline_path, binding_profile=binding_profile
        )
    except PipelineStartupError as error:
        raise InstalledNodeError(
            f"the pipeline does not start as installed now: {error}"
        ) from error


def _node_named(config: PipelineConfig, node_id: str) -> PipelineNode:
    node = next((candidate for candidate in config.nodes if candidate.id == node_id), None)
    if node is None:
        raise InstalledNodeError(
            f"'{node_id}' is not a node of pipeline '{config.id}' as installed now"
        )
    return node


def newest_binding_profile(store: RunMonitorStore, node_run_ids: Sequence[str]) -> str | None:
    """The profile of the newest of the executions, so a paid run follows it (mock stays mock)."""
    placeholders = ", ".join("?" for _ in node_run_ids)
    with store.open_read_connection() as conn:
        row = conn.execute(
            "SELECT COALESCE(n.binding_profile, r.binding_profile) AS profile "
            "FROM node_runs n JOIN runs r ON r.id = n.run_id "
            f"WHERE n.id IN ({placeholders}) AND profile IS NOT NULL "
            "ORDER BY n.start_timestamp DESC, n.rowid DESC LIMIT 1",
            tuple(node_run_ids),
        ).fetchone()
    return row["profile"] if row is not None else None


class InstalledNodeLocator:
    """Finds the installed node behind an execution that a deep audit judged."""

    def __init__(self, store: RunMonitorStore) -> None:
        self._store = store

    def workspace_of(self, deep_audit_id: str) -> Path:
        """The workspace of the audited pipeline.

        Raises:
            InstalledNodeError: the audited pipeline is no longer registered.
        """
        return self.audited_pipeline(deep_audit_id)[0]

    def audited_pipeline(self, deep_audit_id: str) -> tuple[Path, Path]:
        """The workspace and the YAML file of the audited pipeline.

        Raises:
            InstalledNodeError: the audited pipeline is no longer registered.
        """
        audit = known_record(self._store.get_deep_audit_plan(deep_audit_id))
        with self._store.open_read_connection() as conn:
            row = conn.execute(
                "SELECT workspace_path, pipeline_config FROM pipelines WHERE id = ?",
                (audit["pipeline_id"],),
            ).fetchone()
        if row is None:
            raise InstalledNodeError("the audited pipeline is no longer registered")
        return (
            Path(row["workspace_path"]),
            pipeline_yaml_path(row["workspace_path"], row["pipeline_config"]),
        )

    def installed_node(self, deep_audit_id: str, node_run_id: str) -> InstalledNode:
        """The node of one judged execution as it is installed now.

        Raises:
            InstalledNodeError: the pipeline is no longer registered, does not start as installed
                or lacks the node.
        """
        workspace_root, pipeline_path = self.audited_pipeline(deep_audit_id)
        with self._store.open_read_connection() as conn:
            execution = conn.execute(
                "SELECT node_identity, binding_profile FROM node_runs WHERE id = ?", (node_run_id,)
            ).fetchone()
        return resolve_installed_node(
            workspace_root,
            pipeline_path,
            execution["node_identity"] or "",
            execution["binding_profile"],
        )
