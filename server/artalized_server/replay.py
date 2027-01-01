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

"""Launching a node replay (REQ-PIPELINE-108).

`prepare_replay` is the server half of D-1: it validates the request, runs the
replay preflight and computes both definition hashes, all without creating a run,
a row or a file in the project. Only a request that passes becomes a
`PreparedReplay`; the API handler then creates the replay run and the comparison
row (`record_pending_comparison`) and spawns the engine's replay worker with
`replay_worker_command`. A refusal or a validation failure therefore leaves no
trace (AC-007).
"""

from __future__ import annotations

import json
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.generated_pack_runs import recorded_generated_pack_scope
from artalized_pipeline.history_blobs import blob_root_for, record_blob_reference, store_if_large
from artalized_pipeline.history_config import HistorySettings
from artalized_pipeline.replay_executor import compute_replay_definition_hashes, parse_patch
from artalized_pipeline.replay_preflight import ReplayRefused, preflight
from artalized_pipeline.run_launcher import build_replay_worker_command

from .node_history import PROJECT_SCOPE_SQL
from .pack_resolution import pipeline_yaml_path
from .replay_store import create_comparison, list_comparisons

# Launch failures that are not preflight refusals; refusals keep the engine's own
# `REFUSAL_CODES`.
CODE_INVALID_INPUT = "invalid_input"
CODE_NOT_FOUND = "not_found"
CODE_NODE_NOT_REPLAYABLE = "node_not_replayable"


class ReplayLaunchError(Exception):
    """A replay request that cannot start, with a stable machine code and a human message."""

    def __init__(self, code: str, message: str, field: str | None = None) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.field = field


@dataclass(frozen=True)
class PreparedReplay:
    """A replay request that passed validation and preflight, ready to launch."""

    project_id: str
    source_node_run_id: str
    node_identity: str
    pipeline_id: str
    workspace_path: str
    pipeline_path: Path
    samples_requested: int
    samples_per_side: int
    dispatch_class: str
    definition_hash_a: str
    definition_hash_b: str
    patch_json: str | None
    fidelity: dict


def resolve_samples(samples: object, settings: HistorySettings) -> int:
    """Return the samples per side to take: the configured default, or the validated request.

    A request outside `1..replay_max_samples` is rejected, never clamped, so the
    caller learns its comparison would not have the sample size it asked for.

    Raises:
        ReplayLaunchError: `invalid_input` naming the maximum.
    """
    if samples is None:
        return settings.replay_default_samples
    if (
        not isinstance(samples, int)
        or isinstance(samples, bool)
        or not 1 <= samples <= settings.replay_max_samples
    ):
        raise ReplayLaunchError(
            CODE_INVALID_INPUT,
            f"samples must be an integer from 1 to {settings.replay_max_samples} "
            f"(the configured maximum), got {samples!r}",
            field="samples",
        )
    return samples


def _patch_json(patch: object) -> str | None:
    """Return the patch as canonical JSON, or None for no patch; refuse a malformed one."""
    if patch is None:
        return None
    if not isinstance(patch, dict):
        raise ReplayLaunchError(
            "patch_not_applicable", "the patch must be an object", field="patch"
        )
    return json.dumps(patch, sort_keys=True)


def _source_row(conn: sqlite3.Connection, project_id: str, node_run_id: str) -> sqlite3.Row:
    conn.row_factory = sqlite3.Row
    row = conn.execute(
        "SELECT n.id, n.run_id, n.node_identity, COALESCE(NULLIF(n.short_id, ''), n.node_id) AS node_key, "
        "r.pipeline_id, p.workspace_path, p.pipeline_config "
        "FROM node_runs n JOIN runs r ON r.id = n.run_id "
        "JOIN pipelines p ON p.id = r.pipeline_id "
        f"WHERE n.id = ? AND {PROJECT_SCOPE_SQL}",
        (node_run_id, project_id),
    ).fetchone()
    if row is None:
        raise ReplayLaunchError(
            CODE_NOT_FOUND, f"Node execution not found: {node_run_id!r}", field="node_run_id"
        )
    return row


def prepare_replay(
    conn: sqlite3.Connection,
    db_path: Path,
    project_id: str,
    node_run_id: str,
    samples: object,
    patch: object,
    settings: HistorySettings,
) -> PreparedReplay:
    """Validate a replay request and return what the launch needs; create nothing.

    Raises:
        ReplayLaunchError: the samples are out of range, the execution is not in the
            project, its node cannot be replayed, or the preflight / patch refuses
            (the code is then the engine's `reason_code`).
    """
    requested = resolve_samples(samples, settings)
    patch_json = _patch_json(patch)
    row = _source_row(conn, project_id, node_run_id)
    workspace_root = Path(row["workspace_path"])
    with recorded_generated_pack_scope(conn, row["run_id"]):
        pipeline_path = pipeline_yaml_path(row["workspace_path"], row["pipeline_config"])
        try:
            config = validate_pipeline_startup(workspace_root, pipeline_path)
        except PipelineStartupError as error:
            raise ReplayLaunchError(
                CODE_NODE_NOT_REPLAYABLE, f"the pipeline does not start as installed now: {error}"
            ) from error
        node = next(
            (candidate for candidate in config.nodes if candidate.id == row["node_key"]), None
        )
        if node is None:
            raise ReplayLaunchError(
                CODE_NODE_NOT_REPLAYABLE,
                f"node '{row['node_key']}' is not a node of pipeline '{config.id}' as installed now",
            )
        try:
            plan = preflight(
                conn,
                blob_root_for(db_path),
                node_run_id,
                config,
                node,
                workspace_root=workspace_root,
                pipeline_path=pipeline_path,
            )
            with tempfile.TemporaryDirectory(prefix="replay-hash-") as scratch:
                hash_a, hash_b = compute_replay_definition_hashes(
                    workspace_root,
                    pipeline_path,
                    config,
                    node,
                    parse_patch(patch_json) if patch_json is not None else None,
                    Path(scratch),
                )
        except ReplayRefused as refusal:
            raise ReplayLaunchError(refusal.reason_code, refusal.reason) from refusal
    return PreparedReplay(
        project_id=project_id,
        source_node_run_id=node_run_id,
        node_identity=row["node_identity"],
        pipeline_id=row["pipeline_id"],
        workspace_path=row["workspace_path"],
        pipeline_path=pipeline_path,
        samples_requested=requested,
        samples_per_side=requested if plan.dispatch == "sampled" else 1,
        dispatch_class=plan.dispatch,
        definition_hash_a=hash_a,
        definition_hash_b=hash_b,
        patch_json=patch_json,
        fidelity=plan.fidelity.to_dict(),
    )


def record_pending_comparison(
    conn: sqlite3.Connection, db_path: Path, prepared: PreparedReplay, replay_run_id: str
) -> tuple[str, str | None]:
    """Insert the `pending` comparison row of a replay run; return `(comparison_id, patch_blob)`.

    The patch is always stored as a history blob (threshold 0) owned by the
    comparison, so the retention sweep keeps it for as long as the comparison.
    """
    patch_blob = (
        store_if_large(blob_root_for(db_path), prepared.patch_json, 0)
        if prepared.patch_json is not None
        else None
    )
    comparison_id = create_comparison(
        conn,
        project_id=prepared.project_id,
        replay_run_id=replay_run_id,
        source_node_run_id=prepared.source_node_run_id,
        node_identity=prepared.node_identity,
        definition_hash_a=prepared.definition_hash_a,
        definition_hash_b=prepared.definition_hash_b,
        patch_blob=patch_blob,
        dispatch_class=prepared.dispatch_class,
        samples_per_side=prepared.samples_per_side,
        fidelity=prepared.fidelity,
    )
    record_blob_reference(conn, comparison_id, "patch", patch_blob)
    conn.commit()
    return comparison_id, patch_blob


def replay_worker_command(
    prepared: PreparedReplay, db_path: Path, replay_run_id: str, patch_blob: str | None
) -> list[str]:
    """Return the argv of the engine replay worker for a prepared replay."""
    return build_replay_worker_command(
        prepared.pipeline_path,
        Path(prepared.workspace_path),
        db_path,
        replay_run_id,
        prepared.source_node_run_id,
        prepared.samples_requested,
        patch_blob,
        prepared.definition_hash_b,
    )


def comparisons_for_pair(
    conn: sqlite3.Connection, project_id: str, identity: str, hash_a: str, hash_b: str
) -> list[dict]:
    """Stored replay comparisons of a node whose hashes are the pair, in either order, newest first."""
    pair = list_comparisons(conn, project_id, identity, hash_a, hash_b)
    if hash_a != hash_b:
        pair += list_comparisons(conn, project_id, identity, hash_b, hash_a)
    pair.sort(key=lambda comparison: (comparison["created_at"], comparison["id"]), reverse=True)
    return pair
