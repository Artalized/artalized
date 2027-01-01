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

"""In-process launcher for hermetic test tooling (REQ-CLI-027).

Every real pipeline run goes through the server. Test tooling that must drive a
pipeline without a server (exercises, benchmarks, pack backport scripts, e2e
tests) creates the run row here with the engine library and then executes the
single ``--run-id`` worker path -- the same path the server spawns -- so a test
run and a server run share one execution path and the worker never self-creates.

This module is test tooling only. It is not a user entrypoint: real runs use
``artalized run`` or the UI.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_pipeline.engine import (
    activate_start_node,
    validate_config_payload,
    validate_inputs_payload,
    validate_pipeline_startup,
)
from artalized_pipeline.failure_reason import (
    exception_reason,
    format_run_failure_reason,
    select_failed_node,
)
from artalized_pipeline.identity import (
    IdentityStore,
    OnCapReached,
    RunFailureKind,
    RunStatus,
    TriggerSource,
)
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode

TEST_LAUNCHER_TRIGGER_METADATA = "source:test-launcher"
_DEFAULT_LANE = "main"

# The server-owned tables a worker reads: the runner resolves a pipeline's pack from
# `pipelines` and fails closed on `pack_capability_grants`, and the MCP subprocess opens the
# same database through the server's own store. Mirrors `server/artalized_server/store.py`
# (the pipelines table with a default on every NOT NULL column beyond id/workspace_path, so a
# harness may register a row from just those two); kept here once for every hermetic harness.
_SERVER_PIPELINES_DDL = """
CREATE TABLE IF NOT EXISTS pipelines (
    id TEXT PRIMARY KEY,
    workspace_path TEXT NOT NULL,
    pipeline_config TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'registered',
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    last_error TEXT,
    pid INTEGER,
    scheduled_at TEXT,
    created_at TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT '',
    registrant_subject TEXT,
    registrant_email TEXT,
    registrant_via_localhost INTEGER NOT NULL DEFAULT 0,
    quarantined INTEGER NOT NULL DEFAULT 0,
    retired INTEGER NOT NULL DEFAULT 0,
    pack TEXT,
    retired_message TEXT
)
"""
_SERVER_GRANTS_DDL = """
CREATE TABLE IF NOT EXISTS pack_capability_grants (
    pack TEXT NOT NULL DEFAULT '',
    capability TEXT NOT NULL,
    granted_at TEXT NOT NULL,
    PRIMARY KEY (pack, capability)
)
"""


class RunLaunchError(Exception):
    """The launcher could not create a runnable run row."""


def select_start_node(config: PipelineConfig) -> PipelineNode | None:
    """Return the start node whose run lane the launcher triggers, or None.

    When a pipeline declares several start nodes the first one wins, matching
    the lane selection the engine CLI has always applied.
    """
    start_nodes = [node for node in config.nodes if node.type == NodeType.START]
    return start_nodes[0] if start_nodes else None


def activate_run_row(
    config: PipelineConfig,
    pipeline_path: Path,
    identity_store: IdentityStore,
    trigger_metadata: str = TEST_LAUNCHER_TRIGGER_METADATA,
) -> dict:
    """Create the run row for a validated pipeline and return it.

    A pipeline with a start node is activated through its run lane, honouring the
    lane's concurrency cap: a queued activation returns a ``pending`` row, a
    dropped one raises. A pipeline with no start node gets a ``running`` row on
    the default lane so the worker always has a row to execute against.
    """
    dag_snapshot_id = hashlib.sha256(pipeline_path.read_bytes()).hexdigest()
    start_node = select_start_node(config)
    if start_node is None:
        return _create_laneless_run(config, identity_store, dag_snapshot_id, trigger_metadata)

    try:
        run = activate_start_node(
            config=config,
            start_node=start_node,
            identity_store=identity_store,
            trigger_source=TriggerSource.API,
            dag_snapshot_id=dag_snapshot_id,
            trigger_metadata=trigger_metadata,
        )
    except ConcurrencyKeyRefusal as refusal:
        raise RunLaunchError(str(refusal)) from refusal
    if run is None:
        run_lane = start_node.start_config.run_lane if start_node.start_config else ""
        raise RunLaunchError(
            f"activation dropped — cap reached (run_lane='{run_lane}', policy=drop)"
        )
    return run


def _create_laneless_run(
    config: PipelineConfig,
    identity_store: IdentityStore,
    dag_snapshot_id: str,
    trigger_metadata: str,
) -> dict:
    branch = identity_store.get_or_create_branch(
        pipeline_id=config.id,
        branch_name=_DEFAULT_LANE,
        max_concurrent_runs=1,
        on_cap_reached=OnCapReached.QUEUE,
    )
    run = identity_store.create_run(
        pipeline_id=config.id,
        branch_id=branch["id"],
        trigger_source=TriggerSource.API,
        dag_snapshot_id=dag_snapshot_id,
        trigger_metadata=trigger_metadata,
    )
    return identity_store.transition_run(run["id"], RunStatus.RUNNING)


def create_test_run(
    pipeline_path: Path,
    workspace_root: Path,
    db_path: Path,
    inputs: dict[str, str] | None = None,
    config_overrides: dict[str, str] | None = None,
    binding_profile: str | None = None,
) -> str:
    """Validate the pipeline, create its run row and return the run id.

    ``inputs`` are checked against the pipeline's declared ``inputs:`` and then
    serialised into the row's ``trigger_metadata`` exactly as the server's
    trigger handler does, so ``${pipeline.<input_id>}`` resolves for the worker.
    ``config_overrides`` are validated here so a bad override fails before a row
    exists; the worker receives them as ``--config`` arguments.
    ``binding_profile`` is the profile the worker will run under; startup
    validation must use it, or a pipeline whose only shipped profile is the
    override fails here.

    Raises:
        RunLaunchError: the inputs or config overrides are invalid, the lane's
            cap dropped the activation, or the concurrency key refused it.
        PipelineStartupError: pipeline startup validation failed.
    """
    pipeline_path = Path(pipeline_path).resolve()
    config = validate_pipeline_startup(
        Path(workspace_root).resolve(), pipeline_path, binding_profile=binding_profile
    )
    input_errors = validate_inputs_payload(config, inputs)
    if input_errors:
        raise RunLaunchError("; ".join(input_errors))
    if config_overrides:
        errors = validate_config_payload(config, config_overrides)
        if errors:
            raise RunLaunchError("invalid config overrides: " + "; ".join(errors))

    trigger_metadata = json.dumps(inputs) if inputs else TEST_LAUNCHER_TRIGGER_METADATA
    run = activate_run_row(config, pipeline_path, IdentityStore(Path(db_path)), trigger_metadata)
    return run["id"]


def ensure_server_pipelines_table(connection: sqlite3.Connection) -> None:
    """Create the server's ``pipelines`` table on ``connection`` when it is absent."""
    connection.execute(_SERVER_PIPELINES_DDL)


def register_server_pipeline(
    connection: sqlite3.Connection,
    pipeline_id: str,
    workspace_path: Path,
    pipeline_config: str = "",
    pack: str | None = None,
) -> None:
    """Insert the ``pipelines`` row a worker looks up for ``pipeline_id`` unless one exists."""
    ensure_server_pipelines_table(connection)
    now = datetime.now(timezone.utc).isoformat()
    connection.execute(
        "INSERT OR IGNORE INTO pipelines "
        "(id, workspace_path, pipeline_config, created_at, updated_at, pack) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (pipeline_id, str(workspace_path), pipeline_config, now, now, pack),
    )


def seed_server_registry(
    db_path: Path,
    workspace_root: Path,
    pipelines: list[tuple[str, str, str]],
    capabilities: tuple[str, ...],
) -> None:
    """Register pipelines and grant capabilities to their pack in the server tables.

    ``pipelines`` is ``(pipeline_id, pipeline_config_path, pack)`` per pipeline; each
    capability is granted to the first pipeline's pack. A fresh database otherwise
    leaves every capability ungranted, so agent nodes fail "Not logged in". Idempotent.

    Raises:
        RunLaunchError: ``pipelines`` is empty.
    """
    if not pipelines:
        raise RunLaunchError("no pipelines to register in the server tables")
    now = datetime.now(timezone.utc).isoformat()
    connection = sqlite3.connect(str(db_path))
    try:
        ensure_server_pipelines_table(connection)
        connection.execute(_SERVER_GRANTS_DDL)
        for pipeline_id, pipeline_config, pack in pipelines:
            connection.execute(
                "INSERT OR REPLACE INTO pipelines "
                "(id, workspace_path, pipeline_config, status, created_at, updated_at, pack) "
                "VALUES (?, ?, ?, 'registered', ?, ?, ?)",
                (pipeline_id, str(workspace_root), pipeline_config, now, now, pack),
            )
        for capability in capabilities:
            connection.execute(
                "INSERT OR REPLACE INTO pack_capability_grants (pack, capability, granted_at) "
                "VALUES (?, ?, ?)",
                (pipelines[0][2], capability, now),
            )
        connection.commit()
    finally:
        connection.close()


def grant_capability(db_path: Path, pack: str, capability: str) -> None:
    """Grant ``capability`` to exactly ``pack`` in the state database at ``db_path``. Idempotent."""
    now = datetime.now(timezone.utc).isoformat()
    connection = sqlite3.connect(str(db_path))
    try:
        connection.execute(_SERVER_GRANTS_DDL)
        connection.execute(
            "INSERT OR REPLACE INTO pack_capability_grants (pack, capability, granted_at) "
            "VALUES (?, ?, ?)",
            (pack, capability, now),
        )
        connection.commit()
    finally:
        connection.close()


def grant_unqualified_capability(db_path: Path, capability: str) -> None:
    """Grant ``capability`` to every pack in the state database at ``db_path``. Idempotent.

    An unqualified grant (empty pack) covers any pipeline, registered or not, so a
    scratch database that never registers its pipelines can still hold one.
    """
    grant_capability(db_path, "", capability)


def build_worker_command(
    run_id: str,
    pipeline_path: Path,
    workspace_root: Path,
    db_path: Path,
    extra_args: list[str] | None = None,
) -> list[str]:
    """Return the argv of the ``--run-id`` worker for subprocess callers.

    Callers keep their process isolation by spawning this command themselves;
    ``extra_args`` carries ``--binding-profile``, ``--input``, ``--config`` and
    ``--exec-cwd``.
    """
    return [
        sys.executable,
        "-m",
        "artalized_pipeline.cli",
        "run",
        str(pipeline_path),
        "--workspace",
        str(workspace_root),
        "--db",
        str(db_path),
        "--run-id",
        run_id,
        *(extra_args or []),
    ]


def build_replay_worker_command(
    pipeline_path: Path,
    workspace_root: Path,
    db_path: Path,
    replay_run_id: str,
    source_node_run_id: str,
    samples_per_side: int,
    patch_blob_ref: str | None = None,
    definition_hash_b: str | None = None,
    pack: str | None = None,
) -> list[str]:
    """Return the argv of the ``replay`` worker the server spawns for a replay run.

    The server has already created the replay run and its comparison row;
    ``definition_hash_b`` is the patched definition hash it computed, which the
    worker asserts it reproduces.
    """
    command = [
        sys.executable,
        "-m",
        "artalized_pipeline.cli",
        "replay",
        "--pipeline",
        str(pipeline_path),
        "--workspace",
        str(workspace_root),
        "--db",
        str(db_path),
        "--replay-run-id",
        replay_run_id,
        "--source-node-run-id",
        source_node_run_id,
        "--samples",
        str(samples_per_side),
    ]
    if patch_blob_ref:
        command += ["--patch-blob", patch_blob_ref]
    if definition_hash_b:
        command += ["--definition-hash-b", definition_hash_b]
    if pack:
        command += ["--pack", pack]
    return command


def finish_test_run(db_path: Path, run_id: str, exception: Exception | None = None) -> None:
    """Stamp a launcher-created run terminal once its worker has exited.

    The worker never transitions a run it did not create, and no server runner
    observes a launcher run, so the launcher's caller records the outcome here:
    ``completed`` when ``exception`` is None, otherwise ``failed`` with the
    failing node's own reason in preference to the wrapping exception's text.
    """
    identity_store = IdentityStore(Path(db_path))
    if exception is None:
        identity_store.transition_run(run_id, RunStatus.COMPLETED)
        return
    selected = select_failed_node(identity_store.list_node_runs(run_id))
    reason = format_run_failure_reason(*selected) if selected else exception_reason(exception)
    identity_store.transition_run(
        run_id,
        RunStatus.FAILED,
        failure_reason=reason,
        failure_kind=RunFailureKind.NODE_FAILURE,
    )
