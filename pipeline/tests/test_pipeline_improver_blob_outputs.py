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

"""REQ-SERVER-039 bug-001: improver scripts resolve blob-stored node outputs."""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts")
)

import improver_backport  # noqa: E402
import improver_harness  # noqa: E402
import improver_trace  # noqa: E402

from artalized_pipeline.history_blobs import blob_digest_of  # noqa: E402
from artalized_pipeline.identity import IdentityStore, NodeRunStatus  # noqa: E402

_LARGE_OUTPUT = "z" * 500


def _completed_run(tmp_path: Path) -> tuple[Path, str]:
    database = tmp_path / "state.db"
    store = IdentityStore(database, blob_threshold_bytes=50)
    branch = store.create_branch("pipe", "main")
    run = store.create_run(
        pipeline_id="pipe", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="snap"
    )
    node_run = store.create_node_run(run["id"], "node", short_id="node", variable_scope=run["id"])
    store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED, output=_LARGE_OUTPUT)
    return database, run["id"]


def test_output_is_stored_by_reference(tmp_path: Path) -> None:
    import sqlite3

    database, _run_id = _completed_run(tmp_path)
    stored = sqlite3.connect(database).execute("SELECT output FROM node_runs").fetchone()[0]
    assert blob_digest_of(stored) is not None


def test_trace_reads_resolved_output(tmp_path: Path) -> None:
    database, run_id = _completed_run(tmp_path)
    assert improver_trace.read_node_outputs(database, run_id) == {"node": _LARGE_OUTPUT}


def test_harness_recorded_outputs_resolve_blobs(tmp_path: Path) -> None:
    database, run_id = _completed_run(tmp_path)
    assert improver_harness.recorded_outputs(database, run_id) == {"node": _LARGE_OUTPUT}


def test_backport_handler_outputs_resolve_blobs(tmp_path: Path) -> None:
    database, run_id = _completed_run(tmp_path)
    resolved = improver_backport._resolve_declared_outputs(
        {"status": "${nodes.node.output}"}, database, run_id
    )
    assert resolved["status"] == _LARGE_OUTPUT
