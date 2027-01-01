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

"""REQ-SERVER-037 task-01: the engine's run-level dispatch gate.

Covers the `_wait_while_run_paused` gate at the head of the `while ready:`
dispatch loop in `run_pipeline` -- it must block new node dispatch while
`runs.status == "paused"`, release on `running`, stop on `cancelled`, and be
a no-op with no identity store (the legacy CLI path).
"""

import threading
import time
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import RunCancelledWhilePaused, run_pipeline
from artalized_pipeline.identity import RunStatus

_make_store = h.make_store
_make_identity_store = h.make_identity_store
_register = h.register
_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline


def _two_node_pipeline(tmp_path, pipeline_id: str):
    return _write_pipeline(
        tmp_path,
        _minimal_pipeline(
            {
                "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                "b": {
                    "type": "script",
                    "script": "echo b",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.a.output}"},
                },
            },
            id=pipeline_id,
        ),
    )


def _fake_execute(
    node,
    config,
    workspace_root,
    model_mapping,
    pipeline_id,
    predecessor_session_id=None,
    branch_keys=None,
    **kwargs,
):
    """Return "ok" the way the runner would deliver it for *node* (mirrors
    `_typed_or_plain` in test_engine.py): a node with a declared output
    schema expects its captured output as JSON."""
    if node.output_schema:
        return '{"output": "ok"}', None
    return "ok", None


class TestRunPauseGate:
    def _make_run(self, tmp_path, pipeline_id: str):
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        return identity_store, run["id"]

    def test_paused_run_blocks_dispatch_until_resumed(self, tmp_path):
        """(a)+(b): a paused run row blocks the next node's dispatch -- no new
        `node_runs` row is created -- until the status flips back to
        `running`, at which point dispatch continues and nothing already
        completed re-executes."""
        pipeline_id = "pipe-pause-gate-block"
        pipeline_path = _two_node_pipeline(tmp_path, pipeline_id)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        identity_store, run_id = self._make_run(tmp_path, pipeline_id)
        identity_store.transition_run(run_id, RunStatus.PAUSED)

        released = threading.Event()

        def flip_to_running_after_delay():
            time.sleep(0.6)
            # No `node_runs` row for "b" must exist yet -- the gate is still
            # holding the loop before "b" was ever dispatched.
            node_ids = {nr["node_id"] for nr in identity_store.list_node_runs(run_id)}
            assert "b" not in node_ids
            identity_store.transition_run(run_id, RunStatus.RUNNING)
            released.set()

        thread = threading.Thread(target=flip_to_running_after_delay)
        thread.start()
        try:
            with patch("artalized_pipeline.engine.execute_node", side_effect=_fake_execute):
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run_id,
                    identity_store=identity_store,
                )
        finally:
            thread.join(timeout=5)

        assert released.is_set()
        node_runs = identity_store.list_node_runs(run_id)
        statuses = {nr["node_id"]: nr["status"] for nr in node_runs}
        assert statuses == {"a": "completed", "b": "completed"}

    def test_cancelled_while_paused_stops_dispatch(self, tmp_path):
        """(c): flipping a paused run to `cancelled` stops dispatch -- the
        engine raises rather than attempting its own `paused -> completed`
        transition, which the run-status state machine rejects."""
        pipeline_id = "pipe-pause-gate-cancel"
        pipeline_path = _two_node_pipeline(tmp_path, pipeline_id)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        identity_store, run_id = self._make_run(tmp_path, pipeline_id)
        identity_store.transition_run(run_id, RunStatus.PAUSED)

        def flip_to_cancelled_after_delay():
            time.sleep(0.6)
            identity_store.transition_run(run_id, RunStatus.CANCELLED)

        thread = threading.Thread(target=flip_to_cancelled_after_delay)
        thread.start()
        try:
            with patch("artalized_pipeline.engine.execute_node", side_effect=_fake_execute):
                with pytest.raises(RunCancelledWhilePaused):
                    run_pipeline(
                        pipeline_id,
                        pipeline_path,
                        tmp_path,
                        store,
                        run_id=run_id,
                        identity_store=identity_store,
                    )
        finally:
            thread.join(timeout=5)

        run = identity_store.get_run(run_id)
        assert run["status"] == "cancelled"
        node_ids = {nr["node_id"] for nr in identity_store.list_node_runs(run_id)}
        assert "b" not in node_ids

    def test_no_identity_store_is_unaffected(self, tmp_path):
        """(d): the legacy CLI path (no run_id/identity_store) never gates,
        so a plain in-process run behaves exactly as before."""
        pipeline_id = "pipe-pause-gate-no-store"
        pipeline_path = _two_node_pipeline(tmp_path, pipeline_id)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)

        with patch("artalized_pipeline.engine.execute_node", side_effect=_fake_execute):
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)

        assert store.get_completed_node_ids(pipeline_id) == {"a", "b"}
        record = store.get_pipeline(pipeline_id)
        assert record["status"] == "complete"
