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

"""Per-branch records stay isolated under concurrent fan-out dispatch (REQ-PIPELINE-138).

Four branches run at once, each writing its own output, usage and output chunks, and one
holds a gate open; every persisted row is then checked for a foreign branch's data.
The continuation of an unfinished parallel region is covered by
``test_run_continuation_regions.py::test_a_parallel_fan_out_still_reruns_whole``.
"""

import json
import sqlite3
import threading
import time
from unittest.mock import patch

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from tests.test_fan_out_concurrency import _region_nodes

_ITEMS = ["a", "b", "c", "d"]
_TOKENS = {"a": 11, "b": 22, "c": 33, "d": 44}


def _run_four_branches(tmp_path, gate_item: str):
    """Run four concurrent stand-ins; *gate_item* parks its node run in ``hitl_needed``."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path, h.minimal_pipeline(_region_nodes(_ITEMS, max_parallel=4))
    )
    store = h.make_store(tmp_path)
    h.register(store, "pipe-rec")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("pipe-rec", "main")
    run = identity_store.create_run(
        pipeline_id="pipe-rec",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    everyone_running = threading.Barrier(len(_ITEMS), timeout=10)
    gate_state: dict = {"statuses_while_gated": None}

    def set_status(node_run_id: str, status: str) -> None:
        connection = sqlite3.connect(str(tmp_path / "identity.db"), timeout=30)
        try:
            connection.execute(
                "UPDATE node_runs SET status = ? WHERE id = ?", (status, node_run_id)
            )
            connection.commit()
        finally:
            connection.close()

    def fake_execute(node, *args, **kwargs):
        if node.id != "work":
            return "done", None
        item = json.loads(kwargs["upstream_input"])["item"]
        node_run_id = kwargs["node_run_id"]
        identity_store.append_output_chunk(node_run_id, run["id"], None, f"chunk-{item}")
        everyone_running.wait()
        if item == gate_item:
            set_status(node_run_id, "hitl_needed")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                observed = dict(
                    _rows(
                        tmp_path,
                        "SELECT item_key, status FROM node_runs WHERE node_id LIKE '%work%'",
                    )
                )
                finished = [k for k, v in observed.items() if v == "completed"]
                if len(finished) == len(_ITEMS) - 1:
                    break
                time.sleep(0.02)
            gate_state["statuses_while_gated"] = observed
            set_status(node_run_id, "running")
        identity_store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=node_run_id,
            node_id=node.id,
            invocation_kind="agent_node",
            outcome_status="completed",
            usage_reported=True,
            usage_input_tokens=_TOKENS[item],
            usage_output_tokens=_TOKENS[item],
        )
        identity_store.append_output_chunk(node_run_id, run["id"], None, f"tail-{item}")
        return json.dumps({"result": f"out-{item}"}), None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            "pipe-rec",
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
            hitl_db_path=tmp_path / "identity.db",
        )
    return store, run["id"], gate_state


def _rows(tmp_path, query: str, *arguments) -> list[tuple]:
    connection = sqlite3.connect(str(tmp_path / "identity.db"))
    try:
        return connection.execute(query, arguments).fetchall()
    finally:
        connection.close()


class TestPerBranchRecordsUnderConcurrency:
    def test_no_row_carries_another_branchs_data(self, tmp_path):
        store, run_id, _ = _run_four_branches(tmp_path, gate_item="b")

        node_runs = _rows(
            tmp_path,
            "SELECT id, item_key, output FROM node_runs WHERE node_id LIKE '%work%'",
        )
        assert sorted(key for _, key, _ in node_runs) == [f"regions/{i}" for i in range(4)]
        by_node_run = {}
        for node_run_id, item_key, output in node_runs:
            index = int(item_key.split("/")[1])
            item = _ITEMS[index]
            by_node_run[node_run_id] = item
            assert f"out-{item}" in (output or "")
            for other in set(_ITEMS) - {item}:
                assert f"out-{other}" not in (output or "")

        usage = _rows(
            tmp_path,
            "SELECT node_run_id, usage_input_tokens, usage_output_tokens FROM node_run_usage",
        )
        assert len(usage) == len(_ITEMS)
        for node_run_id, input_tokens, output_tokens in usage:
            expected = _TOKENS[by_node_run[node_run_id]]
            assert (input_tokens, output_tokens) == (expected, expected)

        chunks = _rows(tmp_path, "SELECT node_run_id, content FROM node_run_output_chunks")
        assert len(chunks) == 2 * len(_ITEMS)
        for node_run_id, content in chunks:
            assert content.endswith(f"-{by_node_run[node_run_id]}")

        results = json.loads(store.get_variable(run_id, "nodes.regions.output", "results"))
        assert results == [f"out-{item}" for item in _ITEMS]
        assert run_id

    def test_a_gate_blocks_only_its_own_branch(self, tmp_path):
        _, _, gate_state = _run_four_branches(tmp_path, gate_item="c")

        statuses = gate_state["statuses_while_gated"]
        assert statuses["regions/2"] == "hitl_needed"
        for index in (0, 1, 3):
            assert statuses[f"regions/{index}"] == "completed"
