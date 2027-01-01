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

"""Concurrent dispatch of parallel fan-out branches (REQ-PIPELINE-138).

This module holds the ``max_parallel`` declaration and engine-setting checks;
the dispatch behavior tests join it as the dispatch lands.
"""

import json
import os
import sqlite3
import subprocess
import threading
import time
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.branch_cancellation import active_cancellation, cancel_aware_sleep
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.engine import (
    NodeExecutionError,
    PipelineStartupError,
    _WatchdogRunBudget,
    load_pipeline_config,
    run_pipeline,
)
from artalized_pipeline.engine_config import MAX_FAN_OUT_PARALLEL_ENV_VAR, load_engine_config
from artalized_pipeline.runner import _record_node_run_pid

from .conftest import REPO_ROOT


def _fan_out_node(**extra: object) -> dict:
    node: dict = {"type": "fan-out", "items": ["a", "b"]}
    node.update(extra)
    return node


def _load(tmp_path, nodes: dict):
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    return load_pipeline_config(pipeline_path)


class TestMaxParallelDeclaration:
    def test_valid_max_parallel_is_parsed(self, tmp_path):
        config = _load(tmp_path, {"fan": _fan_out_node(max_parallel=2)})
        node = next(n for n in config.nodes if n.id == "fan")
        assert node.fan_out_config.max_parallel == 2

    def test_omitted_max_parallel_defaults_to_none(self, tmp_path):
        config = _load(tmp_path, {"fan": _fan_out_node()})
        node = next(n for n in config.nodes if n.id == "fan")
        assert node.fan_out_config.max_parallel is None

    @pytest.mark.parametrize("bad_value", [0, -1, 1.5, "2", True])
    def test_invalid_max_parallel_is_refused_naming_node(self, tmp_path, bad_value):
        with pytest.raises(PipelineStartupError, match="fan.*max_parallel|max_parallel.*fan"):
            _load(tmp_path, {"fan": _fan_out_node(max_parallel=bad_value)})

    def test_max_parallel_with_sequential_is_refused(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="fan.*max_parallel|max_parallel.*fan"):
            _load(tmp_path, {"fan": _fan_out_node(concurrency="sequential", max_parallel=2)})

    def test_max_parallel_on_non_fan_out_is_refused(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="solo.*max_parallel|max_parallel.*solo"):
            _load(tmp_path, {"solo": {"type": "script", "script": "echo x", "max_parallel": 2}})


class TestEngineSettingMaxFanOutParallel:
    def test_default_is_four(self, monkeypatch):
        monkeypatch.delenv(MAX_FAN_OUT_PARALLEL_ENV_VAR, raising=False)
        assert load_engine_config().max_fan_out_parallel == 4

    def test_override_is_honored(self, monkeypatch):
        monkeypatch.setenv(MAX_FAN_OUT_PARALLEL_ENV_VAR, "3")
        assert load_engine_config().max_fan_out_parallel == 3

    @pytest.mark.parametrize("bad_value", ["0", "-2", "abc"])
    def test_invalid_override_is_refused_naming_variable(self, monkeypatch, bad_value):
        monkeypatch.setenv(MAX_FAN_OUT_PARALLEL_ENV_VAR, bad_value)
        with pytest.raises(ValueError, match=MAX_FAN_OUT_PARALLEL_ENV_VAR):
            load_engine_config()


def _region_nodes(
    items: list[str], *, policy: str = "fail_fast", max_parallel: int | None = None
) -> dict:
    """A start -> fan-out -> work -> merge region with an aggregated ``results`` output."""
    fan_out: dict = {
        "type": "fan-out",
        "items": items,
        "policy": policy,
        "outputs": {"results": "${nodes.work.result}[]"},
        "input": {"u": "${nodes.begin.output}"},
    }
    if max_parallel is not None:
        fan_out["max_parallel"] = max_parallel
    return {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": fan_out,
        "work": {
            "type": "script",
            "script": "echo",
            "outputs": {"result": {"type": "string"}},
            "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
        },
        "sync": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
    }


def _run(
    tmp_path, nodes: dict, behavior, *, expect_failure: bool = False, with_kwargs: bool = False
):
    """Run the region with *behavior(item)* standing in for each ``work`` branch.

    With ``with_kwargs`` the behavior also receives the ``execute_node`` keyword arguments.
    """
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, "pipe-par")
    run_arguments: dict = {}
    if with_kwargs:
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-par", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-par",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        run_arguments = {
            "run_id": run["id"],
            "identity_store": identity_store,
            "hitl_db_path": tmp_path / "identity.db",
        }
        store.run_key = run["id"]

    def fake_execute(node, *args, **kwargs):
        if node.id == "producer":
            return "a\nb", None
        if node.id != "work":
            return "done", None
        item = json.loads(kwargs["upstream_input"])["item"]
        result = behavior(item, kwargs) if with_kwargs else behavior(item)
        return json.dumps({"result": result}), None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        if expect_failure:
            with pytest.raises(Exception) as raised:
                run_pipeline("pipe-par", pipeline_path, tmp_path, store, **run_arguments)
            return store, raised.value
        run_pipeline("pipe-par", pipeline_path, tmp_path, store, **run_arguments)
    return store, None


def _statuses(store, run_id: str | None = None) -> list[str]:
    rows = store.get_instance_rows("pipe-par", "regions", run_id=run_id)
    return [row["status"] for row in rows]


class TestConcurrentDispatch:
    def test_branches_overlap(self, tmp_path):
        barrier = threading.Barrier(3, timeout=5)

        def behavior(item: str) -> str:
            barrier.wait()
            return f"out-{item}"

        store, _ = _run(tmp_path, _region_nodes(["a", "b", "c"]), behavior)

        assert _statuses(store) == ["complete"] * 3
        values = json.loads(store.get_variable("pipe-par", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b", "out-c"]

    def test_max_parallel_caps_the_branches_running_at_once(self, tmp_path):
        guard = threading.Lock()
        live = {"now": 0, "peak": 0}
        both_running = threading.Barrier(2, timeout=5)

        def behavior(item: str) -> str:
            with guard:
                live["now"] += 1
                live["peak"] = max(live["peak"], live["now"])
            if item in ("a", "b"):
                both_running.wait()
            threading.Event().wait(0.05)
            with guard:
                live["now"] -= 1
            return f"out-{item}"

        store, _ = _run(tmp_path, _region_nodes(["a", "b", "c", "d"], max_parallel=2), behavior)

        assert live["peak"] == 2
        assert _statuses(store) == ["complete"] * 4

    def test_aggregation_keeps_item_order_under_reverse_completion(self, tmp_path):
        finished = {name: threading.Event() for name in ("a", "b", "c")}

        def behavior(item: str) -> str:
            waits_for = {"a": "b", "b": "c", "c": None}[item]
            if waits_for is not None:
                assert finished[waits_for].wait(5)
            finished[item].set()
            return f"out-{item}"

        store, _ = _run(tmp_path, _region_nodes(["a", "b", "c"]), behavior)

        values = json.loads(store.get_variable("pipe-par", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b", "out-c"]

    def test_partial_success_runs_every_branch_and_records_the_error(self, tmp_path):
        def behavior(item: str) -> str:
            if item == "b":
                raise NodeExecutionError("branch b failed")
            return f"out-{item}"

        store, _ = _run(
            tmp_path, _region_nodes(["a", "b", "c"], policy="partial_success"), behavior
        )

        assert _statuses(store) == ["complete", "failed", "complete"]
        values = json.loads(store.get_variable("pipe-par", "nodes.regions.output", "results"))
        errors = json.loads(
            store.get_variable("pipe-par", "nodes.regions.output", "results_errors")
        )
        assert values == ["out-a", None, "out-c"]
        assert errors[0] is None and errors[1] is not None and errors[2] is None
        assert store.get_pipeline("pipe-par")["status"] == "complete"

    def test_fail_fast_cancels_the_running_sibling_and_leaves_the_rest_not_started(self, tmp_path):
        b_started = threading.Event()
        started: list[str] = []

        def behavior(item: str) -> str:
            started.append(item)
            if item == "a":
                assert b_started.wait(5)
                raise NodeExecutionError("branch a failed")
            b_started.set()
            cancel_aware_sleep(30)
            return f"out-{item}"

        store, error = _run(
            tmp_path,
            _region_nodes(["a", "b", "c"], max_parallel=2),
            behavior,
            expect_failure=True,
        )

        assert "branch a failed" in str(error)
        assert "c" not in started
        assert _statuses(store) == ["failed", "cancelled", "not_started"]
        assert store.get_pipeline("pipe-par")["status"] == "failed"

    def test_branch_rows_move_through_running_before_complete(self, tmp_path):
        observed: list[list[str]] = []
        hold = threading.Barrier(2, timeout=5)
        sampled = threading.Event()

        def behavior(item: str) -> str:
            hold.wait()
            if item == "a":
                observed.append(_statuses(store_holder["store"]))
                sampled.set()
            else:
                # Without this wait the other branch can complete before "a" samples the rows.
                assert sampled.wait(5)
            return f"out-{item}"

        store_holder: dict = {}
        original_make_store = h.make_store

        def capturing_make_store(path):
            store_holder["store"] = original_make_store(path)
            return store_holder["store"]

        with patch.object(h, "make_store", capturing_make_store):
            _run(tmp_path, _region_nodes(["a", "b"]), behavior)

        assert observed == [["running", "running"]]


def _dynamic_region_nodes() -> dict:
    nodes = _region_nodes([])
    nodes["producer"] = {"type": "script", "script": "echo placeholder"}
    nodes["regions"].pop("items")
    nodes["regions"]["dynamic"] = True
    nodes["regions"]["input"] = {"u": "${nodes.producer.output}"}
    return nodes


def _node_run_statuses(store, tmp_path) -> dict[str, str]:
    """Interior ``work`` node-run statuses keyed by item key, from the identity database."""
    connection = sqlite3.connect(str(tmp_path / "identity.db"))
    try:
        rows = connection.execute(
            "SELECT item_key, status FROM node_runs WHERE node_id LIKE '%work%'"
        ).fetchall()
    finally:
        connection.close()
    return {str(key): status for key, status in rows}


class TestDynamicConcurrentDispatch:
    def test_dynamic_branches_overlap(self, tmp_path):
        barrier = threading.Barrier(2, timeout=5)

        def behavior(item: str) -> str:
            barrier.wait()
            return f"out-{item}"

        store, _ = _run(tmp_path, _dynamic_region_nodes(), behavior)

        assert _statuses(store) == ["complete"] * 2
        values = json.loads(store.get_variable("pipe-par", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b"]

    def test_max_parallel_one_never_overlaps(self, tmp_path):
        guard = threading.Lock()
        live = {"now": 0, "peak": 0}

        def behavior(item: str) -> str:
            with guard:
                live["now"] += 1
                live["peak"] = max(live["peak"], live["now"])
            threading.Event().wait(0.05)
            with guard:
                live["now"] -= 1
            return f"out-{item}"

        _run(tmp_path, _region_nodes(["a", "b", "c"], max_parallel=1), behavior)

        assert live["peak"] == 1


class TestFailFastTerminatesSiblings:
    def test_running_sibling_process_is_terminated(self, tmp_path):
        b_started = threading.Event()
        spawned: dict = {}

        def behavior(item: str, kwargs: dict) -> str:
            if item == "a":
                assert b_started.wait(5)
                raise NodeExecutionError("branch a failed")
            process = subprocess.Popen(["sleep", "30"], start_new_session=True)
            spawned["process"] = process
            _record_node_run_pid(kwargs["db_path"], kwargs["node_run_id"], process.pid)
            spawned["node_run_id"] = kwargs["node_run_id"]
            b_started.set()
            cancel_aware_sleep(30)
            return "unreachable"

        try:
            store, error = _run(
                tmp_path,
                _region_nodes(["a", "b", "c"], max_parallel=2),
                behavior,
                expect_failure=True,
                with_kwargs=True,
            )
            process = spawned["process"]
            assert process.wait(timeout=10) != 0
            assert "branch a failed" in str(error)
            assert _statuses(store, store.run_key) == ["failed", "cancelled", "not_started"]
            assert _node_run_statuses(store, tmp_path).get("regions/1") == "cancelled"
            assert "regions/2" not in _node_run_statuses(store, tmp_path)
            with pytest.raises(ProcessLookupError):
                os.kill(process.pid, 0)
        finally:
            if "process" in spawned and spawned["process"].poll() is None:
                spawned["process"].kill()

    def test_gate_waiting_sibling_is_cancelled(self, tmp_path):
        b_gate_open = threading.Event()

        def behavior(item: str, kwargs: dict) -> str:
            if item == "a":
                assert b_gate_open.wait(5)
                raise NodeExecutionError("branch a failed")
            connection = sqlite3.connect(str(kwargs["db_path"]), timeout=30)
            try:
                connection.execute(
                    "UPDATE node_runs SET status = 'hitl_needed' WHERE id = ?",
                    (kwargs["node_run_id"],),
                )
                connection.execute(_HITL_ITEMS_TABLE)
                connection.execute(
                    "INSERT INTO hitl_items (id, status, node_run_id) VALUES (?, 'pending', ?)",
                    ("gate-item", kwargs["node_run_id"]),
                )
                connection.commit()
            finally:
                connection.close()
            b_gate_open.set()
            cancel_aware_sleep(30)
            return "unreachable"

        store, error = _run(
            tmp_path,
            _region_nodes(["a", "b"], max_parallel=2),
            behavior,
            expect_failure=True,
            with_kwargs=True,
        )

        assert "branch a failed" in str(error)
        assert _statuses(store, store.run_key) == ["failed", "cancelled"]
        assert _node_run_statuses(store, tmp_path).get("regions/1") == "cancelled"
        connection = sqlite3.connect(str(tmp_path / "identity.db"))
        try:
            gate_status = connection.execute(
                "SELECT status FROM hitl_items WHERE id = 'gate-item'"
            ).fetchone()[0]
        finally:
            connection.close()
        assert gate_status == "resolved"


_HITL_ITEMS_TABLE = (
    "CREATE TABLE IF NOT EXISTS hitl_items "
    "(id TEXT PRIMARY KEY, status TEXT, response TEXT, node_run_id TEXT, updated_at TEXT)"
)
_WAIT_SECONDS = 10.0


def _identity_run(tmp_path, nodes: dict):
    """A pipeline, state store and identity-store run ready for ``run_pipeline``."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, "pipe-par")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("pipe-par", "main")
    run = identity_store.create_run(
        pipeline_id="pipe-par", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    store.run_key = run["id"]
    arguments = {
        "run_id": run["id"],
        "identity_store": identity_store,
        "hitl_db_path": tmp_path / "identity.db",
    }
    return store, pipeline_path, arguments


def _all_node_runs(tmp_path) -> list[tuple[str, str, str | None]]:
    connection = sqlite3.connect(str(tmp_path / "identity.db"))
    try:
        return connection.execute("SELECT node_id, status, item_key FROM node_runs").fetchall()
    finally:
        connection.close()


class TestCancelledBranchStartsNothingMore:
    def test_sibling_between_two_nodes_does_not_start_its_next_node(self, tmp_path):
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "outputs": {"results": "${nodes.work2.result}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work1": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
            },
            "work2": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {"src": "${nodes.work1.result}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work2.result}"}},
        }
        store, pipeline_path, arguments = _identity_run(tmp_path, nodes)
        b_between_nodes = threading.Event()
        work2_executed: list[str] = []
        real_branch_node = engine._execute_branch_node

        def hold_b_between_its_nodes(ctx, node, frames, attempt):
            if node.id == "work2" and frames[-1].item_value == "b":
                b_between_nodes.set()
                deadline = time.monotonic() + _WAIT_SECONDS
                while not active_cancellation().is_cancelled() and time.monotonic() < deadline:
                    time.sleep(0.01)
            return real_branch_node(ctx, node, frames, attempt)

        def fake_execute(node, *args, **kwargs):
            if node.id == "work1" and json.loads(kwargs["upstream_input"])["item"] == "a":
                assert b_between_nodes.wait(_WAIT_SECONDS)
                raise NodeExecutionError("branch a failed")
            if node.id == "work2":
                work2_executed.append(node.id)
            return json.dumps({"result": "x"}), None

        with (
            patch("artalized_pipeline.engine._execute_branch_node", hold_b_between_its_nodes),
            patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute),
        ):
            with pytest.raises(NodeExecutionError, match="branch a failed"):
                run_pipeline("pipe-par", pipeline_path, tmp_path, store, **arguments)

        assert work2_executed == []
        assert not [row for row in _all_node_runs(tmp_path) if row[1] == "running"]
        assert (
            store.get_instance_rows("pipe-par", "regions", run_id=store.run_key)[1]["status"]
            == "cancelled"
        )

    def test_called_pipeline_node_run_of_a_cancelled_sibling_is_cancelled(self, tmp_path):
        pipelines_dir = tmp_path / ".artalized" / "pipelines"
        pipelines_dir.mkdir(parents=True)
        callee = {
            "pipeline": {"id": "callee", "nodes": {"leaf": {"type": "script", "script": "x"}}}
        }
        (pipelines_dir / "callee.yaml").write_text(yaml.dump(callee))
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }
        store, pipeline_path, arguments = _identity_run(tmp_path, nodes)
        leaf_starts = []
        guard = threading.Lock()
        second_started = threading.Event()
        cancelled_seen = threading.Event()

        def fake_execute(node, *args, **kwargs):
            if node.id != "leaf":
                return "done", None
            with guard:
                leaf_starts.append(1)
                position = len(leaf_starts)
            if position == 1:
                assert second_started.wait(_WAIT_SECONDS)
                raise NodeExecutionError("first failed")
            second_started.set()
            # A tool run that does not watch the token: it ends only when it returns.
            deadline = time.monotonic() + _WAIT_SECONDS
            while not active_cancellation().is_cancelled() and time.monotonic() < deadline:
                time.sleep(0.01)
            cancelled_seen.set()
            return "late", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(Exception, match="first failed"):
                run_pipeline("pipe-par", pipeline_path, tmp_path, store, **arguments)

        assert cancelled_seen.is_set()
        leaf_statuses = {
            item_key: status
            for node_id, status, item_key in _all_node_runs(tmp_path)
            if node_id == "leaf"
        }
        # Whichever branch's leaf started first failed; the other branch's leaf was cancelled.
        assert sorted(leaf_statuses.values()) == ["cancelled", "failed"]

    def test_sequential_partial_success_fan_out_in_a_cancelled_branch_stops(self, tmp_path):
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "outer": {
                "type": "fan-out",
                "items": ["x", "y"],
                "as": "o",
                "input": {"u": "${nodes.begin.output}"},
            },
            "inner": {
                "type": "fan-out",
                "items": ["p", "q", "r"],
                "concurrency": "sequential",
                "policy": "partial_success",
                "input": {"u": "${nodes.outer.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "up": "${nodes.inner.output}",
                    "o": "${o.value}",
                    "i": "${item.value}",
                },
            },
            "check": {
                "type": "script",
                "script": "echo",
                "outputs": {"verdict": {"type": "string"}},
                "input": {"up": "${nodes.outer.output}", "o": "${o.value}"},
            },
            "m_inner": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
            "m_outer": {
                "type": "merge",
                "input": {"u": "${nodes.m_inner.output}", "c": "${nodes.check.verdict}"},
            },
        }
        store, pipeline_path, arguments = _identity_run(tmp_path, nodes)
        x_first_work_started = threading.Event()
        started: list[str] = []

        def fake_execute(node, *args, **kwargs):
            if node.id == "check":
                if json.loads(kwargs["upstream_input"])["o"] == "y":
                    assert x_first_work_started.wait(_WAIT_SECONDS)
                    raise NodeExecutionError("outer branch y failed")
                return json.dumps({"verdict": "ok"}), None
            if node.id != "work":
                return "done", None
            data = json.loads(kwargs["upstream_input"])
            started.append(f"{data['o']}/{data['i']}")
            if data["o"] == "y":
                return json.dumps({"result": "y"}), None
            x_first_work_started.set()
            cancel_aware_sleep(_WAIT_SECONDS)
            return json.dumps({"result": "unreachable"}), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(NodeExecutionError, match="outer branch y failed"):
                run_pipeline("pipe-par", pipeline_path, tmp_path, store, **arguments)

        assert [entry for entry in started if entry.startswith("x/")] == ["x/p"]
        inner_rows = store.get_instance_rows(
            "pipe-par", "outer.branches.0.nodes.inner", run_id=store.run_key
        )
        assert [row["status"] for row in inner_rows] == ["cancelled", "not_started", "not_started"]


class TestSharedRunStateUnderConcurrency:
    def test_watchdog_run_budget_loses_no_update_across_threads(self):
        budget = _WatchdogRunBudget()
        thread_count, additions_per_thread = 8, 5000

        def hammer() -> None:
            for _ in range(additions_per_thread):
                budget.add(1)

        threads = [threading.Thread(target=hammer) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert budget.consumed_tokens == thread_count * additions_per_thread


class TestParallelReferencePipeline:
    """The reference-pack pipeline isolating `max_parallel` overlaps its two branches."""

    def test_reference_pipeline_branches_overlap_in_time(self, e2e_harness, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        deploy_pack(REPO_ROOT, "reference", e2e_harness.workspace_root)
        path = (
            e2e_harness.workspace_root
            / ".artalized"
            / "packs-fetched"
            / "reference"
            / "pipelines"
            / "example-fan-out-parallel.yaml"
        )

        result = e2e_harness.run("example-fan-out-parallel", path)

        result.assert_complete()
        fan_out_key = "a2d94b67-31c8-4e5f-8b7a-6d1f0e93c2a4"
        step_key = "7c0e5d18-92af-4b36-a4c7-3e8b1f2d6a95"
        first, second = (
            result.store.get_instance_rows(
                "example-fan-out-parallel",
                f"{fan_out_key}.branches.{branch}.nodes.{step_key}",
                run_id=result.run_id,
            )[0]
            for branch in (0, 1)
        )
        assert first["started_at"] < second["completed_at"]
        assert second["started_at"] < first["completed_at"]


_RENDEZVOUS_MOCK_AGENT = """#!/bin/sh
# The two branches' agents meet; the one that arrives second waits, so the first ends
# (and its node tmp directory is cleaned up) while the second still works in its own.
output_path=""
RENDEZVOUS_DIRECTORY=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output" ]; then output_path="$2"; fi
  if [ "$1" = "--prompt" ]; then RENDEZVOUS_DIRECTORY="$2"; fi
  shift
done
mkdir -p "$RENDEZVOUS_DIRECTORY"
touch "$RENDEZVOUS_DIRECTORY/$$"
deadline=$(( $(date +%s) + 20 ))
while [ "$(ls "$RENDEZVOUS_DIRECTORY" | wc -l)" -lt 2 ] && [ "$(date +%s)" -lt "$deadline" ]; do sleep 0.05; done
if [ "$(ls "$RENDEZVOUS_DIRECTORY" | sort | head -n 1)" != "$$" ]; then sleep 1; fi
echo done > "$output_path" || exit 1
echo done
"""


class TestCalledPipelineAgentsInParallelBranches:
    def test_branches_calling_one_pipeline_do_not_share_a_node_tmp_directory(
        self, tmp_path, monkeypatch
    ):
        """Both branches run the callee's one agent node under one run id, so its
        scratch directory must be per invocation: the first branch to end removes
        its own, never the one the other branch's agent still writes to."""
        rendezvous = tmp_path / "rendezvous"
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        executable = tmp_path / "rendezvous_mock_agent.sh"
        executable.write_text(_RENDEZVOUS_MOCK_AGENT, encoding="utf-8")
        executable.chmod(0o755)
        pipelines_dir = tmp_path / ".artalized" / "pipelines"
        pipelines_dir.mkdir(parents=True)
        work = {"type": "agent", "prompt": str(rendezvous)}
        callee = {"pipeline": {"id": "callee", "nodes": {"work": work}}}
        (pipelines_dir / "callee.yaml").write_text(yaml.dump(callee))
        for pipeline_id in ("callee", "test-pipeline"):
            h.write_binding(tmp_path, pipeline_id, "default", {}, ai_tool="artalized-mock-agent")
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }
        store, pipeline_path, arguments = _identity_run(tmp_path, nodes)

        with patch(
            "artalized_pipeline.runner._resolve_mock_agent_exe", return_value=str(executable)
        ):
            run_pipeline("pipe-par", pipeline_path, tmp_path, store, **arguments)

        assert store.get_pipeline("pipe-par")["status"] == "complete"
