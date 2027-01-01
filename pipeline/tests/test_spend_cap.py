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

"""The run-level spend cap the engine enforces before each agent session (REQ-PIPELINE-152)."""

import json
import sqlite3
import threading
from collections.abc import Callable, Sequence
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.audit_model import SPEND_CAP_SKIP_REASON, session_estimate
from artalized_pipeline.engine import PipelineStartupError, run_pipeline

SESSION_TOKENS = 100
# The agent of `_nodes`, and the one of the called pipeline `_write_callee` writes.
SESSION_NODE_IDS = ("work", "judge")


def _nodes(items: list[str], concurrency: str) -> dict:
    return {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": items,
            "concurrency": concurrency,
            "input": {"u": "${nodes.begin.output}"},
        },
        "work": {
            "type": "agent",
            "prompt": "judge",
            "interpolate_inputs": True,
            "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
        },
        "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
    }


def _item(name: str, estimate: int | None = SESSION_TOKENS) -> str:
    payload: dict = {"name": name}
    if estimate is not None:
        payload["estimate_tokens"] = estimate
    return json.dumps(payload)


def _write_callee(tmp_path) -> None:
    """A called pipeline with one agent session in a region of its own."""
    nodes = _nodes([_item("called")], "sequential")
    nodes["judge"] = nodes.pop("work")
    nodes["sync"]["input"] = {"u": "${nodes.judge.output}"}
    pipelines = tmp_path / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "callee.yaml").write_text(
        yaml.dump({"pipeline": {"id": "callee", "nodes": nodes}})
    )
    h.write_binding(tmp_path, "callee", "default", {})


def _run_with_cap(
    tmp_path,
    items: list[str],
    concurrency: str,
    cap: int | None,
    *,
    nodes: dict | None = None,
    during_session: Callable[[], None] = lambda: None,
    invocations: Sequence[tuple[int | None, bool]] = ((SESSION_TOKENS, False),),
    later_invocations: Sequence[tuple[int | None, bool]] | None = None,
    script_output: Callable[[int], str] = lambda _sessions: "done",
):
    """Run the region and return the invoked item names and the node runs.

    Every agent session makes `invocations`: the tokens each one measured (None when it reported
    no usage) and whether the engine cut it off. `later_invocations` replaces them from an
    item's second session on. `script_output` answers a script node, given the sessions so far.
    """
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path, h.minimal_pipeline(nodes or _nodes(items, concurrency))
    )
    store = h.make_store(tmp_path)
    h.register(store, "pipe-cap")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("pipe-cap", "main")
    run = identity_store.create_run(
        pipeline_id="pipe-cap",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    store.run_key = run["id"]
    with sqlite3.connect(tmp_path / "identity.db") as conn:
        conn.execute("UPDATE runs SET spend_cap_tokens = ? WHERE id = ?", (cap, run["id"]))
    invoked: list[str] = []

    def fake_execute(node, *args, **kwargs):
        if node.id not in SESSION_NODE_IDS:
            return script_output(len(invoked)), None
        item = json.loads(kwargs["interpolated_inputs"]["item"])
        invoked.append(item["name"])
        during_session()
        node_run = next(
            row
            for row in _node_runs(tmp_path, run["id"])
            if row["short_id"] == node.id and row["status"] == "running"
        )
        repeated = later_invocations is not None and invoked.count(item["name"]) > 1
        for measured, cut_off in later_invocations if repeated else invocations:
            identity_store.append_invocation_usage(
                run_id=run["id"],
                node_run_id=node_run["id"],
                node_id=node_run["node_id"],
                invocation_kind="agent_node",
                outcome_status="completed",
                usage_reported=measured is not None,
                usage_input_tokens=measured,
                usage_partial=cut_off,
                partial_cause="wall_clock" if cut_off else None,
            )
        return item["name"], None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            "pipe-cap",
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
            hitl_db_path=tmp_path / "identity.db",
        )
    return invoked, _node_runs(tmp_path, run["id"])


def _node_runs(tmp_path, run_id: str) -> list[sqlite3.Row]:
    with sqlite3.connect(tmp_path / "identity.db") as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(
            "SELECT * FROM node_runs WHERE run_id = ? AND short_id IN (?, ?)",
            (run_id, *SESSION_NODE_IDS),
        ).fetchall()


def _node_run_count(tmp_path) -> int:
    with sqlite3.connect(tmp_path / "identity.db") as conn:
        return conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]


def _skipped(rows: list[sqlite3.Row]) -> list[sqlite3.Row]:
    return [row for row in rows if row["status"] == "skipped"]


class TestSpendCap:
    def test_sequential_cap_admits_two_sessions_and_skips_the_rest(self, tmp_path):
        items = [_item(name) for name in "abcd"]

        invoked, rows = _run_with_cap(tmp_path, items, "sequential", cap=2 * SESSION_TOKENS)

        assert invoked == ["a", "b"]
        assert len(_skipped(rows)) == 2
        assert {row["failure_reason"] for row in _skipped(rows)} == {SPEND_CAP_SKIP_REASON}
        assert {row["output"] for row in _skipped(rows)} == {None}

    def test_parallel_cap_never_overruns_through_reserved_estimates(self, tmp_path):
        items = [_item(name) for name in "abcd"]

        invoked, rows = _run_with_cap(tmp_path, items, "parallel", cap=2 * SESSION_TOKENS)

        assert len(invoked) == 2
        assert len(_skipped(rows)) == 2

    def test_a_session_that_reports_no_usage_keeps_its_estimate_reserved(self, tmp_path):
        """Unknown spend is not zero spend: it counts as the estimate."""
        items = [_item(name) for name in "abcd"]

        invoked, rows = _run_with_cap(
            tmp_path, items, "sequential", cap=2 * SESSION_TOKENS, invocations=[(None, False)]
        )

        assert invoked == ["a", "b"]
        assert {row["failure_reason"] for row in _skipped(rows)} == {SPEND_CAP_SKIP_REASON}

    @pytest.mark.parametrize("measured", [0, SESSION_TOKENS // 2])
    def test_a_session_that_was_cut_off_counts_as_its_whole_estimate(self, tmp_path, measured):
        """The unmeasured rest stays reserved; the measured part is not counted twice."""
        items = [_item(name) for name in "abcd"]

        invoked, rows = _run_with_cap(
            tmp_path, items, "sequential", cap=2 * SESSION_TOKENS, invocations=[(measured, True)]
        )

        assert invoked == ["a", "b"]
        assert {row["failure_reason"] for row in _skipped(rows)} == {SPEND_CAP_SKIP_REASON}

    @pytest.mark.parametrize(
        ("retry", "admitted"),
        [
            pytest.param((20, True), ["a", "b"], id="retry-cut-off"),
            pytest.param((None, False), ["a", "b"], id="retry-without-usage"),
            pytest.param((20, False), ["a", "b", "c"], id="retry-measured"),
        ],
    )
    def test_a_session_is_measured_only_when_each_invocation_was(self, tmp_path, retry, admitted):
        """A complete first call does not make the unknown spend of its retry known."""
        items = [_item(name) for name in "abcd"]

        invoked, _rows = _run_with_cap(
            tmp_path,
            items,
            "sequential",
            cap=2 * SESSION_TOKENS,
            invocations=[(20, False), retry],
        )

        assert invoked == admitted

    def test_a_branch_retry_settles_only_the_tokens_of_its_own_attempt(self, tmp_path):
        """The measured first attempt must not release the estimate of a cut-off second one."""
        items = [_item(name) for name in "abc"]
        nodes = _nodes(items, "sequential")
        nodes["check"] = {
            "type": "script",
            "script": "check.sh",
            "input": {"u": "${nodes.work.output}"},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": 1,
                "from": "work",
                "when": "nodes.check.verdict == 'retry'",
            },
        }
        nodes["sync"]["input"] = {"u": "${nodes.check.verdict}"}

        invoked, _rows = _run_with_cap(
            tmp_path,
            items,
            "sequential",
            cap=3 * SESSION_TOKENS,
            nodes=nodes,
            later_invocations=[(0, True)],
            script_output=lambda sessions: json.dumps(
                {"verdict": "retry" if sessions == 1 else "ok"}
            ),
        )

        assert invoked == ["a", "a", "b"]

    def test_uncapped_run_is_unchanged(self, tmp_path):
        items = [_item(name) for name in "abcd"]

        invoked, rows = _run_with_cap(tmp_path, items, "sequential", cap=None)

        assert sorted(invoked) == ["a", "b", "c", "d"]
        assert _skipped(rows) == []

    def test_session_without_estimate_is_refused_under_a_cap(self, tmp_path):
        items = [_item("a", estimate=None), _item("b")]

        invoked, rows = _run_with_cap(tmp_path, items, "sequential", cap=2 * SESSION_TOKENS)

        assert invoked == ["b"]
        (skipped,) = _skipped(rows)
        assert "estimate_tokens" in skipped["failure_reason"]

    def test_capped_run_with_an_agent_outside_a_region_is_refused_at_startup(self, tmp_path):
        nodes = _nodes([_item("a")], "sequential")
        nodes["after"] = {
            "type": "agent",
            "prompt": "summarize",
            "input": {"u": "${nodes.sync.output}"},
        }

        with pytest.raises(PipelineStartupError, match="after"):
            _run_with_cap(tmp_path, [], "sequential", cap=10 * SESSION_TOKENS, nodes=nodes)

        assert _node_run_count(tmp_path) == 0

    def test_called_pipelines_share_the_reservations_of_the_run(self, tmp_path):
        """Two branches call a pipeline at once; together they may not overrun the cap."""
        _write_callee(tmp_path)
        nodes = _nodes(["x", "y"], "parallel")
        nodes["work"] = {
            "type": "pipeline",
            "pipeline": "callee",
            "input": {"src": "${nodes.regions.output}"},
        }
        both_admitted = threading.Barrier(2)

        def wait_for_the_other_branch() -> None:
            try:
                both_admitted.wait(timeout=2)
            except threading.BrokenBarrierError:
                pass

        invoked, _rows = _run_with_cap(
            tmp_path,
            [],
            "parallel",
            cap=SESSION_TOKENS,
            nodes=nodes,
            during_session=wait_for_the_other_branch,
        )

        assert len(invoked) == 1


class TestSessionEstimate:
    def test_reads_the_declared_estimate(self):
        assert session_estimate(_item("a", 42)) == 42

    def test_no_estimate_for_a_plain_or_malformed_item(self):
        assert session_estimate("plain text") is None
        assert session_estimate(json.dumps({"estimate_tokens": -1})) is None
        assert session_estimate(json.dumps({"estimate_tokens": True})) is None


def test_measured_tokens_count_the_earlier_attempts_and_no_other_run(tmp_path):
    """A retry and a continuation spend under the approved cap of the run they follow."""
    h.register(h.make_store(tmp_path), "pipe-cap")
    store = h.make_identity_store(tmp_path)
    branch = store.get_or_create_branch("pipe-cap", "main")

    def attempt(trigger_source: str, **fields) -> str:
        run = store.create_run(
            pipeline_id="pipe-cap",
            branch_id=branch["id"],
            trigger_source=trigger_source,
            dag_snapshot_id="snap-test",
            **fields,
        )
        node_run = store.create_node_run(run["id"], "work", short_id="work")
        store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="work",
            invocation_kind="agent_node",
            outcome_status="completed",
            usage_reported=True,
            usage_input_tokens=SESSION_TOKENS,
        )
        return run["id"]

    first = attempt("api")
    retry = attempt("api", parent_run_id=first)
    continuation = attempt("scheduler", parent_run_id=retry, is_continuation=True)
    started_by_a_watch = attempt("watch_event", parent_run_id=continuation)

    assert store.run_measured_tokens(first) == SESSION_TOKENS
    assert store.run_measured_tokens(continuation) == 3 * SESSION_TOKENS
    assert store.run_measured_tokens(started_by_a_watch) == SESSION_TOKENS
