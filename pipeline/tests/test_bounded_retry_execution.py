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

"""Bounded-retry execution with one `node_runs` row per attempt (REQ-EXTENSION-026, task-04).

Covers AC-001 (per-attempt observability) and AC-006 (bound behaviours): a
node-level `retry:` block re-enters at `retry.from` while `retry.when`
evaluates truthy against the deciding node's own just-stored typed output and
attempts remain, and falls through to the normal downstream consumer path
(never stalling or raising) once the bound is hit or `when` never fires.
"""

import json
import sqlite3
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import NodeRunStatus, RunStatus
from artalized_pipeline.retry_record import read_retries_used

from .conftest import REPO_ROOT

_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline
_make_store = h.make_store
_register = h.register
_make_identity_store = h.make_identity_store


def _typed_or_plain(node, value: str):
    """Return ``value`` the way the runner would deliver it for ``node``.

    REQ-PIPELINE-034 AC-010: a script node referenced downstream via
    ``${nodes.<id>.output}`` declares ``outputs.output: "stdout"``, so the
    engine expects its captured output as the JSON payload for that key. A
    node with no declared schema still returns the plain text.
    """
    if node.output_schema:
        return json.dumps({"output": value})
    return value


def _run_with_identity(tmp_path, pipeline_id, pipeline_path, fake_execute):
    """Run *pipeline_path* under a real identity_store, tracking every dispatch.

    Mirrors `test_edge_conditions.py`'s helper of the same name: returns
    ``(executed, node_runs_by_id, store, run_id, identity_store)`` where
    ``executed`` records EVERY dispatch (including repeated ones across
    attempts, unlike a dict keyed by id) and ``identity_store``/``run_id`` let
    a caller pull every `node_runs` row for a given node id directly, which a
    single "latest wins" dict cannot represent.
    """
    store = _make_store(tmp_path)
    _register(store, pipeline_id)
    identity_store = _make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=f"snap-{pipeline_id}",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    executed: list[str] = []

    def _tracking_execute(node, *args, **kwargs):
        executed.append(node.id)
        return fake_execute(node, *args, **kwargs)

    with patch("artalized_pipeline.engine.execute_node", side_effect=_tracking_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )

    node_runs = identity_store.list_node_runs(run["id"])
    by_id: dict[str, list[dict]] = {}
    for nr in node_runs:
        # Grouped by the stable storage key (`node_id`), not `short_id` --
        # a retried node's `short_id` carries the attempt number (e.g.
        # "decide (retry attempt 2)") and so differs per attempt, while
        # `node_id` stays the same across every attempt of the same node.
        by_id.setdefault(nr["node_id"], []).append(nr)
    return executed, by_id, store, run["id"], identity_store


def _retry_pipeline(max_attempts: int, when: str = "nodes.decide.verdict == 'retry'") -> dict:
    """A two-node `entry -> decide` chain with `decide` declaring `retry:`."""
    return {
        "entry": {"type": "script", "script": "entry.sh", "outputs": {"output": "stdout"}},
        "decide": {
            "type": "script",
            "script": "decide.sh",
            "input": {"value": "${nodes.entry.output}"},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": max_attempts,
                "from": "entry",
                "when": when,
            },
        },
        "downstream": {
            "type": "script",
            "script": "downstream.sh",
            "outputs": {"output": "stdout"},
            "input": {"value": "${nodes.decide.verdict}"},
        },
    }


class TestAttemptBounds:
    def test_attempts_run_exactly_n_times(self, tmp_path):
        """AC-001/AC-006: `decide` retries twice (verdict == 'retry' the first
        two attempts) then settles, so `entry`/`decide` each run 3 times and
        `downstream` runs exactly once, after the final attempt."""
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=2))
        )
        verdicts = iter(["retry", "retry", "ok"])

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                return json.dumps({"verdict": next(verdicts)}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-n", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 3
        assert executed.count("decide") == 3
        assert executed.count("downstream") == 1
        assert [nr["status"] for nr in by_id["decide"]] == [NodeRunStatus.COMPLETED.value] * 3

    def test_max_attempts_zero_runs_once(self, tmp_path):
        """AC-006: `max_attempts: 0` never re-enters, even if `when` is truthy."""
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=0))
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                return json.dumps({"verdict": "retry"}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-zero", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 1
        assert executed.count("decide") == 1
        assert executed.count("downstream") == 1
        assert len(by_id["decide"]) == 1

    def test_when_never_fires_runs_once(self, tmp_path):
        """AC-006: a `when` that never evaluates truthy never retries, even
        with budget remaining."""
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=5))
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                return json.dumps({"verdict": "ok"}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-never", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 1
        assert executed.count("decide") == 1
        assert len(by_id["decide"]) == 1

    def test_exhausted_retry_falls_through_to_terminal(self, tmp_path):
        """AC-006: `when` stays truthy forever but the bound still reaches a
        terminal -- exhaustion falls through to the downstream node rather
        than stalling or raising, and the run itself completes."""
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=1))
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                return json.dumps({"verdict": "retry"}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, store, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-exhaust", pipeline_path, fake_execute
        )

        # One initial attempt + one retry = 2 executions, then downstream runs.
        assert executed.count("decide") == 2
        assert executed.count("downstream") == 1
        assert store.get_pipeline("pipe-retry-exhaust")["status"] == "complete"

    def test_per_attempt_rows_are_queryable_and_distinct(self, tmp_path):
        """AC-001: each attempt gets its own `node_runs` row -- distinct ids,
        each individually completed, attempt numbers 1..N in order."""
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=2))
        )
        verdicts = iter(["retry", "retry", "ok"])

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                return json.dumps({"verdict": next(verdicts)}), None
            return _typed_or_plain(node, "ok"), None

        _, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-rows", pipeline_path, fake_execute
        )

        rows = by_id["decide"]
        assert len(rows) == 3
        assert len({row["id"] for row in rows}) == 3
        assert [row["attempt"] for row in rows] == [1, 2, 3]


class TestRetryRegionShapes:
    def test_retry_region_with_fan_out_reruns_whole_region(self, tmp_path):
        """AC-001: when `retry.from` is a fan-out node, the whole region
        re-executes on retry (reusing `_execute_fan_out_region`), and the
        deciding node downstream of the closing merge observes the new
        aggregated result."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "outputs": {"collected": "${nodes.work.output}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"output": "stdout"},
                "input": {
                    "src": "${nodes.regions.output}",
                    "item": "${item.value}",
                },
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"u": "${nodes.sync.output}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": 1,
                    "from": "regions",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        decide_calls = {"count": 0}

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                decide_calls["count"] += 1
                verdict = "retry" if decide_calls["count"] == 1 else "ok"
                return json.dumps({"verdict": verdict}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-fanout", pipeline_path, fake_execute
        )

        # Each fan-out branch (2 items) ran once per attempt (2 attempts).
        assert executed.count("work") == 4
        assert executed.count("decide") == 2
        assert by_id["decide"][-1]["status"] == NodeRunStatus.COMPLETED.value

    def test_retry_region_with_conditional_edge(self, tmp_path):
        """AC-001: a deterministic edge condition (task-03) inside the
        retried region is re-evaluated fresh on each attempt against that
        attempt's own freshly-stored value."""
        nodes = {
            "entry": {
                "type": "script",
                "script": "entry.sh",
                "outputs": {"score": {"type": "number"}},
            },
            "gate": {
                "type": "script",
                "script": "gate.sh",
                "outputs": {"output": "stdout"},
                "input": {
                    "value": {
                        "from": "${nodes.entry.score}",
                        "when": "nodes.entry.score > 5",
                    }
                },
            },
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"u": "${nodes.entry.score}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": 1,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        entry_calls = {"count": 0}

        def fake_execute(node, *args, **kwargs):
            if node.id == "entry":
                entry_calls["count"] += 1
                # False the first attempt (gate suppressed), true on retry.
                score = 2 if entry_calls["count"] == 1 else 10
                return json.dumps({"score": score}), None
            if node.id == "decide":
                verdict = "retry" if entry_calls["count"] == 1 else "ok"
                return json.dumps({"verdict": verdict}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-condition", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 2
        assert "gate" not in executed[:2]
        assert "gate" in executed
        assert by_id["gate"][-1]["status"] == NodeRunStatus.COMPLETED.value

    def test_a_resurrected_nodes_output_reaches_its_consumer(self, tmp_path):
        """A node suppressed on attempt 1 must resolve its real output on attempt 2.

        `_resolve_node_output` short-circuits to the empty string for any id in
        `never_ran`, and the retry re-entry only discarded `visited`. So a node
        whose deterministic edge condition was false on the first attempt and
        true on the second did re-execute, but every `${nodes.<id>.*}`
        reference to it still resolved to "" -- a silent wrong value rather
        than an error. `sink` below is the consumer that observes it; the
        existing region tests stop at asserting the suppressed node itself ran.
        """
        nodes = {
            "entry": {
                "type": "script",
                "script": "entry.sh",
                "outputs": {"score": {"type": "number"}},
            },
            "gate": {
                "type": "script",
                "script": "gate.sh",
                "outputs": {"token": {"type": "string"}},
                "input": {
                    "value": {
                        "from": "${nodes.entry.score}",
                        "when": "nodes.entry.score > 5",
                    }
                },
            },
            # Two params so the node takes the structured-input path, and a
            # TYPED key reference so resolution goes through
            # `_resolve_node_output` -- the function that short-circuits on
            # `never_ran`. A bare `${nodes.gate.token}` would instead read
            # the raw channel directly and never consult that set, which is
            # why this test references `gate.token`.
            "sink": {
                "type": "script",
                "script": "sink.sh",
                "outputs": {"output": "stdout"},
                "input": {
                    "tok": "${nodes.gate.token}",
                    "score": "${nodes.entry.score}",
                },
            },
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"u": "${nodes.entry.score}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": 1,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        entry_calls = {"count": 0}
        sink_inputs: list[dict] = []

        def fake_execute(node, *args, **kwargs):
            if node.id == "entry":
                entry_calls["count"] += 1
                score = 2 if entry_calls["count"] == 1 else 10
                return json.dumps({"score": score}), None
            if node.id == "decide":
                verdict = "retry" if entry_calls["count"] == 1 else "ok"
                return json.dumps({"verdict": verdict}), None
            if node.id == "gate":
                return json.dumps({"token": "GATE-REAL-OUTPUT"}), None
            if node.id == "sink":
                sink_inputs.append(kwargs.get("upstream_input"))
                return _typed_or_plain(node, "ok"), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-resurrected", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 2
        assert "gate" in executed
        assert sink_inputs, "sink never ran, so the consumer path was not exercised"
        resolved = json.loads(sink_inputs[-1])
        assert resolved.get("tok") == "GATE-REAL-OUTPUT", (
            "the resurrected node's typed output resolved to "
            f"{resolved.get('tok')!r} instead of its real value"
        )
        assert by_id["gate"][-1]["status"] == NodeRunStatus.COMPLETED.value

    def test_an_implicit_join_consumer_is_not_stranded_by_a_retry(self, tmp_path):
        """A consumer joining a retried node and an outside producer still runs.

        The implicit-join deferral drops a dequeued consumer whose upstreams
        are not all visited, relying on the last producer to re-enqueue it.
        The retry `continue` marks the deciding node visited WITHOUT activating
        its consumers, so the concern is that a consumer deferred on the
        deciding node is never re-enqueued and the run reports `complete` with
        no `skipped` row for it.

        `sidecar` here is the join: it reads the deciding node `decide` and
        `outside`, which sits off the retried region entirely (the region is
        everything forward of `entry` minus what is strictly downstream of
        `decide`, so neither `outside` nor `sidecar` re-runs). If the concern
        holds, `sidecar` never executes.
        """
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "outside": {
                "type": "script",
                "script": "outside.sh",
                "outputs": {"output": "stdout"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "entry": {
                "type": "script",
                "script": "entry.sh",
                "outputs": {"output": "stdout"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"u": "${nodes.entry.output}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": 2,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
            "sidecar": {
                "type": "script",
                "script": "sidecar.sh",
                "outputs": {"output": "stdout"},
                "input": {
                    "from_decide": "${nodes.decide.verdict}",
                    "from_outside": "${nodes.outside.output}",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        decide_calls = {"count": 0}

        def fake_execute(node, *args, **kwargs):
            if node.id == "decide":
                decide_calls["count"] += 1
                verdict = "retry" if decide_calls["count"] < 3 else "ok"
                return json.dumps({"verdict": verdict}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, store, run_id, identity_store = _run_with_identity(
            tmp_path, "pipe-retry-implicit-join", pipeline_path, fake_execute
        )

        assert executed.count("decide") == 3, "the retry budget should be spent"
        assert executed.count("outside") == 1, "outside the region, so it runs once"
        assert "sidecar" in executed, (
            "the implicit-join consumer was stranded: the retry path marked the "
            "deciding node visited without activating it, and nothing re-enqueued it"
        )
        assert by_id["sidecar"][-1]["status"] == NodeRunStatus.COMPLETED.value


class TestResumeReadsTheAttemptItRecorded:
    """A resumed run must resolve a retried node's FINAL attempt, not its first.

    `node_attempt` is rebuilt empty on every `run_pipeline` call, so before it
    was restored from `node_runs.attempt` every node read as attempt 1 on
    resume and `${nodes.<retried>.output}` resolved against
    `instance_index = 0` -- the first attempt's row. That row only happened to
    hold the right value while completion was overwriting index 0 on every
    attempt; once each attempt records its own row, reading index 0 on resume
    returns a stale value with no error and no failure.
    """

    def test_a_resumed_run_resolves_the_final_attempts_output(self, tmp_path):
        nodes = {
            "entry": {"type": "script", "script": "entry.sh", "outputs": {"output": "stdout"}},
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"value": "${nodes.entry.output}"},
                "outputs": {
                    "verdict": {"type": "string"},
                    # Declared so each attempt's output is distinguishable,
                    # which is the whole point: reading the wrong attempt is
                    # otherwise invisible.
                    "marker": {"type": "string"},
                },
                "retry": {
                    "max_attempts": 2,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
            "downstream": {
                "type": "script",
                "script": "downstream.sh",
                "outputs": {"output": "stdout"},
                # Reads the per-attempt marker, the value that tells the
                # attempts apart (REQ-PIPELINE-034 AC-010: a script node
                # exposes only its declared keys, never a raw blob).
                "input": {"value": "${nodes.decide.marker}"},
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        pipeline_id = "pipe-retry-resume"
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id=f"snap-{pipeline_id}",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        decide_calls = {"count": 0}

        def _decide(node):
            decide_calls["count"] += 1
            verdict = "retry" if decide_calls["count"] < 3 else "ok"
            return json.dumps(
                {"verdict": verdict, "marker": f"attempt-{decide_calls['count']}"}
            ), None

        # `downstream` fails on the first pass, so the run is left incomplete
        # with `decide` recorded at its third attempt -- the state a resume
        # actually starts from. A run that completed would skip `downstream`
        # on re-entry and prove nothing.
        def first_pass(node, *args, **kwargs):
            if node.id == "decide":
                return _decide(node)
            if node.id == "downstream":
                raise RuntimeError("interrupted before downstream finished")
            return _typed_or_plain(node, "ok"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=first_pass):
            with pytest.raises(RuntimeError, match="interrupted"):
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        assert decide_calls["count"] == 3, "the retry budget should be spent"

        resumed_inputs: list[str | None] = []

        def resume_pass(node, *args, **kwargs):
            if node.id == "decide":
                raise AssertionError("a completed node must not re-execute on resume")
            if node.id == "downstream":
                resumed_inputs.append(kwargs.get("upstream_input"))
            return _typed_or_plain(node, "ok"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=resume_pass):
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert resumed_inputs, "downstream did not run on resume"
        assert "attempt-3" in (resumed_inputs[-1] or ""), (
            "the resumed run resolved a stale attempt's output: got "
            f"{resumed_inputs[-1]!r}, expected the third (final) attempt's"
        )
        # A continuation of the resumed run reads the used retries from this record.
        assert read_retries_used(store, run["id"], "decide") == 2


class TestRetryDoesNotResurrectAnOutOfRegionDecision:
    """An untaken logic arm must stay untaken across a retry attempt.

    Clearing `never_ran` for every region member let an arm the pipeline had
    decided AGAINST execute on the second attempt, whenever the deciding
    logic node sat outside the retried region and so was never re-evaluated.
    Running arbitrary (possibly destructive) work on a rejected branch is a
    worse outcome than the empty-string resolution that clearing exists to
    fix, so the clearing is now conditional on the suppression being
    re-derivable this attempt -- i.e. on every producer being in the region.
    """

    def test_an_arm_suppressed_by_an_outside_logic_node_stays_suppressed(self, tmp_path):
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            # Outside the retried region: never re-decided on attempt 2.
            "gate": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "always yes",
                "input": {"upstream_output": "${nodes.begin.output}"},
            },
            "taken": {
                "type": "script",
                "script": "taken.sh",
                "outputs": {"output": "stdout"},
                "input": {"from_gate": "${nodes.gate.yes}"},
            },
            "entry": {
                "type": "script",
                "script": "entry.sh",
                "outputs": {"output": "stdout"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "prod": {
                "type": "script",
                "script": "prod.sh",
                "outputs": {"output": "stdout"},
                "input": {"u": "${nodes.entry.output}"},
            },
            # In the region (reachable from `entry` via `prod`), but its other
            # producer `gate` is not, so its suppression cannot be re-derived.
            "rejected_arm": {
                "type": "script",
                "script": "rejected.sh",
                "outputs": {"output": "stdout"},
                "input": {
                    "from_gate": "${nodes.gate.no}",
                    "from_prod": "${nodes.prod.output}",
                },
            },
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"u": "${nodes.prod.output}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": 1,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        decide_calls = {"count": 0}

        def fake_execute(node, *args, **kwargs):
            if node.id == "gate":
                return "yes", None
            if node.id == "decide":
                decide_calls["count"] += 1
                return json.dumps(
                    {"verdict": "retry" if decide_calls["count"] == 1 else "ok"}
                ), None
            return _typed_or_plain(node, "ok"), None

        executed, _, _, _, _ = _run_with_identity(
            tmp_path, "pipe-retry-no-resurrect", pipeline_path, fake_execute
        )

        assert executed.count("entry") == 2, "the region should re-run"
        assert executed.count("taken") == 1, "the taken arm runs once, outside the region"
        assert "rejected_arm" not in executed, (
            "a branch the logic node decided against executed on the retry "
            f"attempt; run order was {executed}"
        )


def _recorded_attempts(tmp_path, storage_key: str) -> list[tuple[int, str]]:
    """The ``(instance_index, status)`` rows the engine recorded for one node, in order."""
    with sqlite3.connect(tmp_path / "state.db") as conn:
        return conn.execute(
            "SELECT instance_index, status FROM engine_node_executions "
            "WHERE node_id = ? ORDER BY instance_index",
            (storage_key,),
        ).fetchall()


class TestAttemptRecordsOutsideAFanOut:
    """REQ-BUG-044: a top-level retry keeps its attempts apart by the rules of a branch retry."""

    def test_a_failing_attempt_leaves_the_record_of_the_earlier_one(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(_retry_pipeline(max_attempts=2))
        )
        entries: list[str] = []

        def fail_on_the_second_attempt(node, *args, **kwargs):
            if node.id == "entry":
                entries.append(node.id)
                if len(entries) == 2:
                    raise RuntimeError("second attempt broke")
                return _typed_or_plain(node, "ok"), None
            return json.dumps({"verdict": "retry"}), None

        with pytest.raises(RuntimeError, match="second attempt broke"):
            _run_with_identity(
                tmp_path, "pipe-retry-fails", pipeline_path, fail_on_the_second_attempt
            )

        assert _recorded_attempts(tmp_path, "entry") == [(0, "complete"), (1, "failed")]

    def test_a_retry_around_a_retry_never_records_an_attempt_twice(self, tmp_path):
        nodes = _retry_pipeline(max_attempts=1)
        nodes["downstream"]["outputs"] = {"verdict": {"type": "string"}}
        nodes["downstream"]["retry"] = {
            "max_attempts": 1,
            "from": "entry",
            "when": "nodes.downstream.verdict == 'retry'",
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))

        def always_retry(node, *args, **kwargs):
            if node.id == "entry":
                return _typed_or_plain(node, "ok"), None
            return json.dumps({"verdict": "retry"}), None

        _, rows, _, _, _ = _run_with_identity(
            tmp_path, "pipe-nested-retry", pipeline_path, always_retry
        )

        assert [row["attempt"] for row in rows["entry"]] == [1, 2, 3, 4]


def _branch_retry_nodes(concurrency: str = "sequential", max_attempts: int = 2) -> dict:
    """A fan-out over `a` and `b` whose branch is `work -> decide (retry) -> after`."""
    in_branch = {"item": "${item.value}"}
    return {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": ["a", "b"],
            "concurrency": concurrency,
            "outputs": {"collected": "${nodes.work.value}[]"},
            "input": {"u": "${nodes.begin.output}"},
        },
        "work": {
            "type": "script",
            "script": "work.sh",
            "input": {"src": "${nodes.regions.output}", **in_branch},
            "outputs": {
                "value": {"type": "string"},
                "note": {"type": "string", "required": False},
                "gated": {"type": "string"},
            },
        },
        "decide": {
            "type": "script",
            "script": "decide.sh",
            "input": {"value": "${nodes.work.value}", **in_branch},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": max_attempts,
                "from": "work",
                "when": "nodes.decide.verdict == 'retry'",
            },
        },
        "after": {
            "type": "script",
            "script": "after.sh",
            "input": {
                "verdict": "${nodes.decide.verdict}",
                "value": "${nodes.work.value}",
                "note": "${nodes.work.note}",
                **in_branch,
            },
            "outputs": {"output": "stdout"},
        },
        "sync": {"type": "merge", "input": {"u": "${nodes.after.output}"}},
        "consumer": {
            "type": "script",
            "script": "consumer.sh",
            "input": {"u": "${nodes.sync.output}", "collected": "${nodes.regions.collected}"},
            "outputs": {"output": "stdout"},
        },
    }


class _BranchScript:
    """Answers every node of a branch pipeline and records each execution in order.

    ``verdicts`` maps an item to the verdicts `decide` gives in turn; the last one repeats.
    """

    def __init__(self, verdicts: dict[str, list[str]]) -> None:
        self.verdicts = verdicts
        self.calls: list[tuple[str, str | None]] = []
        self.inputs: dict[tuple[str, str | None], dict] = {}

    def count(self, node_id: str, item: str | None = None) -> int:
        return self.calls.count((node_id, item))

    def __call__(self, node, *args, **kwargs):
        inputs = kwargs["resolved_inputs"]
        key = (node.id, inputs.get("item"))
        self.calls.append(key)
        self.inputs[key] = inputs
        execution = self.count(*key)
        if node.id == "work":
            value = f"{key[1]}-{execution}"
            output = {"value": value, "gated": "open" if value in ("a-2", "b-1") else "shut"}
            if execution == 1:
                output["note"] = "first attempt only"
            return json.dumps(output), None
        if node.id in ("decide", "outer"):
            answers = self.verdicts[key[1] if node.id == "decide" else node.id]
            return json.dumps({"verdict": answers[min(execution, len(answers)) - 1]}), None
        if node.output_schema and "state" in node.output_schema:
            return json.dumps({"state": "again"}), None
        return _typed_or_plain(node, "ok"), None


def _run_branches(tmp_path, nodes: dict, script: _BranchScript):
    """Run *nodes* and return ``(rows by (short_id, item_key), store)``."""
    pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
    _, _, store, run_id, identity_store = _run_with_identity(
        tmp_path, "pipe-branch-retry", pipeline_path, script
    )
    rows: dict[tuple[str, str | None], list[dict]] = {}
    for row in identity_store.list_node_runs(run_id):
        rows.setdefault((row["short_id"] or row["node_id"], row["item_key"]), []).append(row)
    return rows, store


def _attempts(rows: list[dict]) -> list[int]:
    return [row["attempt"] for row in rows]


class TestRetryInsideAFanOutBranch:
    """REQ-BUG-044: a `retry:` block on a branch node retries that branch only."""

    @pytest.mark.parametrize("concurrency", ["sequential", "parallel"])
    def test_a_retry_exhausts_its_attempts_in_each_branch(self, tmp_path, concurrency):
        script = _BranchScript({"a": ["retry"], "b": ["retry"]})

        _run_branches(tmp_path, _branch_retry_nodes(concurrency), script)

        executions = {
            (node_id, item): script.count(node_id, item)
            for node_id in ("work", "decide")
            for item in ("a", "b")
        }
        assert set(executions.values()) == {3}, executions

    @pytest.mark.parametrize("concurrency", ["sequential", "parallel"])
    def test_each_branch_counts_its_own_attempts(self, tmp_path, concurrency):
        script = _BranchScript({"a": ["retry"], "b": ["ok"]})

        rows, _ = _run_branches(tmp_path, _branch_retry_nodes(concurrency), script)

        assert (script.count("work", "a"), script.count("work", "b")) == (3, 1)
        assert _attempts(rows[("work", "regions/1")]) == [1]
        assert script.inputs[("after", "b")]["value"] == "b-1"

    def test_a_sequential_branch_waits_for_the_retries_of_the_one_before(self, tmp_path):
        script = _BranchScript({"a": ["retry"], "b": ["ok"]})

        _run_branches(tmp_path, _branch_retry_nodes("sequential"), script)

        items = [item for _node_id, item in script.calls if item is not None]
        assert items == ["a"] * 7 + ["b"] * 3

    def test_readers_see_the_last_attempt(self, tmp_path):
        script = _BranchScript({"a": ["retry", "retry", "ok"], "b": ["retry", "ok"]})

        _run_branches(tmp_path, _branch_retry_nodes(), script)

        after = script.inputs[("after", "a")]
        assert (after["value"], after["note"]) == ("a-3", "")
        collected = script.inputs[("consumer", None)]["collected"]
        assert json.loads(collected) == ["a-3", "b-2"]

    def test_a_conditional_step_follows_each_attempt(self, tmp_path):
        """The gate goes skipped, completed in `a` and completed, skipped in `b`."""
        nodes = _branch_retry_nodes()
        nodes["gate"] = {
            "type": "script",
            "script": "gate.sh",
            "input": {
                "value": {
                    "from": "${nodes.work.value}",
                    "when": "nodes.work.gated == 'open'",
                },
                "item": "${item.value}",
            },
            "outputs": {"output": "stdout"},
        }
        nodes["decide"]["input"]["gate"] = "${nodes.gate.output}"
        nodes["after"]["input"]["gate"] = "${nodes.gate.output}"
        script = _BranchScript({"a": ["retry", "ok"], "b": ["retry", "ok"]})

        rows, _ = _run_branches(tmp_path, nodes, script)

        def outcomes(item_key: str) -> list[tuple[int, str]]:
            return [(row["attempt"], row["status"]) for row in rows[("gate", item_key)]]

        assert outcomes("regions/0") == [(1, "skipped"), (2, "completed")]
        assert outcomes("regions/1") == [(1, "completed"), (2, "skipped")]
        assert json.loads(script.inputs[("after", "a")]["gate"]) == {"output": "ok"}
        assert script.inputs[("after", "b")]["gate"] == ""

    def test_an_exhausted_branch_continues_along_its_normal_path(self, tmp_path):
        script = _BranchScript({"a": ["retry"], "b": ["retry"]})

        _, store = _run_branches(tmp_path, _branch_retry_nodes(), script)

        assert script.calls.count(("after", "a")) == 1
        assert script.calls.index(("after", "a")) == 6
        assert script.count("after", "b") == 1
        assert store.get_pipeline("pipe-branch-retry")["status"] == "complete"

    def test_one_row_per_attempt_of_every_branch(self, tmp_path):
        script = _BranchScript({"a": ["retry"], "b": ["retry", "ok"]})

        rows, store = _run_branches(tmp_path, _branch_retry_nodes("parallel"), script)

        for node_id in ("work", "decide"):
            assert _attempts(rows[(node_id, "regions/0")]) == [1, 2, 3]
            assert _attempts(rows[(node_id, "regions/1")]) == [1, 2]
        assert {row["status"] for branch in rows.values() for row in branch} == {"completed"}

    def test_a_repeated_fan_out_continues_the_attempts_with_a_full_budget(self, tmp_path):
        """An outer retry of the whole fan-out never records an attempt number twice."""
        nodes = _branch_retry_nodes(max_attempts=1)
        nodes["outer"] = {
            "type": "script",
            "script": "outer.sh",
            "input": {"u": "${nodes.consumer.output}"},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": 1,
                "from": "regions",
                "when": "nodes.outer.verdict == 'retry'",
            },
        }
        script = _BranchScript({"a": ["retry"], "b": ["ok"], "outer": ["retry", "ok"]})

        rows, _ = _run_branches(tmp_path, nodes, script)

        assert _attempts(rows[("work", "regions/0")]) == [1, 2, 3, 4]
        assert _attempts(rows[("work", "regions/1")]) == [1, 2]

    def test_a_nested_fan_out_in_the_retried_part_runs_again(self, tmp_path):
        nodes = _branch_retry_nodes(max_attempts=1)
        nodes["inner"] = {
            "type": "fan-out",
            "items": ["x", "y"],
            "input": {"u": "${nodes.work.value}"},
        }
        nodes["leaf"] = {
            "type": "script",
            "script": "leaf.sh",
            "input": {"u": "${nodes.inner.output}", "item": "${item.value}"},
            "outputs": {"output": "stdout"},
        }
        nodes["inner_sync"] = {"type": "merge", "input": {"u": "${nodes.leaf.output}"}}
        nodes["decide"]["input"]["joined"] = "${nodes.inner_sync.output}"
        script = _BranchScript({"a": ["retry"], "b": ["ok"]})

        rows, _ = _run_branches(tmp_path, nodes, script)

        assert _attempts(rows[("leaf", "regions/0/inner/1")]) == [1, 2]
        assert _attempts(rows[("leaf", "regions/1/inner/1")]) == [1]

    def test_an_inner_retry_gets_its_budget_back_on_each_outer_attempt(self, tmp_path):
        nodes = _branch_retry_nodes(max_attempts=1)
        nodes["after"]["outputs"] = {"state": {"type": "string"}}
        nodes["after"]["retry"] = {
            "max_attempts": 1,
            "from": "work",
            "when": "nodes.after.state == 'again'",
        }
        nodes["sync"]["input"] = {"u": "${nodes.after.state}"}
        script = _BranchScript({"a": ["retry"], "b": ["ok"]})

        rows, _ = _run_branches(tmp_path, nodes, script)

        assert _attempts(rows[("decide", "regions/0")]) == [1, 2, 3, 4]
        assert script.count("after", "a") == 2
        assert script.count("work", "b") == 2

    def test_a_failing_attempt_leaves_the_record_of_the_earlier_one(self, tmp_path):
        script = _BranchScript({"a": ["retry"], "b": ["ok"]})

        def fail_on_the_second_attempt(node, *args, **kwargs):
            answer = script(node, *args, **kwargs)
            if script.count("work", "a") == 2:
                raise RuntimeError("second attempt broke")
            return answer

        with pytest.raises(RuntimeError, match="second attempt broke"):
            _run_branches(tmp_path, _branch_retry_nodes(), fail_on_the_second_attempt)

        recorded = _recorded_attempts(tmp_path, "regions.branches.0.nodes.work")
        assert recorded == [(0, "complete"), (1, "failed")]

    def test_reference_pipeline_retries_one_branch_only(self, e2e_harness, monkeypatch):
        """The shipped example, with its real scripts, keeps one count per branch."""
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        pipeline_id = "example-fan-out-branch-retry"
        workspace_root = e2e_harness.workspace_root
        deploy_pack(REPO_ROOT, "reference", workspace_root)
        pack_root = workspace_root / ".artalized" / "packs-fetched" / "reference"

        result = e2e_harness.run(pipeline_id, pack_root / "pipelines" / f"{pipeline_id}.yaml")

        result.assert_complete()
        attempts: dict[tuple[str, str | None], list[int]] = {}
        for row in result.node_runs():
            attempts.setdefault((row["short_id"], row["item_key"]), []).append(row["attempt"])
        for node_id in ("attempt", "decide"):
            assert attempts[(node_id, "regions/0")] == [1, 2, 3]
            assert attempts[(node_id, "regions/1")] == [1]
        assert "verdicts: ['ok', 'ok']" in result.node_output("report")
        assert not list(workspace_root.glob(f".artalized/tmp/{pipeline_id}-attempts.*"))
