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

"""AC-004: a resource-limit breach reaches the operator as a persisted reason.

The runner-level tests assert that a breach raises a ``NodeExecutionError``
naming the limit. That stops one layer short of what AC-004 actually promises,
which is a ``node_runs`` row marked failed whose ``failure_reason`` names the
exceeded limit. Everything between those two points -- the engine's terminal
node-failure path and its failure-reason composition -- is untested by an
exception assertion, so a change there that dropped or rewrote the message
would go unnoticed.

These tests drive a real breach through the full engine and read the persisted
row back out of SQLite.
"""

import contextlib
import sqlite3

import pytest

from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.sandbox import sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)


def _failed_node_rows(db_path) -> list[sqlite3.Row]:
    """Return every failed ``node_runs`` row, newest first."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        return list(
            conn.execute(
                "SELECT short_id, status, failure_reason FROM node_runs WHERE status = 'failed'"
            )
        )
    finally:
        conn.close()


def _run_breaching_pipeline(harness, script: str, monkeypatch, **env: str):
    """Run a one-script pipeline expected to breach a ceiling, and return rows."""
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    config = {
        "pipeline": {
            "id": "breach",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "runaway": {
                    "type": "script",
                    "script": script,
                    "input": {"upstream_output": "${nodes.begin.output}"},
                },
            },
        }
    }
    path = harness.write_pipeline(config)
    # The engine persists the terminal node failure and then propagates it, so
    # the raise is expected; the persisted row is what this test is about.
    with contextlib.suppress(NodeExecutionError):
        harness.run("breach", path)
    return _failed_node_rows(harness.db_path)


@requires_sandbox
class TestLimitBreachIsPersistedWithTheLimitNamed:
    """A breached ceiling names itself in the persisted node-run failure."""

    def test_wall_clock_breach_persists_a_reason_naming_the_limit(self, e2e_harness, monkeypatch):
        rows = _run_breaching_pipeline(
            e2e_harness,
            "sleep 30",
            monkeypatch,
            ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS="1",
        )

        assert rows, "a breaching node left no failed node_runs row"
        reasons = " ".join(r["failure_reason"] or "" for r in rows)
        assert "wall_clock" in reasons, (
            f"the persisted failure reason must name the exceeded limit so the "
            f"operator sees what stopped the node; got: {reasons!r}"
        )

    def test_cpu_breach_persists_a_reason_naming_the_limit(self, e2e_harness, monkeypatch):
        rows = _run_breaching_pipeline(
            e2e_harness,
            # A tight spin burns the 1s CPU ceiling long before the wall clock,
            # so the persisted verdict must be `cpu` rather than `wall_clock`.
            "while :; do :; done",
            monkeypatch,
            ARTALIZED_SANDBOX_CPU_SECONDS="1",
            ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS="60",
        )

        assert rows, "a breaching node left no failed node_runs row"
        reasons = " ".join(r["failure_reason"] or "" for r in rows)
        assert "cpu" in reasons, (
            f"the persisted failure reason must name the exceeded limit; got: {reasons!r}"
        )
