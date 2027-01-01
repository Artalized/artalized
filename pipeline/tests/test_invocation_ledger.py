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
"""Tests for REQ-PIPELINE-082 task-04: one ledger row per AI-tool invocation
across every invocation kind.

Covers:
  - the store's own attempt-number computation (`1 + MAX(attempt_number)`
    for a `node_run_id`), so a caller never has to track its own counter;
  - `execute_agent_router_node` now appends its own ledger row (`agent_router_node`),
    which task-02 left unwired;
  - `execute_agent_node` accepting an `invocation_kind` override, the
    mechanism the engine uses to record `output_schema_retry`,
    `review_reject_rerun` and `watchdog_recovery` re-invocations against the
    SAME `node_run_id` as distinct ledger rows rather than overwriting the
    first attempt;
  - a CLI-direct headless run (`run_pipeline`, no server attached) writes the
    same ledger shape as the unit-level calls.
"""

from __future__ import annotations

import sqlite3
import stat
import textwrap
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import (
    AgentEnvironment,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import (
    execute_agent_node,
    execute_agent_router_node,
)
from tests._helpers import register_cli_double

_RESULT_TEXT = "yes"
_INPUT_TOKENS = 11
_OUTPUT_TOKENS = 22
_SERVED_MODEL = "claude-haiku-5-5"


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double("fake-ai-tool"):
        yield


def _install_fake_ai_tool(bin_dir: Path, result_text: str = _RESULT_TEXT) -> str:
    """Install a fake AI tool CLI that mimics Claude Code's --output-format
    contract: JSON envelope with usage when asked, plain text otherwise.
    """
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "fake-ai-tool"
    script = f"""#!/usr/bin/env python3
import json
import sys

argv = sys.argv[1:]
output_format = (
    argv[argv.index("--output-format") + 1] if "--output-format" in argv else "text"
)
if output_format in ("json", "stream-json"):
    print(json.dumps({{
        "type": "result",
        "result": {result_text!r},
        "session_id": "sess-abc",
        "model": {_SERVED_MODEL!r},
        "total_cost_usd": 0.01,
        "usage": {{
            "input_tokens": {_INPUT_TOKENS},
            "output_tokens": {_OUTPUT_TOKENS},
        }},
    }}))
else:
    print({result_text!r})
"""
    tool.write_text(textwrap.dedent(script))
    tool.chmod(tool.stat().st_mode | stat.S_IEXEC)
    return str(tool)


@pytest.fixture
def store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


def _make_run_and_node_run(store: IdentityStore) -> tuple[str, str]:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="n1")
    return run["id"], node_run["id"]


def test_existing_ledger_is_widened_to_admit_agent_router_rows(tmp_path: Path) -> None:
    """REQ-PIPELINE-132: a database whose CHECK predates the rename records new router rows."""
    db_path = tmp_path / "state.db"
    store = IdentityStore(db_path)
    run_id, node_run_id = _make_run_and_node_run(store)
    conn = sqlite3.connect(db_path)
    objects = conn.execute(
        "SELECT type, sql FROM sqlite_master WHERE tbl_name = 'node_run_usage' "
        "AND sql IS NOT NULL ORDER BY type = 'table' DESC"
    ).fetchall()
    assert "'agent_router_node', " in objects[0][1]
    conn.execute("DROP TABLE node_run_usage")
    for _, object_sql in objects:
        conn.execute(object_sql.replace("'agent_router_node', ", ""))
    conn.commit()
    conn.close()

    def append(target: IdentityStore, invocation_kind: str) -> None:
        target.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_id,
            node_id="n1",
            invocation_kind=invocation_kind,
            outcome_status="success",
            usage_reported=False,
        )

    append(store, "logic_node")

    migrated = IdentityStore(db_path)
    kinds = [row["invocation_kind"] for row in migrated.list_invocation_usage(run_id)]
    assert kinds == ["logic_node"]
    append(migrated, "agent_router_node")
    kinds = [row["invocation_kind"] for row in migrated.list_invocation_usage(run_id)]
    assert kinds == ["logic_node", "agent_router_node"]
    conn = sqlite3.connect(db_path)
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        conn.execute("UPDATE node_run_usage SET node_id = 'other'")
    conn.close()


class TestStoreComputesAttemptNumber:
    """`IdentityStore.append_invocation_usage` computes attempt_number itself."""

    def test_first_row_is_attempt_one(self, store: IdentityStore) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        store.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_id,
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=True,
            usage_input_tokens=1,
        )
        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert [row["attempt_number"] for row in rows] == [1]

    def test_successive_rows_increment_without_caller_tracking(self, store: IdentityStore) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        for _ in range(3):
            store.append_invocation_usage(
                run_id=run_id,
                node_run_id=node_run_id,
                node_id="n1",
                invocation_kind="output_schema_retry",
                outcome_status="success",
                usage_reported=False,
            )
        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert [row["attempt_number"] for row in rows] == [1, 2, 3]

    def test_explicit_attempt_number_still_honored(self, store: IdentityStore) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        store.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_id,
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
            attempt_number=5,
        )
        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert rows[0]["attempt_number"] == 5

    def test_attempt_numbering_is_scoped_per_node_run(self, store: IdentityStore) -> None:
        run_id, node_run_id_a = _make_run_and_node_run(store)
        node_run_b = store.create_node_run(run_id, node_id="n2")
        store.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_id_a,
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
        )
        store.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_b["id"],
            node_id="n2",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
        )
        rows_a = store.list_invocation_usage(run_id, node_run_id=node_run_id_a)
        rows_b = store.list_invocation_usage(run_id, node_run_id=node_run_b["id"])
        assert [r["attempt_number"] for r in rows_a] == [1]
        assert [r["attempt_number"] for r in rows_b] == [1]


class TestAgentNodeInvocationKindOverride:
    """`execute_agent_node` records each of the retry/rerun/recovery kinds."""

    def _pipeline_config(self, ai_tool: str) -> PipelineConfig:
        return PipelineConfig(
            id="p",
            nodes=[],
            ai_tool=ai_tool,
            agent_environment=AgentEnvironment.AMBIENT,
        )

    def _node(self) -> PipelineNode:
        return PipelineNode(
            id="n1",
            type=NodeType.AGENT,
            additional_context="do something",
        )

    def test_default_kind_is_agent_node(self, tmp_path, monkeypatch, store) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        ai_tool = _install_fake_ai_tool(tmp_path / "bin")
        monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        execute_agent_node(
            self._node(),
            self._pipeline_config(ai_tool),
            tmp_path,
            {},
            "p",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=store._db_path,
        )

        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert [r["invocation_kind"] for r in rows] == ["agent_node"]
        assert rows[0]["attempt_number"] == 1
        assert rows[0]["usage_input_tokens"] == _INPUT_TOKENS

    @pytest.mark.parametrize(
        "kind", ["output_schema_retry", "review_reject_rerun", "watchdog_recovery"]
    )
    def test_retry_reuses_node_run_id_and_records_next_attempt(
        self, tmp_path, monkeypatch, store, kind
    ) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        ai_tool = _install_fake_ai_tool(tmp_path / "bin")
        monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        config = self._pipeline_config(ai_tool)

        # First (original) attempt: default kind, attempt_number 1.
        execute_agent_node(
            self._node(),
            config,
            tmp_path,
            {},
            "p",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=store._db_path,
        )
        # Re-invocation: SAME node_run_id, engine-supplied kind.
        execute_agent_node(
            self._node(),
            config,
            tmp_path,
            {},
            "p",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=store._db_path,
            invocation_kind=kind,
        )

        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert [r["invocation_kind"] for r in rows] == ["agent_node", kind]
        # No overwrite across attempts: two distinct rows, ascending attempts.
        assert [r["attempt_number"] for r in rows] == [1, 2]


class TestLogicNodeRecordsUsage:
    def test_logic_node_appends_ledger_row_and_parses_branch(
        self, tmp_path, monkeypatch, store
    ) -> None:
        run_id, node_run_id = _make_run_and_node_run(store)
        ai_tool = _install_fake_ai_tool(tmp_path / "bin", result_text="yes")
        monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="check something",
        )
        config = PipelineConfig(id="p", nodes=[], ai_tool=ai_tool)

        branch = execute_agent_router_node(
            node,
            config,
            tmp_path,
            {},
            "p",
            ["yes", "no"],
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=store._db_path,
        )

        assert branch == "yes"
        rows = store.list_invocation_usage(run_id, node_run_id=node_run_id)
        assert [r["invocation_kind"] for r in rows] == ["agent_router_node"]
        assert rows[0]["usage_input_tokens"] == _INPUT_TOKENS
        assert rows[0]["outcome_status"] == "success"


class TestCliDirectHeadlessRunWritesIdenticalRows:
    """`run_pipeline` (no server attached) writes the same ledger shape."""

    def test_headless_agent_run_writes_ledger_row(self, tmp_path, monkeypatch) -> None:
        from artalized_pipeline.engine import run_pipeline
        from artalized_pipeline.state import SQLiteStateStore

        workspace = tmp_path / "workspace"
        workspace.mkdir()
        (workspace / ".artalized").mkdir()
        _ = _install_fake_ai_tool(workspace / "bin", result_text="the narration")
        monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        pipeline_id = "ledger-headless-test"
        config = {
            "pipeline": {
                "id": pipeline_id,
                "binding_profile": "default",
                "agent_environment": "ambient",
                "agent_environment_reason": "The fake AI tool cannot isolate.",
                "nodes": {
                    "report": {
                        "type": "agent",
                        "prompt": "Narrate something.",
                    },
                },
            }
        }
        pipeline_path = workspace / f"{pipeline_id}.yaml"
        pipeline_path.write_text(yaml.dump(config))
        bindings_dir = workspace / ".artalized" / "bindings"
        bindings_dir.mkdir(parents=True, exist_ok=True)
        (bindings_dir / f"{pipeline_id}.default.binding.yaml").write_text(
            yaml.dump(
                {
                    "binding": {
                        "pipeline": pipeline_id,
                        "profile": "default",
                        "ai_tool": "fake-ai-tool",
                        "resolve": {},
                    }
                }
            )
        )

        db_path = workspace / "state.db"
        state = SQLiteStateStore(db_path)
        state.register_pipeline(pipeline_id, str(workspace.resolve()))
        identity_store = IdentityStore(db_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="headless-test-snapshot",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        run_id = run["id"]

        # Direct call to the headless engine entry point -- no server, no
        # CLI process, exactly the "artalized run" code path minus its own
        # process wrapper.
        run_pipeline(
            pipeline_id,
            pipeline_path,
            workspace,
            state,
            run_id=run_id,
            identity_store=identity_store,
            hitl_db_path=db_path,
        )

        node_runs = identity_store.list_node_runs(run_id)
        assert len(node_runs) == 1
        rows = identity_store.list_invocation_usage(run_id)
        assert [r["invocation_kind"] for r in rows] == ["agent_node"]
        assert rows[0]["node_run_id"] == node_runs[0]["id"]
        assert rows[0]["usage_input_tokens"] == _INPUT_TOKENS
        assert rows[0]["served_model"] == _SERVED_MODEL
