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

"""Recorded-fixture builder for the audit tests (REQ-PIPELINE-107, REQ-PIPELINE-152).

Seeds `state.db` the way a finished engine run leaves it -- runs, node runs, turns,
prefix composition, the usage ledger, run variables -- so no model and no subprocess
is involved.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from artalized_pipeline.identity import IdentityStore
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_audit import AUDITOR_PIPELINE_CONFIG
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

REPO_PACKS = Path(__file__).resolve().parents[2] / "packs"


def fenced(verdict: dict) -> str:
    """An auditor final message ending in the fenced json block the engine reads."""
    return f"Audited.\n```json\n{json.dumps(verdict)}\n```"


def answer(item: dict, **verdict) -> str:
    """An auditor answer giving every scope the item asks for the same verdict fields."""
    return fenced(
        {
            "item_id": item["item_id"],
            "verdicts": [{"scope": entry["scope"], **verdict} for entry in item["scopes"]],
        }
    )


def pass_verdict(item: dict) -> str:
    return answer(item, verdict="pass", reason="Evidence satisfies it.")


SAME_INPUTS = {"payload": "same"}


class World:
    def __init__(self, tmp_path: Path, *, register_auditor: bool = True) -> None:
        self.db_path = tmp_path / "state.db"
        self.workspace = tmp_path / "workspace"
        self.workspace.mkdir()
        self.state = SQLiteStateStore(self.db_path)
        self.state.open()
        self.monitor = RunMonitorStore(self.db_path)
        self.identity = IdentityStore(self.db_path)
        self.registry = PipelineRegistry(self.state)
        self.project = ProjectRegistry(self.state).register("subject", str(self.workspace))
        self.audited = self.registry.register(
            str(self.workspace), "reference:pipelines/subject.yaml"
        )
        self.auditor = (
            self.registry.register(str(self.workspace), AUDITOR_PIPELINE_CONFIG)
            if register_auditor
            else None
        )

    # -- audited run ---------------------------------------------------

    def make_run(
        self,
        status: str = "completed",
        *,
        binding_profile: str | None = None,
        timeout_seconds: int | None = None,
    ) -> str:
        branch = self.monitor.get_or_create_branch(self.audited.id, "main")
        run = self.monitor.create_run(
            self.audited.id,
            branch["id"],
            "api",
            "snap-1",
            binding_profile=binding_profile,
            timeout_seconds=timeout_seconds,
        )
        if status != "pending":
            self.monitor.transition_run(run["id"], "running")
        if status in ("completed", "failed", "cancelled", "incomplete"):
            self.monitor.transition_run(run["id"], status)
        return run["id"]

    def node(
        self,
        run_id: str,
        node_id: str,
        node_type: str | None,
        definition_hash: str | None,
        *,
        status: str = "completed",
        output: str | None = "ok",
        depth: int = 0,
        variable_scope: str | None = None,
        failure_reason: str | None = None,
        failure_diagnostic: str | None = None,
        attempt: int = 1,
        binding_profile: str | None = None,
        inputs: dict[str, str] | None = SAME_INPUTS,
    ) -> str:
        """A node run; `inputs` are its recorded resolved inputs (None records none)."""
        record = self.identity.create_node_run(
            run_id,
            node_id,
            short_id=node_id,
            variable_scope=variable_scope or run_id,
            attempt=attempt,
            node_identity=f"reference:pipelines/subject.yaml/{node_id}",
            definition_hash=definition_hash,
            sub_run_depth=depth,
            binding_profile=binding_profile,
            node_type=node_type,
        )
        self.record_inputs(variable_scope or run_id, node_id, inputs)
        if status == "completed":
            self.identity.transition_node_run(record["id"], "completed", output=output)
        elif status == "failed":
            self.identity.transition_node_run(
                record["id"],
                "failed",
                failure_reason=failure_reason or "boom",
                failure_diagnostic=failure_diagnostic,
            )
        elif status == "skipped":
            self.execute("UPDATE node_runs SET status = 'skipped' WHERE id = ?", (record["id"],))
        return record["id"]

    def record_inputs(self, scope_run_id: str, node_id: str, inputs: dict[str, str] | None) -> None:
        """Write a node's resolved inputs to the variable store, as the engine does."""
        if not inputs:
            return
        for key, value in inputs.items():
            self.state.set_variable(scope_run_id, f"nodes.{node_id}.input", key, value, "string")

    def agent_node(self, run_id: str, node_id: str, definition_hash: str, **kwargs) -> str:
        """An agent node run with the per-turn ledger and prefix composition recorded."""
        node_run_id = self.node(run_id, node_id, "agent", definition_hash, **kwargs)
        self.execute(
            "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, "
            "turn_index, turn_kind, prompt_source, created_at) "
            "VALUES (?, ?, ?, ?, 1, 0, 'human_prompt', 'node_prompt', '2026-01-01T00:00:00Z')",
            (f"turn-{node_run_id}", run_id, node_run_id, node_id),
        )
        self.execute(
            "INSERT INTO node_run_offered_context (id, run_id, node_run_id, node_id, "
            "attempt_number, source, prefix_tokens, created_at) "
            "VALUES (?, ?, ?, ?, 1, 'measured', 1200, '2026-01-01T00:00:00Z')",
            (f"ctx-{node_run_id}", run_id, node_run_id, node_id),
        )
        return node_run_id

    def ledger(self, run_id: str, node_run_id: str, node_id: str, kind: str, tokens: int) -> None:
        self.identity.append_invocation_usage(
            run_id=run_id,
            node_run_id=node_run_id,
            node_id=node_id,
            invocation_kind=kind,
            outcome_status="completed",
            usage_reported=True,
            usage_input_tokens=tokens,
            usage_output_tokens=tokens,
        )

    def execute(self, sql: str, parameters: tuple = ()) -> None:
        connection = sqlite3.connect(self.db_path)
        try:
            connection.execute(sql, parameters)
            connection.commit()
        finally:
            connection.close()

    def rows(self, sql: str, parameters: tuple = ()) -> list[sqlite3.Row]:
        connection = sqlite3.connect(self.db_path)
        connection.row_factory = sqlite3.Row
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def snapshot_run(self, run_id: str) -> list[tuple]:
        """Everything the audit must leave untouched about the audited run."""
        return [
            tuple(row)
            for row in self.rows(
                "SELECT id, status, start_timestamp, end_timestamp, output, usage_input_tokens "
                "FROM node_runs WHERE run_id = ? ORDER BY id",
                (run_id,),
            )
        ] + [
            tuple(row)
            for row in self.rows(
                "SELECT id, status, end_timestamp FROM runs WHERE id = ?", (run_id,)
            )
        ]
