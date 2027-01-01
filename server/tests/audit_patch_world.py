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

"""A workspace with judged nodes and one deep audit, for the audit-patch tests (REQ-PIPELINE-109)."""

import sqlite3
from pathlib import Path

import yaml

from artalized_pipeline.engine import NodeHistoryStamper, validate_pipeline_startup
from artalized_pipeline.history_blobs import blob_root_for
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.replay_snapshot import record_snapshot
from artalized_server.audit_patch import AuditPatchPlanner
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_audit import ScopeSpec
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore
from tests.deep_audit_rows import insert_deep_verdict

SCOPE_CATALOG = {
    scope: ScopeSpec(version=1, handbook_rules=frozenset())
    for scope in ("intent", "correctness", "efficiency", "robustness", "fit")
}
CHECK = "workspace:ap/check"
REPORT = "workspace:ap/report"
INLINE = "workspace:ap/inline"
INNER = "workspace:ap/call/inner"
PUBLISH = "workspace:ap/publish"


def _pipeline(pipeline_id: str, nodes: dict) -> str:
    return yaml.dump(
        {
            "pipeline": {
                "id": pipeline_id,
                "agent_environment": "ambient",
                "agent_environment_reason": "test",
                "nodes": nodes,
            }
        }
    )


class AuditPatchWorld:
    """A registered pipeline whose nodes were executed as installed, and one deep audit of it."""

    def __init__(self, tmp_path: Path) -> None:
        self.db_path = tmp_path / "state.db"
        self.workspace = tmp_path / "workspace"
        self._write_definition()
        self.state = state = SQLiteStateStore(self.db_path)
        state.open()
        self.store = RunMonitorStore(self.db_path)
        self.identity = IdentityStore(self.db_path)
        self.project_id = ProjectRegistry(state).register("subject", str(self.workspace)).id
        self.registry = PipelineRegistry(state)
        self.pipeline_id = self.registry.register(
            str(self.workspace), ".artalized/pipelines/ap.yaml"
        ).id
        self.deep_audit_id = self.store.create_deep_audit_plan(
            self.project_id, self.pipeline_id, {}, 1000, None
        )["id"]
        branch = self.store.get_or_create_branch(self.pipeline_id, "main")
        self.run_id = self.store.create_run(self.pipeline_id, branch["id"], "api", "snap")["id"]

    def _write_definition(self) -> None:
        config = self.workspace / ".artalized"
        for directory in (config / "bindings", config / "pipelines"):
            directory.mkdir(parents=True)
        for name, text in (("check.sh", "#!/bin/sh\necho wrong\n"), ("inner.sh", "echo in\n")):
            self.write(f"scripts/{name}", text)
        self.write("scripts/publish.sh", "echo publish\n")
        self.write("prompts/report.md", "Summarise the thing.\n")
        for profile, extra in (("default", {}), ("other", {"thinking_budget_tokens": 2048})):
            binding = {"pipeline": "ap", "profile": profile, "ai_tool": "claude", "resolve": {}}
            (config / "bindings" / f"ap.{profile}.binding.yaml").write_text(
                yaml.dump({"binding": {**binding, **extra}})
            )
        agent = {"type": "agent", "model": "haiku", "side_effects": "none"}
        (config / "pipelines" / "ap.yaml").write_text(
            _pipeline(
                "ap",
                {
                    "check": {
                        "type": "script",
                        "script": "scripts/check.sh",
                        "side_effects": "none",
                    },
                    "publish": {
                        "type": "script",
                        "script": "scripts/publish.sh",
                        "side_effects": "external",
                    },
                    "report": {**agent, "prompt_file": "prompts/report.md"},
                    "inline": {**agent, "prompt": "Summarise."},
                    "call": {"type": "pipeline", "pipeline": "callee"},
                },
            )
        )
        (config / "pipelines" / "callee.yaml").write_text(
            _pipeline(
                "callee",
                {"inner": {"type": "script", "script": "scripts/inner.sh", "side_effects": "none"}},
            )
        )

    def write(self, relative: str, text: str) -> None:
        path = self.workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def installed_hash(self, identity: str, profile: str | None = None) -> str:
        """The hash the engine stamps on an execution of the node as it is installed now."""
        node_id = identity.rsplit("/", 1)[-1]
        name = "callee" if identity == INNER else "ap"
        config = validate_pipeline_startup(
            self.workspace,
            self.workspace / ".artalized" / "pipelines" / f"{name}.yaml",
            binding_profile=profile,
        )
        stamper = NodeHistoryStamper(config, self.workspace, None, name, None, None)
        return stamper.definition_hash(next(n for n in config.nodes if n.id == node_id))

    def execution(
        self,
        identity: str,
        *,
        tokens: int | None = None,
        snapshot: bool = True,
        profile: str = "default",
        definition_hash: str | None = None,
    ) -> str:
        node_id = identity.rsplit("/", 1)[-1]
        depth = 1 if identity == INNER else 0
        node_run_id = self.identity.create_node_run(
            self.run_id,
            node_id,
            short_id=node_id,
            variable_scope=f"{self.run_id}/call" if depth else self.run_id,
            node_identity=identity,
            definition_hash=definition_hash or self.installed_hash(identity, profile),
            sub_run_depth=depth,
            binding_profile=profile,
            node_type="agent" if identity in (REPORT, INLINE) else "script",
        )["id"]
        self.identity.transition_node_run(node_run_id, "completed", output="out")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE node_runs SET usage_input_tokens = ? WHERE id = ?", (tokens, node_run_id)
            )
            if snapshot:
                record_snapshot(
                    conn, blob_root_for(self.db_path), None, node_run_id,
                    {"rendered_prompt": "p", "session_transcript": None, "workspace_diff": None},
                )  # fmt: skip
        conn.close()
        return node_run_id

    def finding(self, node_run_ids: list[str], scope: str, verdict: str = "finding") -> str:
        with self.store.open_read_connection() as conn:
            definition_hash = conn.execute(
                "SELECT definition_hash FROM node_runs WHERE id = ?", (node_run_ids[0],)
            ).fetchone()[0]
        return insert_deep_verdict(
            self.store,
            self.deep_audit_id,
            node_run_ids,
            scope,
            verdict,
            definition_hash=definition_hash,
            reason="it is wrong",
        )["id"]

    def plan(self, verdict_ids: list[str]) -> dict:
        return AuditPatchPlanner(self.store, self.db_path).plan(
            self.project_id, self.deep_audit_id, verdict_ids
        )

    def record_inputs(self, node_id: str, inputs: dict[str, str]) -> None:
        """Write a node's resolved inputs to the variable store, as the engine does."""
        for name, value in inputs.items():
            self.state.set_variable(self.run_id, f"nodes.{node_id}.input", name, value, "string")

    def execute(self, sql: str, parameters: tuple = ()) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(sql, parameters)
        conn.close()

    def rows(self, sql: str, parameters: tuple = ()) -> list[sqlite3.Row]:
        with self.store.open_read_connection() as conn:
            return conn.execute(sql, parameters).fetchall()

    def counts(self) -> list[int]:
        with sqlite3.connect(self.db_path) as conn:
            return [
                conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("runs", "node_runs", "node_replay_comparisons")
            ]
