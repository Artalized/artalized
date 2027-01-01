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

"""Run a small agent pipeline against a scripted CLI double and return its ledger."""

import stat
import textwrap
from pathlib import Path

import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.state import SQLiteStateStore

TOOL_NAME = "fake-ai-tool"


def install_cli_double(bin_dir: Path, script_body: str) -> Path:
    """Write an executable Claude-shaped CLI double named ``fake-ai-tool``."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / TOOL_NAME
    tool.write_text("#!/usr/bin/env python3\n" + textwrap.dedent(script_body))
    tool.chmod(tool.stat().st_mode | stat.S_IEXEC)
    return tool


def run_agent_pipeline(
    tmp_path: Path,
    monkeypatch,
    nodes: dict,
    script_body: str,
    pipeline_id: str = "agent-run-test",
    allow_node_failure: bool = False,
    sandbox_mode: str = "disabled",
    resolve: dict[str, str] | None = None,
) -> tuple[IdentityStore, str]:
    """Run ``nodes`` with the CLI double on PATH; return the store and the run id.

    ``allow_node_failure`` swallows the node's execution error so a test can
    inspect what the failed invocation still recorded.

    The sandbox is disabled by default because the double is fully controlled and
    the sandbox's executable-grant machinery is not what most of these tests
    exercise; ``sandbox_mode="enforced"`` runs the node confined. ``resolve`` maps the
    contracts that ``nodes`` name, for the binding.
    """
    workspace = tmp_path / "workspace"
    (workspace / ".artalized" / "bindings").mkdir(parents=True)
    install_cli_double(workspace / "bin", script_body)
    monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", sandbox_mode)

    config = {
        "pipeline": {
            "id": pipeline_id,
            "binding_profile": "default",
            # The fake AI tool is a real-tool double that cannot isolate (REQ-PIPELINE-117).
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": nodes,
        }
    }
    pipeline_path = workspace / f"{pipeline_id}.yaml"
    pipeline_path.write_text(yaml.dump(config))
    binding = {
        "binding": {
            "pipeline": pipeline_id,
            "profile": "default",
            "ai_tool": TOOL_NAME,
            "resolve": resolve or {},
        }
    }
    (workspace / ".artalized" / "bindings" / f"{pipeline_id}.default.binding.yaml").write_text(
        yaml.dump(binding)
    )

    db_path = workspace / "state.db"
    state = SQLiteStateStore(db_path)
    state.register_pipeline(pipeline_id, str(workspace.resolve()))
    store = IdentityStore(db_path)
    branch = store.get_or_create_branch(pipeline_id, "main")
    run = store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=f"{pipeline_id}-snapshot",
    )
    store.transition_run(run["id"], RunStatus.RUNNING)
    try:
        run_pipeline(
            pipeline_id,
            pipeline_path,
            workspace,
            state,
            run_id=run["id"],
            identity_store=store,
            hitl_db_path=db_path,
        )
    except NodeExecutionError:
        if not allow_node_failure:
            raise
    return store, run["id"]
