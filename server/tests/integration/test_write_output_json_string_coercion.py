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

"""Cross-seam regression test for REQ-PIPELINE-075.

The MCP ``write_output`` tool cannot know an output's declared type, so a
structured value written as a JSON string is stored with the label ``string``.
The engine must decode it at node-exit validation. This test drives the REAL
``McpServer._tool_write_output`` and then the engine's node-exit validation over
one state database, so a change to the MCP labelling contract cannot be hidden
by a hand-labelled seed helper.
"""

import asyncio
import json
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.output_schema import OutputValidationError
from artalized_pipeline.state import SQLiteStateStore
from artalized_server.mcp import McpServer

PIPELINE_ID = "pipe-json-string"
NODE_ID = "plan"
OUTPUT_SCOPE = f"nodes.{NODE_ID}.output"


def _setup_workspace(workspace: Path) -> Path:
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True)
    (contracts_dir / "planner.json").write_text(
        json.dumps(
            {
                "name": "planner",
                "input": "text",
                "output": {"task_groups": {"type": "list", "items": {"type": "list"}}},
            }
        )
    )
    (workspace / ".artalized" / "nodes" / "planner").mkdir(parents=True)
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True)
    (bindings_dir / "test-pipeline.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": "test-pipeline",
                    "profile": "default",
                    "ai_tool": "claude",
                    "resolve": {"planner": "planner"},
                }
            }
        )
    )
    pipeline_path = workspace / "pipeline.yaml"
    pipeline_path.write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "test-pipeline",
                    "nodes": {
                        NODE_ID: {
                            "type": "agent",
                            "contract": "planner",
                            "input": {"text": "seed"},
                        }
                    },
                }
            }
        )
    )
    return pipeline_path


def _run_with_real_mcp_write(workspace: Path, written_value: str, batch: bool = False):
    """Run the pipeline with an agent stand-in that calls the real MCP tool."""
    pipeline_path = _setup_workspace(workspace)
    db_path = workspace / "state.db"
    store = SQLiteStateStore(db_path)
    store.register_pipeline(PIPELINE_ID, "/proj/x")

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        scope = kwargs.get("run_id") or pipeline_id
        server = McpServer(
            run_id=scope,
            node_id=node.id,
            workspace_root=workspace,
            db_path=db_path,
            variable_scope=scope,
        )
        loop = asyncio.new_event_loop()
        try:
            arguments = (
                {"outputs": {"task_groups": written_value, "extra": "x"}}
                if batch
                else {"name": "task_groups", "value": written_value}
            )
            loop.run_until_complete(server._tool_write_output(arguments))
        finally:
            loop.close()
        return "", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(PIPELINE_ID, pipeline_path, workspace, store)
    return store


def test_json_string_list_is_coerced_and_stored_as_native_list(tmp_path: Path):
    store = _run_with_real_mcp_write(tmp_path, json.dumps([["a"], ["b", "c"]]))

    assert store.get_pipeline(PIPELINE_ID)["status"] == "complete"
    assert store.get_variable_type(PIPELINE_ID, OUTPUT_SCOPE, "task_groups") == "list"
    stored = store.get_variable(PIPELINE_ID, OUTPUT_SCOPE, "task_groups")
    assert json.loads(stored) == [["a"], ["b", "c"]]


def test_json_string_of_wrong_shape_still_fails_with_original_value(tmp_path: Path):
    with pytest.raises(OutputValidationError) as exc:
        _run_with_real_mcp_write(tmp_path, json.dumps({}))

    assert exc.value.code == "output_validation_failed"
    assert exc.value.observed_value == "{}"


def test_batched_write_is_coerced_and_undeclared_key_fails_at_exit(tmp_path: Path):
    """A batch is validated at node exit like single writes: the undeclared key fails."""
    with pytest.raises(OutputValidationError):
        _run_with_real_mcp_write(tmp_path, json.dumps([["a"]]), batch=True)
