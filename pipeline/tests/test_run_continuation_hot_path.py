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

"""An ordinary run pays nothing for continuation support (REQ-PIPELINE-134, bug-002)."""

import sys
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _write_child(workspace: Path) -> None:
    directory = workspace / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    body = {
        "id": "child",
        "nodes": {
            "inner": {"type": "script", "script": "echo inner", "outputs": {"output": "stdout"}}
        },
        "outputs": {"result": {"type": "string", "value": "${nodes.inner.output}"}},
    }
    (directory / "child.yaml").write_text(yaml.dump({"pipeline": body}))


def _count_listings_from_called_pipelines(workspace: Path, nodes: dict, monkeypatch) -> int:
    """Run *nodes* once and count the node-run listings a called pipeline issues on entering its scope."""
    pipeline_path = h.write_pipeline(workspace, h.minimal_pipeline(nodes))
    store = h.make_identity_store(workspace)
    branch = store.get_or_create_branch("test-pipeline", "main")
    run = store.create_run("test-pipeline", branch["id"], "api", "snapshot")
    store.transition_run(run["id"], "running")

    from_called_pipelines: list[str] = []
    original = IdentityStore.list_node_runs

    def counting(self, run_id, *args, **kwargs):
        caller = sys._getframe(1)
        in_called_pipeline = caller.f_code.co_name == "run_pipeline" and caller.f_locals.get(
            "is_subpipeline_run"
        )
        # `visited` is bound where the dispatch loop's own bookkeeping starts, so a
        # listing without it is one of the scope-entry checks that precede the loop.
        if in_called_pipeline and "visited" not in caller.f_locals:
            from_called_pipelines.append(run_id)
        return original(self, run_id, *args, **kwargs)

    monkeypatch.setattr(IdentityStore, "list_node_runs", counting)
    run_pipeline(
        "test-pipeline",
        pipeline_path,
        workspace,
        h.make_store(workspace),
        run_id=run["id"],
        identity_store=store,
        hitl_db_path=workspace / "identity.db",
    )
    return len(from_called_pipelines)


def test_a_called_pipeline_issues_no_node_run_listing_on_an_ordinary_run(workspace, monkeypatch):
    _write_child(workspace)
    nodes = {
        "begin": {"type": "start", "run_lane": "main"},
        "call": {
            "type": "pipeline",
            "pipeline": "child",
            "input": {"u": "${nodes.begin.output}"},
        },
    }

    listings = _count_listings_from_called_pipelines(workspace, nodes, monkeypatch)

    assert listings == 0
