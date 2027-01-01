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
"""With the sandbox disabled a node reaches its origin directly: the broker's rewrite is not applied (REQ-SECURITY-012).

The rewrite points git at ``git-remote-artalized``, which the engine exposes only inside a sandbox; applying it to an
unsandboxed node made every ``git fetch origin`` fail with "'remote-artalized' is not a git command".
"""

# ruff: noqa: F811  (the shared fixtures are imported by name from the broker tests)

import pytest

import tests._helpers as h
from artalized_pipeline import runner
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available
from tests.test_git_publish_broker import (  # noqa: F401
    fake_ssh,
    home,
    origin_url,
    remote,
    workspace,
)


@pytest.fixture
def run_database(tmp_path, workspace, origin_url):
    """A run whose workspace origin was captured, as the engine does at run start."""
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("p", "main")
    run = identity_store.create_run(
        pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    identity_store.capture_run_origin(run["id"], origin_url)
    return tmp_path / "identity.db", run["id"]


def _node(script: str) -> PipelineNode:
    return PipelineNode(id="plain_node", type=NodeType.SCRIPT, script=script)


def test_the_brokers_origin_rewrite_is_not_applied_when_the_sandbox_is_disabled(
    monkeypatch, workspace, run_database
):
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    refused = []
    monkeypatch.setattr(
        runner,
        "_apply_git_origin_access",
        lambda **kwargs: refused.append(kwargs) or pytest.fail("the broker was applied"),
    )
    database, run_id = run_database

    output = execute_script_node(
        _node("git config --get-regexp 'url\\..*insteadof' || echo NO_REWRITE"),
        workspace,
        run_id=run_id,
        db_path=database,
    )

    assert "NO_REWRITE" in output and "artalized::origin" not in output
    assert refused == []


@pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
def test_the_brokers_origin_rewrite_is_still_applied_when_the_sandbox_is_enforced(
    monkeypatch, workspace, run_database
):
    monkeypatch.setenv("ARTALIZED_SANDBOX", "enforced")
    applied = []
    original = runner._apply_git_origin_access

    def recording(**kwargs):
        applied.append(kwargs["node"].id)
        return original(**kwargs)

    monkeypatch.setattr(runner, "_apply_git_origin_access", recording)
    database, run_id = run_database
    execute_script_node(_node("true"), workspace, run_id=run_id, db_path=database)
    assert applied == ["plain_node"]
