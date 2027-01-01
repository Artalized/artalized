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

"""The run-variable scope is seeded in one place (REQ-PIPELINE-134, arch-001).

The continuation reuse plan decides `input_changed` by resolving a node's inputs
against the `${pipeline.*}` scope, so it must build that scope with the very
function `run_pipeline` uses.
"""

from pathlib import Path
from types import SimpleNamespace

import pytest

import tests._helpers as h
from artalized_pipeline import engine, run_continuation_plan
from artalized_pipeline.models import PipelineInputType
from artalized_pipeline.run_continuation_plan import build_continuation_plan


def _config() -> SimpleNamespace:
    return SimpleNamespace(
        variables={"region": "eu", "mode": "fast"},
        inputs={
            "ticket": SimpleNamespace(default="T-0", type=PipelineInputType.TEXT),
            "upstream_session": SimpleNamespace(default=None, type=PipelineInputType.SESSION),
        },
        context_fields=["branch", "worktree"],
    )


class TestSeededScope:
    def test_the_scope_holds_defaults_trigger_values_context_call_site_values_and_the_session(self):
        scope = engine._seed_runtime_scope_variables(
            _config(),
            {"ticket": "T-9", "mode": "slow", "unknown": "dropped"},
            SimpleNamespace(branch="feature"),
            {"extra": "bound at the call site"},
            "session-42",
        )

        assert scope == {
            "region": "eu",
            "mode": "slow",
            "ticket": "T-9",
            "branch": "feature",
            "worktree": "",
            "extra": "bound at the call site",
            "upstream_session": "session-42",
        }

    def test_the_session_input_stays_unseeded_without_a_caller_session(self):
        scope = engine._seed_runtime_scope_variables(_config(), None, None)

        assert "upstream_session" not in scope
        assert scope["ticket"] == "T-0"


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


class TestPlanAndEngineShareTheSeeding:
    def test_the_run_and_the_plan_both_seed_through_the_shared_function(
        self, workspace, monkeypatch
    ):
        seeded_by: list[str] = []
        original = engine._seed_runtime_scope_variables

        def recording(owner: str):
            def wrapper(*args, **kwargs):
                seeded_by.append(owner)
                return original(*args, **kwargs)

            return wrapper

        monkeypatch.setattr(engine, "_seed_runtime_scope_variables", recording("run"))
        monkeypatch.setattr(
            run_continuation_plan, "_seed_runtime_scope_variables", recording("plan")
        )
        pipeline_path = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "work": {
                        "type": "script",
                        "script": "echo work",
                        "outputs": {"output": "stdout"},
                        "input": {"u": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        store = h.make_identity_store(workspace)
        branch = store.get_or_create_branch("test-pipeline", "main")
        source = store.create_run("test-pipeline", branch["id"], "api", "snapshot")
        store.transition_run(source["id"], "running")
        engine.run_pipeline(
            "test-pipeline",
            pipeline_path,
            workspace,
            h.make_store(workspace),
            run_id=source["id"],
            identity_store=store,
            hitl_db_path=workspace / "identity.db",
        )
        store.transition_run(source["id"], "failed", failure_reason="stopped")

        build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source["id"],
        )

        assert seeded_by == ["run", "plan"]
