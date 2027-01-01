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

"""REQ-BUG-030: the continuation plan validates callee scopes on the run's resolved profile.

A pipeline that declares ``binding_profile: mock`` for itself runs on the run's
profile when it is called, so the plan that predicts a continuation must validate
the called pipeline on that same profile and never on the one it declares.
"""

from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import run_continuation_plan
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation_plan import build_continuation_plan


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _write_callee_declaring_mock(workspace: Path, flag: Path) -> None:
    directory = workspace / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    body = {
        "id": "callee",
        "binding_profile": "mock",
        "nodes": {
            "work": {
                "type": "script",
                "script": f"test -f {flag} && echo ok",
                "outputs": {"output": "stdout"},
            }
        },
    }
    (directory / "callee.yaml").write_text(yaml.dump({"pipeline": body}))


def _failed_source_run(workspace: Path, pipeline_path: Path, store: IdentityStore) -> str:
    branch = store.get_or_create_branch("test-pipeline", "main")
    run = store.create_run("test-pipeline", branch["id"], "api", "snapshot")
    store.transition_run(run["id"], "running")
    with pytest.raises(Exception):
        run_pipeline(
            "test-pipeline",
            pipeline_path,
            workspace,
            h.make_store(workspace),
            run_id=run["id"],
            identity_store=store,
            hitl_db_path=workspace / "identity.db",
        )
    store.transition_run(run["id"], "failed", failure_reason="failed")
    return run["id"]


def test_the_plan_validates_a_called_pipeline_on_the_runs_profile(workspace, monkeypatch):
    flag = workspace / "flag"
    _write_callee_declaring_mock(workspace, flag)
    pipeline_path = h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "call": {"type": "pipeline", "pipeline": "callee"},
            }
        ),
    )
    store = h.make_identity_store(workspace)
    source_id = _failed_source_run(workspace, pipeline_path, store)
    resolved: dict[str, str] = {}
    original = run_continuation_plan.validate_pipeline_startup

    def spy(*args, **kwargs):
        config = original(*args, **kwargs)
        resolved[config.id] = config.binding_profile
        return config

    monkeypatch.setattr(run_continuation_plan, "validate_pipeline_startup", spy)

    entries = build_continuation_plan(
        workspace_root=workspace,
        pipeline_path=pipeline_path,
        state=h.make_store(workspace),
        identity_store=store,
        source_run_id=source_id,
    )

    assert any(entry["node_id"] == "call/work" for entry in entries)
    assert resolved["callee"] == "default"
