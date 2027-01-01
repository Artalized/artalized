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

"""The `example-state-probe` reference pipeline starts from existing work (REQ-PIPELINE-136 AC-012).

The shipped pipeline and probe script are copied into a temporary git workspace (the pack
address of the probe is rewritten to a workspace path, nothing else changes) and run by the
engine; no model is called.
"""

import shutil
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.entry_plan_adapter import PROBE_ALWAYS, build_entry_plan
from artalized_pipeline.identity import IdentityStore

PACK_ROOT = Path(__file__).resolve().parents[2] / "packs" / "reference"
DRAFT_UUID = "5d0c9a62-3f4e-4b77-9b0e-2a41c7d3e8a1"
PUBLISH_UUID = "b6e1f0c4-7a29-4d58-8c13-90f5d2a6b7e2"
MARKER = Path(".artalized") / "state-probe-example" / "draft.txt"


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@t", *arguments],
        check=True,
        capture_output=True,
    )


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    (root / "scripts").mkdir(parents=True)
    _git(root, "init", "-q", "-b", "main")
    h.write_model_mapping(root)
    shutil.copy(PACK_ROOT / "scripts" / "example_state_probe.py", root / "scripts")
    text = (PACK_ROOT / "pipelines" / "example-state-probe.yaml").read_text()
    (root / "pipeline.yaml").write_text(
        text.replace("reference:scripts/example_state_probe.py", "scripts/example_state_probe.py")
    )
    (root / ".gitignore").write_text(".artalized/\n*.db*\n")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "initial")
    return root


def _write_marker(root: Path) -> None:
    (root / MARKER).parent.mkdir(parents=True, exist_ok=True)
    (root / MARKER).write_text("a draft")


def _build(root: Path):
    return build_entry_plan(
        workspace_root=root,
        pipeline_path=root / "pipeline.yaml",
        exec_root=root,
        inputs={},
        invocation_context=None,
        probe_mode=PROBE_ALWAYS,
        from_state=True,
        probe_timeout_seconds=30,
    )


class TestTheProbeOfTheReferencePipeline:
    def test_a_marker_makes_draft_assumed_and_publish_the_entry(self, workspace):
        _write_marker(workspace)

        built = _build(workspace)

        assert built.refusal_code is None, built.refusal_message
        assert built.plan.entry_nodes == ("publish",)
        assert built.plan.assumed["draft"].outputs == {"draft_path": str(MARKER)}
        assert built.plan.assumed["draft"].evidence[0]["verified"] is True

    def test_no_marker_leaves_draft_to_run(self, workspace):
        built = _build(workspace)

        assert built.refusal_code is None, built.refusal_message
        assert built.plan.assumed == {}

    def test_the_engine_runs_publish_reading_the_supplied_path_and_draft_runs_nothing(
        self, workspace
    ):
        _write_marker(workspace)
        built = _build(workspace)
        store = IdentityStore(workspace / "identity.db")
        branch = store.get_or_create_branch("example-state-probe", "main")
        run = store.create_run("example-state-probe", branch["id"], "api", "snapshot")
        store.transition_run(run["id"], "running")
        store.record_entry_plan(run["id"], built.to_record())

        run_pipeline(
            "example-state-probe",
            workspace / "pipeline.yaml",
            workspace,
            h.make_store(workspace),
            run_id=run["id"],
            identity_store=store,
            hitl_db_path=workspace / "identity.db",
        )

        rows = {row["node_id"]: row for row in store.list_node_runs(run["id"])}
        assert rows[DRAFT_UUID]["assumed"] == 1
        assert rows[PUBLISH_UUID]["assumed"] == 0
        assert rows[PUBLISH_UUID]["status"] == "completed"
