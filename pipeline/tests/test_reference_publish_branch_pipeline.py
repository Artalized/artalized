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

"""The reference pipeline isolating ``publish_branch`` runs against a local bare origin (REQ-SECURITY-012 AC-007).

The workspace is configured the way ``demo/setup.sh`` configures the demo workspace: a git repository
whose ``origin`` is a local bare repository. The pipeline runs on the engine with the sandbox enforced; no
network and no SSH are involved.
"""

import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.sandbox import sandbox_available

pytestmark = pytest.mark.skipif(
    not sandbox_available(), reason="host lacks a usable bubblewrap sandbox"
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PIPELINE = _REPO_ROOT / "packs/reference/pipelines/example-publish-branch.yaml"
GRANTED_BRANCH = "refs/heads/reference-publish-branch"
REFUSED_BRANCH = "refs/heads/reference-undeclared-branch"


@pytest.fixture
def origin(tmp_path) -> Path:
    repository = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", "-q", str(repository)], check=True)
    return repository


@pytest.fixture
def workspace(tmp_path, monkeypatch, origin) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "remote", "add", "origin", str(origin)], check=True)
    return root


def _origin_heads(origin: Path) -> set[str]:
    listed = subprocess.run(
        ["git", "--git-dir", str(origin), "for-each-ref", "--format=%(refname)"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return set(listed.split())


def _run_reference_pipeline(workspace: Path) -> str:
    pipeline_path = workspace / "example-publish-branch.yaml"
    shutil.copyfile(_PIPELINE, pipeline_path)
    identity_store = h.make_identity_store(workspace)
    branch = identity_store.get_or_create_branch("example-publish-branch", "main")
    run = identity_store.create_run(
        pipeline_id="example-publish-branch",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="s",
    )
    return run_pipeline(
        "example-publish-branch",
        pipeline_path,
        workspace,
        h.make_store(workspace),
        run_id=run["id"],
        identity_store=identity_store,
        hitl_db_path=workspace / "identity.db",
    )


class TestReferencePublishBranchPipeline:
    def test_the_granted_branch_reaches_the_origin_and_the_undeclared_push_does_not(
        self, workspace, origin
    ):
        result = _run_reference_pipeline(workspace)

        assert _origin_heads(origin) == {GRANTED_BRANCH}
        assert GRANTED_BRANCH in result
        assert REFUSED_BRANCH not in result

    def test_a_rerun_fast_forwards_the_published_branch(self, workspace, origin):
        _run_reference_pipeline(workspace)
        first_tip = subprocess.run(
            ["git", "--git-dir", str(origin), "rev-parse", GRANTED_BRANCH],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

        _run_reference_pipeline(workspace)

        second_tip = subprocess.run(
            ["git", "--git-dir", str(origin), "rev-parse", GRANTED_BRANCH],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        ancestry = subprocess.run(
            ["git", "--git-dir", str(origin), "merge-base", "--is-ancestor", first_tip, second_tip],
            check=False,
        )
        assert ancestry.returncode == 0

    def test_the_undeclared_node_reports_a_refusal_naming_the_missing_declaration(self, workspace):
        _run_reference_pipeline(workspace)

        # The node outputs are persisted on the run; the printed result alone omits the middle node,
        # so read the refusal from the run's recorded variables.
        identity_database = workspace / "identity.db"
        assert identity_database.is_file()
        connection = sqlite3.connect(identity_database)
        outputs = [row[0] for row in connection.execute("SELECT output FROM node_runs")]
        connection.close()
        refusal = next(text for text in outputs if text and "[undeclared]" in text)
        assert "refused:" in refusal
        assert "capabilities.publish_branch" in refusal and "capabilities.fetch_origin" in refusal
