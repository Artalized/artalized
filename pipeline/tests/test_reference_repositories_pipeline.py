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

"""The reference pack's ``example-repositories`` pipeline (REQ-PIPELINE-153, AC-006).

The shipped pipeline's granted script node reaches the companion repository the demo declares, and its
ungranted script node sees the workspace link as a missing path. Startup validation covers the pack
grant and the agent node's linked instruction file. The end-to-end run below drops the agent node: a
mock agent completes only inside a live node run with its MCP tools, which this unit harness does not
start, so the script path is what it proves.
"""

import sqlite3
import subprocess
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, run_pipeline, validate_pipeline_startup
from artalized_pipeline.repositories import declaration_path
from artalized_pipeline.sandbox import sandbox_available

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PIPELINE = _REPO_ROOT / "packs/reference/pipelines/example-repositories.yaml"
_PACK = "reference"
_DECLARED = "reference-companion"
_LINK = "docs/linked-context/planning-notes.md"


def _companion(root: Path) -> Path:
    checkout = root / "companion"
    checkout.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main", str(checkout)], check=True)
    (checkout / "planning-notes.md").write_text("# Planning notes\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(checkout), "add", "planning-notes.md"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(checkout),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-q",
            "-m",
            "seed",
        ],
        check=True,
    )
    return checkout


def _workspace(root: Path, companion: Path | None) -> Path:
    """A workspace whose declaration names *companion* and whose link points into it.

    A git checkout that ignores the link, as demo/setup.sh leaves it: an untracked link would be
    the owner's own, which grants every step the repository (REQ-PIPELINE-154).
    """
    workspace = root / "workspace"
    (workspace / "docs" / "linked-context").mkdir(parents=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(workspace)], check=True)
    (workspace / ".gitignore").write_text("docs/linked-context/\n", encoding="utf-8")
    if companion is not None:
        config = declaration_path(workspace).parent
        config.mkdir(parents=True, exist_ok=True)
        declaration = config / "repositories.json"
        declaration.write_text(
            '{"repositories": [{"name": "%s", "path": "%s"}]}' % (_DECLARED, companion)
        )
        (workspace / _LINK).symlink_to(companion / "planning-notes.md")
    return workspace


def _pack_grant_db(path: Path, grants: list[tuple[str, str]]) -> Path:
    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE IF NOT EXISTS pack_capability_grants "
        "(capability TEXT NOT NULL, pack TEXT NOT NULL)"
    )
    connection.executemany("INSERT INTO pack_capability_grants VALUES (?, ?)", grants)
    connection.commit()
    connection.close()
    return path


def test_the_shipped_pipeline_is_refused_without_a_declaration_naming_node_and_repository(
    tmp_path: Path,
) -> None:
    workspace = _workspace(tmp_path, None)

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(workspace, _PIPELINE)

    assert "'write'" in str(refused.value)
    assert _DECLARED in str(refused.value)


def test_granted_nodes_receive_the_declared_repository_when_the_pack_holds_the_grant(
    tmp_path: Path,
) -> None:
    companion = _companion(tmp_path)
    workspace = _workspace(tmp_path, companion)
    db_path = _pack_grant_db(tmp_path / "state.db", [("repositories", _PACK)])

    config = validate_pipeline_startup(workspace, _PIPELINE, db_path=db_path)

    granted = {
        node_id: [grant.name for grant in access.granted]
        for node_id, access in config.repository_access.items()
    }
    assert granted == {"write": [_DECLARED], "review": [_DECLARED]}


def test_without_the_pack_grant_the_nodes_are_withheld_not_refused(tmp_path: Path) -> None:
    companion = _companion(tmp_path)
    workspace = _workspace(tmp_path, companion)
    db_path = _pack_grant_db(tmp_path / "state.db", [])

    config = validate_pipeline_startup(workspace, _PIPELINE, db_path=db_path)

    access = config.repository_access["write"]
    assert access.granted == ()
    assert any(_DECLARED in entry for entry in access.withheld)


def _without_the_agent_node(root: Path) -> Path:
    """A copy of the shipped pipeline with ``review`` removed and ``check`` fed by ``write``."""
    document = yaml.safe_load(_PIPELINE.read_text(encoding="utf-8"))
    nodes = document["pipeline"]["nodes"]
    del nodes["review"]
    nodes["check"]["input"] = {"upstream_output": "${nodes.write.output}"}
    path = root / "example-repositories-scripts.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return path


@pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
def test_the_granted_write_lands_in_the_companion_and_the_ungranted_check_sees_a_missing_path(
    tmp_path: Path,
) -> None:
    companion = _companion(tmp_path)
    workspace = _workspace(tmp_path, companion)
    pipeline_path = _without_the_agent_node(tmp_path)
    db_path = _pack_grant_db(tmp_path / "identity.db", [("repositories", _PACK)])
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("example-repositories", "main")
    run = identity_store.create_run(
        pipeline_id="example-repositories",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="s",
    )

    result = run_pipeline(
        "example-repositories",
        pipeline_path,
        workspace,
        h.make_store(tmp_path),
        run_id=run["id"],
        identity_store=identity_store,
        hitl_db_path=db_path,
    )

    assert "[check] the link is present; its repository is a missing path" in result
    assert "written by example-repositories" in (companion / "planning-notes.md").read_text()
