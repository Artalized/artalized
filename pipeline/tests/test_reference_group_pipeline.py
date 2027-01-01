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

"""The reference pipeline isolating node groups validates and runs (REQ-UI-131 AC-005)."""

import shutil
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.sandbox import sandbox_available

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PIPELINE = _REPO_ROOT / "packs/reference/pipelines/example-group.yaml"


@pytest.fixture
def pipeline_path(tmp_path) -> Path:
    h.write_model_mapping(tmp_path)
    return Path(shutil.copyfile(_PIPELINE, tmp_path / _PIPELINE.name))


def test_it_validates_with_one_group_nested_in_another(tmp_path, pipeline_path):
    config = validate_pipeline_startup(tmp_path, pipeline_path)

    assert config.groups == {"Publish": "Release"}
    assert {node.id: node.group for node in config.nodes} == {
        "begin": None,
        "compile": "Build",
        "check": "Build",
        "package": "Release",
        "sign": "Publish",
        "upload": "Publish",
        "announce": "Release",
        "report": None,
    }


@pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
def test_it_completes_with_the_gated_path_skipped(tmp_path, pipeline_path):
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("example-group", "main")
    run = identity_store.create_run(
        pipeline_id="example-group",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="s",
    )

    run_pipeline(
        "example-group",
        pipeline_path,
        tmp_path,
        h.make_store(tmp_path),
        run_id=run["id"],
        identity_store=identity_store,
        hitl_db_path=tmp_path / "identity.db",
    )

    names = {node.uuid: node.id for node in load_pipeline_config(pipeline_path).nodes}
    statuses = {
        names[row["node_id"]]: row["status"] for row in identity_store.list_node_runs(run["id"])
    }
    skipped = {"sign", "upload", "announce"}
    assert statuses == {
        name: "skipped" if name in skipped else "completed" for name in names.values()
    }
