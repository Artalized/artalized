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
"""Engine configuration reads and writes follow a bound external config root."""

import json
import sys

import pytest

from artalized_pipeline import cli
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.model_mapping import load_model_mapping
from artalized_pipeline.workspace import deploy_workspace


@pytest.fixture
def external(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg"
    bind_config_root(workspace, root)
    yield workspace, root
    unbind_config_root(workspace)


def test_deploy_workspace_writes_to_external_root(external):
    workspace, root = external
    deploy_workspace(workspace_root=workspace, artalized_version="1.0")
    assert (root / "VERSION").read_text() == "1.0\n"
    assert not (workspace / ".artalized").exists()


def test_cli_config_root_flag_deploys_externally(tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg"
    monkeypatch.setattr(
        sys, "argv", ["artalized-engine", "--config-root", str(root), "deploy", str(workspace)]
    )
    try:
        cli.main()
    finally:
        unbind_config_root(workspace)
    assert (root / "VERSION").is_file()
    assert not (workspace / ".artalized").exists()


def test_model_mapping_reads_external_root(external):
    workspace, root = external
    root.mkdir()
    (root / "llm_model_mapping.json").write_text(json.dumps({"opus": "x"}))
    assert load_model_mapping(workspace)["opus"] == "x"
