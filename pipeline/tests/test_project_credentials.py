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

"""Per-project credentials.env: override, precedence, allowlist, permissions, git-ignore."""

import logging
import subprocess

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.node_capabilities import CapabilityPolicy, NodeCapabilities, convey
from artalized_pipeline.project_credentials import ProjectCredentialsError


@pytest.fixture
def project(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    external_root = tmp_path / "projects" / "demo-1234"
    external_root.mkdir(parents=True)
    bind_config_root(workspace, external_root)
    yield workspace, external_root / "credentials.env"
    unbind_config_root(workspace)


def _write(path, text, mode=0o600):
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def _convey(workspace):
    capabilities = NodeCapabilities(credentials=("GH_TOKEN",))
    server_environment = {"GH_TOKEN": "server"}
    return convey(capabilities, CapabilityPolicy(), server_environment, workspace_root=workspace)


def _workspace_file(workspace, text, ignored):
    """Make the workspace a git repository and write its .artalized/credentials.env."""
    subprocess.run(["git", "init", "-q", str(workspace)], check=True)
    if ignored:
        (workspace / ".gitignore").write_text(".artalized/credentials.env\n", encoding="utf-8")
    path = workspace / ".artalized" / "credentials.env"
    path.parent.mkdir()
    _write(path, text)


def test_file_value_overrides_server_environment(project):
    workspace, credentials_file = project
    _write(credentials_file, "# account for this project\n\nGH_TOKEN=project-token\n")

    assert _convey(workspace).credentials == {"GH_TOKEN": "project-token"}


def test_project_file_value_wins_without_consulting_the_host_login(project):
    workspace, credentials_file = project
    _write(credentials_file, "GH_TOKEN=project-token\n")

    def host_login():
        raise AssertionError("the host login must not be consulted")

    conveyed = convey(
        NodeCapabilities(credentials=("GH_TOKEN",)),
        CapabilityPolicy(),
        {},
        host_credentials={"GH_TOKEN": host_login},
        workspace_root=workspace,
    )

    assert conveyed.credentials == {"GH_TOKEN": "project-token"}


def test_non_allowlisted_key_is_ignored_with_warning_naming_only_the_key(project, caplog):
    workspace, credentials_file = project
    _write(credentials_file, "AWS_SECRET=very-secret\nGH_TOKEN=project-token\n")

    with caplog.at_level(logging.WARNING):
        conveyed = convey(
            NodeCapabilities(credentials=("GH_TOKEN",)),
            CapabilityPolicy(),
            {},
            workspace_root=workspace,
        )

    assert conveyed.credentials == {"GH_TOKEN": "project-token"}
    assert "AWS_SECRET" in caplog.text
    assert "very-secret" not in caplog.text


def test_loose_permissions_are_refused(project):
    workspace, credentials_file = project
    _write(credentials_file, "GH_TOKEN=project-token\n", mode=0o640)

    with pytest.raises(ProjectCredentialsError, match="chmod 600"):
        _convey(workspace)


def test_workspace_file_wins_over_external_file(project):
    workspace, external_file = project
    _write(external_file, "GH_TOKEN=external-token\nGITHUB_TOKEN=external-only\n")
    _workspace_file(workspace, "GH_TOKEN=workspace-token\n", ignored=True)
    capabilities = NodeCapabilities(credentials=("GH_TOKEN", "GITHUB_TOKEN"))

    conveyed = convey(capabilities, CapabilityPolicy(), {}, workspace_root=workspace)

    assert conveyed.credentials == {
        "GH_TOKEN": "workspace-token",
        "GITHUB_TOKEN": "external-only",
    }


def test_workspace_file_not_ignored_by_git_is_refused(project):
    workspace, _ = project
    _workspace_file(workspace, "GH_TOKEN=workspace-token\n", ignored=False)

    with pytest.raises(ProjectCredentialsError, match=".gitignore or .git/info/exclude"):
        _convey(workspace)
