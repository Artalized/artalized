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

"""``gh`` in a sandboxed script node knows the repository behind the workspace origin (REQ-SECURITY-016)."""

import pytest

import tests._helpers as h
from artalized_pipeline.github_origin import github_repository
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.node_capabilities import NodeCapabilities
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available

ALIAS = "work.github.com"


@pytest.fixture(autouse=True)
def owner_ssh(tmp_path, monkeypatch):
    """An ``ssh`` whose configuration maps one alias to github.com and leaves every other host as it is."""
    script = tmp_path / "ssh"
    script.write_text(
        "#!/bin/sh\n"
        '[ "$1" = -G ] || { echo "only the configuration may be read" >&2; exit 255; }\n'
        'host="${3#*@}"\n'
        f'[ "$host" = "{ALIAS}" ] && host=github.com\n'
        'printf "user git\\nhostname %s\\nport 22\\n" "$host"\n'
    )
    script.chmod(0o755)
    monkeypatch.setenv("GIT_SSH_COMMAND", str(script))


@pytest.mark.parametrize(
    ("origin_url", "repository"),
    [
        (f"git@{ALIAS}:Owner/project.git", "Owner/project"),
        (f"ssh://git@{ALIAS}/Owner/project.git", "Owner/project"),
        ("git@github.com:Owner/project.name", "Owner/project.name"),
        ("ssh://git@ssh.github.com:443/Owner/project.git", "Owner/project"),
        ("https://github.com/Owner/project.git", "Owner/project"),
        ("https://user:secret@github.com/Owner/project", "Owner/project"),
        ("git@gitlab.com:Owner/project.git", None),
        ("https://gitlab.com/Owner/project.git", None),
        (f"git@{ALIAS}:group/subgroup/project.git", None),
        (f"git@{ALIAS}:Owner/project --web", None),
        ("/srv/git/project.git", None),
        ("file:///srv/git/project.git", None),
        ("git://github.com/Owner/project.git", None),
        ("", None),
    ],
)
def test_the_repository_is_named_only_for_an_origin_on_github(origin_url, repository):
    assert github_repository(origin_url) == repository


def test_an_ssh_that_cannot_print_its_configuration_names_no_repository(monkeypatch):
    monkeypatch.setenv("GIT_SSH_COMMAND", "false")
    assert github_repository(f"git@{ALIAS}:Owner/project.git") is None


@pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
class TestSandboxedNode:
    """What a node reads in ``GH_REPO`` when the run's workspace origin is an SSH host alias of github.com."""

    @pytest.fixture
    def run_node(self, tmp_path, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX", "enforced")
        programs = tmp_path / "programs"
        programs.mkdir()
        (programs / "gh").write_text("#!/bin/sh\nexit 0\n")
        (programs / "gh").chmod(0o755)
        monkeypatch.setenv("PATH", str(programs), prepend=":")
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("p", "main")
        run = identity_store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        identity_store.capture_run_origin(run["id"], f"git@{ALIAS}:Owner/project.git")

        def run_node(capabilities: NodeCapabilities) -> str:
            node = PipelineNode(
                id="node",
                type=NodeType.SCRIPT,
                script='echo "repository=${GH_REPO:-none}"',
                capabilities=capabilities,
            )
            return execute_script_node(
                node, workspace, run_id=run["id"], db_path=tmp_path / "identity.db"
            )

        return run_node

    @pytest.mark.parametrize("fetch_origin", [True, False])
    def test_a_node_with_gh_gets_the_repository(self, run_node, fetch_origin):
        output = run_node(NodeCapabilities(executables=("gh",), fetch_origin=fetch_origin))
        assert "repository=Owner/project" in output

    def test_a_node_without_gh_gets_none(self, run_node):
        assert "repository=none" in run_node(NodeCapabilities(executables=("git",)))
