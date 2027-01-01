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

"""REQ-SERVER-040 AC-002: ``artalized run`` falls back to the home project.

The fallback applies only outside every registered project and outside any git
repository. Inside a git repository the existing behavior is unchanged and the
home project is never used.
"""

import argparse
import io
import subprocess
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import run as run_command
from artalized_cli.commands.run import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient

HOME_PROJECT_ID = "proj-home"
HOME_WORKSPACE = "/home/operator/.artalized/home/workspace"
HOME_PIPELINE_ID = "pid-home-greet"
REPOSITORY_PROJECT_ID = "proj-repo"
REPOSITORY_WORKSPACE = "/work/repo"


def _projects(*, home_marked: bool = True) -> list[dict]:
    home_entry = {"id": HOME_PROJECT_ID, "name": "home", "workspace_path": HOME_WORKSPACE}
    if home_marked:
        home_entry["home"] = True
    return [
        home_entry,
        {
            "id": REPOSITORY_PROJECT_ID,
            "name": "repo",
            "workspace_path": REPOSITORY_WORKSPACE,
            "home": False,
        },
    ]


def _pipelines() -> list[dict]:
    return [
        {
            "id": HOME_PIPELINE_ID,
            "name": "greet",
            "workspace_path": HOME_WORKSPACE,
            "pipeline_config": ".artalized/pipelines/greet.yaml",
        },
        {
            "id": "pid-repo-greet",
            "name": "greet",
            "workspace_path": REPOSITORY_WORKSPACE,
            "pipeline_config": ".artalized/pipelines/greet.yaml",
        },
    ]


def _client(projects: list[dict], run_id: str = "run-1") -> FakeServerClient:
    return FakeServerClient(
        {
            "list_projects": lambda _msg: {"type": "projects_list", "projects": projects},
            "list_pipelines": lambda _msg: {"type": "pipelines_list", "pipelines": _pipelines()},
            "trigger_pipeline": lambda msg: {
                "type": "pipeline_triggered",
                "pipeline_id": msg["pipeline_id"],
                "run_id": run_id,
            },
            "pipeline.scan_inputs": lambda msg: {
                "type": "pipeline.scan_inputs",
                "pipeline_id": msg["pipeline_id"],
                "descriptors": [],
            },
            "runs.subscribe": lambda msg: {
                "type": "runs_subscribed",
                "scope": msg.get("scope"),
                "scope_id": msg.get("scope_id"),
            },
            "runs.unsubscribe": lambda msg: {
                "type": "runs_unsubscribed",
                "scope": msg.get("scope"),
                "scope_id": msg.get("scope_id"),
            },
            "runs.cancel": lambda msg: {"type": "runs_cancelled", "run_id": msg["run_id"]},
            "runs.get": lambda msg: {
                "type": "run",
                "run": {"id": msg.get("run_id"), "node_runs": []},
            },
        },
        pushed_events=[{"type": "run_state_changed", "run_id": run_id, "status": "completed"}],
    )


def _arguments(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _run(
    client: FakeServerClient, workspace_root: Path | None, argv: list[str] | None = None, **seams
) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    exit_code = run_command.run(
        _arguments(argv or ["run", "greet"]),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=workspace_root,
        stdout=stdout,
        stderr=stderr,
        **{"project_config_loader": lambda: ProjectConfig(aliases={}), **seams},
    )
    return exit_code, stdout.getvalue(), stderr.getvalue()


def _trigger_requests(client: FakeServerClient) -> list[dict]:
    return [request for request in client.sent_requests if request["type"] == "trigger_pipeline"]


@pytest.fixture
def outside_git(tmp_path, monkeypatch) -> Path:
    directory = tmp_path / "plain-directory"
    directory.mkdir()
    monkeypatch.chdir(directory)
    probe = subprocess.run(["git", "rev-parse", "--show-toplevel"], capture_output=True)
    assert probe.returncode != 0, "the temporary directory must be outside every git repository"
    return directory


@pytest.fixture
def inside_git(tmp_path, monkeypatch) -> Path:
    directory = tmp_path / "git-checkout"
    directory.mkdir()
    subprocess.run(["git", "init", "--quiet", str(directory)], check=True)
    monkeypatch.chdir(directory)
    return directory


def test_outside_projects_and_git_the_run_targets_the_home_project(outside_git):
    client = _client(_projects())

    exit_code, stdout, stderr = _run(client, None, ["run", "--detach", "greet"])

    assert exit_code == EXIT_OK, stderr
    assert "home project" in stdout
    assert HOME_WORKSPACE in stdout
    triggers = _trigger_requests(client)
    assert [trigger["pipeline_id"] for trigger in triggers] == [HOME_PIPELINE_ID]
    assert "invocation_context" not in triggers[0]


def test_home_fallback_resolves_a_user_alias_but_not_a_project_alias(outside_git):
    client = _client(_projects())
    loader = lambda: ProjectConfig(  # noqa: E731
        aliases={"hi": "does-not-exist"}, user_aliases={"hello": "greet"}
    )

    exit_code, stdout, stderr = _run(
        client, None, ["run", "--detach", "hello"], project_config_loader=loader
    )

    assert exit_code == EXIT_OK, stderr
    assert [t["pipeline_id"] for t in _trigger_requests(client)] == [HOME_PIPELINE_ID]
    assert "home project" in stdout


def test_home_fallback_ignores_a_project_alias_of_the_caller(outside_git):
    client = _client(_projects())
    loader = lambda: ProjectConfig(aliases={"hello": "greet"})  # noqa: E731

    exit_code, _stdout, _stderr = _run(
        client, None, ["run", "--detach", "hello"], project_config_loader=loader
    )

    assert exit_code != EXIT_OK
    assert _trigger_requests(client) == []


def test_walk_up_reaching_an_unregistered_directory_still_falls_back_to_home(outside_git, tmp_path):
    walked_up_root = tmp_path / "operator-home"
    (walked_up_root / ".artalized").mkdir(parents=True)
    client = _client(_projects())

    exit_code, stdout, stderr = _run(client, walked_up_root, ["run", "--detach", "greet"])

    assert exit_code == EXIT_OK, stderr
    assert [t["pipeline_id"] for t in _trigger_requests(client)] == [HOME_PIPELINE_ID]
    assert "home project" in stdout


def test_attached_home_run_cancels_through_the_home_project(outside_git):
    client = _client(_projects())

    def fire_cancellation(event):
        event.set()
        return lambda: None

    exit_code, _stdout, _stderr = _run(client, None, signal_installer=fire_cancellation)

    assert exit_code == EXIT_RUNTIME
    cancels = [request for request in client.sent_requests if request["type"] == "runs.cancel"]
    assert [cancel["project_id"] for cancel in cancels] == [HOME_PROJECT_ID]


def test_a_directory_owned_by_a_registered_project_is_not_a_fallback(outside_git, monkeypatch):
    client = _client(_projects())
    monkeypatch.setattr(
        run_command,
        "gather_invocation_context",
        lambda: {
            "cwd": REPOSITORY_WORKSPACE,
            "branch": None,
            "worktree": None,
            "repo_root": None,
        },
    )

    exit_code, stdout, stderr = _run(
        client, Path(REPOSITORY_WORKSPACE), ["run", "--detach", "greet"]
    )

    assert exit_code == EXIT_OK, stderr
    assert "home project" not in stdout
    triggers = _trigger_requests(client)
    assert [trigger["pipeline_id"] for trigger in triggers] == ["pid-repo-greet"]
    assert triggers[0]["invocation_context"]["cwd"] == REPOSITORY_WORKSPACE


def test_a_server_that_marks_no_home_project_keeps_the_no_project_error(outside_git):
    client = _client(_projects(home_marked=False))

    exit_code, _stdout, stderr = _run(client, None, ["run", "--detach", "greet"])

    assert exit_code == EXIT_INPUT
    assert "error[no_project]" in stderr
    assert _trigger_requests(client) == []


def test_inside_a_git_repository_without_a_project_the_run_only_asks_for_projects(inside_git):
    client = _client(_projects())

    exit_code, _stdout, stderr = _run(client, None)

    assert exit_code == EXIT_INPUT
    assert "error[no_project]" in stderr
    assert [r["type"] for r in client.sent_requests] == ["list_projects"]


def test_inside_a_git_repository_the_home_project_is_never_used(inside_git, tmp_path):
    unregistered_root = tmp_path / "git-checkout"
    client = _client(_projects())

    exit_code, stdout, stderr = _run(client, unregistered_root, ["run", "--detach", "greet"])

    assert exit_code == EXIT_INPUT
    assert "pipeline_not_found" in stderr
    assert "home project" not in stdout
    assert _trigger_requests(client) == []
