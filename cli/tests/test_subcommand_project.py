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

"""Coverage for ``artalized project add``, ``project root`` and ``project list``."""

import argparse
import io
import json
import subprocess
from pathlib import Path

import pytest

from artalized_cli import app
from artalized_cli.app import build_arg_parser
from artalized_cli.client import NotConnectedError, ServerClient
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands import project as project_command
from artalized_cli.config import Config, NoServerEndpointResolvedError, load_config
from artalized_cli.invocation_context import main_checkout_root
from artalized_cli.project_config import ProjectConfigError, load_project_config
from artalized_cli.project_registration import config_root_id
from tests.fakes import FakeServerClient, RequestFailingClient


def _git(repository: Path, *arguments: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repository), *arguments],
        capture_output=True,
        text=True,
        check=True,
    )
    return completed.stdout


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    path = tmp_path / "work" / "my-repo"
    (path / "sub").mkdir(parents=True)
    _git(path, "init", "-q")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    (path / "README.md").write_text("hello\n", encoding="utf-8")
    _git(path, "add", "README.md")
    _git(path, "commit", "-q", "-m", "initial")
    return path


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _added(message: dict) -> dict:
    return {
        "type": "project_added",
        "name": message["name"],
        "workspace_path": message["workspace_path"],
        "config_root": message["config_root"],
    }


def _invoke(argv: list[str], client: FakeServerClient, home: Path) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = project_command.run(
        _parse(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        home=home,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _repository_facts(repository: Path) -> tuple[str, str, str]:
    exclude = (repository / ".git" / "info" / "exclude").read_text(encoding="utf-8")
    return (
        _git(repository, "status", "--porcelain"),
        exclude,
        _git(repository, "config", "--local", "--list"),
    )


class TestProjectAdd:
    def test_registers_toplevel_from_a_subdirectory(self, repository: Path, tmp_path: Path) -> None:
        home = tmp_path / "home"
        client = FakeServerClient({"add_project": _added})

        code, stdout, _stderr = _invoke(["project", "add", str(repository / "sub")], client, home)

        assert code == EXIT_OK
        assert len(client.sent_requests) == 1
        sent = client.sent_requests[0]
        toplevel = Path(_git(repository, "rev-parse", "--show-toplevel").strip())
        assert sent["type"] == "add_project"
        assert sent["workspace_path"] == str(toplevel)
        assert sent["config_root"] == str(
            home / ".artalized" / "projects" / config_root_id(toplevel)
        )
        assert sent["packs"] == []
        assert "my-repo" in stdout
        assert str(toplevel) in stdout
        assert sent["config_root"] in stdout

    def test_defaults_to_the_current_directory(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository / "sub")
        client = FakeServerClient({"add_project": _added})

        code, _stdout, _stderr = _invoke(["project", "add"], client, tmp_path / "home")

        assert code == EXIT_OK
        assert client.sent_requests[0]["workspace_path"] == str(repository.resolve())

    def test_repository_is_untouched(self, repository: Path, tmp_path: Path) -> None:
        before = _repository_facts(repository)
        client = FakeServerClient({"add_project": _added})

        code, _stdout, _stderr = _invoke(
            ["project", "add", str(repository)], client, tmp_path / "home"
        )

        assert code == EXIT_OK
        assert _repository_facts(repository) == before
        assert before[0] == ""

    def test_non_repository_exits_nonzero_without_a_request(self, tmp_path: Path) -> None:
        plain = tmp_path / "not-a-repo"
        plain.mkdir()
        client = FakeServerClient({"add_project": _added})

        code, _stdout, stderr = _invoke(["project", "add", str(plain)], client, tmp_path / "h")

        assert code == EXIT_INPUT
        assert "error[not_a_git_repository]" in stderr
        assert str(plain) in stderr
        assert client.sent_requests == []

    def test_server_refusal_exits_with_other_server(self, repository: Path, tmp_path: Path) -> None:
        refusal = {"type": "error", "code": "not_authorized", "message": "owner only"}
        client = FakeServerClient({"add_project": lambda _message: refusal})

        code, _stdout, stderr = _invoke(
            ["project", "add", str(repository)], client, tmp_path / "home"
        )

        assert code == EXIT_OTHER_SERVER
        assert "error[not_authorized]: owner only" in stderr

    def test_dropped_socket_is_reported_not_raised(self, repository: Path, tmp_path: Path) -> None:
        client = RequestFailingClient(
            {}, failing_type="add_project", error=NotConnectedError("socket closed")
        )

        code, _stdout, stderr = _invoke(
            ["project", "add", str(repository)], client, tmp_path / "home"
        )

        assert code == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in stderr

    def test_project_is_a_reserved_alias(self, tmp_path: Path) -> None:
        config_dir = tmp_path / ".artalized"
        config_dir.mkdir()
        (config_dir / "config.json").write_text(
            '{"aliases": {"project": "team.git.commit"}}', encoding="utf-8"
        )

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "reserved_alias"


def _registry(*registrations: tuple[Path, Path | None]) -> FakeServerClient:
    projects = []
    for index, (workspace, config_root) in enumerate(registrations):
        record = {"id": f"p{index}", "workspace_path": str(workspace)}
        if config_root is not None:
            record["config_root"] = str(config_root)
        projects.append(record)
    return FakeServerClient(
        {"list_projects": lambda _message: {"type": "projects_list", "projects": projects}}
    )


def _linked_worktree(repository: Path, location: Path) -> Path:
    (repository / ".artalized").mkdir(exist_ok=True)
    (repository / ".artalized" / "config.json").write_text("{}", encoding="utf-8")
    _git(repository, "add", ".artalized")
    _git(repository, "commit", "-q", "-m", "track config")
    _git(repository, "worktree", "add", "-q", str(location))
    assert (location / ".artalized" / "config.json").is_file()
    return location


def test_main_checkout_root_maps_a_linked_worktree_to_its_repository(
    repository: Path, tmp_path: Path
) -> None:
    worktree = _linked_worktree(repository, tmp_path / "elsewhere" / "wt")

    assert main_checkout_root(repository / "sub") == str(repository.resolve())
    assert main_checkout_root(worktree) == str(repository.resolve())
    assert main_checkout_root(tmp_path) is None


class TestProjectRoot:
    def test_external_root_is_printed_alone(self, repository: Path, tmp_path: Path) -> None:
        external = tmp_path / "ext-root"
        client = _registry((repository.resolve(), external))

        code, stdout, stderr = _invoke(
            ["project", "root", str(repository / "sub")], client, tmp_path / "home"
        )

        assert (code, stdout, stderr) == (EXIT_OK, f"{external}\n", "")

    @pytest.mark.parametrize("explicit", [True, False])
    def test_in_repo_root_is_printed(
        self, repository: Path, tmp_path: Path, explicit: bool
    ) -> None:
        in_repo = repository.resolve() / ".artalized"
        in_repo.mkdir()
        client = _registry((repository.resolve(), in_repo if explicit else None))

        code, stdout, stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert (code, stdout, stderr) == (EXIT_OK, f"{in_repo}\n", "")

    def test_current_directory_is_the_default(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository / "sub")
        external = tmp_path / "ext-root"
        client = _registry((repository.resolve(), external))

        code, stdout, _stderr = _invoke(["project", "root"], client, tmp_path / "home")

        assert (code, stdout) == (EXIT_OK, f"{external}\n")

    @pytest.mark.parametrize("other", [False, True])
    def test_unregistered_repository_is_refused_despite_in_repo_config(
        self, repository: Path, tmp_path: Path, other: bool
    ) -> None:
        (repository / ".artalized").mkdir()
        client = _registry(*([(tmp_path / "unrelated", None)] if other else []))

        code, stdout, stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert (code, stdout) == (EXIT_INPUT, "")
        assert "error[no_project]" in stderr

    def test_non_git_path_is_refused_without_a_request(self, tmp_path: Path) -> None:
        plain = tmp_path / "plain"
        plain.mkdir()
        client = _registry()

        code, stdout, stderr = _invoke(["project", "root", str(plain)], client, tmp_path / "h")

        assert (code, stdout) == (EXIT_INPUT, "")
        assert "error[not_a_git_repository]" in stderr
        assert client.sent_requests == []

    def test_unreachable_server_is_reported(self, repository: Path, tmp_path: Path) -> None:
        client = ServerClient(url="ws://127.0.0.1:65534")

        code, stdout, stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert (code, stdout) == (EXIT_RUNTIME, "")
        assert "error[connection_failed]" in stderr

    def test_refused_project_list_is_not_reported_as_no_project(
        self, repository: Path, tmp_path: Path
    ) -> None:
        refusal = {"type": "error", "code": "not_authorized", "message": "owner only"}
        client = FakeServerClient({"list_projects": lambda _message: refusal})

        code, stdout, stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert (code, stdout) == (EXIT_OTHER_SERVER, "")
        assert "error[list_failed]" in stderr

    @pytest.mark.parametrize("placement", ["inside", "outside"])
    @pytest.mark.parametrize("root_kind", ["external", "in_repo"])
    def test_worktree_resolves_to_the_repository_root(
        self,
        repository: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        placement: str,
        root_kind: str,
    ) -> None:
        location = (
            repository / ".worktrees" / "wt"
            if placement == "inside"
            else tmp_path / "elsewhere" / "wt"
        )
        worktree = _linked_worktree(repository, location)
        external = tmp_path / "ext-root"
        client = _registry((repository.resolve(), external if root_kind == "external" else None))
        monkeypatch.chdir(tmp_path)

        code, stdout, _stderr = _invoke(
            ["project", "root", str(worktree)], client, tmp_path / "home"
        )

        expected = external if root_kind == "external" else repository.resolve() / ".artalized"
        assert (code, stdout) == (EXIT_OK, f"{expected}\n")

    def test_config_directory_above_the_workspace_is_ignored(
        self, repository: Path, tmp_path: Path
    ) -> None:
        (repository.parent / ".artalized").mkdir()
        client = _registry((repository.resolve(), None))

        code, stdout, _stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert (code, stdout) == (EXIT_OK, f"{repository.resolve() / '.artalized'}\n")

    @pytest.mark.parametrize(("in_repo", "source"), [(False, "registration"), (True, "walk-up")])
    def test_json_shape_and_source(
        self, repository: Path, tmp_path: Path, in_repo: bool, source: str
    ) -> None:
        workspace = repository.resolve()
        root = workspace / ".artalized" if in_repo else tmp_path / "ext-root"
        if in_repo:
            root.mkdir()
        client = _registry((workspace, root))

        code, stdout, _stderr = _invoke(
            ["project", "root", "--json", str(repository)], client, tmp_path / "home"
        )

        assert code == EXIT_OK
        assert stdout.count("\n") == 1
        assert json.loads(stdout) == {
            "config_root": str(root),
            "workspace": str(workspace),
            "source": source,
        }

    @pytest.mark.parametrize(
        ("in_repository", "exit_code", "error"),
        [
            (True, EXIT_RUNTIME, "error[connection_failed]"),
            (False, EXIT_INPUT, "error[not_a_git_repository]"),
        ],
    )
    def test_unreachable_server_without_an_endpoint(
        self,
        repository: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        in_repository: bool,
        exit_code: int,
        error: str,
    ) -> None:
        def _unresolved(**_options: object) -> Config:
            raise NoServerEndpointResolvedError(str(tmp_path))

        monkeypatch.setattr(app, "load_config", _unresolved)

        code = app.main(["project", "root", str(repository if in_repository else tmp_path)])

        captured = capsys.readouterr()
        assert (code, captured.out) == (exit_code, "")
        assert error in captured.err

    def test_command_is_read_only(self, repository: Path, tmp_path: Path) -> None:
        external = tmp_path / "ext-root"
        external.mkdir()
        before = _repository_facts(repository)
        client = _registry((repository.resolve(), external))

        code, _stdout, _stderr = _invoke(
            ["project", "root", str(repository)], client, tmp_path / "home"
        )

        assert code == EXIT_OK
        assert _repository_facts(repository) == before
        assert list(external.iterdir()) == []
        assert [sent["type"] for sent in client.sent_requests] == ["list_projects"]


class TestProjectList:
    @pytest.fixture(autouse=True)
    def _outside_any_repository(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.chdir(tmp_path)

    @staticmethod
    def _client() -> FakeServerClient:
        projects = [
            {
                "id": "id-2",
                "name": "web",
                "workspace_path": "/src/web",
                "config_root": "/roots/web",
                "status": "active",
            },
            {"id": "id-10", "name": "api", "workspace_path": "/src/api"},
        ]
        return FakeServerClient(
            {"list_projects": lambda _message: {"type": "projects_list", "projects": projects}}
        )

    def test_table_lists_every_project_in_server_order(self, tmp_path: Path) -> None:
        code, stdout, stderr = _invoke(["project", "list"], self._client(), tmp_path / "home")

        assert (code, stderr) == (EXIT_OK, "")
        assert [line.split() for line in stdout.splitlines()] == [
            ["name", "id", "workspace"],
            ["----", "-----", "---------"],
            ["web", "id-2", "/src/web"],
            ["api", "id-10", "/src/api"],
        ]

    def test_json_is_one_array_with_exactly_the_documented_keys(self, tmp_path: Path) -> None:
        code, stdout, stderr = _invoke(
            ["project", "list", "--json"], self._client(), tmp_path / "home"
        )

        assert (code, stderr) == (EXIT_OK, "")
        assert json.loads(stdout) == [
            {"id": "id-2", "name": "web", "workspace": "/src/web"},
            {"id": "id-10", "name": "api", "workspace": "/src/api"},
        ]

    @pytest.mark.parametrize(
        ("flags", "expected"), [([], "no projects registered\n"), (["--json"], "[]\n")]
    )
    def test_empty_list_is_a_success(self, tmp_path: Path, flags: list[str], expected: str) -> None:
        code, stdout, stderr = _invoke(["project", "list", *flags], _registry(), tmp_path / "home")

        assert (code, stdout, stderr) == (EXIT_OK, expected, "")

    def test_unreachable_server_is_reported(self, tmp_path: Path) -> None:
        client = ServerClient(url="ws://127.0.0.1:65534")

        code, stdout, stderr = _invoke(["project", "list"], client, tmp_path / "home")

        assert (code, stdout) == (EXIT_RUNTIME, "")
        assert "error[connection_failed]" in stderr

    def test_missing_endpoint_is_reported_as_unreachable(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        def _unresolved(**_options: object) -> Config:
            raise NoServerEndpointResolvedError(str(tmp_path))

        monkeypatch.setattr(app, "load_config", _unresolved)

        code = app.main(["project", "list"])

        captured = capsys.readouterr()
        assert (code, captured.out) == (EXIT_RUNTIME, "")
        assert "error[connection_failed]" in captured.err

    def test_refused_request_is_reported(self, tmp_path: Path) -> None:
        refusal = {"type": "error", "code": "not_authorized", "message": "owner only"}
        client = FakeServerClient({"list_projects": lambda _message: refusal})

        code, stdout, stderr = _invoke(["project", "list"], client, tmp_path / "home")

        assert (code, stdout) == (EXIT_OTHER_SERVER, "")
        assert "error[list_failed]" in stderr

    def test_invalid_configuration_keeps_its_own_error(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://artalized.example.com:8765"\n')
        monkeypatch.setattr(
            app, "load_config", lambda **options: load_config(config_file, **options)
        )

        code = app.main(["project", "list"])

        captured = capsys.readouterr()
        assert (code, captured.out) == (EXIT_INPUT, "")
        assert "error[non_localhost_address]" in captured.err


@pytest.mark.parametrize("action", ["root", "list"])
@pytest.mark.parametrize(
    ("failure", "error"),
    [
        (NotConnectedError("socket closed"), "error[connection_lost]"),
        (TimeoutError(), "error[server_timeout]"),
    ],
)
def test_unanswered_project_list_is_reported(
    repository: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    failure: Exception,
    error: str,
) -> None:
    monkeypatch.chdir(repository if action == "root" else tmp_path)
    client = RequestFailingClient({}, failing_type="list_projects", error=failure)

    code, stdout, stderr = _invoke(["project", action], client, tmp_path / "home")

    assert (code, stdout) == (EXIT_OTHER_SERVER, "")
    assert error in stderr


class TestProjectPipelines:
    @staticmethod
    def _client(repository: Path, pipelines_reply: dict) -> FakeServerClient:
        projects = [{"id": "p0", "workspace_path": str(repository.resolve())}]
        return FakeServerClient(
            {
                "list_projects": lambda _message: {"type": "projects_list", "projects": projects},
                "list_pipelines": lambda _message: pipelines_reply,
            }
        )

    def test_json_prints_name_config_status_and_registration_as_sent(
        self, repository: Path, tmp_path: Path
    ) -> None:
        ready = {"state": "ready", "message": None}
        unresolved = {"state": "unresolved", "message": "pipeline p2 cannot be run"}
        reply = {
            "type": "pipelines_list",
            "pipelines": [
                {
                    "id": "p1",
                    "name": "lifecycle",
                    "pipeline_config": "pack:pipelines/lifecycle.yaml",
                    "status": "failed",
                    "registration": ready,
                },
                {
                    "id": "p2",
                    "name": "gone",
                    "pipeline_config": "gone.yaml",
                    "status": "registered",
                    "registration": unresolved,
                },
            ],
        }
        client = self._client(repository, reply)

        code, stdout, stderr = _invoke(
            ["project", "pipelines", str(repository), "--json"], client, tmp_path / "home"
        )

        assert (code, stderr) == (EXIT_OK, "")
        assert json.loads(stdout) == [
            {
                "name": "lifecycle",
                "pipeline_config": "pack:pipelines/lifecycle.yaml",
                "status": "failed",
                "registration": ready,
            },
            {
                "name": "gone",
                "pipeline_config": "gone.yaml",
                "status": "registered",
                "registration": unresolved,
            },
        ]
        assert client.sent_requests[-1] == {"type": "list_pipelines", "project_id": "p0"}

    def test_refusal_exits_non_zero_with_the_server_error_code(
        self, repository: Path, tmp_path: Path
    ) -> None:
        reply = {"type": "error", "code": "not_authorized", "message": "not visible"}

        code, stdout, stderr = _invoke(
            ["project", "pipelines", str(repository)],
            self._client(repository, reply),
            tmp_path / "home",
        )

        assert (code, stdout) == (EXIT_OTHER_SERVER, "")
        assert "error[not_authorized]" in stderr
