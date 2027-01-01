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

"""``artalized run`` / ``ai`` first-use registration (REQ-CLI-029 AC-002, AC-003, AC-005)."""

import io
import os
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import run as run_command
from artalized_cli.commands.run import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.config import Config
from artalized_cli.project_config import load_project_config
from artalized_cli.project_registration import config_root_id
from artalized_cli.project_scope import ResolvedProject
from tests.fakes import FakeServerClient

_PROJECT_ID = "proj-first-use"
_RUN_ID = "run-first-use"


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
    path.mkdir(parents=True)
    _git(path, "init", "-q")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    (path / "README.md").write_text("hello\n", encoding="utf-8")
    _git(path, "add", "README.md")
    _git(path, "commit", "-q", "-m", "initial")
    return Path(_git(path, "rev-parse", "--show-toplevel").strip())


@pytest.fixture(autouse=True)
def _no_in_repo_project(monkeypatch: pytest.MonkeyPatch) -> None:
    """The cwd walk-up never finds a project here."""
    monkeypatch.setattr(run_command, "default_workspace_root", lambda: None)


def _client(
    workspace: Path,
    *,
    add_project: Callable[[dict], dict] | None = None,
    pack: str | None = "git-ops",
    pipeline: str = "git-commit",
) -> FakeServerClient:
    registered: list[dict] = []

    def _added(message: dict) -> dict:
        registered.append(
            {"id": _PROJECT_ID, "name": "my-repo", "workspace_path": message["workspace_path"]}
        )
        return {
            "type": "project_added",
            "id": _PROJECT_ID,
            "name": message["name"],
            "workspace_path": message["workspace_path"],
            "config_root": message["config_root"],
            "packs_installed": list(message["packs"]),
            "warnings": [],
            "pipeline_errors": [],
        }

    pipeline_config = (
        f"{pack}:pipelines/{pipeline}.yaml" if pack else f".artalized/pipelines/{pipeline}.yaml"
    )
    return FakeServerClient(
        {
            "add_project": add_project or _added,
            "list_projects": lambda _msg: {"type": "projects_list", "projects": list(registered)},
            "list_pipelines": lambda _msg: {
                "type": "pipelines_list",
                "pipelines": [
                    {
                        "id": "pid-1",
                        "name": pipeline,
                        "workspace_path": str(workspace),
                        "pipeline_config": pipeline_config,
                    }
                ],
            },
            "trigger_pipeline": lambda msg: {
                "type": "pipeline_triggered",
                "pipeline_id": msg["pipeline_id"],
                "run_id": _RUN_ID,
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
            "runs.get": lambda msg: {
                "type": "run",
                "run": {"id": msg.get("run_id"), "node_runs": []},
            },
        },
        pushed_events=[{"type": "run_state_changed", "run_id": _RUN_ID, "status": "completed"}],
    )


def _types(client: FakeServerClient) -> list[str]:
    return [request["type"] for request in client.sent_requests]


def _sent(client: FakeServerClient, message_type: str) -> dict:
    return next(r for r in client.sent_requests if r["type"] == message_type)


def _alias_loader(tmp_path: Path, aliases: dict[str, str]) -> Callable[[], object]:
    user_config = tmp_path / "user-config.toml"
    lines = ["[aliases]", *(f'{name} = "{target}"' for name, target in aliases.items())]
    user_config.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return lambda: load_project_config(Path.cwd(), user_config_path=user_config)


def _invoke(
    argv: list[str],
    client: FakeServerClient,
    tmp_path: Path,
    *,
    interactive: bool = False,
    answer: str = "",
    aliases: dict[str, str] | None = None,
    **seams: object,
) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    loader = _alias_loader(
        tmp_path, {"commit": "git-ops:git-commit"} if aliases is None else aliases
    )
    code = run_command.run(
        build_arg_parser().parse_args(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        project_config_loader=loader,
        home=tmp_path / "home",
        stdout=stdout,
        stderr=stderr,
        stdin_reader=lambda: answer,
        is_interactive=lambda: interactive,
        signal_installer=lambda _event: lambda: None,
        **seams,
    )
    return code, stdout.getvalue(), stderr.getvalue()


class TestParser:
    def test_register_flag_through_ai_and_run(self) -> None:
        parser = build_arg_parser()
        for argv in (["run", "--register", "commit"], ["run", "commit", "--register"]):
            assert parser.parse_args(argv).register is True
        assert parser.parse_args(["run", "commit"]).register is False

    def test_free_text_is_not_consumed_as_the_flag(self) -> None:
        args = build_arg_parser().parse_args(["run", "--register", "commit", "some", "wording"])

        assert args.register is True
        assert args.name == "commit"
        assert args.text == ["some", "wording"]

    def test_ai_entrypoint_prepends_run(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from artalized_cli import app

        seen: list[list[str]] = []
        monkeypatch.setattr(app, "main", lambda argv=None: seen.append(list(argv)) or 0)

        assert app.ai_main(["--register", "commit"]) == 0
        assert seen == [["run", "--register", "commit"]]


class TestFirstUseRegistration:
    def test_tty_accept_registers_installs_pack_then_triggers(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, stdout, stderr = _invoke(
            ["run", "commit"], client, tmp_path, interactive=True, answer="Y\n"
        )

        assert code == EXIT_OK
        assert str(repository) in stderr
        assert "git-ops" in stderr
        add_project = _sent(client, "add_project")
        assert add_project["packs"] == ["git-ops"]
        assert add_project["workspace_path"] == str(repository)
        assert add_project["config_root"] == str(
            tmp_path / "home" / ".artalized" / "projects" / config_root_id(repository)
        )
        assert _types(client).index("add_project") < _types(client).index("trigger_pipeline")
        assert "registered project my-repo" in stdout
        assert "git-ops:git-commit" in stdout

    @pytest.mark.parametrize("answer", ["n\n", "\n", "maybe\n"])
    def test_tty_decline_exits_no_project_without_registering(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answer: str
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, _stdout, stderr = _invoke(
            ["run", "commit"], client, tmp_path, interactive=True, answer=answer
        )

        assert code == EXIT_INPUT
        assert "error[no_project]" in stderr
        assert "not registered with Artalized" in stderr
        assert "answer y when asked" in stderr
        assert "--register" in stderr and "ai --register noop:test" in stderr
        assert _types(client) == ["list_projects"]

    def test_no_tty_without_flag_never_prompts_or_registers(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, _stdout, stderr = _invoke(["run", "commit"], client, tmp_path, interactive=False)

        assert code == EXIT_INPUT
        assert "error[no_project]" in stderr
        assert "not registered with Artalized" in stderr
        assert "no terminal to ask" in stderr
        assert "ai --register noop:test" in stderr
        assert "[y/N]" not in stderr
        assert _types(client) == ["list_projects"]

    def test_no_tty_with_register_flag_registers_without_prompt(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, _stdout, stderr = _invoke(
            ["run", "--register", "commit"], client, tmp_path, interactive=False
        )

        assert code == EXIT_OK
        assert "[y/N]" not in stderr
        assert _sent(client, "add_project")["packs"] == ["git-ops"]
        assert "trigger_pipeline" in _types(client)

    def test_user_alias_drives_the_pack_list(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, _stdout, _stderr = _invoke(
            ["run", "--register", "ship"],
            client,
            tmp_path,
            aliases={"ship": "git-ops:git-commit"},
        )

        assert code == EXIT_OK
        assert _sent(client, "add_project")["packs"] == ["git-ops"]

    def test_bare_pipeline_name_installs_no_pack(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository, pack=None, pipeline="development")

        code, _stdout, stderr = _invoke(
            ["run", "development"],
            client,
            tmp_path,
            interactive=True,
            answer="yes\n",
            aliases={},
        )

        assert code == EXIT_OK
        assert "no packs" in stderr
        assert _sent(client, "add_project")["packs"] == []

    @pytest.mark.parametrize("reference", ["review-changes", "artalized:review-changes"])
    def test_first_use_installs_the_included_pack_that_ships_the_name(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reference: str
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository, pack="artalized", pipeline="review-changes")

        code, _stdout, _stderr = _invoke(
            ["run", "--register", reference], client, tmp_path, aliases={}
        )

        assert code == EXIT_OK
        assert _sent(client, "add_project")["packs"] == ["artalized"]

    @pytest.mark.parametrize(
        ("pack", "pipeline"), [(None, "development"), ("artalized", "review-changes")]
    )
    def test_a_clone_that_holds_pipelines_is_registered_on_first_use(
        self,
        repository: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        pack: str | None,
        pipeline: str,
    ) -> None:
        pipelines = repository / ".artalized" / "pipelines"
        pipelines.mkdir(parents=True)
        (pipelines / "development.yaml").write_text("pipeline: {}\n", encoding="utf-8")
        monkeypatch.chdir(repository)
        client = _client(repository, pack=pack, pipeline=pipeline)
        listing = client._script["list_pipelines"]
        client._script["list_pipelines"] = lambda message: (
            listing(message)
            if "add_project" in _types(client)
            else {"type": "pipelines_list", "pipelines": []}
        )

        code, _stdout, stderr = _invoke(
            ["run", "--register", pipeline], client, tmp_path, aliases={}
        )

        assert code == EXIT_OK, stderr
        assert "trigger_pipeline" in _types(client)

    def test_malformed_reference_fails_before_prompting(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(repository)

        code, _stdout, stderr = _invoke(
            ["run", "a:b:c"], client, tmp_path, interactive=True, answer="y\n", aliases={}
        )

        assert code == EXIT_INPUT
        assert "[y/N]" not in stderr
        assert client.sent_requests == []

    def test_server_refusal_stops_before_the_trigger(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(
            repository,
            add_project=lambda _msg: {
                "type": "error",
                "code": "registration_refused",
                "message": "registration is closed",
            },
        )

        code, _stdout, stderr = _invoke(["run", "--register", "commit"], client, tmp_path)

        assert code == EXIT_OTHER_SERVER
        assert "error[registration_refused]" in stderr
        assert "registration failed:" in stderr
        assert "registration is closed" in stderr
        assert "trigger_pipeline" not in _types(client)

    def test_pack_install_failure_is_reported_and_stops_the_run(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(repository)
        client = _client(
            repository,
            add_project=lambda msg: {
                "type": "project_added",
                "name": "my-repo",
                "workspace_path": msg["workspace_path"],
                "config_root": msg["config_root"],
                "warnings": ["slow disk"],
                "pipeline_errors": [{"pipeline": "git-commit", "message": "bad yaml"}],
            },
        )

        code, _stdout, stderr = _invoke(["run", "--register", "commit"], client, tmp_path)

        assert code == EXIT_OTHER_SERVER
        assert "bad yaml" in stderr
        assert "slow disk" in stderr
        assert "error[pack_install_failed]: registration failed:" in stderr
        assert "install failed" in stderr or "pack pipeline failed to install" in stderr
        assert "trigger_pipeline" not in _types(client)


class TestOutsideGit:
    def test_outside_git_keeps_the_home_project_fallback(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        elsewhere = tmp_path / "plain"
        elsewhere.mkdir()
        monkeypatch.chdir(elsewhere)
        monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
        home_workspace = tmp_path / "home-workspace"
        client = _client(home_workspace)
        client.set_handler(
            "list_projects",
            lambda _msg: {
                "type": "projects_list",
                "projects": [
                    {
                        "id": "home-id",
                        "name": "home",
                        "workspace_path": str(home_workspace),
                        "home": True,
                    }
                ],
            },
        )

        code, stdout, stderr = _invoke(
            ["run", "commit"], client, tmp_path, interactive=True, answer="y\n"
        )

        assert code == EXIT_OK, stderr
        assert "home project" in stdout
        assert "[y/N]" not in stderr
        assert "add_project" not in _types(client)


class TestLinkedWorktree:
    def test_linked_worktree_of_a_registered_repository_does_not_prompt(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        outside = tmp_path / "outside" / "feature-wt"
        outside.parent.mkdir()
        _git(repository, "worktree", "add", "-q", "-b", "feature", str(outside))
        monkeypatch.chdir(outside)
        client = _client(repository)
        client.set_handler(
            "list_projects",
            lambda _msg: {
                "type": "projects_list",
                "projects": [
                    {
                        "id": _PROJECT_ID,
                        "name": "my-repo",
                        "workspace_path": str(repository),
                        "config_root": str(tmp_path / "config"),
                    }
                ],
            },
        )
        resolved: list[ResolvedProject] = []

        def _registered_config(project: ResolvedProject) -> object:
            resolved.append(project)
            return load_project_config(tmp_path, user_config_path=tmp_path / "user-config.toml")

        code, _stdout, stderr = _invoke(
            ["run", "commit"],
            client,
            tmp_path,
            interactive=True,
            answer="y\n",
            registered_config_loader=_registered_config,
        )

        assert code == EXIT_OK
        assert "[y/N]" not in stderr
        assert "add_project" not in _types(client)
        assert [project.config_root for project in resolved] == [tmp_path / "config"]
        trigger = _sent(client, "trigger_pipeline")
        assert trigger["invocation_context"]["worktree"] == os.path.realpath(outside)
        assert trigger["invocation_context"]["repo_root"] == os.path.realpath(repository)

    def test_linked_worktree_of_an_unregistered_repository_offers_registration(
        self, repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        outside = tmp_path / "outside" / "feature-wt"
        outside.parent.mkdir()
        _git(repository, "worktree", "add", "-q", "-b", "feature", str(outside))
        monkeypatch.chdir(outside)
        client = _client(repository)

        code, _stdout, stderr = _invoke(
            ["run", "commit"],
            client,
            tmp_path,
            interactive=True,
            answer="n\n",
        )

        assert code == EXIT_INPUT
        assert "[y/N]" in stderr
        assert _types(client) == ["list_projects"]
