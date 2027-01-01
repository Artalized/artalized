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

"""Coverage for the shared registration helper (REQ-CLI-029 AC-001)."""

import asyncio
from pathlib import Path

import pytest

from artalized_cli.project_registration import (
    ProjectRegistrationError,
    config_root_id,
    default_config_root,
    register_project,
    resolve_git_toplevel,
)
from tests.fakes import FakeServerClient


def _added(message: dict) -> dict:
    return {
        "type": "project_added",
        "name": message["name"],
        "workspace_path": message["workspace_path"],
        "config_root": message["config_root"],
    }


class TestConfigRootId:
    def test_stable_for_one_path(self, tmp_path: Path) -> None:
        repository = tmp_path / "My Repo"
        repository.mkdir()

        assert config_root_id(repository) == config_root_id(repository)

    def test_differs_for_same_basename(self, tmp_path: Path) -> None:
        first = tmp_path / "one" / "repo"
        second = tmp_path / "two" / "repo"
        first.mkdir(parents=True)
        second.mkdir(parents=True)

        assert config_root_id(first) != config_root_id(second)
        assert config_root_id(first).startswith("repo-")

    def test_slug_collapses_symbols_and_falls_back(self, tmp_path: Path) -> None:
        odd = tmp_path / "My__Repo.v2!"
        odd.mkdir()
        symbols = tmp_path / "---"
        symbols.mkdir()

        assert config_root_id(odd).startswith("my-repo-v2-")
        assert config_root_id(symbols).startswith("repo-")

    def test_default_config_root_lives_under_the_given_home(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        home = tmp_path / "home"

        root = default_config_root(repository, home)

        assert root == home / ".artalized" / "projects" / config_root_id(repository)


class TestResolveGitToplevel:
    def test_missing_path_names_the_path(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing"

        with pytest.raises(ProjectRegistrationError) as exc_info:
            resolve_git_toplevel(missing)

        assert exc_info.value.code == "not_a_git_repository"
        assert str(missing) in str(exc_info.value)

    def test_directory_outside_a_repository_is_rejected(self, tmp_path: Path) -> None:
        plain = tmp_path / "plain"
        plain.mkdir()

        with pytest.raises(ProjectRegistrationError) as exc_info:
            resolve_git_toplevel(plain)

        assert exc_info.value.code == "not_a_git_repository"


class TestRegisterProject:
    def test_sends_add_project_with_external_config_root(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        client = FakeServerClient({"add_project": _added})

        reply = asyncio.run(
            register_project(client, repository, packs=["noop"], home=tmp_path / "home")
        )

        assert len(client.sent_requests) == 1
        sent = client.sent_requests[0]
        assert sent["type"] == "add_project"
        assert sent["name"] == "repo"
        assert sent["workspace_path"] == str(repository)
        assert sent["config_root"] == str(default_config_root(repository, tmp_path / "home"))
        assert sent["packs"] == ["noop"]
        assert "ignore_mode" not in sent
        assert reply["type"] == "project_added"

    def test_name_collision_retries_once_with_the_config_root_id(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        replies = iter(
            [
                {"type": "error", "message": "Project name already exists", "field": "name"},
                None,
            ]
        )

        def respond(message: dict) -> dict:
            error = next(replies)
            return error if error is not None else _added(message)

        client = FakeServerClient({"add_project": respond})

        reply = asyncio.run(register_project(client, repository, packs=[], home=tmp_path / "h"))

        names = [request["name"] for request in client.sent_requests]
        assert names == ["repo", config_root_id(repository)]
        assert reply["name"] == config_root_id(repository)

    def test_second_collision_is_not_retried_again(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        collision = {"type": "error", "message": "name taken", "field": "name"}
        client = FakeServerClient({"add_project": lambda _message: collision})

        with pytest.raises(ProjectRegistrationError):
            asyncio.run(register_project(client, repository, packs=[], home=tmp_path / "h"))

        assert len(client.sent_requests) == 2

    def test_other_refusal_carries_the_server_code(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        refusal = {"type": "error", "code": "not_authorized", "message": "owner only"}
        client = FakeServerClient({"add_project": lambda _message: refusal})

        with pytest.raises(ProjectRegistrationError) as exc_info:
            asyncio.run(register_project(client, repository, packs=[], home=tmp_path / "h"))

        assert exc_info.value.code == "not_authorized"
        assert len(client.sent_requests) == 1

    def test_codeless_refusal_falls_back_to_registration_failed(self, tmp_path: Path) -> None:
        repository = tmp_path / "repo"
        repository.mkdir()
        client = FakeServerClient(
            {"add_project": lambda _message: {"type": "error", "message": "boom"}}
        )

        with pytest.raises(ProjectRegistrationError) as exc_info:
            asyncio.run(register_project(client, repository, packs=[], home=tmp_path / "h"))

        assert exc_info.value.code == "registration_failed"
