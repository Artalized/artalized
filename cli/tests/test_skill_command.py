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

"""Coverage for `artalized skill generate`, the doctor fingerprint check and stale-skill launches (REQ-CLI-032)."""

import argparse
import asyncio
import hashlib
import io
import json
import subprocess
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ConnectionStatus
from artalized_cli.commands import EXIT_INPUT, EXIT_OK
from artalized_cli.commands import run as run_command
from artalized_cli.commands import skill as skill_command
from artalized_cli.commands.doctor import _check_agent_skill
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig
from artalized_pipeline.agent_skill import (
    catalog_from_pipelines,
    fingerprint_in_skill,
    render_supervision_skill,
    skill_path,
    supervision_skill_path,
    write_supervision_skill,
)
from tests.fakes import FakeServerClient


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    path = (tmp_path / "work" / "my-repo").resolve()
    path.mkdir(parents=True)
    subprocess.run(["git", "-C", str(path), "init", "-q"], check=True)
    return path


def _entry(repository: Path, name: str, **overrides: object) -> dict:
    entry: dict = {
        "id": f"id-{name}",
        "name": name,
        "workspace_path": str(repository),
        "pipeline_config": f"reference:pipelines/{name}.yaml",
        "user_invocable": True,
        "description": f"Purpose of {name}.",
        "keywords": [f"{name} keyword"],
        "inputs": [{"name": "note", "required": False}],
        "can_stop_at_gate": True,
    }
    entry.update(overrides)
    return entry


def _client(pipelines: list[dict]) -> FakeServerClient:
    def respond(message: dict) -> dict:
        name = message.get("name")
        return {
            "type": "pipelines_list",
            "pipelines": [p for p in pipelines if name is None or p["name"] == name],
        }

    return FakeServerClient({"list_pipelines": respond})


def _generate(repository: Path, client: FakeServerClient) -> tuple[int, str, str]:
    args = build_arg_parser().parse_args(["skill", "generate", str(repository)])
    stdout, stderr = io.StringIO(), io.StringIO()
    code = skill_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _supervisor(repository: Path) -> dict:
    return _entry(
        repository,
        "pipeline-supervisor",
        pipeline_config="artalized:pipelines/pipeline-supervisor.yaml",
    )


class TestGenerateWritesRunsContinue:
    def test_the_written_skill_carries_the_continue_command(self, repository: Path) -> None:
        _generate(repository, _client([_entry(repository, "alpha")]))

        text = skill_path(repository).read_text()

        assert "artalized runs continue <run-id>" in text
        assert "--accept-workspace-changes" in text


class TestGenerateSupervisionSkill:
    """REQ-CLI-035: the supervision skill is written beside the launch skill."""

    def test_both_files_are_written_and_the_output_names_both_paths(self, repository: Path) -> None:
        client = _client([_entry(repository, "alpha"), _supervisor(repository)])

        code, out, _err = _generate(repository, client)

        assert code == EXIT_OK
        assert skill_path(repository).is_file()
        assert supervision_skill_path(repository).is_file()
        assert str(skill_path(repository)) in out and str(supervision_skill_path(repository)) in out
        assert "artalized:pipeline-supervisor" in supervision_skill_path(repository).read_text()

    def test_only_the_launch_skill_is_written_without_the_supervision_pipeline(
        self, repository: Path
    ) -> None:
        _generate(repository, _client([_entry(repository, "alpha")]))

        assert skill_path(repository).is_file()
        assert not supervision_skill_path(repository).exists()

    def test_a_generated_supervision_skill_is_removed_when_its_pipeline_leaves(
        self, repository: Path
    ) -> None:
        _generate(repository, _client([_entry(repository, "alpha"), _supervisor(repository)]))

        _generate(repository, _client([_entry(repository, "alpha")]))

        assert not supervision_skill_path(repository).exists()


class TestGenerate:
    def test_writes_one_skill_file_from_the_public_listing(self, repository: Path) -> None:
        client = _client(
            [_entry(repository, "alpha"), _entry(repository, "hidden", user_invocable=False)]
        )

        code, out, _err = _generate(repository, client)

        assert code == EXIT_OK
        text = skill_path(repository).read_text()
        assert "- `reference:alpha` - Purpose of alpha." in text
        assert "reference:hidden" not in text
        assert str(skill_path(repository)) in out
        assert [request["type"] for request in client.sent_requests] == ["list_pipelines"]
        assert client.sent_requests[0]["catalog"] is True
        skill_files = [p for p in repository.rglob("*") if p.is_file() and ".git" not in p.parts]
        assert skill_files == [skill_path(repository)]

    def test_an_unchanged_catalog_regenerates_a_byte_identical_file(self, repository: Path) -> None:
        pipelines = [_entry(repository, "alpha"), _entry(repository, "beta")]
        _generate(repository, _client(pipelines))
        first = skill_path(repository).read_bytes()

        _generate(repository, _client(list(reversed(pipelines))))

        assert skill_path(repository).read_bytes() == first

    def test_another_projects_pipelines_are_not_listed(
        self, repository: Path, tmp_path: Path
    ) -> None:
        other = _entry(repository, "foreign", workspace_path=str(tmp_path / "other"))

        _generate(repository, _client([_entry(repository, "alpha"), other]))

        assert "foreign" not in skill_path(repository).read_text()

    def test_an_unregistered_repository_is_refused(self, repository: Path, tmp_path: Path) -> None:
        code, _out, err = _generate(
            repository, _client([_entry(repository, "x", workspace_path="/elsewhere")])
        )

        assert code == EXIT_INPUT
        assert "error[no_project]" in err
        assert not skill_path(repository).exists()

    def test_a_path_outside_git_is_refused_before_any_connection(self, tmp_path: Path) -> None:
        plain = tmp_path / "plain"
        plain.mkdir()
        client = _client([])

        code, _out, err = _generate(plain, client)

        assert code == EXIT_INPUT
        assert "not_a_git_repository" in err
        assert client.sent_requests == []


class _Reachable(FakeServerClient):
    status = ConnectionStatus.CONNECTED


class TestDoctorFingerprintCheck:
    def _check(self, repository: Path, pipelines: list[dict]):
        client = _Reachable(
            {"list_pipelines": lambda _m: {"type": "pipelines_list", "pipelines": pipelines}}
        )
        return asyncio.run(_check_agent_skill(client, repository))

    def test_passes_when_the_fingerprint_matches_the_live_catalog(self, repository: Path) -> None:
        pipelines = [_entry(repository, "alpha")]
        _generate(repository, _client(pipelines))

        result = self._check(repository, pipelines)

        assert result.passed is True
        assert "matches" in result.detail

    def test_fails_when_the_catalog_changed_without_regeneration(self, repository: Path) -> None:
        _generate(repository, _client([_entry(repository, "alpha")]))

        result = self._check(repository, [_entry(repository, "alpha"), _entry(repository, "added")])

        assert result.passed is False
        assert "artalized skill generate" in result.detail
        assert "stale" in result.detail

    def test_a_current_supervision_skill_passes_beside_the_launch_skill(
        self, repository: Path
    ) -> None:
        pipelines = [_entry(repository, "alpha"), _supervisor(repository)]
        _generate(repository, _client(pipelines))

        assert self._check(repository, pipelines).passed is True

    def test_fails_when_the_supervision_skill_fingerprint_differs(self, repository: Path) -> None:
        pipelines = [_entry(repository, "alpha"), _supervisor(repository)]
        _generate(repository, _client(pipelines))
        destination = supervision_skill_path(repository)
        text = destination.read_text()
        destination.write_text(text.replace(fingerprint_in_skill(text) or "", "0" * 64))

        result = self._check(repository, pipelines)

        assert result.passed is False
        assert "Supervision skill" in result.detail and "stale" in result.detail

    def test_fails_when_the_supervision_skill_outlives_its_pipeline(self, repository: Path) -> None:
        alpha_only = [_entry(repository, "alpha")]
        _generate(repository, _client([*alpha_only, _supervisor(repository)]))
        _generate(repository, _client(alpha_only))
        # `skill generate` removes the file with its pipeline; put it back as a stale leftover.
        leftover = render_supervision_skill(catalog_from_pipelines([_supervisor(repository)]))
        write_supervision_skill(repository, leftover)

        result = self._check(repository, alpha_only)

        assert result.passed is False
        assert "not in the catalog" in result.detail

    def test_a_catalog_change_elsewhere_leaves_the_supervision_skill_current(
        self, repository: Path
    ) -> None:
        pipelines = [_entry(repository, "alpha"), _supervisor(repository)]
        _generate(repository, _client(pipelines))
        supervision_before = supervision_skill_path(repository).read_bytes()
        changed = [*pipelines, _entry(repository, "added")]

        _generate(repository, _client(changed))

        assert supervision_skill_path(repository).read_bytes() == supervision_before
        assert self._check(repository, changed).passed is True

    def test_fails_when_the_file_was_altered(self, repository: Path) -> None:
        pipelines = [_entry(repository, "alpha")]
        _generate(repository, _client(pipelines))
        destination = skill_path(repository)
        text = destination.read_text()
        destination.write_text(text.replace(fingerprint_in_skill(text) or "", "0" * 64))

        assert self._check(repository, pipelines).passed is False

    def test_fails_for_a_file_rendered_from_an_earlier_template(self, repository: Path) -> None:
        pipelines = [_entry(repository, "alpha")]
        _generate(repository, _client(pipelines))
        destination = skill_path(repository)
        text = destination.read_text()
        canonical = [
            {
                "reference": entry.reference,
                "purpose": entry.purpose,
                "keywords": list(entry.keywords),
                "inputs": [[item.name, item.required] for item in entry.inputs],
                "gate": entry.can_stop_at_gate,
            }
            for entry in catalog_from_pipelines(pipelines)
        ]
        catalog_only = hashlib.sha256(
            json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        destination.write_text(text.replace(fingerprint_in_skill(text) or "", catalog_only))

        result = self._check(repository, pipelines)

        assert result.passed is False
        assert "stale" in result.detail

    def test_fails_for_a_file_that_carries_no_fingerprint(self, repository: Path) -> None:
        skill_path(repository).parent.mkdir(parents=True)
        skill_path(repository).write_text("hand written\n")

        assert self._check(repository, [_entry(repository, "alpha")]).passed is False

    def test_a_project_without_a_skill_passes(self, repository: Path) -> None:
        assert self._check(repository, [_entry(repository, "alpha")]).passed is True

    def test_an_unreachable_server_is_not_compared(self, repository: Path) -> None:
        class _Down(FakeServerClient):
            status = ConnectionStatus.DISCONNECTED

        result = asyncio.run(_check_agent_skill(_Down(), repository))

        assert result.passed is True
        assert "not compared" in result.detail


class TestStaleSkillLaunch:
    """AC-004: the skill launches through `artalized run`, which refuses a name that is gone."""

    def test_launching_a_name_removed_after_generation_fails_with_the_valid_names(
        self, repository: Path
    ) -> None:
        before = [_entry(repository, "alpha"), _entry(repository, "removed")]
        _generate(repository, _client(before))
        assert "reference:removed" in skill_path(repository).read_text()

        live = _client([_entry(repository, "alpha")])
        args: argparse.Namespace = build_arg_parser().parse_args(["run", "reference:removed", "-d"])
        stdout, stderr = io.StringIO(), io.StringIO()
        code = run_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65535"),
            client_factory=lambda _config: live,
            project_config_loader=lambda: ProjectConfig(),
            workspace_root=repository,
            stdout=stdout,
            stderr=stderr,
        )

        assert code == EXIT_INPUT
        error = stderr.getvalue()
        assert "error[pipeline_not_found]" in error
        available = error.split("available pipelines:", 1)[1]
        assert "reference:alpha" in available
        assert "removed" not in available
        assert all(request["type"] != "trigger_pipeline" for request in live.sent_requests)
