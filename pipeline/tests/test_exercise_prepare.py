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

"""The exercise preparation hook sets a commit identity and overrides mock agents in the scratch repository (REQ-EXTENSION-130)."""

import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.config_root import default_config_root
from artalized_pipeline.exercise_prepare import apply_preparation
from artalized_pipeline.exercises import ExerciseError, materialize_snapshot, parse_exercises

_RECIPE = {
    "default_branch": "develop",
    "commits": [{"message": "seed", "files": {"a.txt": "one"}}],
    "branches": {
        "REQ-A-001": {
            "from": "develop",
            "commits": [{"message": "work", "files": {"b.txt": "two"}}],
        }
    },
}
_CHECKS = [{"type": "run_status", "equals": "completed"}]


def _git(repo: Path, *arguments: str) -> str:
    return subprocess.run(
        ["git", *arguments], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.strip()


def _exercise(tmp_path: Path, prepare: dict):
    body = {
        "trigger_inputs": {},
        "workspace_snapshot": {"recipe": _RECIPE},
        "checks": _CHECKS,
        "prepare": prepare,
    }
    return parse_exercises({"schema_version": 1, "exercises": {"x": body}}, tmp_path / "e.json")[
        "x"
    ]


class TestGitIdentity:
    def test_the_scratch_repository_commits_as_the_declared_identity(self, tmp_path):
        exercise = _exercise(
            tmp_path, {"git_identity": {"name": "Ex", "email": "ex@example.invalid"}}
        )
        repo = materialize_snapshot(exercise, tmp_path / "scratch")

        apply_preparation(exercise, repo, None)

        assert _git(repo, "config", "user.email") == "ex@example.invalid"
        assert _git(repo, "config", "user.name") == "Ex"


def _committed_mock(repo: Path, name: str, document: dict) -> None:
    directory = default_config_root(repo) / "mock-workflows"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.yaml").write_text(yaml_text(document))


def yaml_text(document: dict) -> str:
    return yaml.safe_dump(document, sort_keys=False)


_FINAL_MESSAGE_MOCK = {
    "name": "p.agent",
    "stdout": ["[p.agent] mock agent invoked"],
    "branches": [
        {
            "regex": "approved",
            "steps": [],
            "stdout": ["lead", "```json", '{"ESCALATE": false, "REASON": "none"}', "```"],
        },
        {
            "default": True,
            "steps": [{"tool": "write_output", "args": {"name": "ESCALATE", "value": False}}],
            "stdout": ["```json", '{"ESCALATE": false}', "```"],
        },
    ],
}


class TestPreparedRefs:
    def test_a_merge_base_ref_and_a_content_ref_are_written_and_published(self, tmp_path):
        exercise = _exercise(
            tmp_path,
            {
                "refs": [
                    {"ref": "refs/x/base", "merge_base": ["REQ-A-001", "develop"]},
                    {"ref": "refs/x/parent", "content": "develop\n"},
                ]
            },
        )
        repo = materialize_snapshot(exercise, tmp_path / "scratch")

        apply_preparation(exercise, repo, None)

        assert _git(repo, "rev-parse", "refs/x/base") == _git(repo, "rev-parse", "develop")
        assert _git(repo, "cat-file", "-p", "refs/x/parent") == "develop"
        published = _git(repo, "ls-remote", "origin", "refs/x/*")
        assert "refs/x/base" in published and "refs/x/parent" in published


class TestMockOverride:
    def _override(self, tmp_path: Path, override: dict):
        exercise = _exercise(tmp_path, {"mock_overrides": {"p.agent": override}})
        repo = materialize_snapshot(exercise, tmp_path / "scratch")
        _committed_mock(repo, "p.agent", _FINAL_MESSAGE_MOCK)
        return exercise, repo

    def _written(self, repo: Path) -> dict:
        return yaml.safe_load(
            (default_config_root(repo) / "mock-workflows" / "p.agent.yaml").read_text()
        )

    def test_a_typed_output_is_replaced_in_the_fenced_reply_and_the_write_output_step(
        self, tmp_path
    ):
        exercise, repo = self._override(tmp_path, {"outputs": {"ESCALATE": True}})

        apply_preparation(exercise, repo, None)

        written = self._written(repo)
        routed, default = written["branches"]
        assert '"ESCALATE": true' in "\n".join(routed["stdout"])
        assert '"REASON": "none"' in "\n".join(routed["stdout"])
        assert default["steps"][0]["args"]["value"] is True
        assert '"ESCALATE": true' in "\n".join(default["stdout"])

    def test_files_and_git_effects_run_before_every_branch_answers(self, tmp_path):
        exercise, repo = self._override(
            tmp_path,
            {"files": {"${DIR}/a.txt": "resolved\n"}, "git": [["-C", "${DIR}", "add", "a.txt"]]},
        )

        apply_preparation(exercise, repo, None)

        for branch in self._written(repo)["branches"]:
            first, second = branch["steps"][:2]
            assert first == {
                "tool": "mock_effect",
                "args": {"path": "${DIR}/a.txt", "content": "resolved\n"},
            }
            assert second == {
                "tool": "mock_effect",
                "args": {"git": [["-C", "${DIR}", "add", "a.txt"]]},
            }

    def test_an_output_the_committed_mock_does_not_script_is_refused_naming_the_exercise(
        self, tmp_path
    ):
        exercise, repo = self._override(tmp_path, {"outputs": {"NOT_THERE": True}})

        with pytest.raises(
            ExerciseError,
            match=r"exercise 'x' prepare mock override 'p.agent' names output\(s\) \['NOT_THERE'\]",
        ):
            apply_preparation(exercise, repo, None)

    def test_a_mock_workflow_no_pack_ships_is_refused_naming_the_exercise(self, tmp_path):
        exercise = _exercise(tmp_path, {"mock_overrides": {"p.ghost": {"outputs": {"A": 1}}}})
        repo = materialize_snapshot(exercise, tmp_path / "scratch")

        with pytest.raises(
            ExerciseError, match="exercise 'x' prepare overrides mock workflow 'p.ghost'"
        ):
            apply_preparation(exercise, repo, None)
