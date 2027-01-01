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

"""A scripted mock agent can leave the file effect its real counterpart leaves (REQ-EXTENSION-123 AC-012)."""

import subprocess
from pathlib import Path

import pytest

from artalized_mock.effects import EffectError, apply_effect, apply_file_effect, input_values


def test_a_missing_file_is_created_with_its_sections_and_frontmatter(tmp_path: Path) -> None:
    target = tmp_path / "requirements" / "REQ-1.md"
    apply_file_effect(
        {
            "path": str(target),
            "sections": ["Description", "Acceptance Criteria"],
            "frontmatter": {"status": "refined"},
        }
    )
    text = target.read_text()
    assert text.startswith("---\nstatus: refined\n---\n")
    assert "## Description\n" in text and "## Acceptance Criteria\n" in text


def test_an_existing_file_keeps_its_content_and_gains_only_what_is_missing(tmp_path: Path) -> None:
    target = tmp_path / "spec.md"
    target.write_text("---\ntitle: x\nstatus: draft\n---\n# T\n\n## Description\n\nkept\n")
    apply_file_effect(
        {
            "path": str(target),
            "sections": ["Description", "Design"],
            "frontmatter": {"status": "refined"},
        }
    )
    text = target.read_text()
    assert "title: x" in text and "status: refined" in text and "status: draft" not in text
    assert (
        text.count("## Description") == 1
        and "kept" in text
        and text.rstrip().endswith("## Design\n\nmock design section")
    )


def test_input_values_read_the_key_value_lines_of_the_input(tmp_path: Path) -> None:
    assert input_values("requirement_file: requirements/a.md\ntag: REQ-1\nprose line") == {
        "REQUIREMENT_FILE": "requirements/a.md",
        "TAG": "REQ-1",
    }


def test_a_relative_path_is_resolved_against_the_base_checkout(tmp_path: Path) -> None:
    checkout = tmp_path / "worktree"
    apply_file_effect(
        {"path": "requirements/a.md", "base": str(checkout), "sections": ["Description"]}
    )
    assert (checkout / "requirements" / "a.md").is_file()


def test_an_unresolved_base_template_is_ignored(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    apply_file_effect({"path": "a.md", "base": "${WORKING_DIRECTORY}", "sections": ["Description"]})
    assert (tmp_path / "a.md").is_file()


def test_content_replaces_the_whole_file(tmp_path: Path) -> None:
    target = tmp_path / "greet.sh"
    target.write_text("<<<<<<< ours\nold\n=======\nnew\n>>>>>>> theirs\n")
    apply_file_effect({"path": str(target), "content": "echo resolved\n"})
    assert target.read_text() == "echo resolved\n"


def _repository(path: Path) -> None:
    for arguments in (
        ["init", "-q", "-b", "main"],
        ["config", "user.name", "T"],
        ["config", "user.email", "t@example.invalid"],
        ["config", "commit.gpgsign", "false"],
    ):
        subprocess.run(["git", *arguments], cwd=path, check=True, capture_output=True)


def test_git_effect_stages_and_commits_in_the_agent_directory(tmp_path: Path, monkeypatch) -> None:
    _repository(tmp_path)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "a.txt").write_text("a")
    apply_effect({"git": [["add", "a.txt"], ["commit", "-q", "-m", "scripted"]]})
    log = subprocess.run(
        ["git", "log", "--format=%s"], cwd=tmp_path, capture_output=True, text=True, check=True
    )
    assert log.stdout.strip() == "scripted"


def test_a_failing_git_effect_names_the_command_and_its_reason(tmp_path: Path, monkeypatch) -> None:
    _repository(tmp_path)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(EffectError, match="git rebase --continue failed"):
        apply_effect({"git": [["rebase", "--continue"]]})


def test_an_effect_without_git_is_a_file_effect(tmp_path: Path) -> None:
    target = tmp_path / "f.txt"
    apply_effect({"path": str(target), "content": "x"})
    assert target.read_text() == "x"


def test_a_path_with_an_unresolved_variable_is_refused_rather_than_written_literally(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(EffectError, match="names a variable the node input does not carry"):
        apply_effect({"path": "${CONFLICT_WORKTREE}/greet.txt", "content": "x"})
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("field", "value"),
    [("sections", "Description"), ("frontmatter", ["status"]), ("git", ["add", "a.txt"])],
)
def test_an_effect_field_of_the_wrong_shape_is_refused_by_name(
    tmp_path: Path, monkeypatch, field: str, value: object
) -> None:
    monkeypatch.chdir(tmp_path)
    refusal = ""
    try:
        apply_effect({"path": "a.md", field: value})
    except (EffectError, ValueError) as exc:
        refusal = str(exc)
    assert f"the effect field '{field}' must be" in refusal
    assert list(tmp_path.iterdir()) == []


def test_an_effect_of_the_wrong_shape_with_neither_path_nor_git_is_refused(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    refusal: Exception | None = None
    try:
        apply_effect({"content": "x"})
    except (EffectError, KeyError) as exc:
        refusal = exc
    assert isinstance(refusal, EffectError)
    assert "neither a 'path' nor 'git' commands" in str(refusal)
