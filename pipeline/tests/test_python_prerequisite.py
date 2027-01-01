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

"""Tests for the lookup of the system `python3` that script files run on."""

from pathlib import Path

import pytest

from artalized_pipeline.python_prerequisite import (
    check_python_prerequisite,
    python_prerequisite_hint,
)


def test_a_python_on_the_search_path_is_found(tmp_path: Path) -> None:
    python = tmp_path / "python3"
    python.write_text("#!/bin/sh\n", encoding="utf-8")
    python.chmod(0o755)

    assert check_python_prerequisite(search_path=str(tmp_path)).path == str(python)


def test_the_path_of_this_process_is_not_searched(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    python = tmp_path / "python3"
    python.write_text("#!/bin/sh\n", encoding="utf-8")
    python.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))

    assert check_python_prerequisite().path != str(python)


def test_a_missing_python_carries_the_command_of_this_distribution(tmp_path: Path) -> None:
    os_release = tmp_path / "os-release"
    os_release.write_text("ID=debian\n", encoding="utf-8")

    prerequisite = check_python_prerequisite(os_release=os_release, search_path=str(tmp_path))

    assert prerequisite.path is None
    assert "sudo apt install python3" in prerequisite.hint
    assert "dnf" not in prerequisite.hint


def test_the_hint_for_an_unknown_distribution_lists_every_command() -> None:
    hint = python_prerequisite_hint(None)

    assert "apt" in hint and "dnf" in hint and "pacman" in hint
    assert "artalized doctor" in hint
