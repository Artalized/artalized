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

"""The host never writes through a link that a step left in a shared folder."""

import stat
from pathlib import Path

import pytest

from artalized_pipeline.step_writable_file import replace_file, write_below


def test_a_link_in_the_place_of_the_file_is_replaced_and_not_followed(tmp_path: Path) -> None:
    private = tmp_path / "private"
    private.write_text("keep")
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "response.json").symlink_to(private)

    replace_file(shared / "response.json", "answer")

    assert private.read_text() == "keep"
    assert not (shared / "response.json").is_symlink()
    assert (shared / "response.json").read_text() == "answer"
    assert stat.S_IMODE((shared / "response.json").stat().st_mode) == 0o600
    assert [path.name for path in shared.iterdir()] == ["response.json"]


def test_the_folders_on_the_way_are_made(tmp_path: Path) -> None:
    write_below(tmp_path, Path("runs/one/score.json"), "1")
    write_below(tmp_path, Path("runs/one/score.json"), "2")

    assert (tmp_path / "runs" / "one" / "score.json").read_text() == "2"


def test_a_link_in_the_place_of_a_folder_is_refused(tmp_path: Path) -> None:
    private = tmp_path / "private"
    private.mkdir()
    (tmp_path / "runs").symlink_to(private)

    with pytest.raises(OSError):
        write_below(tmp_path, Path("runs/one/score.json"), "1")

    assert list(private.iterdir()) == []
