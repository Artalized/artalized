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

"""The directory for the temporary files of runs belongs to this account alone."""

import os
import stat
from pathlib import Path

import pytest

from artalized_pipeline.scratch_root import (
    ScratchRootError,
    default_scratch_root,
    prepare_scratch_root,
)


def test_a_new_root_is_closed_to_other_accounts(tmp_path: Path) -> None:
    root = tmp_path / "artalized"

    prepare_scratch_root(root)

    assert stat.S_IMODE(root.stat().st_mode) == 0o700


def test_an_open_root_of_this_account_is_closed(tmp_path: Path) -> None:
    root = tmp_path / "artalized"
    root.mkdir()
    root.chmod(0o777)

    prepare_scratch_root(root)

    assert stat.S_IMODE(root.stat().st_mode) == 0o700


def test_a_link_in_its_place_is_refused(tmp_path: Path) -> None:
    (tmp_path / "elsewhere").mkdir()
    root = tmp_path / "artalized"
    root.symlink_to(tmp_path / "elsewhere")

    with pytest.raises(ScratchRootError):
        prepare_scratch_root(root)
    assert default_scratch_root(root) == tmp_path / f"artalized-{os.getuid()}"


def test_a_root_of_another_account_is_not_used(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "artalized"
    root.mkdir()
    other_account = os.getuid() + 1
    monkeypatch.setattr(os, "getuid", lambda: other_account)

    assert default_scratch_root(root) == tmp_path / f"artalized-{other_account}"
    with pytest.raises(ScratchRootError):
        prepare_scratch_root(root)


def test_the_shared_name_is_kept_when_it_is_free(tmp_path: Path) -> None:
    assert default_scratch_root(tmp_path / "artalized") == tmp_path / "artalized"
