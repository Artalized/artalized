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

"""The throwaway non-editable ``artalized-engine`` venv the enforced editor-fix-helper
proof puts first on the worker's ``PATH`` (REQ-SECURITY-010 AC-001, AC-007).

None of these tests skips: a missing ``uv`` or a failed build must surface as an error,
never as a skipped proof.
"""

from __future__ import annotations

import json
import shutil
from importlib import metadata
from pathlib import Path

import pytest

from tests import _engine_venv
from tests._engine_venv import build_non_editable_engine_venv


def _installed_distribution(venv_root: Path, name: str) -> metadata.Distribution:
    site_packages = list((venv_root / "lib").glob("python*/site-packages"))
    assert site_packages, f"{venv_root} has no site-packages"
    matches = [
        d
        for d in metadata.distributions(path=[str(path) for path in site_packages])
        if d.metadata["Name"] == name
    ]
    assert len(matches) == 1, f"expected one {name} distribution in {venv_root}, got {len(matches)}"
    return matches[0]


def _is_editable(distribution: metadata.Distribution) -> bool:
    direct_url = json.loads(distribution.read_text("direct_url.json") or "{}")
    return bool(direct_url.get("dir_info", {}).get("editable"))


class TestBuiltVenvIsNonEditable:
    @pytest.mark.parametrize("name", ["artalized-pipeline", "artalized-packs"])
    def test_dist_info_records_no_editable_install(
        self, non_editable_engine_bin: Path, name: str
    ) -> None:
        distribution = _installed_distribution(non_editable_engine_bin.parent, name)

        assert not _is_editable(distribution)

    def test_engine_resolves_into_the_venv_when_its_bin_is_first_on_path(
        self, non_editable_engine_bin: Path
    ) -> None:
        resolved = shutil.which("artalized-engine", path=str(non_editable_engine_bin))

        assert resolved is not None
        assert Path(resolved).parent == non_editable_engine_bin


class TestBuildFailureNeverSkips:
    def test_missing_uv_raises_an_error_naming_uv(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("PATH", str(tmp_path))

        with pytest.raises(RuntimeError, match="uv"):
            build_non_editable_engine_venv(tmp_path / "venv")

    def test_failed_install_raises_with_uv_stderr(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setattr(_engine_venv, "_REPO_ROOT", tmp_path / "not-a-checkout")

        with pytest.raises(RuntimeError) as raised:
            build_non_editable_engine_venv(tmp_path / "venv")

        message = str(raised.value)
        assert "uv pip install" in message
        assert "not-a-checkout" in message
