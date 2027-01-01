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

"""`artalized --version` reports the release version and the short build commit (REQ-PLATFORM-056 AC-005)."""

import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

import artalized_cli.app as app_module
from artalized_cli.app import main

_CLI_ROOT = Path(__file__).resolve().parents[1]
_REPO_ROOT = _CLI_ROOT.parent


def _version_line(capsys, argv=("--version",)) -> str:
    with pytest.raises(SystemExit) as excinfo:
        main(list(argv))
    assert excinfo.value.code == 0
    return capsys.readouterr().out.strip()


def test_version_names_the_distribution_version_and_a_commit_token(capsys, monkeypatch):
    monkeypatch.setattr(app_module, "_BUILD_COMMIT", "abc1234")
    line = _version_line(capsys)
    assert line == f"artalized {app_module._VERSION} beta (abc1234)"


def test_version_prints_the_literal_beta_label_beside_the_version(capsys, monkeypatch):
    """REQ-PLATFORM-066 AC-006/AC-005: the label is the literal word, never template syntax."""
    monkeypatch.setattr(app_module, "_BUILD_COMMIT", "abc1234")
    line = _version_line(capsys)
    assert f"{app_module._VERSION} beta " in line
    for placeholder in ("${", "{{", "}}", "<", "%("):
        assert placeholder not in line


def test_the_beta_label_does_not_leak_into_the_version_doctor_compares():
    assert "beta" not in app_module._VERSION


def test_a_build_without_embedded_info_reports_unknown_never_empty(monkeypatch):
    monkeypatch.setitem(
        sys.modules, "artalized_cli._build_info", None
    )  # makes the import raise ImportError
    assert app_module._build_commit() == "unknown"


def test_an_empty_embedded_commit_is_reported_as_unknown(monkeypatch):
    fake = type(sys)("artalized_cli._build_info")
    fake.BUILD_COMMIT = "  "
    monkeypatch.setitem(sys.modules, "artalized_cli._build_info", fake)
    assert app_module._build_commit() == "unknown"


def test_the_embedded_commit_is_read_from_the_generated_module(monkeypatch):
    fake = type(sys)("artalized_cli._build_info")
    fake.BUILD_COMMIT = "deadbee"
    monkeypatch.setitem(sys.modules, "artalized_cli._build_info", fake)
    assert app_module._build_commit() == "deadbee"


def _build_wheel(source_dir: Path, out_dir: Path, environment: dict) -> Path:
    result = subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(out_dir)],
        cwd=str(source_dir),
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=600,
    )
    assert result.returncode == 0, result.stderr
    (wheel,) = out_dir.glob("*.whl")
    return wheel


def _clean_environment(**overrides) -> dict:
    environment = {
        key: value for key, value in os.environ.items() if key != "ARTALIZED_BUILD_COMMIT"
    }
    environment.update(overrides)
    return environment


def _reported_by_installed_copy(wheel: Path, scratch: Path) -> str:
    """Unpack the wheel outside the checkout and run `artalized --version` from it.

    PYTHONPATH puts the unpacked copy ahead of the editable checkout install, so the
    process imports exactly what the wheel carries -- no repository checkout involved.
    """
    unpacked = scratch / "installed"
    with zipfile.ZipFile(wheel) as archive:
        archive.extractall(unpacked)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from artalized_cli.app import main; sys.exit(main(['--version']))",
        ],
        cwd=str(scratch),
        env=_clean_environment(PYTHONPATH=str(unpacked), GIT_DIR="/nonexistent"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert (
        str(unpacked)
        in subprocess.run(
            [sys.executable, "-c", "import artalized_cli; print(artalized_cli.__file__)"],
            cwd=str(scratch),
            env=_clean_environment(PYTHONPATH=str(unpacked)),
            capture_output=True,
            text=True,
            check=False,
        ).stdout
    )
    return result.stdout.strip()


@pytest.mark.skipif(shutil.which("uv") is None, reason="needs uv to build the distribution")
class TestBuiltDistributionCarriesTheCommit:
    def test_the_environment_commit_is_embedded_and_reported_without_a_checkout(self, tmp_path):
        wheel = _build_wheel(
            _CLI_ROOT, tmp_path / "dist", _clean_environment(ARTALIZED_BUILD_COMMIT="abc1234")
        )
        assert _reported_by_installed_copy(wheel, tmp_path).endswith("(abc1234)")

    def test_the_git_commit_is_used_when_no_environment_commit_is_given(self, tmp_path):
        expected = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(_CLI_ROOT),
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        wheel = _build_wheel(_CLI_ROOT, tmp_path / "dist", _clean_environment())
        assert _reported_by_installed_copy(wheel, tmp_path).endswith(f"({expected})")

    def test_a_build_with_no_git_metadata_reports_unknown(self, tmp_path):
        checkout_copy = tmp_path / "copy"
        shutil.copytree(
            _CLI_ROOT,
            checkout_copy / "cli",
            ignore=shutil.ignore_patterns(".venv", "__pycache__", "dist", "*.egg-info"),
        )
        shutil.copy(_REPO_ROOT / "LICENSE", checkout_copy / "LICENSE")
        wheel = _build_wheel(
            checkout_copy / "cli", tmp_path / "dist", _clean_environment(GIT_DIR="/nonexistent")
        )
        assert _reported_by_installed_copy(wheel, tmp_path).endswith("(unknown)")

    def test_a_wheel_built_from_an_sdist_keeps_the_sdists_commit_without_git(self, tmp_path):
        sdist_out = tmp_path / "sdist"
        result = subprocess.run(
            ["uv", "build", "--sdist", "--out-dir", str(sdist_out)],
            cwd=str(_CLI_ROOT),
            env=_clean_environment(ARTALIZED_BUILD_COMMIT="feed123"),
            capture_output=True,
            text=True,
            check=False,
            timeout=600,
        )
        assert result.returncode == 0, result.stderr
        (sdist,) = sdist_out.glob("*.tar.gz")
        unpacked = tmp_path / "unpacked"
        shutil.unpack_archive(sdist, unpacked, filter="data")
        (project,) = unpacked.iterdir()
        wheel = _build_wheel(project, tmp_path / "dist", _clean_environment(GIT_DIR="/nonexistent"))
        assert _reported_by_installed_copy(wheel, tmp_path).endswith("(feed123)")
