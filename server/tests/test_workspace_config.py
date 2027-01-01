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

import re
from pathlib import Path

from artalized_pipeline import platform_version as platform_version_module
from artalized_server import workspace_config as workspace_config_module
from artalized_server.workspace_config import (
    EXPECTED_ARTALIZED_VERSION,
    ConfigState,
    inspect_artalized_config,
)

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _write_valid_artalized(workspace: Path, version: str = "0.1.0") -> None:
    artalized = workspace / ".artalized"
    (artalized / "schemas").mkdir(parents=True)
    (artalized / "scripts").mkdir()
    (artalized / "VERSION").write_text(f"{version}\n")
    (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
    (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")


def test_missing_when_no_artalized_dir(tmp_path):
    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")
    assert result.state == ConfigState.MISSING
    assert result.details is None


def test_missing_when_artalized_dir_empty(tmp_path):
    (tmp_path / ".artalized").mkdir()
    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")
    assert result.state == ConfigState.MISSING


def test_undeployed_when_only_authored_packs_present(tmp_path):
    pack_dir = tmp_path / ".artalized" / "packs" / "demo"
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text("{}")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.UNDEPLOYED
    assert result.details is None


def test_corrupt_when_one_generated_file_present_and_others_missing(tmp_path):
    artalized = tmp_path / ".artalized"
    (artalized / "packs" / "demo").mkdir(parents=True)
    (artalized / "VERSION").write_text("0.1.0\n")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.CORRUPT
    assert "schemas/pipeline.schema.json" in result.details


def test_corrupt_when_artalized_is_a_file(tmp_path):
    (tmp_path / ".artalized").write_text("not a dir")
    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")
    assert result.state == ConfigState.CORRUPT
    assert "not a directory" in result.details


def test_corrupt_when_version_missing(tmp_path):
    _write_valid_artalized(tmp_path)
    (tmp_path / ".artalized" / "VERSION").unlink()

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.CORRUPT
    assert "VERSION" in result.details


def test_corrupt_when_schema_missing(tmp_path):
    _write_valid_artalized(tmp_path)
    (tmp_path / ".artalized" / "schemas" / "pipeline.schema.json").unlink()

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.CORRUPT
    assert "pipeline.schema.json" in result.details


def test_corrupt_when_script_missing(tmp_path):
    _write_valid_artalized(tmp_path)
    (tmp_path / ".artalized" / "scripts" / "check-version.sh").unlink()

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.CORRUPT
    assert "check-version.sh" in result.details


def test_corrupt_when_version_empty(tmp_path):
    _write_valid_artalized(tmp_path)
    (tmp_path / ".artalized" / "VERSION").write_text("")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.CORRUPT
    assert "empty" in result.details


# --- EXPECTED_ARTALIZED_VERSION derivation ------------------------------------


def _only_the_platform_distribution(name: str) -> str:
    """importlib.metadata.version stand-in for a release install: only `artalized` exists."""
    if name != "artalized":
        raise platform_version_module.PackageNotFoundError(name)
    return "9.9.9"


def _no_distribution(name: str) -> str:
    raise platform_version_module.PackageNotFoundError(name)


def test_resolve_platform_version_reads_the_installed_artalized_distribution(monkeypatch):
    monkeypatch.setattr(
        platform_version_module, "_installed_version", _only_the_platform_distribution
    )
    assert workspace_config_module._resolve_platform_version() == "9.9.9"


def test_resolve_platform_version_falls_back_when_distribution_metadata_is_absent(monkeypatch):
    monkeypatch.setattr(platform_version_module, "_installed_version", _no_distribution)
    assert workspace_config_module._resolve_platform_version() == "0.0.0+unknown"


_PYPROJECT_VERSION_RE = re.compile(r'^version\s*=\s*"([^"]+)"\s*$', re.MULTILINE)


def test_expected_artalized_version_matches_server_pyproject_version():
    """A test fails if the running platform version (EXPECTED_ARTALIZED_VERSION, derived
    from installed package metadata) and the published distribution version
    (server/pyproject.toml's own `version =` field) disagree, e.g. a dev checkout whose
    version was bumped in pyproject.toml but not yet reinstalled (`uv sync`).
    """
    pyproject_path = _REPO_ROOT / "server" / "pyproject.toml"
    content = pyproject_path.read_text(encoding="utf-8")
    match = _PYPROJECT_VERSION_RE.search(content)
    assert match, f'no version = "..." line found in {pyproject_path}'
    published_version = match.group(1)
    assert EXPECTED_ARTALIZED_VERSION == published_version, (
        f"running platform version {EXPECTED_ARTALIZED_VERSION!r} (installed package "
        f"metadata) disagrees with the published distribution version {published_version!r} "
        "(server/pyproject.toml) -- reinstall (`uv sync`) to pick up the bumped version"
    )


def test_outdated_when_version_mismatch(tmp_path):
    _write_valid_artalized(tmp_path, version="0.0.9")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.OUTDATED
    assert "0.0.9" in result.details
    assert "0.1.0" in result.details


def test_valid_when_version_matches(tmp_path):
    _write_valid_artalized(tmp_path, version="0.1.0")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.VALID
    assert result.details is None


def test_valid_trims_trailing_whitespace_in_version(tmp_path):
    _write_valid_artalized(tmp_path)
    (tmp_path / ".artalized" / "VERSION").write_text("0.1.0\n\n")

    result = inspect_artalized_config(tmp_path, expected_version="0.1.0")

    assert result.state == ConfigState.VALID
