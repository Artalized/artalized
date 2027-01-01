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

"""Unit tests for scripts/release.py's licence-declaration check (REQ-PLATFORM-042 AC-005).

Same fake-repo approach as test_release.py: no network access, no real pyproject.toml is
touched -- everything runs against a throwaway `tmp_path` layout. Loads the real
`scripts/release.py` module (not a re-implementation) via the same
`importlib.util.spec_from_file_location` pattern.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RELEASE_SCRIPT = _REPO_ROOT / "scripts" / "release.py"

_spec = importlib.util.spec_from_file_location("release", _RELEASE_SCRIPT)
release = importlib.util.module_from_spec(_spec)
sys.modules["release"] = release
_spec.loader.exec_module(release)


def _make_fake_repo(tmp_path: Path, components: tuple, licenses: dict) -> Path:
    """Write one pyproject.toml per named component, declaring `license` only for the
    components present in `licenses` (keyed by component name, value `None` omits the
    line entirely to simulate an undeclared licence).

    `components` stands in for `release._COMPONENTS` -- tests either pass the real tuple
    (proving the check works against production component names) or a synthetic one
    (proving the check's derivation logic, not a hard-coded list of four names).
    """
    for component in components:
        component_dir = tmp_path / component
        component_dir.mkdir(parents=True, exist_ok=True)
        license_value = licenses.get(component, "Apache-2.0")
        license_line = f'license = "{license_value}"\n' if license_value is not None else ""
        (component_dir / "pyproject.toml").write_text(
            f'[project]\nname = "artalized-{component}"\nversion = "0.1.0"\n{license_line}',
            encoding="utf-8",
        )
    return tmp_path


class TestReadLicense:
    def test_returns_the_declared_license(self, tmp_path):
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, {})
        component = release._COMPONENTS[0]
        assert release.read_license(component, repo) == "Apache-2.0"

    def test_returns_none_when_no_license_line_is_present(self, tmp_path):
        component = release._COMPONENTS[0]
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, {component: None})
        assert release.read_license(component, repo) is None


class TestValidateLicenses:
    def test_passes_when_every_real_component_declares_a_license(self, tmp_path):
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, {})
        release.validate_licenses(repo)  # does not raise

    def test_fails_and_names_the_specific_component_missing_a_license(self, tmp_path):
        missing_component = release._COMPONENTS[-1]
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, {missing_component: None})
        with pytest.raises(release.ReleaseError, match=missing_component):
            release.validate_licenses(repo)

    def test_fails_and_names_every_component_missing_a_license_at_once(self, tmp_path):
        missing = list(release._COMPONENTS[:2])
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, dict.fromkeys(missing))
        with pytest.raises(release.ReleaseError) as excinfo:
            release.validate_licenses(repo)
        for component in missing:
            assert component in str(excinfo.value)

    def test_derives_the_component_set_from_components_not_a_hard_coded_list(self, tmp_path):
        """Proves the derivation property AC-005 requires: swap in a synthetic component
        set (not the real four) and the check follows it with no edit to the check
        itself -- an omitted licence on a fifth, invented component is caught exactly
        like an omitted licence on a real one."""
        synthetic_components = ("server", "cli", "pipeline", "packs-dist", "widgets")
        repo = _make_fake_repo(tmp_path, synthetic_components, {"widgets": None})

        original_components = release._COMPONENTS
        release._COMPONENTS = synthetic_components
        try:
            with pytest.raises(release.ReleaseError, match="widgets"):
                release.validate_licenses(repo)
        finally:
            release._COMPONENTS = original_components

    def test_passes_when_the_synthetic_fifth_component_also_declares_a_license(self, tmp_path):
        synthetic_components = ("server", "cli", "pipeline", "packs-dist", "widgets")
        repo = _make_fake_repo(tmp_path, synthetic_components, {})

        original_components = release._COMPONENTS
        release._COMPONENTS = synthetic_components
        try:
            release.validate_licenses(repo)  # does not raise
        finally:
            release._COMPONENTS = original_components


class TestBuildAllValidatesLicensesFirst:
    def test_build_all_raises_before_building_when_a_component_lacks_a_license(
        self, tmp_path, monkeypatch
    ):
        missing_component = release._COMPONENTS[-1]
        repo = _make_fake_repo(tmp_path, release._COMPONENTS, {missing_component: None})
        monkeypatch.setattr(release, "_REPO_ROOT", repo)
        with pytest.raises(release.ReleaseError, match=missing_component):
            release.build_all("0.1.0", tmp_path / "dist")
        assert not (tmp_path / "dist").exists()
