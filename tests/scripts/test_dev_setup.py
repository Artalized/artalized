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

"""Drift-guard tests for scripts/dev-setup.sh (REQ-PLATFORM-024 AC-001/AC-002).

scripts/dev-setup.sh hand-lists which packages it editable-installs into the unified
per-worktree venv, and which console-scripts it then verifies resolve. Both lists are
plain text inside the shell script, so nothing forces them to stay in sync with the
`[project.scripts]` each package's own pyproject.toml actually declares -- a new
console-script added to a package (or a new package added to the repo) would silently
NOT be wired into the unified venv, and dev-setup.sh's own verification loop would not
catch it because it only checks the scripts it already knows about.

These are fast, local, no-network structural checks -- they parse the shell script text
and each package's pyproject.toml directly, they never invoke uv or actually install
anything. The slow, real end-to-end install (and the re-provisioning survival scenario)
is exercised manually per test-plan.md TC-001..TC-003, matching this test suite's
existing convention for scenarios that require a real venv (see
test_verify_published_install.py).
"""

import re
from pathlib import Path

import tomllib

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEV_SETUP_SCRIPT = _REPO_ROOT / "scripts" / "dev-setup.sh"

# Packages dev-setup.sh installs via `uv pip install -e`. packs-dist ships no
# console-scripts of its own (it is pack *content*, a runtime dependency of other
# packages) so it is intentionally excluded from the script-declaring set below.
_SCRIPT_BEARING_PACKAGES = ["cli", "pipeline", "server", "mock", "catalog"]


def _dev_setup_text() -> str:
    return _DEV_SETUP_SCRIPT.read_text()


def _installed_package_dirs(text: str) -> set[str]:
    """Package directories dev-setup.sh editable-installs, e.g. {"cli", "pipeline", ...}."""
    return set(re.findall(r'-e "\$\{REPO_ROOT\}/([^"]+)"', text))


def _verified_console_scripts(text: str) -> set[str]:
    """Console-script names the `for exe in ...` verification loop checks."""
    match = re.search(r"for exe in ([^;]+);\s*do", text)
    assert match, "dev-setup.sh's console-script verification loop was not found -- has its structure changed?"
    return set(match.group(1).split())


def _declared_console_scripts(package_dir: str) -> set[str]:
    """Console-script names a package's own pyproject.toml declares under [project.scripts]."""
    pyproject_path = _REPO_ROOT / package_dir / "pyproject.toml"
    with pyproject_path.open("rb") as pyproject_file:
        pyproject = tomllib.load(pyproject_file)
    return set(pyproject.get("project", {}).get("scripts", {}).keys())


def test_every_script_bearing_package_is_editable_installed():
    """A package that declares console-scripts must be in dev-setup.sh's install list,
    or its commands never reach the unified venv (AC-001)."""
    installed = _installed_package_dirs(_dev_setup_text())

    for package_dir in _SCRIPT_BEARING_PACKAGES:
        assert _declared_console_scripts(package_dir), (
            f"test fixture assumption violated: {package_dir}/pyproject.toml declares no "
            "[project.scripts] -- update _SCRIPT_BEARING_PACKAGES"
        )
        assert package_dir in installed, (
            f"scripts/dev-setup.sh does not editable-install '{package_dir}', but it declares "
            "console-scripts -- those commands would be missing from the unified venv"
        )


def test_verification_loop_matches_every_declared_console_script():
    """dev-setup.sh's post-install verification loop must check every console-script
    every installed package declares -- neither more (a stale, removed script) nor
    fewer (a new script silently unverified)."""
    text = _dev_setup_text()
    verified = _verified_console_scripts(text)

    declared = set()
    for package_dir in _SCRIPT_BEARING_PACKAGES:
        declared |= _declared_console_scripts(package_dir)

    missing = declared - verified
    stale = verified - declared
    assert not missing, f"console-scripts declared by packages but not verified by dev-setup.sh: {missing}"
    assert not stale, f"console-scripts verified by dev-setup.sh but no longer declared by any package: {stale}"


def test_dev_setup_creates_the_venv_with_uv_and_needs_no_acme_tooling():
    """A public clone has no acme tooling, so the script makes the venv itself (AC-004)."""
    text = _dev_setup_text()

    assert "acme provision-worktree" not in text
    assert "uv venv" in text


def test_dev_setup_tolerates_unreachable_referenced_packs():
    """A referenced pack in a private repository must not stop a public clone (AC-004)."""
    assert "--warn-unreachable" in _dev_setup_text()
