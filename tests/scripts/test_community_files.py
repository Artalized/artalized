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

"""Content and public-safety tests for the community file set (REQ-DEVEXP-005)."""

from pathlib import Path
from typing import Any

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]

_REQUIRED_FILES = [
    "README.md",
    "CONTRIBUTING.md",
    "CODE_OF_CONDUCT.md",
    "SECURITY.md",
    ".github/ISSUE_TEMPLATE/bug_report.yml",
    ".github/ISSUE_TEMPLATE/feature_request.yml",
    ".github/ISSUE_TEMPLATE/config.yml",
    ".github/pull_request_template.md",
]

_NEW_FILES = [path for path in _REQUIRED_FILES if path not in ("README.md", "SECURITY.md")]

_INTERNAL_MARKERS = ["acme", "requirements/", ".claude/", ".worktrees"]


def _read(relative_path: str) -> str:
    return (_REPO_ROOT / relative_path).read_text(encoding="utf-8")


def _load_yaml(relative_path: str) -> Any:
    return yaml.safe_load(_read(relative_path))


@pytest.mark.parametrize("relative_path", _REQUIRED_FILES)
def test_community_file_exists(relative_path: str) -> None:
    assert (_REPO_ROOT / relative_path).is_file(), f"AC-001: {relative_path} is missing"


@pytest.mark.parametrize(
    "needle",
    [
        "Apache",
        "LICENSE",
        "discussions",
        "artalized.com",
        "releases",
        "SECURITY.md",
        "CONTRIBUTING.md",
        "CODE_OF_CONDUCT.md",
    ],
)
def test_readme_contains(needle: str) -> None:
    assert needle in _read("README.md"), f"AC-004: README.md lacks {needle!r}"


def test_readme_has_no_client_download() -> None:
    """REQ-PLATFORM-086 AC-001: the client is released later, so there is nothing to download yet."""
    assert "artalized.com/downloads" not in _read("README.md"), "README.md links to a client download"


def test_readme_has_checkout_fallback() -> None:
    text = _read("README.md").lower()
    assert "from a checkout" in text, "AC-004: README.md lacks the checkout fallback"


@pytest.mark.parametrize(
    "needle",
    [
        "Signed-off-by",
        "git commit -s",
        "Developer Certificate of Origin",
        "uv run pytest",
        "SECURITY.md",
        "CODE_OF_CONDUCT.md",
        "has_discussions",
    ],
)
def test_contributing_contains(needle: str) -> None:
    assert needle in _read("CONTRIBUTING.md"), f"AC-005: CONTRIBUTING.md lacks {needle!r}"


def test_code_of_conduct_has_contact() -> None:
    assert "conduct@artalized.com" in _read("CODE_OF_CONDUCT.md"), "AC-002: no conduct contact"


def test_security_policy_names_private_reporting() -> None:
    assert "security/advisories" in _read("SECURITY.md"), "AC-002: no private reporting route"


@pytest.mark.parametrize("relative_path", ["CLA.md", "signatures/cla.json", ".github/workflows/cla.yml"])
def test_the_platform_asks_for_no_cla(relative_path: str) -> None:
    """REQ-PLATFORM-080 AC-002: the CLA moved to the client repository; the platform is DCO-only."""
    assert not (_REPO_ROOT / relative_path).exists(), f"{relative_path} must not be in the platform repository"


def test_contributing_asks_for_no_cla() -> None:
    text = _read("CONTRIBUTING.md")
    assert "Contributor License Agreement" not in text and "CLA.md" not in text


def test_issue_config_blocks_blank_issues_and_routes_contacts() -> None:
    config = _load_yaml(".github/ISSUE_TEMPLATE/config.yml")
    urls = [link["url"] for link in config["contact_links"]]
    assert config["blank_issues_enabled"] is False, "AC-005: blank issues must be disabled"
    assert any("discussions" in url for url in urls), "AC-005: no Discussions contact link"
    assert any("security" in url for url in urls), "AC-005: no security contact link"


@pytest.mark.parametrize(
    "relative_path",
    [".github/ISSUE_TEMPLATE/bug_report.yml", ".github/ISSUE_TEMPLATE/feature_request.yml"],
)
def test_issue_forms_parse(relative_path: str) -> None:
    assert isinstance(_load_yaml(relative_path), dict), f"AC-005: {relative_path} is not valid YAML"


def test_pull_request_template_mentions_sign_off_only() -> None:
    text = _read(".github/pull_request_template.md")
    assert "Signed-off-by" in text or "git commit -s" in text, "AC-005: no DCO reminder"
    assert "CLA" not in text, "REQ-PLATFORM-080 AC-002: the platform asks for no CLA"


@pytest.mark.parametrize("relative_path", _NEW_FILES)
def test_new_files_are_public_safe(relative_path: str) -> None:
    text = _read(relative_path).lower()
    leaked = [marker for marker in _INTERNAL_MARKERS if marker in text]
    assert not leaked, f"AC-007: {relative_path} leaks internal markers {leaked}"
