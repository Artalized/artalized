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

"""Repository-side invariants for the public-beta advertisement (REQ-PLATFORM-066).

Covers `doc/beta.md` (promise, evidenced known limits, 1.0 exit checklist) and the README's
first-screen "Public beta" line. The artalized.com hero label lives in the separate website
project and is verified there as a manual test case.
"""

import re
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_README = _REPO_ROOT / "README.md"
_BETA_DOC = _REPO_ROOT / "doc" / "beta.md"

_FIRST_SCREEN_LINES = 15
"""How many non-empty README lines count as the "first screen" a visitor sees unscrolled."""

_PLACEHOLDER_PATTERNS = (
    re.compile(r"\$\{"),
    re.compile(r"\{\{"),
    re.compile(r"\}\}"),
    re.compile(r"<[A-Z][A-Z_]*>"),
)
_MARKDOWN_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
_HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*$", re.MULTILINE)


def _readme_first_screen(readme_text: str) -> str:
    non_empty_lines = [line for line in readme_text.splitlines() if line.strip()]
    return "\n".join(non_empty_lines[:_FIRST_SCREEN_LINES])


def _github_slug(heading: str) -> str:
    """Mirror GitHub's heading-anchor rule: lowercase, drop punctuation, spaces to hyphens."""
    lowered = heading.strip().lower()
    without_punctuation = re.sub(r"[^\w\- ]", "", lowered)
    return without_punctuation.replace(" ", "-")


def _beta_doc() -> str:
    return _BETA_DOC.read_text(encoding="utf-8")


def _section(document: str, heading: str) -> str:
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", document, re.S | re.M)
    assert match, f"doc/beta.md has no '## {heading}' section"
    return _unwrapped(match.group(1))


def _unwrapped(text: str) -> str:
    """Join hard-wrapped Markdown lines so a phrase split across a line break still matches."""
    return re.sub(r"\n[ \t]+(?!- )", " ", text)


def test_readme_first_screen_says_public_beta_and_links_beta_doc() -> None:
    first_screen = _readme_first_screen(_README.read_text(encoding="utf-8"))

    assert "Public beta" in first_screen
    assert "](doc/beta.md)" in first_screen


def test_beta_doc_states_what_beta_promises() -> None:
    promises = _section(_beta_doc(), "What beta promises")

    for contract in ("server API", "pack format", "pipeline schema"):
        assert contract in promises
    assert "versioned" in promises
    assert "REQ-PLATFORM-056" in promises
    assert "any minor version" in promises
    assert "](../CHANGELOG.md)" in promises
    assert "Nothing else is guaranteed stable" in promises


def test_beta_doc_lists_known_limits_with_evidence_links() -> None:
    limits = _section(_beta_doc(), "Known limits")

    assert "git.commit" in limits and "fs.change" in limits
    assert "](nodes/watch.md#" in limits
    assert "can use more tokens than" in limits
    assert "`https` address" in limits


def test_beta_doc_quotes_no_cost_figure() -> None:
    """Costs are compared in words only, and never as a saving (owner decision 2026-12-28)."""
    document = _unwrapped(_beta_doc())

    assert not re.search(r"\d+% (?:more|fewer) tokens", document)
    prose = _MARKDOWN_LINK.sub("", document).lower()
    for reduction_claim in ("reduction", "fewer tokens", "saves tokens"):
        assert reduction_claim not in prose


def test_beta_doc_carries_the_1_0_exit_checklist() -> None:
    checklist = _section(_beta_doc(), "Exit checklist for 1.0")
    items = [line for line in checklist.splitlines() if line.startswith("- [ ] ")]
    joined = "\n".join(items)

    assert len(items) >= 3
    assert "known limit" in joined and "permanent limit" in joined
    assert "public contracts" in joined and "declared stable" in joined
    assert "cost figure from a measured run is published" in joined


@pytest.mark.parametrize(
    "surface",
    ["doc/beta.md", "README beta line"],
)
def test_beta_surfaces_render_no_placeholder_syntax(surface: str) -> None:
    if surface == "doc/beta.md":
        text = _beta_doc()
    else:
        readme = _README.read_text(encoding="utf-8")
        text = "\n".join(line for line in readme.splitlines() if "Public beta" in line)
        assert text, "README has no 'Public beta' line"

    for pattern in _PLACEHOLDER_PATTERNS:
        assert not pattern.search(text), f"{surface} contains placeholder syntax {pattern.pattern}"


def test_every_relative_link_in_beta_doc_resolves() -> None:
    links = _MARKDOWN_LINK.findall(_beta_doc())
    relative_links = [link for link in links if not re.match(r"[a-z]+:", link)]

    assert relative_links
    for link in relative_links:
        path_part, _, anchor = link.partition("#")
        target = (_BETA_DOC.parent / path_part).resolve() if path_part else _BETA_DOC
        assert target.exists(), f"doc/beta.md links to missing {link}"
        if anchor and target.suffix == ".md":
            slugs = {_github_slug(h) for h in _HEADING.findall(target.read_text("utf-8"))}
            assert anchor in slugs, f"doc/beta.md links to missing anchor {link}"


def test_beta_doc_names_the_release_stage_switch() -> None:
    text = _beta_doc()

    assert "AppVersionInfo.releaseStage" in text
    assert "app_version_info.dart" in text
