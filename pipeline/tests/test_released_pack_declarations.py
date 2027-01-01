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

"""git-ops and github-ops are released packs, not platform packs (REQ-PACK-024).

Both packs live in their own repositories (Artalized/git-ops, Artalized/github-ops) and
install as signed `.tar.gz` release artifacts. This module pins the platform side of that
move without touching the network:

- neither pack, nor its pack-specific tests, is left in this repository, and no platform
  pack source resolves either one as first-party;
- this repository's own workspace declares git-ops by its released origin, and the demo
  declares both, each as a complete signed block whose signature verifies offline against
  the committed Artalized publisher key -- the exact check `install-packs` runs before it
  fetches anything.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline.pack_resolution import list_pack_source_names
from artalized_pipeline.pack_sources import ArtifactOrigin, parse_origin
from artalized_pipeline.publisher_signing import (
    load_trust_policy,
    pack_statement,
    parse_declared_signature,
    verify,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
RELEASED_PACKS = ("git-ops", "github-ops")
ARTALIZED_PUBLISHER = "artalized"
_MOVED_TESTS = (
    "pipeline/tests/test_git_ops_pipelines.py",
    "pipeline/tests/test_github_ops_pipelines.py",
    "pipeline/tests/e2e/test_git_rebase_e2e_engine.py",
    "pipeline/tests/e2e/test_git_optimize_e2e_engine.py",
)


def _repository_declaration() -> list:
    return json.loads((REPO_ROOT / ".artalized" / "dependencies.json").read_text())["packs"]


def _demo_declaration() -> list:
    return json.loads((REPO_ROOT / "demo" / "released-packs.json").read_text())["packs"]


def _assert_signed_release_block(entry: dict, trust_dir: Path) -> None:
    """The entry is a full release block whose signature verifies against *trust_dir*."""
    assert set(entry) == {"name", "origin", "sha256", "publisher", "signature"}, entry
    assert entry["publisher"] == ARTALIZED_PUBLISHER
    origin = parse_origin(entry)
    assert isinstance(origin, ArtifactOrigin)
    assert origin.url.startswith(f"https://github.com/Artalized/{entry['name']}/releases/download/")
    outcome = verify(
        "pack",
        entry["name"],
        parse_declared_signature(entry),
        lambda: pack_statement(entry["publisher"], entry["name"], origin.url, origin.identity()),
        load_trust_policy(trust_dir),
    )
    assert outcome.status == "verified"
    assert outcome.publisher_id == ARTALIZED_PUBLISHER


class TestThePacksLeftThePlatform:
    @pytest.mark.parametrize("pack", RELEASED_PACKS)
    def test_the_pack_directory_is_gone(self, pack: str) -> None:
        assert not (REPO_ROOT / "packs" / pack).exists()

    def test_the_platform_pack_source_ships_neither(self) -> None:
        shipped = list_pack_source_names(REPO_ROOT / "packs")
        assert not set(RELEASED_PACKS) & set(shipped)

    @pytest.mark.parametrize("relative", _MOVED_TESTS)
    def test_the_pack_specific_tests_moved_with_the_packs(self, relative: str) -> None:
        assert not (REPO_ROOT / relative).exists()

    def test_the_repository_declares_git_ops_by_origin_not_by_bare_name(self) -> None:
        declared = _repository_declaration()
        assert "git-ops" not in declared
        assert "github-ops" not in declared
        (entry,) = [
            item for item in declared if isinstance(item, dict) and item.get("name") == "git-ops"
        ]
        _assert_signed_release_block(entry, REPO_ROOT / ".artalized")


class TestTheDemoDeclaresTheReleases:
    def test_the_demo_declares_both_releases(self) -> None:
        assert [entry["name"] for entry in _demo_declaration()] == list(RELEASED_PACKS)

    @pytest.mark.parametrize("pack", RELEASED_PACKS)
    def test_each_block_verifies_against_the_demo_trust_file(
        self, pack: str, tmp_path: Path
    ) -> None:
        (entry,) = [item for item in _demo_declaration() if item["name"] == pack]
        trust_dir = tmp_path / ".artalized"
        trust_dir.mkdir()
        (trust_dir / "trusted-publishers.json").write_text(
            (REPO_ROOT / "demo" / "trusted-publishers.json").read_text()
        )

        _assert_signed_release_block(entry, trust_dir)

    def test_the_demo_and_the_repository_pin_the_same_git_ops_release(self) -> None:
        (repository_entry,) = [
            item
            for item in _repository_declaration()
            if isinstance(item, dict) and item.get("name") == "git-ops"
        ]
        (demo_entry,) = [item for item in _demo_declaration() if item["name"] == "git-ops"]
        assert demo_entry == repository_entry

    def test_the_demo_and_the_repository_trust_the_same_publisher_key(self) -> None:
        demo_trust = json.loads((REPO_ROOT / "demo" / "trusted-publishers.json").read_text())
        repository_trust = json.loads(
            (REPO_ROOT / ".artalized" / "trusted-publishers.json").read_text()
        )
        assert demo_trust == repository_trust
        public_key = demo_trust["publishers"][ARTALIZED_PUBLISHER]["public_key"]
        assert public_key in (REPO_ROOT / "doc" / "installation.md").read_text()
