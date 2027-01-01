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

"""REQ-PLATFORM-035: the engine locates its own pack source."""

import os
import types
from pathlib import Path

import pytest

import artalized_pipeline.platform_root as platform_root
from artalized_pipeline.platform_root import (
    PackSourceUnusable,
    PlatformRootLayer,
    PlatformRootNotFound,
    locate_platform_root,
    resolve_platform_root,
    validate_pack_source,
)


class TestResolvePlatformRoot:
    def test_returns_nearest_ancestor_holding_the_pack_source(self, tmp_path: Path) -> None:
        root = tmp_path / "checkout"
        (root / "packs" / "alpha").mkdir(parents=True)
        module_dir = root / "pipeline" / "artalized_pipeline"
        module_dir.mkdir(parents=True)

        assert resolve_platform_root(module_dir) == root

    def test_prefers_the_nearest_ancestor_over_a_higher_one(self, tmp_path: Path) -> None:
        outer = tmp_path / "outer"
        (outer / "packs").mkdir(parents=True)
        inner = outer / "nested" / "checkout"
        (inner / "packs").mkdir(parents=True)
        module_dir = inner / "pipeline" / "artalized_pipeline"
        module_dir.mkdir(parents=True)

        assert resolve_platform_root(module_dir) == inner

    def test_defaults_to_the_running_module_location_not_the_cwd(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A working directory with its own packs/ must not influence resolution.
        (tmp_path / "packs").mkdir()
        monkeypatch.chdir(tmp_path)

        resolved = resolve_platform_root()

        assert resolved != tmp_path
        assert (resolved / "packs").is_dir()
        assert Path(platform_root.__file__).resolve().is_relative_to(resolved)

    def test_missing_pack_source_names_searched_locations_and_the_override(
        self, tmp_path: Path
    ) -> None:
        module_dir = tmp_path / "isolated" / "artalized_pipeline"
        module_dir.mkdir(parents=True)

        with pytest.raises(PlatformRootNotFound) as excinfo:
            # The filesystem root is walked too, so the search only fails when no
            # ancestor carries packs/ -- start from a subtree under a tmp root.
            resolve_platform_root(module_dir)

        message = str(excinfo.value)
        assert str(module_dir) in message
        assert "--artalized-root" in message
        assert module_dir in excinfo.value.searched


class TestValidatePackSource:
    def test_accepts_a_root_with_a_readable_pack_directory(self, tmp_path: Path) -> None:
        (tmp_path / "packs").mkdir()

        assert validate_pack_source(tmp_path) == tmp_path / "packs"

    def test_refuses_a_root_without_a_pack_directory(self, tmp_path: Path) -> None:
        with pytest.raises(PackSourceUnusable) as excinfo:
            validate_pack_source(tmp_path)

        assert "packs/" in str(excinfo.value)

    @pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses directory permissions")
    def test_refuses_a_root_whose_pack_directory_is_unreadable(self, tmp_path: Path) -> None:
        pack_source = tmp_path / "packs"
        pack_source.mkdir()
        pack_source.chmod(0o000)
        try:
            with pytest.raises(PackSourceUnusable) as excinfo:
                validate_pack_source(tmp_path)
        finally:
            pack_source.chmod(0o755)

        assert "unreadable" in str(excinfo.value)


class TestLocatePlatformRoot:
    @staticmethod
    def _stub_packs(monkeypatch: pytest.MonkeyPatch, package_dir: Path, source: Path | None):
        stub = types.SimpleNamespace(
            __file__=str(package_dir / "__init__.py"), pack_source=lambda: source
        )
        monkeypatch.setattr(platform_root, "_artalized_packs", stub)

    def test_vendored_layer(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        package_dir = tmp_path / "artalized_packs"
        (package_dir / "packs").mkdir(parents=True)
        self._stub_packs(monkeypatch, package_dir, package_dir / "packs")

        resolution = locate_platform_root()

        assert resolution.layer is PlatformRootLayer.VENDORED
        assert resolution.root == package_dir
        assert resolution.pack_source == package_dir / "packs"
        assert "vendored" in resolution.layer.label

    def test_checkout_layer(self, tmp_path: Path) -> None:
        root = tmp_path / "checkout"
        (root / "packs").mkdir(parents=True)
        module_dir = root / "pipeline" / "artalized_pipeline"
        module_dir.mkdir(parents=True)

        resolution = locate_platform_root(start=module_dir)

        assert resolution.layer is PlatformRootLayer.CHECKOUT
        assert resolution.root == root

    def test_explicit_layer_wins_over_vendored(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        package_dir = tmp_path / "artalized_packs"
        (package_dir / "packs").mkdir(parents=True)
        self._stub_packs(monkeypatch, package_dir, package_dir / "packs")
        explicit = tmp_path / "explicit"
        (explicit / "packs").mkdir(parents=True)

        resolution = locate_platform_root(explicit_root=explicit)

        assert resolution.layer is PlatformRootLayer.EXPLICIT
        assert resolution.root == explicit

    def test_unusable_explicit_root_does_not_fall_through(self, tmp_path: Path) -> None:
        with pytest.raises(PackSourceUnusable):
            locate_platform_root(explicit_root=tmp_path / "nowhere")

    def test_not_found_lists_vendored_candidate_then_walked_directories(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        package_dir = tmp_path / "artalized_packs"
        package_dir.mkdir()
        self._stub_packs(monkeypatch, package_dir, None)
        # Force the walk to start in a tree without packs/ by shadowing __file__.
        walk_dir = tmp_path / "bare" / "engine"
        walk_dir.mkdir(parents=True)
        monkeypatch.setattr(platform_root, "__file__", str(walk_dir / "platform_root.py"))
        monkeypatch.setattr(platform_root.Path, "is_dir", lambda self: False, raising=True)

        with pytest.raises(PlatformRootNotFound) as caught:
            locate_platform_root()

        searched = caught.value.searched
        assert searched[0] == package_dir.resolve() / "packs"
        assert searched[1] == walk_dir.resolve()
        assert walk_dir.resolve().parent in searched
        assert caught.value.vendored_note == "artalized-packs carries no vendored packs/ directory"

    def test_not_found_without_artalized_packs_notes_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(platform_root, "_artalized_packs", None)
        monkeypatch.setattr(platform_root.Path, "is_dir", lambda self: False, raising=True)

        with pytest.raises(PlatformRootNotFound) as caught:
            locate_platform_root()

        assert caught.value.vendored_note == "artalized-packs is not installed in this environment"

    def test_resolve_platform_root_matches_locate(self) -> None:
        assert resolve_platform_root() == locate_platform_root().root
