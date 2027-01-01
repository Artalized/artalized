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

"""Tests for the shared, content-addressed pack fetch cache (REQ-PLATFORM-040)."""

import json
import os
import stat
from pathlib import Path

import pytest

from artalized_pipeline.pack_cache import (
    PACK_CACHE_ENV_VAR,
    clear_pack_cache,
    materialize_cached_pack,
    pack_cache_root,
    read_cached_pack,
    write_cached_pack,
)

_MANIFEST_FILENAME = "manifest.json"
_ARTIFACT_IDENTITY = "sha256:" + "1" * 64
_GIT_IDENTITY = "git:" + "a" * 40


def _make_pack_dir(root: Path, name: str = "sample-pack") -> Path:
    pack_dir = root / name
    pack_dir.mkdir(parents=True)
    (pack_dir / _MANIFEST_FILENAME).write_text(
        json.dumps({"name": name, "version": "1.0.0", "supported_artalized_version": ">=0.1.0"})
    )
    (pack_dir / "pipelines").mkdir()
    (pack_dir / "pipelines" / "sample.yaml").write_text("name: sample\n")
    return pack_dir


# ---------------------------------------------------------------------------
# TestPackCacheRoot -- AC-005 (discoverable location)
# ---------------------------------------------------------------------------


class TestPackCacheRoot:
    def test_defaults_to_xdg_cache_home_when_set(self, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.delenv(PACK_CACHE_ENV_VAR, raising=False)
        monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg-cache"))

        assert pack_cache_root() == tmp_path / "xdg-cache" / "artalized" / "packs"

    def test_falls_back_to_dot_cache_when_xdg_cache_home_unset(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.delenv(PACK_CACHE_ENV_VAR, raising=False)
        monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)

        assert pack_cache_root() == tmp_path / ".cache" / "artalized" / "packs"

    def test_artalized_pack_cache_env_var_overrides_everything(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        override = tmp_path / "custom-cache-location"
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(override))
        monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg-cache"))

        assert pack_cache_root() == override

    def test_root_is_computed_without_creating_anything(self, monkeypatch, tmp_path: Path) -> None:
        """Discoverability must work even when nothing has ever been cached."""
        target = tmp_path / "never-created"
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(target))

        resolved = pack_cache_root()

        assert resolved == target
        assert not target.exists()


# ---------------------------------------------------------------------------
# TestReadWriteRoundTrip -- AC-002 (byte-identical hit)
# ---------------------------------------------------------------------------


class TestReadWriteRoundTrip:
    def test_read_before_any_write_is_a_miss(self, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))

        assert read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None

    def test_write_then_read_returns_the_cached_entry(self, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")

        write_cached_pack(_ARTIFACT_IDENTITY, source)
        cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)

        assert cached is not None
        assert (cached / _MANIFEST_FILENAME).is_file()

    def test_materialized_copy_is_byte_identical_to_the_source(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        staging_root = tmp_path / "staging"
        staging_root.mkdir()

        materialized = materialize_cached_pack(cached, "sample-pack", staging_root)

        for relative in ("manifest.json", "pipelines/sample.yaml"):
            assert (materialized / relative).read_bytes() == (source / relative).read_bytes()

    def test_materialize_leaves_the_shared_cache_entry_untouched(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        """A caller may freely mutate what `fetch_pack` returns on a hit.

        The materialized copy in `staging_root` is the caller's own, exactly
        as it is on a miss -- mutating it must never reach back into the
        shared cache entry other concurrent installs read from.
        """
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        staging_root = tmp_path / "staging"
        staging_root.mkdir()
        materialized = materialize_cached_pack(cached, "sample-pack", staging_root)

        (materialized / "manifest.json").write_text("tampered")

        still_cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        assert json.loads((still_cached / "manifest.json").read_text())["name"] == "sample-pack"

    def test_a_second_write_for_the_same_identity_is_a_silent_no_op(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        first_source = _make_pack_dir(tmp_path / "first", name="sample-pack")
        write_cached_pack(_ARTIFACT_IDENTITY, first_source)
        first_cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        recorded_mtime = (first_cached / _MANIFEST_FILENAME).stat().st_mtime_ns

        second_source = _make_pack_dir(tmp_path / "second", name="sample-pack")
        (second_source / _MANIFEST_FILENAME).write_text(
            json.dumps(
                {
                    "name": "sample-pack",
                    "version": "2.0.0",
                    "supported_artalized_version": ">=0.1.0",
                }
            )
        )
        write_cached_pack(_ARTIFACT_IDENTITY, second_source)

        cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        assert (cached / _MANIFEST_FILENAME).stat().st_mtime_ns == recorded_mtime
        assert json.loads((cached / _MANIFEST_FILENAME).read_text())["version"] == "1.0.0"

    def test_artifact_and_git_identities_occupy_separate_entries(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")

        write_cached_pack(_ARTIFACT_IDENTITY, source)

        assert (
            read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is not None
        )
        assert read_cached_pack(_GIT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None


# ---------------------------------------------------------------------------
# TestFailsToAFetch -- AC-004 (miss, corruption, unwritable location)
# ---------------------------------------------------------------------------


class TestFailsToAFetch:
    def test_corrupt_entry_missing_manifest_reads_as_a_miss(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        cache_root = tmp_path / "cache"
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(cache_root))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        cached = read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME)
        (cached / _MANIFEST_FILENAME).unlink()

        assert read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None

    def test_write_to_an_unwritable_cache_root_does_not_raise(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        if os.geteuid() == 0:
            pytest.skip("root ignores directory permission bits")
        unwritable_parent = tmp_path / "locked"
        unwritable_parent.mkdir()
        unwritable_parent.chmod(stat.S_IRUSR | stat.S_IXUSR)
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(unwritable_parent / "cache"))
        source = _make_pack_dir(tmp_path / "src")

        try:
            write_cached_pack(_ARTIFACT_IDENTITY, source)  # must not raise
        finally:
            unwritable_parent.chmod(stat.S_IRWXU)

    def test_read_from_an_unreadable_cache_root_is_a_miss_not_a_raise(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        if os.geteuid() == 0:
            pytest.skip("root ignores directory permission bits")
        cache_root = tmp_path / "cache"
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(cache_root))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        entry_kind_dir = cache_root / "sha256"
        entry_kind_dir.chmod(stat.S_IRUSR)  # readable but not searchable (no +x)

        try:
            assert (
                read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None
            )
        finally:
            entry_kind_dir.chmod(stat.S_IRWXU)

    def test_write_when_source_directory_vanishes_does_not_raise(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        """A defensive proof that a write-time filesystem surprise still falls back cleanly."""
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        vanished = tmp_path / "never-existed"

        write_cached_pack(_ARTIFACT_IDENTITY, vanished)  # must not raise

        assert read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None


# ---------------------------------------------------------------------------
# TestClearPackCache -- AC-005 (safe to clear at any time)
# ---------------------------------------------------------------------------


class TestClearPackCache:
    def test_clear_removes_every_entry(self, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        assert (
            read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is not None
        )

        clear_pack_cache()

        assert not pack_cache_root().exists()
        assert read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is None

    def test_clear_of_a_never_populated_cache_is_a_silent_no_op(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "never-populated"))

        clear_pack_cache()  # must not raise

    def test_a_fresh_fetch_after_clearing_populates_the_cache_again(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        """AC-005: clearing never breaks anything -- the next write simply repopulates."""
        monkeypatch.setenv(PACK_CACHE_ENV_VAR, str(tmp_path / "cache"))
        source = _make_pack_dir(tmp_path / "src")
        write_cached_pack(_ARTIFACT_IDENTITY, source)
        clear_pack_cache()

        write_cached_pack(_ARTIFACT_IDENTITY, source)

        assert (
            read_cached_pack(_ARTIFACT_IDENTITY, manifest_filename=_MANIFEST_FILENAME) is not None
        )
