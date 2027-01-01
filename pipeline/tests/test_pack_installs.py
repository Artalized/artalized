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

"""The workspace record of which revision of each pack is installed."""

import json
from pathlib import Path

import pytest

from artalized_pipeline.deploy import (
    DeploymentError,
    PackVersionError,
    parse_pack_version,
    read_pack_version,
)
from artalized_pipeline.pack_installs import (
    INSTALL_INDEX_VERSION,
    PackInstallIndexError,
    PackInstallRecord,
    install_index_path,
    read_pack_installs,
    write_pack_installs,
)
from artalized_pipeline.pack_sources import ArtifactOrigin, GitOrigin


def _make_installed_pack(workspace: Path, name: str) -> None:
    """Create a fetched pack directory: the install index records fetched packs."""
    (workspace / ".artalized" / "packs-fetched" / name).mkdir(parents=True, exist_ok=True)


class TestReadPackVersion:
    """`version` is mandatory on the install path and must be a plain version."""

    def test_returns_the_declared_version(self, tmp_path: Path) -> None:
        pack = tmp_path / "acme"
        pack.mkdir()
        (pack / "manifest.json").write_text(json.dumps({"name": "acme", "version": "2.3.1"}))

        assert read_pack_version(pack, "acme") == "2.3.1"

    def test_refuses_a_manifest_without_a_version(self, tmp_path: Path) -> None:
        pack = tmp_path / "acme"
        pack.mkdir()
        (pack / "manifest.json").write_text(json.dumps({"name": "acme"}))

        with pytest.raises(PackVersionError) as excinfo:
            read_pack_version(pack, "acme")

        assert "acme" in str(excinfo.value)
        assert "version" in str(excinfo.value)

    def test_refuses_a_version_that_is_not_a_string(self, tmp_path: Path) -> None:
        pack = tmp_path / "acme"
        pack.mkdir()
        (pack / "manifest.json").write_text(json.dumps({"name": "acme", "version": 3}))

        with pytest.raises(PackVersionError):
            read_pack_version(pack, "acme")

    def test_refuses_a_comparator_range_as_a_version(self, tmp_path: Path) -> None:
        """A range cannot answer "which revision am I", so it is not a version."""
        pack = tmp_path / "acme"
        pack.mkdir()
        (pack / "manifest.json").write_text(json.dumps({"name": "acme", "version": ">=1.0.0"}))

        with pytest.raises(PackVersionError) as excinfo:
            read_pack_version(pack, "acme")

        assert "range" in str(excinfo.value)

    def test_refuses_a_missing_manifest(self, tmp_path: Path) -> None:
        pack = tmp_path / "acme"
        pack.mkdir()

        with pytest.raises(DeploymentError):
            read_pack_version(pack, "acme")


class TestParsePackVersion:
    def test_orders_by_major_minor_patch(self) -> None:
        assert parse_pack_version("1.2.3") > parse_pack_version("1.2.2")
        assert parse_pack_version("1.2") == parse_pack_version("1.2.0")

    def test_refuses_a_non_version(self) -> None:
        with pytest.raises(PackVersionError):
            parse_pack_version("latest")


class TestOriginIdentity:
    """The identity an install compares is the digest, never the location."""

    def test_artifact_identity_is_the_digest_alone(self) -> None:
        first = ArtifactOrigin(url="https://a.example/p.tar.gz", sha256="a" * 64)
        mirror = ArtifactOrigin(url="https://b.example/p.tar.gz", sha256="a" * 64)
        moved = ArtifactOrigin(url="https://a.example/p.tar.gz", sha256="b" * 64)

        assert first.identity() == mirror.identity()
        assert first.identity() != moved.identity()

    def test_git_identity_is_the_commit_alone(self) -> None:
        first = GitOrigin(repository="https://a.example/p.git", ref="c" * 40)
        mirror = GitOrigin(repository="https://b.example/p.git", ref="c" * 40)

        assert first.identity() == mirror.identity()
        assert first.identity().startswith("git:")


class TestInstallIndex:
    def test_absent_index_reads_as_nothing_recorded(self, tmp_path: Path) -> None:
        assert read_pack_installs(tmp_path) == {}

    def test_round_trips_a_record(self, tmp_path: Path) -> None:
        _make_installed_pack(tmp_path, "acme")

        write_pack_installs(
            tmp_path,
            {"acme": PackInstallRecord(version="1.2.0", source="sha256:" + "a" * 64)},
        )

        assert read_pack_installs(tmp_path) == {
            "acme": PackInstallRecord(version="1.2.0", source="sha256:" + "a" * 64)
        }

    def test_drops_a_record_whose_pack_namespace_is_gone(self, tmp_path: Path) -> None:
        """A hand-deleted pack stops claiming a revision the workspace lost."""
        _make_installed_pack(tmp_path, "acme")
        records = {
            "acme": PackInstallRecord(version="1.0.0", source="sha256:" + "a" * 64),
            "ghost": PackInstallRecord(version="1.0.0", source="sha256:" + "b" * 64),
        }

        write_pack_installs(tmp_path, records)

        assert set(read_pack_installs(tmp_path)) == {"acme"}

    def test_writes_a_stable_document(self, tmp_path: Path) -> None:
        _make_installed_pack(tmp_path, "acme")
        _make_installed_pack(tmp_path, "beta")
        records = {
            "beta": PackInstallRecord(version="2.0.0", source="git:" + "c" * 40),
            "acme": PackInstallRecord(version="1.0.0", source="sha256:" + "a" * 64),
        }

        write_pack_installs(tmp_path, records)
        first = install_index_path(tmp_path).read_bytes()
        write_pack_installs(tmp_path, records)

        assert install_index_path(tmp_path).read_bytes() == first
        document = json.loads(first)
        assert document["version"] == INSTALL_INDEX_VERSION
        assert list(document["packs"]) == ["acme", "beta"]

    def test_refuses_an_unreadable_index(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        install_index_path(tmp_path).write_text("{not json")

        with pytest.raises(PackInstallIndexError):
            read_pack_installs(tmp_path)

    def test_refuses_an_unrecognised_schema_version(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        install_index_path(tmp_path).write_text(
            json.dumps({"version": INSTALL_INDEX_VERSION + 1, "packs": {}})
        )

        with pytest.raises(PackInstallIndexError):
            read_pack_installs(tmp_path)

    def test_refuses_a_malformed_entry(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        install_index_path(tmp_path).write_text(
            json.dumps({"version": INSTALL_INDEX_VERSION, "packs": {"acme": "1.0.0"}})
        )

        with pytest.raises(PackInstallIndexError):
            read_pack_installs(tmp_path)
