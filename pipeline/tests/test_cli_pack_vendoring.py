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

"""CLI surface for vendoring a fetched pack (REQ-PLATFORM-037).

Covers `vendor-pack`, `pack-diff`, `pack-vendor-update`, and install-packs'
awareness that a vendored declaration is never re-fetched or overwritten
(AC-001).
"""

import json
import shutil
from pathlib import Path

import pytest

from artalized_pipeline.cli import main
from artalized_pipeline.pack_resolution import authored_pack_root
from artalized_pipeline.pack_vendoring import is_vendored_pack, pristine_pack_root
from tests.test_pack_sources import make_pack_dir, make_pack_tarball

pytestmark = pytest.mark.skipif(
    shutil.which("git") is None, reason="requires the git CLI for merge-file"
)


def _make_workspace_with_artalized(workspace: Path) -> None:
    (workspace / ".artalized").mkdir()


def _make_pack(artalized_root: Path, name: str) -> None:
    pack_dir = artalized_root / "packs" / name
    pack_dir.mkdir(parents=True)
    manifest = {"name": name, "supported_artalized_version": "0.1.0"}
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def _write_deps(artalized_dir: Path, data: dict) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(json.dumps(data))


def _publish_pack_tarball(
    tmp_path: Path,
    pack_name: str,
    body: str = "name: sample\n",
    version: str = "1.0.0",
) -> tuple[str, str]:
    """Publish a pack as a tarball on local file hosting; return (url, sha256).

    Republishing the same name (a version bump on an already-published pack)
    replaces the source directory first, matching what an author moving a
    release actually does.
    """
    shutil.rmtree(tmp_path / "authored" / pack_name, ignore_errors=True)
    pack_dir = make_pack_dir(tmp_path / "authored", pack_name, ">=0.1.0", version)
    (pack_dir / "pipelines" / "sample.yaml").write_text(body)
    archive = tmp_path / "published" / f"{pack_name}-{version}-{len(body)}.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    digest = make_pack_tarball(pack_dir, archive)
    return archive.as_uri(), digest


def test_pack_vendor_update_names_a_referenced_pack_as_read_in_place(
    tmp_path, monkeypatch, capsys
) -> None:
    """A referenced pack has a git and ref but no origin to reconcile: say so (REQ-PLATFORM-070)."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                {
                    "name": "ref-pack",
                    "git": "https://example.invalid/ref-pack.git",
                    "ref": "a" * 40,
                    "checkout": "../ref-pack",
                }
            ]
        },
    )
    monkeypatch.setattr("sys.argv", ["artalized", "pack-vendor-update", str(workspace), "ref-pack"])

    with pytest.raises(SystemExit) as exit_info:
        main()

    assert exit_info.value.code == 1
    error = capsys.readouterr().err
    assert "referenced pack" in error
    assert "no origin" not in error


def _install_and_vendor(
    tmp_path: Path, monkeypatch, local_artifact_origins, pack_name: str = "branch-ops"
) -> tuple[Path, Path]:
    """Install `pack_name` from a local artifact origin, then vendor it.

    Returns `(workspace, artalized_root)`.
    """
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url, digest = _publish_pack_tarball(tmp_path, pack_name)
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": pack_name, "origin": url, "sha256": digest}]},
    )

    monkeypatch.setattr(
        "sys.argv",
        ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
    )
    main()

    monkeypatch.setattr("sys.argv", ["artalized", "vendor-pack", str(workspace), pack_name])
    main()

    return workspace, artalized_root


class TestVendorPackCommand:
    def test_vendors_a_fetched_pack(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, _ = _install_and_vendor(tmp_path, monkeypatch, local_artifact_origins)

        assert is_vendored_pack(workspace, "branch-ops")
        assert authored_pack_root(workspace, "branch-ops").is_dir()
        assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()
        out = capsys.readouterr().out
        assert "Vendored 'branch-ops'" in out

    def test_refuses_a_pack_that_was_never_fetched(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace = tmp_path / "ws"
        workspace.mkdir()
        _make_workspace_with_artalized(workspace)

        monkeypatch.setattr("sys.argv", ["artalized", "vendor-pack", str(workspace), "ghost"])
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert "no fetched pack" in capsys.readouterr().err


class TestInstallPacksSkipsVendoredPacks:
    def test_reinstall_after_vendoring_does_not_delete_or_overwrite(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, artalized_root = _install_and_vendor(
            tmp_path, monkeypatch, local_artifact_origins
        )
        authored = authored_pack_root(workspace, "branch-ops")
        (authored / "LOCAL_FIX.txt").write_text("keep me\n")

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
            ],
        )
        main()  # must not raise, must not touch the authored copy

        assert (authored / "LOCAL_FIX.txt").read_text() == "keep me\n"
        out = capsys.readouterr().out
        assert "branch-ops" in out
        assert "vendored" in out.lower()

    def test_named_install_of_a_vendored_pack_is_reported_not_attempted(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, artalized_root = _install_and_vendor(
            tmp_path, monkeypatch, local_artifact_origins
        )

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
                "--packs",
                "branch-ops",
            ],
        )
        main()

        out = capsys.readouterr().out
        assert "vendored" in out.lower()


class TestPackDiffCommand:
    def test_reports_no_divergence_right_after_vendoring(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, _ = _install_and_vendor(tmp_path, monkeypatch, local_artifact_origins)
        capsys.readouterr()

        monkeypatch.setattr("sys.argv", ["artalized", "pack-diff", str(workspace), "branch-ops"])
        main()

        assert "no divergence" in capsys.readouterr().out

    def test_reports_a_local_edit(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, _ = _install_and_vendor(tmp_path, monkeypatch, local_artifact_origins)
        (authored_pack_root(workspace, "branch-ops") / "pipelines" / "sample.yaml").write_text(
            "name: fixed\n"
        )
        capsys.readouterr()

        monkeypatch.setattr("sys.argv", ["artalized", "pack-diff", str(workspace), "branch-ops"])
        main()

        out = capsys.readouterr().out
        assert "+name: fixed" in out

    def test_refuses_a_pack_that_is_not_vendored(self, tmp_path: Path, monkeypatch, capsys) -> None:
        workspace = tmp_path / "ws"
        workspace.mkdir()
        _make_workspace_with_artalized(workspace)

        monkeypatch.setattr("sys.argv", ["artalized", "pack-diff", str(workspace), "ghost"])
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert "not a vendored pack" in capsys.readouterr().err


class TestPackVendorUpdateCommand:
    def test_refuses_without_a_declared_origin(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, _ = _install_and_vendor(tmp_path, monkeypatch, local_artifact_origins)
        # Remove the declaration -- nothing to reconcile against.
        (workspace / ".artalized" / "dependencies.json").write_text(json.dumps({"packs": []}))

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "pack-vendor-update", str(workspace), "branch-ops"],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert "no origin declared" in capsys.readouterr().err

    def test_clean_update_from_a_bumped_declaration(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace, _ = _install_and_vendor(tmp_path, monkeypatch, local_artifact_origins)

        # Publish a new revision and repoint the declaration at it.
        url, digest = _publish_pack_tarball(
            tmp_path, "branch-ops", body="name: sample\nupdated: true\n", version="1.1.0"
        )
        _write_deps(
            workspace / ".artalized",
            {"packs": [{"name": "branch-ops", "origin": url, "sha256": digest}]},
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "pack-vendor-update", str(workspace), "branch-ops"],
        )
        main()

        out = capsys.readouterr().out
        assert "Updated" in out or "Added" in out
        merged = (
            authored_pack_root(workspace, "branch-ops") / "pipelines" / "sample.yaml"
        ).read_text()
        assert "updated: true" in merged
        assert (
            pristine_pack_root(workspace, "branch-ops") / "pipelines" / "sample.yaml"
        ).read_text() == "name: sample\nupdated: true\n"
