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

"""Tests for pack_dependencies module (REQ-PLATFORM-020)."""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.pack_dependencies import (
    DeclaredPack,
    PackDeclarationState,
    PackDependencyError,
    classify_declared_packs,
    read_declared_packs,
    resolve_missing_packs,
)
from artalized_pipeline.pack_installs import PackInstallRecord, write_pack_installs
from artalized_pipeline.pack_sources import ArtifactOrigin, GitOrigin

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_deps(artalized_dir: Path, data: dict) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(json.dumps(data))


def _make_pack(artalized_root: Path, pack_name: str) -> None:
    (artalized_root / "packs" / pack_name).mkdir(parents=True)


def _make_installed_pack(workspace: Path, pack_name: str) -> None:
    """Create a fetched pack directory: a declared pack is installed there."""
    (workspace / ".artalized" / "packs-fetched" / pack_name).mkdir(parents=True)


def _names(declared: list[DeclaredPack]) -> list[str]:
    return [entry.name for entry in declared]


def _bare(*pack_names: str) -> list[DeclaredPack]:
    return [DeclaredPack(name) for name in pack_names]


# ---------------------------------------------------------------------------
# TestReadDeclaredPacks
# ---------------------------------------------------------------------------


class TestReadDeclaredPacks:
    def test_returns_none_when_file_absent(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)

        result = read_declared_packs(workspace)

        assert result is None

    def test_returns_empty_list_for_empty_packs(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": []})

        result = read_declared_packs(workspace)

        assert result == []

    def test_returns_declared_pack_names(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": ["alpha", "beta"]})

        result = read_declared_packs(workspace)

        assert result == [DeclaredPack("alpha"), DeclaredPack("beta")]

    def test_raises_on_invalid_json(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        artalized_dir = workspace / ".artalized"
        artalized_dir.mkdir(parents=True)
        (artalized_dir / "dependencies.json").write_text("{not valid json}")

        with pytest.raises(PackDependencyError, match="not valid JSON"):
            read_declared_packs(workspace)

    def test_raises_when_top_level_is_not_object(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        artalized_dir = workspace / ".artalized"
        artalized_dir.mkdir(parents=True)
        (artalized_dir / "dependencies.json").write_text('["alpha"]')

        with pytest.raises(PackDependencyError, match="JSON object"):
            read_declared_packs(workspace)

    def test_raises_when_packs_missing(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"other_field": "value"})

        with pytest.raises(PackDependencyError, match="packs"):
            read_declared_packs(workspace)

    def test_raises_when_packs_not_array(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": "alpha"})

        with pytest.raises(PackDependencyError, match="JSON array"):
            read_declared_packs(workspace)

    def test_raises_when_array_entry_is_not_string(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": ["alpha", 42]})

        with pytest.raises(PackDependencyError, match="non-empty string"):
            read_declared_packs(workspace)

    def test_raises_when_array_entry_is_empty_string(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": ["alpha", ""]})

        with pytest.raises(PackDependencyError, match="non-empty string"):
            read_declared_packs(workspace)

    def test_raises_when_previous_required_packs_key_is_used(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-047 AC-003: the previous key is refused, not read as empty."""
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"required_packs": ["alpha"]})

        with pytest.raises(PackDependencyError) as excinfo:
            read_declared_packs(workspace)

        message = str(excinfo.value)
        assert "required_packs" in message
        assert "'packs'" in message
        assert "rename" in message


# ---------------------------------------------------------------------------
# TestOriginBearingDeclarations
# ---------------------------------------------------------------------------


_DIGEST = "c" * 64
_COMMIT = "d" * 40


class TestOriginBearingDeclarations:
    def test_reads_artifact_origin_entry(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {
                "packs": [
                    {
                        "name": "branch-ops",
                        "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
                        "sha256": _DIGEST,
                    }
                ]
            },
        )

        result = read_declared_packs(workspace)

        assert result == [
            DeclaredPack(
                name="branch-ops",
                origin=ArtifactOrigin(
                    url="https://packs.example.com/branch-ops-1.2.0.tar.gz",
                    sha256=_DIGEST,
                ),
            )
        ]

    def test_reads_git_origin_entry(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {
                "packs": [
                    {
                        "name": "branch-ops",
                        "git": "https://github.com/example/branch-ops.git",
                        "ref": _COMMIT,
                    }
                ]
            },
        )

        result = read_declared_packs(workspace)

        assert result == [
            DeclaredPack(
                name="branch-ops",
                origin=GitOrigin(
                    repository="https://github.com/example/branch-ops.git", ref=_COMMIT
                ),
            )
        ]

    def test_mixed_bare_and_origin_entries_are_valid(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {
                "packs": [
                    "alpha",
                    {
                        "name": "branch-ops",
                        "origin": "https://packs.example.com/branch-ops.tar.gz",
                        "sha256": _DIGEST,
                    },
                ]
            },
        )

        result = read_declared_packs(workspace)

        assert _names(result) == ["alpha", "branch-ops"]
        assert result[0].origin is None
        assert result[1].origin is not None

    def test_object_entry_without_name_is_refused(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {"packs": [{"origin": "https://p.example.com/p.tar.gz"}]},
        )

        with pytest.raises(PackDependencyError, match="packs\\[0\\]"):
            read_declared_packs(workspace)

    def test_malformed_origin_names_the_entry_and_the_pack(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {"packs": ["alpha", {"name": "branch-ops", "origin": "https://p/p.tar.gz"}]},
        )

        with pytest.raises(PackDependencyError) as excinfo:
            read_declared_packs(workspace)

        message = str(excinfo.value)
        assert "packs[1]" in message
        assert "branch-ops" in message
        assert "sha256" in message

    def test_entry_that_is_neither_string_nor_object_is_refused(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": [["alpha"]]})

        with pytest.raises(PackDependencyError, match="non-empty"):
            read_declared_packs(workspace)

    def test_origin_bearing_pack_is_not_looked_up_in_local_source(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")
        declared = [
            DeclaredPack("alpha"),
            DeclaredPack(
                "branch-ops",
                ArtifactOrigin(url="https://packs.example.com/p.tar.gz", sha256=_DIGEST),
            ),
        ]

        result = resolve_missing_packs(declared, workspace, artalized_root)

        # "alpha" is a bare name: it resolves from the platform pack source at
        # run time and is never installed, so only the origin-bearing entry is
        # returned. It still had to exist locally -- see the raises tests below.
        assert _names(result) == ["branch-ops"]

    def test_installed_origin_bearing_pack_is_excluded(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _make_installed_pack(workspace, "branch-ops")
        artalized_root = tmp_path / "repo"
        declared = [
            DeclaredPack(
                "branch-ops",
                ArtifactOrigin(url="https://packs.example.com/p.tar.gz", sha256=_DIGEST),
            )
        ]

        result = resolve_missing_packs(declared, workspace, artalized_root)

        assert result == []


# ---------------------------------------------------------------------------
# TestDeclaredPackNameIsASinglePathSegment
# ---------------------------------------------------------------------------


class TestDeclaredPackNameIsASinglePathSegment:
    """bug-001: a declared name is joined into two directory trees and must not escape.

    A bare-name entry used to be constrained by having to match an in-tree
    pack; an origin-bearing name bypasses that allowlist deliberately, so the
    name itself is validated where every entry passes through.
    """

    @pytest.mark.parametrize(
        "name",
        ["../victim", "..", ".", "nested/pack", "sub\\pack", "-rf"],
    )
    def test_origin_bearing_entry_with_unsafe_name_is_refused(
        self, tmp_path: Path, name: str
    ) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {
                "packs": [
                    {
                        "name": name,
                        "origin": "https://packs.example.com/p.tar.gz",
                        "sha256": _DIGEST,
                    }
                ]
            },
        )

        with pytest.raises(PackDependencyError) as excinfo:
            read_declared_packs(workspace)

        message = str(excinfo.value)
        assert "packs[0]" in message
        assert repr(name) in message

    @pytest.mark.parametrize("name", ["../victim", "..", ".", "nested/pack", "-rf"])
    def test_bare_name_entry_with_unsafe_name_is_refused(self, tmp_path: Path, name: str) -> None:
        workspace = tmp_path / "ws"
        _write_deps(workspace / ".artalized", {"packs": [name]})

        with pytest.raises(PackDependencyError) as excinfo:
            read_declared_packs(workspace)

        assert "packs[0]" in str(excinfo.value)

    def test_ordinary_names_still_pass(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_deps(
            workspace / ".artalized",
            {"packs": ["branch-ops", "pack_2.0", "a.b"]},
        )

        assert _names(read_declared_packs(workspace)) == [
            "branch-ops",
            "pack_2.0",
            "a.b",
        ]


# ---------------------------------------------------------------------------
# TestResolveMissingPacks
# ---------------------------------------------------------------------------


class TestResolveMissingPacks:
    def test_bare_names_are_never_returned_as_missing(self, tmp_path: Path) -> None:
        # REQ-PLATFORM-031 AC-001: a bare name is a first-party pack. It
        # resolves from the platform pack source at run time and is never
        # installed, so nothing about it is ever "missing" for the installer.
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")
        _make_pack(artalized_root, "beta")

        result = resolve_missing_packs(_bare("alpha", "beta"), workspace, artalized_root)

        assert _names(result) == []

    def test_excludes_already_installed_packs(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _make_installed_pack(workspace, "alpha")
        # The platform ships neither name: an origin-bearing declaration that
        # shadows a platform pack is a separate, refused case (see
        # TestShadowedFirstPartyDeclaration).
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs").mkdir(parents=True)
        declared = [
            DeclaredPack(
                "alpha",
                ArtifactOrigin(url="https://packs.example.com/a.tar.gz", sha256=_DIGEST),
            ),
            DeclaredPack(
                "beta",
                ArtifactOrigin(url="https://packs.example.com/b.tar.gz", sha256=_DIGEST),
            ),
        ]

        result = resolve_missing_packs(declared, workspace, artalized_root)

        assert _names(result) == ["beta"]

    def test_returns_empty_list_when_all_installed(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _make_installed_pack(workspace, "alpha")
        _make_installed_pack(workspace, "beta")
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")
        _make_pack(artalized_root, "beta")

        result = resolve_missing_packs(_bare("alpha", "beta"), workspace, artalized_root)

        assert result == []

    def test_raises_when_pack_not_in_local_source(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")

        with pytest.raises(PackDependencyError, match="ghost"):
            resolve_missing_packs(_bare("alpha", "ghost"), workspace, artalized_root)

    def test_raises_for_unresolvable_pack_even_if_others_valid(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        # "alpha" exists locally but "unknown" does not
        _make_pack(artalized_root, "alpha")

        with pytest.raises(PackDependencyError, match="unknown"):
            resolve_missing_packs(_bare("unknown"), workspace, artalized_root)

    def test_returns_empty_when_declared_list_is_empty(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"

        result = resolve_missing_packs([], workspace, artalized_root)

        assert result == []


# ---------------------------------------------------------------------------
# TestArtalizedWorkspaceDeclaration
#
# The Artalized repository is itself an Artalized workspace that dogfoods the
# git-ops pack. It declares that dependency in its own committed,
# version-controlled .artalized/dependencies.json. These tests assert the
# committed declaration is valid, declares git-ops by its released origin
# (REQ-PACK-024: the pack ships from its own repository, not from packs/), and
# keeps the deploy-managed .artalized/packs/ overlay out of version control.
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).parent.parent.parent


class TestArtalizedWorkspaceDeclaration:
    def test_committed_declaration_validates_and_declares_git_ops(self) -> None:
        declared = read_declared_packs(_REPO_ROOT)

        assert declared is not None, ".artalized/dependencies.json must be committed"
        assert "git-ops" in _names(declared)

    def test_declaration_fetches_git_ops_from_its_released_origin(self, tmp_path: Path) -> None:
        declared = read_declared_packs(_REPO_ROOT)
        assert declared is not None

        # git-ops is no longer a platform pack (REQ-PACK-024), so a workspace that
        # has not installed it yet has to fetch it from the released artifact the
        # declaration pins.
        workspace = tmp_path / "workspace"
        (workspace / ".artalized").mkdir(parents=True)
        missing = resolve_missing_packs(declared, workspace, _REPO_ROOT)

        (git_ops,) = [pack for pack in missing if pack.name == "git-ops"]
        assert isinstance(git_ops.origin, ArtifactOrigin)
        assert not (_REPO_ROOT / "packs" / "git-ops").exists()

    def test_overlay_directory_is_gitignored_but_declaration_is_tracked(
        self, tmp_path: Path
    ) -> None:
        # The check reads only the committed .gitignore: it runs in a fresh repository whose
        # exclude file is empty, under a git environment that reads no host configuration, so a
        # host-wide ignore rule or a clone-local .git/info/exclude entry cannot change the outcome.
        repository = tmp_path / "repository"
        repository.mkdir()
        shutil.copy(_REPO_ROOT / ".gitignore", repository / ".gitignore")
        empty_configuration = tmp_path / "empty-gitconfig"
        empty_configuration.write_text("")
        isolated_environment = {
            **{name: value for name, value in os.environ.items() if not name.startswith("GIT_")},
            "GIT_CONFIG_GLOBAL": str(empty_configuration),
            "GIT_CONFIG_SYSTEM": str(empty_configuration),
            "GIT_CONFIG_NOSYSTEM": "1",
            "HOME": str(tmp_path),
        }
        subprocess.run(
            ["git", "init", "-q", "--template="],
            cwd=repository,
            env=isolated_environment,
            capture_output=True,
            text=True,
            check=True,
        )

        def _is_ignored(relative_path: str) -> bool:
            result = subprocess.run(
                ["git", "check-ignore", relative_path],
                cwd=repository,
                env=isolated_environment,
                capture_output=True,
                text=True,
            )
            return result.returncode == 0

        assert not _is_ignored(".artalized/dependencies.json")
        # The fetched-pack overlay is matched by a directory-only pattern
        # (.artalized/packs-fetched/), so probe a path under it, which git
        # evaluates regardless of whether the gitignored directory currently
        # exists on disk. The authored-pack directory is workspace-owned and
        # deliberately not ignored.
        assert _is_ignored(".artalized/packs-fetched/git-ops")
        assert not _is_ignored(".artalized/packs/git-ops")


class TestShadowedFirstPartyDeclaration:
    """REQ-PLATFORM-031: a declared pack may not take a platform pack's name.

    The two rules that meet on such a name -- the prune deletes installed
    first-party copies, the installer refuses first-party installs -- would
    otherwise make the same declaration behave differently on consecutive runs,
    destroying the pack on the first and aborting the whole command on the next.
    """

    def test_an_origin_declaration_shadowing_a_platform_pack_is_refused(
        self, tmp_path: Path
    ) -> None:
        workspace = tmp_path / "ws"
        _make_installed_pack(workspace, "alpha")
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")
        declared = [
            DeclaredPack(
                "alpha",
                ArtifactOrigin(url="https://packs.example.com/a.tar.gz", sha256=_DIGEST),
            ),
        ]

        with pytest.raises(PackDependencyError) as excinfo:
            resolve_missing_packs(declared, workspace, artalized_root)

        assert "takes the name of a pack the platform already ships" in str(excinfo.value)
        # Refused before anything destructive: the installed copy is untouched.
        assert (workspace / ".artalized" / "packs-fetched" / "alpha").is_dir()

    def test_the_refusal_does_not_depend_on_the_pack_being_installed(self, tmp_path: Path) -> None:
        """Run 2 of the same workspace must fail the same way run 1 did."""
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")
        declared = [
            DeclaredPack(
                "alpha",
                ArtifactOrigin(url="https://packs.example.com/a.tar.gz", sha256=_DIGEST),
            ),
        ]

        with pytest.raises(PackDependencyError):
            resolve_missing_packs(declared, workspace, artalized_root)


# ---------------------------------------------------------------------------
# TestClassifyDeclaredPacks
# ---------------------------------------------------------------------------


def _install_pack_at(workspace: Path, pack_name: str, version: str, source: str | None) -> None:
    """Install `pack_name` into the workspace and optionally record its revision.

    A declared pack is a *fetched* pack (REQ-PLATFORM-036), so it is installed
    under `.artalized/packs-fetched/`, exactly as the deploy path installs one.
    """
    pack_root = workspace / ".artalized" / "packs-fetched" / pack_name
    pack_root.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(json.dumps({"name": pack_name, "version": version}))
    if source is not None:
        write_pack_installs(
            workspace, {pack_name: PackInstallRecord(version=version, source=source)}
        )


class TestClassifyDeclaredPacks:
    """Every origin-bearing declaration is classified against installed state."""

    def _declared(self, digest: str = _DIGEST) -> list[DeclaredPack]:
        return [
            DeclaredPack(
                "branch-ops",
                ArtifactOrigin(url="https://packs.example.com/p.tar.gz", sha256=digest),
            )
        ]

    def test_an_uninstalled_pack_is_missing(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)

        statuses = classify_declared_packs(self._declared(), workspace, tmp_path / "repo")

        assert [status.state for status in statuses] == [PackDeclarationState.MISSING]

    def test_a_pack_installed_from_the_declared_bytes_is_satisfied(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _install_pack_at(workspace, "branch-ops", "1.0.0", f"sha256:{_DIGEST}")

        statuses = classify_declared_packs(self._declared(), workspace, tmp_path / "repo")

        assert statuses[0].state is PackDeclarationState.SATISFIED
        assert statuses[0].installed_version == "1.0.0"

    def test_a_pack_installed_from_other_bytes_has_moved(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _install_pack_at(workspace, "branch-ops", "1.0.0", f"sha256:{'e' * 64}")

        statuses = classify_declared_packs(self._declared(), workspace, tmp_path / "repo")

        assert statuses[0].state is PackDeclarationState.MOVED
        assert statuses[0].installed_version == "1.0.0"

    def test_an_installed_pack_with_no_record_is_unrecorded(self, tmp_path: Path) -> None:
        """A workspace installed before revisions were recorded compares nothing."""
        workspace = tmp_path / "ws"
        _install_pack_at(workspace, "branch-ops", "1.0.0", None)

        statuses = classify_declared_packs(self._declared(), workspace, tmp_path / "repo")

        assert statuses[0].state is PackDeclarationState.UNRECORDED

    def test_a_moved_origin_url_alone_is_still_satisfied(self, tmp_path: Path) -> None:
        """A mirror is not a different revision; only the digest decides."""
        workspace = tmp_path / "ws"
        _install_pack_at(workspace, "branch-ops", "1.0.0", f"sha256:{_DIGEST}")
        declared = [
            DeclaredPack(
                "branch-ops",
                ArtifactOrigin(url="https://mirror.example.com/p.tar.gz", sha256=_DIGEST),
            )
        ]

        statuses = classify_declared_packs(declared, workspace, tmp_path / "repo")

        assert statuses[0].state is PackDeclarationState.SATISFIED

    def test_a_git_declaration_compares_on_the_commit(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _install_pack_at(workspace, "branch-ops", "1.0.0", f"git:{_COMMIT}")
        declared = [
            DeclaredPack(
                "branch-ops",
                GitOrigin(repository="https://example.com/p.git", ref="f" * 40),
            )
        ]

        statuses = classify_declared_packs(declared, workspace, tmp_path / "repo")

        assert statuses[0].state is PackDeclarationState.MOVED

    def test_a_bare_name_declaration_is_never_classified(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        artalized_root = tmp_path / "repo"
        _make_pack(artalized_root, "alpha")

        statuses = classify_declared_packs([DeclaredPack("alpha")], workspace, artalized_root)

        assert statuses == []
