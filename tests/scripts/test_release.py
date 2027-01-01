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

"""Unit tests for scripts/release.py's version-sync validation and rewrite logic.

No network access, no `gh` calls -- these exercise only the local pyproject.toml
read/validate/rewrite path against a throwaway fake repo layout.
"""

import hashlib
import importlib.util
import os
import re
import subprocess
import sys
import types
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RELEASE_SCRIPT = _REPO_ROOT / "scripts" / "release.py"

_spec = importlib.util.spec_from_file_location("release", _RELEASE_SCRIPT)
release = importlib.util.module_from_spec(_spec)
sys.modules["release"] = release
_spec.loader.exec_module(release)


def _make_fake_repo(tmp_path: Path, versions: dict, pack_versions: dict | None = None) -> Path:
    """Create a minimal fake repo with component pyproject.toml files and pack manifests.

    Components the caller does not name take the first named version, so a test that
    only varies one component does not have to restate the rest.

    `pack_versions` defaults to two packs sharing the first component version, so the
    pyproject-focused tests do not each have to restate a pack layout they do not vary.
    The `_scaffold` entry is always present: it is the authoring-template case the bump
    must skip, and a test that never lays one down cannot catch it being bumped.
    """
    shared_component = next(iter(versions.values()))
    for component in release._COMPONENTS:
        version = versions.get(component, shared_component)
        component_dir = tmp_path / component
        component_dir.mkdir(parents=True, exist_ok=True)
        (component_dir / "pyproject.toml").write_text(
            f'[project]\nname = "artalized-{component}"\nversion = "{version}"\n',
            encoding="utf-8",
        )
    if pack_versions is None:
        shared = next(iter(versions.values()))
        pack_versions = {"alpha": shared, "beta": shared}
    packs = tmp_path / "packs"
    packs.mkdir()
    for pack, version in {**pack_versions, "_scaffold": "9.9.9"}.items():
        pack_dir = packs / pack
        pack_dir.mkdir()
        (pack_dir / "manifest.json").write_text(
            f'{{\n  "name": "{pack}",\n  "version": "{version}",\n'
            f'  "supported_artalized_version": ">=0.1.0, <1.0.0"\n}}\n',
            encoding="utf-8",
        )
    return tmp_path


def _make_fake_release_repo(tmp_path: Path, version: str = "0.1.0") -> Path:
    """A fake repo that also carries the VERSION source and a changelog."""
    repo = _make_fake_repo(
        tmp_path,
        {"server": version},
        pack_versions={"alpha": version, "beta": version},
    )
    (repo / "VERSION").write_text(f"{version}\n", encoding="utf-8")
    for pack in ("alpha", "beta"):
        release.write_pack_range(repo / "packs" / pack / "manifest.json", release.pre_1_0_range(version))
    (repo / "CHANGELOG.md").write_text(
        "## Unreleased\n\n### Added\n\n- a thing\n\n## 0.0.9 - 2026-01-01\n\n- older\n", encoding="utf-8"
    )
    return repo


class TestVersionSource:
    def test_reads_the_plain_version(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        assert release.read_version_source(repo) == "0.1.0"

    @pytest.mark.parametrize("content", ["0.1\n", "v0.1.0\n", "0.1.0+1\n", "0.1.0rc1\n", "\n"])
    def test_rejects_anything_but_plain_x_y_z(self, tmp_path, content):
        repo = _make_fake_release_repo(tmp_path)
        (repo / "VERSION").write_text(content, encoding="utf-8")
        with pytest.raises(release.ReleaseError, match="X.Y.Z"):
            release.read_version_source(repo)

    def test_the_real_repository_is_in_sync(self):
        assert release.check_all_in_sync(_REPO_ROOT) == release.read_version_source(_REPO_ROOT)


class TestPre1Point0Range:
    @pytest.mark.parametrize(
        ("version", "expected"),
        [("0.1.0", ">=0.1.0, <0.2.0"), ("0.4.7", ">=0.4.0, <0.5.0"), ("1.2.3", ">=1.0.0, <2.0.0")],
    )
    def test_range_follows_the_pre_1_0_rule(self, version, expected):
        assert release.pre_1_0_range(version) == expected


class TestBumpAllDerivesEverythingFromTheSource:
    def test_writes_version_source_manifests_and_ranges(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        release.bump_all("0.2.0", repo)
        assert release.read_version_source(repo) == "0.2.0"
        assert release.read_pack_range(repo / "packs" / "alpha" / "manifest.json") == ">=0.2.0, <0.3.0"
        assert release.check_all_in_sync(repo) == "0.2.0"

    def test_rejects_a_version_the_source_cannot_hold(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        with pytest.raises(release.ReleaseError, match="plain 'X.Y.Z'"):
            release.bump_all("0.2.0rc1", repo)
        assert release.read_version_source(repo) == "0.1.0"


class TestPackAuthoringTemplate:
    def test_the_bump_moves_its_range_but_not_its_version(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        template = repo / "packs" / "_templates" / "manifest.json"
        template.parent.mkdir()
        template.write_text(
            '{\n  "version": "0.1.0",\n  "supported_artalized_version": ">=0.1.0, <0.2.0"\n}\n', encoding="utf-8"
        )
        release.bump_all("0.2.0", repo)
        assert release.read_pack_version(template) == "0.1.0"
        assert release.read_pack_range(template) == ">=0.2.0, <0.3.0"
        release.write_pack_range(template, ">=0.1.0, <0.2.0")
        assert any(str(template) in line for line in release.find_version_drift(repo))


class TestCheckAllInSync:
    def test_passes_when_every_component_agrees(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        assert release.check_all_in_sync(repo) == "0.1.0"

    def test_fails_naming_a_drifted_pyproject(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        release.write_version("cli", "0.9.9", repo)
        with pytest.raises(release.ReleaseError) as raised:
            release.check_all_in_sync(repo)
        message = str(raised.value)
        assert "cli" in message and "0.9.9" in message and "0.1.0" in message

    def test_fails_naming_a_drifted_pack_manifest(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        release.write_pack_version(repo / "packs" / "beta" / "manifest.json", "0.9.9")
        with pytest.raises(release.ReleaseError, match="beta.*0.9.9"):
            release.check_all_in_sync(repo)

    def test_fails_naming_a_drifted_pack_range(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        release.write_pack_range(repo / "packs" / "alpha" / "manifest.json", ">=0.1.0, <1.0.0")
        with pytest.raises(release.ReleaseError, match="<1.0.0"):
            release.check_all_in_sync(repo)

    def test_cli_check_exits_nonzero_on_drift(self, tmp_path, monkeypatch, capsys):
        repo = _make_fake_release_repo(tmp_path)
        release.write_version("server", "0.9.9", repo)
        monkeypatch.setattr(release, "_REPO_ROOT", repo)
        assert release.main(["--check"]) == 1
        err = capsys.readouterr().err
        assert "FAIL:" in err and "0.9.9" in err


class TestStampChangelog:
    _TODAY = __import__("datetime").date(2026, 9, 1)

    def test_renames_unreleased_and_keeps_the_rest_byte_identical(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        before = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
        release.stamp_changelog("0.1.0", repo, today=self._TODAY)
        after = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
        assert after == before.replace("## Unreleased", "## 0.1.0 - 2026-09-01", 1)
        assert "## Unreleased" not in after

    def test_refuses_without_an_unreleased_section(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        (repo / "CHANGELOG.md").write_text("## 0.0.9 - 2026-01-01\n\n- older\n", encoding="utf-8")
        with pytest.raises(release.ReleaseError, match="no '## Unreleased'"):
            release.stamp_changelog("0.1.0", repo, today=self._TODAY)

    def test_refuses_to_stamp_an_existing_version_twice(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        release.stamp_changelog("0.1.0", repo, today=self._TODAY)
        (repo / "CHANGELOG.md").write_text(
            "## Unreleased\n\n- more\n\n" + (repo / "CHANGELOG.md").read_text(encoding="utf-8"), encoding="utf-8"
        )
        before = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
        with pytest.raises(release.ReleaseError, match="already has"):
            release.stamp_changelog("0.1.0", repo, today=self._TODAY)
        assert (repo / "CHANGELOG.md").read_text(encoding="utf-8") == before

    def test_refuses_a_version_that_disagrees_with_the_source(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        before = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
        with pytest.raises(release.ReleaseError, match="VERSION is 0.1.0"):
            release.stamp_changelog("0.2.0", repo, today=self._TODAY)
        assert (repo / "CHANGELOG.md").read_text(encoding="utf-8") == before


class TestValidateVersion:
    @pytest.mark.parametrize("version", ["0.1.0", "1.2.3", "0.1.0rc1", "2.0.0.post1", "0.1.0.dev1"])
    def test_accepts_valid_pep440_style_versions(self, version):
        release.validate_version(version)  # does not raise

    @pytest.mark.parametrize("version", ["0.2.0-typo", "v0.1.0", "0.1.x", "not-a-version", ""])
    def test_rejects_invalid_versions(self, version):
        with pytest.raises(release.ReleaseError):
            release.validate_version(version)


class TestCheckVersionsInSync:
    def test_returns_shared_version_when_all_match(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        assert release.check_versions_in_sync(repo) == "0.1.0"

    def test_raises_when_versions_have_drifted(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.2.0"})
        with pytest.raises(release.ReleaseError, match="out of sync"):
            release.check_versions_in_sync(repo)


class TestBumpAll:
    def test_rewrites_all_three_files_to_the_new_version(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        release.bump_all("0.2.0", repo)
        for component in ("server", "cli", "pipeline"):
            assert release.read_version(component, repo) == "0.2.0"

    def test_bumps_first_party_pack_manifests_in_lockstep(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        release.bump_all("0.2.0", repo)
        assert release.check_pack_versions_in_sync(repo) == "0.2.0"

    def test_leaves_the_authoring_scaffold_manifest_alone(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        release.bump_all("0.2.0", repo)
        scaffold = repo / "packs" / "_scaffold" / "manifest.json"
        assert release.read_pack_version(scaffold) == "9.9.9"

    def test_preserves_surrounding_manifest_content(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        release.bump_all("0.2.0", repo)
        manifest = (repo / "packs" / "alpha" / "manifest.json").read_text(encoding="utf-8")
        assert '"name": "alpha"' in manifest
        assert '"supported_artalized_version": ">=0.2.0, <0.3.0"' in manifest

    def test_drifted_pack_versions_block_the_bump_before_any_write(self, tmp_path):
        repo = _make_fake_repo(
            tmp_path,
            {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"},
            pack_versions={"alpha": "0.1.0", "beta": "0.2.0"},
        )
        with pytest.raises(release.ReleaseError, match="pack manifest versions are out of sync"):
            release.bump_all("0.3.0", repo)
        assert release.read_version("server", repo) == "0.1.0"
        assert release.read_pack_version(repo / "packs" / "alpha" / "manifest.json") == "0.1.0"

    def test_is_idempotent_when_already_at_target_version(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        release.bump_all("0.1.0", repo)  # no-op, must not raise
        assert release.check_versions_in_sync(repo) == "0.1.0"

    def test_invalid_version_leaves_files_untouched(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.1.0"})
        with pytest.raises(release.ReleaseError):
            release.bump_all("0.2.0-typo", repo)
        for component in ("server", "cli", "pipeline"):
            assert release.read_version(component, repo) == "0.1.0"

    def test_drifted_versions_block_the_bump_before_any_write(self, tmp_path):
        repo = _make_fake_repo(tmp_path, {"server": "0.1.0", "cli": "0.1.0", "pipeline": "0.2.0"})
        with pytest.raises(release.ReleaseError, match="out of sync"):
            release.bump_all("0.3.0", repo)
        # None of the three were touched -- the drifted one is still 0.2.0, the others 0.1.0.
        assert release.read_version("server", repo) == "0.1.0"
        assert release.read_version("pipeline", repo) == "0.2.0"


class TestSingleReleaseDistribution:
    """REQ-PLATFORM-071 AC-001: the release builds one `artalized` distribution only."""

    def test_platform_dist_moves_in_lockstep_with_the_components(self):
        assert "platform-dist" in release._COMPONENTS
        assert release.read_version("platform-dist") == release.read_version("server")

    def test_build_all_builds_only_the_artalized_project(self, tmp_path, monkeypatch):
        built_in: list[str] = []
        monkeypatch.setattr(release, "validate_licenses", lambda repo_root=None: None)
        monkeypatch.setattr(release, "inspect_artifacts", lambda dist_dir: None)
        monkeypatch.setattr(release, "check_single_distribution", lambda dist_dir, version: None)

        def fake_run(command, cwd=None, **_kwargs):
            built_in.append(Path(cwd).name)
            return type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})()

        monkeypatch.setattr(release.subprocess, "run", fake_run)
        release.build_all("0.1.0", tmp_path / "dist")
        assert built_in == ["platform-dist"]

    def test_build_all_checks_the_dist_directory_holds_one_distribution(self, tmp_path, monkeypatch):
        checked: list[tuple[Path, str]] = []
        monkeypatch.setattr(release, "validate_licenses", lambda repo_root=None: None)
        monkeypatch.setattr(release, "inspect_artifacts", lambda dist_dir: None)
        monkeypatch.setattr(
            release, "check_single_distribution", lambda dist_dir, version: checked.append((dist_dir, version))
        )
        monkeypatch.setattr(
            release.subprocess,
            "run",
            lambda *args, **kwargs: type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})(),
        )
        release.build_all("0.1.0", tmp_path / "dist")
        assert checked == [(tmp_path / "dist", "0.1.0")]

    def test_the_artalized_wheel_and_sdist_pass(self, tmp_path):
        (tmp_path / "artalized-0.1.0-py3-none-any.whl").write_bytes(b"")
        (tmp_path / "artalized-0.1.0.tar.gz").write_bytes(b"")
        release.check_single_distribution(tmp_path, "0.1.0")

    @pytest.mark.parametrize(
        "stray",
        [
            "artalized_server-0.1.0-py3-none-any.whl",
            "artalized_pipeline-0.1.0.tar.gz",
            "artalized_cli-0.1.0-py3-none-any.whl",
            "artalized_packs-0.1.0-py3-none-any.whl",
            "artalized-packs-0.1.0.tar.gz",
        ],
    )
    def test_a_component_distribution_is_refused(self, tmp_path, stray):
        (tmp_path / "artalized-0.1.0-py3-none-any.whl").write_bytes(b"")
        (tmp_path / "artalized-0.1.0.tar.gz").write_bytes(b"")
        (tmp_path / stray).write_bytes(b"")
        with pytest.raises(release.ReleaseError, match=stray.replace("+", r"\+")):
            release.check_single_distribution(tmp_path, "0.1.0")

    def test_a_missing_sdist_is_refused(self, tmp_path):
        (tmp_path / "artalized-0.1.0-py3-none-any.whl").write_bytes(b"")
        with pytest.raises(release.ReleaseError, match=r"artalized-0\.1\.0\.tar\.gz"):
            release.check_single_distribution(tmp_path, "0.1.0")

    def test_a_relative_dist_dir_is_resolved_before_building_in_the_project(self, tmp_path, monkeypatch):
        out_dirs: list[str] = []
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(release, "validate_licenses", lambda repo_root=None: None)
        monkeypatch.setattr(release, "inspect_artifacts", lambda dist_dir: None)
        monkeypatch.setattr(release, "check_single_distribution", lambda dist_dir, version: None)

        def fake_run(command, cwd=None, **_kwargs):
            out_dirs.append(command[command.index("--out-dir") + 1])
            return type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})()

        monkeypatch.setattr(release.subprocess, "run", fake_run)
        release.build_all("0.1.0", Path("relative-dist"))
        assert out_dirs == [str(tmp_path / "relative-dist")]


class TestReleaseCandidateVersion:
    """REQ-PLATFORM-079: `X.Y.ZrcN` is a distribution version only; the version source stays plain."""

    @pytest.mark.parametrize(
        ("version", "expected"),
        [("0.1.0", ("0.1.0", None)), ("0.1.0rc1", ("0.1.0", 1)), ("1.20.3rc12", ("1.20.3", 12))],
    )
    def test_splits_a_final_release_or_a_candidate(self, version, expected):
        assert release.split_release_candidate(version) == expected

    @pytest.mark.parametrize("version", ["0.1", "0.1.0rc", "0.1.0-rc1", "0.1.0b1", "0.1.0rc1.dev1", "v0.1.0", ""])
    def test_anything_else_is_refused(self, version):
        with pytest.raises(release.ReleaseError, match="release candidate"):
            release.split_release_candidate(version)

    def test_a_candidate_is_stamped_on_the_release_distribution_alone(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        (repo / "platform-dist").mkdir(exist_ok=True)
        (repo / "platform-dist" / "pyproject.toml").write_text('[project]\nname = "artalized"\nversion = "0.1.0"\n', encoding="utf-8")

        release.apply_release_candidate_version("0.1.0rc3", repo)

        assert release.read_version("platform-dist", repo) == "0.1.0rc3"
        assert release.read_version("server", repo) == "0.1.0"
        assert release.read_version_source(repo) == "0.1.0"

    def test_a_final_version_is_not_a_candidate_stamp(self, tmp_path):
        with pytest.raises(release.ReleaseError, match="not a release candidate"):
            release.apply_release_candidate_version("0.1.0", tmp_path)

    def test_bump_all_still_refuses_a_candidate_as_the_source_version(self, tmp_path):
        repo = _make_fake_release_repo(tmp_path)
        with pytest.raises(release.ReleaseError, match="plain 'X.Y.Z'"):
            release.bump_all("0.1.0rc1", repo)


class TestOverlapCheck:
    """REQ-SECURITY-020: nothing is published, or offered for publishing, unchecked."""

    _VARIABLES = ("ACME_READ_TOKEN", "ACME_REPOSITORY_URL", "ARTALIZED_ACCEPTED_PASSAGES")

    _CHECKED_COMMIT = "c" * 40


    def test_a_checkout_without_the_check_records_what_it_publishes(self, monkeypatch, tmp_path):
        asset = tmp_path / "asset"
        asset.write_bytes(b"built")
        monkeypatch.setattr(release, "_load_overlap_check", lambda: None)
        assert release.resolve_overlap_inputs(required=True) is None
        checked = release.run_overlap_check(None, "HEAD", [asset])
        release.verify_checked_assets([asset], checked.digests)
        assert re.fullmatch("[0-9a-f]{40}", checked.commit)

    def test_the_private_repository_refuses_to_release_without_its_checks(self, monkeypatch, tmp_path):
        monkeypatch.setattr(release, "_PRIVATE_DIRECTORY", tmp_path)
        monkeypatch.setattr(release, "_PACK_DETECTOR_PATH", tmp_path / "absent.py")
        with pytest.raises(release.ReleaseError, match="absent.py is missing"):
            release.inspect_artifact_files([])

    def test_only_an_asset_with_its_recorded_digest_is_accepted(self, tmp_path):
        asset = tmp_path / "asset"
        asset.write_bytes(b"checked")
        digests = {asset: hashlib.sha256(b"checked").hexdigest()}
        release.verify_checked_assets([asset], digests)
        with pytest.raises(release.ReleaseError, match="asset: not checked"):
            release.verify_checked_assets([asset], {})
        asset.write_bytes(b"replaced")
        with pytest.raises(release.ReleaseError, match="asset: changed after"):
            release.verify_checked_assets([asset], digests)


    @pytest.fixture
    def printed_release(self, tmp_path, monkeypatch, capsys):
        """The wheel and the printed text, for a repository whose path has a space."""
        repo = tmp_path / "a repo"
        (repo / "scripts").mkdir(parents=True)
        (repo / "scripts" / "install.sh").write_text("echo install\n", encoding="utf-8")
        wheel = repo / "dist" / "artalized-0.1.0-py3-none-any.whl"
        wheel.parent.mkdir()
        wheel.write_bytes(b"checked")
        def gate(_inputs, _ref, assets):
            digests = {asset: hashlib.sha256(asset.read_bytes()).hexdigest() for asset in assets}
            return types.SimpleNamespace(digests=digests, commit=self._CHECKED_COMMIT)

        monkeypatch.setattr(release, "_REPO_ROOT", repo)
        monkeypatch.setattr(release, "inspect_artifacts", lambda dist_dir: None)
        monkeypatch.setattr(release, "check_tagged_tree", lambda *args: None)
        monkeypatch.setattr(release, "run_overlap_check", gate)
        monkeypatch.chdir(repo)
        release.print_gh_command("0.1.0", Path("dist"), overlap_inputs=object(), owner="o", repo="r")
        return wheel, capsys.readouterr().out

    def test_the_printed_text_names_the_checked_commit(self, printed_release):
        _wheel, printed = printed_release
        assert f"passed on commit {self._CHECKED_COMMIT} " in printed
        assert "Only the version bump and the changelog stamp" in printed

    @pytest.mark.parametrize("replaced", [False, True])
    def test_the_printed_command_publishes_only_the_checked_assets(self, printed_release, tmp_path, replaced):
        wheel, printed = printed_release
        fake_bin = tmp_path / "bin"
        fake_bin.mkdir()
        (fake_bin / "gh").write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$GH_ARGUMENTS"\n', encoding="utf-8")
        (fake_bin / "gh").chmod(0o755)
        published = tmp_path / "published"
        if replaced:
            wheel.write_bytes(b"replaced")
        result = subprocess.run(
            ["bash", "-c", printed],
            cwd=tmp_path,
            env={"PATH": f"{fake_bin}:{os.environ['PATH']}", "GH_ARGUMENTS": str(published)},
            capture_output=True,
            text=True,
            check=False,
        )
        assert published.exists() is not replaced
        assert (result.returncode == 0) is not replaced
        if not replaced:
            arguments = published.read_text(encoding="utf-8").splitlines()
            assert arguments[:5] == ["release", "create", "v0.1.0", str(wheel), str(release._REPO_ROOT / "scripts" / "install.sh")]
