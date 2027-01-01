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

"""Unit tests for scripts/release-platform.py.

Every check exercised here mocks `subprocess.run` / `shutil.which` -- nothing spawns `uv`,
`git`, or `gh` for real. `run()`'s dry-run-vs-real-publish branching is exercised
by monkeypatching the composed step functions themselves and asserting which PublishSink
class gets constructed, per .claude/rules/external-resources.md (this suite must never risk
a real `gh release create`).
"""

import contextlib
import hashlib
import importlib.util
import os
import re
import sys
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "scripts"

_spec = importlib.util.spec_from_file_location("release_platform", _SCRIPTS_DIR / "release-platform.py")
release_platform = importlib.util.module_from_spec(_spec)
sys.modules["release_platform"] = release_platform
_spec.loader.exec_module(release_platform)

publish_sinks = sys.modules["publish_sinks"]
_INDEX_LOCATION = publish_sinks.PublishedLocation(index_url="https://index.invalid/simple/")
_RELEASE_LOCATION = publish_sinks.PublishedLocation(asset_base_url="https://example.invalid/")
_REAL_RESOLVE_OVERLAP_INPUTS = release_platform.release.resolve_overlap_inputs

# Kept from before the fixture below stubs it: only its own test needs the real docker lookup.
_REAL_CLEAN_MACHINE_PREREQUISITE = getattr(release_platform, "check_clean_machine_prerequisite", None)
_REAL_CLEAN_MACHINE_REHEARSAL = release_platform.rehearse_clean_machine_check
_REAL_APPROVAL_ENVIRONMENT_CHECK = release_platform.check_approval_environment
_REAL_REPOSITORY_IS_PUBLIC_CHECK = release_platform.check_repository_is_public


@pytest.fixture(autouse=True)
def _public_repository_run(monkeypatch):
    """Every test runs as the public repository's own Actions run with no real index upload.

    A test that exercises the refusal for any other repository overrides these variables.
    """
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("GITHUB_REPOSITORY", "Artalized/artalized")
    monkeypatch.delenv("GITHUB_REF", raising=False)
    monkeypatch.delenv("ARTALIZED_APPROVAL_ENVIRONMENT", raising=False)
    with patch.object(
        publish_sinks.PackageIndexSink, "publish", return_value=_INDEX_LOCATION
    ), patch.object(release_platform, "check_clean_machine_prerequisite", create=True), patch.object(
        release_platform, "check_approval_environment"
    ), patch.object(release_platform, "check_repository_is_public"), patch.object(
        release_platform, "rehearse_clean_machine_check", return_value=True
    ):
        yield


def _completed(returncode: int, stdout: str = "", stderr: str = ""):
    class _Result:
        pass

    result = _Result()
    result.returncode = returncode
    result.stdout = stdout
    result.stderr = stderr
    return result



class TestCheckCleanWorkingTree:
    def test_passes_on_empty_porcelain_output(self):
        with patch.object(release_platform.subprocess, "run", return_value=_completed(0, stdout="")):
            release_platform.check_clean_working_tree(_REPO_ROOT)  # does not raise

    def test_raises_when_tree_is_dirty(self):
        with patch.object(release_platform.subprocess, "run", return_value=_completed(0, stdout=" M foo.py\n")):
            with pytest.raises(release_platform.ReleasePlatformError, match="not clean"):
                release_platform.check_clean_working_tree(_REPO_ROOT)

    def test_raises_when_git_itself_fails(self):
        with patch.object(release_platform.subprocess, "run", return_value=_completed(128, stderr="not a git repo")):
            with pytest.raises(release_platform.ReleasePlatformError, match="not a git repo"):
                release_platform.check_clean_working_tree(_REPO_ROOT)


class TestCheckChangelogHasEntry:
    def test_accepts_a_stamped_heading(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## 1.2.3 - 2026-08-22\n\n- did a thing\n", encoding="utf-8")
        release_platform.check_changelog_has_entry("1.2.3", changelog)  # does not raise

    @pytest.mark.parametrize("heading", ["## 1.2.3", "## [1.2.3]"])
    def test_rejects_an_unstamped_heading(self, tmp_path, heading):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(f"{heading}\n\n- did a thing\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="--stamp-changelog"):
            release_platform.check_changelog_has_entry("1.2.3", changelog)

    def test_rejects_an_unreleased_only_changelog_and_names_the_stamp_step(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## Unreleased\n\n- did a thing\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="no stamped '## 1.2.3"):
            release_platform.check_changelog_has_entry("1.2.3", changelog)

    def test_rejects_a_leftover_unreleased_heading_above_the_entry(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## Unreleased\n\n- next\n\n## 1.2.3 - 2026-08-22\n\n- did a thing\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="still has a '## Unreleased'"):
            release_platform.check_changelog_has_entry("1.2.3", changelog)

    def test_does_not_match_a_different_version(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## 1.2.4 - 2026-08-22\n\n- wrong version\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError):
            release_platform.check_changelog_has_entry("1.2.3", changelog)


class TestExtractReleaseNotes:
    def test_returns_only_the_requested_versions_section_body(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(
            "## 1.2.3 - 2026-08-22\n\n### Added\n\n- the thing\n\n## 1.2.2 - 2026-08-01\n\n- older\n",
            encoding="utf-8",
        )
        notes = release_platform.extract_release_notes("1.2.3", changelog)
        assert notes == "### Added\n\n- the thing"

    def test_accepts_literal_pipeline_expressions_in_notes(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## 1.2.3 - 2026-08-22\n\n- resolves `${nodes.x.output}`\n", encoding="utf-8")
        assert "${nodes.x.output}" in release_platform.extract_release_notes("1.2.3", changelog)

    @pytest.mark.parametrize("marker", ["<!-- todo -->", "{{ notes }}", "<TAG>", "[TBD]", "example:placeholder"])
    def test_rejects_unexpanded_placeholder_syntax(self, tmp_path, marker):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(f"## 1.2.3 - 2026-08-22\n\n- {marker}\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="placeholder"):
            release_platform.extract_release_notes("1.2.3", changelog)

    def test_rejects_notes_longer_than_github_accepts(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(f"## 1.2.3 - 2026-08-22\n\n- {'x' * 125_000}\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="125000"):
            release_platform.extract_release_notes("1.2.3", changelog)

    def test_the_repositorys_own_next_release_notes_are_publishable(self, tmp_path):
        """A changelog entry that the release refuses must fail here, not on the release tag."""
        content = (_REPO_ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(re.sub(r"^## Unreleased$", "## 9.9.9 - 2026-01-01", content, flags=re.MULTILINE))
        version = "9.9.9" if "## Unreleased" in content else (_REPO_ROOT / "VERSION").read_text().strip()
        assert release_platform.extract_release_notes(version, changelog)

    def test_rejects_an_empty_section(self, tmp_path):
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## 1.2.3 - 2026-08-22\n\n## 1.2.2 - 2026-08-01\n\n- older\n", encoding="utf-8")
        with pytest.raises(release_platform.ReleasePlatformError, match="empty"):
            release_platform.extract_release_notes("1.2.3", changelog)


class TestCheckTagMatchesVersionSource:
    def _repo(self, tmp_path, version="0.1.0"):
        (tmp_path / "VERSION").write_text(f"{version}\n", encoding="utf-8")
        return tmp_path

    def test_returns_the_version_for_a_matching_tag(self, tmp_path):
        assert release_platform.check_tag_matches_version_source("v0.1.0", self._repo(tmp_path)) == "0.1.0"

    def test_mismatch_names_both_versions(self, tmp_path):
        with pytest.raises(release_platform.ReleasePlatformError) as raised:
            release_platform.check_tag_matches_version_source("v0.2.0", self._repo(tmp_path))
        assert "0.2.0" in str(raised.value)
        assert "VERSION (0.1.0)" in str(raised.value)

    @pytest.mark.parametrize("tag", ["0.1.0", "v0.1", "v0.1.0-rc1", "v0.1.0rc", "v0.1.0rc1.2", "ui-v0.1.0", ""])
    def test_malformed_tag_is_rejected(self, tmp_path, tag):
        with pytest.raises(release_platform.ReleasePlatformError, match="not of the form vX.Y.Z"):
            release_platform.check_tag_matches_version_source(tag, self._repo(tmp_path))

    def test_a_release_candidate_tag_is_accepted_on_a_plain_version_commit(self, tmp_path):
        assert release_platform.check_tag_matches_version_source("v0.1.0rc2", self._repo(tmp_path)) == "0.1.0rc2"

    def test_a_release_candidate_of_another_version_is_a_mismatch(self, tmp_path):
        with pytest.raises(release_platform.ReleasePlatformError, match="disagrees with VERSION"):
            release_platform.check_tag_matches_version_source("v0.2.0rc1", self._repo(tmp_path))

    def test_a_release_candidate_routes_to_testpypi_and_a_final_release_to_pypi(self):
        assert release_platform.package_index_target("0.1.0rc1") is publish_sinks.TESTPYPI
        assert release_platform.package_index_target("0.1.0") is publish_sinks.PYPI


class TestVerifyOnly:
    def test_stops_after_the_checks_without_preflight_build_or_sink(self, tmp_path):
        args = release_platform.parse_args(["--tag", "v0.1.0", "--verify-only"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(release_platform.release, "check_all_in_sync") as mock_sync, patch.object(
            release_platform, "check_changelog_has_entry"
        ) as mock_entry, patch.object(
            release_platform, "build_release_notes", return_value="notes"
        ) as mock_notes, patch.object(
            release_platform, "run_preflight_checks", side_effect=AssertionError("nothing may run after the checks")
        ), patch.object(
            release_platform, "build_python_distributions", side_effect=AssertionError("must not build")
        ), patch.object(
            release_platform.publish_sinks, "GitHubReleaseSink", side_effect=AssertionError("must not create a sink")
        ):
            release_platform.run(args)
        mock_sync.assert_called_once()
        mock_entry.assert_called_once_with("0.1.0")
        mock_notes.assert_called_once_with("0.1.0")

    def test_requires_a_tag(self):
        args = release_platform.parse_args(["--version", "0.1.0", "--verify-only"])
        with pytest.raises(release_platform.ReleasePlatformError, match="requires --tag"):
            release_platform.run(args)

    def test_rejects_an_unstamped_changelog_naming_the_stamp_step(self):
        args = release_platform.parse_args(["--tag", "v0.1.0", "--verify-only"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(release_platform.release, "check_all_in_sync"), patch.object(
            release_platform,
            "check_changelog_has_entry",
            side_effect=release_platform.ReleasePlatformError("run --stamp-changelog"),
        ):
            with pytest.raises(release_platform.ReleasePlatformError, match="--stamp-changelog"):
                release_platform.run(args)


class TestReleaseAssets:
    def test_every_release_attaches_the_install_script(self):
        assets = release_platform.release.release_assets([Path("artalized-1.0.0-py3-none-any.whl")])
        assert [asset.name for asset in assets] == ["artalized-1.0.0-py3-none-any.whl", "install.sh"]
        assert assets[1] == release_platform._REPO_ROOT / "scripts" / "install.sh"


class TestEnvironmentApproval:
    _APPROVED = {
        "GITHUB_ACTIONS": "true",
        "GITHUB_REF": "refs/tags/v0.1.0",
        "ARTALIZED_APPROVAL_ENVIRONMENT": "release",
    }

    def test_only_the_gated_run_triggered_by_that_exact_tag_approves(self):
        assert release_platform.environment_approves("v0.1.0", self._APPROVED) is True

    @pytest.mark.parametrize(
        "overrides",
        [
            {"GITHUB_ACTIONS": "false"},
            {"GITHUB_REF": "refs/heads/master"},
            {"GITHUB_REF": "refs/tags/v0.2.0"},
            {"ARTALIZED_APPROVAL_ENVIRONMENT": "other"},
            {"ARTALIZED_APPROVAL_ENVIRONMENT": ""},
        ],
    )
    def test_a_local_mismatched_or_ungated_run_still_gets_the_prompt(self, overrides):
        assert release_platform.environment_approves("v0.1.0", {**self._APPROVED, **overrides}) is False

    def test_the_tag_push_alone_is_not_an_approval(self):
        env = {"GITHUB_ACTIONS": "true", "GITHUB_REF": "refs/tags/v0.1.0"}
        assert release_platform.environment_approves("v0.1.0", env) is False

    def test_confirm_publish_skips_the_prompt_only_when_the_environment_approved(self):
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r")

        def _no_prompt(_text):
            raise AssertionError("must not prompt")

        assert release_platform.confirm_publish("0.1.0", sink, [], input_func=_no_prompt, approved_by_environment=True)
        assert not release_platform.confirm_publish("0.1.0", sink, [], input_func=lambda _t: "nope")

    def test_the_gate_names_the_package_index_beside_the_release(self, capsys):
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r")
        index_sink = publish_sinks.PackageIndexSink(publish_sinks.PYPI)
        release_platform.confirm_publish("0.1.0", sink, [], input_func=lambda _t: "0.1.0", index_sink=index_sink)
        output = capsys.readouterr().out
        assert "PyPI" in output
        assert "GitHub" in output


class TestApprovalEnvironmentIsGated:
    """GitHub creates a missing environment without protection rules, so a job naming `release`
    proves no approval by itself."""

    @pytest.mark.parametrize(
        "answer",
        [
            _completed(1, stderr="HTTP 404"),
            _completed(0, stdout='{"name": "release", "protection_rules": []}'),
            _completed(0, stdout='{"name": "release", "protection_rules": [{"type": "wait_timer", "wait_timer": 5}]}'),
            _completed(0, stdout='{"protection_rules": [{"type": "required_reviewers", "reviewers": []}]}'),
            _completed(0, stdout="not json"),
        ],
        ids=["missing", "no-rules", "other-rule", "no-reviewer", "unreadable"],
    )
    def test_a_tag_run_without_a_required_reviewer_stops_before_preflight(self, answer):
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with patch.object(release_platform, "check_approval_environment", _REAL_APPROVAL_ENVIRONMENT_CHECK), patch.object(
            release_platform, "check_tag_matches_version_source", return_value="0.1.0"
        ), patch.object(release_platform.subprocess, "run", return_value=answer), patch.object(
            release_platform, "run_preflight_checks", side_effect=AssertionError("must not start")
        ), pytest.raises(release_platform.ReleasePlatformError, match="required reviewer"):
            release_platform.run(args)

    def test_an_environment_with_a_required_reviewer_passes(self):
        answer = _completed(
            0, stdout='{"protection_rules": [{"type": "required_reviewers", "reviewers": [{"type": "User"}]}]}'
        )
        with patch.object(release_platform.subprocess, "run", return_value=answer) as mock_run:
            _REAL_APPROVAL_ENVIRONMENT_CHECK("Artalized", "artalized")
        assert mock_run.call_args.args[0] == ["gh", "api", "repos/Artalized/artalized/environments/release"]


class TestPackageIndexRun:
    """REQ-PLATFORM-079: a tag run publishes to the index its version routes to, from the public
    repository only, behind the single approval, and verifies the install from that index."""

    _ENV = {"GITHUB_REF": "refs/tags/v0.1.0", "ARTALIZED_APPROVAL_ENVIRONMENT": "release"}

    @staticmethod
    def _run(tag, *, extra=(), version="0.1.0", **patches):
        args = release_platform.parse_args(["--tag", tag, *extra])
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(release_platform, "check_tag_matches_version_source", return_value=version))
            stack.enter_context(patch.object(release_platform, "run_preflight_checks"))
            stack.enter_context(patch.object(release_platform, "build_python_distributions", return_value=[]))
            stack.enter_context(patch.object(release_platform, "build_release_notes", return_value="notes"))
            stack.enter_context(patch.object(release_platform.release, "check_tagged_tree"))
            stack.enter_context(patch.object(release_platform.release, "inspect_artifact_files"))
            verification = stack.enter_context(patch.object(release_platform, "run_post_publish_verification"))
            release_publish = stack.enter_context(
                patch.object(publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION)
            )
            index_publish = stack.enter_context(
                patch.object(publish_sinks.PackageIndexSink, "publish", return_value=_INDEX_LOCATION)
            )
            release_platform.run(args, input_func=lambda _prompt: version)
        return verification, release_publish, index_publish

    def test_a_plain_tag_publishes_to_pypi_and_verifies_from_it(self):
        constructed = []
        real_init = publish_sinks.PackageIndexSink.__init__

        def spy(sink, target):
            constructed.append(target)
            real_init(sink, target)

        with patch.object(publish_sinks.PackageIndexSink, "__init__", spy):
            verification, release_publish, index_publish = self._run("v0.1.0")
        assert constructed == [publish_sinks.PYPI]
        index_publish.assert_called_once()
        release_publish.assert_called_once()
        assert verification.call_args.kwargs == {"index_location": _INDEX_LOCATION, "installs_directly": True}

    def test_a_release_candidate_tag_publishes_to_testpypi_only_and_as_a_github_prerelease(self):
        constructed = []
        github_sinks = []
        real_index_init = publish_sinks.PackageIndexSink.__init__
        real_github_init = publish_sinks.GitHubReleaseSink.__init__

        def spy_index(sink, target):
            constructed.append(target)
            real_index_init(sink, target)

        def spy_github(sink, *args, **kwargs):
            real_github_init(sink, *args, **kwargs)
            github_sinks.append(sink)

        with patch.object(publish_sinks.PackageIndexSink, "__init__", spy_index), patch.object(
            publish_sinks.GitHubReleaseSink, "__init__", spy_github
        ):
            verification, _release_publish, _index_publish = self._run("v0.1.0rc1", version="0.1.0rc1")
        assert verification.call_args.kwargs == {"index_location": _INDEX_LOCATION, "installs_directly": False}
        assert constructed == [publish_sinks.TESTPYPI]
        assert [(sink.prerelease, sink.update_existing) for sink in github_sinks] == [(True, True)]

    def test_the_index_is_published_before_the_release_and_only_after_approval(self):
        order: list[str] = []
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"))
            stack.enter_context(patch.object(release_platform, "run_preflight_checks"))
            stack.enter_context(patch.object(release_platform, "build_python_distributions", return_value=[]))
            stack.enter_context(patch.object(release_platform, "build_release_notes", return_value="notes"))
            stack.enter_context(patch.object(release_platform.release, "check_tagged_tree"))
            stack.enter_context(patch.object(release_platform.release, "inspect_artifact_files"))
            stack.enter_context(patch.object(release_platform, "run_post_publish_verification"))
            stack.enter_context(
                patch.object(
                    release_platform,
                    "confirm_publish",
                    side_effect=lambda *a, **k: order.append("approval") or True,
                )
            )
            stack.enter_context(
                patch.object(
                    publish_sinks.PackageIndexSink, "publish", side_effect=lambda **k: order.append("index") or _INDEX_LOCATION
                )
            )
            stack.enter_context(
                patch.object(
                    publish_sinks.GitHubReleaseSink, "publish", side_effect=lambda **k: order.append("release") or _RELEASE_LOCATION
                )
            )
            release_platform.run(args)
        assert order == ["approval", "index", "release"]

    def test_a_declined_approval_publishes_nothing_anywhere(self):
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"))
            stack.enter_context(patch.object(release_platform, "run_preflight_checks"))
            stack.enter_context(patch.object(release_platform, "build_python_distributions", return_value=[]))
            stack.enter_context(patch.object(release_platform, "build_release_notes", return_value="notes"))
            stack.enter_context(patch.object(release_platform.release, "check_tagged_tree"))
            stack.enter_context(patch.object(release_platform.release, "inspect_artifact_files"))
            index_publish = stack.enter_context(
                patch.object(publish_sinks.PackageIndexSink, "publish", side_effect=AssertionError("published"))
            )
            stack.enter_context(
                patch.object(publish_sinks.GitHubReleaseSink, "publish", side_effect=AssertionError("published"))
            )
            with pytest.raises(release_platform.ReleasePlatformError, match="not confirmed"):
                release_platform.run(args, input_func=lambda _prompt: "no")
        index_publish.assert_not_called()

    def test_the_gated_environment_run_publishes_without_a_prompt(self, monkeypatch):
        for name, value in self._ENV.items():
            monkeypatch.setenv(name, value)

        def no_prompt(_text):
            raise AssertionError("must not prompt")

        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"))
            stack.enter_context(patch.object(release_platform, "run_preflight_checks"))
            stack.enter_context(patch.object(release_platform, "build_python_distributions", return_value=[]))
            stack.enter_context(patch.object(release_platform, "build_release_notes", return_value="notes"))
            stack.enter_context(patch.object(release_platform.release, "check_tagged_tree"))
            stack.enter_context(patch.object(release_platform.release, "inspect_artifact_files"))
            stack.enter_context(patch.object(release_platform, "run_post_publish_verification"))
            stack.enter_context(
                patch.object(publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION)
            )
            release_platform.run(args, input_func=no_prompt)

    @pytest.mark.parametrize(
        "environment",
        [
            {"GITHUB_REPOSITORY": "someone-else/artalized"},
            {"GITHUB_REPOSITORY": "Artalized/artalized-fork"},
            {"GITHUB_ACTIONS": "false"},
        ],
    )
    def test_a_run_outside_the_public_repository_is_refused_before_any_build(self, monkeypatch, environment):
        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(
            release_platform, "build_python_distributions", side_effect=AssertionError("must not build")
        ), patch.object(
            publish_sinks.PackageIndexSink, "publish", side_effect=AssertionError("must not publish")
        ):
            with pytest.raises(publish_sinks.PublishError, match="only the public repository"):
                release_platform.run(args)

    def test_a_target_repository_other_than_the_public_one_is_refused(self):
        args = release_platform.parse_args(["--tag", "v0.1.0", "--owner", "someone", "--repo", "fork"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(release_platform, "build_python_distributions", side_effect=AssertionError("must not build")):
            with pytest.raises(release_platform.ReleasePlatformError, match="only the public repository"):
                release_platform.run(args)

    @pytest.mark.parametrize(
        ("answer", "found"),
        [
            (_completed(0, stdout='{"private": true, "visibility": "private"}'), "'private'"),
            (_completed(1, stderr="HTTP 404"), "unreadable.*HTTP 404"),
            (_completed(0, stdout="not json"), "unreadable"),
        ],
        ids=["private", "lookup-failed", "not-json"],
    )
    def test_the_right_name_on_a_repository_not_known_to_be_public_publishes_nothing(self, answer, found):
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with patch.object(
            release_platform, "check_repository_is_public", _REAL_REPOSITORY_IS_PUBLIC_CHECK
        ), patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(
            release_platform.subprocess, "run", return_value=answer
        ), patch.object(
            release_platform, "run_preflight_checks", side_effect=AssertionError("must not start")
        ), pytest.raises(release_platform.ReleasePlatformError, match=f"Artalized/artalized.*{found}"):
            release_platform.run(args)

    def test_a_release_candidate_is_published_only_by_its_tag(self):
        args = release_platform.parse_args(["--version", "0.1.0rc1"])
        with pytest.raises(release_platform.ReleasePlatformError, match="release candidate"):
            release_platform.run(args)


class TestPackageIndexVerification:
    _INDEX = "https://test.pypi.org/simple/"
    _PYPI = "https://pypi.org/simple/"

    def test_a_final_release_runs_both_checks_against_pypi_not_the_wheel_url(self):
        phases: list[list[str]] = []
        checks: list[list[str]] = []
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r")
        with patch.object(release_platform, "run_verify_phase", side_effect=phases.append), patch.object(
            release_platform, "run_clean_machine_check", side_effect=checks.append
        ), patch.object(publish_sinks, "wait_for_index") as waited:
            release_platform.run_post_publish_verification(
                "0.1.0",
                _RELEASE_LOCATION,
                sink,
                index_location=publish_sinks.PublishedLocation(index_url=self._PYPI),
                installs_directly=True,
            )
        waited.assert_called_once_with(self._PYPI, release_platform.release.release_artifact_names("0.1.0"))
        assert phases == [["--phase", "install", "--index-url", self._PYPI, "--version", "0.1.0"]]
        assert checks == [["--index-url", self._PYPI]]

    def test_a_release_candidate_checks_the_testpypi_files_without_exposing_its_other_packages(self):
        """TestPyPI holds stray uploads of our dependencies, so both checks get an index that
        serves only the artalized files TestPyPI published."""
        files = {
            "artalized-0.1.0rc1-py3-none-any.whl": b"wheel from TestPyPI",
            "artalized-0.1.0rc1.tar.gz": b"sdist from TestPyPI",
        }
        page = "".join(
            f'<a href="https://files.invalid/{name}#sha256={hashlib.sha256(content).hexdigest()}">{name}</a>'
            for name, content in files.items()
        )
        installs: list[list[str]] = []
        checks: list[dict[str, bytes]] = []

        def verify_phase(arguments: list[str]) -> None:
            index_url = arguments[arguments.index("--index-url") + 1]
            assert index_url.startswith("http://127.0.0.1:")
            with urllib.request.urlopen(f"{index_url}artalized/artalized-0.1.0rc1-py3-none-any.whl") as response:
                assert response.read() == b"wheel from TestPyPI"
            with pytest.raises(urllib.error.HTTPError):
                urllib.request.urlopen(f"{index_url}google-auth/")
            installs.append(arguments)

        def clean_machine_check(arguments: list[str]) -> None:
            option, dist_dir = arguments
            assert option == "--dist-dir"
            checks.append({path.name: path.read_bytes() for path in Path(dist_dir).iterdir()})

        with patch.object(release_platform, "run_verify_phase", side_effect=verify_phase), patch.object(
            release_platform, "run_clean_machine_check", side_effect=clean_machine_check
        ), patch.object(publish_sinks, "wait_for_index") as waited, patch.object(
            publish_sinks, "_fetch_index_page", return_value=page
        ), patch.object(publish_sinks, "_download_file", side_effect=lambda url: files[url.rsplit("/", 1)[1]]):
            release_platform.verify_package_index_install("0.1.0rc1", self._INDEX, installs_directly=False)
        waited.assert_called_once_with(self._INDEX, tuple(files))
        assert len(installs) == 1
        assert checks == [files]

    def test_a_failing_clean_machine_check_fails_the_release(self):
        with patch.object(release_platform.subprocess, "run", return_value=_completed(1)) as mock_run, pytest.raises(
            release_platform.ReleasePlatformError, match="clean-machine check failed"
        ):
            release_platform.run_clean_machine_check(["--index-url", self._PYPI])
        command = mock_run.call_args.args[0]
        assert Path(command[1]).is_file()
        assert command[2:] == ["--index-url", self._PYPI]

    def test_a_host_without_docker_is_refused_before_any_build_or_publish(self):
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(
            release_platform, "check_clean_machine_prerequisite", _REAL_CLEAN_MACHINE_PREREQUISITE
        ), patch.object(release_platform.shutil, "which", return_value=None), patch.object(
            release_platform, "run_preflight_checks", side_effect=AssertionError("must not start")
        ), pytest.raises(release_platform.ReleasePlatformError, match="docker"):
            release_platform.run(args)


class TestReleaseCandidateBuild:
    def test_a_release_candidate_bumps_to_the_plain_version_and_stamps_only_the_distribution(self, tmp_path):
        calls: list[tuple] = []
        with patch.object(release_platform.release, "bump_all", side_effect=lambda v: calls.append(("bump", v))), patch.object(
            release_platform.release, "apply_release_candidate_version", side_effect=lambda v: calls.append(("rc", v))
        ), patch.object(release_platform.release, "build_all", side_effect=lambda v, d: calls.append(("build", v))):
            release_platform.build_python_distributions("0.1.0rc1", tmp_path)
        assert calls == [("bump", "0.1.0"), ("rc", "0.1.0rc1"), ("build", "0.1.0rc1")]

    def test_a_final_release_stamps_no_candidate_version(self, tmp_path):
        with patch.object(release_platform.release, "bump_all"), patch.object(
            release_platform.release, "apply_release_candidate_version", side_effect=AssertionError("not a candidate")
        ), patch.object(release_platform.release, "build_all"):
            release_platform.build_python_distributions("0.1.0", tmp_path)

    def test_the_upgrade_rehearsal_of_a_candidate_moves_to_the_next_patch(self):
        assert release_platform.next_patch_version("0.1.0rc1") == "0.1.1"


class TestTagModeRun:
    def test_a_mismatched_tag_is_rejected_before_preflight_build_or_sink(self, tmp_path):
        args = release_platform.parse_args(["--tag", "v9.9.9", "--dry-run"])
        with patch.object(
            release_platform, "run_preflight_checks", side_effect=AssertionError("preflight must not run")
        ), patch.object(
            release_platform, "build_python_distributions", side_effect=AssertionError("must not build")
        ), patch.object(
            release_platform.publish_sinks, "LocalHttpSink", side_effect=AssertionError("must not create a sink")
        ):
            with pytest.raises(release_platform.ReleasePlatformError, match="disagrees with VERSION"):
                release_platform.run(args)

    def test_a_matching_tag_never_commits_or_pushes(self):
        args = release_platform.parse_args(["--tag", "v0.1.0"])
        with patch.object(release_platform, "check_tag_matches_version_source", return_value="0.1.0"), patch.object(release_platform, "run_preflight_checks") as mock_preflight, patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "build_release_notes", return_value="notes"
        ), patch.object(release_platform, "run_post_publish_verification"), patch.object(
            release_platform, "commit_and_push_version_bump", side_effect=AssertionError("tag mode must not push")
        ), patch.object(
            release_platform.publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION
        ) as mock_publish:
            release_platform.run(args, input_func=lambda _prompt: "0.1.0")
        assert mock_preflight.call_args.kwargs["tag_mode"] is True
        assert mock_publish.call_args.kwargs["tag"] == "v0.1.0"
        assert mock_publish.call_args.kwargs["notes"] == "notes"


class TestRunPythonTestMatrix:
    def test_passes_when_every_component_is_green(self, tmp_path):
        with patch.object(release_platform.subprocess, "run", return_value=_completed(0)):
            release_platform.run_python_test_matrix(tmp_path)  # does not raise

    def test_raises_naming_every_failing_component(self, tmp_path):
        def fake_run(command, cwd, **kwargs):
            failing = str(cwd).endswith("cli") or str(cwd).endswith("server")
            return _completed(1 if failing else 0, stdout="FAILED test_x\n")

        with patch.object(release_platform.subprocess, "run", side_effect=fake_run):
            with pytest.raises(release_platform.ReleasePlatformError) as excinfo:
                release_platform.run_python_test_matrix(tmp_path)
        assert "cli" in str(excinfo.value)
        assert "server" in str(excinfo.value)
        assert "pipeline" not in str(excinfo.value).split("\n\n")[0]



class TestRunPreflightChecks:
    def test_skip_tests_bypasses_the_test_matrix(self, tmp_path):
        with patch.object(
            release_platform.release, "check_versions_in_sync", return_value="1.2.2"
        ), patch.object(
            release_platform.release, "check_pack_versions_in_sync"
        ), patch.object(
            release_platform, "check_clean_working_tree"
        ), patch.object(release_platform, "check_changelog_has_entry"), patch.object(
            release_platform, "run_python_test_matrix"
        ) as mock_tests:
            release_platform.run_preflight_checks("1.2.3", skip_tests=True, repo_root=tmp_path)
        mock_tests.assert_not_called()

    def test_a_failing_check_stops_before_the_test_matrix_ever_runs(self, tmp_path):
        with patch.object(
            release_platform, "check_clean_working_tree", side_effect=release_platform.ReleasePlatformError("dirty")
        ), patch.object(
            release_platform.release, "check_versions_in_sync", return_value="1.2.2"
        ), patch.object(
            release_platform.release, "check_pack_versions_in_sync"
        ), patch.object(
            release_platform, "run_python_test_matrix"
        ) as mock_tests:
            with pytest.raises(release_platform.ReleasePlatformError, match="dirty"):
                release_platform.run_preflight_checks("1.2.3", skip_tests=False, repo_root=tmp_path)
        mock_tests.assert_not_called()

    def test_refuses_when_the_target_version_has_not_moved(self, tmp_path):
        """AC-003: the release operation refuses to publish if the version has not moved."""
        with patch.object(
            release_platform.release, "check_versions_in_sync", return_value="1.2.3"
        ), patch.object(
            release_platform.release, "check_pack_versions_in_sync"
        ), patch.object(
            release_platform, "check_clean_working_tree"
        ) as mock_clean, patch.object(
            release_platform, "run_python_test_matrix"
        ) as mock_tests:
            with pytest.raises(release_platform.ReleasePlatformError, match="already at version 1.2.3"):
                release_platform.run_preflight_checks("1.2.3", skip_tests=False, repo_root=tmp_path)
        mock_clean.assert_not_called()
        mock_tests.assert_not_called()

    def test_proceeds_when_the_target_version_has_moved(self, tmp_path):
        with patch.object(
            release_platform.release, "check_versions_in_sync", return_value="1.2.2"
        ), patch.object(
            release_platform.release, "check_pack_versions_in_sync"
        ), patch.object(
            release_platform, "check_clean_working_tree"
        ), patch.object(release_platform, "check_changelog_has_entry"), patch.object(
            release_platform, "run_python_test_matrix"
        ) as mock_tests:
            release_platform.run_preflight_checks("1.2.3", skip_tests=False, repo_root=tmp_path)
        mock_tests.assert_called_once()


class TestConfirmPublish:
    def test_local_http_sink_auto_proceeds_without_a_prompt(self):
        sink = publish_sinks.LocalHttpSink()
        prompted = []

        def fake_input(prompt):
            prompted.append(prompt)
            return "should not be called"

        approved = release_platform.confirm_publish("1.2.3", sink, [], input_func=fake_input)
        assert approved is True
        assert prompted == []

    def test_a_real_sink_always_prompts_with_no_bypass(self):
        """AC-003: 'never auto-confirmed' -- there is no flag, argument, or code path that
        skips the interactive prompt for a real (GitHubReleaseSink) publish. `confirm_publish`
        takes no auto-confirm parameter at all; this test pins that absence.
        """
        assert "auto_yes" not in release_platform.confirm_publish.__code__.co_varnames
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")
        prompted = []

        def fake_input(prompt):
            prompted.append(prompt)
            return "1.2.3"

        approved = release_platform.confirm_publish("1.2.3", sink, [], input_func=fake_input)
        assert approved is True
        assert len(prompted) == 1  # the prompt was always shown -- never bypassed

    def test_matching_typed_version_confirms_a_real_publish(self):
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")
        approved = release_platform.confirm_publish("1.2.3", sink, [], input_func=lambda _prompt: "1.2.3")
        assert approved is True

    def test_anything_else_declines_a_real_publish(self):
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")
        approved = release_platform.confirm_publish("1.2.3", sink, [], input_func=lambda _prompt: "")
        assert approved is False


def _fake_repo_with_packs(tmp_path):
    """Lay down the pack manifests `bumped_version_files` derives its list from."""
    for pack in ("alpha", "beta"):
        pack_dir = tmp_path / "packs" / pack
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            f'{{\n  "name": "{pack}",\n  "version": "0.1.0"\n}}\n', encoding="utf-8"
        )
    return tmp_path


class TestCommitAndPushVersionBump:
    def test_stages_commits_and_pushes_every_version_file(self, tmp_path):
        repo = _fake_repo_with_packs(tmp_path)
        calls = []

        def fake_run(command, cwd, **kwargs):
            calls.append(command)
            return _completed(0)

        with patch.object(release_platform.subprocess, "run", side_effect=fake_run):
            release_platform.commit_and_push_version_bump("1.2.3", repo)

        assert calls[0][:2] == ["git", "add"]
        for bumped_file in (
            "server/pyproject.toml",
            "cli/pyproject.toml",
            "pipeline/pyproject.toml",
            "packs-dist/pyproject.toml",
            "packs/alpha/manifest.json",
            "packs/beta/manifest.json",
        ):
            assert bumped_file in calls[0]
        assert calls[1][:2] == ["git", "commit"]
        assert "v1.2.3" in calls[1][-1]
        assert calls[2] == ["git", "push"]

    def test_raises_when_the_commit_fails(self, tmp_path):
        def fake_run(command, cwd, **kwargs):
            if command[:2] == ["git", "commit"]:
                return _completed(1, stderr="nothing to commit")
            return _completed(0)

        with patch.object(release_platform.subprocess, "run", side_effect=fake_run):
            with pytest.raises(release_platform.ReleasePlatformError, match="git commit"):
                release_platform.commit_and_push_version_bump("1.2.3", _fake_repo_with_packs(tmp_path))

    def test_raises_when_the_push_fails(self, tmp_path):
        def fake_run(command, cwd, **kwargs):
            if command == ["git", "push"]:
                return _completed(1, stderr="rejected")
            return _completed(0)

        with patch.object(release_platform.subprocess, "run", side_effect=fake_run):
            with pytest.raises(release_platform.ReleasePlatformError, match="git push"):
                release_platform.commit_and_push_version_bump("1.2.3", _fake_repo_with_packs(tmp_path))


class TestRevertVersionBump:
    def test_checks_out_every_version_file(self, tmp_path):
        repo = _fake_repo_with_packs(tmp_path)
        with patch.object(release_platform.subprocess, "run", return_value=_completed(0)) as mock_run:
            release_platform.revert_version_bump(repo)

        (command,), _kwargs = mock_run.call_args
        assert command[:3] == ["git", "checkout", "--"]
        for bumped_file in (
            "server/pyproject.toml",
            "cli/pyproject.toml",
            "pipeline/pyproject.toml",
            "packs-dist/pyproject.toml",
            "packs/alpha/manifest.json",
            "packs/beta/manifest.json",
        ):
            assert bumped_file in command

    def test_reverting_and_committing_name_the_same_files(self, tmp_path):
        """The two paths must not drift: a file bumped but never reverted leaves
        residue behind a --dry-run, and one reverted but never committed publishes a
        partial bump."""
        repo = _fake_repo_with_packs(tmp_path)
        commit_calls = []

        with patch.object(release_platform.subprocess, "run", side_effect=lambda command, cwd, **kwargs: (commit_calls.append(command), _completed(0))[1]):
            release_platform.commit_and_push_version_bump("1.2.3", repo)
        with patch.object(release_platform.subprocess, "run", return_value=_completed(0)) as mock_run:
            release_platform.revert_version_bump(repo)

        (revert_command,), _kwargs = mock_run.call_args
        assert set(commit_calls[0][2:]) == set(revert_command[3:])


@pytest.fixture(autouse=True)
def _no_visibility_lookup_or_tree_scan(request):
    """`run()` guards the tagged tree through `gh repo view` and `git archive`. Stub that seam for
    every test except the ones that exercise the guard itself, so none shells out to `gh`."""
    if "TestAcmeContentGuards" in request.node.nodeid:
        yield
        return
    with patch.object(release_platform.release, "check_tagged_tree"):
        yield


def _passed_check(_inputs, _ref, assets):
    digests = {asset: hashlib.sha256(asset.read_bytes()).hexdigest() for asset in assets}
    return SimpleNamespace(digests=digests)


@pytest.fixture(autouse=True)
def _no_overlap_gate(request):
    """`run()` compares the release with a clone of acme. Stub that seam for every test
    except the ones about the gate, so none clones, touches the network or needs its inputs."""
    if "TestOverlapGate::" in request.node.nodeid:
        yield
        return
    with patch.object(release_platform.release, "resolve_overlap_inputs", return_value=object()), patch.object(
        release_platform.release, "run_overlap_check", side_effect=_passed_check
    ):
        yield


@pytest.fixture(autouse=True)
def _never_touch_the_real_changelog(request):
    """`run()` extracts notes from, and on --dry-run stamps, the repository's CHANGELOG.md.
    Stub those seams for the run-level tests so no test ever reads or rewrites the real file."""
    if "TestRunDoesNotConstructGitHubReleaseSinkOnDryRun" not in request.node.nodeid:
        yield
        return
    with patch.object(release_platform, "build_release_notes", return_value="notes"), patch.object(
        release_platform, "stamp_changelog_for_dry_run", return_value=False
    ), patch.object(release_platform, "check_changelog_has_entry"), patch.object(
        release_platform, "revert_changelog_stamp"
    ):
        yield


class TestRunDoesNotConstructGitHubReleaseSinkOnDryRun:
    def _args(self, *, dry_run: bool):
        return release_platform.parse_args(
            [
                "--version",
                "1.2.3",
                *(["--dry-run"] if dry_run else []),
            ]
        )

    def test_dry_run_uses_local_http_sink_and_never_constructs_a_github_sink(self):
        args = self._args(dry_run=True)
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "run_post_publish_verification"
        ), patch.object(release_platform, "revert_version_bump") as mock_revert, patch.object(
            release_platform, "commit_and_push_version_bump", side_effect=AssertionError("must not commit/push on --dry-run")
        ), patch.object(
            release_platform.publish_sinks, "GitHubReleaseSink", side_effect=AssertionError("must not be constructed on --dry-run")
        ):
            release_platform.run(args)  # does not raise -- confirms no GitHubReleaseSink was ever built
        mock_revert.assert_called_once()  # dry run leaves no bumped-file residue behind (AC-005)

    def test_dry_run_reverts_a_changelog_stamp_only_when_it_made_the_stamp(self):
        args = self._args(dry_run=True)
        for stamped, expect_revert in ((True, True), (False, False)):
            with patch.object(release_platform, "run_preflight_checks"), patch.object(
                release_platform, "build_python_distributions", return_value=[]
            ), patch.object(
                release_platform, "run_post_publish_verification"
            ), patch.object(release_platform, "revert_version_bump"), patch.object(
                release_platform, "stamp_changelog_for_dry_run", return_value=stamped
            ), patch.object(release_platform, "revert_changelog_stamp") as mock_revert_stamp:
                release_platform.run(args)
            assert mock_revert_stamp.called is expect_revert

    def test_real_publish_path_constructs_a_github_release_sink(self):
        args = self._args(dry_run=False)
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "run_post_publish_verification"
        ), patch.object(release_platform, "commit_and_push_version_bump") as mock_commit, patch.object(
            release_platform.publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION
        ) as mock_publish:
            release_platform.run(args, input_func=lambda _prompt: "1.2.3")
        mock_commit.assert_called_once_with("1.2.3")
        mock_publish.assert_called_once()

    def test_real_publish_path_never_reaches_publish_without_the_typed_confirmation(self):
        """AC-003, negative case: a declined prompt (anything other than the exact typed
        version) must stop before `sink.publish()` is ever called -- AND before the
        version-bump commit/push ever happens, since that push is itself an external,
        effectively-irreversible side effect that must not land on a declined confirmation."""
        args = self._args(dry_run=False)
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "commit_and_push_version_bump"
        ) as mock_commit, patch.object(
            release_platform.publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION
        ) as mock_publish:
            with pytest.raises(release_platform.ReleasePlatformError, match="not confirmed"):
                release_platform.run(args, input_func=lambda _prompt: "definitely not the version")
        mock_publish.assert_not_called()
        mock_commit.assert_not_called()

    def test_real_publish_path_commits_and_pushes_only_after_confirmation(self):
        """AC-003, ordering: `commit_and_push_version_bump` must run strictly after
        `confirm_publish` has approved -- never before it. Recording both calls on a
        shared manager proves the order, not just that both eventually happened."""
        args = self._args(dry_run=False)
        call_order: list[str] = []
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "run_post_publish_verification"
        ), patch.object(
            release_platform,
            "confirm_publish",
            side_effect=lambda *a, **k: call_order.append("confirm_publish") or True,
        ), patch.object(
            release_platform,
            "commit_and_push_version_bump",
            side_effect=lambda *a, **k: call_order.append("commit_and_push_version_bump"),
        ), patch.object(
            release_platform.publish_sinks.GitHubReleaseSink, "publish", return_value=_RELEASE_LOCATION
        ):
            release_platform.run(args, input_func=lambda _prompt: "1.2.3")
        assert call_order == ["confirm_publish", "commit_and_push_version_bump"]


class TestMainSurfacesSiblingScriptValidationErrorsCleanly:
    """A malformed --version raises release.ReleaseError from inside the composed build
    step -- main() must catch
    those too (not just its own ReleasePlatformError), or the operator sees a raw
    traceback instead of the same clean 'FAIL: ...' every other precondition failure
    produces.

    Preflight is stubbed out here, so the dry run's clean-tree guarantee is too: its
    revert (`git checkout --` on every version file) and changelog unstamp would run
    against the developer's real checkout and discard uncommitted edits. Both are
    stubbed alongside it.
    """

    @pytest.fixture(autouse=True)
    def _never_touch_the_real_checkout(self, monkeypatch):
        monkeypatch.setattr(release_platform, "revert_version_bump", lambda *a, **k: None)
        monkeypatch.setattr(release_platform, "revert_changelog_stamp", lambda *a, **k: None)
        monkeypatch.setattr(release_platform, "stamp_changelog_for_dry_run", lambda *a, **k: False)

    def test_an_invalid_python_version_fails_cleanly_not_with_a_traceback(self, monkeypatch, capsys):
        monkeypatch.setattr(release_platform, "run_preflight_checks", lambda *a, **k: None)
        rc = release_platform.main(["--version", "not-a-version", "--dry-run"])
        assert rc == 1
        err = capsys.readouterr().err
        assert "FAIL:" in err
        assert "not-a-version" in err




class TestIndexRehearsal:
    """REQ-PLATFORM-071 AC-002 to AC-005: the dry run proves the one-command install, install.sh
    and the upgrade against its loopback package index, in that order, with HTTP URLs only."""

    _BASE = "http://127.0.0.1:4321/"
    _LOCATION = publish_sinks.PublishedLocation(asset_base_url=_BASE, index_url=_BASE + "simple/")

    def _rehearse(self, tmp_path):
        phases: list[list[str]] = []
        sink = release_platform.publish_sinks.LocalHttpSink()
        rehearsal_wheel = tmp_path / "artalized-1.2.4-py3-none-any.whl"
        with patch.object(release_platform, "run_verify_phase", side_effect=phases.append), patch.object(
            release_platform, "build_upgrade_rehearsal", return_value=("1.2.4", [rehearsal_wheel])
        ) as build, patch.object(sink, "add_assets", return_value=self._LOCATION) as add_assets:
            release_platform.run_post_publish_verification("1.2.3", self._LOCATION, sink)
        return phases, build, add_assets, rehearsal_wheel

    @staticmethod
    def _option(arguments: list[str], name: str) -> str | None:
        return arguments[arguments.index(name) + 1] if name in arguments else None

    def test_install_pipx_installer_then_upgrade_run_in_order(self, tmp_path):
        phases, _build, _add, _wheel = self._rehearse(tmp_path)
        assert [(self._option(p, "--phase"), self._option(p, "--tool-manager"), self._option(p, "--version")) for p in phases] == [
            ("install", None, "1.2.3"),
            ("install", "pipx", "1.2.3"),
            ("installer", None, "1.2.3"),
            ("upgrade", None, "1.2.4"),
        ]

    def test_every_phase_installs_from_the_loopback_index_only(self, tmp_path):
        phases, _build, _add, _wheel = self._rehearse(tmp_path)
        assert {self._option(p, "--index-url") for p in phases} == {self._BASE + "simple/"}
        assert self._option(phases[2], "--installer-url") == self._BASE + "install.sh"
        for arguments in phases:
            assert "--source-base-url" not in arguments
            assert not any("pypi.org" in argument for argument in arguments)

    def test_the_upgrade_runs_on_the_uv_install_after_the_newer_build_joins_the_same_index(self, tmp_path):
        phases, build, add_assets, wheel = self._rehearse(tmp_path)
        assert self._option(phases[3], "--state-dir") == self._option(phases[0], "--state-dir")
        build.assert_called_once()
        add_assets.assert_called_once_with([wheel])

    def test_a_real_release_installs_the_published_wheel_by_url(self):
        phases: list[list[str]] = []
        sink = release_platform.publish_sinks.GitHubReleaseSink(owner="o", repo="r")
        with patch.object(release_platform, "run_verify_phase", side_effect=phases.append):
            release_platform.run_post_publish_verification("1.2.3", _RELEASE_LOCATION, sink)
        assert phases == [["--phase", "wheel-url", "--source-base-url", "https://example.invalid/", "--version", "1.2.3"]]

    def test_the_dry_run_hands_its_sink_to_the_verification(self):
        args = release_platform.parse_args(["--version", "1.2.3", "--dry-run"])
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(
            release_platform, "run_post_publish_verification"
        ) as verification, patch.object(release_platform, "revert_version_bump"), patch.object(
            release_platform, "build_release_notes", return_value="notes"
        ), patch.object(release_platform, "stamp_changelog_for_dry_run", return_value=False), patch.object(
            release_platform, "check_changelog_has_entry"
        ):
            release_platform.run(args)
        assert isinstance(verification.call_args.args[2], release_platform.publish_sinks.LocalHttpSink)

    @pytest.mark.parametrize("has_docker", [True, False])
    def test_the_dry_run_runs_the_quick_start_on_its_own_build_or_says_that_it_did_not(self, has_docker, capsys):
        args = release_platform.parse_args(["--version", "1.2.3", "--dry-run"])
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", return_value=[]
        ), patch.object(release_platform, "run_post_publish_verification"), patch.object(
            release_platform, "revert_version_bump"
        ), patch.object(release_platform, "build_release_notes", return_value="notes"), patch.object(
            release_platform, "stamp_changelog_for_dry_run", return_value=False
        ), patch.object(release_platform, "check_changelog_has_entry"), patch.object(
            release_platform, "rehearse_clean_machine_check", _REAL_CLEAN_MACHINE_REHEARSAL
        ), patch.object(
            release_platform.shutil, "which", return_value="/usr/bin/docker" if has_docker else None
        ), patch.object(release_platform, "run_clean_machine_check") as check:
            release_platform.run(args)
        checked = [call.args[0] for call in check.call_args_list]
        assert checked == ([["--dist-dir", str(_REPO_ROOT / "dist" / "1.2.3")]] if has_docker else [])
        assert ("clean-machine check did not run" in capsys.readouterr().out) is not has_docker


class TestUpgradeRehearsalBuild:
    def test_next_patch_version(self):
        assert release_platform.next_patch_version("0.9.9") == "0.9.10"

    def test_builds_the_next_patch_version_and_restores_the_pyproject(self, tmp_path):
        project = tmp_path / "platform-dist"
        project.mkdir()
        original = '[project]\nname = "artalized"\nversion = "1.2.3"\n'
        (project / "pyproject.toml").write_text(original, encoding="utf-8")
        out_dir = tmp_path / "out"
        seen_versions = []

        def fake_build(command, cwd=None, **_kwargs):
            seen_versions.append(release_platform.release.read_version("platform-dist", tmp_path))
            out_dir.mkdir(exist_ok=True)
            for name in release_platform.release.release_artifact_names("1.2.4"):
                (out_dir / name).write_bytes(b"")
            return _completed(0)

        with patch.object(release_platform.subprocess, "run", side_effect=fake_build), patch.object(
            release_platform.release, "inspect_artifact_files"
        ):
            newer, assets = release_platform.build_upgrade_rehearsal("1.2.3", out_dir, repo_root=tmp_path)

        assert newer == "1.2.4"
        assert seen_versions == ["1.2.4"]
        assert [asset.name for asset in assets] == ["artalized-1.2.4-py3-none-any.whl", "artalized-1.2.4.tar.gz"]
        assert (project / "pyproject.toml").read_text(encoding="utf-8") == original

    def test_a_failed_build_still_restores_the_pyproject(self, tmp_path):
        project = tmp_path / "platform-dist"
        project.mkdir()
        original = '[project]\nversion = "1.2.3"\n'
        (project / "pyproject.toml").write_text(original, encoding="utf-8")
        with patch.object(release_platform.subprocess, "run", return_value=_completed(1, stderr="boom")):
            with pytest.raises(release_platform.ReleasePlatformError, match="boom"):
                release_platform.build_upgrade_rehearsal("1.2.3", tmp_path / "out", repo_root=tmp_path)
        assert (project / "pyproject.toml").read_text(encoding="utf-8") == original


class TestDryRunStampsTheChangelogAfterTheBump:
    """A dry run for a new version stamps `## X.Y.Z` only once VERSION says X.Y.Z:
    release.stamp_changelog refuses a version that disagrees with the version source."""

    def test_the_bump_happens_before_the_stamp(self):
        order: list[str] = []
        args = release_platform.parse_args(["--version", "1.2.3", "--dry-run"])
        with patch.object(release_platform, "run_preflight_checks"), patch.object(
            release_platform, "build_python_distributions", side_effect=lambda *a: order.append("bump and build") or []
        ), patch.object(
            release_platform, "stamp_changelog_for_dry_run", side_effect=lambda *a: order.append("stamp") or False
        ), patch.object(release_platform, "check_changelog_has_entry"), patch.object(release_platform, "build_release_notes", return_value="notes"), patch.object(
            release_platform, "run_post_publish_verification"
        ), patch.object(release_platform, "revert_version_bump"):
            release_platform.run(args)
        assert order == ["bump and build", "stamp"]


class TestOverlapGate:
    """REQ-SECURITY-020: a release publishes only assets the overlap check passed."""

    _INPUTS = object()
    _VARIABLES = ("ACME_READ_TOKEN", "ACME_REPOSITORY_URL", "ARTALIZED_ACCEPTED_PASSAGES")

    @pytest.fixture
    def wheel(self, tmp_path):
        wheel = tmp_path / "artalized-1.2.3-py3-none-any.whl"
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("artalized/readme.txt", "plain text")
        return wheel

    @pytest.fixture
    def steps(self, wheel, monkeypatch):
        """Every step of `run()` replaced by a recorder; a test overrides the one it is about."""
        steps: list[str] = []

        def record(target, name, step, result=None):
            monkeypatch.setattr(target, name, lambda *args, **kwargs: steps.append(step) or result)

        for name in ("LocalHttpSink", "GitHubReleaseSink"):
            record(getattr(publish_sinks, name), "publish", "publish", _RELEASE_LOCATION)
        record(release_platform, "run_preflight_checks", "preflight")
        record(release_platform, "build_python_distributions", "build", [wheel])
        record(release_platform, "confirm_publish", "confirm", True)
        record(release_platform, "commit_and_push_version_bump", "commit")
        for name, result in (
            ("run_post_publish_verification", None),
            ("build_release_notes", "notes"),
            ("check_tag_matches_version_source", "1.2.3"),
            ("stamp_changelog_for_dry_run", False),
            ("check_changelog_has_entry", None),
            ("revert_version_bump", None),
        ):
            monkeypatch.setattr(release_platform, name, lambda *args, _result=result, **kwargs: _result)
        monkeypatch.setattr(release_platform.release, "check_tagged_tree", lambda *args, **kwargs: None)
        record(release_platform.release, "resolve_overlap_inputs", "resolve", self._INPUTS)

        def gate(inputs, ref, assets):
            steps.append("gate")
            return _passed_check(inputs, ref, assets)

        monkeypatch.setattr(release_platform.release, "run_overlap_check", gate)
        return steps

    @staticmethod
    def _run(*arguments):
        release_platform.run(release_platform.parse_args(list(arguments)))

    def test_inputs_come_before_preflight_and_the_gate_before_the_approval(self, steps):
        self._run("--version", "1.2.3")
        assert steps == ["resolve", "preflight", "build", "gate", "confirm", "commit", "publish"]

    @pytest.mark.parametrize(
        ("arguments", "ref"), [(("--version", "1.2.3"), "HEAD"), (("--tag", "v1.2.3"), "v1.2.3")]
    )
    def test_the_gate_checks_the_released_tree_and_every_asset(self, steps, wheel, monkeypatch, arguments, ref):
        calls = []
        monkeypatch.setattr(
            release_platform.release, "run_overlap_check", lambda *args: calls.append(args) or _passed_check(*args)
        )
        self._run(*arguments)
        assert calls == [(self._INPUTS, ref, [wheel, _SCRIPTS_DIR / "install.sh"])]

    @pytest.mark.parametrize("dry_run", [(), ("--dry-run",)], ids=["real", "dry-run"])
    def test_a_failing_gate_stops_before_the_approval(self, steps, monkeypatch, dry_run):
        def refuse(*_args):
            raise release_platform.release.ReleaseError("overlap refused")

        monkeypatch.setattr(release_platform.release, "run_overlap_check", refuse)
        with pytest.raises(release_platform.release.ReleaseError, match="overlap refused"):
            self._run("--version", "1.2.3", *dry_run)
        assert steps == ["resolve", "preflight", "build"]

    def test_an_asset_replaced_after_the_check_is_not_published(self, steps, wheel, monkeypatch):
        monkeypatch.setattr(
            release_platform, "confirm_publish", lambda *args, **kwargs: bool(wheel.write_bytes(b"replaced"))
        )
        with pytest.raises(release_platform.release.ReleaseError, match=wheel.name):
            self._run("--version", "1.2.3")
        assert "publish" not in steps

    def test_an_asset_replaced_after_the_check_reaches_no_package_index(self, steps, wheel, monkeypatch):
        """The index upload comes first and cannot be undone, so the digest check must precede it."""
        monkeypatch.setattr(
            release_platform, "confirm_publish", lambda *args, **kwargs: bool(wheel.write_bytes(b"replaced"))
        )
        with patch.object(publish_sinks.PackageIndexSink, "publish") as index_publish:
            with pytest.raises(release_platform.release.ReleaseError, match=wheel.name):
                self._run("--tag", "v1.2.3")
        index_publish.assert_not_called()

    def test_a_real_release_without_digests_is_not_published(self, steps, monkeypatch):
        monkeypatch.setattr(
            release_platform.release, "run_overlap_check", lambda *_args: SimpleNamespace(digests={})
        )
        with pytest.raises(release_platform.release.ReleaseError, match="not checked"):
            self._run("--version", "1.2.3")
        assert "publish" not in steps

    def test_a_dry_run_without_inputs_continues_and_says_the_check_did_not_run(self, steps, monkeypatch, capsys):
        monkeypatch.setattr(release_platform.release, "resolve_overlap_inputs", lambda *, required: None)
        monkeypatch.setattr(release_platform.release, "has_overlap_check", lambda: True)
        self._run("--version", "1.2.3", "--dry-run")
        assert "gate" not in steps
        assert "publish" in steps
        closing = capsys.readouterr().out.split("DRY RUN PASSED")[1]
        assert "overlap check did not run" in closing

    def test_a_checked_dry_run_does_not_say_the_check_did_not_run(self, steps, capsys):
        self._run("--version", "1.2.3", "--dry-run")
        assert "gate" in steps
        assert "did not run" not in capsys.readouterr().out

    def test_verify_only_needs_no_inputs(self, steps, monkeypatch):
        monkeypatch.setattr(release_platform.release, "check_all_in_sync", lambda root: "1.2.3")
        self._run("--tag", "v1.2.3", "--verify-only")
        assert steps == []


