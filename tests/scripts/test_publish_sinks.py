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

"""Unit tests for scripts/publish_sinks.py.

`GitHubReleaseSink` is exercised with `subprocess.run` mocked -- this suite never invokes a
real `gh` command, per .claude/rules/external-resources.md. `LocalHttpSink` is exercised for
real: it is itself the loopback substitute, so proving it actually serves a file over HTTP is
the point, and involves no external network access (bound to 127.0.0.1 only).
"""

import hashlib
import importlib.util
import sys
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SINKS_SCRIPT = _REPO_ROOT / "scripts" / "publish_sinks.py"

_spec = importlib.util.spec_from_file_location("publish_sinks", _SINKS_SCRIPT)
publish_sinks = importlib.util.module_from_spec(_spec)
sys.modules["publish_sinks"] = publish_sinks
_spec.loader.exec_module(publish_sinks)


def _completed_process(returncode: int, stderr: str = ""):
    class _Result:
        pass

    result = _Result()
    result.returncode = returncode
    result.stdout = ""
    result.stderr = stderr
    return result


class TestGitHubReleaseSink:
    def test_publish_invokes_gh_release_create_with_expected_argv(self, tmp_path):
        asset = tmp_path / "artalized_server-1.0.0-py3-none-any.whl"
        asset.write_bytes(b"wheel")
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")

        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            location = sink.publish(tag="v1.0.0", title="v1.0.0", notes="See CHANGELOG.md", assets=[asset])

        assert location.asset_base_url == "https://github.com/Artalized/artalized/releases/download/v1.0.0/"
        (command,), _kwargs = mock_run.call_args
        assert command[:4] == ["gh", "release", "create", "v1.0.0"]
        assert str(asset) in command
        assert "--repo" in command and "Artalized/artalized" in command
        assert "--title" in command and "v1.0.0" in command

    def test_publish_raises_on_nonzero_exit_and_never_hides_the_failure(self, tmp_path):
        asset = tmp_path / "artalized_server-1.0.0-py3-none-any.whl"
        asset.write_bytes(b"wheel")
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")

        with patch.object(
            publish_sinks.subprocess, "run", return_value=_completed_process(1, stderr="tag already exists")
        ):
            with pytest.raises(publish_sinks.PublishError, match="tag already exists"):
                sink.publish(tag="v1.0.0", title="v1.0.0", notes="notes", assets=[asset])

    def test_describe_names_the_real_permanent_target(self):
        sink = publish_sinks.GitHubReleaseSink(owner="Artalized", repo="artalized")
        description = sink.describe()
        assert "Artalized/artalized" in description
        assert "REAL" in description


class TestLocalHttpSink:
    def test_publish_serves_assets_over_loopback_http(self, tmp_path):
        asset = tmp_path / "artalized-1.0.0-py3-none-any.whl"
        asset.write_bytes(b"pipeline wheel contents")

        with publish_sinks.LocalHttpSink() as sink:
            base_url = sink.publish(tag="v1.0.0", title="v1.0.0", notes="notes", assets=[asset]).asset_base_url

            assert base_url.startswith("http://127.0.0.1:")
            fetched = urllib.request.urlopen(base_url + asset.name, timeout=5).read()
            assert fetched == b"pipeline wheel contents"

    def test_close_stops_the_server(self, tmp_path):
        asset = tmp_path / "artalized-1.0.0.tar.gz"
        asset.write_bytes(b"cli wheel contents")

        sink = publish_sinks.LocalHttpSink()
        base_url = sink.publish(tag="v1.0.0", title="v1.0.0", notes="notes", assets=[asset]).asset_base_url
        sink.close()

        with pytest.raises(urllib.error.URLError):
            urllib.request.urlopen(base_url + asset.name, timeout=2)

    def test_describe_names_it_as_a_dry_run_substitute(self):
        with publish_sinks.LocalHttpSink() as sink:
            description = sink.describe()
        assert "dry run" in description.lower()
        assert "no external side effect" in description.lower()


def _write(path: Path, content: bytes) -> Path:
    path.write_bytes(content)
    return path


class TestLocalHttpSinkPackageIndex:
    """REQ-PLATFORM-071 AC-005: the dry run installs `artalized` from a loopback package index."""

    def test_publish_serves_a_pep_503_index_of_the_artalized_distribution_only(self, tmp_path):
        wheel = _write(tmp_path / "artalized-1.0.0-py3-none-any.whl", b"wheel")
        sdist = _write(tmp_path / "artalized-1.0.0.tar.gz", b"sdist")
        installer = _write(tmp_path / "install.sh", b"#!/bin/sh\n")
        client = _write(tmp_path / "artalized_ui-1.0.0+1-web.zip", b"zip")

        with publish_sinks.LocalHttpSink() as sink:
            location = sink.publish(tag="v1.0.0", title="t", notes="n", assets=[wheel, sdist, installer, client])
            base_url, index_url = location.asset_base_url, location.index_url
            page = urllib.request.urlopen(index_url + "artalized/", timeout=5).read().decode()
            fetched = urllib.request.urlopen(index_url + "artalized/" + wheel.name, timeout=5).read()
            fetched_installer = urllib.request.urlopen(base_url + "install.sh", timeout=5).read()

        assert index_url == base_url + "simple/"
        assert f'href="{wheel.name}#sha256={hashlib.sha256(b"wheel").hexdigest()}"' in page
        assert f'href="{sdist.name}#sha256=' in page
        assert "install.sh" not in page and "artalized_ui" not in page
        assert fetched == b"wheel"
        assert fetched_installer == b"#!/bin/sh\n"

    def test_add_assets_puts_a_newer_version_on_the_same_index(self, tmp_path):
        first = _write(tmp_path / "artalized-1.0.0-py3-none-any.whl", b"one")
        newer_dir = tmp_path / "newer"
        newer_dir.mkdir()
        newer = _write(newer_dir / "artalized-1.0.1-py3-none-any.whl", b"two")

        with publish_sinks.LocalHttpSink() as sink:
            location = sink.publish(tag="v1.0.0", title="t", notes="n", assets=[first])
            assert sink.add_assets([newer]) == location
            page = urllib.request.urlopen(location.index_url + "artalized/", timeout=5).read().decode()

        assert first.name in page and newer.name in page

    def test_add_assets_before_publish_is_an_error(self, tmp_path):
        with publish_sinks.LocalHttpSink() as sink:
            with pytest.raises(publish_sinks.PublishError, match="publish"):
                sink.add_assets([_write(tmp_path / "artalized-1.0.1.tar.gz", b"x")])


_PUBLIC_RUN = {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "Artalized/artalized"}


class TestCheckRunRepositoryName:
    def test_the_public_repositorys_own_actions_run_passes(self):
        publish_sinks.check_run_repository_name(_PUBLIC_RUN)

    @pytest.mark.parametrize(
        "environ",
        [
            {},
            {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "someone/artalized"},
            {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "Artalized/artalized-fork"},
            {"GITHUB_ACTIONS": "true"},
            {"GITHUB_REPOSITORY": "Artalized/artalized"},
            {"GITHUB_ACTIONS": "false", "GITHUB_REPOSITORY": "Artalized/artalized"},
        ],
    )
    def test_any_other_run_is_refused(self, environ):
        with pytest.raises(publish_sinks.PublishError, match="only the public repository Artalized/artalized"):
            publish_sinks.check_run_repository_name(environ)


class TestPackageIndexSink:
    def _assets(self, tmp_path, version="0.1.0"):
        wheel = _write(tmp_path / f"artalized-{version}-py3-none-any.whl", b"wheel")
        sdist = _write(tmp_path / f"artalized-{version}.tar.gz", b"sdist")
        installer = _write(tmp_path / "install.sh", b"#!/bin/sh\n")
        client = _write(tmp_path / "artalized_ui-0.1.0+1-web.tar.gz", b"ui")
        return wheel, sdist, installer, client

    def test_publishes_only_the_wheel_and_sdist_through_trusted_publishing(self, tmp_path, monkeypatch):
        for name, value in _PUBLIC_RUN.items():
            monkeypatch.setenv(name, value)
        wheel, sdist, installer, client = self._assets(tmp_path)
        sink = publish_sinks.PackageIndexSink(publish_sinks.PYPI)

        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            location = sink.publish(tag="v0.1.0", title="t", notes="n", assets=[wheel, sdist, installer, client])

        command = mock_run.call_args.args[0]
        assert command[:2] == ["uv", "publish"]
        assert command[command.index("--trusted-publishing") + 1] == "always"
        assert command[command.index("--publish-url") + 1] == "https://upload.pypi.org/legacy/"
        assert command[command.index("--check-url") + 1] == "https://pypi.org/simple/"
        assert command[-2:] == [str(wheel), str(sdist)]
        assert location == publish_sinks.PublishedLocation(index_url="https://pypi.org/simple/")

    def test_no_token_or_password_is_ever_passed(self, tmp_path, monkeypatch):
        for name, value in _PUBLIC_RUN.items():
            monkeypatch.setenv(name, value)
        wheel, sdist, *_rest = self._assets(tmp_path)
        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            publish_sinks.PackageIndexSink(publish_sinks.PYPI).publish(tag="v0.1.0", title="", notes="", assets=[wheel, sdist])
        command = mock_run.call_args.args[0]
        for forbidden in ("--token", "--password", "--username", "-t", "-p", "-u"):
            assert forbidden not in command

    def test_a_release_candidate_goes_to_testpypi(self, tmp_path, monkeypatch):
        for name, value in _PUBLIC_RUN.items():
            monkeypatch.setenv(name, value)
        wheel, sdist, *_rest = self._assets(tmp_path, "0.1.0rc1")
        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            location = publish_sinks.PackageIndexSink(publish_sinks.TESTPYPI).publish(
                tag="v0.1.0rc1", title="", notes="", assets=[wheel, sdist]
            )
        command = mock_run.call_args.args[0]
        assert command[command.index("--publish-url") + 1] == "https://test.pypi.org/legacy/"
        assert location.index_url == "https://test.pypi.org/simple/"

    def test_a_repository_other_than_the_public_one_uploads_nothing(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
        monkeypatch.setenv("GITHUB_REPOSITORY", "someone/artalized")
        wheel, sdist, *_rest = self._assets(tmp_path)
        with patch.object(publish_sinks.subprocess, "run", side_effect=AssertionError("uploaded")):
            with pytest.raises(publish_sinks.PublishError, match="only the public repository"):
                publish_sinks.PackageIndexSink(publish_sinks.PYPI).publish(
                    tag="v0.1.0", title="", notes="", assets=[wheel, sdist]
                )

    def test_a_failed_upload_is_an_error_naming_the_index(self, tmp_path, monkeypatch):
        for name, value in _PUBLIC_RUN.items():
            monkeypatch.setenv(name, value)
        wheel, sdist, *_rest = self._assets(tmp_path)
        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(2, "denied")):
            with pytest.raises(publish_sinks.PublishError, match="TestPyPI.*denied|denied"):
                publish_sinks.PackageIndexSink(publish_sinks.TESTPYPI).publish(
                    tag="v0.1.0rc1", title="", notes="", assets=[wheel, sdist]
                )

    def test_no_distribution_among_the_assets_is_an_error(self, tmp_path, monkeypatch):
        for name, value in _PUBLIC_RUN.items():
            monkeypatch.setenv(name, value)
        _wheel, _sdist, installer, _client = self._assets(tmp_path)
        with pytest.raises(publish_sinks.PublishError, match="no artalized wheel or sdist"):
            publish_sinks.PackageIndexSink(publish_sinks.PYPI).publish(tag="v0.1.0", title="", notes="", assets=[installer])

    def test_the_description_says_the_publish_is_permanent(self):
        assert "PERMANENT" in publish_sinks.PackageIndexSink(publish_sinks.PYPI).describe()


class TestGitHubPrerelease:
    def test_a_prerelease_sink_marks_the_release_as_a_prerelease(self, tmp_path):
        asset = _write(tmp_path / "artalized-0.1.0rc1.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r", prerelease=True)
        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            sink.publish(tag="v0.1.0rc1", title="t", notes="n", assets=[asset])
        assert "--prerelease" in mock_run.call_args.args[0]

    def test_a_final_release_is_not_marked_as_a_prerelease(self, tmp_path):
        asset = _write(tmp_path / "artalized-0.1.0.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r")
        with patch.object(publish_sinks.subprocess, "run", return_value=_completed_process(0)) as mock_run:
            sink.publish(tag="v0.1.0", title="t", notes="n", assets=[asset])
        assert "--prerelease" not in mock_run.call_args.args[0]


class TestReadingAPackageIndex:
    """What a real publish reads back from the index before and during its verification."""

    _INDEX = "https://test.pypi.org/simple/"

    @staticmethod
    def _names(version):
        return (f"artalized-{version}-py3-none-any.whl", f"artalized-{version}.tar.gz")

    @staticmethod
    def _page(*names):
        return "".join(f'<a href="https://files.invalid/{name}#sha256={hashlib.sha256(b"x").hexdigest()}">f</a>' for name in names)

    def test_the_index_listing_is_matched_on_the_exact_version(self):
        page = self._page(*self._names("0.1.0rc10"))
        assert publish_sinks.index_lists_files(self._INDEX, self._names("0.1.0rc10"), lambda _url: page)
        assert not publish_sinks.index_lists_files(self._INDEX, self._names("0.1.0rc1"), lambda _url: page)
        assert not publish_sinks.index_lists_files(self._INDEX, self._names("0.1.0"), lambda _url: page)

    def test_waiting_polls_until_both_files_are_listed(self):
        wheel, sdist = self._names("0.1.0")
        pages = iter(["", self._page(wheel), self._page(wheel, sdist)])
        slept: list[int] = []
        publish_sinks.wait_for_index(self._INDEX, (wheel, sdist), fetch=lambda _url: next(pages), sleep=slept.append)
        assert len(slept) == 2

    def test_waiting_gives_up_when_the_index_never_lists_the_version(self):
        with pytest.raises(publish_sinks.PublishError, match="did not list"):
            publish_sinks.wait_for_index(
                self._INDEX, self._names("0.1.0"), fetch=lambda _url: "", sleep=lambda _seconds: None, timeout_seconds=30
            )

    def test_a_downloaded_file_that_differs_from_the_index_digest_is_refused(self, tmp_path):
        names = self._names("0.1.0rc1")
        with patch.object(publish_sinks, "_fetch_index_page", return_value=self._page(*names)), patch.object(
            publish_sinks, "_download_file", return_value=b"tampered"
        ), pytest.raises(publish_sinks.PublishError, match="sha256"):
            publish_sinks.download_index_files(self._INDEX, names, tmp_path)
        assert list(tmp_path.iterdir()) == []

    def test_a_file_missing_from_the_index_is_an_error_naming_it(self, tmp_path):
        wheel, sdist = self._names("0.1.0rc1")
        with patch.object(publish_sinks, "_fetch_index_page", return_value=self._page(wheel)), patch.object(
            publish_sinks, "_download_file", return_value=b"x"
        ), pytest.raises(publish_sinks.PublishError, match=sdist):
            publish_sinks.download_index_files(self._INDEX, (wheel, sdist), tmp_path)


class TestGitHubReleaseRerun:
    """A re-run of a tag whose GitHub Release exists must get past it to the verification."""

    @staticmethod
    def _publish(sink, asset, *, release_exists):
        commands: list[list[str]] = []

        def fake_gh(command, **_kwargs):
            commands.append(command)
            action = command[2]
            failed = (action == "view" and not release_exists) or (action == "create" and release_exists)
            return _completed_process(1 if failed else 0, stderr=f"{action} failed" if failed else "")

        with patch.object(publish_sinks.subprocess, "run", side_effect=fake_gh):
            location = sink.publish(tag="v0.1.0", title="t", notes="n", assets=[asset])
        return location, commands

    def test_a_tag_run_replaces_the_assets_of_an_existing_release(self, tmp_path):
        asset = _write(tmp_path / "artalized-0.1.0.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r", update_existing=True)
        location, commands = self._publish(sink, asset, release_exists=True)
        assert location.asset_base_url == "https://github.com/o/r/releases/download/v0.1.0/"
        assert commands[1] == ["gh", "release", "upload", "v0.1.0", str(asset), "--repo", "o/r", "--clobber"]

    @pytest.mark.parametrize(("prerelease", "kind"), [(False, []), (True, ["--prerelease"])])
    def test_a_draft_left_by_an_interrupted_run_is_published_after_the_upload(self, tmp_path, prerelease, kind):
        asset = _write(tmp_path / "artalized-0.1.0.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r", prerelease=prerelease, update_existing=True)
        _location, commands = self._publish(sink, asset, release_exists=True)
        assert [command[2] for command in commands] == ["view", "upload", "edit"]
        assert commands[-1] == ["gh", "release", "edit", "v0.1.0", "--repo", "o/r", "--draft=false", *kind]

    def test_a_tag_run_creates_the_release_when_there_is_none(self, tmp_path):
        asset = _write(tmp_path / "artalized-0.1.0.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r", update_existing=True)
        _location, commands = self._publish(sink, asset, release_exists=False)
        assert [command[2] for command in commands] == ["view", "create"]

    def test_an_untagged_publish_never_overwrites_an_existing_release(self, tmp_path):
        asset = _write(tmp_path / "artalized-0.1.0.tar.gz", b"x")
        sink = publish_sinks.GitHubReleaseSink(owner="o", repo="r")
        with pytest.raises(publish_sinks.PublishError, match="create failed"):
            self._publish(sink, asset, release_exists=True)
