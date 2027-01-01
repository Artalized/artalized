#!/usr/bin/env python3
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
#
# Publish-target/sink abstraction for scripts/release-platform.py (REQ-PLATFORM-041).
#
# The composed release operation has exactly one point with a real, irreversible external
# side effect: handing a set of built assets to a publish target. This module is that single
# seam, so the composed operation's approval gate, checks, and sequencing never need to know
# which concrete target they are talking to.
#
# `GitHubReleaseSink` attaches the assets to a GitHub Release on the existing origin.
# `PackageIndexSink` (REQ-PLATFORM-079) publishes the artalized wheel and sdist to PyPI or
# TestPyPI through trusted publishing -- an OIDC token the release workflow's run mints, so no
# long-lived index token exists anywhere -- and refuses any repository other than the public one.
# `LocalHttpSink` serves the assets on loopback, laid out as a PEP 503 package index: the
# substitute `--dry-run` publishes to, so the whole operation is provable with zero external side
# effect (.claude/rules/external-resources.md), and the index a published release candidate is
# checked from.
#
# The PEP 503 simple index is written (`write_simple_index`) and read (`wait_for_index`,
# `download_index_files`) here, so its layout is known in one place.

from __future__ import annotations

import hashlib
import html
import http.server
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import zipfile
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from email.parser import BytesHeaderParser
from pathlib import Path
from typing import Self

# The one repository a package index may be published from. PyPI matches the OIDC token's
# calling repository and workflow, and this guard refuses the publish before any upload is
# attempted from any other repository (a fork, a mirror, a local checkout). It compares names only;
# scripts/release-platform.py also confirms, before it builds, that the repository is public.
PUBLIC_REPOSITORY = "Artalized/artalized"


class PublishError(Exception):
    """Raised when a sink fails to publish -- no partial state is left claimed as success."""


@dataclass(frozen=True)
class PublishedLocation:
    """Where published assets are reachable; a sink sets each form its target serves.

    `asset_base_url` serves every asset at `<asset_base_url><asset.name>`. `index_url` is a
    PEP 503 simple index that `artalized` installs from.
    """

    asset_base_url: str | None = None
    index_url: str | None = None


class PublishSink(ABC):
    """A publish target: something that takes a tag, a title, notes, and asset files, and
    makes them reachable. Implementations differ in where that is and in which forms of
    `PublishedLocation` the target serves.
    """

    @abstractmethod
    def describe(self) -> str:
        """One-line, human-readable description of this target, shown at the approval gate."""

    @abstractmethod
    def publish(self, *, tag: str, title: str, notes: str, assets: list[Path]) -> PublishedLocation:
        """Publish `assets` under `tag`/`title`/`notes`; return where they are now reachable."""


@dataclass(frozen=True)
class GitHubReleaseSink(PublishSink):
    """Publishes to a tagged GitHub Release on an existing origin repository via `gh
    release create`. This is the one command scripts/release.py has, until now, only ever
    printed (`--print-gh-command`) rather than run -- see that script's module docstring and
    .claude/rules/external-resources.md. Constructing the sink has no effect; the composed
    operation calls `publish` only after its approval gate: the typed version, or on a tag run
    the required reviewer of the `release` environment.

    With `update_existing`, a release that already exists for the tag gets its assets replaced
    by the ones given, so a re-run of a tag can continue to its verification. It is then
    published, because a `gh release create` that was killed halfway leaves a draft. Without
    `update_existing` an existing release is an error, never overwritten.
    """

    owner: str
    repo: str
    prerelease: bool = False
    update_existing: bool = False

    def describe(self) -> str:
        kind = "pre-release " if self.prerelease else ""
        return f"GitHub {kind}Releases on {self.owner}/{self.repo} (existing origin -- REAL, PERMANENT)"

    def publish(self, *, tag: str, title: str, notes: str, assets: list[Path]) -> PublishedLocation:
        repository = ["--repo", f"{self.owner}/{self.repo}"]
        files = [str(asset) for asset in assets]
        kind = ["--prerelease"] if self.prerelease else []
        if self.update_existing and self._release_exists(tag, repository):
            self._run_gh("upload", tag, [*files, *repository, "--clobber"])
            self._run_gh("edit", tag, [*repository, "--draft=false", *kind])
        else:
            self._run_gh("create", tag, [*files, *repository, "--title", title, "--notes", notes, *kind])
        return PublishedLocation(asset_base_url=f"https://github.com/{self.owner}/{self.repo}/releases/download/{tag}/")

    @staticmethod
    def _run_gh(action: str, tag: str, arguments: list[str]) -> None:
        result = subprocess.run(
            ["gh", "release", action, tag, *arguments], capture_output=True, text=True, check=False
        )
        if result.returncode != 0:
            raise PublishError(f"'gh release {action} {tag}' failed (rc={result.returncode}):\n{result.stderr}")

    @staticmethod
    def _release_exists(tag: str, repository: list[str]) -> bool:
        """Whether the tag has a release. A failed lookup reads as "no": the create that follows
        then fails with the real cause."""
        result = subprocess.run(["gh", "release", "view", tag, *repository], capture_output=True, text=True, check=False)
        return result.returncode == 0


# The files a package index serves: the artalized wheel and sdist. Client bundles
# (`artalized_ui-...`) and install.sh are release assets, never index entries.
_INDEX_DISTRIBUTION_RE = re.compile(r"^artalized-\d[^/]*\.(?:whl|tar\.gz)$")
INDEX_PROJECT = "artalized"
_SIMPLE_DIRNAME = "simple"

# How long and how often a real publish waits for the package index to list the new files.
_INDEX_WAIT_SECONDS = 600
_INDEX_POLL_SECONDS = 15


def check_run_repository_name(environ: Mapping[str, str] | None = None) -> None:
    """Raise unless this is a GitHub Actions run of the repository named `PUBLIC_REPOSITORY`.

    Compares the name only and says nothing about visibility: `check_repository_is_public` in
    scripts/release-platform.py confirms that the repository is public. A tag run needs both.

    Trusted publishing exists only inside a GitHub Actions run, and the run's repository is the
    one PyPI would credit the upload to, so a run anywhere else is refused before an upload.
    """
    env = os.environ if environ is None else environ
    if env.get("GITHUB_ACTIONS") != "true" or env.get("GITHUB_REPOSITORY") != PUBLIC_REPOSITORY:
        raise PublishError(
            f"refusing to publish to a package index from repository {env.get('GITHUB_REPOSITORY') or '(none)'!r}: "
            f"only the public repository {PUBLIC_REPOSITORY} publishes, from its own GitHub Actions run"
        )


def simple_index_url(base_url: str) -> str:
    """The PEP 503 simple index a `LocalHttpSink` serves below its base URL."""
    return f"{base_url.rstrip('/')}/{_SIMPLE_DIRNAME}/"


def _requires_python(distribution: Path) -> str | None:
    """The Requires-Python of a wheel or sdist, or None when its metadata cannot be read or has none."""
    metadata = None
    if zipfile.is_zipfile(distribution):
        with zipfile.ZipFile(distribution) as wheel:
            names = [name for name in wheel.namelist() if re.fullmatch(r"[^/]+\.dist-info/METADATA", name)]
            metadata = wheel.read(names[0]) if names else None
    elif tarfile.is_tarfile(distribution):
        with tarfile.open(distribution) as sdist:
            names = [name for name in sdist.getnames() if re.fullmatch(r"[^/]+/PKG-INFO", name)]
            member = sdist.extractfile(names[0]) if names else None
            metadata = member.read() if member is not None else None
    return BytesHeaderParser().parsebytes(metadata)["Requires-Python"] if metadata else None


def write_simple_index(root: Path) -> None:
    """(Re)write `root/simple/` from every artalized distribution file directly under `root`.

    Each link carries the file's sha256, as PyPI's own simple index does, so the installer
    verifies what it downloads, and the Python versions it needs, so that uv fetches a Python that
    fits when the machine's own is too old. `LocalHttpSink` serves the result; the clean-machine check
    (scripts/check-clean-machine-quickstart.py) serves the same layout inside its container's
    network namespace.
    """
    project_dir = root / _SIMPLE_DIRNAME / INDEX_PROJECT
    project_dir.mkdir(parents=True, exist_ok=True)
    links = []
    for distribution in sorted(path for path in root.iterdir() if _INDEX_DISTRIBUTION_RE.match(path.name)):
        shutil.copy2(distribution, project_dir / distribution.name)
        digest = hashlib.sha256(distribution.read_bytes()).hexdigest()
        name = html.escape(distribution.name)
        requires_python = _requires_python(distribution)
        python_attribute = f' data-requires-python="{html.escape(requires_python)}"' if requires_python else ""
        links.append(f'<a href="{name}#sha256={digest}"{python_attribute}>{name}</a><br>')
    (project_dir / "index.html").write_text(
        "<!DOCTYPE html><html><body>\n" + "\n".join(links) + "\n</body></html>\n", encoding="utf-8"
    )
    (root / _SIMPLE_DIRNAME / "index.html").write_text(
        f'<!DOCTYPE html><html><body>\n<a href="{INDEX_PROJECT}/">{INDEX_PROJECT}</a>\n</body></html>\n',
        encoding="utf-8",
    )


def _fetch_index_page(url: str) -> str:
    """The page at `url`, or an empty one while the index cannot serve it."""
    try:
        with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 -- a PackageIndexTarget's HTTPS URL
            return response.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


def _download_file(url: str) -> bytes:
    try:
        with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 -- scheme checked by the caller
            return response.read()
    except OSError as error:
        raise PublishError(f"could not download {url}: {error}") from error


def _project_page_url(index_url: str) -> str:
    return f"{index_url.rstrip('/')}/{INDEX_PROJECT}/"


def _listed_files(index_url: str, fetch: Callable[[str], str] | None = None) -> dict[str, tuple[str, str]]:
    """File name -> (absolute URL, URL fragment) of every link on the index's artalized page."""
    page_url = _project_page_url(index_url)
    page = (fetch if fetch is not None else _fetch_index_page)(page_url)
    files = {}
    for reference in re.findall(r'href="([^"]+)"', page):
        file_url, _separator, fragment = urllib.parse.urljoin(page_url, html.unescape(reference)).partition("#")
        files[file_url.rsplit("/", 1)[-1]] = (file_url, fragment)
    return files


def index_lists_files(index_url: str, names: tuple[str, ...], fetch: Callable[[str], str] | None = None) -> bool:
    """Whether the index's artalized project page lists every one of the files `names`."""
    return set(names) <= _listed_files(index_url, fetch).keys()


def wait_for_index(
    index_url: str,
    names: tuple[str, ...],
    *,
    fetch: Callable[[str], str] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    timeout_seconds: int = _INDEX_WAIT_SECONDS,
) -> None:
    """Block until the index lists the files `names`: a package index serves a new upload only
    after a short propagation delay, and installing before then would fail spuriously."""
    waited = 0
    while not index_lists_files(index_url, names, fetch):
        if waited >= timeout_seconds:
            raise PublishError(f"{index_url} did not list {' and '.join(names)} within {timeout_seconds}s")
        sleep(_INDEX_POLL_SECONDS)
        waited += _INDEX_POLL_SECONDS


def download_index_files(index_url: str, names: tuple[str, ...], destination: Path) -> list[Path]:
    """Download the files `names` from the index into `destination`, each checked against the
    sha256 the index publishes for it. A file the index does not list is an error."""
    listed = _listed_files(index_url)
    missing = [name for name in names if not listed.get(name, ("", ""))[0].startswith(("https://", "http://"))]
    if missing:
        raise PublishError(f"{_project_page_url(index_url)} lists no {' and no '.join(missing)}")
    downloaded: list[Path] = []
    for name in names:
        file_url, fragment = listed[name]
        content = _download_file(file_url)
        if fragment != f"sha256={hashlib.sha256(content).hexdigest()}":
            raise PublishError(f"{file_url} does not match the sha256 {_project_page_url(index_url)} lists for it")
        path = destination / name
        path.write_bytes(content)
        downloaded.append(path)
    return downloaded


@dataclass(frozen=True)
class PackageIndexTarget:
    """A package index the release publishes to: where it uploads and where it is installed from.

    `installs_directly` says whether an installer may be pointed at the index itself. It must be
    False for an index whose other packages cannot be trusted to resolve dependencies from; the
    published files are then downloaded and served alone for the post-publish checks.
    """

    name: str
    upload_url: str
    simple_url: str
    installs_directly: bool


PYPI = PackageIndexTarget("PyPI", "https://upload.pypi.org/legacy/", "https://pypi.org/simple/", installs_directly=True)
# TestPyPI also holds stray and outdated uploads of the platform's dependencies, and anyone can
# upload there. uv takes a package from the first index that knows its name.
TESTPYPI = PackageIndexTarget(
    "TestPyPI", "https://test.pypi.org/legacy/", "https://test.pypi.org/simple/", installs_directly=False
)


@dataclass(frozen=True)
class PackageIndexSink(PublishSink):
    """Publishes the artalized wheel and sdist to PyPI or TestPyPI with `uv publish` through
    trusted publishing (`--trusted-publishing always`): the upload authenticates with the OIDC
    token the workflow run mints, never a stored token. Files already on the index are skipped
    (`--check-url`), so a re-run after a later failure does not fail on them. uv skips a file only
    when its content is identical, so a tag must rebuild to the same bytes: platform-dist pins its
    build backend exactly for that reason.
    """

    target: PackageIndexTarget

    def describe(self) -> str:
        return f"{self.target.name} ({self.target.upload_url}) via trusted publishing (REAL, PERMANENT -- a version can never be reused)"

    def publish(self, *, tag: str, title: str, notes: str, assets: list[Path]) -> PublishedLocation:
        del title, notes  # An index records neither.
        check_run_repository_name()
        distributions = [asset for asset in assets if _INDEX_DISTRIBUTION_RE.match(asset.name)]
        if not distributions:
            raise PublishError(f"no {INDEX_PROJECT} wheel or sdist among the assets to publish for {tag}")
        command = [
            "uv",
            "publish",
            "--trusted-publishing",
            "always",
            "--publish-url",
            self.target.upload_url,
            "--check-url",
            self.target.simple_url,
            *[str(distribution) for distribution in distributions],
        ]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            raise PublishError(f"'uv publish' to {self.target.name} failed (rc={result.returncode}):\n{result.stderr}")
        return PublishedLocation(index_url=self.target.simple_url)


class _QuietHTTPRequestHandler(http.server.SimpleHTTPRequestHandler):
    """SimpleHTTPRequestHandler without a log line per request -- the composed operation's
    own output is the record that matters, not this loopback server's access log."""

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 -- stdlib signature
        pass


class LocalHttpSink(PublishSink):
    """Loopback publish target: serves a scratch copy of the assets over
    `http://127.0.0.1:<port>/` via the stdlib's own HTTP server, plus a PEP 503 index of the
    artalized distribution at `simple_index_url(base_url)`. Exercises the identical
    index-install and asset-download mechanisms a real index and release would (per
    .claude/rules/external-resources.md), with zero external network exposure -- the server
    is bound to loopback only and stopped by `close()`.

    `scripts/release-platform.py` uses it in two places: as the publish target of `--dry-run`,
    and in a real release-candidate run to serve the files downloaded from TestPyPI, alone, to
    the post-publish checks.
    """

    def __init__(self) -> None:
        self._scratch_dir: Path | None = None
        self._server: http.server.ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def describe(self) -> str:
        return "local loopback HTTP substitute (dry run -- no external side effect)"

    def publish(self, *, tag: str, title: str, notes: str, assets: list[Path]) -> PublishedLocation:
        del tag, title, notes  # A local substitute has no tag/title/notes to record anywhere.
        self._scratch_dir = Path(tempfile.mkdtemp(prefix="artalized-release-dry-run-"))
        for asset in assets:
            shutil.copy2(asset, self._scratch_dir / asset.name)
        write_simple_index(self._scratch_dir)

        def _make_handler(*args: object, **kwargs: object) -> _QuietHTTPRequestHandler:
            return _QuietHTTPRequestHandler(*args, directory=str(self._scratch_dir), **kwargs)

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _make_handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self._location()

    def add_assets(self, assets: list[Path]) -> PublishedLocation:
        """Add more assets to the already-published index and return the same location.

        This is how the dry run puts a newer artalized version on the same index an earlier
        install came from, to rehearse `uv tool upgrade artalized` (REQ-PLATFORM-071 AC-003).
        """
        if self._scratch_dir is None or self._server is None:
            raise PublishError("add_assets needs a running index -- call publish() first")
        for asset in assets:
            shutil.copy2(asset, self._scratch_dir / asset.name)
        write_simple_index(self._scratch_dir)
        return self._location()

    def _location(self) -> PublishedLocation:
        base_url = f"http://127.0.0.1:{self._server.server_address[1]}/"
        return PublishedLocation(asset_base_url=base_url, index_url=simple_index_url(base_url))

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        if self._scratch_dir is not None:
            shutil.rmtree(self._scratch_dir, ignore_errors=True)
            self._scratch_dir = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
