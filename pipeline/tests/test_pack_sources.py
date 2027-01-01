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

"""Tests for third-party pack origins: declaration parsing and fetching."""

import hashlib
import http.server
import json
import os
import shutil
import subprocess
import tarfile
import threading
from pathlib import Path

import pytest

from artalized_pipeline import pack_cache, pack_sources
from artalized_pipeline.engine_config import (
    PACK_FETCH_DEADLINE_SECONDS_ENV_VAR,
    PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR,
    PACK_FETCH_MAX_ENTRIES_ENV_VAR,
    PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR,
    SANDBOX_CPU_SECONDS_ENV_VAR,
    SANDBOX_MEMORY_MB_ENV_VAR,
    SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR,
    PackFetchLimits,
    load_pack_fetch_limits,
    load_sandbox_settings,
)
from artalized_pipeline.pack_sources import (
    ArtifactOrigin,
    GitOrigin,
    PackFetchError,
    PackOriginError,
    fetch_pack,
    parse_origin,
)
from artalized_pipeline.sandbox import SandboxLimitExceeded, SandboxLimits

_VALID_DIGEST = "0" * 64
_VALID_COMMIT = "a" * 40


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_pack_dir(
    root: Path,
    pack_name: str,
    supported_version: str = ">=0.1.0",
    version: str = "1.0.0",
) -> Path:
    """Create a minimal but complete pack source directory and return it."""
    pack_dir = root / pack_name
    (pack_dir / "pipelines").mkdir(parents=True)
    manifest = {
        "name": pack_name,
        "version": version,
        "supported_artalized_version": supported_version,
    }
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))
    (pack_dir / "pipelines" / "sample.yaml").write_text("name: sample\n")
    return pack_dir


def make_pack_tarball(pack_dir: Path, archive_path: Path, wrap: bool = True) -> str:
    """Archive a pack directory as `.tar.gz` and return its sha256.

    `wrap=True` produces what `tar czf pack.tar.gz pack/` produces — the pack
    inside a single top-level directory. `wrap=False` puts the pack files at the
    archive root.
    """
    with tarfile.open(archive_path, "w:gz") as archive:
        if wrap:
            archive.add(pack_dir, arcname=pack_dir.name)
        else:
            for entry in sorted(pack_dir.iterdir()):
                archive.add(entry, arcname=entry.name)
    return hashlib.sha256(archive_path.read_bytes()).hexdigest()


def make_git_pack_repo(
    root: Path, pack_name: str, payload_bytes: int = 0, version: str = "1.0.0"
) -> tuple[Path, str]:
    """Create a git repository containing a pack and return (repo path, commit SHA).

    `payload_bytes` adds an incompressible blob of that size, so a test that
    needs a repository larger than a byte ceiling can ask for one without the
    ceiling having to be lowered below what the operator knob can express.
    """
    repo = root / f"{pack_name}-repo"
    repo.mkdir(parents=True)
    (repo / "manifest.json").write_text(
        json.dumps(
            {
                "name": pack_name,
                "version": version,
                "supported_artalized_version": ">=0.1.0",
            }
        )
    )
    if payload_bytes:
        (repo / "payload.bin").write_bytes(os.urandom(payload_bytes))
    commands = [
        ["git", "init", "--quiet", "-b", "main"],
        ["git", "config", "user.email", "packs@example.com"],
        ["git", "config", "user.name", "Pack Author"],
        ["git", "add", "."],
        ["git", "commit", "--quiet", "-m", "publish pack"],
    ]
    for command in commands:
        subprocess.run(command, cwd=repo, check=True, capture_output=True)
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()
    return repo, commit


class RecordingHTTPServer:
    """A localhost HTTP file server that records every path it was asked for."""

    def __init__(self, directory: Path) -> None:
        self.requested_paths: list[str] = []
        recorder = self.requested_paths

        class Handler(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *args, **kwargs) -> None:
                super().__init__(*args, directory=str(directory), **kwargs)

            def do_GET(self) -> None:  # noqa: N802 - stdlib handler naming
                recorder.append(self.path)
                super().do_GET()

            def log_message(self, *args) -> None:
                pass

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> "RecordingHTTPServer":
        self._thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


# ---------------------------------------------------------------------------
# TestParseOrigin
# ---------------------------------------------------------------------------


class TestParseOrigin:
    def test_parses_artifact_origin(self) -> None:
        origin = parse_origin(
            {
                "name": "branch-ops",
                "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
                "sha256": _VALID_DIGEST,
            }
        )

        assert origin == ArtifactOrigin(
            url="https://packs.example.com/branch-ops-1.2.0.tar.gz",
            sha256=_VALID_DIGEST,
        )

    def test_parses_git_origin(self) -> None:
        origin = parse_origin(
            {
                "name": "branch-ops",
                "git": "https://github.com/example/branch-ops.git",
                "ref": _VALID_COMMIT.upper(),
            }
        )

        assert origin == GitOrigin(
            repository="https://github.com/example/branch-ops.git", ref=_VALID_COMMIT
        )

    def test_rejects_entry_declaring_both_kinds(self) -> None:
        with pytest.raises(PackOriginError, match="exactly one"):
            parse_origin(
                {
                    "name": "branch-ops",
                    "origin": "https://packs.example.com/p.tar.gz",
                    "sha256": _VALID_DIGEST,
                    "git": "https://github.com/example/p.git",
                    "ref": _VALID_COMMIT,
                }
            )

    def test_rejects_entry_declaring_no_origin(self) -> None:
        with pytest.raises(PackOriginError, match="names no origin"):
            parse_origin({"name": "branch-ops"})

    def test_rejects_key_the_kind_does_not_define(self) -> None:
        with pytest.raises(PackOriginError, match="'ref'"):
            parse_origin(
                {
                    "name": "branch-ops",
                    "origin": "https://packs.example.com/p.tar.gz",
                    "sha256": _VALID_DIGEST,
                    "ref": _VALID_COMMIT,
                }
            )

    def test_rejects_artifact_without_digest(self) -> None:
        with pytest.raises(PackOriginError, match="no 'sha256'"):
            parse_origin({"name": "branch-ops", "origin": "https://packs.example.com/p.tar.gz"})

    def test_rejects_malformed_digest(self) -> None:
        with pytest.raises(PackOriginError, match="64-character"):
            parse_origin(
                {
                    "name": "branch-ops",
                    "origin": "https://packs.example.com/p.tar.gz",
                    "sha256": "deadbeef",
                }
            )

    def test_rejects_unsupported_url_scheme(self) -> None:
        with pytest.raises(PackOriginError, match="unsupported URL scheme"):
            parse_origin(
                {
                    "name": "branch-ops",
                    "origin": "ftp://packs.example.com/p.tar.gz",
                    "sha256": _VALID_DIGEST,
                }
            )

    def test_rejects_empty_artifact_url(self) -> None:
        with pytest.raises(PackOriginError, match="non-empty artifact URL"):
            parse_origin({"name": "branch-ops", "origin": "  ", "sha256": _VALID_DIGEST})

    def test_rejects_git_origin_without_ref(self) -> None:
        with pytest.raises(PackOriginError, match="no 'ref'"):
            parse_origin({"name": "branch-ops", "git": "https://github.com/e/p.git"})

    def test_rejects_git_ref_that_is_not_a_full_commit_sha(self) -> None:
        with pytest.raises(PackOriginError, match="40-character commit SHA"):
            parse_origin(
                {"name": "branch-ops", "git": "https://github.com/e/p.git", "ref": "v1.2.0"}
            )

    def test_rejects_empty_git_repository(self) -> None:
        with pytest.raises(PackOriginError, match="non-empty repository URL"):
            parse_origin({"name": "branch-ops", "git": "", "ref": _VALID_COMMIT})


# ---------------------------------------------------------------------------
# TestFetchArtifactOrigin
# ---------------------------------------------------------------------------


class TestFetchArtifactOrigin:
    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_artifact_origins) -> None:
        """Open the test-only seam for every fetch test in this class.

        The shipped allowlist is HTTPS-only, which no test can serve without a
        certificate, so these tests publish over `file://` and `http://` through
        the explicit seam rather than through a widened production allowlist.
        """

    def test_fetches_and_unpacks_wrapped_archive(self, tmp_path: Path) -> None:
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)

        fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")

        manifest = json.loads((fetched / "manifest.json").read_text())
        assert manifest["name"] == "branch-ops"
        assert (fetched / "pipelines" / "sample.yaml").is_file()

    def test_fetches_archive_with_pack_files_at_root(self, tmp_path: Path) -> None:
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive, wrap=False)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)

        fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")

        assert (fetched / "manifest.json").is_file()

    def test_digest_mismatch_refuses_before_unpacking(self, tmp_path: Path) -> None:
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        archive = tmp_path / "branch-ops.tar.gz"
        make_pack_tarball(pack_dir, archive)
        declared = "b" * 64
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=declared)
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        message = str(excinfo.value)
        assert "branch-ops" in message
        assert archive.as_uri() in message
        assert declared in message
        assert hashlib.sha256(archive.read_bytes()).hexdigest() in message
        assert not (staging / "branch-ops" / "branch-ops.extracted").exists()

    def test_unreachable_origin_names_pack_and_origin(self, tmp_path: Path) -> None:
        missing = (tmp_path / "nowhere" / "branch-ops.tar.gz").as_uri()
        origin = ArtifactOrigin(url=missing, sha256=_VALID_DIGEST)

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", tmp_path / "staging")

        message = str(excinfo.value)
        assert "branch-ops" in message
        assert missing in message

    def test_archive_without_manifest_is_refused(self, tmp_path: Path) -> None:
        loose = tmp_path / "src" / "loose"
        loose.mkdir(parents=True)
        (loose / "readme.txt").write_text("no pack here")
        archive = tmp_path / "loose.tar.gz"
        digest = make_pack_tarball(loose, archive)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)

        with pytest.raises(PackFetchError, match="contains no manifest.json"):
            fetch_pack(origin, "branch-ops", tmp_path / "staging")

    def test_fetch_reaches_only_the_declared_location(self, tmp_path: Path) -> None:
        published = tmp_path / "published"
        published.mkdir()
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        digest = make_pack_tarball(pack_dir, published / "branch-ops-1.0.0.tar.gz")

        with RecordingHTTPServer(published) as server:
            origin = ArtifactOrigin(url=f"{server.base_url}/branch-ops-1.0.0.tar.gz", sha256=digest)
            fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")

            assert (fetched / "manifest.json").is_file()
            assert server.requested_paths == ["/branch-ops-1.0.0.tar.gz"]


# ---------------------------------------------------------------------------
# TestPackFetchCache -- REQ-PLATFORM-040
# ---------------------------------------------------------------------------


class TestPackFetchCache:
    """A pinned digest or commit SHA already held in the shared cache is
    installed from the local copy instead of re-fetched from origin (AC-002),
    a cache miss/corruption falls back to fetching from origin without
    failing the install (AC-004), and every AC-002/AC-004 proof here doubles
    as the "after" side of the AC-001 baseline measurement recorded in
    `progress.md`: these fetches are the ones that no longer pay the cost that
    measurement recorded.
    """

    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_artifact_origins, local_git_origins) -> None:
        pass

    def test_second_artifact_fetch_of_the_same_digest_never_touches_the_network(
        self, tmp_path: Path
    ) -> None:
        published = tmp_path / "published"
        published.mkdir()
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        digest = make_pack_tarball(pack_dir, published / "branch-ops-1.0.0.tar.gz")

        with RecordingHTTPServer(published) as server:
            origin = ArtifactOrigin(url=f"{server.base_url}/branch-ops-1.0.0.tar.gz", sha256=digest)
            first = fetch_pack(origin, "branch-ops", tmp_path / "workspace-a")
            second = fetch_pack(origin, "branch-ops", tmp_path / "workspace-b")

            # AC-002: exactly one request reached the origin -- the second
            # install's fetch was answered entirely from the shared cache.
            assert server.requested_paths == ["/branch-ops-1.0.0.tar.gz"]

        # AC-002: byte-identical to what a fetch would have produced.
        assert (second / "manifest.json").read_bytes() == (first / "manifest.json").read_bytes()
        assert (second / "pipelines" / "sample.yaml").read_bytes() == (
            first / "pipelines" / "sample.yaml"
        ).read_bytes()

    def test_second_git_fetch_of_the_same_commit_never_spawns_git(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")
        origin = GitOrigin(repository=str(repo), ref=commit)

        first = fetch_pack(origin, "branch-ops", tmp_path / "workspace-a")

        calls: list = []
        real_run_extension = pack_sources.run_extension
        monkeypatch.setattr(
            pack_sources,
            "run_extension",
            lambda *a, **kw: (calls.append(1), real_run_extension(*a, **kw))[1],
        )

        second = fetch_pack(origin, "branch-ops", tmp_path / "workspace-b")

        # AC-002: no `git clone`/`git checkout` was dispatched for the second
        # install -- it was answered entirely from the shared cache.
        assert calls == []
        assert (second / "manifest.json").read_bytes() == (first / "manifest.json").read_bytes()

    def test_a_different_digest_is_never_served_from_a_prior_entry(self, tmp_path: Path) -> None:
        """A cache keyed by identity must never let one pack's bytes answer
        for a different, non-matching pin -- that would defeat the digest
        verification AC-002 explicitly preserves."""
        published = tmp_path / "published"
        published.mkdir()
        pack_v1 = make_pack_dir(tmp_path / "src-v1", "branch-ops", version="1.0.0")
        digest_v1 = make_pack_tarball(pack_v1, published / "v1.tar.gz")
        pack_v2 = make_pack_dir(tmp_path / "src-v2", "branch-ops", version="2.0.0")
        digest_v2 = make_pack_tarball(pack_v2, published / "v2.tar.gz")

        with RecordingHTTPServer(published) as server:
            origin_v1 = ArtifactOrigin(url=f"{server.base_url}/v1.tar.gz", sha256=digest_v1)
            origin_v2 = ArtifactOrigin(url=f"{server.base_url}/v2.tar.gz", sha256=digest_v2)

            fetched_v1 = fetch_pack(origin_v1, "branch-ops", tmp_path / "workspace-a")
            fetched_v2 = fetch_pack(origin_v2, "branch-ops", tmp_path / "workspace-b")

            assert server.requested_paths == ["/v1.tar.gz", "/v2.tar.gz"]

        assert json.loads((fetched_v1 / "manifest.json").read_text())["version"] == "1.0.0"
        assert json.loads((fetched_v2 / "manifest.json").read_text())["version"] == "2.0.0"

    def test_corrupt_cache_entry_falls_back_to_fetching_from_origin(self, tmp_path: Path) -> None:
        published = tmp_path / "published"
        published.mkdir()
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        digest = make_pack_tarball(pack_dir, published / "branch-ops-1.0.0.tar.gz")

        with RecordingHTTPServer(published) as server:
            origin = ArtifactOrigin(url=f"{server.base_url}/branch-ops-1.0.0.tar.gz", sha256=digest)
            fetch_pack(origin, "branch-ops", tmp_path / "workspace-a")

            # Corrupt the cache entry the first fetch just populated.
            entry = pack_cache._entry_dir(origin.identity())
            (entry / "manifest.json").unlink()

            # AC-004: a corrupt entry must not fail an install that would
            # otherwise have succeeded -- it falls back to a real fetch.
            second = fetch_pack(origin, "branch-ops", tmp_path / "workspace-b")

            assert server.requested_paths == [
                "/branch-ops-1.0.0.tar.gz",
                "/branch-ops-1.0.0.tar.gz",
            ]
        assert json.loads((second / "manifest.json").read_text())["name"] == "branch-ops"

    def test_entry_vanishing_between_cache_read_and_materialize_falls_back_to_fetching(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """AC-004: `read_cached_pack`'s existence check and the materialize
        copy are two separate filesystem operations. A hit that vanishes or
        corrupts in that window -- e.g. a concurrent `pack-cache-clear` from
        another workspace on the same machine -- must not fail an install
        that would otherwise have succeeded; fetch_pack falls back to an
        ordinary fetch instead of propagating the copy failure."""
        published = tmp_path / "published"
        published.mkdir()
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        digest = make_pack_tarball(pack_dir, published / "branch-ops-1.0.0.tar.gz")

        with RecordingHTTPServer(published) as server:
            origin = ArtifactOrigin(url=f"{server.base_url}/branch-ops-1.0.0.tar.gz", sha256=digest)
            fetch_pack(origin, "branch-ops", tmp_path / "workspace-a")

            # read_cached_pack already found the entry; delete it before
            # materialize_cached_pack's copytree runs, simulating a race with
            # a concurrent cache clear.
            real_materialize = pack_cache.materialize_cached_pack

            def _materialize_after_entry_vanishes(cached_dir, pack_name, staging_root):
                shutil.rmtree(cached_dir)
                return real_materialize(cached_dir, pack_name, staging_root)

            monkeypatch.setattr(
                pack_sources.pack_cache,
                "materialize_cached_pack",
                _materialize_after_entry_vanishes,
            )

            second = fetch_pack(origin, "branch-ops", tmp_path / "workspace-b")

            assert server.requested_paths == [
                "/branch-ops-1.0.0.tar.gz",
                "/branch-ops-1.0.0.tar.gz",
            ]
        assert json.loads((second / "manifest.json").read_text())["name"] == "branch-ops"

    def test_unwritable_cache_location_does_not_fail_the_install(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """AC-004: an install that would otherwise have succeeded must still
        succeed even when the cache cannot be written at all."""
        monkeypatch.setattr(
            pack_cache,
            "pack_cache_root",
            lambda: Path("/nonexistent-root/cannot-possibly-be-created/packs"),
        )
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)

        fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")  # must not raise

        assert (fetched / "manifest.json").is_file()

    def test_cache_is_never_consulted_by_the_run_time_pack_resolution_module(self) -> None:
        """AC-003: the cache is consulted at install time only. `pack_resolution`
        is what pipeline execution reads an already-installed pack through
        (`fetched_pack_source`, `resolve_pack_address`); it must never import
        the install-time cache, so no pack file can resolve from outside the
        workspace it is scoped to at run time."""
        from artalized_pipeline import pack_resolution

        assert not hasattr(pack_resolution, "pack_cache")
        source = Path(pack_resolution.__file__).read_text()
        assert "pack_cache" not in source


# ---------------------------------------------------------------------------
# TestFetchGitOrigin
# ---------------------------------------------------------------------------


class TestFetchGitOrigin:
    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_git_origins) -> None:
        """Open the test-only seam for every git fetch test in this class.

        The shipped allowlist is HTTPS-only, which no test can serve without a
        certificate and a host, so these tests clone a repository on the local
        filesystem through the explicit seam rather than through a widened
        production allowlist.
        """

    def test_fetches_repository_at_pinned_commit(self, tmp_path: Path) -> None:
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")
        origin = GitOrigin(repository=str(repo), ref=commit)

        fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")

        manifest = json.loads((fetched / "manifest.json").read_text())
        assert manifest["name"] == "branch-ops"
        assert not (fetched / ".git").exists()

    def test_unreachable_repository_names_pack_and_origin(self, tmp_path: Path) -> None:
        missing_repo = str(tmp_path / "nowhere.git")
        origin = GitOrigin(repository=missing_repo, ref=_VALID_COMMIT)

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", tmp_path / "staging")

        message = str(excinfo.value)
        assert "branch-ops" in message
        assert missing_repo in message

    def test_unknown_commit_is_refused(self, tmp_path: Path) -> None:
        repo, _ = make_git_pack_repo(tmp_path / "src", "branch-ops")
        origin = GitOrigin(repository=str(repo), ref=_VALID_COMMIT)

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", tmp_path / "staging")

        assert _VALID_COMMIT in str(excinfo.value)


# ---------------------------------------------------------------------------
# TestGitTransportContract
# ---------------------------------------------------------------------------


class TestGitTransportContract:
    """arch-003: a git origin speaks the same one transport an artifact origin does.

    These tests deliberately do NOT use the `local_git_origins` seam — they
    observe the production allowlist, so a scheme (or a local path) admitted for
    a test's convenience fails here rather than shipping unnoticed.
    """

    def test_shipped_allowlist_is_https_only(self) -> None:
        assert pack_sources._GIT_URL_SCHEMES == ("https",)

    @pytest.mark.parametrize(
        ("repository", "classification"),
        [
            ("file:///srv/other-project/.git", "scheme 'file'"),
            ("/srv/other-project", "a local filesystem path"),
            ("../other-project", "a local filesystem path"),
            ("git@github.com:example/p.git", "an scp-style SSH URL"),
            ("http://github.com/example/p.git", "scheme 'http'"),
            ("ssh://git@github.com/example/p.git", "scheme 'ssh'"),
            ("git://github.com/example/p.git", "scheme 'git'"),
        ],
    )
    def test_declaration_refuses_non_https_repository(
        self, repository: str, classification: str
    ) -> None:
        """bug-003: each refused form is named as the transport it actually is.

        Asserting the shared prefix alone would let an scp-style remote be
        reported as a local path — a different rule, pointing the operator at
        something they did not write.
        """
        with pytest.raises(PackOriginError) as excinfo:
            parse_origin({"name": "branch-ops", "git": repository, "ref": _VALID_COMMIT})

        message = str(excinfo.value)
        assert "names an unsupported repository transport" in message
        assert classification in message
        assert repository in message

    @pytest.mark.parametrize(
        "repository",
        ["git@github.com:example/p.git", "ssh://git@github.com/example/p.git"],
    )
    def test_an_ssh_refusal_states_why_ssh_cannot_work(self, repository: str) -> None:
        """bug-003: the reason AM-004 records reaches the operator."""
        with pytest.raises(PackOriginError, match="no key material"):
            parse_origin({"name": "branch-ops", "git": repository, "ref": _VALID_COMMIT})

    def test_a_local_path_is_not_described_as_an_ssh_url(self) -> None:
        """The classification is a partition, not a default: a path stays a path."""
        with pytest.raises(PackOriginError) as excinfo:
            parse_origin({"name": "branch-ops", "git": "/srv/other", "ref": _VALID_COMMIT})

        assert "SSH" not in str(excinfo.value)

    def test_fetch_refuses_local_repository_even_if_the_declaration_is_bypassed(
        self, tmp_path: Path
    ) -> None:
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")
        origin = GitOrigin(repository=str(repo), ref=commit)

        with pytest.raises(PackFetchError, match="unsupported repository transport"):
            fetch_pack(origin, "branch-ops", tmp_path / "staging")

    def test_fetch_sandbox_grants_no_host_path_for_a_local_repository(self, tmp_path: Path) -> None:
        """The read grant that a local clone needs is closed with the transport."""
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        policy = pack_sources._fetch_policy(
            GitOrigin(repository=str(repo), ref=commit),
            tmp_path / "staging",
            SandboxLimits(),
        )

        assert policy.readable_paths == ()


# ---------------------------------------------------------------------------
# TestGitFetchCeilings
# ---------------------------------------------------------------------------


class TestGitFetchCeilings:
    """bug-002: a git fetch runs under the operator's ceilings, not the defaults."""

    def test_policy_carries_the_operator_configured_ceilings(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.setenv(SANDBOX_CPU_SECONDS_ENV_VAR, "7")
        monkeypatch.setenv(SANDBOX_MEMORY_MB_ENV_VAR, "64")
        settings = load_sandbox_settings()

        policy = pack_sources._fetch_policy(
            GitOrigin(repository="https://github.com/example/p.git", ref=_VALID_COMMIT),
            tmp_path / "staging",
            settings.limits,
        )

        assert policy.limits.cpu_seconds == 7
        assert policy.limits.memory_bytes == 64 * 1024 * 1024

    def test_wall_clock_is_narrowed_to_the_pack_fetch_deadline(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """A git fetch gets the same one-fetch budget an artifact fetch gets."""
        monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "3600")
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "300")

        policy = pack_sources._fetch_policy(
            GitOrigin(repository="https://github.com/example/p.git", ref=_VALID_COMMIT),
            tmp_path / "staging",
            load_sandbox_settings().limits,
        )

        assert policy.limits.wall_clock_seconds == 300

    def test_a_fetch_keeps_its_deadline_when_steps_have_no_limit(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.delenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, raising=False)

        policy = pack_sources._fetch_policy(
            GitOrigin(repository="https://github.com/example/p.git", ref=_VALID_COMMIT),
            tmp_path / "staging",
            load_sandbox_settings().limits,
        )

        assert policy.limits.wall_clock_seconds == 300

    def test_a_tighter_operator_wall_clock_still_wins(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "5")
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "300")

        policy = pack_sources._fetch_policy(
            GitOrigin(repository="https://github.com/example/p.git", ref=_VALID_COMMIT),
            tmp_path / "staging",
            load_sandbox_settings().limits,
        )

        assert policy.limits.wall_clock_seconds == 5

    def test_clone_runs_under_the_operator_ceilings(
        self, tmp_path: Path, monkeypatch, local_git_origins
    ) -> None:
        """The policy an actual fetch dispatches with is the configured one.

        The two assertions above pin `_fetch_policy`; this one pins that
        `_fetch_git` is what calls it, so threading the ceilings cannot be
        undone by a caller that keeps building its own policy.
        """
        monkeypatch.setenv(SANDBOX_CPU_SECONDS_ENV_VAR, "11")
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")
        dispatched: list[SandboxLimits] = []
        real_run_extension = pack_sources.run_extension

        def record_limits(command, policy, *args, **kwargs):
            dispatched.append(policy.limits)
            return real_run_extension(command, policy, *args, **kwargs)

        monkeypatch.setattr(pack_sources, "run_extension", record_limits)

        fetch_pack(GitOrigin(repository=str(repo), ref=commit), "branch-ops", tmp_path / "s")

        assert dispatched
        assert all(limits.cpu_seconds == 11 for limits in dispatched)


class TestGitPackLinks:
    """Installing copies what a link points at, so a link may not leave the pack."""

    def _repo_with_link(self, root: Path, target: str) -> tuple[Path, str]:
        repo, _ = make_git_pack_repo(root, "linked")
        (repo / "notes.md").symlink_to(target)
        for command in (["add", "-A"], ["commit", "--quiet", "-m", "link"]):
            subprocess.run(["git", "-C", str(repo), *command], check=True, capture_output=True)
        head = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
        return repo, head.stdout.strip()

    @pytest.mark.parametrize("target", ["/etc/hostname", "../../secret"])
    def test_a_link_out_of_the_pack_is_refused(
        self, tmp_path: Path, local_git_origins, target: str
    ) -> None:
        repo, commit = self._repo_with_link(tmp_path / "src", target)

        with pytest.raises(PackFetchError, match="'notes.md' leads outside the pack"):
            fetch_pack(GitOrigin(repository=str(repo), ref=commit), "linked", tmp_path / "s")

    def test_a_link_inside_the_pack_is_kept(self, tmp_path: Path, local_git_origins) -> None:
        repo, commit = self._repo_with_link(tmp_path / "src", "manifest.json")

        fetched = fetch_pack(GitOrigin(repository=str(repo), ref=commit), "linked", tmp_path / "s")

        assert (fetched / "notes.md").read_text() == (fetched / "manifest.json").read_text()


# ---------------------------------------------------------------------------
# TestGitFetchWholeFetchBudget
# ---------------------------------------------------------------------------


class _ScriptedClock:
    """A monotonic clock that reads off a script, then holds its last value.

    A git fetch dispatches more than one command, so what the budget does across
    those commands is the behaviour under test. Racing a real clock would make
    that a timing assertion; reading off a script makes it an exact one.
    """

    def __init__(self, readings: list[float]) -> None:
        self._readings = list(readings)
        self._last = readings[-1]

    def __call__(self) -> float:
        if self._readings:
            self._last = self._readings.pop(0)
        return self._last


class TestGitFetchWholeFetchBudget:
    """bug-004: one pack fetch spends one deadline, not one deadline per command."""

    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_git_origins) -> None:
        """Clone a local repository through the explicit test-only seam."""

    def _record_dispatched_limits(self, monkeypatch) -> list[SandboxLimits]:
        dispatched: list[SandboxLimits] = []
        real_run_extension = pack_sources.run_extension

        def record(command, policy, *args, **kwargs):
            dispatched.append(policy.limits)
            return real_run_extension(command, policy, *args, **kwargs)

        monkeypatch.setattr(pack_sources, "run_extension", record)
        return dispatched

    def test_the_second_command_inherits_the_remainder_not_a_fresh_budget(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "3600")
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "300")
        # Readings: the deadline base, then a check and a remainder per command.
        monkeypatch.setattr(pack_sources, "_now", _ScriptedClock([0.0, 10.0, 20.0, 30.0, 40.0]))
        dispatched = self._record_dispatched_limits(monkeypatch)
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        fetch_pack(GitOrigin(repository=str(repo), ref=commit), "branch-ops", tmp_path / "s")

        assert len(dispatched) == 2
        assert dispatched[0].wall_clock_seconds == 280
        assert dispatched[1].wall_clock_seconds == 260

    def test_no_command_can_be_given_more_than_the_whole_fetch_deadline(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "3600")
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "300")
        dispatched = self._record_dispatched_limits(monkeypatch)
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        fetch_pack(GitOrigin(repository=str(repo), ref=commit), "branch-ops", tmp_path / "s")

        assert dispatched
        assert all(limits.wall_clock_seconds <= 300 for limits in dispatched)

    def test_a_fetch_whose_deadline_is_spent_is_refused_before_the_checkout(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """The remaining budget gates the next command rather than being ignored."""
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "300")
        monkeypatch.setattr(pack_sources, "_now", _ScriptedClock([0.0, 1.0, 1.0, 400.0]))
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(
                GitOrigin(repository=str(repo), ref=commit),
                "branch-ops",
                tmp_path / "s",
            )

        message = str(excinfo.value)
        assert "wall-clock deadline" in message
        assert "branch-ops" in message
        assert "Already-installed packs are unchanged" in message


# ---------------------------------------------------------------------------
# TestGitFetchByteCeiling
# ---------------------------------------------------------------------------


class TestGitFetchByteCeiling:
    """arch-004: a git origin is bounded in bytes, not only in time."""

    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_git_origins) -> None:
        """Clone a local repository through the explicit test-only seam."""

    def test_a_clone_past_the_extracted_size_ceiling_is_refused(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """The operator's own knob bounds a clone, not only an artifact."""
        monkeypatch.setenv(PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, "1")
        repo, commit = make_git_pack_repo(
            tmp_path / "src", "branch-ops", payload_bytes=3 * 1024 * 1024
        )

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(
                GitOrigin(repository=str(repo), ref=commit),
                "branch-ops",
                tmp_path / "staging",
            )

        message = str(excinfo.value)
        assert "branch-ops" in message
        assert "extracted-size ceiling" in message
        # The wording both breach paths share: whether the sandbox aborted the
        # clone in flight or the post-command check caught it, the operator sees
        # one message. Asserting a path-specific phrase here would pin whichever
        # path the clock happened to pick on this host.
        assert "exceeds its fetch ceiling" in message
        assert "The staged clone was discarded and the workspace is unchanged" in message

    def test_a_refused_clone_releases_the_disk_it_took(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv(PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, "1")
        repo, commit = make_git_pack_repo(
            tmp_path / "src", "branch-ops", payload_bytes=3 * 1024 * 1024
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError):
            fetch_pack(GitOrigin(repository=str(repo), ref=commit), "branch-ops", staging)

        assert not staging.exists()

    def test_a_clone_within_the_ceiling_is_untouched(self, tmp_path: Path, monkeypatch) -> None:
        """The ceiling refuses what passes it and nothing else."""
        monkeypatch.setenv(PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, "64")
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        fetched = fetch_pack(
            GitOrigin(repository=str(repo), ref=commit),
            "branch-ops",
            tmp_path / "staging",
        )

        assert (fetched / "manifest.json").is_file()

    def test_the_ceiling_is_sampled_while_git_runs(self, tmp_path: Path, monkeypatch) -> None:
        """A post-hoc check alone would let a clone fill the disk before failing.

        The bytes are the hazard, so the ceiling is handed to the sandbox as an
        abort probe and sampled in flight; this pins that it is passed, and that
        it reports the breach it was built to report.
        """
        monkeypatch.setenv(PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, "1")
        probes: list = []
        real_run_extension = pack_sources.run_extension

        def record(command, policy, *args, **kwargs):
            probes.append(kwargs.get("abort_probe"))
            return real_run_extension(command, policy, *args, **kwargs)

        monkeypatch.setattr(pack_sources, "run_extension", record)
        repo, commit = make_git_pack_repo(tmp_path / "src", "branch-ops")

        fetch_pack(GitOrigin(repository=str(repo), ref=commit), "branch-ops", tmp_path / "s")

        assert probes and all(probe is not None for probe in probes)

    def test_the_probe_reports_a_breach_only_once_the_ceiling_is_passed(
        self, tmp_path: Path
    ) -> None:
        staged = tmp_path / "staged"
        staged.mkdir()
        probe = pack_sources._staged_size_probe(staged, PackFetchLimits(max_extracted_bytes=1024))

        assert probe() is None

        (staged / "blob").write_bytes(b"x" * 2048)

        breach = probe()
        assert breach is not None
        assert "1024 bytes" in breach


# ---------------------------------------------------------------------------
# TestGitCeilingBreachHasOneShape
# ---------------------------------------------------------------------------


class TestGitCeilingBreachHasOneShape:
    """bug-005: one ceiling breach reports one way, whichever path observed it.

    A staged-clone breach can be seen by the sandbox while git runs or by the
    check that brackets each command, and which one wins is a question of how
    long the clone took. These tests drive the in-flight path directly instead of
    hoping the clock picks it, and pin that it is indistinguishable from the
    post-command one.
    """

    _BREACH = "the staged clone expands past the extracted-size ceiling of 1024 bytes"
    _ORIGIN = GitOrigin(repository="https://packs.example.com/branch-ops.git", ref=_VALID_COMMIT)

    def _post_command_message(self) -> str:
        """Return what the post-command check reports for the same breach."""
        with pytest.raises(PackFetchError) as excinfo:
            pack_sources._check_staged_size(self._ORIGIN, "branch-ops", lambda: self._BREACH)
        return str(excinfo.value)

    def test_an_in_flight_abort_reports_what_the_post_command_check_reports(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        def abort(command, policy, **kwargs):
            raise SandboxLimitExceeded("abort", self._BREACH)

        monkeypatch.setattr(pack_sources, "run_extension", abort)

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(self._ORIGIN, "branch-ops", tmp_path / "staging")

        assert str(excinfo.value) == self._post_command_message()

    def test_an_in_flight_abort_still_releases_the_disk_it_took(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        def abort(command, policy, **kwargs):
            raise SandboxLimitExceeded("abort", self._BREACH)

        monkeypatch.setattr(pack_sources, "run_extension", abort)
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError):
            fetch_pack(self._ORIGIN, "branch-ops", staging)

        assert not staging.exists()

    def test_a_sandbox_limit_that_is_not_the_ceiling_keeps_its_own_shape(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """Only the caller-owned ceiling is re-shaped; CPU and the clock are not."""

        def exhausted(command, policy, **kwargs):
            raise SandboxLimitExceeded(
                "wall_clock", "execution exceeded its wall-clock limit of 5s"
            )

        monkeypatch.setattr(pack_sources, "run_extension", exhausted)

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(self._ORIGIN, "branch-ops", tmp_path / "staging")

        message = str(excinfo.value)
        assert "could not be fetched from origin" in message
        assert "wall-clock limit" in message
        assert "exceeds its fetch ceiling" not in message


# ---------------------------------------------------------------------------
# TestArtifactTransportContract
# ---------------------------------------------------------------------------


class TestArtifactTransportContract:
    """arch-001: the shipped allowlist is exactly what the spec and the docs promise.

    These tests deliberately do NOT use the `local_artifact_origins` seam — they
    observe the production allowlist, so a scheme added for a test's convenience
    fails here rather than shipping unnoticed.
    """

    def test_shipped_allowlist_is_https_only(self) -> None:
        assert pack_sources._ARTIFACT_URL_SCHEMES == ("https",)

    @pytest.mark.parametrize(
        "url",
        [
            "http://packs.example.com/p.tar.gz",
            "file:///etc/passwd",
            "ftp://packs.example.com/p.tar.gz",
        ],
    )
    def test_declaration_refuses_non_https_origin(self, url: str) -> None:
        with pytest.raises(PackOriginError, match="unsupported URL scheme"):
            parse_origin({"name": "branch-ops", "origin": url, "sha256": _VALID_DIGEST})

    def test_fetch_refuses_non_https_origin_even_if_the_declaration_is_bypassed(
        self, tmp_path: Path
    ) -> None:
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)

        with pytest.raises(PackFetchError, match="unsupported URL scheme"):
            fetch_pack(origin, "branch-ops", tmp_path / "staging")


# ---------------------------------------------------------------------------
# TestArtifactFetchCeilings
# ---------------------------------------------------------------------------


class TestArtifactFetchCeilings:
    """arch-002: an artifact origin is bounded in size, entry count and wall clock."""

    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_artifact_origins) -> None:
        """Open the test-only seam so these tests can publish a local artifact."""

    def _publish(self, tmp_path: Path, pack_name: str = "branch-ops") -> ArtifactOrigin:
        pack_dir = make_pack_dir(tmp_path / "src", pack_name)
        archive = tmp_path / f"{pack_name}.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        return ArtifactOrigin(url=archive.as_uri(), sha256=digest)

    def test_oversized_artifact_is_refused_and_stages_no_pack(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        origin = self._publish(tmp_path)
        # One megabyte is the smallest ceiling the setting expresses, and the
        # published artifact is far smaller, so the cap is lowered by stubbing
        # the resolved limits rather than by publishing a 256 MB archive.
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(max_artifact_bytes=16),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        message = str(excinfo.value)
        assert "branch-ops" in message
        assert "size ceiling" in message
        assert not (staging / "branch-ops.extracted").exists()

    def test_archive_expanding_past_the_extracted_ceiling_is_refused(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        # Highly compressible filler: small on the wire, large once extracted,
        # which is the shape the extracted-size ceiling exists to refuse.
        (pack_dir / "filler.bin").write_bytes(b"\0" * (4 * 1024 * 1024))
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(max_extracted_bytes=1024),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        assert "extracted-size ceiling" in str(excinfo.value)
        assert not (staging / "branch-ops.extracted").exists()

    def test_archive_with_too_many_entries_is_refused(self, tmp_path: Path, monkeypatch) -> None:
        origin = self._publish(tmp_path)
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(max_entries=1),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        assert "entry ceiling" in str(excinfo.value)
        assert not (staging / "branch-ops.extracted").exists()

    def test_fetch_that_outlives_its_deadline_is_refused(self, tmp_path: Path, monkeypatch) -> None:
        origin = self._publish(tmp_path)
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(deadline_seconds=0),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        assert "wall-clock deadline" in str(excinfo.value)
        assert not (staging / "branch-ops.extracted").exists()

    def test_default_ceilings_admit_an_ordinary_pack(self, tmp_path: Path) -> None:
        origin = self._publish(tmp_path)

        fetched = fetch_pack(origin, "branch-ops", tmp_path / "staging")

        assert (fetched / "manifest.json").is_file()


# ---------------------------------------------------------------------------
# TestArtifactWholeFetchDiskCeiling
# ---------------------------------------------------------------------------


class TestArtifactWholeFetchDiskCeiling:
    """bug-006: the disk ceiling bounds every byte one artifact fetch stages.

    `max_extracted_bytes` is documented as what one fetch may materialize on
    disk. The downloaded archive stays there while extraction reads it, so it is
    part of that total; counting only the members would let one fetch peak at the
    artifact ceiling plus this one.
    """

    @pytest.fixture(autouse=True)
    def _reach_local_origins(self, local_artifact_origins) -> None:
        """Open the test-only seam so these tests can publish a local artifact."""

    def _publish_incompressible(
        self, tmp_path: Path, payload_bytes: int
    ) -> tuple[ArtifactOrigin, int, int]:
        """Publish a pack that gzip cannot shrink, with its archive and member sizes.

        An incompressible payload keeps the archive and the extraction the same
        order of magnitude, so a ceiling can sit above either one alone and below
        the two together without depending on a compression ratio.
        """
        pack_dir = make_pack_dir(tmp_path / "src", "branch-ops")
        (pack_dir / "payload.bin").write_bytes(os.urandom(payload_bytes))
        archive = tmp_path / "branch-ops.tar.gz"
        digest = make_pack_tarball(pack_dir, archive)
        with tarfile.open(archive, "r:gz") as opened:
            member_bytes = sum(member.size for member in opened)
        origin = ArtifactOrigin(url=archive.as_uri(), sha256=digest)
        return origin, archive.stat().st_size, member_bytes

    def test_a_fetch_that_fits_only_by_ignoring_the_archive_is_refused(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        origin, archive_bytes, member_bytes = self._publish_incompressible(tmp_path, 256 * 1024)
        # Above either the archive or the extraction alone, below both at once —
        # exactly the window in which counting only the members would admit a
        # fetch that stages more than the ceiling allows.
        ceiling = max(archive_bytes, member_bytes) + 1
        assert ceiling < archive_bytes + member_bytes
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(max_extracted_bytes=ceiling),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        assert "extracted-size ceiling" in str(excinfo.value)
        assert not (staging / "branch-ops.extracted").exists()

    def test_a_completed_fetch_never_stages_more_than_the_ceiling(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        origin, archive_bytes, member_bytes = self._publish_incompressible(tmp_path, 256 * 1024)
        ceiling = (archive_bytes + member_bytes) * 2
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(max_extracted_bytes=ceiling),
        )
        staging = tmp_path / "staging"

        fetched = fetch_pack(origin, "branch-ops", staging)

        assert (fetched / "manifest.json").is_file()
        # Measured at the peak: the archive and the extraction are both on disk
        # once the fetch returns.
        assert pack_sources._staged_bytes(staging) <= ceiling

    def test_a_body_past_the_disk_ceiling_is_refused_while_it_streams(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """The archive alone cannot fill the staging filesystem either.

        The two ceilings are configured independently, so an artifact ceiling set
        above the disk ceiling would otherwise let the body land in full before
        anything read the member table.
        """
        origin, archive_bytes, _ = self._publish_incompressible(tmp_path, 256 * 1024)
        monkeypatch.setattr(
            pack_sources,
            "load_pack_fetch_limits",
            lambda: PackFetchLimits(
                max_artifact_bytes=archive_bytes * 4,
                max_extracted_bytes=1024,
            ),
        )
        staging = tmp_path / "staging"

        with pytest.raises(PackFetchError) as excinfo:
            fetch_pack(origin, "branch-ops", staging)

        message = str(excinfo.value)
        assert "the artifact alone passes the extracted-size ceiling" in message
        assert "branch-ops" in message
        assert not (staging / "branch-ops.extracted").exists()
        # Refused mid-stream, not after the whole body had landed: what reached
        # the disk is a fraction of the published artifact.
        assert (staging / "branch-ops.tar.gz").stat().st_size < archive_bytes


# ---------------------------------------------------------------------------
# TestPackFetchLimitsConfiguration
# ---------------------------------------------------------------------------


class TestPackFetchLimitsConfiguration:
    """arch-002: the ceilings are operator settings, resolved like the sandbox ones."""

    def test_defaults_are_applied_when_nothing_is_set(self, monkeypatch) -> None:
        for env_var in (
            PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR,
            PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR,
            PACK_FETCH_MAX_ENTRIES_ENV_VAR,
            PACK_FETCH_DEADLINE_SECONDS_ENV_VAR,
        ):
            monkeypatch.delenv(env_var, raising=False)

        limits = load_pack_fetch_limits()

        assert limits.max_artifact_bytes == 256 * 1024 * 1024
        assert limits.max_extracted_bytes == 512 * 1024 * 1024
        assert limits.max_entries == 10_000
        assert limits.deadline_seconds == 300

    def test_each_ceiling_is_overridable(self, monkeypatch) -> None:
        monkeypatch.setenv(PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR, "8")
        monkeypatch.setenv(PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, "16")
        monkeypatch.setenv(PACK_FETCH_MAX_ENTRIES_ENV_VAR, "25")
        monkeypatch.setenv(PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, "30")

        limits = load_pack_fetch_limits()

        assert limits.max_artifact_bytes == 8 * 1024 * 1024
        assert limits.max_extracted_bytes == 16 * 1024 * 1024
        assert limits.max_entries == 25
        assert limits.deadline_seconds == 30

    @pytest.mark.parametrize("value", ["0", "-1", "lots"])
    def test_a_misconfigured_ceiling_raises_rather_than_reverting(
        self, monkeypatch, value: str
    ) -> None:
        monkeypatch.setenv(PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR, value)

        with pytest.raises(ValueError, match=PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR):
            load_pack_fetch_limits()
