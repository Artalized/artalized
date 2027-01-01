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

import hashlib
import json
import os
import stat
import subprocess
import sys
import tarfile
from importlib.metadata import version as installed_version
from pathlib import Path

import pytest

from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.workspace_deployer import (
    DeployerError,
    SubprocessWorkspaceDeployer,
)


class _RunRecorder:
    """Drop-in replacement for `subprocess.run` that records calls.

    Exposed as `monkeypatch.setattr(subprocess, "run", recorder)`. The fake
    returns a `CompletedProcess` by default; raise by setting `raise_with` to
    a `CalledProcessError` or `FileNotFoundError`.
    """

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.raise_with: Exception | None = None
        self.stderr = ""

    def __call__(self, argv, **kwargs):
        self.calls.append({"argv": argv, **kwargs})
        if self.raise_with is not None:
            raise self.raise_with
        return subprocess.CompletedProcess(argv, returncode=0, stdout="", stderr=self.stderr)


@pytest.fixture
def recorder(monkeypatch):
    r = _RunRecorder()
    monkeypatch.setattr(subprocess, "run", r)
    return r


def test_is_git_repo_needs_a_head_in_the_dot_git_dir(tmp_path):
    """Other tools leave a bare `.git` folder behind; it is no repository until git creates one."""
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
    (tmp_path / ".git").mkdir()
    assert deployer.is_git_repo(tmp_path) is False
    deployer.git_init(tmp_path)
    assert deployer.is_git_repo(tmp_path) is True


def test_is_git_repo_true_when_dot_git_is_file(tmp_path):
    (tmp_path / ".git").write_text("gitdir: /elsewhere\n")
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
    assert deployer.is_git_repo(tmp_path) is True


def test_is_git_repo_false_when_absent(tmp_path):
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
    assert deployer.is_git_repo(tmp_path) is False


def test_git_init_invokes_git_init(tmp_path, recorder):
    target = tmp_path / "ws"
    target.mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    deployer.git_init(target)

    assert len(recorder.calls) == 1
    call = recorder.calls[0]
    assert call["argv"] == ["git", "init"]
    assert Path(call["cwd"]) == target
    assert call["check"] is True


def test_base_deploy_invokes_artalized_deploy(tmp_path, recorder):
    target = tmp_path / "ws"
    target.mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    deployer.base_deploy(target)

    assert len(recorder.calls) == 1
    call = recorder.calls[0]
    assert call["argv"] == ["artalized-engine", "deploy", str(target)]
    assert call["cwd"] is None


def test_install_packs_invokes_cli_with_joined_pack_names(tmp_path, recorder):
    target = tmp_path / "ws"
    target.mkdir()
    artalized_root = tmp_path / "repo"
    deployer = SubprocessWorkspaceDeployer(artalized_root=artalized_root)

    deployer.install_packs(target, ["alpha", "beta"])

    assert len(recorder.calls) == 1
    call = recorder.calls[0]
    assert call["argv"] == [
        "artalized-engine",
        "install-packs",
        str(target),
        "--artalized-root",
        str(artalized_root),
        "--packs",
        "alpha,beta",
    ]


def test_stderr_of_a_succeeding_command_is_logged(tmp_path, recorder, caplog):
    """A zero exit can still carry artifact decisions the operator must see.

    `install-packs` reports on stderr the workspace-global artifacts it
    deleted, disowned or declined to write. The server captures both streams,
    so discarding stderr on success would make a server-driven install drop
    reports that a CLI-driven install shows.
    """
    target = tmp_path / "ws"
    target.mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")
    recorder.stderr = (
        "  alpha did not write .artalized/contracts/review.json: the workspace "
        "already holds a different file there that no pack owns.\n"
    )

    with caplog.at_level("WARNING"):
        deployer.install_packs(target, ["alpha"])

    assert "did not write .artalized/contracts/review.json" in caplog.text


def test_silent_stderr_of_a_succeeding_command_logs_nothing(tmp_path, recorder, caplog):
    target = tmp_path / "ws"
    target.mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    with caplog.at_level("WARNING"):
        deployer.install_packs(target, ["alpha"])

    assert caplog.text == ""


def test_install_packs_skips_subprocess_when_empty(tmp_path, recorder):
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
    deployer.install_packs(tmp_path, [])
    assert recorder.calls == []


def test_subprocess_failure_is_wrapped_as_deployer_error(tmp_path, recorder):
    recorder.raise_with = subprocess.CalledProcessError(
        returncode=1,
        cmd=["git", "init"],
        output="",
        stderr="fatal: boom",
    )
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    with pytest.raises(DeployerError) as excinfo:
        deployer.git_init(tmp_path)

    assert excinfo.value.command == "git init"
    assert "fatal: boom" in str(excinfo.value)


def test_missing_executable_is_wrapped_as_deployer_error(tmp_path, recorder):
    recorder.raise_with = FileNotFoundError("No such file: git")
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    with pytest.raises(DeployerError) as excinfo:
        deployer.git_init(tmp_path)

    assert excinfo.value.command == "git init"
    assert "executable not found" in str(excinfo.value)


# ---------------------------------------------------------------------------
# REQ-PLATFORM-020 AC-002: install_declared_packs
# ---------------------------------------------------------------------------


def test_install_declared_packs_invokes_install_packs_without_packs_flag(
    tmp_path, recorder
) -> None:
    """install_declared_packs delegates to `artalized install-packs` with no --packs flag."""
    target = tmp_path / "ws"
    target.mkdir()
    artalized_dir = target / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / "dependencies.json").write_text('{"packs": ["alpha"]}')
    artalized_root = tmp_path / "repo"
    deployer = SubprocessWorkspaceDeployer(artalized_root=artalized_root)

    deployer.install_declared_packs(target)

    assert len(recorder.calls) == 1
    call = recorder.calls[0]
    assert call["argv"] == [
        "artalized-engine",
        "install-packs",
        str(target),
        "--artalized-root",
        str(artalized_root),
    ]
    # --packs must NOT be present; its absence triggers the dependencies.json read path
    assert "--packs" not in call["argv"]


def test_install_declared_packs_skips_subprocess_when_no_dependencies_file(
    tmp_path, recorder
) -> None:
    """No subprocess is spawned when .artalized/dependencies.json is absent (no-op)."""
    target = tmp_path / "ws"
    target.mkdir()
    (target / ".artalized").mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    deployer.install_declared_packs(target)

    assert recorder.calls == []


def test_install_declared_packs_deployer_error_propagates(tmp_path, recorder) -> None:
    """CalledProcessError from the subprocess is re-raised as DeployerError."""
    target = tmp_path / "ws"
    target.mkdir()
    artalized_dir = target / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / "dependencies.json").write_text('{"packs": ["missing-pack"]}')
    recorder.raise_with = subprocess.CalledProcessError(
        returncode=1,
        cmd=["artalized-engine", "install-packs"],
        output="",
        stderr="pack not found: missing-pack",
    )
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    with pytest.raises(DeployerError) as excinfo:
        deployer.install_declared_packs(target)

    assert "pack not found: missing-pack" in str(excinfo.value)


# ---------------------------------------------------------------------------
# Install methods report which packs they installed
# ---------------------------------------------------------------------------


def test_install_packs_returns_the_requested_selection(tmp_path, recorder) -> None:
    """The explicit selection is the result: the engine installs it all or fails."""
    target = tmp_path / "ws"
    target.mkdir()
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    assert deployer.install_packs(target, ["alpha", "beta"]) == ["alpha", "beta"]


def test_install_packs_returns_empty_for_empty_selection(tmp_path, recorder) -> None:
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
    assert deployer.install_packs(tmp_path, []) == []


def test_install_declared_packs_returns_newly_deployed_pack_names(tmp_path, recorder) -> None:
    """The engine resolves the declared selection internally, so the deployer
    recovers it by diffing the deployed pack namespace across the call."""
    target = tmp_path / "ws"
    packs = target / ".artalized" / "packs-fetched"
    packs.mkdir(parents=True)
    (packs / "already-there").mkdir()
    (target / ".artalized" / "dependencies.json").write_text(
        '{"packs": ["already-there", "gamma", "delta"]}'
    )

    def deploy_missing(argv, **kwargs):
        recorder.calls.append({"argv": argv, **kwargs})
        (packs / "gamma").mkdir()
        (packs / "delta").mkdir()
        return subprocess.CompletedProcess(argv, returncode=0, stdout="", stderr="")

    monkeypatched = deploy_missing
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(subprocess, "run", monkeypatched)
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")
        installed = deployer.install_declared_packs(target)

    assert installed == ["delta", "gamma"]


def test_install_declared_packs_returns_empty_without_dependencies_file(tmp_path, recorder) -> None:
    target = tmp_path / "ws"
    (target / ".artalized").mkdir(parents=True)
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    assert deployer.install_declared_packs(target) == []


class TestFirstPartyPacksAreNeverInstalled:
    """REQ-PLATFORM-031: a platform pack is usable without a workspace install."""

    def _ship_platform_pack(self, tmp_path: Path, monkeypatch, *names: str) -> None:
        pack_source = tmp_path / "platform" / "packs"
        for name in names:
            (pack_source / name).mkdir(parents=True)
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))

    def test_a_first_party_pack_is_dropped_from_the_install_subprocess(
        self, tmp_path, monkeypatch, recorder
    ):
        target = tmp_path / "ws"
        target.mkdir()
        self._ship_platform_pack(tmp_path, monkeypatch, "reference")
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

        installed = deployer.install_packs(target, ["reference", "branch-ops"])

        # Only the third-party pack reaches the engine, which refuses a
        # first-party name outright (AC-001)...
        assert "--packs" in recorder.calls[0]["argv"]
        assert recorder.calls[0]["argv"][-1] == "branch-ops"
        # ...and the caller still reconciles both, so the platform pack's
        # pipelines register with no install (AC-002).
        assert installed == ["reference", "branch-ops"]

    def test_an_all_first_party_selection_runs_no_subprocess_at_all(
        self, tmp_path, monkeypatch, recorder
    ):
        target = tmp_path / "ws"
        target.mkdir()
        self._ship_platform_pack(tmp_path, monkeypatch, "reference", "noop")
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

        installed = deployer.install_packs(target, ["reference", "noop"])

        assert recorder.calls == []
        assert installed == ["reference", "noop"]

    def test_a_declared_first_party_pack_is_reported_as_usable(
        self, tmp_path, monkeypatch, recorder
    ):
        target = tmp_path / "ws"
        (target / ".artalized").mkdir(parents=True)
        (target / ".artalized" / "dependencies.json").write_text('{"packs": ["reference"]}')
        self._ship_platform_pack(tmp_path, monkeypatch, "reference")
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

        assert deployer.install_declared_packs(target) == ["reference"]
        # The workspace pack namespace was never created.
        assert not (target / ".artalized" / "packs").exists()


class TestServerInstallPathReachesTheVersionGate:
    """REQ-PLATFORM-056 AC-004: the server's pack-install seam refuses an out-of-range pack.

    The server never imports the engine; `SubprocessWorkspaceDeployer.install_packs` shells out
    to `artalized-engine install-packs`, which is where the version gate lives. This drives the
    real subprocess seam (not a mocked `subprocess.run`) so a divergence between the two sides
    -- the server not surfacing the engine's refusal, or the engine not gating -- fails here.
    The one widening is the production HTTPS-only origin allowlist, which a test cannot serve;
    the shim opens it to `file://` exactly as the engine's own `local_artifact_origins` fixture
    does, and touches nothing else.
    """

    _ENGINE_SHIM = (
        "#!{python}\n"
        "import sys\n"
        "from artalized_pipeline import pack_sources\n"
        "pack_sources._ARTIFACT_URL_SCHEMES = ('https', 'http', 'file')\n"
        "from artalized_pipeline.cli import main\n"
        "sys.exit(main())\n"
    )

    def _publish_pack(self, tmp_path: Path, version_range: str) -> tuple[str, str]:
        pack_dir = tmp_path / "authored" / "future-pack"
        (pack_dir / "pipelines").mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "name": "future-pack",
                    "version": "1.0.0",
                    "supported_artalized_version": version_range,
                }
            )
        )
        (pack_dir / "pipelines" / "sample.yaml").write_text("name: sample\n")
        archive = tmp_path / "published" / "future-pack.tar.gz"
        archive.parent.mkdir()
        with tarfile.open(archive, "w:gz") as bundle:
            bundle.add(pack_dir, arcname=pack_dir.name)
        return archive.as_uri(), hashlib.sha256(archive.read_bytes()).hexdigest()

    def _workspace_declaring(self, tmp_path: Path, origin: str, digest: str) -> tuple[Path, Path]:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        (workspace / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": [{"name": "future-pack", "origin": origin, "sha256": digest}]})
        )
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs").mkdir(parents=True)
        return workspace, artalized_root

    def _put_engine_shim_on_path(self, tmp_path: Path, monkeypatch) -> None:
        shim_dir = tmp_path / "shim-bin"
        shim_dir.mkdir()
        shim = shim_dir / "artalized-engine"
        shim.write_text(self._ENGINE_SHIM.format(python=sys.executable))
        shim.chmod(shim.stat().st_mode | stat.S_IEXEC)
        monkeypatch.setenv("PATH", f"{shim_dir}{os.pathsep}{os.environ['PATH']}")

    def test_an_out_of_range_pack_is_refused_naming_the_range_and_the_running_version(
        self, tmp_path, monkeypatch
    ):
        origin, digest = self._publish_pack(tmp_path, ">=999.0.0, <1000.0.0")
        workspace, artalized_root = self._workspace_declaring(tmp_path, origin, digest)
        self._put_engine_shim_on_path(tmp_path, monkeypatch)
        deployer = SubprocessWorkspaceDeployer(artalized_root=artalized_root)

        with pytest.raises(DeployerError) as excinfo:
            deployer.install_packs(workspace, ["future-pack"])

        message = str(excinfo.value)
        assert ">=999.0.0, <1000.0.0" in message
        assert f"running {installed_version('artalized-pipeline')}" in message
        assert not (workspace / ".artalized" / "packs-fetched" / "future-pack").exists()

    def test_an_in_range_pack_installs_through_the_same_seam(self, tmp_path, monkeypatch):
        """Control: the same seam installs a pack whose range admits the running version,
        so the refusal above comes from the declared range and not from the harness."""
        running = installed_version("artalized-pipeline")
        origin, digest = self._publish_pack(tmp_path, f">={running}")
        workspace, artalized_root = self._workspace_declaring(tmp_path, origin, digest)
        self._put_engine_shim_on_path(tmp_path, monkeypatch)
        deployer = SubprocessWorkspaceDeployer(artalized_root=artalized_root)

        deployer.install_packs(workspace, ["future-pack"])

        assert (workspace / ".artalized" / "packs-fetched" / "future-pack").is_dir()


class TestInstallNamesNothingForAnAuthoredPack:
    """REQ-BUG-018: a pack the workspace authors has nothing for the engine to install."""

    def test_naming_an_authored_pack_runs_no_install_and_returns_it(self, tmp_path, recorder):
        workspace = tmp_path / "ws"
        authored = workspace / ".artalized" / "packs" / "mine"
        authored.mkdir(parents=True)
        (authored / "manifest.json").write_text('{"name": "mine"}')
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

        returned = deployer.install_packs(workspace, ["mine"])

        assert returned == ["mine"]
        assert recorder.calls == []

    def test_an_authored_pack_is_dropped_from_a_mixed_selection(self, tmp_path, recorder):
        workspace = tmp_path / "ws"
        authored = workspace / ".artalized" / "packs" / "mine"
        authored.mkdir(parents=True)
        (authored / "manifest.json").write_text('{"name": "mine"}')
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

        returned = deployer.install_packs(workspace, ["mine", "other"])

        assert returned == ["mine", "other"]
        assert len(recorder.calls) == 1
        assert recorder.calls[0]["argv"][-2:] == ["--packs", "other"]
