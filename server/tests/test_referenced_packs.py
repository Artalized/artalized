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

"""The server resolves a referenced pack from its checkout (REQ-PLATFORM-070).

The engine's behaviour is covered in `pipeline/tests/test_referenced_packs.py`;
these tests prove the server's hand-mirrored resolver, its pack listings and its
workspace deployer honour the same declaration with no install step.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from artalized_server.pack_resolution import (
    AUTHORED_PACK_SOURCE_ENV_VAR,
    PACK_SOURCE_ENV_VAR,
    PackResolutionError,
    list_pack_names,
    pack_roots,
    platform_read_root,
    resolve_pack_directory,
    resolve_pack_file,
    validate_referenced_packs,
)
from artalized_server.packs import list_resolvable_pack_names, list_resolvable_packs
from artalized_server.workspace_deployer import DeployerError, SubprocessWorkspaceDeployer

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="requires the git CLI")

_PLACEHOLDER_SHA = "b" * 40
_REPOSITORY_URL = "https://github.com/example/ref-pack.git"


def _write(path: Path, body: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _git(checkout: Path, *arguments: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(checkout),
            *arguments,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _make_checkout(directory: Path, pack_name: str = "ref-pack") -> tuple[Path, str]:
    directory.mkdir(parents=True)
    _git(directory, "init", "-q")
    _write(
        directory / "manifest.json",
        json.dumps({"name": pack_name, "version": "1.2.3"}),
    )
    _write(directory / "pipelines" / "flow.yaml", "pipeline: {}\n")
    _git(directory, "add", "-A")
    _git(directory, "commit", "-q", "-m", "initial")
    return directory, _git(directory, "rev-parse", "HEAD")


def _entry(checkout: Path, ref: str, name: str = "ref-pack") -> dict[str, str]:
    return {"name": name, "git": _REPOSITORY_URL, "ref": ref, "checkout": str(checkout)}


def _declare(workspace: Path, checkout: Path, ref: str) -> None:
    _declare_entries(workspace, _entry(checkout, ref))


def _declare_entries(workspace: Path, *entries: dict[str, str]) -> None:
    _write(workspace / ".artalized" / "dependencies.json", json.dumps({"packs": list(entries)}))


@pytest.fixture(autouse=True)
def platform(tmp_path: Path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    monkeypatch.delenv(AUTHORED_PACK_SOURCE_ENV_VAR, raising=False)
    return pack_source


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    workspace_root = tmp_path / "ws"
    (workspace_root / ".artalized").mkdir(parents=True)
    return workspace_root


def test_the_server_resolver_reads_files_straight_from_the_checkout(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)

    assert resolve_pack_file(workspace, "ref-pack", "manifest.json") == checkout / "manifest.json"
    assert resolve_pack_directory(workspace, "ref-pack", "pipelines") == checkout / "pipelines"
    assert "ref-pack" in list_pack_names(workspace)
    assert not (workspace / ".artalized" / "packs-fetched").exists()


def test_the_authored_layer_outranks_the_referenced_layer_per_file(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)
    authored = _write(workspace / ".artalized" / "packs" / "ref-pack" / "manifest.json")

    assert resolve_pack_file(workspace, "ref-pack", "manifest.json") == authored
    assert pack_roots(workspace, "ref-pack") == [authored.parent, checkout]


def test_per_file_the_referenced_layer_outranks_the_fetched_and_platform_layers(
    workspace: Path, tmp_path: Path, platform: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)
    _write(workspace / ".artalized" / "packs-fetched" / "ref-pack" / "manifest.json")
    _write(platform / "ref-pack" / "manifest.json")

    assert resolve_pack_file(workspace, "ref-pack", "manifest.json") == checkout / "manifest.json"
    assert len(pack_roots(workspace, "ref-pack")) == 3


def test_several_referenced_packs_resolve_beside_the_workspaces_own_packs(
    workspace: Path, tmp_path: Path
) -> None:
    first, first_head = _make_checkout(tmp_path / "first", "first-pack")
    second, second_head = _make_checkout(tmp_path / "second", "second-pack")
    own = _write(workspace / ".artalized" / "packs" / "own-pack" / "manifest.json", "{}")
    _declare_entries(
        workspace,
        _entry(first, first_head, "first-pack"),
        _entry(second, second_head, "second-pack"),
    )

    assert resolve_pack_file(workspace, "first-pack", "manifest.json") == first / "manifest.json"
    assert resolve_pack_file(workspace, "second-pack", "manifest.json") == second / "manifest.json"
    assert resolve_pack_file(workspace, "own-pack", "manifest.json") == own
    assert {"first-pack", "second-pack", "own-pack"} <= set(list_pack_names(workspace))


def test_the_authored_source_override_still_replaces_the_authored_location(
    workspace: Path, tmp_path: Path, monkeypatch
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)
    override = tmp_path / "override"
    overriding = _write(override / "ref-pack" / "manifest.json")
    monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(override))

    assert resolve_pack_file(workspace, "ref-pack", "manifest.json") == overriding
    assert pack_roots(workspace, "ref-pack") == [override / "ref-pack", checkout]


def test_the_server_grants_the_referenced_pack_directory_alone(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "repo-root" / "ref-pack")
    sibling = _write(checkout.parent / "sibling" / "secret.txt")
    _declare(workspace, checkout, head)

    assert platform_read_root(workspace, checkout / "pipelines" / "flow.yaml") == checkout
    assert platform_read_root(workspace, sibling) is None


def test_a_referenced_pack_is_listed_as_resolvable_without_being_installed(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)

    resolvable = {entry["name"]: entry for entry in list_resolvable_packs(workspace)}

    assert resolvable["ref-pack"]["version"] == "1.2.3"
    assert resolvable["ref-pack"]["signature"] == {"status": "unsigned"}
    assert "ref-pack" in list_resolvable_pack_names(workspace)


def test_startup_validation_refuses_a_missing_checkout_naming_the_repository(
    workspace: Path, tmp_path: Path
) -> None:
    missing = tmp_path / "absent"
    _declare(workspace, missing, _PLACEHOLDER_SHA)

    with pytest.raises(PackResolutionError) as exc_info:
        validate_referenced_packs(workspace)

    assert _REPOSITORY_URL in str(exc_info.value)
    assert "git clone" in str(exc_info.value)


def test_startup_validation_warns_on_a_revision_other_than_the_pinned_one(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, _PLACEHOLDER_SHA)

    warnings = validate_referenced_packs(workspace)

    assert len(warnings) == 1
    assert head in warnings[0]
    assert _PLACEHOLDER_SHA in warnings[0]


def test_two_referenced_entries_sharing_a_name_are_refused_naming_both(
    workspace: Path, tmp_path: Path
) -> None:
    first, first_head = _make_checkout(tmp_path / "first")
    second, _ = _make_checkout(tmp_path / "second")
    _declare_entries(workspace, _entry(first, first_head), _entry(second, first_head))

    with pytest.raises(PackResolutionError) as exc_info:
        validate_referenced_packs(workspace)

    assert str(first) in str(exc_info.value)
    assert str(second) in str(exc_info.value)


def test_a_referenced_name_held_by_a_fetched_pack_is_refused_naming_both(
    workspace: Path, tmp_path: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    fetched = workspace / ".artalized" / "packs-fetched" / "ref-pack"
    fetched.mkdir(parents=True)
    _declare(workspace, checkout, head)

    with pytest.raises(PackResolutionError) as exc_info:
        validate_referenced_packs(workspace)

    assert str(checkout) in str(exc_info.value)
    assert str(fetched) in str(exc_info.value)


def test_a_referenced_name_held_by_a_platform_pack_is_refused_naming_both(
    workspace: Path, tmp_path: Path, platform: Path
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    (platform / "ref-pack").mkdir()
    _declare(workspace, checkout, head)

    with pytest.raises(PackResolutionError) as exc_info:
        validate_referenced_packs(workspace)

    assert str(checkout) in str(exc_info.value)
    assert str(platform / "ref-pack") in str(exc_info.value)


def test_a_checkout_at_the_pinned_revision_validates_silently(
    workspace: Path, tmp_path: Path, caplog
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)

    assert validate_referenced_packs(workspace) == ()
    assert caplog.records == []


class _RunRecorder:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, argv, **kwargs):
        self.calls.append(list(argv))
        return subprocess.CompletedProcess(argv, returncode=0, stdout="", stderr="")


def test_the_deployer_never_installs_a_referenced_pack(
    workspace: Path, tmp_path: Path, monkeypatch
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)
    recorder = _RunRecorder()
    monkeypatch.setattr(subprocess, "run", recorder)
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    selected = deployer.install_packs(workspace, ["ref-pack"])

    assert selected == ["ref-pack"]
    assert recorder.calls == []


def test_declared_installs_report_a_referenced_pack_as_usable(
    workspace: Path, tmp_path: Path, monkeypatch
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, head)
    monkeypatch.setattr(subprocess, "run", _RunRecorder())
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    assert deployer.install_declared_packs(workspace) == ["ref-pack"]
    assert not (workspace / ".artalized" / "packs-fetched").exists()


def test_declared_installs_log_a_revision_warning_and_still_succeed(
    workspace: Path, tmp_path: Path, monkeypatch, caplog
) -> None:
    checkout, head = _make_checkout(tmp_path / "ref-pack")
    _declare(workspace, checkout, _PLACEHOLDER_SHA)
    monkeypatch.setattr(subprocess, "run", _RunRecorder())
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    with caplog.at_level("WARNING"):
        installed = deployer.install_declared_packs(workspace)

    assert installed == ["ref-pack"]
    messages = [record.getMessage() for record in caplog.records]
    assert any(head in message and _PLACEHOLDER_SHA in message for message in messages)


def test_a_checkout_that_is_not_a_git_repository_warns_rather_than_fails(
    workspace: Path, tmp_path: Path, caplog
) -> None:
    plain = tmp_path / "plain"
    _write(plain / "manifest.json", json.dumps({"name": "ref-pack"}))
    _declare(workspace, plain, _PLACEHOLDER_SHA)

    with caplog.at_level("WARNING"):
        warnings = validate_referenced_packs(workspace)

    assert len(warnings) == 1
    assert "could not be read" in warnings[0]


def test_declared_installs_refuse_a_missing_checkout_before_running_the_engine(
    workspace: Path, tmp_path: Path, monkeypatch
) -> None:
    _declare(workspace, tmp_path / "absent", _PLACEHOLDER_SHA)
    recorder = _RunRecorder()
    monkeypatch.setattr(subprocess, "run", recorder)
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path / "repo")

    with pytest.raises(DeployerError, match="git clone"):
        deployer.install_declared_packs(workspace)

    assert recorder.calls == []
