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

import json
import os
import re
import shutil
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from artalized_pipeline.cli import _record_startup_failure, main
from artalized_pipeline.config_root import unbind_config_root
from artalized_pipeline.deploy import ARTALIZED_VERSION
from artalized_pipeline.engine import PipelineStartupError
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode, StartNodeConfig
from artalized_pipeline.platform_root import resolve_platform_root
from tests.test_pack_sources import make_git_pack_repo, make_pack_dir, make_pack_tarball


def _make_pack(artalized_root: Path, name: str) -> None:
    pack_dir = artalized_root / "packs" / name
    pack_dir.mkdir(parents=True)
    manifest = {"name": name, "supported_artalized_version": "0.1.0"}
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def _make_workspace_with_artalized(workspace: Path) -> None:
    (workspace / ".artalized").mkdir()


def _publish_third_party_pack(
    tmp_path: Path,
    workspace: Path,
    *names: str,
    contract: str | None = None,
    version: str = "1.0.0",
    body: str = "",
) -> None:
    """Declare each name as a third-party pack served from a local artifact origin.

    Every installable pack now declares an origin: a bare name is a first-party
    pack that resolves from the platform and is never installed
    (REQ-PLATFORM-031 AC-001). Tests that need something to install therefore
    publish it, exactly as an operator would.

    `version` is what the published manifest declares, and `body` is filler
    written into the archive so two publications of the same version can still
    differ in their bytes -- which is what separates "the digest moved" from
    "the version moved" in the upgrade cases.
    """
    import hashlib as _hashlib
    import tarfile as _tarfile

    required = []
    for name in names:
        pack_dir = tmp_path / "authored" / name
        (pack_dir / "pipelines").mkdir(parents=True, exist_ok=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "name": name,
                    "version": version,
                    "supported_artalized_version": ">=0.1.0",
                }
            )
        )
        if body:
            (pack_dir / "scripts").mkdir(exist_ok=True)
            (pack_dir / "scripts" / "filler.txt").write_text(body)
        (pack_dir / "pipelines" / "sample.yaml").write_text("name: sample\n")
        if contract is not None:
            contracts_dir = pack_dir / "contracts"
            contracts_dir.mkdir(exist_ok=True)
            (contracts_dir / f"{contract}.json").write_text(json.dumps({"input": f"from_{name}"}))
        archive = tmp_path / "published" / f"{name}.tar.gz"
        archive.parent.mkdir(parents=True, exist_ok=True)
        with _tarfile.open(archive, "w:gz") as tar:
            tar.add(pack_dir, arcname=pack_dir.name)
        required.append(
            {
                "name": name,
                "origin": archive.as_uri(),
                "sha256": _hashlib.sha256(archive.read_bytes()).hexdigest(),
            }
        )
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(json.dumps({"packs": required}))


def test_install_packs_happy_path(local_artifact_origins, tmp_path, monkeypatch, capsys):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha", "beta")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha,beta",
        ],
    )

    main()

    captured = capsys.readouterr()
    assert "alpha" in captured.out
    assert "beta" in captured.out

    installed_root = workspace / ".artalized" / "packs-fetched"
    assert (installed_root / "alpha" / "manifest.json").is_file()
    assert (installed_root / "beta" / "manifest.json").is_file()


def test_install_packs_refuses_a_stale_pack_namespace(tmp_path, monkeypatch, capsys):
    """A workspace still on `.artalized/prefabs/` is refused before anything is read."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    (workspace / ".artalized" / "prefabs").mkdir(parents=True)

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

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert ".artalized/prefabs/" in captured.err
    assert ".artalized/packs/" in captured.err
    assert not (workspace / ".artalized" / "packs").exists()


def test_install_packs_refuses_a_first_party_pack_named_explicitly(tmp_path, monkeypatch, capsys):
    """REQ-PLATFORM-031 AC-001: naming a platform pack fails, with the reason."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "alpha" in captured.err
    assert "resolve from the running platform" in captured.err
    assert not (workspace / ".artalized" / "packs" / "alpha").exists()


def test_install_packs_prunes_a_stale_first_party_copy(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-031 AC-006: the next install removes the leftover copy."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "legacy")
    stale = workspace / ".artalized" / "packs-fetched" / "legacy"
    stale.mkdir(parents=True)
    (stale / "manifest.json").write_text(json.dumps({"name": "legacy"}))
    _publish_third_party_pack(tmp_path, workspace, "alpha")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha",
        ],
    )

    main()

    captured = capsys.readouterr()
    assert "removed stale first-party pack copies: legacy" in captured.err
    assert not stale.exists()
    assert (workspace / ".artalized" / "packs-fetched" / "alpha").is_dir()


def test_install_packs_reports_the_prune_even_when_a_later_install_fails(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-031 AC-006: a destructive prune is never silent.

    The prune runs before the first install, so a failing install must not be
    what decides whether the operator learns their pack directory is gone.
    """
    import hashlib as _hashlib
    import tarfile as _tarfile

    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "legacy")
    stale = workspace / ".artalized" / "packs-fetched" / "legacy"
    stale.mkdir(parents=True)
    (stale / "manifest.json").write_text(json.dumps({"name": "legacy"}))

    # A pack whose declared range excludes the running platform: fetched fine,
    # refused at install.
    pack_dir = tmp_path / "authored" / "bad"
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(
        json.dumps(
            {
                "name": "bad",
                "version": "1.0.0",
                "supported_artalized_version": ">=9.0.0",
            }
        )
    )
    archive = tmp_path / "published" / "bad.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    with _tarfile.open(archive, "w:gz") as tar:
        tar.add(pack_dir, arcname=pack_dir.name)
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps(
            {
                "packs": [
                    {
                        "name": "bad",
                        "origin": archive.as_uri(),
                        "sha256": _hashlib.sha256(archive.read_bytes()).hexdigest(),
                    }
                ]
            }
        )
    )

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

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "removed stale first-party pack copies: legacy" in captured.err
    assert not stale.exists()


def test_install_packs_reports_a_prune_filesystem_failure_without_a_traceback(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """The declaration-present path reports a prune OSError the same way.

    The prune runs inside `deploy_selected` on every real install, so a
    read-only `.artalized/` or a busy file must not surface here as a traceback
    while the identical failure on the no-declaration path exits 1 with a
    one-line reason.
    """
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "legacy")
    stale = workspace / ".artalized" / "packs-fetched" / "legacy"
    stale.mkdir(parents=True)
    (stale / "manifest.json").write_text(json.dumps({"name": "legacy"}))
    _publish_third_party_pack(tmp_path, workspace, "alpha")

    real_rmtree = shutil.rmtree

    def _refuse(path, *args, **kwargs):
        # Scoped to the pack namespace: the install path also removes its own
        # staging directory, and failing that would test the wrong thing.
        if str(path).endswith(f"packs-fetched{os.sep}legacy"):
            raise PermissionError("Permission denied: .artalized/packs-fetched/legacy")
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr("artalized_pipeline.deploy.shutil.rmtree", _refuse)
    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "artalized-engine install-packs: " in captured.err
    assert "Permission denied" in captured.err


def test_install_packs_writes_a_contract_into_the_pack_namespace(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-046: a pack's contract installs into its own namespace,
    not a flat workspace-global directory, and the CLI reports no ownership.
    """
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha", contract="review")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha",
        ],
    )

    main()

    captured = capsys.readouterr()
    installed_contract = (
        workspace / ".artalized" / "packs-fetched" / "alpha" / "contracts" / "review.json"
    )
    assert json.loads(installed_contract.read_text()) == {"input": "from_alpha"}
    assert not (workspace / ".artalized" / "contracts").exists()
    assert not (workspace / ".artalized" / "pack-artifacts.json").exists()
    assert "owns" not in captured.out


def test_install_packs_two_packs_shipping_the_same_contract_both_install(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-046 AC-001/AC-005: no cross-pack collision refusal."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha", "beta", contract="review")

    def _install(pack_name: str) -> None:
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
                "--packs",
                pack_name,
            ],
        )
        main()

    _install("alpha")
    _install("beta")

    captured = capsys.readouterr()
    assert "already owned" not in captured.err
    assert "conflict" not in captured.err.lower()
    alpha_contract = (
        workspace / ".artalized" / "packs-fetched" / "alpha" / "contracts" / "review.json"
    )
    beta_contract = (
        workspace / ".artalized" / "packs-fetched" / "beta" / "contracts" / "review.json"
    )
    assert json.loads(alpha_contract.read_text()) == {"input": "from_alpha"}
    assert json.loads(beta_contract.read_text()) == {"input": "from_beta"}


def test_install_packs_missing_target_exits_non_zero(tmp_path, monkeypatch):
    artalized_root = tmp_path / "repo"
    _make_pack(artalized_root, "alpha")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(tmp_path / "nonexistent"),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1


def test_install_packs_missing_artalized_root_exits_non_zero(tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(tmp_path / "no-repo"),
            "--packs",
            "alpha",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1


def test_install_packs_unknown_pack_exits_non_zero(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            "alpha,ghost",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "ghost" in captured.err


def test_install_packs_empty_list_exits_non_zero(tmp_path, monkeypatch):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            ",,",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1


def test_install_packs_strips_whitespace_and_empty_entries(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha", "beta")

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(artalized_root),
            "--packs",
            " alpha ,, beta ",
        ],
    )

    main()

    captured = capsys.readouterr()
    assert "alpha" in captured.out
    assert "beta" in captured.out


# ---------------------------------------------------------------------------
# REQ-PLATFORM-020 AC-004: install-packs without --packs reads dependencies.json
# ---------------------------------------------------------------------------


def _write_deps(artalized_dir: Path, data: dict) -> None:
    import json as _json

    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(_json.dumps(data))


def test_install_packs_no_packs_arg_reads_dependencies_json(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    _publish_third_party_pack(tmp_path, workspace, "alpha")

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

    main()

    captured = capsys.readouterr()
    assert "alpha" in captured.out
    installed_manifest = workspace / ".artalized" / "packs-fetched" / "alpha" / "manifest.json"
    assert installed_manifest.is_file()


def test_install_packs_no_packs_arg_skips_already_installed(tmp_path, monkeypatch, capsys):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    # Pre-install alpha so it is already present
    (workspace / ".artalized" / "packs-fetched" / "alpha").mkdir(parents=True)
    _write_deps(workspace / ".artalized", {"packs": ["alpha"]})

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

    main()

    captured = capsys.readouterr()
    assert "nothing to do" in captured.out


def test_install_packs_no_packs_no_deps_file_exits_non_zero(tmp_path, monkeypatch, capsys):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    # No dependencies.json created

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

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "dependencies.json" in captured.err


def test_install_packs_no_packs_malformed_deps_exits_non_zero(tmp_path, monkeypatch, capsys):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(exist_ok=True)
    (artalized_dir / "dependencies.json").write_text("not-valid-json")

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

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1


def test_install_packs_no_packs_unresolvable_pack_exits_non_zero(tmp_path, monkeypatch, capsys):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _write_deps(workspace / ".artalized", {"packs": ["ghost"]})
    # Create packs/ dir so the artalized-root check passes, but "ghost" pack
    # does not exist under it.
    (artalized_root / "packs").mkdir(parents=True)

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

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "ghost" in captured.err


# ---------------------------------------------------------------------------
# REQ-PLATFORM-035: install-packs derives the pack source from the running engine
# ---------------------------------------------------------------------------


def test_install_packs_without_artalized_root_uses_derived_pack_source(
    tmp_path, monkeypatch, capsys
):
    """AC-001: no --artalized-root, and not the working directory either.

    The derived root is what classifies a pack as first-party, so the pack it
    ships is refused as needing no install while the working directory's decoy
    is not even known.
    """
    derived_root = tmp_path / "derived"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(derived_root, "alpha")

    # A cwd carrying its own packs/ must not be what the pack source resolves to.
    cwd_root = tmp_path / "elsewhere"
    _make_pack(cwd_root, "decoy")
    monkeypatch.chdir(cwd_root)

    monkeypatch.setattr("artalized_pipeline.cli.resolve_platform_root", lambda: derived_root)
    monkeypatch.setattr(
        "sys.argv",
        ["artalized", "install-packs", str(workspace), "--packs", "alpha"],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "resolve from the running platform" in captured.err
    assert "alpha" in captured.err

    monkeypatch.setattr(
        "sys.argv",
        ["artalized", "install-packs", str(workspace), "--packs", "decoy"],
    )
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    assert "declare no origin" in capsys.readouterr().err


def test_install_packs_explicit_artalized_root_overrides_derived_location(
    tmp_path, monkeypatch, capsys
):
    """AC-002: an explicit root wins over the running installation's own source.

    The explicit root is the platform pack source for the whole command, so its
    pack is the one classified first-party and the derived root's is not.
    """
    derived_root = tmp_path / "derived"
    explicit_root = tmp_path / "explicit"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(derived_root, "derived-pack")
    _make_pack(explicit_root, "explicit-pack")

    monkeypatch.setattr("artalized_pipeline.cli.resolve_platform_root", lambda: derived_root)

    def _argv(pack: str) -> list[str]:
        return [
            "artalized",
            "install-packs",
            str(workspace),
            "--artalized-root",
            str(explicit_root),
            "--packs",
            pack,
        ]

    monkeypatch.setattr("sys.argv", _argv("explicit-pack"))
    with pytest.raises(SystemExit):
        main()
    assert "resolve from the running platform" in capsys.readouterr().err

    monkeypatch.setattr("sys.argv", _argv("derived-pack"))
    with pytest.raises(SystemExit):
        main()
    assert "declare no origin" in capsys.readouterr().err
    assert not (workspace / ".artalized" / "packs").exists()


# ---------------------------------------------------------------------------
# REQ-BUG-048: the missing-origin refusal names the dependencies.json it read
# ---------------------------------------------------------------------------

_SHADOWED_SENTENCE = "was not read"


@pytest.fixture
def missing_origin_workspace(tmp_path, monkeypatch):
    """A workspace with `.artalized/`, a platform root without `decoy`, and no binding left behind."""
    platform_root = tmp_path / "platform"
    _make_pack(platform_root, "alpha")
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    monkeypatch.setattr("artalized_pipeline.cli.resolve_platform_root", lambda: platform_root)
    yield workspace
    unbind_config_root(workspace)


def _run_install_decoy(monkeypatch, capsys, workspace: Path, external_root: Path | None) -> str:
    """Run `install-packs --packs decoy` and return its stderr, asserting the refusal."""
    global_args = [] if external_root is None else ["--config-root", str(external_root)]
    monkeypatch.setattr(
        "sys.argv",
        ["artalized", *global_args, "install-packs", str(workspace), "--packs", "decoy"],
    )
    with pytest.raises(SystemExit) as excinfo:
        main()
    assert excinfo.value.code == 1
    stderr = capsys.readouterr().err
    assert "declare no origin" in stderr
    return stderr


def test_install_packs_missing_origin_names_the_dependencies_file_read(
    tmp_path, monkeypatch, capsys, missing_origin_workspace
):
    """AC-001: the refusal names the absolute dependencies.json of the root actually read."""
    workspace = missing_origin_workspace

    default_stderr = _run_install_decoy(monkeypatch, capsys, workspace, None)
    assert str(workspace / ".artalized" / "dependencies.json") in default_stderr

    external_root = tmp_path / "external"
    external_root.mkdir()
    external_stderr = _run_install_decoy(monkeypatch, capsys, workspace, external_root)
    assert str(external_root / "dependencies.json") in external_stderr


def test_install_packs_missing_origin_reports_shadowed_repository_dependencies(
    tmp_path, monkeypatch, capsys, missing_origin_workspace
):
    """AC-002: with an external root, the repository's own dependencies.json is named as ignored."""
    workspace = missing_origin_workspace
    repository_file = workspace / ".artalized" / "dependencies.json"
    external_root = tmp_path / "external"
    external_root.mkdir()

    no_repository_file = _run_install_decoy(monkeypatch, capsys, workspace, external_root)
    assert _SHADOWED_SENTENCE not in no_repository_file
    unbind_config_root(workspace)

    repository_file.write_text(json.dumps({"packs": []}))
    default_root = _run_install_decoy(monkeypatch, capsys, workspace, None)
    assert _SHADOWED_SENTENCE not in default_root

    repository_file.write_text(
        json.dumps(
            {
                "packs": [
                    {
                        "name": "decoy",
                        "origin": (tmp_path / "decoy.tar.gz").as_uri(),
                        "sha256": "0" * 64,
                    }
                ]
            }
        )
    )
    shadowed = _run_install_decoy(monkeypatch, capsys, workspace, external_root)
    assert f"{repository_file} {_SHADOWED_SENTENCE}" in shadowed
    assert f"belongs in {external_root / 'dependencies.json'}" in shadowed


def test_install_packs_unlocatable_pack_source_reports_searched_locations(
    tmp_path, monkeypatch, capsys
):
    """AC-003: an actionable not-found error, never a missing-required-flag error."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    module_dir = tmp_path / "isolated" / "artalized_pipeline"
    module_dir.mkdir(parents=True)

    monkeypatch.setattr(
        "artalized_pipeline.cli.resolve_platform_root",
        lambda: resolve_platform_root(module_dir),
    )
    monkeypatch.setattr(
        "sys.argv",
        ["artalized", "install-packs", str(workspace), "--packs", "alpha"],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert str(module_dir) in captured.err
    assert "--artalized-root" in captured.err
    assert "required" not in captured.err
    assert not (workspace / ".artalized" / "packs").exists()


def test_install_packs_derived_root_without_pack_directory_is_refused(
    tmp_path, monkeypatch, capsys
):
    """AC-005: a derived root is validated exactly like an explicit one."""
    derived_root = tmp_path / "derived"
    derived_root.mkdir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)

    monkeypatch.setattr("artalized_pipeline.cli.resolve_platform_root", lambda: derived_root)
    monkeypatch.setattr(
        "sys.argv",
        ["artalized", "install-packs", str(workspace), "--packs", "alpha"],
    )

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "packs/" in captured.err
    assert str(derived_root) in captured.err
    assert not (workspace / ".artalized" / "packs").exists()


# ---------------------------------------------------------------------------
# REQ-PIPELINE-006: artalized run command (AC-004)
# ---------------------------------------------------------------------------


def _write_pipeline_yaml(path: Path, config: dict) -> None:
    path.write_text(yaml.dump(config))


def _minimal_start_pipeline(policy: str = "queue", max_runs: int = 1) -> dict:
    return {
        "pipeline": {
            "id": "test-pipeline",
            "ai_tool": "claude",
            "nodes": {
                "trigger": {
                    "type": "start",
                    "run_lane": "main",
                    "max_concurrent_runs": max_runs,
                    "on_cap_reached": policy,
                }
            },
        }
    }


class TestArtializedRunCommand:
    """The `run` command is the server's internal worker (REQ-CLI-027)."""

    @staticmethod
    def _seed_running_run(db_path: Path) -> str:
        store = IdentityStore(db_path)
        branch = store.get_or_create_branch("test-pipeline", "main")
        run = store.create_run("test-pipeline", branch["id"], "api", dag_snapshot_id="x")
        store.transition_run(run["id"], RunStatus.RUNNING)
        return run["id"]

    def test_run_without_run_id_names_art_run_and_the_ui(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
            ],
        )

        with (
            patch("artalized_pipeline.cli.run_pipeline") as mock_run,
            pytest.raises(SystemExit) as exc_info,
        ):
            main()

        assert exc_info.value.code == 2
        error_output = capsys.readouterr().err
        assert "artalized run" in error_output
        assert "UI" in error_output
        mock_run.assert_not_called()
        assert not db_path.exists()

    def test_run_is_hidden_from_public_help(self, monkeypatch, capsys):
        monkeypatch.setattr("sys.argv", ["artalized-engine", "--help"])

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 0
        help_output = capsys.readouterr().out
        assert not re.search(r"^\s+run\s", help_output, re.M)
        assert "Trigger a pipeline manually" not in help_output
        assert "create-test-run" not in help_output

    def test_run_help_describes_the_internal_worker(self, monkeypatch, capsys):
        monkeypatch.setattr("sys.argv", ["artalized-engine", "run", "--help"])

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 0
        assert "internal worker" in capsys.readouterr().out

    def test_missing_pipeline_path_exits(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "run", str(tmp_path / "nonexistent.yaml")],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0

    def test_run_id_naming_a_missing_row_exits_without_running(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"
        IdentityStore(db_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                "run-that-does-not-exist",
            ],
        )

        with (
            patch("artalized_pipeline.cli.run_pipeline") as mock_run,
            patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate,
        ):
            mock_validate.return_value = PipelineConfig(
                id="test-pipeline",
                ai_tool="claude",
                nodes=[
                    PipelineNode(
                        id="trigger",
                        type=NodeType.START,
                        start_config=StartNodeConfig(run_lane="main"),
                    )
                ],
            )
            with pytest.raises(SystemExit) as exc_info:
                main()

        assert exc_info.value.code == 1
        assert "not found in identity DB" in capsys.readouterr().err
        mock_run.assert_not_called()

    def test_run_pipeline_called_for_supplied_run_id(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"
        run_id = self._seed_running_run(db_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                run_id,
            ],
        )

        with (
            patch("artalized_pipeline.cli.run_pipeline") as mock_run,
            patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate,
        ):
            mock_node = PipelineNode(
                id="trigger",
                type=NodeType.START,
                start_config=StartNodeConfig(run_lane="main"),
            )
            mock_config = PipelineConfig(
                id="test-pipeline",
                ai_tool="claude",
                nodes=[mock_node],
            )
            mock_validate.return_value = mock_config
            mock_run.return_value = None

            main()

        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs["run_id"] == run_id
        captured = capsys.readouterr()
        assert "completed successfully" in captured.out

    def test_run_passes_input_overrides_as_initial_inputs(self, tmp_path, monkeypatch, capsys):
        """The worker receives pipeline inputs alongside the run id the
        server (or the test-run launcher) already created."""
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"
        run_id = self._seed_running_run(db_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                run_id,
                "--input",
                "name=value",
                "--input",
                "other=with=equals",
            ],
        )

        with (
            patch("artalized_pipeline.cli.run_pipeline") as mock_run,
            patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate,
        ):
            mock_node = PipelineNode(
                id="trigger",
                type=NodeType.START,
                start_config=StartNodeConfig(run_lane="main"),
            )
            mock_config = PipelineConfig(
                id="test-pipeline",
                ai_tool="claude",
                nodes=[mock_node],
            )
            mock_validate.return_value = mock_config
            mock_run.return_value = None

            main()

        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs["initial_inputs"] == {
            "name": "value",
            "other": "with=equals",
        }

    def test_run_rejects_malformed_input_override(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--run-id",
                "run-1",
                "--input",
                "no-equals-sign",
            ],
        )

        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0

    def test_startup_validation_failure_classified_on_server_run(
        self, tmp_path, monkeypatch, capsys
    ):
        """REQ-PIPELINE-056 AC-003: a server-launched run already has its row,
        so a validation refusal is recorded there with the
        `configuration_error` classification rather than being left to the
        server's generic subprocess-death fallback."""
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"

        store = IdentityStore(db_path)
        branch = store.get_or_create_branch("test-pipeline", "main")
        run = store.create_run("test-pipeline", branch["id"], "api", dag_snapshot_id="x")
        store.transition_run(run["id"], RunStatus.RUNNING)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                run["id"],
            ],
        )

        with patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate:
            mock_validate.side_effect = PipelineStartupError(
                "node 'build': undeclared reference ${pipeline.missing}"
            )
            with pytest.raises(SystemExit) as exc_info:
                main()

        assert exc_info.value.code != 0
        persisted = store.get_run(run["id"])
        assert persisted["status"] == "failed"
        assert "undeclared reference" in (persisted["failure_reason"] or "")
        assert persisted["failure_kind"] == "configuration_error"
        assert "undeclared reference" in capsys.readouterr().err

    def test_startup_validation_failure_tolerates_missing_run_row(
        self, tmp_path, monkeypatch, capsys
    ):
        """bug-001: an absent run row is an EXPECTED condition (the server may
        have already cleaned up), so recording is skipped without masking the
        original validation error."""
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline_yaml(pipeline_path, _minimal_start_pipeline())
        db_path = tmp_path / "identity.db"
        IdentityStore(db_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                "run-that-does-not-exist",
            ],
        )

        with patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate:
            mock_validate.side_effect = PipelineStartupError("bad config")
            with pytest.raises(SystemExit) as exc_info:
                main()

        assert exc_info.value.code != 0
        assert "bad config" in capsys.readouterr().err

    def test_startup_failure_recording_propagates_unexpected_errors(self, tmp_path):
        """bug-001: only the two expected conditions are swallowed. An
        unexpected failure (a corrupted store, a signature drift) must surface
        rather than silently stop recording the AC-003 classification."""
        store = IdentityStore(tmp_path / "identity.db")

        with patch.object(
            store, "transition_run", side_effect=sqlite3.OperationalError("disk I/O error")
        ):
            with pytest.raises(sqlite3.OperationalError):
                _record_startup_failure(store, "run-1", PipelineStartupError("boom"))


# ---------------------------------------------------------------------------
# incidents command (REQ-SERVER-028): headless listing of the incident store
# ---------------------------------------------------------------------------


def _seed_incident_db(tmp_path: Path) -> Path:
    from artalized_pipeline.state import SQLiteStateStore

    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path)
    store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason="exit 2",
        node_id="build",
        node_type="script",
    )
    resolved = store.record_incident(
        run_id="run-2",
        pipeline_id="pipe-2",
        failure_reason="schema invalid",
        node_id="check",
        node_type="agent",
        suggested_fix="regenerate the contract",
    )
    store.resolve_incident(resolved["id"])
    return db_path


def test_incidents_lists_all_with_resolved_state(tmp_path, monkeypatch, capsys):
    db_path = _seed_incident_db(tmp_path)
    monkeypatch.setattr("sys.argv", ["artalized-engine", "incidents", "--db", str(db_path)])
    main()
    output = capsys.readouterr().out
    assert "2 incident(s):" in output
    assert "open" in output
    assert "resolved" in output
    assert "exit 2" in output
    assert "x1" in output
    assert "suggested fix: regenerate the contract" in output


def test_incidents_json_format_and_filters(tmp_path, monkeypatch, capsys):
    db_path = _seed_incident_db(tmp_path)
    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized-engine",
            "incidents",
            "--db",
            str(db_path),
            "--run-id",
            "run-1",
            "--format",
            "json",
        ],
    )
    main()
    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    assert payload[0]["run_id"] == "run-1"
    assert payload[0]["resolved"] == 0

    monkeypatch.setattr(
        "sys.argv",
        [
            "artalized-engine",
            "incidents",
            "--db",
            str(db_path),
            "--resolved",
            "--format",
            "json",
        ],
    )
    main()
    payload = json.loads(capsys.readouterr().out)
    assert [i["run_id"] for i in payload] == ["run-2"]


def test_incidents_empty_store_prints_message(tmp_path, monkeypatch, capsys):
    from artalized_pipeline.state import SQLiteStateStore

    db_path = tmp_path / "state.db"
    SQLiteStateStore(db_path)
    monkeypatch.setattr("sys.argv", ["artalized-engine", "incidents", "--db", str(db_path)])
    main()
    assert "No incidents recorded." in capsys.readouterr().out


def test_incidents_missing_db_exits_non_zero(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        "sys.argv",
        ["artalized-engine", "incidents", "--db", str(tmp_path / "missing.db")],
    )
    with pytest.raises(SystemExit) as excinfo:
        main()
    assert excinfo.value.code == 1
    assert "state database not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Third-party pack origins: install-packs fetches, verifies, and installs a
# pack that exists nowhere under the platform's own packs/ directory.
# ---------------------------------------------------------------------------


def _install_packs_argv(
    workspace: Path, artalized_root: Path, packs: str | None = None
) -> list[str]:
    argv = [
        "artalized",
        "install-packs",
        str(workspace),
        "--artalized-root",
        str(artalized_root),
    ]
    if packs is not None:
        argv += ["--packs", packs]
    return argv


def _publish_pack_tarball(
    tmp_path: Path,
    pack_name: str,
    supported_version: str = ">=0.1.0",
    version: str = "1.0.0",
    body: str = "name: sample\n",
) -> tuple[str, str]:
    """Publish a pack as a tarball on local file hosting; return (url, sha256).

    Publishing the same name twice replaces the artifact, which is exactly what
    an author moving a release does. `version` and `body` vary independently so
    a case can move the version without moving the bytes, or the bytes without
    moving the version.
    """
    import shutil as _shutil

    pack_dir = tmp_path / "authored" / pack_name
    _shutil.rmtree(pack_dir, ignore_errors=True)
    pack_dir = make_pack_dir(tmp_path / "authored", pack_name, supported_version, version)
    (pack_dir / "pipelines" / "sample.yaml").write_text(body)
    archive = tmp_path / "published" / f"{pack_name}-{version}-{len(body)}.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    digest = make_pack_tarball(pack_dir, archive)
    return archive.as_uri(), digest


def _origin_entry(tmp_path: Path, pack_name: str) -> dict:
    """Publish `pack_name` locally and return the declaration entry naming it."""
    url, digest = _publish_pack_tarball(tmp_path, pack_name)
    return {"name": pack_name, "origin": url, "sha256": digest}


def _snapshot(directory: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(directory)): path.read_bytes()
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


def test_install_packs_installs_pack_from_artifact_origin(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url, digest = _publish_pack_tarball(tmp_path, "branch-ops")
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "branch-ops", "origin": url, "sha256": digest}]},
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    main()

    captured = capsys.readouterr()
    assert "branch-ops" in captured.out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["name"] == "branch-ops"
    assert (installed / "pipelines" / "sample.yaml").is_file()
    # The pack exists nowhere in the platform's own pack source.
    assert not (artalized_root / "packs" / "branch-ops").exists()


def test_install_packs_installs_pack_from_git_origin(
    local_git_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    repo, commit = make_git_pack_repo(tmp_path / "authored", "branch-ops")
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "branch-ops", "git": str(repo), "ref": commit}]},
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    main()

    captured = capsys.readouterr()
    assert "branch-ops" in captured.out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["name"] == "branch-ops"


def test_install_packs_installs_only_the_origin_bearing_declaration(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-031 AC-001: a mixed declaration installs the origin entry only.

    The bare name is a first-party pack and resolves from the platform, so it is
    not installed and not an error -- the mixed declaration stays valid.
    """
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url, digest = _publish_pack_tarball(tmp_path, "branch-ops")
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                "alpha",
                {"name": "branch-ops", "origin": url, "sha256": digest},
            ]
        },
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    main()

    captured = capsys.readouterr()
    assert "branch-ops" in captured.out
    packs = workspace / ".artalized" / "packs-fetched"
    assert not (packs / "alpha").exists()
    assert (packs / "branch-ops" / "manifest.json").is_file()


def test_install_packs_refuses_digest_mismatch_before_unpacking(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    alpha = _origin_entry(tmp_path, "alpha")
    url, actual_digest = _publish_pack_tarball(tmp_path, "branch-ops")
    declared_digest = "e" * 64

    _write_deps(workspace / ".artalized", {"packs": [alpha]})
    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "alpha"))
    main()
    capsys.readouterr()
    before = _snapshot(workspace / ".artalized" / "packs-fetched" / "alpha")

    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                alpha,
                {"name": "branch-ops", "origin": url, "sha256": declared_digest},
            ]
        },
    )
    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    message = capsys.readouterr().err
    assert "branch-ops" in message
    assert url in message
    assert declared_digest in message
    assert actual_digest in message
    assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()
    assert _snapshot(workspace / ".artalized" / "packs-fetched" / "alpha") == before


def test_install_packs_unreachable_origin_leaves_installed_packs_untouched(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True)
    alpha = _origin_entry(tmp_path, "alpha")

    _write_deps(workspace / ".artalized", {"packs": [alpha]})
    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "alpha"))
    main()
    capsys.readouterr()
    before = _snapshot(workspace / ".artalized" / "packs-fetched" / "alpha")

    unreachable = (tmp_path / "nowhere" / "branch-ops.tar.gz").as_uri()
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                alpha,
                {"name": "branch-ops", "origin": unreachable, "sha256": "f" * 64},
            ]
        },
    )
    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    message = capsys.readouterr().err
    assert "branch-ops" in message
    assert unreachable in message
    assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()
    assert _snapshot(workspace / ".artalized" / "packs-fetched" / "alpha") == before


def test_install_packs_refuses_incompatible_platform_version(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url, digest = _publish_pack_tarball(tmp_path, "branch-ops", supported_version=">=9.0.0")
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "branch-ops", "origin": url, "sha256": digest}]},
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root))

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    message = capsys.readouterr().err
    assert "branch-ops" in message
    assert ">=9.0.0" in message
    assert ARTALIZED_VERSION in message
    assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()


def test_install_packs_explicit_packs_flag_uses_declared_origin(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url, digest = _publish_pack_tarball(tmp_path, "branch-ops")
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "branch-ops", "origin": url, "sha256": digest}]},
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "branch-ops"))

    main()

    assert "branch-ops" in capsys.readouterr().out
    assert (workspace / ".artalized" / "packs-fetched" / "branch-ops" / "manifest.json").is_file()


# ---------------------------------------------------------------------------
# Declared revisions: install-packs tells an upgrade from an already-satisfied
# dependency, and reports a moved declaration instead of "nothing to do".
# ---------------------------------------------------------------------------


def _setup_declared_pack(
    tmp_path: Path, version: str = "1.0.0", body: str = "name: sample\n"
) -> tuple[Path, Path]:
    """Return (workspace, artalized_root) with `branch-ops` declared at `version`."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir(exist_ok=True)
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    _declare_pack(tmp_path, workspace, version=version, body=body)
    return workspace, artalized_root


def _declare_pack(
    tmp_path: Path,
    workspace: Path,
    version: str = "1.0.0",
    body: str = "name: sample\n",
) -> None:
    """Point the workspace declaration at a freshly published `branch-ops`."""
    url, digest = _publish_pack_tarball(tmp_path, "branch-ops", version=version, body=body)
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "branch-ops", "origin": url, "sha256": digest}]},
    )


def _run_install(monkeypatch, workspace: Path, artalized_root: Path, packs=None) -> None:
    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, packs))
    main()


def _recorded(workspace: Path) -> dict:
    return json.loads((workspace / ".artalized" / "pack-installs.json").read_text())["packs"]


def test_install_packs_records_the_revision_it_installed(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _setup_declared_pack(tmp_path)

    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()

    record = _recorded(workspace)["branch-ops"]
    assert record["version"] == "1.0.0"
    assert record["source"].startswith("sha256:")


def test_install_packs_reports_a_declaration_that_moved_ahead(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """The no---packs pass names the upgrade rather than reporting nothing to do."""
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _declare_pack(tmp_path, workspace, version="1.2.0", body="name: sample2\n")

    _run_install(monkeypatch, workspace, artalized_root)

    out = capsys.readouterr().out
    assert "nothing to do" not in out
    assert "upgrade available 1.0.0 -> 1.2.0" in out
    assert "--packs branch-ops" in out
    # Reported, never applied: the workspace still holds the old revision.
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.0.0"


def test_install_packs_applies_the_upgrade_when_the_pack_is_named(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _declare_pack(tmp_path, workspace, version="1.2.0", body="name: sample2\n")

    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    assert "upgraded 1.0.0 -> 1.2.0" in capsys.readouterr().out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.2.0"
    assert _recorded(workspace)["branch-ops"]["version"] == "1.2.0"


def test_install_packs_reports_a_declaration_that_moved_behind_as_a_downgrade(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _setup_declared_pack(tmp_path, version="2.0.0")
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _declare_pack(tmp_path, workspace, version="1.5.0", body="name: rolled-back\n")

    _run_install(monkeypatch, workspace, artalized_root)

    out = capsys.readouterr().out
    assert "downgrade declared 2.0.0 -> 1.5.0" in out
    assert "upgrade available" not in out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "2.0.0"


def test_install_packs_applies_the_downgrade_when_the_pack_is_named(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _setup_declared_pack(tmp_path, version="2.0.0")
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _declare_pack(tmp_path, workspace, version="1.5.0", body="name: rolled-back\n")

    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    assert "downgraded 2.0.0 -> 1.5.0" in capsys.readouterr().out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.5.0"


def test_install_packs_reinstalls_a_changed_digest_at_an_unchanged_version(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """A self-asserted version must never suppress an install of changed bytes."""
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _declare_pack(tmp_path, workspace, version="1.0.0", body="name: different\n")

    _run_install(monkeypatch, workspace, artalized_root)
    reported = capsys.readouterr().out
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    assert "revision changed at 1.0.0" in reported
    assert "reinstalled at 1.0.0" in capsys.readouterr().out
    sample = workspace / ".artalized" / "packs-fetched" / "branch-ops" / "pipelines" / "sample.yaml"
    assert sample.read_text() == "name: different\n"


def test_install_packs_does_not_reinstall_an_unchanged_digest(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """Naming a pack already at the declared bytes reinstalls nothing."""
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    before = _snapshot(installed)

    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    out = capsys.readouterr().out
    assert "already installed at the declared revision (1.0.0)" in out
    assert _snapshot(installed) == before


def test_install_packs_reports_a_satisfied_declaration_as_nothing_to_do(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()

    _run_install(monkeypatch, workspace, artalized_root)

    assert "nothing to do" in capsys.readouterr().out


def test_install_packs_named_does_not_report_unrequested_satisfied_packs(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """`--packs a` reports only `a`'s satisfied status, not every declared pack.

    Regression coverage for REQ-SECURITY-005 bug-004: satisfied reporting used
    to be derived from the full classification of every declared pack, so
    naming one pack still printed an "already installed" line for every other
    satisfied one too.
    """
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir(exist_ok=True)
    _make_workspace_with_artalized(workspace)
    _make_pack(artalized_root, "alpha")
    url_a, digest_a = _publish_pack_tarball(tmp_path, "a")
    url_b, digest_b = _publish_pack_tarball(tmp_path, "b")
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                {"name": "a", "origin": url_a, "sha256": digest_a},
                {"name": "b", "origin": url_b, "sha256": digest_b},
            ]
        },
    )
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()

    _run_install(monkeypatch, workspace, artalized_root, "a")

    out = capsys.readouterr().out
    assert "a: already installed at the declared revision" in out
    assert "b: already installed at the declared revision" not in out


def test_install_packs_reports_an_unrecorded_installed_pack(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """A workspace installed before revisions were recorded says so, not "nothing to do"."""
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    (workspace / ".artalized" / "pack-installs.json").unlink()

    _run_install(monkeypatch, workspace, artalized_root)

    out = capsys.readouterr().out
    assert "installed revision not recorded (installed 1.0.0)" in out
    assert "nothing to do" not in out


def test_install_packs_report_survives_an_unreachable_moved_origin(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """A status pass must not fail because an upgrade's origin is down right now."""
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                {
                    "name": "branch-ops",
                    "origin": (tmp_path / "published" / "gone.tar.gz").as_uri(),
                    "sha256": "a" * 64,
                }
            ]
        },
    )

    _run_install(monkeypatch, workspace, artalized_root)

    captured = capsys.readouterr()
    assert "could not read the declared revision of 'branch-ops'" in captured.err
    assert "revision changed at unknown version (version could not be compared)" in captured.out
    assert "same version, different bytes" not in captured.out
    # The workspace is untouched and the command did not fail.
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.0.0"


def test_install_packs_reports_reinstalled_when_the_prior_version_is_unparseable(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """A hand-edited/legacy installed manifest with an unparseable version must
    not be misreported as an upgrade or downgrade when the pack is reinstalled.
    """
    workspace, artalized_root = _setup_declared_pack(tmp_path)
    _run_install(monkeypatch, workspace, artalized_root)
    capsys.readouterr()
    installed_manifest = workspace / ".artalized" / "packs-fetched" / "branch-ops" / "manifest.json"
    manifest = json.loads(installed_manifest.read_text())
    manifest["version"] = "not-a-version"
    installed_manifest.write_text(json.dumps(manifest))
    _declare_pack(tmp_path, workspace, version="1.2.0", body="name: sample2\n")

    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    out = capsys.readouterr().out
    assert "reinstalled at 1.2.0 (prior revision could not be compared)" in out
    assert "upgraded" not in out
    assert "downgraded" not in out
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.2.0"


# ---------------------------------------------------------------------------
# Update safety: a breaking contract change is refused unless opted into
# ---------------------------------------------------------------------------


def _publish_contract_pack(
    tmp_path: Path,
    workspace: Path,
    pack_name: str,
    version: str,
    contracts: dict[str, dict],
) -> None:
    """Publish `pack_name` shipping the given node contracts, and declare it.

    Publishing the same name again replaces the artifact and re-points the
    declaration at it, which is what an author releasing a new revision does.
    Existing declarations for other packs are preserved so a case can show that
    an opt-in scoped to one pack leaves another alone.
    """
    import hashlib as _hashlib
    import shutil as _shutil

    authored = tmp_path / "authored-contract" / pack_name
    _shutil.rmtree(authored, ignore_errors=True)
    (authored / "contracts").mkdir(parents=True)
    (authored / "manifest.json").write_text(
        json.dumps(
            {
                "name": pack_name,
                "version": version,
                "supported_artalized_version": ">=0.1.0",
            }
        )
    )
    for node, contract in contracts.items():
        (authored / "contracts" / f"{node}.json").write_text(json.dumps(contract))

    archive = tmp_path / "published" / f"{pack_name}-contract-{version}.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    digest = make_pack_tarball(authored, archive)

    deps_path = workspace / ".artalized" / "dependencies.json"
    existing = json.loads(deps_path.read_text())["packs"] if deps_path.exists() else []
    entry = {"name": pack_name, "origin": archive.as_uri(), "sha256": digest}
    required = [item for item in existing if item.get("name") != pack_name]
    required.append(entry)
    _write_deps(workspace / ".artalized", {"packs": required})
    assert digest == _hashlib.sha256(archive.read_bytes()).hexdigest()


def _contract(output: dict, declared_input: str = "text") -> dict:
    return {"name": "review", "input": declared_input, "output": output}


def _update_safety_workspace(tmp_path: Path) -> tuple[Path, Path]:
    """Return (workspace, artalized_root) with no pack installed yet."""
    artalized_root = tmp_path / "repo"
    workspace = tmp_path / "ws"
    workspace.mkdir(exist_ok=True)
    _make_workspace_with_artalized(workspace)
    (artalized_root / "packs").mkdir(parents=True, exist_ok=True)
    return workspace, artalized_root


def test_install_packs_refuses_a_breaking_update(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    _publish_contract_pack(
        tmp_path,
        workspace,
        "branch-ops",
        "1.0.0",
        {"review": _contract({"score": {"type": "number"}})},
    )
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")
    capsys.readouterr()
    _publish_contract_pack(tmp_path, workspace, "branch-ops", "2.0.0", {"review": _contract({})})
    # Snapshotted after the re-declaration, so the comparison isolates what the
    # refused install changed rather than what pointing the declaration did.
    before = _snapshot(workspace / ".artalized")

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "branch-ops"))
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert "output_field_removed" in err
    assert "review" in err
    assert "--allow-breaking-update" in err
    # AC-003: nothing was written, so every byte under .artalized/ is unchanged.
    assert _snapshot(workspace / ".artalized") == before


def test_install_packs_applies_a_breaking_update_with_the_opt_in(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    _publish_contract_pack(
        tmp_path,
        workspace,
        "branch-ops",
        "1.0.0",
        {"review": _contract({"score": {"type": "number"}})},
    )
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")
    capsys.readouterr()
    _publish_contract_pack(tmp_path, workspace, "branch-ops", "2.0.0", {"review": _contract({})})

    monkeypatch.setattr(
        "sys.argv",
        _install_packs_argv(workspace, artalized_root, "branch-ops") + ["--allow-breaking-update"],
    )
    main()

    captured = capsys.readouterr()
    assert "upgraded 1.0.0 -> 2.0.0" in captured.out
    # AC-005: the opted-in path reports the same summary the refusal carries.
    assert "review: output_field_removed" in captured.err
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "2.0.0"
    assert _recorded(workspace)["branch-ops"]["version"] == "2.0.0"


def test_the_opt_in_does_not_reach_a_pack_the_invocation_did_not_name(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    # Distinct node names: two packs shipping the same workspace-global contract
    # filename is a different refusal entirely, and would mask this one.
    for pack in ("branch-ops", "review-ops"):
        _publish_contract_pack(
            tmp_path,
            workspace,
            pack,
            "1.0.0",
            {f"{pack}-review": _contract({"score": {"type": "number"}})},
        )
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops,review-ops")
    capsys.readouterr()
    for pack in ("branch-ops", "review-ops"):
        _publish_contract_pack(
            tmp_path, workspace, pack, "2.0.0", {f"{pack}-review": _contract({})}
        )

    monkeypatch.setattr(
        "sys.argv",
        _install_packs_argv(workspace, artalized_root, "branch-ops") + ["--allow-breaking-update"],
    )
    main()
    capsys.readouterr()

    packs_dir = workspace / ".artalized" / "packs-fetched"
    assert (
        json.loads((packs_dir / "branch-ops" / "manifest.json").read_text())["version"] == "2.0.0"
    )
    # The pack the invocation never named kept its guard and its old revision.
    assert (
        json.loads((packs_dir / "review-ops" / "manifest.json").read_text())["version"] == "1.0.0"
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "review-ops"))
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    assert "output_field_removed" in capsys.readouterr().err


def test_install_packs_applies_a_compatible_update_with_no_opt_in(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    _publish_contract_pack(
        tmp_path,
        workspace,
        "branch-ops",
        "1.0.0",
        {"review": _contract({"score": {"type": "number"}})},
    )
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")
    capsys.readouterr()
    _publish_contract_pack(
        tmp_path,
        workspace,
        "branch-ops",
        "1.1.0",
        {
            "review": _contract(
                {
                    "score": {"type": "number"},
                    "note": {"type": "string", "required": False},
                }
            )
        },
    )

    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")

    captured = capsys.readouterr()
    assert "upgraded 1.0.0 -> 1.1.0" in captured.out
    assert "contract-breaking" not in captured.err
    installed = workspace / ".artalized" / "packs-fetched" / "branch-ops"
    assert json.loads((installed / "manifest.json").read_text())["version"] == "1.1.0"


def test_a_platform_incompatible_pack_is_still_refused_at_the_earlier_gate(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """AC-006: the platform gate is independent of the contract diff."""
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    _publish_contract_pack(
        tmp_path,
        workspace,
        "branch-ops",
        "1.0.0",
        {"review": _contract({"score": {"type": "number"}})},
    )
    _run_install(monkeypatch, workspace, artalized_root, "branch-ops")
    capsys.readouterr()

    authored = tmp_path / "authored-contract" / "branch-ops"
    (authored / "manifest.json").write_text(
        json.dumps(
            {
                "name": "branch-ops",
                "version": "2.0.0",
                "supported_artalized_version": ">=9.0.0",
            }
        )
    )
    (authored / "contracts" / "review.json").write_text(json.dumps(_contract({})))
    archive = tmp_path / "published" / "branch-ops-incompatible.tar.gz"
    digest = make_pack_tarball(authored, archive)
    _write_deps(
        workspace / ".artalized",
        {
            "packs": [
                {
                    "name": "branch-ops",
                    "origin": archive.as_uri(),
                    "sha256": digest,
                }
            ]
        },
    )

    monkeypatch.setattr(
        "sys.argv",
        _install_packs_argv(workspace, artalized_root, "branch-ops") + ["--allow-breaking-update"],
    )
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert "supports Artalized >=9.0.0" in err
    assert "output_field_removed" not in err


def test_an_out_of_range_pack_is_refused_naming_the_range_and_the_running_version(
    local_artifact_origins, tmp_path, monkeypatch, capsys
):
    """REQ-PLATFORM-056 AC-004: the engine install-packs path refuses a pack whose declared
    range excludes the running platform, names both, and writes nothing into the workspace."""
    workspace, artalized_root = _update_safety_workspace(tmp_path)
    pack_dir = make_pack_dir(tmp_path / "authored", "future-pack", ">=999.0.0, <1000.0.0", "1.0.0")
    archive = tmp_path / "published" / "future-pack.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    digest = make_pack_tarball(pack_dir, archive)
    _write_deps(
        workspace / ".artalized",
        {"packs": [{"name": "future-pack", "origin": archive.as_uri(), "sha256": digest}]},
    )

    monkeypatch.setattr("sys.argv", _install_packs_argv(workspace, artalized_root, "future-pack"))
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert ">=999.0.0, <1000.0.0" in err
    assert f"running {ARTALIZED_VERSION}" in err
    assert not (workspace / ".artalized" / "packs-fetched" / "future-pack").exists()


# --- --version (REQ-PLATFORM-041 AC-004: reports version + public API major) ---------


def test_version_flag_reports_the_distribution_version(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["artalized-engine", "--version"])
    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 0
    output = capsys.readouterr().out
    assert "artalized-engine" in output
    assert ARTALIZED_VERSION in output
