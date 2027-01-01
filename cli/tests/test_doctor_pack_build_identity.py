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

"""REQ-CLI-033: ``artalized doctor`` checks a pack's declared build range against the deployed build."""

import json
from pathlib import Path

import pytest
import yaml

from artalized_cli.commands import doctor
from artalized_cli.commands.doctor import _check_pack_build_identity, _check_pack_requires
from artalized_pipeline.generated_packs import GenerationError

PACK = "demo-pack"
PIPELINE = "demo-pipeline"
MANIFEST = ".acme/fragments/demo.workflow/manifest.json"
RANGE = ">=0.28.0, <0.29.0"
REMEDY = "Redeploy acme in this project at a build inside the declared range."
GENERATED_BUILD = "v0.28.2-0ab609d"
SOURCE_COMMIT = "0ab609d1f2e3c4b5a69788796a5b4c3d2e1f0a9b"


@pytest.fixture
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    root = tmp_path / "workspace"
    (root / ".artalized").mkdir(parents=True)
    return root


def _write_pack(
    workspace: Path, *, declare_range: bool = True, provenance: dict | None = None
) -> None:
    pack_dir = workspace / ".artalized" / "packs" / PACK
    (pack_dir / "pipelines").mkdir(parents=True)
    manifest: dict = {"name": PACK}
    if declare_range:
        manifest["supported_build_identity"] = {"range": RANGE, "remedy": REMEDY}
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))
    pipeline: dict = {
        "id": PIPELINE,
        "nodes": {"begin": {"type": "start", "run_lane": "main"}},
    }
    if provenance is None:
        provenance = {
            "generator": "some-generator",
            "sources": ["sources/a"],
            "backport_handler": "backport-handler",
            "manifest": MANIFEST,
            "build_identity": GENERATED_BUILD,
        }
    if provenance:
        pipeline["provenance"] = provenance
    (pack_dir / "pipelines" / f"{PIPELINE}.yaml").write_text(yaml.dump({"pipeline": pipeline}))


def _deploy(workspace: Path, version: str, source_commit: str = SOURCE_COMMIT) -> None:
    path = workspace / MANIFEST
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"build_identity": {"version": version, "source_commit": source_commit}})
    )


def test_in_range_matching_deployment_passes(workspace: Path) -> None:
    _write_pack(workspace)
    _deploy(workspace, "v0.28.2-dev-0ab609d")

    (result,) = _check_pack_build_identity(workspace)

    assert result.name == "pack-build-identity"
    assert result.passed
    for expected in (PACK, RANGE, "v0.28.2-dev-0ab609d"):
        assert expected in result.detail


def test_out_of_range_build_fails_with_the_engine_text(workspace: Path) -> None:
    _write_pack(workspace)
    _deploy(workspace, "v0.30.0-dev-0ab609d")

    (result,) = _check_pack_build_identity(workspace)

    assert not result.passed
    assert "is outside the build range" in result.detail
    assert "v0.30.0-dev-0ab609d" in result.detail
    assert REMEDY in result.detail


def test_in_range_build_at_another_commit_fails_naming_both_commits(workspace: Path) -> None:
    _write_pack(workspace)
    _deploy(
        workspace, "v0.28.3-dev-ffffff0", source_commit="ffffff0aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    )

    (result,) = _check_pack_build_identity(workspace)

    assert not result.passed
    assert "0ab609d" in result.detail
    assert "ffffff0aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" in result.detail


def test_missing_deployed_manifest_fails(workspace: Path) -> None:
    _write_pack(workspace)

    (result,) = _check_pack_build_identity(workspace)

    assert not result.passed
    assert "manifest missing or unreadable" in result.detail
    assert REMEDY in result.detail


def test_workspace_without_a_declaring_pack_prints_no_line(workspace: Path) -> None:
    _write_pack(workspace, declare_range=False)
    _deploy(workspace, "v0.28.2-dev-0ab609d")

    assert _check_pack_build_identity(workspace) == []


def test_declaring_pack_without_a_provenance_manifest_prints_no_line(workspace: Path) -> None:
    _write_pack(workspace, provenance={})

    assert _check_pack_build_identity(workspace) == []


def test_a_refused_generation_fails_once_and_the_other_packs_are_still_checked(
    workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_pack(workspace)
    _deploy(workspace, "v0.32.0")
    resolved = doctor.resolve_pack_root
    names = doctor.list_pack_names(workspace)

    def refuse_generated(root: Path, pack: str) -> Path | None:
        if pack == "generated":
            raise GenerationError("generated", "extension", "authoring module 9.9 is not supported")
        return resolved(root, pack)

    monkeypatch.setattr(doctor, "list_pack_names", lambda _root: ["generated", *names])
    monkeypatch.setattr(doctor, "resolve_pack_root", refuse_generated)

    refused, *others = _check_pack_build_identity(workspace)

    assert not refused.passed and "authoring module 9.9 is not supported" in refused.detail
    assert others and not any("generated'" in result.detail for result in others)
    assert not any("generated'" in result.detail for result in _check_pack_requires(workspace))
