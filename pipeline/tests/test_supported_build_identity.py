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

"""REQ-PLATFORM-075 AC 2: a pack declares the build range it supports.

A first-party pack's generated pipelines record the build identity of the tool
that projected them. A project that deployed that tool at another build of the
same line must still run the pack, so the pack's manifest declares a
``supported_build_identity`` range and the engine checks the project's deployed
manifest against it instead of demanding equality (run 01a1f5f8: generated
``v0.28.2-84890a6``, deployed ``v0.28.2-2d962a3``, range ``>=0.28.0, <0.29.0``).
"""

import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.deploy import (
    ManifestCompatibilityError,
    SupportedBuildIdentity,
    deploy_pack_from_source,
    list_packs,
    parse_supported_build_identity,
    version_satisfies_range,
)
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.models import BACKPORT_CONTRACT_INPUTS, BACKPORT_CONTRACT_OUTPUTS
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR

_REPO_ROOT = Path(__file__).resolve().parents[2]
_MANIFEST = ".acme/fragments/demo.workflow/manifest.json"
_PACK = "demo-pack"
_PIPELINE_ID = "demo-pipeline"
_GENERATED_BUILD = "v0.28.2-84890a6"
_RANGE = ">=0.28.0, <0.29.0"
_REMEDY = "Redeploy acme in this project at a build inside the declared range."


@pytest.fixture
def platform_pack_source(tmp_path: Path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_source


def _deploy_manifest(workspace: Path, version: str | None) -> None:
    manifest_path = workspace / _MANIFEST
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    document = {"build_identity": {"version": version}} if version else {}
    manifest_path.write_text(json.dumps(document))


def _write_backport_handler(workspace: Path) -> None:
    handler_dir = workspace / ".artalized" / "pipelines"
    handler_dir.mkdir(parents=True, exist_ok=True)
    (handler_dir / "backport-handler.yaml").write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "backport-handler",
                    "inputs": {
                        name: {"type": "text", "label": name, "source": "external"}
                        for name in BACKPORT_CONTRACT_INPUTS
                    },
                    "outputs": {
                        name: {"type": "string", "value": "${nodes.handle.output}"}
                        for name in BACKPORT_CONTRACT_OUTPUTS
                    },
                    "nodes": {
                        "begin": {"type": "start", "run_lane": "main"},
                        "handle": {
                            "type": "script",
                            "script": "echo handled",
                            "input": {"upstream_output": "${nodes.begin.output}"},
                        },
                    },
                }
            }
        )
    )


def _pack_pipeline(
    workspace: Path, pack_source: Path, declaration: object | None, *, remedy: bool = True
) -> Path:
    """A pack pipeline in the platform pack source, recording the generated build."""
    pack_dir = pack_source / _PACK
    (pack_dir / "pipelines").mkdir(parents=True, exist_ok=True)
    manifest: dict = {"name": _PACK}
    if declaration == "valid":
        manifest["supported_build_identity"] = {"range": _RANGE}
        if remedy:
            manifest["supported_build_identity"]["remedy"] = _REMEDY
    elif declaration is not None:
        manifest["supported_build_identity"] = declaration
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))
    _write_backport_handler(workspace)
    h.write_model_mapping(workspace)
    document = h.minimal_pipeline(
        {"only": {"type": "script", "script": "echo hi"}},
        provenance={
            "generator": "some-generator",
            "sources": ["sources/a"],
            "backport_handler": "backport-handler",
            "manifest": _MANIFEST,
            "build_identity": _GENERATED_BUILD,
        },
    )
    document["pipeline"]["id"] = _PIPELINE_ID
    path = pack_dir / "pipelines" / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(document))
    return path


def _refusal(workspace: Path, path: Path) -> str:
    with pytest.raises(PipelineStartupError) as refusal:
        validate_pipeline_startup(workspace, path)
    return str(refusal.value)


class TestEngineChecksTheDeclaredBuildRange:
    def test_a_different_build_of_the_same_line_starts(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        _deploy_manifest(tmp_path, "v0.28.2-2d962a3")
        path = _pack_pipeline(tmp_path, platform_pack_source, "valid")

        config = validate_pipeline_startup(tmp_path, path)

        assert config.provenance.build_identity == _GENERATED_BUILD

    def test_a_build_outside_the_range_is_refused_with_the_pack_remedy(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        _deploy_manifest(tmp_path, "v0.29.0-abcdef0")
        path = _pack_pipeline(tmp_path, platform_pack_source, "valid")

        message = _refusal(tmp_path, path)

        assert _RANGE in message
        assert "v0.29.0-abcdef0" in message
        assert _MANIFEST in message
        assert _REMEDY in message
        assert "regenerate" not in message.lower()

    @pytest.mark.parametrize("deployed", [None, ""])
    def test_a_missing_deployed_identity_names_the_range_and_none(
        self, tmp_path: Path, platform_pack_source: Path, deployed: str | None
    ) -> None:
        if deployed is not None:
            _deploy_manifest(tmp_path, deployed)
        path = _pack_pipeline(tmp_path, platform_pack_source, "valid")

        message = _refusal(tmp_path, path)

        assert _RANGE in message
        assert "none" in message
        assert "regenerate" not in message.lower()

    def test_an_undeclared_remedy_falls_back_to_the_generic_one(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        _deploy_manifest(tmp_path, "v0.29.0-abcdef0")
        path = _pack_pipeline(tmp_path, platform_pack_source, "valid", remedy=False)

        message = _refusal(tmp_path, path)

        assert f"redeploy the tool that writes {_MANIFEST} at a build inside {_RANGE}" in message
        assert "regenerate" not in message.lower()

    def test_a_pack_without_a_range_keeps_the_exact_identity_check(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        _deploy_manifest(tmp_path, "v0.28.2-2d962a3")
        path = _pack_pipeline(tmp_path, platform_pack_source, None)

        message = _refusal(tmp_path, path)

        assert "differs from the deployed manifest's build identity" in message

    @pytest.mark.parametrize(
        "declaration",
        ["not an object", {"remedy": "x"}, {"range": "latest"}, {"range": ">=0.1.0", "remedy": 5}],
    )
    def test_a_malformed_declaration_refuses_startup_naming_pack_and_field(
        self, tmp_path: Path, platform_pack_source: Path, declaration: object
    ) -> None:
        _deploy_manifest(tmp_path, "v0.28.2-84890a6")
        path = _pack_pipeline(tmp_path, platform_pack_source, declaration)

        message = _refusal(tmp_path, path)

        assert _PACK in message
        assert "supported_build_identity" in message


class TestVersionSatisfiesRange:
    @pytest.mark.parametrize(
        ("version", "expected"),
        [
            ("v0.28.2-84890a6", True),
            ("0.28.0", True),
            ("v0.28.99+build.3", True),
            ("v0.29.0-aaaaaaa", False),
            ("v0.27.9", False),
        ],
    )
    def test_compares_only_the_release_part(self, version: str, expected: bool) -> None:
        assert version_satisfies_range(_RANGE, version) is expected

    def test_an_unparseable_version_raises(self) -> None:
        with pytest.raises(ManifestCompatibilityError):
            version_satisfies_range(_RANGE, "main")

    def test_an_empty_range_names_the_requested_field(self) -> None:
        with pytest.raises(ManifestCompatibilityError, match="supported_build_identity.range"):
            version_satisfies_range(" , ", "v0.28.0", "supported_build_identity.range")


class TestParseSupportedBuildIdentity:
    def test_absent_is_none(self) -> None:
        assert parse_supported_build_identity({"name": "p"}, "p") is None

    def test_reads_range_and_remedy(self) -> None:
        manifest = {"supported_build_identity": {"range": f" {_RANGE} ", "remedy": _REMEDY}}

        assert parse_supported_build_identity(manifest, "p") == SupportedBuildIdentity(
            range=_RANGE, remedy=_REMEDY
        )

    def test_remedy_is_optional(self) -> None:
        manifest = {"supported_build_identity": {"range": ">=1.0.0"}}

        assert parse_supported_build_identity(manifest, "p").remedy is None

    @pytest.mark.parametrize(
        "declared",
        [
            None,
            [],
            "range",
            {},
            {"range": ""},
            {"range": 3},
            {"range": "x.y"},
            {"range": ">=1", "remedy": 1},
        ],
    )
    def test_malformed_values_fail_closed(self, declared: object) -> None:
        with pytest.raises(ManifestCompatibilityError, match="supported_build_identity"):
            parse_supported_build_identity({"supported_build_identity": declared}, "p")


class TestInstallRefusesAMalformedDeclaration:
    def test_install_fails_fast(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "src" / _PACK
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps({"name": _PACK, "supported_build_identity": {"range": "latest"}})
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(ManifestCompatibilityError, match="supported_build_identity"):
            deploy_pack_from_source(pack_dir, _PACK, workspace)


class TestFirstPartyManifests:
    def test_every_first_party_manifest_declaration_parses(self) -> None:
        for name in list_packs(_REPO_ROOT):
            manifest = json.loads((_REPO_ROOT / "packs" / name / "manifest.json").read_text())

            parse_supported_build_identity(manifest, name)
