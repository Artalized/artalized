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

"""REQ-EXTENSION-054 AC-003: the engine refuses a stale manifest build identity.

A pipeline whose provenance records a manifest and its build identity only
starts while the deployed manifest carries the same identity; the refusal names
both identities. A pipeline that records none is unaffected.
"""

import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.models import BACKPORT_CONTRACT_INPUTS, BACKPORT_CONTRACT_OUTPUTS
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR

_MANIFEST = ".acme/fragments/demo.workflow/manifest.json"


@pytest.fixture(autouse=True)
def _empty_platform(tmp_path: Path, monkeypatch) -> None:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))


def _deploy_manifest(workspace: Path, version: str | None) -> None:
    manifest_path = workspace / _MANIFEST
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    document = {"build_identity": {"version": version}} if version else {}
    manifest_path.write_text(json.dumps(document))


def _write_pipeline(workspace: Path, **identity: str) -> Path:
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
    h.write_model_mapping(workspace)
    provenance = {
        "generator": "some-generator",
        "sources": ["sources/a"],
        "backport_handler": "backport-handler",
        **identity,
    }
    document = h.minimal_pipeline(
        {"only": {"type": "script", "script": "echo hi"}}, provenance=provenance
    )
    return h.write_pipeline(workspace, document)


class TestBuildIdentityGate:
    def test_a_matching_identity_starts(self, tmp_path: Path) -> None:
        _deploy_manifest(tmp_path, "v1.0.0-aaaaaaa")
        path = _write_pipeline(tmp_path, manifest=_MANIFEST, build_identity="v1.0.0-aaaaaaa")

        config = validate_pipeline_startup(tmp_path, path)

        assert config.provenance.build_identity == "v1.0.0-aaaaaaa"

    def test_a_differing_identity_refuses_naming_both(self, tmp_path: Path) -> None:
        _deploy_manifest(tmp_path, "v1.0.1-bbbbbbb")
        path = _write_pipeline(tmp_path, manifest=_MANIFEST, build_identity="v1.0.0-aaaaaaa")

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, path)

        assert "v1.0.0-aaaaaaa" in str(refusal.value)
        assert "v1.0.1-bbbbbbb" in str(refusal.value)

    def test_a_missing_deployed_manifest_refuses(self, tmp_path: Path) -> None:
        path = _write_pipeline(tmp_path, manifest=_MANIFEST, build_identity="v1.0.0-aaaaaaa")

        with pytest.raises(PipelineStartupError, match="v1.0.0-aaaaaaa"):
            validate_pipeline_startup(tmp_path, path)

    def test_a_pipeline_without_identity_is_unaffected(self, tmp_path: Path) -> None:
        path = _write_pipeline(tmp_path)

        assert validate_pipeline_startup(tmp_path, path).provenance.build_identity is None

    def test_identity_and_manifest_must_be_declared_together(self, tmp_path: Path) -> None:
        path = _write_pipeline(tmp_path, build_identity="v1.0.0-aaaaaaa")

        with pytest.raises(PipelineStartupError, match="declared together"):
            validate_pipeline_startup(tmp_path, path)
