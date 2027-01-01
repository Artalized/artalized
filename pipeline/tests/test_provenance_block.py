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

"""REQ-EXTENSION-047 AC-001: the optional top-level ``provenance:`` block.

A pipeline may declare where it was generated from (generator, sources and a
backport handler pipeline id). The block is parsed into ``PipelineConfig``, both
copies of the pipeline schema accept it, and a pipeline whose handler is missing
or does not declare the backport contract refuses to start.
"""

import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import BACKPORT_CONTRACT_INPUTS, BACKPORT_CONTRACT_OUTPUTS
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCHEMA_COPIES = (
    _REPO_ROOT
    / "pipeline"
    / "artalized_pipeline"
    / "templates"
    / "artalized"
    / "schemas"
    / "pipeline.schema.json",
    _REPO_ROOT / "pipeline" / ".artalized" / "schemas" / "pipeline.schema.json",
    _REPO_ROOT / ".artalized" / "schemas" / "pipeline.schema.json",
)


@pytest.fixture(autouse=True)
def _empty_platform(tmp_path: Path, monkeypatch) -> None:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))


def _handler_document(inputs: tuple[str, ...], outputs: tuple[str, ...]) -> dict:
    return {
        "pipeline": {
            "id": "backport-handler",
            "inputs": {
                name: {"type": "text", "label": name, "source": "external"} for name in inputs
            },
            "outputs": {
                name: {"type": "string", "value": "${nodes.handle.output}"} for name in outputs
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


def _write_handler(workspace: Path, document: dict) -> None:
    handler_dir = workspace / ".artalized" / "pipelines"
    handler_dir.mkdir(parents=True, exist_ok=True)
    (handler_dir / "backport-handler.yaml").write_text(yaml.dump(document))


def _provenance(handler: str = "backport-handler", **extra: object) -> dict:
    return {
        "generator": "some-generator",
        "sources": ["sources/a"],
        "backport_handler": handler,
        **extra,
    }


def _target(workspace: Path, provenance: object) -> Path:
    h.write_model_mapping(workspace)
    document = h.minimal_pipeline(
        {"only": {"type": "script", "script": "echo hi"}}, provenance=provenance
    )
    return h.write_pipeline(workspace, document)


class TestProvenanceIsParsed:
    def test_a_valid_block_is_parsed_into_the_config(self, tmp_path: Path) -> None:
        _write_handler(
            tmp_path, _handler_document(BACKPORT_CONTRACT_INPUTS, BACKPORT_CONTRACT_OUTPUTS)
        )
        path = _target(tmp_path, _provenance(regenerate="regen --all"))

        config = validate_pipeline_startup(tmp_path, path)

        assert config.provenance is not None
        assert config.provenance.generator == "some-generator"
        assert config.provenance.sources == ["sources/a"]
        assert config.provenance.backport_handler == "backport-handler"
        assert config.provenance.regenerate == "regen --all"

    def test_a_pipeline_without_provenance_has_none(self, tmp_path: Path) -> None:
        h.write_model_mapping(tmp_path)
        path = h.write_pipeline(
            tmp_path, h.minimal_pipeline({"only": {"type": "script", "script": "echo hi"}})
        )

        assert validate_pipeline_startup(tmp_path, path).provenance is None

    @pytest.mark.parametrize(
        "block",
        [
            "not-a-mapping",
            {"generator": "g", "sources": ["s"]},
            {"generator": "g", "sources": [], "backport_handler": "x"},
            {"generator": "", "sources": ["s"], "backport_handler": "x"},
            {"generator": "g", "sources": ["s"], "backport_handler": "x", "surprise": 1},
        ],
    )
    def test_a_malformed_block_is_refused(self, tmp_path: Path, block: object) -> None:
        path = _target(tmp_path, block)

        with pytest.raises(PipelineStartupError, match="provenance"):
            load_pipeline_config(path, workspace_root=tmp_path)

    def test_the_existing_pack_field_keeps_its_meaning(self, tmp_path: Path) -> None:
        _write_handler(
            tmp_path, _handler_document(BACKPORT_CONTRACT_INPUTS, BACKPORT_CONTRACT_OUTPUTS)
        )
        h.write_model_mapping(tmp_path)
        document = h.minimal_pipeline(
            {"only": {"type": "script", "script": "echo hi"}},
            pack="acme/gen",
            provenance=_provenance(),
        )
        path = h.write_pipeline(tmp_path, document)

        config = validate_pipeline_startup(tmp_path, path)

        assert config.provenance is not None


class TestHandlerIsValidatedAtStartup:
    def test_a_missing_handler_refuses_start_naming_the_layers_searched(
        self, tmp_path: Path
    ) -> None:
        path = _target(tmp_path, _provenance(handler="ghost-handler"))

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, path)

        message = str(exc_info.value)
        assert "ghost-handler" in message
        assert ".artalized/pipelines/" in message

    def test_a_handler_in_an_absent_pack_only_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A pack developed in its own repository is legitimately absent from a workspace."""
        path = _target(tmp_path, _provenance(handler="absent-pack:ghost-handler"))

        with caplog.at_level("WARNING", logger="artalized_pipeline.engine"):
            config = validate_pipeline_startup(tmp_path, path)

        assert config.provenance is not None
        assert config.provenance.backport_handler == "absent-pack:ghost-handler"
        warnings = [record.getMessage() for record in caplog.records]
        assert any(
            "absent-pack:ghost-handler" in text and "'absent-pack'" in text for text in warnings
        )

    def test_a_handler_missing_from_a_present_pack_still_refuses_start(
        self, tmp_path: Path
    ) -> None:
        pack = tmp_path / ".artalized" / "packs" / "present-pack"
        (pack / "pipelines").mkdir(parents=True)
        (pack / "manifest.json").write_text('{"name": "present-pack"}')
        path = _target(tmp_path, _provenance(handler="present-pack:ghost-handler"))

        with pytest.raises(PipelineStartupError, match="present-pack:ghost-handler.*not found"):
            validate_pipeline_startup(tmp_path, path)

    @pytest.mark.parametrize("dropped_input", BACKPORT_CONTRACT_INPUTS)
    def test_a_handler_missing_a_contract_input_refuses_start(
        self, tmp_path: Path, dropped_input: str
    ) -> None:
        inputs = tuple(name for name in BACKPORT_CONTRACT_INPUTS if name != dropped_input)
        _write_handler(tmp_path, _handler_document(inputs, BACKPORT_CONTRACT_OUTPUTS))
        path = _target(tmp_path, _provenance())

        with pytest.raises(
            PipelineStartupError, match=f"does not declare the backport contract.*{dropped_input}"
        ):
            validate_pipeline_startup(tmp_path, path)

    @pytest.mark.parametrize("dropped_output", BACKPORT_CONTRACT_OUTPUTS)
    def test_a_handler_missing_a_contract_output_refuses_start(
        self, tmp_path: Path, dropped_output: str
    ) -> None:
        outputs = tuple(name for name in BACKPORT_CONTRACT_OUTPUTS if name != dropped_output)
        _write_handler(tmp_path, _handler_document(BACKPORT_CONTRACT_INPUTS, outputs))
        path = _target(tmp_path, _provenance())

        with pytest.raises(
            PipelineStartupError, match=f"does not declare the backport contract.*{dropped_output}"
        ):
            validate_pipeline_startup(tmp_path, path)


class TestSchemaAcceptsProvenance:
    @pytest.mark.parametrize(
        "schema_path", _SCHEMA_COPIES, ids=lambda path: str(path.relative_to(_REPO_ROOT))
    )
    def test_every_schema_copy_declares_the_block_identically(self, schema_path: Path) -> None:
        reference = json.loads(_SCHEMA_COPIES[0].read_text())
        candidate = json.loads(schema_path.read_text())

        assert (
            candidate["properties"]["pipeline"]["properties"]["provenance"]
            == (reference["properties"]["pipeline"]["properties"]["provenance"])
        )

    def test_the_schema_requires_generator_sources_and_handler(self) -> None:
        schema = json.loads(_SCHEMA_COPIES[0].read_text())

        block = schema["properties"]["pipeline"]["properties"]["provenance"]

        assert block["required"] == ["generator", "sources", "backport_handler"]
        assert block["additionalProperties"] is False
