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

"""AC-005: a `type: pipeline` node's unresolvable reference is refused at
startup, with a diagnostic naming the reference and the layers actually
searched -- never the stale flat-namespace wording the shared pack-layer
resolver (REQ-EXTENSION-023) replaces.

Every test drives a fixture platform pack source via `ARTALIZED_PACK_SOURCE`
so the pack layer under test is a fixture, not this repository's own `packs/`.
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.pack_resolution import (
    PACK_SOURCE_ENV_VAR,
    resolve_pipeline_reference,
)

_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline
_make_store = h.make_store
_register = h.register


@pytest.fixture
def platform(tmp_path: Path, monkeypatch) -> Path:
    """Return an empty fixture pack source that is the running platform's."""
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_source


def _stale_wording_present(message: str) -> bool:
    """Whether *message* still carries the pre-resolver hardcoded wording."""
    return "checked .artalized/pipelines/ and .artalized/extended/pipelines/" in message or (
        "not found in .artalized/pipelines/ or .artalized/extended/pipelines/" in message
    )


class TestStartupRefusesAnUnresolvableBareReference:
    """An unknown bare id resolves through no layer at all."""

    def test_unknown_bare_id_fails_startup_naming_reference_and_layers(
        self, platform: Path, tmp_path: Path
    ) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "ghost-pipeline"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            run_pipeline("pipe-bare-miss", pipeline_path, tmp_path, _make_store(tmp_path))

        message = str(exc_info.value)
        assert "ghost-pipeline" in message
        assert ".artalized/pipelines/" in message
        assert ".artalized/extended/pipelines/" in message
        assert not _stale_wording_present(message)


class TestStartupRefusesAnUnresolvablePackQualifiedReference:
    """A pack-qualified reference distinguishes the two ways it can miss."""

    def test_unknown_pack_fails_startup_naming_the_pack_as_unresolvable(
        self, platform: Path, tmp_path: Path
    ) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "ghost-pack:sub"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            run_pipeline("pipe-unknown-pack", pipeline_path, tmp_path, _make_store(tmp_path))

        message = str(exc_info.value)
        assert "ghost-pack:sub" in message
        assert "ghost-pack" in message
        assert "not authored, referenced, fetched or first-party" in message
        assert not _stale_wording_present(message)

    def test_known_pack_unknown_id_fails_startup_naming_the_pack_pipelines_layer(
        self, platform: Path, tmp_path: Path
    ) -> None:
        (platform / "acme" / "pipelines").mkdir(parents=True)
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "acme:missing"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            run_pipeline("pipe-known-pack-miss", pipeline_path, tmp_path, _make_store(tmp_path))

        message = str(exc_info.value)
        assert "acme:missing" in message
        assert "acme" in message
        assert "pipelines/" in message
        assert "not authored, referenced, fetched or first-party" not in message
        assert not _stale_wording_present(message)


class TestUnresolvableReferenceIsAStartupRefusalNeverMidRun:
    """AC-005: the miss is refused before any node runs -- never a runtime failure."""

    def test_no_node_is_dispatched_for_execution(self, platform: Path, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "before": {"type": "script", "script": "echo ok"},
                    "run": {"type": "pipeline", "pipeline": "ghost-pipeline"},
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-startup-refusal")

        with (
            patch("artalized_pipeline.engine.execute_node") as mock_execute,
            pytest.raises(PipelineStartupError),
        ):
            run_pipeline("pipe-startup-refusal", pipeline_path, tmp_path, store)

        mock_execute.assert_not_called()


def _write_pack_pipeline(pack_root: Path, stem: str, pipeline: dict) -> Path:
    """Write `<pack_root>/pipelines/<stem>.yaml` and return its path."""
    pipelines_dir = pack_root / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    path = pipelines_dir / f"{stem}.yaml"
    path.write_text(yaml.dump({"pipeline": pipeline}))
    return path


def _write_pack_binding(
    pack_root: Path, pipeline_id: str, profile: str, resolve: dict[str, str]
) -> None:
    """Write a binding into the pack's own `bindings/`, never the flat namespace."""
    bindings_dir = pack_root / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "binding": {
            "pipeline": pipeline_id,
            "profile": profile,
            "ai_tool": "claude",
            "resolve": resolve,
        }
    }
    (bindings_dir / f"{pipeline_id}.{profile}.binding.yaml").write_text(yaml.dump(body))


def _write_pack_contract(pack_root: Path, node_name: str) -> None:
    """Write a node bundle contract into the pack's own `nodes/`."""
    node_dir = pack_root / "nodes" / node_name
    node_dir.mkdir(parents=True, exist_ok=True)
    (node_dir / "contract.json").write_text(json.dumps({"input": {}, "output": {}}))
    (node_dir / "context.md").write_text("# context\n")


class TestAPackPipelineNestsASamePackSiblingWithNothingCopiedByHand:
    """AC-001: nesting resolves through the pack layers, bindings and all."""

    def test_startup_validates_with_no_flat_namespace_copy(
        self, platform: Path, tmp_path: Path
    ) -> None:
        pack_root = platform / "acme"
        _write_pack_contract(pack_root, "review")
        _write_pack_pipeline(
            pack_root,
            "acme-child",
            {
                "id": "acme-child",
                "nodes": {"review": {"type": "agent", "contract": "review"}},
            },
        )
        _write_pack_binding(pack_root, "acme-child", "default", {"review": "review"})
        parent_path = _write_pack_pipeline(
            pack_root,
            "acme-parent",
            {
                "id": "acme-parent",
                "nodes": {"child": {"type": "pipeline", "pipeline": "acme-child"}},
            },
        )
        _write_model_mapping(tmp_path)

        config = validate_pipeline_startup(tmp_path, parent_path)

        assert config.id == "acme-parent"
        flat_namespace = tmp_path / ".artalized" / "pipelines"
        assert not flat_namespace.exists() or not list(flat_namespace.glob("*.yaml"))


class TestTwoPacksShippingOneIdStayUnambiguous:
    """AC-002: the explicit `<pack>:<id>` form picks the pack, not the order."""

    def test_each_pack_qualified_reference_resolves_to_its_own_packs_pipeline(
        self, platform: Path, tmp_path: Path
    ) -> None:
        for pack in ("alpha", "beta"):
            _write_pack_pipeline(
                platform / pack,
                "shared",
                {
                    "id": f"{pack}-shared",
                    "nodes": {"step": {"type": "script", "script": "echo ok"}},
                },
            )
        _write_model_mapping(tmp_path)

        alpha = resolve_pipeline_reference(tmp_path, "alpha:shared")
        beta = resolve_pipeline_reference(tmp_path, "beta:shared")

        assert alpha is not None and beta is not None
        assert alpha.pack == "alpha"
        assert beta.pack == "beta"
        assert alpha.path != beta.path

    def test_a_bare_reference_to_the_shared_id_reports_itself_ambiguous(
        self, platform: Path, tmp_path: Path
    ) -> None:
        for pack in ("alpha", "beta"):
            _write_pack_pipeline(
                platform / pack,
                "shared",
                {
                    "id": f"{pack}-shared",
                    "nodes": {"step": {"type": "script", "script": "echo ok"}},
                },
            )
        _write_model_mapping(tmp_path)

        resolution = resolve_pipeline_reference(tmp_path, "shared")

        assert resolution is not None
        assert resolution.ambiguous is True

    def test_a_cross_pack_pack_qualified_nested_reference_validates_at_startup(
        self, platform: Path, tmp_path: Path
    ) -> None:
        _write_pack_pipeline(
            platform / "beta",
            "shared",
            {
                "id": "beta-shared",
                "nodes": {"step": {"type": "script", "script": "echo ok"}},
            },
        )
        parent_path = _write_pack_pipeline(
            platform / "alpha",
            "alpha-parent",
            {
                "id": "alpha-parent",
                "nodes": {"child": {"type": "pipeline", "pipeline": "beta:shared"}},
            },
        )
        _write_model_mapping(tmp_path)

        config = validate_pipeline_startup(tmp_path, parent_path)

        assert config.id == "alpha-parent"
