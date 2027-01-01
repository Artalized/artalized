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

"""The platform feature list: single source, drift guard and the shared refusal message."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from artalized_pipeline import authoring, generated_packs
from artalized_pipeline.deploy import PlatformFeatureError, deploy_pack
from artalized_pipeline.generated_packs import GenerationError, ensure_generated_pack
from artalized_pipeline.pack_generator import GeneratorDeclaration, GeneratorOwner
from artalized_pipeline.platform_features import (
    FEATURE_ANNOTATION_KEY,
    FEATURE_LIST_KEY,
    PIPELINE_SCHEMA_PATH,
    missing_features,
    platform_features,
    requires_refusal,
    unsupported_features_message,
)


def _annotated_features(node, found):
    if isinstance(node, dict):
        if FEATURE_ANNOTATION_KEY in node:
            found.add(node[FEATURE_ANNOTATION_KEY])
        for value in node.values():
            _annotated_features(value, found)
    elif isinstance(node, list):
        for value in node:
            _annotated_features(value, found)
    return found


def test_authoring_exposes_the_feature_list_with_edge_input_required():
    assert authoring.platform_features is platform_features
    assert "edge_input.required" in authoring.platform_features()


def test_every_annotated_schema_capability_has_a_feature_entry():
    schema = json.loads(PIPELINE_SCHEMA_PATH.read_text(encoding="utf-8"))
    annotated = _annotated_features(schema, set())
    assert annotated == set(schema[FEATURE_LIST_KEY]), (
        "a schema capability a pack can depend on carries x-artalized-feature without an "
        "x-artalized-features entry, or the reverse"
    )


def test_unknown_feature_counts_as_missing_without_repeats():
    assert missing_features(["edge_input.required", "future.thing", "future.thing"]) == [
        "future.thing"
    ]


def test_one_message_names_every_missing_feature_and_the_upgrade():
    message = unsupported_features_message("Pack 'p'", ["a.one", "b.two"])
    assert "a.one" in message and "b.two" in message
    assert "newer checkout" in message and "restart the server" in message


@pytest.mark.parametrize(
    "manifest",
    [
        {"requires": ["edge_input.required"]},
        {"generator": {"requires": ["edge_input.required"]}},
        {},
    ],
)
def test_supported_requires_is_not_refused(manifest):
    assert requires_refusal(manifest, "Pack 'p'") is None


def test_requires_of_manifest_and_generator_are_both_checked():
    manifest = {"requires": ["x.one"], "generator": {"requires": ["y.two"]}}
    message = requires_refusal(manifest, "Pack 'p'")
    assert "x.one" in message and "y.two" in message


def _source_pack(tmp_path: Path, extra: dict) -> Path:
    pack_dir = tmp_path / "packs" / "fixture"
    (pack_dir / "pipelines").mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(
        json.dumps({"name": "fixture", "version": "1.0.0", **extra})
    )
    return pack_dir


def _install(tmp_path: Path) -> Path:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    deploy_pack(tmp_path, "fixture", workspace)
    return workspace / ".artalized" / "packs-fetched" / "fixture"


def test_pack_whose_features_are_all_supported_installs(tmp_path):
    _source_pack(tmp_path, {"requires": ["edge_input.required"]})
    assert _install(tmp_path).is_dir()


def test_missing_features_at_install_are_refused_in_one_message_and_nothing_is_written(tmp_path):
    _source_pack(tmp_path, {"requires": ["future.one", "edge_input.required", "future.two"]})
    with pytest.raises(PlatformFeatureError) as raised:
        _install(tmp_path)
    message = str(raised.value)
    assert "future.one" in message and "future.two" in message
    assert "edge_input.required" not in message
    assert not (tmp_path / "workspace" / ".artalized" / "packs-fetched").exists()


def _owner(tmp_path: Path, requires: tuple[str, ...]) -> GeneratorOwner:
    declaration = GeneratorDeclaration(
        pack="generated",
        command=("python", "generate.py", "{output}"),
        input_paths=(),
        input_settings=(),
        runtime_paths=(),
        executables=(),
        requires=requires,
    )
    return GeneratorOwner("extension", declaration, tmp_path)


def test_missing_feature_at_generation_is_refused_before_anything_is_generated(
    tmp_path, monkeypatch
):
    calls = []
    monkeypatch.setattr(generated_packs, "_run_generator", lambda *args: calls.append(args))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    owner = _owner(tmp_path, ("future.one", "future.two"))
    with pytest.raises(GenerationError) as raised:
        ensure_generated_pack(workspace, owner, "key")
    assert "future.one" in str(raised.value) and "future.two" in str(raised.value)
    assert calls == []
    assert not list(workspace.rglob(".staging-*"))


def test_generator_with_supported_features_generates(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(generated_packs, "_run_generator", lambda *args: calls.append(args))
    monkeypatch.setattr(generated_packs, "validate_generated_output", lambda *args: [])
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    owner = replace(_owner(tmp_path, ("edge_input.required",)))
    assert ensure_generated_pack(workspace, owner, "key").is_dir()
    assert len(calls) == 1
