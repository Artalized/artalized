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
from pathlib import Path

import pytest

from artalized_pipeline.model_mapping import (
    DEFAULT_MODEL_IDS,
    GemmaConfig,
    ModelMappingError,
    load_gemma_config,
    load_model_mapping,
    resolve_model,
)


def _write_mapping(workspace: Path, data: dict) -> None:
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "llm_model_mapping.json").write_text(json.dumps(data))


class TestLoadModelMapping:
    def test_loads_standard_mapping(self, tmp_path):
        _write_mapping(
            tmp_path,
            {
                "haiku": "claude-haiku-5-5",
                "sonnet": "claude-sonnet-5-5",
                "opus": "claude-opus-5-5",
            },
        )

        mapping = load_model_mapping(tmp_path)

        assert mapping["haiku"] == "claude-haiku-5-5"
        assert mapping["sonnet"] == "claude-sonnet-5-5"
        assert mapping["opus"] == "claude-opus-5-5"

    def test_returns_platform_defaults_when_file_absent(self, tmp_path):
        mapping = load_model_mapping(tmp_path)

        assert mapping == dict(DEFAULT_MODEL_IDS)
        assert not (tmp_path / ".artalized" / "llm_model_mapping.json").exists()

    def test_project_entry_overrides_only_its_alias_and_extra_aliases_are_added(self, tmp_path):
        _write_mapping(tmp_path, {"sonnet": "custom-sonnet", "gpt-x": "gpt-x-1"})

        mapping = load_model_mapping(tmp_path)

        assert mapping == {**DEFAULT_MODEL_IDS, "sonnet": "custom-sonnet", "gpt-x": "gpt-x-1"}

    @pytest.mark.parametrize("content", ["[]", '"text"', '{"sonnet": 5}'])
    def test_raises_on_non_object_or_non_string_values(self, tmp_path, content):
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir(parents=True)
        (artalized_dir / "llm_model_mapping.json").write_text(content)

        with pytest.raises(ModelMappingError):
            load_model_mapping(tmp_path)

    def test_raises_on_invalid_json(self, tmp_path):
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir(parents=True)
        (artalized_dir / "llm_model_mapping.json").write_text("{invalid json")

        with pytest.raises(ModelMappingError) as exc_info:
            load_model_mapping(tmp_path)

        assert "llm_model_mapping.json" in str(exc_info.value)


class TestResolveModel:
    def test_resolves_known_logical_name(self):
        mapping = {"sonnet": "claude-sonnet-5-5", "haiku": "claude-haiku-5-5"}

        assert resolve_model("sonnet", mapping) == "claude-sonnet-5-5"
        assert resolve_model("haiku", mapping) == "claude-haiku-5-5"

    def test_raises_for_unknown_name(self):
        mapping = {"sonnet": "claude-sonnet-5-5"}

        with pytest.raises(ModelMappingError) as exc_info:
            resolve_model("gpt4", mapping)

        assert "gpt4" in str(exc_info.value)
        assert "sonnet" in str(exc_info.value)

    def test_raises_for_empty_mapping(self):
        with pytest.raises(ModelMappingError):
            resolve_model("sonnet", {})


class TestGemmaSection:
    def test_gemma_section_is_not_an_alias_and_loads_as_gemma_config(self, tmp_path):
        _write_mapping(
            tmp_path,
            {
                "gemma": {
                    "sonnet": "gemma4:27b",
                    "endpoint": "http://localhost:11434",
                    "api_key_env": "GEMMA_KEY",
                }
            },
        )

        mapping = load_model_mapping(tmp_path)
        gemma = load_gemma_config(tmp_path)

        assert "gemma" not in mapping
        assert mapping == dict(DEFAULT_MODEL_IDS)
        assert gemma == GemmaConfig(
            tiers={"sonnet": "gemma4:27b"},
            endpoint="http://localhost:11434",
            api_key_env="GEMMA_KEY",
        )

    def test_gemma_is_refused_as_a_model_and_absent_from_available(self, tmp_path):
        _write_mapping(tmp_path, {"gemma": {"sonnet": "gemma4:27b"}})

        with pytest.raises(ModelMappingError) as excinfo:
            resolve_model("gemma", load_model_mapping(tmp_path))

        assert "'gemma'" not in str(excinfo.value).split("available:")[1]

    def test_absent_section_yields_empty_config(self, tmp_path):
        assert load_gemma_config(tmp_path) == GemmaConfig(tiers={}, endpoint=None, api_key_env=None)

    def test_flat_overrides_are_unchanged_by_a_gemma_section(self, tmp_path):
        _write_mapping(tmp_path, {"sonnet": "claude-sonnet-4-6", "gemma": {"sonnet": "g"}})

        assert load_model_mapping(tmp_path)["sonnet"] == "claude-sonnet-4-6"

    @pytest.mark.parametrize(
        "data",
        [
            {"gemma": "x"},
            {"gemma": {"sonnet": 1}},
            {"gemma": {"endpoint": 1}},
            {"gemma": {"api_key_env": []}},
        ],
    )
    def test_malformed_gemma_section_is_refused_naming_the_file(self, tmp_path, data):
        _write_mapping(tmp_path, data)

        with pytest.raises(ModelMappingError, match="llm_model_mapping.json"):
            load_gemma_config(tmp_path)
        with pytest.raises(ModelMappingError, match="llm_model_mapping.json"):
            load_model_mapping(tmp_path)
