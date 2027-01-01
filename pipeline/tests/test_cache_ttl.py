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

"""Parsing and validation of the optional ``cache_ttl:`` field (REQ-PIPELINE-088)."""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    effective_cache_ttl,
    load_pipeline_config,
)
from artalized_pipeline.models import CacheTtl, ContextMode, NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.runner import (
    _CACHE_TTL_ENV_VAR,
    _SUBAGENT_CACHE_TTL_ENV_VAR,
    _cache_ttl_env,
)


def _pipeline(tmp_path: Path, nodes: dict, **pipeline_fields) -> Path:
    h.write_contract(tmp_path, "c.impl")
    h.write_model_mapping(tmp_path)
    return h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, **pipeline_fields))


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


class TestNodeCacheTtlParsing:
    @pytest.mark.parametrize("value", ["5m", "1h"])
    def test_valid_node_level_value_is_parsed(self, tmp_path, value):
        path = _pipeline(tmp_path, {"step": _agent(cache_ttl=value)})

        node = load_pipeline_config(path).nodes[0]

        assert node.cache_ttl == CacheTtl(value)

    def test_absent_node_level_value_parses_to_none(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        node = load_pipeline_config(path).nodes[0]

        assert node.cache_ttl is None

    @pytest.mark.parametrize("bad_value", ["10m", "1H", "300", "fresh"])
    def test_invalid_node_level_value_is_rejected_at_load(self, tmp_path, bad_value):
        path = _pipeline(tmp_path, {"step": _agent(cache_ttl=bad_value)})

        with pytest.raises(PipelineStartupError, match="'cache_ttl' must be '5m' or '1h'"):
            load_pipeline_config(path)

    def test_cache_ttl_on_a_non_ai_invoking_node_is_rejected(self, tmp_path):
        path = _pipeline(
            tmp_path, {"step": {"type": "script", "script": "run.sh", "cache_ttl": "5m"}}
        )

        with pytest.raises(PipelineStartupError, match="'cache_ttl' is only valid"):
            load_pipeline_config(path)


class TestPipelineCacheTtlParsing:
    @pytest.mark.parametrize("value", ["5m", "1h"])
    def test_valid_pipeline_level_default_is_parsed(self, tmp_path, value):
        path = _pipeline(tmp_path, {"step": _agent()}, cache_ttl=value)

        config = load_pipeline_config(path)

        assert config.cache_ttl == CacheTtl(value)

    def test_absent_pipeline_level_default_parses_to_none(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        config = load_pipeline_config(path)

        assert config.cache_ttl is None

    @pytest.mark.parametrize("bad_value", ["10m", "1H", "300"])
    def test_invalid_pipeline_level_default_is_rejected_at_load(self, tmp_path, bad_value):
        path = _pipeline(tmp_path, {"step": _agent()}, cache_ttl=bad_value)

        with pytest.raises(PipelineStartupError, match="'cache_ttl' must be '5m' or '1h'"):
            load_pipeline_config(path)


class TestEffectiveCacheTtl:
    def test_node_level_value_overrides_pipeline_default(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent(cache_ttl="5m")}, cache_ttl="1h")

        config = load_pipeline_config(path)
        node = config.nodes[0]

        assert effective_cache_ttl(node, config) == CacheTtl.FIVE_MINUTES

    def test_pipeline_default_applies_when_node_declares_none(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, cache_ttl="1h")

        config = load_pipeline_config(path)
        node = config.nodes[0]

        assert effective_cache_ttl(node, config) == CacheTtl.ONE_HOUR

    def test_none_when_no_tier_declares_a_value(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        config = load_pipeline_config(path)
        node = config.nodes[0]

        assert effective_cache_ttl(node, config) is None

    def test_engine_default_applies_when_node_and_pipeline_declare_none(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        config = load_pipeline_config(path)

        assert effective_cache_ttl(config.nodes[0], config, CacheTtl.ONE_HOUR) == CacheTtl.ONE_HOUR

    def test_pipeline_default_overrides_engine_default(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, cache_ttl="5m")

        config = load_pipeline_config(path)

        assert (
            effective_cache_ttl(config.nodes[0], config, CacheTtl.ONE_HOUR) == CacheTtl.FIVE_MINUTES
        )

    def test_node_value_overrides_pipeline_and_engine_defaults(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent(cache_ttl="5m")}, cache_ttl="1h")

        config = load_pipeline_config(path)

        assert (
            effective_cache_ttl(config.nodes[0], config, CacheTtl.ONE_HOUR) == CacheTtl.FIVE_MINUTES
        )


def _node(context: ContextMode, cache_ttl: CacheTtl | None) -> PipelineNode:
    return PipelineNode(
        id="step",
        type=NodeType.AGENT,
        contract="c.impl",
        context=context,
        cache_ttl=cache_ttl,
    )


def _config(cache_ttl: CacheTtl | None = None) -> PipelineConfig:
    return PipelineConfig(id="p", nodes=[], cache_ttl=cache_ttl)


class TestCacheTtlSubprocessEnv:
    """REQ-PIPELINE-088 AC-001/AC-002/AC-005: the spawned claude subprocess's
    env carries the context-appropriate TTL var, and carries none at all
    when no cache_ttl is configured anywhere.
    """

    def test_shared_context_sets_main_conversation_var(self):
        node = _node(ContextMode.SHARED, CacheTtl.ONE_HOUR)

        env = _cache_ttl_env(node, _config())

        assert env == {_CACHE_TTL_ENV_VAR: "1h"}

    def test_fresh_context_sets_main_conversation_var(self):
        node = _node(ContextMode.FRESH, CacheTtl.FIVE_MINUTES)

        env = _cache_ttl_env(node, _config())

        assert env == {_CACHE_TTL_ENV_VAR: "5m"}

    def test_fork_context_sets_subagent_var_instead(self):
        node = _node(ContextMode.FORK, CacheTtl.ONE_HOUR)

        env = _cache_ttl_env(node, _config())

        assert env == {_SUBAGENT_CACHE_TTL_ENV_VAR: "1h"}

    def test_unset_ttl_and_no_engine_default_injects_no_env_var(self):
        node = _node(ContextMode.SHARED, None)

        env = _cache_ttl_env(node, _config())

        assert env == {}

    def test_unset_node_ttl_falls_back_to_pipeline_default(self):
        node = _node(ContextMode.FORK, None)

        env = _cache_ttl_env(node, _config(cache_ttl=CacheTtl.FIVE_MINUTES))

        assert env == {_SUBAGENT_CACHE_TTL_ENV_VAR: "5m"}

    def test_node_ttl_overrides_pipeline_default_in_the_injected_env(self):
        node = _node(ContextMode.SHARED, CacheTtl.FIVE_MINUTES)

        env = _cache_ttl_env(node, _config(cache_ttl=CacheTtl.ONE_HOUR))

        assert env == {_CACHE_TTL_ENV_VAR: "5m"}

    @pytest.mark.parametrize(
        "context, env_var",
        [
            (ContextMode.SHARED, _CACHE_TTL_ENV_VAR),
            (ContextMode.FRESH, _CACHE_TTL_ENV_VAR),
            (ContextMode.FORK, _SUBAGENT_CACHE_TTL_ENV_VAR),
        ],
    )
    def test_engine_default_injected_when_nothing_declared(self, context, env_var):
        env = _cache_ttl_env(_node(context, None), _config(), CacheTtl.ONE_HOUR)

        assert env == {env_var: "1h"}

    def test_pipeline_declaration_overrides_engine_default_in_env(self):
        env = _cache_ttl_env(
            _node(ContextMode.SHARED, None), _config(CacheTtl.FIVE_MINUTES), CacheTtl.ONE_HOUR
        )

        assert env == {_CACHE_TTL_ENV_VAR: "5m"}

    def test_node_declaration_overrides_both_in_env(self):
        env = _cache_ttl_env(
            _node(ContextMode.SHARED, CacheTtl.FIVE_MINUTES),
            _config(CacheTtl.ONE_HOUR),
            CacheTtl.ONE_HOUR,
        )

        assert env == {_CACHE_TTL_ENV_VAR: "5m"}


_REFERENCE_PACK_ROOT = Path(__file__).resolve().parent.parent.parent / "packs" / "reference"
_EXAMPLE_CACHE_TTL_PIPELINE = _REFERENCE_PACK_ROOT / "pipelines" / "example-cache-ttl.yaml"


class TestExampleCacheTtlReferencePipeline:
    """REQ-PIPELINE-088 task-04: the shipped reference-pack pipeline loads
    cleanly and resolves the effective TTL this doc/demo.md entry describes.
    """

    def test_reference_pipeline_loads(self):
        config = load_pipeline_config(_EXAMPLE_CACHE_TTL_PIPELINE)

        assert config.id == "example-cache-ttl"
        assert config.cache_ttl == CacheTtl.FIVE_MINUTES

    def test_override_node_resolves_to_its_own_value(self):
        config = load_pipeline_config(_EXAMPLE_CACHE_TTL_PIPELINE)
        node = next(n for n in config.nodes if n.id == "continued")

        assert node.cache_ttl == CacheTtl.ONE_HOUR
        assert effective_cache_ttl(node, config) == CacheTtl.ONE_HOUR
        assert _cache_ttl_env(node, config) == {_CACHE_TTL_ENV_VAR: "1h"}

    def test_fork_node_without_override_inherits_default_as_subagent_var(self):
        config = load_pipeline_config(_EXAMPLE_CACHE_TTL_PIPELINE)
        node = next(n for n in config.nodes if n.id == "branched")

        assert node.cache_ttl is None
        assert effective_cache_ttl(node, config) == CacheTtl.FIVE_MINUTES
        assert _cache_ttl_env(node, config) == {_SUBAGENT_CACHE_TTL_ENV_VAR: "5m"}

    def test_shared_node_without_override_inherits_default_as_main_var(self):
        config = load_pipeline_config(_EXAMPLE_CACHE_TTL_PIPELINE)
        node = next(n for n in config.nodes if n.id == "plain")

        assert node.cache_ttl is None
        assert effective_cache_ttl(node, config) == CacheTtl.FIVE_MINUTES
        assert _cache_ttl_env(node, config) == {_CACHE_TTL_ENV_VAR: "5m"}


class TestEngineDefaultAtTheSpawnSeam:
    """REQ-EXTENSION-049 AC-003/AC-004: a pipeline with no cache_ttl anywhere
    spawns its AI subprocess with the engine default in env, through the real
    ``execute_agent_node`` spawn seam; declarations override it; ``none`` restores
    the REQ-PIPELINE-088 "inject nothing" behavior.
    """

    @staticmethod
    def _spawned_env(tmp_path, monkeypatch, *, node_ttl=None, pipeline_ttl=None, env_override=None):
        from artalized_pipeline import runner
        from artalized_pipeline.engine_config import DEFAULT_CACHE_TTL_ENV_VAR, load_engine_config

        monkeypatch.delenv(DEFAULT_CACHE_TTL_ENV_VAR, raising=False)
        if env_override is not None:
            monkeypatch.setenv(DEFAULT_CACHE_TTL_ENV_VAR, env_override)
        node = PipelineNode(
            id="step",
            type=NodeType.AGENT,
            prompt="hello",
            cache_ttl=node_ttl,
        )
        config = PipelineConfig(id="p", nodes=[node], cache_ttl=pipeline_ttl)
        with h.patched_agent_spawn(stdout="{}") as spawn:
            try:
                runner.execute_agent_node(
                    node,
                    config,
                    tmp_path,
                    {},
                    "p",
                    engine_default_cache_ttl=load_engine_config().default_cache_ttl,
                )
            except Exception:  # output parsing is irrelevant; only the spawn env matters
                pass
        return spawn.call_args[0][1].env

    def test_undeclared_pipeline_spawns_with_the_built_in_default(self, tmp_path, monkeypatch):
        env = self._spawned_env(tmp_path, monkeypatch)

        assert env[_CACHE_TTL_ENV_VAR] == "5m"

    def test_pipeline_declaration_overrides_the_engine_default(self, tmp_path, monkeypatch):
        env = self._spawned_env(tmp_path, monkeypatch, pipeline_ttl=CacheTtl.ONE_HOUR)

        assert env[_CACHE_TTL_ENV_VAR] == "1h"

    def test_node_declaration_overrides_the_engine_default(self, tmp_path, monkeypatch):
        env = self._spawned_env(
            tmp_path, monkeypatch, node_ttl=CacheTtl.ONE_HOUR, pipeline_ttl=CacheTtl.FIVE_MINUTES
        )

        assert env[_CACHE_TTL_ENV_VAR] == "1h"

    def test_env_var_none_restores_no_injected_ttl(self, tmp_path, monkeypatch):
        env = self._spawned_env(tmp_path, monkeypatch, env_override="none")

        assert _CACHE_TTL_ENV_VAR not in env
        assert _SUBAGENT_CACHE_TTL_ENV_VAR not in env
