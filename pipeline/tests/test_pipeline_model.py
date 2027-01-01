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

"""Pipeline-level ``model:`` and shared/fork model inheritance (REQ-PIPELINE-095)."""

from pathlib import Path

import tests._helpers as h
from artalized_pipeline.engine import (
    _warn_cross_model_session_continuation,
    effective_model,
    load_pipeline_config,
)


def _load(tmp_path: Path, nodes: dict, **pipeline_fields):
    h.write_contract(tmp_path, "c.impl")
    h.write_model_mapping(tmp_path)
    path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, **pipeline_fields))
    config = load_pipeline_config(path)
    return config, {node.id: node for node in config.nodes}


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


class TestEffectiveModel:
    def test_node_model_beats_pipeline_model(self, tmp_path):
        config, nodes = _load(tmp_path, {"a": _agent(model="haiku")}, model="opus")
        assert effective_model(nodes["a"], config) == "haiku"

    def test_pipeline_model_applies_when_node_declares_none(self, tmp_path):
        config, nodes = _load(tmp_path, {"a": _agent()}, model="opus")
        assert effective_model(nodes["a"], config) == "opus"

    def test_no_model_anywhere_is_none(self, tmp_path):
        config, nodes = _load(tmp_path, {"a": _agent()})
        assert effective_model(nodes["a"], config) is None

    def test_shared_node_inherits_base_model_not_pipeline_default(self, tmp_path):
        config, nodes = _load(
            tmp_path,
            {"a": _agent(model="haiku"), "b": _agent(context="shared", base_session="a")},
            model="opus",
        )
        assert effective_model(nodes["b"], config) == "haiku"

    def test_fork_inheritance_is_recursive(self, tmp_path):
        config, nodes = _load(
            tmp_path,
            {
                "a": _agent(model="haiku"),
                "b": _agent(context="shared", base_session="a"),
                "c": _agent(context="fork", base_session="b"),
            },
            model="opus",
        )
        assert effective_model(nodes["c"], config) == "haiku"


class TestCrossModelWarning:
    def test_differing_models_warn_naming_both(self, tmp_path, capsys):
        config, nodes = _load(
            tmp_path,
            {
                "a": _agent(model="haiku"),
                "b": _agent(context="shared", base_session="a", model="opus"),
            },
        )
        _warn_cross_model_session_continuation(config, nodes)
        err = capsys.readouterr().err
        assert "'b'" in err and "'opus'" in err and "'haiku'" in err

    def test_model_reason_silences_the_warning(self, tmp_path, capsys):
        config, nodes = _load(
            tmp_path,
            {
                "a": _agent(model="haiku"),
                "b": _agent(
                    context="shared",
                    base_session="a",
                    model="opus",
                    model_reason="needs deeper reasoning",
                ),
            },
        )
        _warn_cross_model_session_continuation(config, nodes)
        assert capsys.readouterr().err == ""

    def test_inherited_model_does_not_warn(self, tmp_path, capsys):
        config, nodes = _load(
            tmp_path,
            {"a": _agent(model="haiku"), "b": _agent(context="shared", base_session="a")},
            model="opus",
        )
        _warn_cross_model_session_continuation(config, nodes)
        assert capsys.readouterr().err == ""
