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

"""A sub-pipeline sees its caller's configuration for every setting both declare.

A trigger-time ``config`` override binds the whole run tree, as a binding
profile override does: a ``type: pipeline`` node's callee resolves a setting it
declares from the caller's run-scoped configuration, falling back to its own
``<pipeline>.config.json`` default only for a setting the caller does not
carry.
"""

import json
from pathlib import Path

import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline


def _write_child(tmp_path: Path, defaults: dict) -> None:
    pipeline_dir = tmp_path / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "id": "child",
        "nodes": {
            "record": {
                "type": "script",
                "command": "printf '%s' \"$FLAG\" > flag.txt; printf '%s' \"$OTHER\" > other.txt; true",
                "input": {"flag": "${config.flag}", "other": "${config.other}"},
            }
        },
    }
    (pipeline_dir / "child.yaml").write_text(yaml.dump({"pipeline": body}))
    (pipeline_dir / "child.config.json").write_text(json.dumps(defaults))


def _write_parent(tmp_path: Path, defaults: dict) -> Path:
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline({"call": {"type": "pipeline", "pipeline": "child"}}),
    )
    (tmp_path / "pipeline.config.json").write_text(json.dumps(defaults))
    return pipeline_path


def test_a_caller_override_reaches_the_sub_pipeline(tmp_path):
    h.write_model_mapping(tmp_path)
    _write_child(tmp_path, {"flag": "off", "other": "child-default"})
    pipeline_path = _write_parent(tmp_path, {"flag": "off"})
    store = h.make_store(tmp_path)
    h.register(store, "parent")

    run_pipeline("parent", pipeline_path, tmp_path, store, config_overrides={"flag": "on"})

    assert (tmp_path / "flag.txt").read_text() == "on"
    assert (tmp_path / "other.txt").read_text() == "child-default"


def test_without_an_override_the_sub_pipeline_keeps_the_shared_default(tmp_path):
    h.write_model_mapping(tmp_path)
    _write_child(tmp_path, {"flag": "off", "other": "child-default"})
    pipeline_path = _write_parent(tmp_path, {"flag": "off"})
    store = h.make_store(tmp_path)
    h.register(store, "parent")

    run_pipeline("parent", pipeline_path, tmp_path, store)

    assert (tmp_path / "flag.txt").read_text() == "off"
