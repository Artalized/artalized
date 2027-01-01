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

"""Offload edit applier (REQ-PLATFORM-063)."""

from __future__ import annotations

import copy
import sys
from pathlib import Path

import pytest

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2] / "packs/artalized/nodes/pipeline-improver/scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_offload  # noqa: E402

DOC = {
    "pipeline": {
        "nodes": {
            "first": {"type": "script"},
            "work": {"type": "agent", "input": {"a": "x"}, "outputs": {"result": {}}},
            "last": {"type": "script", "input": {"r": "${nodes.work.result}"}},
        }
    }
}

BEFORE = {
    "agent_node": "work",
    "position": "before",
    "script_node_id": "prep",
    "script_node": {"type": "script", "outputs": {"facts": {}}},
    "agent_input": {"facts": "${nodes.prep.facts}"},
    "agent_prompt_field": "prompt",
    "agent_prompt": "use facts",
    "rewire": {"last": {"extra": "${nodes.prep.facts}"}},
    "script_files": {"scripts/prep.py": "print(1)"},
}

AFTER = {
    "agent_node": "work",
    "position": "after",
    "script_node_id": "post",
    "script_node": {
        "type": "script",
        "input": {"r": "${nodes.work.result}"},
        "outputs": {"done": {}},
    },
}


def _doc():
    return copy.deepcopy(DOC)


def test_before_inserts_adjacent_wires_input_and_writes_files(tmp_path):
    doc = _doc()
    touched = improver_offload.apply_offload_edit(doc, BEFORE, tmp_path)
    nodes = doc["pipeline"]["nodes"]
    assert list(nodes) == ["first", "prep", "work", "last"]
    assert nodes["work"]["input"]["facts"] == "${nodes.prep.facts}"
    assert nodes["work"]["prompt"] == "use facts"
    assert nodes["last"]["input"]["extra"] == "${nodes.prep.facts}"
    assert touched == ["work", "prep", "last"]
    assert (tmp_path / "scripts/prep.py").read_text() == "print(1)"


def test_after_inserts_following_the_agent(tmp_path):
    doc = _doc()
    improver_offload.apply_offload_edit(doc, AFTER, tmp_path)
    assert list(doc["pipeline"]["nodes"]) == ["first", "work", "post", "last"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"agent_node": "nope"}, "not an agent"),
        ({"agent_node": "first"}, "not an agent"),
        ({"script_node_id": "last"}, "must be new"),
        ({"script_node": {"type": "agent"}}, "type: script"),
        ({"position": "middle"}, "position"),
        ({"agent_input": {"facts": "literal"}}, "must reference"),
        ({"agent_input": {"facts": "${nodes.prep.other}"}}, "undeclared"),
        ({"rewire": {"ghost": {"a": "b"}}}, "unknown node"),
        ({"script_files": {"../evil.py": "x"}}, "relative"),
        ({"script_files": {"/abs.py": "x"}}, "relative"),
    ],
)
def test_before_validation_errors(tmp_path, change, message):
    with pytest.raises(ValueError, match=message):
        improver_offload.apply_offload_edit(_doc(), BEFORE | change, tmp_path)


def test_after_requires_reference_to_declared_agent_output(tmp_path):
    bad = AFTER | {"script_node": {"type": "script", "input": {"r": "plain"}}}
    with pytest.raises(ValueError, match="must reference"):
        improver_offload.apply_offload_edit(_doc(), bad, tmp_path)
    undeclared = AFTER | {
        "script_node": {"type": "script", "input": {"r": "${nodes.work.missing}"}}
    }
    with pytest.raises(ValueError, match="undeclared"):
        improver_offload.apply_offload_edit(_doc(), undeclared, tmp_path)
