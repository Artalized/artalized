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

"""The session a shared or fork node continues: deterministic, never silently cold."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    _select_base_node_id,
    load_pipeline_config,
    validate_pipeline_startup,
)


def _pipeline(tmp_path: Path, nodes: dict) -> Path:
    h.write_contract(tmp_path, "c.impl")
    h.write_model_mapping(tmp_path)
    return h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


def _script(**fields) -> dict:
    return {"type": "script", "script": "run.sh", "outputs": {"output": "stdout"}, **fields}


def _base_of(path: Path, node_id: str) -> str | None:
    config = load_pipeline_config(path)
    node_by_id = {node.id: node for node in config.nodes}
    return _select_base_node_id(node_by_id[node_id], node_by_id)


#: Many upstreams, so an unordered pick would visibly vary between processes.
_MIXED_UPSTREAMS = {
    "prepare": _script(),
    **{f"analyst_{index}": _agent() for index in range(8)},
    "consumer": _agent(
        context="shared",
        input={
            "setup": "${nodes.prepare.output}",
            # Keys sort in the order written (the helper dumps YAML sorted), so
            # declaration order puts analyst_5 first although it is not analyst_0.
            **{
                f"view_{position}": f"${{nodes.analyst_{index}.output}}"
                for position, index in enumerate((5, 2, 7, 0, 3, 6, 1, 4))
            },
        },
    ),
}


class TestTheImplicitBase:
    def test_it_is_the_first_session_bearing_upstream_in_declaration_order(self, tmp_path):
        path = _pipeline(tmp_path, _MIXED_UPSTREAMS)

        assert _base_of(path, "consumer") == "analyst_5"

    def test_a_script_upstream_declared_first_is_skipped(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "analyse": _agent(),
                "prepare": _script(),
                "consumer": _agent(
                    context="shared",
                    input={
                        "setup": "${nodes.prepare.output}",
                        "analysis": "${nodes.analyse.output}",
                    },
                ),
            },
        )

        assert _base_of(path, "consumer") == "analyse"

    def test_an_explicit_base_wins(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "first": _agent(),
                "second": _agent(
                    context="shared", input={"upstream_output": "${nodes.first.output}"}
                ),
                "consumer": _agent(
                    context="shared",
                    base_session="first",
                    input={"upstream_output": "${nodes.second.output}"},
                ),
            },
        )

        assert _base_of(path, "consumer") == "first"

    def test_it_is_identical_across_processes(self, tmp_path):
        """String hashing is randomised per process, so an unordered pick shows up
        only when the choice is made in separate interpreters."""
        path = _pipeline(tmp_path, _MIXED_UPSTREAMS)
        probe = (
            "import sys; from pathlib import Path;"
            "from tests.test_session_base_selection import _base_of;"
            "print(_base_of(Path(sys.argv[1]), 'consumer'))"
        )
        pipeline_root = Path(__file__).resolve().parents[1]

        chosen = set()
        for seed in ("0", "1", "2", "3", "4", "5"):
            result = subprocess.run(
                [sys.executable, "-c", probe, str(path)],
                cwd=pipeline_root,
                env={**os.environ, "PYTHONHASHSEED": seed},
                capture_output=True,
                text=True,
                check=True,
                timeout=60,
            )
            chosen.add(result.stdout.strip())

        assert chosen == {"analyst_5"}


class TestANodeWithNoSessionToContinue:
    def test_a_shared_node_behind_only_a_script_is_refused(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "prepare": _script(),
                "consumer": _agent(
                    context="shared", input={"upstream_output": "${nodes.prepare.output}"}
                ),
            },
        )

        with pytest.raises(
            PipelineStartupError, match="'consumer': 'context: shared' has no session to continue"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_a_shared_node_with_no_upstream_is_refused(self, tmp_path):
        path = _pipeline(tmp_path, {"consumer": _agent(context="shared")})

        with pytest.raises(PipelineStartupError, match="declare 'context: fresh'"):
            validate_pipeline_startup(tmp_path, path)

    def test_a_fresh_node_behind_only_a_script_is_accepted(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "prepare": _script(),
                "consumer": _agent(input={"upstream_output": "${nodes.prepare.output}"}),
            },
        )

        validate_pipeline_startup(tmp_path, path)

    def test_a_shared_node_with_one_session_bearing_upstream_among_scripts_is_accepted(
        self, tmp_path
    ):
        path = _pipeline(
            tmp_path,
            {
                "analyse": _agent(),
                "prepare": _script(),
                "consumer": _agent(
                    context="shared",
                    input={
                        "setup": "${nodes.prepare.output}",
                        "analysis": "${nodes.analyse.output}",
                    },
                ),
            },
        )

        validate_pipeline_startup(tmp_path, path)

    def test_a_shared_node_naming_a_base_is_left_to_the_named_base_checks(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "analyse": _agent(),
                "prepare": _script(input={"upstream_output": "${nodes.analyse.output}"}),
                "consumer": _agent(
                    context="shared",
                    base_session="analyse",
                    input={"upstream_output": "${nodes.prepare.output}"},
                ),
            },
        )

        validate_pipeline_startup(tmp_path, path)
