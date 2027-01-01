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

"""Unit + engine-integration tests for the pipeline improver's harness generator."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path

import pytest
import yaml

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_harness as harness_mod  # noqa: E402

from artalized_pipeline.engine import run_pipeline, validate_pipeline_startup  # noqa: E402
from artalized_pipeline.identity import RunStatus  # noqa: E402
from tests import _helpers as h  # noqa: E402


def _three_node_target() -> dict:
    return {
        "pipeline": {
            "id": "three-node",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "a": {
                    "type": "script",
                    "script": "echo A",
                    "outputs": {"output": "stdout"},
                },
                "b": {
                    "type": "script",
                    "script": "echo B",
                    "input": {"upstream_output": "${nodes.a.output}"},
                    "outputs": {"output": "stdout"},
                },
                "c": {
                    "type": "script",
                    "script": "echo C",
                    "input": {"upstream_output": "${nodes.b.output}"},
                    "outputs": {"output": "stdout"},
                },
            },
        }
    }


class TestBuildHarnessValidation:
    def test_rejects_start_node_selection(self):
        with pytest.raises(harness_mod.HarnessError):
            harness_mod.build_harness(_three_node_target(), ["begin"], {})

    def test_rejects_unknown_node(self):
        with pytest.raises(harness_mod.HarnessError):
            harness_mod.build_harness(_three_node_target(), ["nope"], {})

    def test_rejects_missing_recorded_output_for_external_upstream(self):
        with pytest.raises(harness_mod.HarnessError):
            harness_mod.build_harness(_three_node_target(), ["b"], {})


class TestBuildHarnessShape:
    def test_middle_node_harness_replays_upstream_and_preserves_edges(self):
        doc = harness_mod.build_harness(_three_node_target(), ["b"], {"a": "RECORDED-A"})
        pipeline = doc["pipeline"]
        # The binding is found by the pipeline's id, so the harness keeps it.
        assert pipeline["id"] == "three-node"
        assert "harness_start" in pipeline["nodes"]
        assert pipeline["nodes"]["harness_start"]["type"] == "start"
        assert "replay_a" in pipeline["nodes"]
        assert pipeline["nodes"]["replay_a"]["type"] == "script"
        assert pipeline["nodes"]["b"]["input"]["upstream_output"] == "${nodes.replay_a.output}"
        assert doc["x_improver_replay_files"] == {"three-node--harness.replay/a.txt": "RECORDED-A"}

    def test_selection_including_upstream_needs_no_replay_for_it(self):
        doc = harness_mod.build_harness(_three_node_target(), ["a", "b"], {})
        pipeline = doc["pipeline"]
        assert "replay_a" not in pipeline["nodes"]
        assert pipeline["nodes"]["b"]["input"]["upstream_output"] == "${nodes.a.output}"

    def test_regenerates_uuid_on_copied_nodes(self):
        target = _three_node_target()
        target["pipeline"]["nodes"]["b"]["uuid"] = "fixed-uuid"
        doc = harness_mod.build_harness(target, ["b"], {"a": "RECORDED-A"})
        assert doc["pipeline"]["nodes"]["b"]["uuid"] != "fixed-uuid"
        uuid.UUID(doc["pipeline"]["nodes"]["b"]["uuid"])


class TestHarnessRunsAgainstEngine:
    def test_harness_validates_and_replay_output_matches_recorded_value(self, tmp_path):
        doc = harness_mod.build_harness(_three_node_target(), ["b"], {"a": "RECORDED-A"})
        harness_dir = tmp_path
        harness_mod._write_harness(doc, harness_dir / "harness.yaml")

        pipeline_path = harness_dir / "harness.yaml"
        # write_pipeline writes its own file + default binding; reuse just the
        # binding-writing side effect by re-parsing what build_harness produced.
        parsed = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
        h.write_pipeline(harness_dir, parsed)

        config = validate_pipeline_startup(harness_dir, pipeline_path)
        assert config.id == "three-node"

        store = h.make_store(harness_dir)
        identity_store = h.make_identity_store(harness_dir)
        h.register(store, config.id)
        branch = identity_store.get_or_create_branch(config.id, "main")
        run = identity_store.create_run(
            pipeline_id=config.id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        run_pipeline(
            config.id,
            pipeline_path,
            harness_dir,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )

        node_runs = identity_store.list_node_runs(run["id"])
        outputs_by_short_id = {
            (row["short_id"] or row["node_id"]): harness_mod._extract_output_text(row["output"])
            for row in node_runs
            if row["output"] is not None
        }
        assert outputs_by_short_id["replay_a"] == "RECORDED-A"
        assert "a" not in outputs_by_short_id

        recorded = harness_mod.recorded_outputs(harness_dir / "identity.db", run["id"])
        assert recorded["replay_a"] == "RECORDED-A"
        assert recorded["b"] == "B"
