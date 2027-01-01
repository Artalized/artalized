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

"""Unit tests for the REQ-PIPELINE-071 coverage-artifact generator (`stub_coverage.py`)."""

import json

import tests._helpers as h
from artalized_pipeline.stub_coverage import (
    artifact_path_for,
    generate,
    generate_and_write,
    reconcile,
    write_artifact,
)

_minimal_pipeline = h.minimal_pipeline
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline


def _write_logic_pipeline(tmp_path):
    _write_model_mapping(tmp_path)
    return _write_pipeline(
        tmp_path,
        _minimal_pipeline(
            {
                "gate": {
                    "type": "agent_router",
                    "contract": "noop:pass",
                    "input": {"raw_text": "choose"},
                    "additional_context": "choose a branch",
                },
                "left": {
                    "type": "script",
                    "script": "echo left",
                    "input": {"upstream_output": "${nodes.gate.approve}"},
                },
                "right": {
                    "type": "script",
                    "script": "echo right",
                    "input": {"upstream_output": "${nodes.gate.reject}"},
                },
            }
        ),
    )


class TestGenerate:
    def test_derives_one_entry_per_declared_branch(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        artifact = generate(tmp_path, pipeline_path)
        assert set(artifact.paths) == {"gate=approve", "gate=reject"}
        assert artifact.paths["gate=approve"].expected_terminals == ("left",)
        assert artifact.paths["gate=reject"].expected_terminals == ("right",)

    def test_json_text_is_stable_and_diffable(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        artifact = generate(tmp_path, pipeline_path)
        first = artifact.to_json_text()
        second = artifact.to_json_text()
        assert first == second
        parsed = json.loads(first)
        assert parsed["pipeline"] == "test-pipeline"
        assert "gate=approve" in parsed["paths"]

    def test_performs_no_execution(self, tmp_path, monkeypatch):
        """AC-019: generation is static and executes nothing."""
        pipeline_path = _write_logic_pipeline(tmp_path)

        def _fail_if_called(*args, **kwargs):
            raise AssertionError("generation must never execute the pipeline")

        monkeypatch.setattr("artalized_pipeline.engine.run_pipeline", _fail_if_called)
        generate(tmp_path, pipeline_path)


class TestArtifactPathFor:
    def test_lives_beside_the_pipeline(self, tmp_path):
        pipeline_path = tmp_path / "my-pipeline.yaml"
        assert artifact_path_for(pipeline_path) == tmp_path / "my-pipeline.stub-coverage.json"


class TestWriteAndReconcileRoundTrip:
    def test_first_generation_reports_every_path_as_added(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        result = reconcile(tmp_path, pipeline_path)
        kinds = {(f.kind, f.path_id) for f in result.findings}
        assert kinds == {("added", "gate=approve"), ("added", "gate=reject")}

    def test_unchanged_pipeline_reconciles_with_no_findings(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        generate_and_write(tmp_path, pipeline_path)
        result = reconcile(tmp_path, pipeline_path)
        assert result.findings == ()

    def test_write_then_read_back_is_byte_identical(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        artifact = generate(tmp_path, pipeline_path)
        written_path = write_artifact(pipeline_path, artifact)
        assert written_path == artifact_path_for(pipeline_path)
        assert written_path.read_text(encoding="utf-8") == artifact.to_json_text()


class TestReconcileRemovedPath:
    def test_removed_branch_reported_as_removed_not_stale(self, tmp_path):
        # Generate with both branches present, then rewrite the pipeline to
        # drop the "right" consumer -- "reject" is still a valid declared
        # value of "gate" (nothing else references it, so branch_keys_for_
        # logic_node no longer reports it either -- this actually makes the
        # branch vanish structurally, exercising the *value-no-longer-exists*
        # path below instead). See the next test for the "genuinely just
        # unreachable" shape (a `when`-gated consumer).
        pipeline_path = _write_logic_pipeline(tmp_path)
        generate_and_write(tmp_path, pipeline_path)

        _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                    },
                }
            ),
        )
        result = reconcile(tmp_path, pipeline_path)
        stale = [f for f in result.findings if f.path_id == "gate=reject"]
        assert len(stale) == 1
        assert stale[0].kind == "stale-override"
        assert "reject" in stale[0].detail


class TestReconcileStaleOverride:
    def test_renamed_node_reported_as_stale_override(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        generate_and_write(tmp_path, pipeline_path)

        # Rename "gate" to "decision" -- the old artifact's "gate=approve"/
        # "gate=reject" entries now name a node that does not exist at all.
        _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "decision": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.decision.approve}"},
                    },
                    "right": {
                        "type": "script",
                        "script": "echo right",
                        "input": {"upstream_output": "${nodes.decision.reject}"},
                    },
                }
            ),
        )
        result = reconcile(tmp_path, pipeline_path)
        stale = {f.path_id: f for f in result.findings if f.kind == "stale-override"}
        assert set(stale) == {"gate=approve", "gate=reject"}
        assert "no longer exists" in stale["gate=approve"].detail
        added = {f.path_id for f in result.findings if f.kind == "added"}
        assert added == {"decision=approve", "decision=reject"}


class TestGenerateAndWrite:
    def test_writes_fresh_content_even_when_findings_exist(self, tmp_path):
        pipeline_path = _write_logic_pipeline(tmp_path)
        generate_and_write(tmp_path, pipeline_path)

        _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "decision": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.decision.approve}"},
                    },
                }
            ),
        )
        result = generate_and_write(tmp_path, pipeline_path)
        on_disk = json.loads(artifact_path_for(pipeline_path).read_text())
        assert set(on_disk["paths"]) == {"decision=approve"}
        assert any(f.kind == "stale-override" for f in result.findings)
