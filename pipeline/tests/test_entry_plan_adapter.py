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

"""The entry-plan adapter derives a start's plan from the probe and the caller (REQ-PIPELINE-136 AC-003, AC-004).

Every node is a script, so no model is called.
"""

import json
import subprocess
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.entry_plan import EntryPlanRefusal
from artalized_pipeline.entry_plan_adapter import PROBE_ALWAYS, build_entry_plan


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@t", *arguments],
        check=True,
        capture_output=True,
    )


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    h.write_model_mapping(root)
    (root / "seed.txt").write_text("seed")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "initial")
    return root


def _nodes() -> dict:
    return {
        "first": {
            "type": "script",
            "script": 'printf \'{"value": "v"}\' > "$ARTALIZED_OUTPUT_FILE"',
            "outputs": {"value": {"type": "string"}},
        },
        "second": {
            "type": "script",
            "script": "echo second",
            "input": {"x": "${nodes.first.value}"},
            "outputs": {"output": "stdout"},
        },
    }


def _build(workspace: Path, config: dict, **options):
    path = h.write_pipeline(workspace, config)
    return build_entry_plan(
        workspace_root=workspace,
        pipeline_path=path,
        exec_root=workspace,
        inputs={},
        invocation_context=None,
        probe_timeout_seconds=20,
        **options,
    )


def _probe_script(document: dict) -> str:
    return f"cat <<'JSON'\n{json.dumps(document)}\nJSON\n"


class TestAPipelineWithAProbe:
    def test_the_done_node_is_assumed_and_the_next_one_is_the_entry(self, workspace):
        config = h.minimal_pipeline(_nodes())
        document = {
            "schema_version": 1,
            "nodes": {
                "first": {
                    "state": "done",
                    "outputs": {"value": "from-probe"},
                    "evidence": [{"kind": "file", "locator": "seed.txt", "note": "seed"}],
                },
                "second": {"state": "not_done"},
            },
            "contradictions": [],
        }
        config["pipeline"]["state_probe"] = {"script": _probe_script(document)}

        built = _build(workspace, config, probe_mode=PROBE_ALWAYS, from_state=True)

        assert built.refusal_code is None, built.refusal_message
        assert built.plan.entry_nodes == ("second",)
        assert built.plan.assumed["first"].outputs == {"value": "from-probe"}
        assert built.consulted_probe is True


class TestAPipelineWithoutAProbe:
    def test_an_always_consulted_start_with_no_plan_is_refused_as_having_no_probe(self, workspace):
        config = h.minimal_pipeline(_nodes())

        built = _build(workspace, config, probe_mode=PROBE_ALWAYS, from_state=True)

        assert built.refusal_code is EntryPlanRefusal.NO_STATE_PROBE
        assert built.refusal_nodes == ["first"]


class TestContradictingArtifacts:
    def test_a_done_node_reading_from_a_node_that_runs_is_refused(self, workspace):
        config = h.minimal_pipeline(_nodes())
        document = {
            "schema_version": 1,
            "nodes": {
                "first": {"state": "not_done"},
                "second": {
                    "state": "done",
                    "outputs": {"output": "x"},
                    "evidence": [{"kind": "file", "locator": "seed.txt", "note": "seed"}],
                },
            },
            "contradictions": [],
        }
        config["pipeline"]["state_probe"] = {"script": _probe_script(document)}

        built = _build(workspace, config, probe_mode=PROBE_ALWAYS, from_state=True)

        assert built.refusal_code is EntryPlanRefusal.STATE_CONTRADICTION
        assert built.refusal_nodes == ["first", "second"]


class TestAContinuationOfAFailedRun:
    def test_a_nested_pipeline_that_never_ran_is_run_from_its_start_without_its_probe(
        self, workspace
    ):
        undecided_probe = {"schema_version": 1, "nodes": {}, "contradictions": []}
        callee = {
            "pipeline": {
                "id": "child",
                "nodes": {"only": {"type": "script", "script": "echo child"}},
                "state_probe": {"script": _probe_script(undecided_probe)},
            }
        }
        pipelines = workspace / ".artalized" / "pipelines"
        pipelines.mkdir(parents=True)
        (pipelines / "child.yaml").write_text(yaml.dump(callee))
        parent = h.minimal_pipeline(
            {
                "first": {
                    "type": "script",
                    "script": "exit 1",
                    "outputs": {"value": {"type": "string"}},
                },
                "call": {
                    "type": "pipeline",
                    "pipeline": "child",
                    "input": {"x": "${nodes.first.value}"},
                },
            }
        )
        pipeline_path = h.write_pipeline(workspace, parent)
        store = h.make_identity_store(workspace)
        branch = store.get_or_create_branch("test-pipeline", "main")
        source = store.create_run("test-pipeline", branch["id"], "api", "snapshot")
        store.transition_run(source["id"], "running")
        with pytest.raises(Exception):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                workspace,
                h.make_store(workspace),
                run_id=source["id"],
                identity_store=store,
                hitl_db_path=workspace / "identity.db",
            )
        store.transition_run(source["id"], "failed", failure_reason="first failed")

        built = _build(
            workspace,
            parent,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source["id"],
        )

        assert built.undecided == []
        assert built.refusal_code is None, built.refusal_message
        assert built.consulted_probe is False
        assert {item["node_id"]: item["decision"] for item in built.decisions} == {
            "first": "rerun",
            "call": "rerun",
        }

    def test_a_producer_its_when_gate_skipped_does_not_contradict_a_done_node(self, workspace):
        """The done node changed since the source run, so the probe decides it; the announcement it
        reads was skipped by its own gate and is skipped again, so the continuation starts."""

        def config(built_by: str) -> dict:
            document = h.minimal_pipeline(
                {
                    "announce": {
                        "type": "script",
                        "script": "echo announced",
                        "when": "config.announce",
                        "when_false": "continue",
                        "outputs": {"output": "stdout"},
                    },
                    "build": {
                        "type": "script",
                        "script": f"echo {built_by} >> built",
                        "input": {"after": "${nodes.announce.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "publish": {
                        "type": "script",
                        "script": "test -f allowed",
                        "input": {"x": "${nodes.build.output}"},
                    },
                }
            )
            done = {
                "state": "done",
                "outputs": {"output": "x"},
                "evidence": [{"kind": "file", "locator": "seed.txt", "note": "seed"}],
            }
            document["pipeline"]["state_probe"] = {
                "script": _probe_script(
                    {
                        "schema_version": 1,
                        "nodes": {"build": done, "publish": {"state": "not_done"}},
                        "contradictions": [],
                    }
                )
            }
            return document

        (workspace / ".artalized" / "config.json").write_text('{"announce": false}')
        # The run stores live in the workspace here; the probe must not see their writes as changes.
        (workspace / ".git" / "info" / "exclude").write_text("*.db*\n")
        store = h.make_identity_store(workspace)
        branch = store.get_or_create_branch("test-pipeline", "main")

        def execute(run_id: str, path: Path) -> None:
            store.transition_run(run_id, "running")
            run_pipeline(
                "test-pipeline",
                path,
                workspace,
                h.make_store(workspace),
                run_id=run_id,
                identity_store=store,
                hitl_db_path=workspace / "identity.db",
            )

        source = store.create_run("test-pipeline", branch["id"], "api", "snapshot")["id"]
        with pytest.raises(Exception):
            execute(source, h.write_pipeline(workspace, config("source")))
        store.transition_run(source, "failed", failure_reason="publish failed")

        built = _build(
            workspace,
            config("changed"),
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source,
        )

        assert built.refusal_code is None, built.refusal_message
        assert built.plan.entry_nodes == ("publish",)

        (workspace / "allowed").touch()
        continuation = store.create_run(
            "test-pipeline",
            branch["id"],
            "api",
            "snapshot",
            parent_run_id=source,
            is_continuation=True,
        )["id"]
        store.record_entry_plan(continuation, built.to_record())
        execute(continuation, h.write_pipeline(workspace, config("changed")))

        assert (workspace / "built").read_text().split() == ["source"]
        assert {row["node_id"]: row["status"] for row in store.list_node_runs(continuation)} == {
            "announce": "skipped",
            "build": "completed",
            "publish": "completed",
        }
