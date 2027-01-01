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

"""REQ-EXTENSION-084: the Agent Watchdog starts a bound repair pipeline.

Every run below executes real scripts through the real engine: the failing node,
the repair pipeline the watchdog starts and the patched re-run all go through
`runner.execute_node`. The repair pipeline here is a small fixture that writes a
patched copy of the failed script into the directory the engine names, standing
in for the acme-ops `node-repair` pipeline (whose own tests live in that
repository). Nothing goes through stub dispatch.
"""

import hashlib
import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.patched_assets import (
    patched_copy_directory,
    repair_directory,
    repair_evidence_path,
    repair_finding_path,
)
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_repair import (
    BOUNDED_INPUT_MAX_BYTES,
    REPAIR_INPUT_NAMES,
    bounded_text,
)

PIPELINE_ID = "test-pipeline"
INSTALLED_SCRIPT = "echo installed-broken >&2\nexit 1\n"
PATCHED_SCRIPT = "echo repaired-output\n"
STILL_BROKEN_SCRIPT = "echo still-broken >&2\nexit 3\n"

# Writes the patched copy named by `patched_copy_dir`, records every input the
# engine passed, and writes a finding file beside the copy as node repair does.
# The body of the patched script is chosen by attempt so a test can fail the first
# attempt's re-run and pass a later one.
PUBLISH_SCRIPT = r"""
set -eu
mkdir -p "$ARTALIZED_INPUT_patched_copy_dir"
case "$ARTALIZED_INPUT_attempt_number" in
  1) body="$FIRST_BODY" ;;
  *) body="$LATER_BODY" ;;
esac
printf '%s\n' "$body" > "$ARTALIZED_INPUT_patched_copy_dir/flaky.sh"
chmod +x "$ARTALIZED_INPUT_patched_copy_dir/flaky.sh"
mkdir -p "$(dirname "$ARTALIZED_INPUT_finding_path")"
printf '{"finding":"written"}' > "$ARTALIZED_INPUT_finding_path"
cp "$ARTALIZED_INPUT_FILE" "$CAPTURE_PATH.$ARTALIZED_INPUT_attempt_number"
"""


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_script(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(0o755)
    return path


def _repair_inputs_declaration() -> dict:
    return {
        name: {"type": "text", "label": name, "source": "external"} for name in REPAIR_INPUT_NAMES
    }


def _write_repair_pipeline(
    workspace: Path,
    *,
    publishes: bool = True,
    first_body: str = PATCHED_SCRIPT,
    later_body: str | None = None,
    declared_inputs: dict | None = None,
    extra: dict | None = None,
) -> Path:
    capture = workspace / "captured-inputs.json"
    body = PUBLISH_SCRIPT if publishes else "echo nothing-to-publish\n"
    script = (
        f"FIRST_BODY={_shell_quote(first_body)}\n"
        f"LATER_BODY={_shell_quote(later_body if later_body is not None else first_body)}\n"
        f"CAPTURE_PATH={_shell_quote(str(capture))}\n{body}"
    )
    publish_inputs = {name: f"${{pipeline.{name}}}" for name in REPAIR_INPUT_NAMES}
    config = {
        "id": "repair-fixture",
        "inputs": declared_inputs if declared_inputs is not None else _repair_inputs_declaration(),
        "nodes": {
            "begin": {"type": "start", "run_lane": "main"},
            "publish": {
                "type": "script",
                "script": script,
                "input": publish_inputs,
                "outputs": {"output": "stdout"},
            },
        },
    }
    config.update(extra or {})
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    path = pipelines / "repair-fixture.yaml"
    path.write_text(yaml.dump({"pipeline": config}))
    return path


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def _build_workspace(
    workspace: Path, *, watchdog: dict | None = None, with_downstream: bool = True
) -> Path:
    installed = _write_script(workspace / "scripts" / "flaky.sh", INSTALLED_SCRIPT)
    nodes: dict[str, dict] = {
        "flaky": {
            "type": "script",
            "script": "scripts/flaky.sh",
            "outputs": {"output": "stdout"},
            "input": {"sample": "${pipeline.sample}"},
        }
    }
    if with_downstream:
        nodes["after"] = {
            "type": "script",
            "script": "cat",
            "input": {"upstream_output": "${nodes.flaky.output}"},
        }
    h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            nodes,
            inputs={
                "sample": {"type": "text", "label": "sample", "source": "external", "default": "x"}
            },
            watchdog=watchdog or {"pipeline": "repair-fixture", "max_attempts": 2},
        ),
    )
    return installed


def _start_run(workspace: Path):
    store = h.make_store(workspace)
    h.register(store, PIPELINE_ID)
    identity_store = h.make_identity_store(workspace)
    branch = identity_store.get_or_create_branch(PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run["id"]


def _run(workspace: Path):
    store, identity_store, run_id = _start_run(workspace)
    result = run_pipeline(
        PIPELINE_ID,
        workspace / "pipeline.yaml",
        workspace,
        store,
        run_id=run_id,
        identity_store=identity_store,
    )
    return result, store, identity_store, run_id


def _run_expecting_failure(workspace: Path):
    store, identity_store, run_id = _start_run(workspace)
    with pytest.raises(NodeExecutionError):
        run_pipeline(
            PIPELINE_ID,
            workspace / "pipeline.yaml",
            workspace,
            store,
            run_id=run_id,
            identity_store=identity_store,
        )
    return store, identity_store, run_id


def _startup_error(workspace: Path) -> str:
    with pytest.raises(PipelineStartupError) as raised:
        validate_pipeline_startup(workspace, workspace / "pipeline.yaml")
    return str(raised.value)


class TestStartupValidation:
    """AC-001: the pipeline binding is validated at startup, never when a node first fails."""

    def test_a_watchdog_naming_a_resolvable_repair_pipeline_starts(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path)

        config = validate_pipeline_startup(tmp_path, tmp_path / "pipeline.yaml")

        assert config.watchdog is not None
        assert config.watchdog.pipeline == "repair-fixture"
        assert config.watchdog.skill == ""

    def test_a_watchdog_naming_both_a_skill_and_a_pipeline_is_refused(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog={"skill": "recovery", "pipeline": "repair-fixture"})

        assert "exactly one of 'skill' and 'pipeline'" in _startup_error(tmp_path)

    def test_a_watchdog_naming_neither_is_refused(self, tmp_path):
        _build_workspace(tmp_path, watchdog={"enabled": True})

        assert "exactly one of 'skill'" in _startup_error(tmp_path)

    def test_a_repair_pipeline_that_cannot_be_found_is_refused_naming_it(self, tmp_path):
        _build_workspace(tmp_path, watchdog={"pipeline": "no-such-repair"})

        message = _startup_error(tmp_path)

        assert "repair pipeline 'no-such-repair' not found" in message

    def test_a_repair_pipeline_missing_repair_inputs_is_refused_naming_them(self, tmp_path):
        declared = _repair_inputs_declaration()
        del declared["repair_dir"]
        del declared["finding_path"]
        _write_repair_pipeline(tmp_path, declared_inputs=declared)
        _build_workspace(tmp_path)

        message = _startup_error(tmp_path)

        assert "does not declare the repair inputs repair_dir, finding_path" in message

    def test_a_repair_pipeline_requiring_an_input_the_engine_does_not_supply_is_refused(
        self, tmp_path
    ):
        declared = _repair_inputs_declaration()
        declared["operator_note"] = {"type": "text", "label": "note", "source": "external"}
        _write_repair_pipeline(tmp_path, declared_inputs=declared)
        _build_workspace(tmp_path)

        assert "requires inputs the engine does not supply: operator_note" in _startup_error(
            tmp_path
        )

    def test_a_repair_pipeline_declaring_its_own_watchdog_is_refused(self, tmp_path):
        _write_repair_pipeline(tmp_path, extra={"watchdog": {"skill": "recovery"}})
        _build_workspace(tmp_path)

        assert "must not declare a watchdog of its own" in _startup_error(tmp_path)


class TestRepairPipelineRecovery:
    """AC-001 and AC-003: the engine starts the pipeline, re-runs the node and continues."""

    def test_the_pipeline_receives_the_failed_nodes_evidence_as_typed_inputs(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)

        _result, _store, identity_store, run_id = _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        flaky_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        )
        assert set(captured) == set(REPAIR_INPUT_NAMES)
        assert captured["pipeline_id"] == PIPELINE_ID
        assert captured["node_id"] == "flaky"
        assert captured["node_type"] == "script"
        assert captured["run_id"] == run_id
        assert captured["failed_node_run_id"] == flaky_run["id"]
        assert "installed-broken" in captured["failure_reason"]
        assert json.loads(captured["node_inputs"]) == {"sample": "x"}
        assert json.loads(captured["source_paths"]) == {
            "script": str(installed.resolve()),
            "context": None,
            "contract": None,
        }
        assert captured["patched_copy_dir"] == str(
            patched_copy_directory(tmp_path, run_id, "flaky")
        )
        assert captured["repair_dir"] == str(repair_directory(tmp_path, run_id, "flaky"))
        assert captured["finding_path"] == str(repair_finding_path(tmp_path, run_id, "flaky"))
        assert captured["attempt_number"] == "1"
        assert captured["max_attempts"] == "2"
        assert captured["previous_attempt_note"] == ""

    def test_the_evidence_file_holds_the_whole_failure(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path)

        _result, _store, _identity_store, run_id = _run(tmp_path)

        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert evidence["node_id"] == "flaky"
        assert evidence["resolved_inputs"] == {"sample": "x"}
        assert evidence["declared_output_keys"] == ["output"]
        assert "installed-broken" in evidence["failure_reason"]

    def test_each_installed_file_is_staged_beside_the_evidence_for_the_repair_scripts(
        self, tmp_path
    ):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)

        _result, _store, _identity_store, run_id = _run(tmp_path)

        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        staged = Path(evidence["staged_paths"]["script"])
        assert staged != installed
        assert staged.read_text() == INSTALLED_SCRIPT
        assert evidence["staged_paths"]["context"] is None
        assert evidence["staged_paths"]["contract"] is None

    def test_the_patched_rerun_continues_the_run_and_the_installed_script_is_unchanged(
        self, tmp_path
    ):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)
        digest_before = _digest(installed)

        result, store, identity_store, run_id = _run(tmp_path)

        assert "repaired-output" in result
        assert store.get_pipeline(PIPELINE_ID)["status"] != "failed"
        assert _digest(installed) == digest_before
        assert installed.read_text() == INSTALLED_SCRIPT
        assert store.list_incidents(run_id=run_id) == []
        flaky_runs = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        ]
        assert [node_run["status"] for node_run in flaky_runs] == ["completed"]
        detail = json.loads(flaky_runs[0]["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert "watchdog_confidence" not in detail
        assert detail["patched_copy"] == {
            "path": str(patched_copy_directory(tmp_path, run_id, "flaky")),
            "replaced_files": ["flaky.sh"],
        }

    def test_a_later_attempt_recovers_after_the_first_attempts_rerun_failed(self, tmp_path):
        _write_repair_pipeline(tmp_path, first_body=STILL_BROKEN_SCRIPT, later_body=PATCHED_SCRIPT)
        _build_workspace(tmp_path)

        result, store, identity_store, run_id = _run(tmp_path)

        assert "repaired-output" in result
        assert store.list_incidents(run_id=run_id) == []
        second = json.loads((tmp_path / "captured-inputs.json.2").read_text())
        assert second["attempt_number"] == "2"
        assert "patched re-run of node 'flaky' failed" in second["previous_attempt_note"]
        flaky_runs = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        ]
        assert [node_run["status"] for node_run in flaky_runs] == ["completed"]

    def test_a_pipeline_that_publishes_nothing_fails_the_node_and_never_synthesizes_an_output(
        self, tmp_path
    ):
        _write_repair_pipeline(tmp_path, publishes=False)
        _build_workspace(tmp_path)

        store, identity_store, run_id = _run_expecting_failure(tmp_path)

        assert store.get_pipeline(PIPELINE_ID)["status"] == "failed"
        incidents = store.list_incidents(run_id=run_id)
        assert len(incidents) == 1
        assert "published no patched copy for node 'flaky'" in incidents[0]["suggested_fix"]
        assert "confidence gate" not in incidents[0]["suggested_fix"]
        flaky_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        )
        assert flaky_run["status"] == "failed"

    def test_a_repair_pipeline_that_fails_fails_the_node_with_its_cause_in_the_incident(
        self, tmp_path
    ):
        _write_repair_pipeline(tmp_path)
        pipeline_path = tmp_path / ".artalized" / "pipelines" / "repair-fixture.yaml"
        document = yaml.safe_load(pipeline_path.read_text())
        document["pipeline"]["nodes"]["publish"]["script"] = "echo repair-crashed >&2\nexit 9\n"
        pipeline_path.write_text(yaml.dump(document))
        _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        incident = store.list_incidents(run_id=run_id)[0]
        assert "repair pipeline 'repair-fixture' failed" in incident["suggested_fix"]


class TestIncidentRecordsTheAttemptedPatch:
    """AC-005: exhausting the attempt cap leaves the patch on disk and names it in the incident."""

    def test_the_incident_names_the_copy_its_replaced_files_and_the_finding(self, tmp_path):
        _write_repair_pipeline(tmp_path, first_body=STILL_BROKEN_SCRIPT)
        installed = _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        copy_directory = patched_copy_directory(tmp_path, run_id, "flaky")
        finding = repair_finding_path(tmp_path, run_id, "flaky")
        incident = store.list_incidents(run_id=run_id)[0]
        assert incident["attempts"] == 2
        assert f"patched copy at {copy_directory}" in incident["suggested_fix"]
        assert "replaced files: flaky.sh" in incident["suggested_fix"]
        assert f"repair finding written at {finding}" in incident["suggested_fix"]
        assert (copy_directory / "flaky.sh").is_file()
        assert finding.is_file()
        assert installed.read_text() == INSTALLED_SCRIPT

    def test_nothing_files_a_requirement_or_escalates(self, tmp_path):
        _write_repair_pipeline(tmp_path, first_body=STILL_BROKEN_SCRIPT)
        _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        # The one incident is the run's own failure; no further incident, no requirement and no
        # run directory beyond the ones the repair is specified to write.
        assert len(store.list_incidents(run_id=run_id)) == 1
        run_directory = tmp_path / ".artalized" / "runs" / run_id
        assert {entry.name for entry in run_directory.iterdir()} <= {
            "patched",
            "repair",
            "repair-evidence",
            "repair-findings",
        }
        assert not (tmp_path / "requirements").exists()


class TestBoundedInputs:
    """A script input is limited to a per-variable ceiling, so long values are bounded."""

    def test_a_short_value_is_passed_whole(self):
        assert bounded_text("short", evidence_file_hint="evidence.json") == "short"

    def test_a_long_value_is_cut_and_names_the_evidence_file(self):
        value = "é" * (BOUNDED_INPUT_MAX_BYTES * 2)

        bounded = bounded_text(value, evidence_file_hint="evidence.json")

        assert len(bounded.encode("utf-8")) <= BOUNDED_INPUT_MAX_BYTES
        assert "full value in evidence.json" in bounded

    def test_a_failing_node_with_a_large_output_still_reaches_the_repair_pipeline(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)
        installed.write_text("head -c 40000 /dev/zero | tr '\\0' 'x'\necho\nexit 1\n")
        installed.chmod(0o755)

        result, _store, _identity_store, run_id = _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert "repaired-output" in result
        assert len(captured["node_output"].encode("utf-8")) <= BOUNDED_INPUT_MAX_BYTES
        assert len(evidence["output"]) > BOUNDED_INPUT_MAX_BYTES


class TestReferenceDemo:
    """The reference-pack demo runs on the mock profile with no agent and no stub dispatch."""

    def test_the_demo_repairs_its_deploy_script_and_the_run_completes(self, tmp_path):
        reference = Path(__file__).resolve().parents[2] / "packs" / "reference"
        workspace = tmp_path / "workspace"
        (workspace / ".artalized").mkdir(parents=True)
        pipeline_id = "example-watchdog-repair"
        store = h.make_store(workspace)
        store.register_pipeline(pipeline_id, str(workspace))
        identity_store = h.make_identity_store(workspace)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        installed = reference / "scripts" / "flaky-deploy.sh"
        digest_before = _digest(installed)

        result = run_pipeline(
            pipeline_id,
            reference / "pipelines" / "example-watchdog-repair.yaml",
            workspace,
            store,
            run_id=run["id"],
            identity_store=identity_store,
            binding_profile="mock",
            hitl_db_path=workspace / "state.db",
        )

        assert "announce reached" in result
        assert _digest(installed) == digest_before
        deploy_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run["id"])
            if node_run["short_id"] == "deploy"
        )
        detail = json.loads(deploy_run["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert detail["patched_copy"]["replaced_files"] == ["flaky-deploy.sh"]
        assert "patched deploy output" in deploy_run["output"]


class TestReferenceHelperDemo:
    """The wrapper-and-helper reference demo repairs a helper the wrapper runs, with no agent."""

    def test_the_demo_repairs_the_helper_and_leaves_wrapper_and_helper_unchanged(self, tmp_path):
        reference = Path(__file__).resolve().parents[2] / "packs" / "reference"
        workspace = tmp_path / "workspace"
        (workspace / ".artalized").mkdir(parents=True)
        pipeline_id = "example-watchdog-helper-repair"
        store = h.make_store(workspace)
        store.register_pipeline(pipeline_id, str(workspace))
        identity_store = h.make_identity_store(workspace)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        wrapper = reference / "scripts" / "wrapped-deploy.sh"
        helper = reference / "scripts" / "wrapped-deploy-helper.sh"
        digests_before = (_digest(wrapper), _digest(helper))

        result = run_pipeline(
            pipeline_id,
            reference / "pipelines" / "example-watchdog-helper-repair.yaml",
            workspace,
            store,
            run_id=run["id"],
            identity_store=identity_store,
            binding_profile="mock",
            hitl_db_path=workspace / "state.db",
        )

        assert "announce reached" in result
        assert (_digest(wrapper), _digest(helper)) == digests_before
        deploy_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run["id"])
            if node_run["short_id"] == "deploy"
        )
        detail = json.loads(deploy_run["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert detail["patched_copy"]["replaced_files"] == ["wrapped-deploy-helper.sh"]
        assert "patched helper output" in deploy_run["output"]
