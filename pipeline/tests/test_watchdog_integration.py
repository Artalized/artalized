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

"""REQ-PIPELINE-123: a pipeline-bound watchdog names an integration pipeline.

The engine validates the reference at startup and marks a proven repair (a passing
patched re-run with a written finding) on the recovered node run. It never starts the
integration run itself: the server reads the marker. Every run below executes real
scripts through the real engine, with the repair and integration pipelines as small
fixtures under the test workspace.
"""

import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.patched_assets import repair_finding_path
from artalized_pipeline.watchdog_repair import INTEGRATION_FINDING_INPUT
from tests.test_watchdog_repair_pipeline import (
    PIPELINE_ID,
    _build_workspace,
    _run,
    _run_expecting_failure,
    _startup_error,
    _write_repair_pipeline,
)

INTEGRATION_REFERENCE = "fixture-ops:integrate"
FINDING_LINE = """printf '{"finding":"written"}' > "$ARTALIZED_INPUT_finding_path\""""


def _write_integration_pipeline(
    workspace: Path, *, declared_inputs: dict | None = None, pack: str = "fixture-ops"
) -> Path:
    inputs = (
        declared_inputs
        if declared_inputs is not None
        else {INTEGRATION_FINDING_INPUT: {"type": "text", "label": "finding", "source": "external"}}
    )
    config = {
        "id": "integrate",
        "inputs": inputs,
        "nodes": {
            "begin": {"type": "start", "run_lane": "main"},
            "integrate": {"type": "script", "script": "echo integrated\n"},
        },
    }
    pipelines = workspace / ".artalized" / "packs" / pack / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    path = pipelines / "integrate.yaml"
    path.write_text(yaml.dump({"pipeline": config}))
    return path


def _watchdog_block(integration: str | None = INTEGRATION_REFERENCE, **extra) -> dict:
    block: dict = {"pipeline": "repair-fixture", "max_attempts": 1, **extra}
    if integration is not None:
        block["integration"] = integration
    return block


def _flaky_output_detail(identity_store, run_id: str) -> dict | None:
    node_run = next(
        node_run
        for node_run in identity_store.list_node_runs(run_id)
        if node_run["node_id"] == "flaky"
    )
    raw_detail = node_run["output_detail"]
    return json.loads(raw_detail) if raw_detail else None


def _edit_the_repair_script(workspace: Path, old: str, new: str) -> None:
    path = workspace / ".artalized" / "pipelines" / "repair-fixture.yaml"
    document = yaml.safe_load(path.read_text())
    node = document["pipeline"]["nodes"]["publish"]
    assert old in node["script"]
    node["script"] = node["script"].replace(old, new)
    path.write_text(yaml.dump(document))


class TestIntegrationStartupValidation:
    """AC-001: the integration reference is validated at startup, not at the first repair."""

    def test_a_resolvable_integration_pipeline_declaring_finding_path_starts(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        config = validate_pipeline_startup(tmp_path, tmp_path / "pipeline.yaml")

        assert config.watchdog is not None
        assert config.watchdog.integration == INTEGRATION_REFERENCE

    def test_a_watchdog_without_the_field_starts_with_no_integration(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block(integration=None))

        config = validate_pipeline_startup(tmp_path, tmp_path / "pipeline.yaml")

        assert config.watchdog is not None
        assert config.watchdog.integration == ""

    def test_an_integration_pipeline_that_cannot_be_found_is_refused_naming_it(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block("fixture-ops:no-such-pipeline"))

        message = _startup_error(tmp_path)

        assert "integration pipeline 'fixture-ops:no-such-pipeline' not found" in message

    def test_an_integration_pipeline_without_finding_path_is_refused(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _write_integration_pipeline(tmp_path, declared_inputs={})
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        message = _startup_error(tmp_path)

        assert "does not declare the 'finding_path' input" in message

    def test_an_integration_pipeline_requiring_another_input_is_refused(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        declared = {
            INTEGRATION_FINDING_INPUT: {"type": "text", "label": "finding", "source": "external"},
            "operator_note": {"type": "text", "label": "note", "source": "external"},
        }
        _write_integration_pipeline(tmp_path, declared_inputs=declared)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        message = _startup_error(tmp_path)

        assert "requires inputs the server does not supply: operator_note" in message

    @pytest.mark.parametrize("reference", ["integrate", "fixture-ops:", ":integrate"])
    def test_a_reference_that_is_not_pack_qualified_is_refused(self, tmp_path, reference):
        _write_repair_pipeline(tmp_path)
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block(reference))

        assert "must be a '<pack>:<id>' pipeline reference" in _startup_error(tmp_path)

    def test_an_integration_on_a_skill_binding_is_refused(self, tmp_path):
        _write_integration_pipeline(tmp_path)
        _build_workspace(
            tmp_path, watchdog={"skill": "recovery", "integration": INTEGRATION_REFERENCE}
        )

        message = _startup_error(tmp_path)

        assert "'integration' needs a 'pipeline' binding" in message

    def test_a_skill_binding_without_the_field_is_not_affected(self, tmp_path):
        _build_workspace(tmp_path, watchdog={"skill": "recovery"})

        try:
            validate_pipeline_startup(tmp_path, tmp_path / "pipeline.yaml")
        except PipelineStartupError as exc:
            assert "integration" not in str(exc)


class TestRepairFindingMarker:
    """AC-002 and AC-004 (engine half): only a proven repair with a finding is marked."""

    def test_a_proven_repair_with_a_finding_marks_the_recovered_node_run(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        _result, _store, identity_store, run_id = _run(tmp_path)

        detail = _flaky_output_detail(identity_store, run_id)
        finding = repair_finding_path(tmp_path, run_id, "flaky")
        assert finding.is_file()
        assert detail["recovered_by_watchdog"] is True
        assert detail["repair_finding"] == {
            "path": str(finding),
            "integration_pipeline": INTEGRATION_REFERENCE,
        }

    def test_a_proven_repair_without_the_field_records_no_marker(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block(integration=None))

        _result, _store, identity_store, run_id = _run(tmp_path)

        detail = _flaky_output_detail(identity_store, run_id)
        assert detail["recovered_by_watchdog"] is True
        assert "repair_finding" not in detail

    def test_a_proven_repair_whose_pipeline_wrote_no_finding_records_no_marker(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _edit_the_repair_script(tmp_path, FINDING_LINE, "true")
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        _result, _store, identity_store, run_id = _run(tmp_path)

        detail = _flaky_output_detail(identity_store, run_id)
        assert detail["recovered_by_watchdog"] is True
        assert "repair_finding" not in detail

    def test_a_failed_patched_rerun_fails_the_node_with_no_marker(self, tmp_path):
        _write_repair_pipeline(tmp_path, first_body="echo still-broken >&2\nexit 3\n")
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        _store, identity_store, run_id = _run_expecting_failure(tmp_path)

        detail = _flaky_output_detail(identity_store, run_id)
        assert detail is None or "repair_finding" not in detail

    def test_a_refused_patched_copy_fails_the_node_with_no_marker(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        _edit_the_repair_script(
            tmp_path,
            FINDING_LINE,
            FINDING_LINE + '\nprintf x > "$ARTALIZED_INPUT_patched_copy_dir/helper.sh"',
        )
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        store, identity_store, run_id = _run_expecting_failure(tmp_path)

        assert "patched copy refused" in store.list_incidents(run_id=run_id)[0]["suggested_fix"]
        node_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        )
        assert node_run["status"] == "failed"
        assert "repair_finding" not in (node_run["output_detail"] or "")

    def test_a_declined_node_publishes_no_patch_and_records_no_marker(self, tmp_path):
        _write_repair_pipeline(tmp_path, publishes=False)
        _write_integration_pipeline(tmp_path)
        _build_workspace(tmp_path, watchdog=_watchdog_block())

        store, identity_store, run_id = _run_expecting_failure(tmp_path)

        assert store.get_pipeline(PIPELINE_ID)["status"] == "failed"
        assert all(
            "repair_finding" not in (node_run["output_detail"] or "")
            for node_run in identity_store.list_node_runs(run_id)
        )
