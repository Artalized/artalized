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

"""REQ-PIPELINE-123: the server starts the integration pipeline for a proven repair.

State is seeded the way a finished engine run leaves it (a completed node run whose
`output_detail` carries the `repair_finding` marker); the launcher is injected, so no
engine or subprocess is involved.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from artalized_server.repair_integration import (
    REASON_FINDING_MISSING,
    REASON_INTERRUPTED,
    REASON_SETTING_OFF,
    IntegrationRequest,
    RepairFinding,
    RepairIntegrationService,
)
from artalized_server.run_start_gate import RunStartGate
from tests.run_audit_world import World

INTEGRATION_REFERENCE = "reference:example-watchdog-integrate"
INTEGRATION_CONFIG = "reference:pipelines/example-watchdog-integrate.yaml"


class Harness:
    """A seeded world plus a service whose launcher records the requests it receives."""

    def __init__(self, tmp_path: Path, *, enabled: bool = True, register: bool = True) -> None:
        self.world = World(tmp_path, register_auditor=False)
        self.integration = (
            self.world.registry.register(str(self.world.workspace), INTEGRATION_CONFIG)
            if register
            else None
        )
        self.launched: list[IntegrationRequest] = []
        self.drop = False
        self.changes: list[tuple[str, str, dict]] = []
        self.enabled = enabled
        self.service = self.new_service()

    def new_service(self) -> RepairIntegrationService:
        return RepairIntegrationService(
            self.world.monitor,
            self.world.registry,
            runner=None,
            db_path=self.world.db_path,
            enabled=self.enabled,
            launcher=self.launch,
            on_integration_changed=self.record_change,
            start_gate=RunStartGate(),
        )

    async def launch(self, request: IntegrationRequest) -> str | None:
        self.launched.append(request)
        if self.drop:
            return None
        return (
            self.world.monitor.activate_for_trigger(
                pipeline_id=request.pipeline_id,
                workspace_path=request.workspace_path,
                pipeline_config=request.pipeline_config,
                trigger_source="watchdog_integration",
                inputs={"finding_path": request.finding_path},
                max_retries=0,
            )
            or self.fail_activation()
        )

    @staticmethod
    def fail_activation() -> str:
        raise AssertionError("activation was dropped")

    async def record_change(self, run_id: str, node_run_id: str, integration: dict) -> None:
        self.changes.append((run_id, node_run_id, integration))

    def finding_file(self, name: str = "finding.json") -> Path:
        path = self.world.workspace / ".artalized" / "runs" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"schema_version": 2}')
        return path

    def recovered_run(
        self,
        finding: Path | None,
        *,
        status: str = "completed",
        pipeline: str = INTEGRATION_REFERENCE,
    ) -> tuple[str, str]:
        """A terminal run holding one recovered node run; `finding` None records no marker."""
        run_id = self.world.make_run()
        detail: dict = {"recovered_by_watchdog": True}
        if finding is not None:
            detail["repair_finding"] = {"path": str(finding), "integration_pipeline": pipeline}
        node_run_id = self.world.node(run_id, "deploy", "script", "hash-deploy")
        self.world.execute(
            "UPDATE node_runs SET output_detail = ?, status = ? WHERE id = ?",
            (json.dumps(detail), status, node_run_id),
        )
        return run_id, node_run_id

    async def settle(self, run_id: str) -> None:
        self.service.on_run_terminal(run_id)
        await self.service.wait_idle()


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


class TestOperatorSetting:
    async def test_with_the_setting_off_nothing_starts_and_the_row_says_why(self, tmp_path):
        harness = Harness(tmp_path, enabled=False)
        finding = harness.finding_file()
        run_id, node_run_id = harness.recovered_run(finding)

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert harness.launched == []
        assert row["status"] == "not_started"
        assert row["reason"] == REASON_SETTING_OFF
        assert finding.read_text() == '{"schema_version": 2}'
        assert harness.changes[0][:2] == (run_id, node_run_id)

    async def test_with_the_setting_on_exactly_one_run_starts_with_the_finding_path(self, harness):
        finding = harness.finding_file()
        run_id, node_run_id = harness.recovered_run(finding)

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert [request.finding_path for request in harness.launched] == [str(finding)]
        assert harness.launched[0].pipeline_id == harness.integration.id
        assert row["status"] == "started"
        assert row["integration_run_id"] is not None
        started = harness.world.monitor.get_run_raw(row["integration_run_id"])
        assert json.loads(started["trigger_metadata"]) == {"finding_path": str(finding)}
        assert started["trigger_source"] == "watchdog_integration"

    async def test_the_recovering_run_is_left_untouched(self, harness):
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)
        before = harness.world.snapshot_run(run_id)

        await harness.settle(run_id)

        assert harness.world.snapshot_run(run_id) == before


class TestAtMostOncePerFinding:
    async def test_a_repeated_terminal_notification_starts_one_run(self, harness):
        run_id, _ = harness.recovered_run(harness.finding_file())

        await harness.settle(run_id)
        await harness.settle(run_id)

        assert len(harness.launched) == 1

    async def test_a_restarted_server_does_not_start_a_second_run(self, harness):
        run_id, _ = harness.recovered_run(harness.finding_file())
        await harness.settle(run_id)

        restarted = harness.new_service()
        await restarted.resume()
        await restarted.wait_idle()

        assert len(harness.launched) == 1

    async def test_a_retry_chain_whose_parent_attempt_holds_the_finding_starts_one_run(
        self, harness
    ):
        finding = harness.finding_file()
        parent_run_id, _ = harness.recovered_run(finding, status="completed")
        branch = harness.world.monitor.get_or_create_branch(harness.world.audited.id, "main")
        retry = harness.world.monitor.create_run(
            harness.world.audited.id, branch["id"], "api", "snap-1", parent_run_id=parent_run_id
        )
        harness.world.monitor.transition_run(retry["id"], "running")
        harness.world.monitor.transition_run(retry["id"], "completed")

        await harness.settle(retry["id"])
        await harness.settle(retry["id"])

        assert len(harness.launched) == 1
        row = harness.world.monitor.get_repair_integration(str(finding))
        assert row["source_run_id"] == parent_run_id

    async def test_two_runs_citing_the_same_finding_path_start_one_run(self, harness):
        finding = harness.finding_file()
        first_run, _ = harness.recovered_run(finding)
        second_run, _ = harness.recovered_run(finding)

        await harness.settle(first_run)
        await harness.settle(second_run)

        assert len(harness.launched) == 1


class TestOfferedFindings:
    """REQ-PIPELINE-109 AC-3: a proven audit patch is offered without an `output_detail` marker."""

    @staticmethod
    def finding_of(harness: Harness, binding_profile: str | None = None) -> RepairFinding:
        """A finding whose source is a run that records no repair, as a replay run does."""
        run_id, node_run_id = harness.recovered_run(None)
        return RepairFinding(
            run_id=run_id,
            node_run_id=node_run_id,
            finding_path=str(harness.finding_file()),
            integration_pipeline=INTEGRATION_REFERENCE,
            binding_profile=binding_profile,
        )

    async def test_a_finding_offered_again_and_after_a_restart_starts_one_run(self, harness):
        finding = self.finding_of(harness)

        harness.service.offer(finding)
        harness.service.offer(finding)
        await harness.service.wait_idle()
        restarted = harness.new_service()
        await restarted.resume()
        restarted.offer(finding)
        await restarted.wait_idle()

        assert [request.finding_path for request in harness.launched] == [finding.finding_path]
        row = harness.world.monitor.get_repair_integration(finding.finding_path)
        assert row["status"] == "started"
        assert row["source_node_run_id"] == finding.node_run_id
        started = harness.world.monitor.get_run_raw(row["integration_run_id"])
        assert json.loads(started["trigger_metadata"]) == {"finding_path": finding.finding_path}

    async def test_with_the_setting_off_an_offered_finding_is_not_started(self, tmp_path):
        harness = Harness(tmp_path, enabled=False)
        finding = self.finding_of(harness)

        harness.service.offer(finding)
        await harness.service.wait_idle()

        row = harness.world.monitor.get_repair_integration(finding.finding_path)
        assert harness.launched == []
        assert row is not None
        assert (row["status"], row["reason"]) == ("not_started", REASON_SETTING_OFF)

    async def test_the_profile_of_the_offer_wins_over_the_one_of_its_run(self, harness):
        finding = self.finding_of(harness, binding_profile="mock")
        harness.world.execute(
            "UPDATE runs SET binding_profile = 'default' WHERE id = ?", (finding.run_id,)
        )

        harness.service.offer(finding)
        await harness.service.wait_idle()

        assert [request.binding_profile for request in harness.launched] == ["mock"]

    async def test_an_offer_that_cannot_be_claimed_is_logged_and_never_raises(
        self, harness, monkeypatch, caplog
    ):
        def locked(**_arguments) -> bool:
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(harness.world.monitor, "claim_repair_integration", locked)

        harness.service.offer(self.finding_of(harness))
        await harness.service.wait_idle()

        assert harness.launched == []
        assert "database is locked" in caplog.text


class TestUnprovenRecoveriesStartNothing:
    async def test_a_node_run_without_the_marker_records_nothing(self, harness):
        run_id, _ = harness.recovered_run(None)

        await harness.settle(run_id)

        assert harness.launched == []
        assert harness.world.monitor.list_repair_integrations_for_run(run_id) == {}

    async def test_a_failed_node_run_with_the_marker_records_nothing(self, harness):
        run_id, _ = harness.recovered_run(harness.finding_file(), status="failed")

        await harness.settle(run_id)

        assert harness.launched == []
        assert harness.world.monitor.list_repair_integrations_for_run(run_id) == {}

    async def test_a_run_with_no_recovery_records_nothing(self, harness):
        run_id = harness.world.make_run()
        harness.world.node(run_id, "deploy", "script", "hash-deploy")

        await harness.settle(run_id)

        assert harness.launched == []

    async def test_a_malformed_marker_records_nothing(self, harness):
        run_id = harness.world.make_run()
        node_run_id = harness.world.node(run_id, "deploy", "script", "hash-deploy")
        harness.world.execute(
            "UPDATE node_runs SET output_detail = ? WHERE id = ?",
            (
                json.dumps({"repair_finding": {"path": "", "integration_pipeline": "nope"}}),
                node_run_id,
            ),
        )

        await harness.settle(run_id)

        assert harness.launched == []
        assert harness.world.monitor.list_repair_integrations_for_run(run_id) == {}


class TestNotStartedReasons:
    async def test_a_finding_no_longer_on_disk_is_not_started(self, harness):
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)
        finding.unlink()

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert (row["status"], row["reason"]) == ("not_started", REASON_FINDING_MISSING)
        assert harness.launched == []

    async def test_an_integration_pipeline_that_is_not_registered_is_not_started(self, tmp_path):
        harness = Harness(tmp_path, register=False)
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert row["status"] == "not_started"
        assert INTEGRATION_REFERENCE in row["reason"]
        assert "not registered" in row["reason"]

    async def test_a_retired_integration_pipeline_is_not_started(self, harness):
        harness.world.execute(
            "UPDATE pipelines SET retired = 1 WHERE id = ?", (harness.integration.id,)
        )
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)

        await harness.settle(run_id)

        assert harness.world.monitor.get_repair_integration(str(finding))["status"] == "not_started"
        assert harness.launched == []

    async def test_a_run_dropped_by_the_concurrency_cap_is_not_started(self, harness):
        harness.drop = True
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert (row["status"], row["integration_run_id"]) == ("not_started", None)
        assert "concurrency cap" in row["reason"]

    async def test_a_launcher_that_raises_settles_the_claim_as_not_started(self, harness):
        async def exploding(request: IntegrationRequest) -> str | None:
            raise RuntimeError("activation exploded")

        harness.service = RepairIntegrationService(
            harness.world.monitor,
            harness.world.registry,
            runner=None,
            db_path=harness.world.db_path,
            enabled=True,
            launcher=exploding,
            start_gate=RunStartGate(),
        )
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)

        await harness.settle(run_id)

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert row["status"] == "not_started"
        assert "activation exploded" in row["reason"]


class TestResumeSettlesInterruptedClaims:
    async def test_a_starting_row_with_no_activated_run_is_marked_not_started(self, harness):
        finding = harness.finding_file()
        run_id, node_run_id = harness.recovered_run(finding)
        harness.world.monitor.claim_repair_integration(
            finding_path=str(finding),
            source_run_id=run_id,
            source_node_run_id=node_run_id,
            integration_pipeline=INTEGRATION_REFERENCE,
        )

        await harness.service.resume()
        await harness.service.wait_idle()

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert (row["status"], row["reason"]) == ("not_started", REASON_INTERRUPTED)
        assert harness.launched == []

    async def test_a_starting_row_whose_run_was_activated_adopts_that_run(self, harness):
        finding = harness.finding_file()
        run_id, node_run_id = harness.recovered_run(finding)
        harness.world.monitor.claim_repair_integration(
            finding_path=str(finding),
            source_run_id=run_id,
            source_node_run_id=node_run_id,
            integration_pipeline=INTEGRATION_REFERENCE,
        )
        activated = harness.world.monitor.activate_for_trigger(
            pipeline_id=harness.integration.id,
            workspace_path=str(harness.world.workspace),
            pipeline_config=INTEGRATION_CONFIG,
            trigger_source="watchdog_integration",
            inputs={"finding_path": str(finding)},
            max_retries=0,
        )

        await harness.service.resume()
        await harness.service.wait_idle()

        row = harness.world.monitor.get_repair_integration(str(finding))
        assert (row["status"], row["integration_run_id"]) == ("started", activated)
        assert harness.launched == []

    async def test_resume_offers_a_terminal_run_whose_finding_was_never_claimed(self, harness):
        finding = harness.finding_file()
        harness.recovered_run(finding)

        await harness.service.resume()
        await harness.service.wait_idle()

        assert len(harness.launched) == 1


class TestWireShape:
    async def test_node_runs_carry_the_integration_object_and_null_otherwise(self, harness):
        finding = harness.finding_file()
        run_id, node_run_id = harness.recovered_run(finding)
        plain_node_run_id = harness.world.node(run_id, "announce", "script", "hash-announce")
        await harness.settle(run_id)

        run = harness.world.monitor.get_run_with_node_runs(run_id, harness.world.project.id)
        by_id = {node_run["id"]: node_run for node_run in run["node_runs"]}

        integration = by_id[node_run_id]["integration"]
        assert set(integration) == {
            "status",
            "pipeline",
            "integration_run_id",
            "reason",
            "finding_path",
        }
        assert integration["status"] == "started"
        assert integration["pipeline"] == INTEGRATION_REFERENCE
        assert integration["finding_path"] == str(finding)
        assert by_id[plain_node_run_id]["integration"] is None

    async def test_a_not_started_integration_reports_its_reason_on_the_node_run(self, tmp_path):
        harness = Harness(tmp_path, enabled=False)
        run_id, node_run_id = harness.recovered_run(harness.finding_file())
        await harness.settle(run_id)

        run = harness.world.monitor.get_run_with_node_runs(run_id, harness.world.project.id)
        integration = next(nr for nr in run["node_runs"] if nr["id"] == node_run_id)["integration"]

        assert integration["status"] == "not_started"
        assert integration["reason"] == REASON_SETTING_OFF
        assert integration["integration_run_id"] is None

    async def test_the_dag_nodes_carry_the_integration_object_and_null_otherwise(self, harness):
        finding = harness.finding_file()
        run_id, _ = harness.recovered_run(finding)
        harness.world.node(run_id, "announce", "script", "hash-announce")
        await harness.settle(run_id)
        snapshot_id = harness.world.monitor.save_dag_snapshot(
            harness.world.audited.id,
            [{"id": "deploy", "type": "script"}, {"id": "announce", "type": "script"}],
            [{"source": "deploy", "target": "announce"}],
        )
        harness.world.execute(
            "UPDATE runs SET dag_snapshot_id = ? WHERE id = ?", (snapshot_id, run_id)
        )

        dag = harness.world.monitor.get_dag_with_states(run_id, harness.world.project.id)

        nodes = {node["id"]: node for node in dag["nodes"]}
        assert nodes["deploy"]["integration"]["status"] == "started"
        assert nodes["deploy"]["integration"]["finding_path"] == str(finding)
        assert nodes["announce"]["integration"] is None


class _RecordingStore:
    """Stands in for the run store: records the activation instead of creating a row."""

    def __init__(self) -> None:
        self.activations: list[dict] = []

    def activate_for_trigger(self, **kwargs) -> str:
        self.activations.append(kwargs)
        return "integration-run"


class _RecordingRunner:
    def __init__(self) -> None:
        self.runs: list[dict] = []

    async def run(self, pipeline_id: str, **kwargs) -> None:
        self.runs.append({"pipeline_id": pipeline_id, **kwargs})


def _integration_request(binding_profile: str | None) -> IntegrationRequest:
    return IntegrationRequest(
        reference=INTEGRATION_REFERENCE,
        workspace_path="/ws",
        pipeline_id="integration-pipeline",
        pipeline_config=INTEGRATION_CONFIG,
        finding_path="/ws/finding.json",
        binding_profile=binding_profile,
    )


class TestIntegrationRunProfile:
    """REQ-BUG-030 AC-001/AC-003: the integration run starts on the recovering run's profile."""

    @pytest.mark.parametrize("stored", ["mock", "default", None])
    async def test_the_launch_passes_the_recovering_runs_stored_profile(self, harness, stored):
        store, runner = _RecordingStore(), _RecordingRunner()
        service = RepairIntegrationService(
            store,
            harness.world.registry,
            runner=runner,
            db_path=harness.world.db_path,
            enabled=True,
            start_gate=RunStartGate(),
        )

        await service._launch_integration(_integration_request(stored))
        await service.wait_idle()

        assert store.activations[0]["binding_profile"] == stored
        assert runner.runs[0]["binding_profile"] == stored

    async def test_the_request_carries_the_recovering_runs_stored_profile(self, harness):
        run_id, _ = harness.recovered_run(harness.finding_file())
        harness.world.execute("UPDATE runs SET binding_profile = 'mock' WHERE id = ?", (run_id,))
        await harness.settle(run_id)

        assert harness.launched[0].binding_profile == "mock"

    async def test_a_legacy_null_profile_is_passed_as_none(self, harness):
        run_id, _ = harness.recovered_run(harness.finding_file())
        await harness.settle(run_id)

        assert harness.launched[0].binding_profile is None
