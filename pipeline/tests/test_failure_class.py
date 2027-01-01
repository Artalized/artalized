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

"""REQ-PIPELINE-113: the Agent Watchdog does not dispatch repair for environmental failures.

Each environmental class is driven by a recorded failure fixture under
``fixtures/failure_classes``. The denied file-write case of run 01a17e72 runs
the whole chain -- the stream parser, the node-run-keyed denial registry and
the terminal-failure funnel -- so the node's failure text, which never names
the denial, is still classified from the agent result's ``permission_denials``.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.failure_diagnostic import (
    ENVIRONMENTAL_FAILURE_CLASSES,
    FAILURE_CLASS_CODE_OR_DEFINITION,
    FAILURE_CLASS_TOOL_PERMISSION_DENIED,
    FailureDiagnostic,
    compose_failure_diagnostic,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import (
    NodeExecutionError,
    _stream_agent_json,
    register_permission_denials,
    take_permission_denials,
)
from artalized_pipeline.sandbox import SandboxPolicy

_FIXTURES = Path(__file__).parent / "fixtures" / "failure_classes"
_WRITE_DENIED_STREAM = _FIXTURES / "write_denied_run_01a17e72.jsonl"
_RECOVERY_NODE_SUFFIX = "__agent_watchdog_recovery"

_TEXT_FIXTURES = sorted(path.name for path in _FIXTURES.glob("*.json"))
_ENVIRONMENTAL_TEXT_FIXTURES = [
    name
    for name in _TEXT_FIXTURES
    if json.loads((_FIXTURES / name).read_text())["expected_class"] != "code_or_definition"
]
_CODE_TEXT_FIXTURES = [name for name in _TEXT_FIXTURES if name not in _ENVIRONMENTAL_TEXT_FIXTURES]


def _load_text_fixture(name: str) -> dict:
    return json.loads((_FIXTURES / name).read_text())


def _write_denied_stream() -> str:
    """The recorded stream, without its header line, as the agent would print it."""
    lines = _WRITE_DENIED_STREAM.read_text().splitlines()
    return "\n".join(lines[1:]) + "\n"


def _compose(failure_text: str, granted=("network", "oauth_session")) -> FailureDiagnostic:
    return compose_failure_diagnostic(
        node_id="n",
        node_type="agent",
        input_schema={},
        received_inputs={},
        output_schema={},
        observed_outputs={},
        granted_capabilities=granted,
        failure_text=failure_text,
    )


class TestRecordedFixtureClassification:
    """AC-001/AC-003: every recorded environmental fixture names its class, whatever was granted."""

    @pytest.mark.parametrize("name", _ENVIRONMENTAL_TEXT_FIXTURES)
    @pytest.mark.parametrize("granted", [(), ("network", "oauth_session")])
    def test_environmental_fixture_names_its_class(self, name, granted):
        fixture = _load_text_fixture(name)

        diagnostic = _compose(fixture["failure_reason"], granted=granted)

        assert diagnostic.failure_class == fixture["expected_class"]
        assert diagnostic.failure_class in ENVIRONMENTAL_FAILURE_CLASSES
        assert diagnostic.configuration_finding is True
        assert diagnostic.configuration_finding_detail

    @pytest.mark.parametrize("name", _CODE_TEXT_FIXTURES)
    def test_code_defect_fixture_matches_no_environmental_class(self, name):
        fixture = _load_text_fixture(name)

        diagnostic = _compose(fixture["failure_reason"])

        assert diagnostic.failure_class == FAILURE_CLASS_CODE_OR_DEFINITION
        assert diagnostic.configuration_finding is False
        assert diagnostic.configuration_finding_detail is None

    def test_structured_denial_wins_over_failure_text(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="missing required output 'report'",
            permission_denials=[
                {"tool_name": "Write", "tool_input": {"file_path": "/workspace/out/report.md"}}
            ],
        )

        assert diagnostic.failure_class == FAILURE_CLASS_TOOL_PERMISSION_DENIED
        assert "Write /workspace/out/report.md" in diagnostic.configuration_finding_detail

    def test_class_round_trips_and_older_payloads_default(self):
        diagnostic = _compose("fatal: Authentication failed for 'https://x/y.git/'")

        restored = FailureDiagnostic.from_dict(diagnostic.to_dict())
        legacy = diagnostic.to_dict()
        del legacy["failure_class"]

        assert restored.failure_class == "git_remote_unavailable"
        assert FailureDiagnostic.from_dict(legacy).failure_class == "sandbox_refusal"
        assert (
            FailureDiagnostic.from_dict({"node_id": "n"}).failure_class
            == FAILURE_CLASS_CODE_OR_DEFINITION
        )


class TestDemoScenario:
    """AC-005: the demo's failing node produces a failure the classifier names."""

    def test_push_release_demo_script_is_a_git_remote_failure(self):
        script = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "push_release_denied.py"

        completed = subprocess.run(
            [sys.executable, str(script)], input="", capture_output=True, text=True, check=False
        )

        diagnostic = _compose(completed.stdout + completed.stderr)
        assert completed.returncode == 128
        assert diagnostic.failure_class == "git_remote_unavailable"


class TestPermissionDenialRegistry:
    """The stream parser stages the result event's denials for the failure funnel."""

    def test_stream_parser_stages_recorded_denials(self, tmp_path):
        take_permission_denials("nr-denied")

        with h.patched_agent_spawn(stdout=_write_denied_stream()):
            asyncio.run(
                _stream_agent_json(
                    ["claude"],
                    policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                    run_id=None,
                    node_run_id="nr-denied",
                    registry=None,
                    chunk_sink=None,
                    workspace_root=tmp_path,
                )
            )

        denials = take_permission_denials("nr-denied")
        assert [denial["tool_name"] for denial in denials] == ["Write"]
        assert take_permission_denials("nr-denied") == ()

    def test_later_invocation_without_denials_clears_the_earlier_ones(self):
        register_permission_denials("nr-retry", [{"tool_name": "Write"}])
        register_permission_denials("nr-retry", [])

        assert take_permission_denials("nr-retry") == ()

    def test_missing_node_run_is_ignored(self):
        register_permission_denials(None, [{"tool_name": "Write"}])

        assert take_permission_denials(None) == ()


def _pipeline_with_watchdog(tmp_path: Path, node: dict) -> Path:
    h.write_contract(tmp_path, "recovery-skill")
    return h.write_pipeline(
        tmp_path,
        h.minimal_pipeline({"step": node}, watchdog={"skill": "recovery-skill", "enabled": True}),
    )


def _start_run(tmp_path: Path, name: str):
    store = h.make_store(tmp_path)
    h.register(store, name)
    identity_store = IdentityStore(tmp_path / "identity.db")
    branch = identity_store.get_or_create_branch(name, "main")
    run = identity_store.create_run(
        pipeline_id=name,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run


def _recovery_rows(identity_store: IdentityStore, run_id: str) -> list[dict]:
    """Every row a recovery cycle would leave: recovery node runs and watchdog usage."""
    node_runs = [
        row
        for row in identity_store.list_node_runs(run_id)
        if _RECOVERY_NODE_SUFFIX in row["node_id"]
    ]
    usage_rows = [
        row
        for row in identity_store.list_invocation_usage(run_id)
        if row["invocation_kind"] == "watchdog_recovery"
    ]
    return node_runs + usage_rows


def _step_node_run(identity_store: IdentityStore, run_id: str) -> dict:
    return next(row for row in identity_store.list_node_runs(run_id) if row["node_id"] == "step")


class TestEnvironmentalFailureSkipsRecovery:
    """AC-001/AC-003: an environmental failure ends the node and starts no repair."""

    def test_denied_write_run_01a17e72_ends_the_node_with_its_class(self, tmp_path):
        pipeline_path = _pipeline_with_watchdog(
            tmp_path,
            {
                "type": "agent",
                "prompt": "write the report",
                "outputs": {"report": {"type": "string"}},
            },
        )
        store, identity_store, run = _start_run(tmp_path, "pipe-class-denied-write")

        with h.patched_agent_spawn(stdout=_write_denied_stream()):
            with pytest.raises(Exception):
                run_pipeline(
                    "pipe-class-denied-write",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_run = _step_node_run(identity_store, run["id"])
        diagnostic = json.loads(node_run["failure_diagnostic"])
        assert node_run["status"] == "failed"
        assert diagnostic["failure_class"] == "tool_permission_denied"
        assert "Write /workspace/out/report.md" in diagnostic["configuration_finding_detail"]
        incident = store.list_incidents(run_id=run["id"])[0]
        assert "tool_permission_denied" in incident["suggested_fix"]
        assert "Write /workspace/out/report.md" in incident["suggested_fix"]
        assert _recovery_rows(identity_store, run["id"]) == []
        assert identity_store.list_descendant_runs(run["id"]) == []

    @pytest.mark.parametrize("name", _ENVIRONMENTAL_TEXT_FIXTURES)
    def test_environmental_fixture_starts_no_recovery(self, tmp_path, name):
        fixture = _load_text_fixture(name)
        pipeline_path = _pipeline_with_watchdog(tmp_path, {"type": "script", "script": "exit 1"})
        store, identity_store, run = _start_run(tmp_path, f"pipe-class-{name}")
        recovery_invoked = []

        def side_effect(node, *args, **kwargs):
            if node.id.endswith(_RECOVERY_NODE_SUFFIX):
                recovery_invoked.append(node.id)
                return ("should never happen", None)
            raise NodeExecutionError(fixture["failure_reason"])

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    f"pipe-class-{name}",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        diagnostic = json.loads(_step_node_run(identity_store, run["id"])["failure_diagnostic"])
        incident = store.list_incidents(run_id=run["id"])[0]
        assert diagnostic["failure_class"] == fixture["expected_class"]
        assert fixture["expected_class"] in incident["suggested_fix"]
        assert "not attempted by Agent Watchdog recovery" in incident["suggested_fix"]
        assert recovery_invoked == []
        assert _recovery_rows(identity_store, run["id"]) == []
        assert identity_store.list_descendant_runs(run["id"]) == []


class TestCodeDefectStillDispatchesRecovery:
    """AC-002/AC-003: a failure from the node's own code is still sent to repair."""

    @pytest.mark.parametrize("name", _CODE_TEXT_FIXTURES)
    def test_code_defect_fixture_dispatches_recovery(self, tmp_path, name):
        fixture = _load_text_fixture(name)
        pipeline_path = _pipeline_with_watchdog(tmp_path, {"type": "script", "script": "exit 1"})
        store, identity_store, run = _start_run(tmp_path, f"pipe-class-{name}")
        recovery_invoked = []

        def side_effect(node, *args, **kwargs):
            if node.id.endswith(_RECOVERY_NODE_SUFFIX):
                recovery_invoked.append(node.id)
                return ("no signal", None)
            raise NodeExecutionError(fixture["failure_reason"])

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    f"pipe-class-{name}",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        diagnostic = json.loads(_step_node_run(identity_store, run["id"])["failure_diagnostic"])
        incident = store.list_incidents(run_id=run["id"])[0]
        assert diagnostic["failure_class"] == "code_or_definition"
        assert recovery_invoked == ["step" + _RECOVERY_NODE_SUFFIX]
        assert "agent watchdog diagnosis" in incident["suggested_fix"]
