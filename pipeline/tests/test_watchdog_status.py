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

"""REQ-UI-115: an incident says whether an enabled Agent Watchdog skipped recovery, and why.

The unit cases pin the reason derivation; the engine cases drive the whole
terminal-failure funnel so the `attempts` the incident records is the value the
derivation reads back, for a watched and an unwatched pipeline alike.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    _recorded_recovery_attempts,
    _WatchdogRecoveryOutcome,
    run_pipeline,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_status import (
    REASON_BUDGET_CAP,
    REASON_CONFIGURATION_FINDING,
    REASON_ENVIRONMENTAL_CLASS,
    watchdog_not_attempted,
)

_GIT_AUTH_FAILURE = "fatal: Authentication failed for 'https://x/y.git/'"
_BUDGET_DIAGNOSIS = (
    "agent watchdog run budget cap reached (5000/5000 tokens) before this attempt started"
)
_BUDGET_NOTE = (
    f"agent watchdog diagnosis: {_BUDGET_DIAGNOSIS}; "
    "action attempted: skip recovery attempt (budget cap); outcome: failed; "
    "attempts: 0; budget_consumed: unmeasured"
)
_ENVIRONMENTAL_NOTE = (
    "configuration finding: failure class git_remote_unavailable: the remote refused "
    "the push; not attempted by Agent Watchdog recovery"
)
_CAPABILITY_NOTE = (
    "configuration finding: failure class code_or_definition: node was never granted "
    "network; not attempted by Agent Watchdog recovery"
)


class TestReasonDerivation:
    def test_budget_cap_before_first_attempt(self):
        result = watchdog_not_attempted(0, _BUDGET_NOTE)

        assert result["reason"] == REASON_BUDGET_CAP
        assert result["failure_class"] is None
        assert "run budget cap reached before the first attempt" in result["summary"]

    def test_environmental_class_names_the_class(self):
        result = watchdog_not_attempted(0, _ENVIRONMENTAL_NOTE)

        assert result["reason"] == REASON_ENVIRONMENTAL_CLASS
        assert result["failure_class"] == "git_remote_unavailable"
        assert "git_remote_unavailable" in result["summary"]
        assert "the remote refused the push" in result["summary"]

    def test_non_environmental_configuration_finding(self):
        result = watchdog_not_attempted(0, _CAPABILITY_NOTE)

        assert result["reason"] == REASON_CONFIGURATION_FINDING
        assert "configuration finding" in result["summary"]

    @pytest.mark.parametrize("attempts", [None, 1, 2])
    def test_nothing_without_a_zero_attempt_count(self, attempts):
        assert watchdog_not_attempted(attempts, _ENVIRONMENTAL_NOTE) is None
        assert watchdog_not_attempted(attempts, _BUDGET_NOTE) is None

    @pytest.mark.parametrize(
        "note",
        [
            None,
            "",
            "agent watchdog diagnosis: None; action attempted: None; outcome: failed; "
            "attempts: 0; budget_consumed: unmeasured",
        ],
    )
    def test_nothing_for_a_watchdog_that_never_attempted_without_a_reason(self, note):
        assert watchdog_not_attempted(0, note) is None


def _pipeline(tmp_path: Path, watchdog: dict | None) -> Path:
    h.write_contract(tmp_path, "recovery-skill")
    return h.write_pipeline(
        tmp_path,
        h.minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}, watchdog=watchdog),
    )


def _failed_incident(tmp_path: Path, name: str, watchdog: dict | None, error: str):
    pipeline_path = _pipeline(tmp_path, watchdog)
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

    def fail_or_recover(node, *args, **kwargs):
        if node.id.endswith("__agent_watchdog_recovery"):
            return ("no signal", None)
        raise NodeExecutionError(error)

    with patch("artalized_pipeline.engine.execute_node", side_effect=fail_or_recover):
        with pytest.raises(NodeExecutionError):
            run_pipeline(
                name,
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )
    return store.list_incidents(run_id=run["id"])[0]


class TestRecordedRecoveryAttempts:
    @pytest.mark.parametrize(
        ("enabled", "max_attempts", "expected"),
        [(True, 1, 0), (True, 3, 0), (True, 0, None), (False, 1, None)],
        ids=["enabled", "enabled-multi", "zero-max-attempts", "disabled"],
    )
    def test_configuration_finding_records_zero_only_when_recovery_could_run(
        self, enabled, max_attempts, expected
    ):
        watchdog = SimpleNamespace(enabled=enabled, max_attempts=max_attempts)
        watchdog_ctx = SimpleNamespace(config=SimpleNamespace(watchdog=watchdog))
        skipped = _WatchdogRecoveryOutcome(recovered=False, diagnosis=None, action=None)

        assert _recorded_recovery_attempts(watchdog_ctx, None, skipped) == expected


class TestEngineRecordsTheFact:
    def test_environmental_failure_in_a_watched_pipeline_records_zero_attempts(self, tmp_path):
        incident = _failed_incident(
            tmp_path,
            "pipe-status-watched",
            {"skill": "recovery-skill", "enabled": True},
            _GIT_AUTH_FAILURE,
        )

        reason = watchdog_not_attempted(incident["attempts"], incident["suggested_fix"])
        assert incident["attempts"] == 0
        assert reason["reason"] == REASON_ENVIRONMENTAL_CLASS
        assert reason["failure_class"] == "git_remote_unavailable"

    @pytest.mark.parametrize(
        "watchdog",
        [None, {"skill": "recovery-skill", "enabled": False}],
        ids=["absent", "disabled"],
    )
    def test_environmental_failure_without_an_enabled_watchdog_records_no_attempts(
        self, tmp_path, watchdog
    ):
        incident = _failed_incident(tmp_path, "pipe-status-unwatched", watchdog, _GIT_AUTH_FAILURE)

        assert "not attempted by Agent Watchdog recovery" in incident["suggested_fix"]
        assert incident["attempts"] is None
        assert watchdog_not_attempted(incident["attempts"], incident["suggested_fix"]) is None

    def test_code_failure_with_a_recovery_attempt_is_not_a_skipped_recovery(self, tmp_path):
        incident = _failed_incident(
            tmp_path,
            "pipe-status-attempted",
            {"skill": "recovery-skill", "enabled": True},
            "deploy step failed: syntax error",
        )

        assert incident["attempts"] >= 1
        assert watchdog_not_attempted(incident["attempts"], incident["suggested_fix"]) is None

    def test_budget_cap_reached_before_the_first_attempt_records_zero_attempts(self, tmp_path):
        skipped = _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=_BUDGET_DIAGNOSIS,
            action="skip recovery attempt (budget cap)",
            attempts_made=0,
        )
        with patch(
            "artalized_pipeline.engine._attempt_agent_watchdog_recovery", return_value=skipped
        ):
            incident = _failed_incident(
                tmp_path,
                "pipe-status-budget",
                {"skill": "recovery-skill", "enabled": True},
                "deploy step failed: syntax error",
            )

        reason = watchdog_not_attempted(incident["attempts"], incident["suggested_fix"])
        assert incident["attempts"] == 0
        assert reason["reason"] == REASON_BUDGET_CAP
