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

"""Engine end-to-end coverage for the improver's pre-step token budget.

The real engine runs the real `pipeline-improver.yaml` under the mock binding. Mock runs report
no tokens, so every budget figure here comes from a findings file seeded with a known attempt
ledger, never from the mock spend: the refusal must travel through the linear DAG (a refused
baseline still reaches `propose`, `evaluate`, `decide` and `report`) and leave the review gate
reachable.
"""

from __future__ import annotations  # noqa: I001

import json
from pathlib import Path

import pytest
import yaml

from tests.test_pipeline_improver_e2e import (
    _TARGET_ID,
    _baseline_run_dir_count,
    _e2e_workspace,  # noqa: F401  (fixture)
    _hypothesis_variant_run_dir_count,
    _node_output,
    _run_improver,
    _run_row,
    findings_mod,
)

# The e2e module import above puts the improver scripts directory on sys.path.
import improver_budget  # noqa: E402
import improver_exercises as exercises_mod  # noqa: E402

_SEED_SESSION = "seeded-session"
_RUNS_PER_VARIANT = 2


def _ledger_entry(kind: str, iteration: int, tokens: int) -> dict:
    return {
        "kind": kind,
        "iteration": iteration,
        "run_id": f"seed-{kind}-{iteration}",
        "status": "completed",
        "passed": True,
        "tokens": tokens,
        "cost": None,
        "wall_clock_seconds": None,
        "verdict": None,
    }


def _seed_findings(target_path: Path, tokens_by_kind: dict[str, int]) -> None:
    """Write a prior session record whose ledger holds one measured step per named kind."""
    ledger = [
        _ledger_entry(kind, 0 if kind == "baseline" else 1, tokens)
        for kind, tokens in tokens_by_kind.items()
    ]
    findings_path = findings_mod.findings_path(target_path)
    doc = findings_mod.load(findings_path)
    findings_mod.record_session(
        doc,
        "sha256:seeded-target",
        session=_SEED_SESSION,
        stop_reason="seeded",
        review="approved",
        attempt_ledger=ledger,
        total_spend=sum(tokens_by_kind.values()),
        exercises_hash=exercises_mod.exercises_content_hash(target_path),
        runs_per_variant=_RUNS_PER_VARIANT,
        budget={"token_budget": 200000.0, "source": "operator", "derivation": None},
        unbounded_steps=[],
        budget_refusal=None,
    )
    findings_mod.save(findings_path, doc)


def _target_path(workspace: Path) -> Path:
    return workspace / ".artalized" / "pipelines" / f"{_TARGET_ID}.yaml"


def _improver_session_records(target_path: Path) -> list[dict]:
    doc = findings_mod.load(findings_mod.findings_path(target_path))
    return [
        record
        for target in doc["targets"].values()
        for record in target["sessions"]
        if record["session"] != _SEED_SESSION
    ]


def _session_state(workspace: Path) -> dict:
    states = sorted((workspace / ".artalized" / "improver").glob("*/session.json"))
    assert states, "expected the improver run to leave a session.json"
    return json.loads(states[-1].read_text(encoding="utf-8"))


class TestRefusedBaseline:
    """AC-1: a baseline projected over the budget is not started; the report is still produced."""

    def test_refused_baseline_starts_no_run_and_still_reports(self, _e2e_workspace) -> None:  # noqa: F811
        workspace, db_path = _e2e_workspace
        target_path = _target_path(workspace)
        _seed_findings(target_path, {"baseline": 5000})

        returncode = _run_improver(workspace, db_path, [("approved", None)], token_budget="1000")
        assert returncode == 0

        run_id, status = _run_row(db_path, "pipeline-improver")
        assert status == "completed"
        assert _baseline_run_dir_count(workspace) == 0, (
            "a refused baseline must start no exercise run"
        )

        decide_output = _node_output(db_path, run_id, "decide")
        assert improver_budget.STOP_TOKEN_BUDGET_PROJECTED in json.dumps(decide_output)
        assert _node_output(db_path, run_id, "report").count("Budget stop:") == 1

        session_records = _improver_session_records(target_path)
        assert len(session_records) == 1
        assert session_records[0]["budget_refusal"]["kind"] == "baseline"
        assert _session_state(workspace)["budget_refusal"]["kind"] == "baseline"


class TestRefusedHypothesis:
    """AC-1: with the baseline affordable, the first hypothesis step is refused before it starts."""

    def test_refused_hypothesis_measures_baseline_but_no_variant(self, _e2e_workspace) -> None:  # noqa: F811
        workspace, db_path = _e2e_workspace
        target_path = _target_path(workspace)
        _seed_findings(
            target_path,
            {"baseline": 100, "hypothesis": 5000, "harness_before": 5000, "harness_after": 5000},
        )

        returncode = _run_improver(workspace, db_path, [("approved", None)], token_budget="1000")
        assert returncode == 0

        run_id, status = _run_row(db_path, "pipeline-improver")
        assert status == "completed"
        assert _baseline_run_dir_count(workspace) > 0, (
            "the affordable baseline must have been measured"
        )
        for variant in ("harness_before", "harness_after"):
            assert _hypothesis_variant_run_dir_count(workspace, variant) == 0
        assert _hypothesis_variant_run_dir_count(workspace, "hypothesis") == 0

        measure_output = _node_output(db_path, run_id, "measure")
        assert measure_output is not None
        assert "skipped" in json.dumps(measure_output)
        assert improver_budget.STOP_TOKEN_BUDGET_PROJECTED in json.dumps(
            _node_output(db_path, run_id, "decide")
        )
        assert "Budget stop:" in _node_output(db_path, run_id, "report")

        session_records = _improver_session_records(target_path)
        assert session_records[0]["budget_refusal"]["kind"] in {
            "hypothesis",
            "harness_before",
            "harness_after",
        }


class TestUnboundedFirstBaseline:
    """AC-2: a step with no prior measurement runs and is reported as unbounded."""

    def test_first_baseline_is_recorded_and_reported_unbounded(self, _e2e_workspace) -> None:  # noqa: F811
        workspace, db_path = _e2e_workspace
        target_path = _target_path(workspace)

        returncode = _run_improver(workspace, db_path, [("approved", None)], token_budget="200000")
        assert returncode == 0

        run_id, _status = _run_row(db_path, "pipeline-improver")
        report = _node_output(db_path, run_id, "report")
        unbounded_line = next(
            line for line in report.splitlines() if line.startswith("Unbounded steps:")
        )
        assert "baseline" in unbounded_line

        session_records = _improver_session_records(target_path)
        assert {"kind": "baseline", "iteration": 0} in session_records[0]["unbounded_steps"]


class TestMockDefaultBudget:
    """AC-5, integration half: a blank budget on an all-mock target resolves to the mock default."""

    def test_omitted_budget_on_a_mock_target_defaults_to_200000(self, _e2e_workspace) -> None:  # noqa: F811
        workspace, db_path = _e2e_workspace
        target_path = _target_path(workspace)
        document = yaml.safe_load(target_path.read_text(encoding="utf-8"))
        document["pipeline"]["binding_profile"] = "mock"
        target_path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

        returncode = _run_improver(workspace, db_path, [("approved", None)], token_budget=None)
        assert returncode == 0

        _run_id, status = _run_row(db_path, "pipeline-improver")
        assert status == "completed"
        state = _session_state(workspace)
        assert state["token_budget"] == improver_budget.MOCK_DEFAULT_TOKEN_BUDGET
        assert state["budget_source"] == improver_budget.SOURCE_MOCK_DEFAULT


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
