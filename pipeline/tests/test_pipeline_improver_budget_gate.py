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

"""The improver refuses a measured step before it starts when its projected cost exceeds the budget.

Drives the real driver steps with `improver_measure.measure_variant` replaced by a fake that
reports tokens (mock runs report none), so the refusal arithmetic runs with no paid run. A
refused step spends nothing and the session still reaches its report; a step with no prior
measurement runs and is recorded as unbounded; a started run is never cancelled.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_budget  # noqa: E402
import improver_findings  # noqa: E402
import improver_pipeline  # noqa: E402

_TARGET_HASH = "hash-x"
_EXERCISES_HASH = "exercises-1"
_TARGET_TEXT = "pipeline:\n  id: demo-target\n  nodes:\n    node_b:\n      type: script\n"
_EXERCISE_NAME = "default"


class _FakeRun:
    def __init__(self, tokens: int) -> None:
        self._tokens = tokens

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": "fake-run",
            "exercise": _EXERCISE_NAME,
            "workspace": "/nowhere",
            "status": "completed",
            "passed": True,
            "failed_checks": [],
            "metrics": {"total_tokens": self._tokens, "cost": None},
        }


class _FakeMeasure:
    """A `measure_variant` stand-in that reports a fixed token count per run and counts its calls."""

    def __init__(self, tokens_per_run: int = 0, runs: int = 1) -> None:
        self.tokens_per_run = tokens_per_run
        self.runs = runs
        self.calls = 0

    def __call__(self, *args: Any, **kwargs: Any) -> list[_FakeRun]:
        self.calls += 1
        return [_FakeRun(self.tokens_per_run) for _ in range(self.runs)]


def _forbid_measuring(*args: Any, **kwargs: Any) -> None:
    raise AssertionError("a refused step must not start any run")


def _run_dict(tokens: int) -> dict[str, Any]:
    return _FakeRun(tokens).to_dict()


def _stage(
    tmp_path: Path,
    *,
    budget: float | None,
    ledger: list[dict[str, Any]] | None = None,
    loop_iteration: int = 0,
    with_baseline_file: bool = True,
) -> tuple[Path, Path]:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    session_dir = tmp_path / "session"
    session_dir.mkdir(exist_ok=True)
    target_path = tmp_path / "target.yaml"
    target_path.write_text(_TARGET_TEXT, encoding="utf-8")
    scratch_path = tmp_path / "scratch.yaml"
    scratch_path.write_text(_TARGET_TEXT, encoding="utf-8")
    baseline_path = session_dir / "baseline.json"
    if with_baseline_file:
        baseline_path.write_text(json.dumps([_run_dict(10)]), encoding="utf-8")
    session = {
        "target_path": str(target_path),
        "scratch_path": str(scratch_path),
        "exercise_names": [_EXERCISE_NAME],
        "exercises_hash": _EXERCISES_HASH,
        "baseline_path": str(baseline_path),
        "baseline_pipeline_path": str(target_path),
        "current_reference_path": str(baseline_path),
        "current_reference_pipeline_path": str(target_path),
        "runs_per_variant": 1,
        "rulebook_path": str(tmp_path / "rulebook.md"),
        "target_hash": _TARGET_HASH,
        "token_budget": budget,
        "budget_source": "operator",
        "budget_derivation": None,
        "loop_state": {
            "iteration": loop_iteration,
            "cap": 5,
            "budget": budget,
            "spent": 0.0,
            "consecutive_no_keep": 0,
        },
        "run_id": "session-run",
        "hypotheses": [],
        "attempt_ledger": ledger or [],
    }
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
    return workspace, session_dir


def _ledger_entry(kind: str, iteration: int, tokens: int) -> dict[str, Any]:
    return {
        "kind": kind,
        "iteration": iteration,
        "run_id": "r",
        "status": "completed",
        "passed": True,
        "tokens": tokens,
        "cost": None,
        "wall_clock_seconds": None,
        "verdict": None,
    }


def _findings_path(tmp_path: Path) -> Path:
    return improver_findings.findings_path(str(tmp_path / "target.yaml"))


def _record_prior_session(
    tmp_path: Path, ledger: list[dict[str, Any]], session_id: str = "earlier"
) -> None:
    """A findings-file session of the same selection, which a later session projects from."""
    (tmp_path / "target.yaml").write_text(_TARGET_TEXT, encoding="utf-8")
    path = _findings_path(tmp_path)
    doc = improver_findings.load(path)
    improver_findings.record_session(
        doc,
        _TARGET_HASH,
        session=session_id,
        stop_reason="iteration cap",
        review="approved",
        attempt_ledger=ledger,
        total_spend=sum(entry["tokens"] for entry in ledger),
        exercises_hash=_EXERCISES_HASH,
        runs_per_variant=1,
        budget={"token_budget": 1000, "source": "operator", "derivation": None},
        unbounded_steps=[],
        budget_refusal=None,
    )
    improver_findings.save(path, doc)


def _run_step(
    step_function, inputs: dict[str, str], tmp_path: Path, workspace: Path, monkeypatch
) -> dict[str, Any]:
    input_path = tmp_path / f"{step_function.__name__}-input.json"
    output_path = tmp_path / f"{step_function.__name__}-output.json"
    output_path.unlink(missing_ok=True)
    input_path.write_text(json.dumps(inputs), encoding="utf-8")
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_path))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
    monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
    monkeypatch.delenv("ARTALIZED_RUN_ID", raising=False)
    assert step_function() == 0
    return json.loads(output_path.read_text(encoding="utf-8"))


def _load_session(session_dir: Path) -> dict[str, Any]:
    return json.loads((session_dir / "session.json").read_text(encoding="utf-8"))


def _measure_inputs(
    session_dir: Path, change_summary: str = "tweak", target_nodes: str = "[]"
) -> dict[str, str]:
    return {
        "session_dir": str(session_dir),
        "category": "cost",
        "change_summary": change_summary,
        "diff_path": "",
        "target_nodes": target_nodes,
    }


def _decide_inputs(
    session_dir: Path, measure_outputs: dict[str, str], change_summary: str = "tweak"
) -> dict[str, str]:
    return {
        "session_dir": str(session_dir),
        "category": "cost",
        "change_summary": change_summary,
        "signature": measure_outputs["signature"],
        "skipped": measure_outputs["skipped"],
        "after_path": measure_outputs["after_path"],
        "before_path": measure_outputs["before_path"],
    }


def _hypothesis_records(tmp_path: Path) -> list[dict[str, Any]]:
    doc = improver_findings.load(_findings_path(tmp_path))
    return (doc.get("targets", {}).get(_TARGET_HASH) or {}).get("hypotheses") or []


class TestBaselineGate:
    def test_an_uncached_baseline_projected_over_budget_is_not_started(
        self, tmp_path, monkeypatch
    ) -> None:
        _record_prior_session(tmp_path, [_ledger_entry("baseline", 0, 100)])
        workspace, session_dir = _stage(tmp_path, budget=50)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)

        outputs = _run_step(
            improver_pipeline.cmd_baseline,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        session = _load_session(session_dir)
        assert session["budget_refusal"]["kind"] == "baseline"
        assert session["budget_refusal"]["projected"] == 100
        assert not any(entry["kind"] == "baseline" for entry in session["attempt_ledger"])
        assert json.loads(Path(outputs["baseline_path"]).read_text(encoding="utf-8")) == []
        assert json.loads((session_dir / "inventory.json").read_text(encoding="utf-8")) == {
            "effects": []
        }
        assert session["baseline_cross_medians"] == {"tokens": None, "wall_clock": None}
        doc = improver_findings.load(_findings_path(tmp_path))
        target = doc["targets"][_TARGET_HASH]
        assert not target.get("baselines")
        assert not target.get("inventory")

    def test_a_cached_baseline_is_never_refused(self, tmp_path, monkeypatch) -> None:
        workspace, session_dir = _stage(tmp_path, budget=1)
        path = _findings_path(tmp_path)
        doc = improver_findings.load(path)
        improver_findings.record_baseline(
            doc,
            _TARGET_HASH,
            baseline_hash=improver_findings.content_hash(tmp_path / "target.yaml"),
            exercises_hash=_EXERCISES_HASH,
            runs_per_variant=1,
            runs=[{**_run_dict(500), "trace": {}}],
        )
        improver_findings.save(path, doc)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)

        _run_step(
            improver_pipeline.cmd_baseline,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        session = _load_session(session_dir)
        assert "budget_refusal" not in session
        assert "unbounded_steps" not in session

    def test_a_first_baseline_with_no_history_runs_and_is_recorded_unbounded(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace, session_dir = _stage(tmp_path, budget=1)
        fake = _FakeMeasure(tokens_per_run=40)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake)

        _run_step(
            improver_pipeline.cmd_baseline,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        session = _load_session(session_dir)
        assert fake.calls == 1
        assert session["unbounded_steps"] == [{"kind": "baseline", "iteration": 0}]
        assert "budget_refusal" not in session
        assert [entry["kind"] for entry in session["attempt_ledger"]] == ["baseline"]


class TestWholeTargetGate:
    def test_a_refused_hypothesis_is_skipped_and_the_session_stops_with_the_budget_reason(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace, session_dir = _stage(
            tmp_path, budget=150, loop_iteration=1, ledger=[_ledger_entry("hypothesis", 1, 100)]
        )
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)

        measure_outputs = _run_step(
            improver_pipeline.cmd_measure,
            _measure_inputs(session_dir),
            tmp_path,
            workspace,
            monkeypatch,
        )
        decide_outputs = _run_step(
            improver_pipeline.cmd_decide,
            _decide_inputs(session_dir, measure_outputs),
            tmp_path,
            workspace,
            monkeypatch,
        )

        assert measure_outputs["skipped"] == "true"
        assert measure_outputs["before_path"] == ""
        assert decide_outputs["continue_state"] == "stop"
        assert decide_outputs["verdict"] == "skipped"
        assert decide_outputs["stop_reason"].startswith(improver_budget.STOP_TOKEN_BUDGET_PROJECTED)
        assert _hypothesis_records(tmp_path) == []
        assert _load_session(session_dir)["budget_refusal"]["kind"] == "hypothesis"

    def test_a_refused_baseline_skips_every_later_step(self, tmp_path, monkeypatch) -> None:
        _record_prior_session(tmp_path, [_ledger_entry("baseline", 0, 100)])
        workspace, session_dir = _stage(tmp_path, budget=50)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)
        _run_step(
            improver_pipeline.cmd_baseline,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        measure_outputs = _run_step(
            improver_pipeline.cmd_measure,
            _measure_inputs(session_dir),
            tmp_path,
            workspace,
            monkeypatch,
        )
        decide_outputs = _run_step(
            improver_pipeline.cmd_decide,
            _decide_inputs(session_dir, measure_outputs),
            tmp_path,
            workspace,
            monkeypatch,
        )

        assert measure_outputs["skipped"] == "true"
        assert decide_outputs["continue_state"] == "stop"
        assert decide_outputs["stop_reason"].startswith(improver_budget.STOP_TOKEN_BUDGET_PROJECTED)
        assert _hypothesis_records(tmp_path) == []


class TestHarnessGate:
    def test_a_refused_harness_after_keeps_the_harness_before_spend_and_does_not_fall_back(
        self, tmp_path, monkeypatch
    ) -> None:
        ledger = [_ledger_entry("harness_before", 1, 100), _ledger_entry("harness_after", 1, 500)]
        workspace, session_dir = _stage(tmp_path, budget=750, loop_iteration=1, ledger=ledger)
        baseline_workspace = tmp_path / "baseline-workspace"
        (baseline_workspace / ".artalized").mkdir(parents=True)
        (baseline_workspace / ".artalized" / "exercise-state.db").write_bytes(b"")
        baseline_run = {**_run_dict(10), "workspace": str(baseline_workspace)}
        Path(_load_session(session_dir)["baseline_path"]).write_text(
            json.dumps([baseline_run]), encoding="utf-8"
        )
        monkeypatch.setattr(improver_pipeline.harness_mod, "main", lambda argv: 0)
        fake = _FakeMeasure(tokens_per_run=100)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake)

        measure_outputs = _run_step(
            improver_pipeline.cmd_measure,
            _measure_inputs(session_dir, target_nodes='["node_b"]'),
            tmp_path,
            workspace,
            monkeypatch,
        )

        session = _load_session(session_dir)
        assert fake.calls == 1
        assert measure_outputs["skipped"] == "true"
        assert session["budget_refusal"]["kind"] == "harness_after"
        assert [entry["kind"] for entry in session["attempt_ledger"]][-1] == "harness_before"
        assert "harness_fallbacks" not in session


class TestConfirmationGate:
    def test_a_refused_confirmation_is_skipped_restores_the_scratch_and_stops(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace, session_dir = _stage(
            tmp_path, budget=150, loop_iteration=1, ledger=[_ledger_entry("confirmation", 1, 100)]
        )
        session = _load_session(session_dir)
        changed_scratch = _TARGET_TEXT + "# changed\n"
        Path(session["scratch_path"]).write_text(changed_scratch, encoding="utf-8")
        before_path = session_dir / "before_harness.json"
        before_path.write_text(json.dumps([_run_dict(1000)]), encoding="utf-8")
        after_path = session_dir / "after.json"
        after_path.write_text(json.dumps([_run_dict(100)]), encoding="utf-8")
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)

        decide_outputs = _run_step(
            improver_pipeline.cmd_decide,
            _decide_inputs(
                session_dir,
                {
                    "signature": "sig-1",
                    "skipped": "false",
                    "after_path": str(after_path),
                    "before_path": str(before_path),
                },
            ),
            tmp_path,
            workspace,
            monkeypatch,
        )

        session = _load_session(session_dir)
        assert decide_outputs["verdict"] == "skipped"
        assert decide_outputs["continue_state"] == "stop"
        assert decide_outputs["stop_reason"].startswith(improver_budget.STOP_TOKEN_BUDGET_PROJECTED)
        assert session["budget_refusal"]["kind"] == "confirmation"
        assert "refused by the token budget" in session["hypotheses"][0]["reason"]
        assert Path(session["scratch_path"]).read_text(encoding="utf-8") == _TARGET_TEXT
        assert _hypothesis_records(tmp_path) == []


class TestOvershootIsNeverAborted:
    def test_a_started_step_runs_to_completion_then_the_next_is_refused_and_the_report_names_the_overshoot(
        self, tmp_path, monkeypatch
    ) -> None:
        # Projected 100 fits a budget of 150, but the step actually spends 400.
        _record_prior_session(tmp_path, [_ledger_entry("hypothesis", 1, 100)])
        workspace, session_dir = _stage(tmp_path, budget=150, loop_iteration=0)
        fake = _FakeMeasure(tokens_per_run=200, runs=2)
        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake)

        first_outputs = _run_step(
            improver_pipeline.cmd_measure,
            _measure_inputs(session_dir, "first"),
            tmp_path,
            workspace,
            monkeypatch,
        )
        session = _load_session(session_dir)
        assert first_outputs["skipped"] == "false"
        assert [
            (entry["kind"], entry["status"], entry["tokens"]) for entry in session["attempt_ledger"]
        ] == [
            ("hypothesis", "completed", 200),
            ("hypothesis", "completed", 200),
        ]
        assert improver_budget.ledger_spend(session["attempt_ledger"]) == 400

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _forbid_measuring)
        second_outputs = _run_step(
            improver_pipeline.cmd_measure,
            _measure_inputs(session_dir, "second"),
            tmp_path,
            workspace,
            monkeypatch,
        )
        decide_outputs = _run_step(
            improver_pipeline.cmd_decide,
            _decide_inputs(session_dir, second_outputs, "second"),
            tmp_path,
            workspace,
            monkeypatch,
        )
        report_outputs = _run_step(
            improver_pipeline.cmd_report,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        assert second_outputs["skipped"] == "true"
        assert decide_outputs["stop_reason"].startswith(improver_budget.STOP_TOKEN_BUDGET_PROJECTED)
        report = report_outputs["report"]
        assert "Overshoot: 250 tokens over budget, crossed by hypothesis (iteration 1)" in report
        assert "Budget stop" in report


class TestReportRecordsTheBudget:
    def test_the_findings_session_record_carries_the_budget_fields(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace, session_dir = _stage(
            tmp_path, budget=500, ledger=[_ledger_entry("baseline", 0, 40)]
        )
        session = _load_session(session_dir)
        session["unbounded_steps"] = [{"kind": "baseline", "iteration": 0}]
        session["budget_source"] = "derived"
        session["budget_derivation"] = "40 baseline + 3 iterations x 150"
        (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")

        _run_step(
            improver_pipeline.cmd_report,
            {"session_dir": str(session_dir)},
            tmp_path,
            workspace,
            monkeypatch,
        )

        doc = improver_findings.load(_findings_path(tmp_path))
        record = doc["targets"][_TARGET_HASH]["sessions"][0]
        assert record["exercises_hash"] == _EXERCISES_HASH
        assert record["runs_per_variant"] == 1
        assert record["budget"] == {
            "token_budget": 500,
            "source": "derived",
            "derivation": "40 baseline + 3 iterations x 150",
        }
        assert record["unbounded_steps"] == [{"kind": "baseline", "iteration": 0}]
        assert record["budget_refusal"] is None
        assert record["recorded_at"]
        assert record["total_spend"] == 40


@pytest.mark.parametrize("budget", [None])
def test_an_unset_budget_never_refuses(tmp_path, monkeypatch, budget) -> None:
    _record_prior_session(tmp_path, [_ledger_entry("baseline", 0, 10**9)])
    workspace, session_dir = _stage(tmp_path, budget=budget)
    fake = _FakeMeasure(tokens_per_run=1)
    monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake)

    _run_step(
        improver_pipeline.cmd_baseline,
        {"session_dir": str(session_dir)},
        tmp_path,
        workspace,
        monkeypatch,
    )

    assert fake.calls == 1
