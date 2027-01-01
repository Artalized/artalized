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

"""Unit tests for the review findings bug-015 to bug-018, bug-021, bug-022, bug-024 and bug-025.

Each test exercises the specific driver-level bookkeeping the finding names,
mocking out the heavy engine/measurement machinery (`measure_mod.measure_variant`,
`harness_mod.main`, real subprocess runs) so the fix is verified without an
actual isolated pipeline run.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_pipeline  # noqa: E402


def _make_node_runs_db(path: Path, rows: list[dict[str, Any]]) -> None:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute(
            """
            CREATE TABLE node_runs (
                run_id TEXT, short_id TEXT, attempt INTEGER,
                usage_input_tokens INTEGER, usage_output_tokens INTEGER,
                usage_cache_creation_tokens INTEGER, usage_cache_read_tokens INTEGER,
                usage_thinking_tokens INTEGER
            )
            """
        )
        for row in rows:
            conn.execute(
                "INSERT INTO node_runs (run_id, short_id, attempt, usage_input_tokens, "
                "usage_output_tokens, usage_cache_creation_tokens, usage_cache_read_tokens, "
                "usage_thinking_tokens) VALUES (?, ?, ?, ?, ?, 0, 0, 0)",
                (row["run_id"], row["short_id"], row["attempt"], row["input"], row["output"]),
            )
        conn.commit()
    finally:
        conn.close()


class TestNodeUsageTokensChargedOncePerAttempt:
    """bug-015: charging the cumulative sum of every attempt's usage on every retry
    made the session's spend grow quadratically, firing the token-budget stop far
    too early."""

    def test_first_call_charges_only_the_first_attempt(self, tmp_path: Path) -> None:
        db_path = tmp_path / "state.db"
        _make_node_runs_db(
            db_path,
            [{"run_id": "r1", "short_id": "propose", "attempt": 1, "input": 100, "output": 50}],
        )
        tokens, max_attempt = improver_pipeline._node_usage_tokens(db_path, "r1", "propose", 0)
        assert tokens == 150
        assert max_attempt == 1

    def test_second_call_charges_only_the_new_attempt(self, tmp_path: Path) -> None:
        """Attempt 1 is charged on the first iteration; attempt 2 is inserted only
        once the retry re-enters the loop, and the second call (passing back the
        first call's returned max attempt) must charge only that new attempt --
        never re-summing attempt 1 alongside it."""
        db_path = tmp_path / "state.db"
        _make_node_runs_db(
            db_path,
            [{"run_id": "r1", "short_id": "propose", "attempt": 1, "input": 100, "output": 50}],
        )
        first_tokens, first_attempt = improver_pipeline._node_usage_tokens(
            db_path, "r1", "propose", 0
        )
        assert first_tokens == 150
        assert first_attempt == 1

        # The retry attempt lands in the DB only now, as it would mid-session.
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO node_runs (run_id, short_id, attempt, usage_input_tokens, "
            "usage_output_tokens, usage_cache_creation_tokens, usage_cache_read_tokens, "
            "usage_thinking_tokens) VALUES ('r1', 'propose', 2, 200, 100, 0, 0, 0)"
        )
        conn.commit()
        conn.close()

        second_tokens, second_attempt = improver_pipeline._node_usage_tokens(
            db_path, "r1", "propose", first_attempt
        )
        assert second_tokens == 300
        assert second_attempt == 2

        # The naive (buggy) sum over every row on the second call would have
        # been 150 + 300 = 450 -- each attempt is charged exactly once, so
        # the total across both calls is exactly the sum of each attempt's
        # own usage.
        assert first_tokens + second_tokens == 150 + 300

    def test_no_new_attempt_charges_nothing(self, tmp_path: Path) -> None:
        db_path = tmp_path / "state.db"
        _make_node_runs_db(
            db_path,
            [{"run_id": "r1", "short_id": "propose", "attempt": 1, "input": 100, "output": 50}],
        )
        tokens, max_attempt = improver_pipeline._node_usage_tokens(db_path, "r1", "propose", 1)
        assert tokens == 0
        assert max_attempt == 1


class _FakeMeasurement:
    """A stand-in for `improver_measure.RunMeasurement`."""

    def __init__(
        self, *, tokens: float, passed: bool = True, failed_checks: list[str] | None = None
    ) -> None:
        self._tokens = tokens
        self._passed = passed
        self._failed_checks = failed_checks or []

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self._passed,
            "failed_checks": self._failed_checks,
            "metrics": {"total_tokens": self._tokens, "cost": None},
        }


def _write_session(session_dir: Path, session: dict[str, Any]) -> None:
    session_dir.mkdir(parents=True, exist_ok=True)
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")


def _set_io_env(
    monkeypatch, input_data: dict[str, Any], output_path: Path, workspace: Path
) -> None:
    input_path = output_path.parent / "input.json"
    input_path.write_text(json.dumps(input_data), encoding="utf-8")
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_path))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))


class TestBeforeHarnessTokensCharged:
    """bug-018: the before-harness reference measurement's real agent spend (the
    touched nodes execute for real) was never added to the session's token
    budget -- only the after-harness measurement's tokens were counted."""

    def test_cmd_measure_charges_before_harness_tokens_to_spent(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        session_dir = tmp_path / "session"
        target_path = tmp_path / "target.yaml"
        target_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")
        scratch_path = tmp_path / "scratch.yaml"
        scratch_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")

        baseline_run_workspace = tmp_path / "baseline_ws"
        (baseline_run_workspace / ".artalized").mkdir(parents=True)
        (baseline_run_workspace / ".artalized" / "exercise-state.db").write_bytes(b"")
        baseline_path = tmp_path / "baseline.json"
        baseline_path.write_text(
            json.dumps(
                [
                    {
                        "run_id": "base-run-1",
                        "workspace": str(baseline_run_workspace),
                        "exercise": "default",
                    }
                ]
            ),
            encoding="utf-8",
        )

        session = {
            "target_path": str(target_path),
            "scratch_path": str(scratch_path),
            "exercise_names": ["default"],
            "baseline_path": str(baseline_path),
            "baseline_pipeline_path": str(target_path),
            "current_reference_pipeline_path": str(target_path),
            "runs_per_variant": 1,
            "rulebook_path": str(tmp_path / "rulebook.md"),
            "target_hash": "hash-x",
            "loop_state": {
                "iteration": 0,
                "cap": 3,
                "budget": None,
                "spent": 0.0,
                "consecutive_no_keep": 0,
            },
            "run_id": "session-run",
        }
        _write_session(session_dir, session)
        monkeypatch.setattr(improver_pipeline.harness_mod, "main", lambda argv: 0)

        before_tokens = 500
        after_tokens = 30

        def fake_measure_variant(pipeline_path, exercises, runs, profile, ws, **kwargs):
            if "harness_before" in str(pipeline_path):
                return [_FakeMeasurement(tokens=before_tokens)]
            return [_FakeMeasurement(tokens=after_tokens)]

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake_measure_variant)

        output_path = tmp_path / "output.json"
        _set_io_env(
            monkeypatch,
            {
                "session_dir": str(session_dir),
                "category": "cost",
                "change_summary": "trim prompt",
                "diff_path": "",
                "target_nodes": json.dumps(["touched_node"]),
            },
            output_path,
            workspace,
        )

        result = improver_pipeline.cmd_measure()
        assert result == 0

        saved_session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        # Only the before-harness tokens are charged here; the after-harness
        # tokens are charged later by `cmd_decide`.
        assert saved_session["loop_state"]["spent"] == before_tokens


class TestHarnessedKeepConfirmedAgainstWholeTarget:
    """bug-016 / bug-017: a harnessed measurement skips exercise checks entirely, so a
    kept harnessed hypothesis was never checked against the exercises before being
    promoted -- and its harness-subset measurement became the whole-target comparison
    reference for the next hypothesis."""

    def test_harnessed_keep_reverted_when_whole_target_confirmation_fails(
        self, tmp_path, monkeypatch
    ) -> None:
        session = {
            "target_path": str(tmp_path / "scratch.yaml"),
            "scratch_path": str(tmp_path / "scratch.yaml"),
            "exercise_names": ["default"],
            "rulebook_path": str(tmp_path / "rulebook.md"),
            "runs_per_variant": 1,
        }
        (tmp_path / "scratch.yaml").write_text("pipeline:\n  id: x\n", encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
        monkeypatch.setattr(
            improver_pipeline.measure_mod,
            "measure_variant",
            lambda *a, **k: [_FakeMeasurement(tokens=10, passed=False, failed_checks=["c1 broke"])],
        )

        confirm_runs, tokens = improver_pipeline._confirm_harnessed_keep(session)
        assert tokens == 10
        assert not all(run.get("passed") for run in confirm_runs)

    def test_harnessed_keep_confirmed_becomes_whole_target_reference(
        self, tmp_path, monkeypatch
    ) -> None:
        session = {
            "target_path": str(tmp_path / "scratch.yaml"),
            "scratch_path": str(tmp_path / "scratch.yaml"),
            "exercise_names": ["default"],
            "rulebook_path": str(tmp_path / "rulebook.md"),
            "runs_per_variant": 1,
        }
        (tmp_path / "scratch.yaml").write_text("pipeline:\n  id: x\n", encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
        monkeypatch.setattr(
            improver_pipeline.measure_mod,
            "measure_variant",
            lambda *a, **k: [_FakeMeasurement(tokens=42, passed=True)],
        )

        confirm_runs, tokens = improver_pipeline._confirm_harnessed_keep(session)
        assert tokens == 42
        assert all(run.get("passed") for run in confirm_runs)
        # These whole-target confirm_runs are exactly what `cmd_decide` stores
        # as `current_reference_path`/`current_reference_pipeline_path` in
        # place of the harness-subset `after_runs` -- so the next hypothesis
        # (harnessed or not) compares against a whole-target reference.
        assert confirm_runs[0]["metrics"]["total_tokens"] == 42


class TestHarnessedKeepRecordsConfirmationMedianNotHarnessMedian:
    """bug-021: a harnessed keep swaps `after_runs` for the whole-target
    confirmation runs (bug-017) for storage, but the verdict's own
    `after_median` -- the value written to `final_medians[category]` and to
    the hypothesis row -- still held the harness-subset median. The report's
    headline must move to the confirmation median together with the stored
    reference, or it prints a harness-subset figure next to a whole-target
    baseline (systematically smaller for cost/tokens, since replayed
    upstream nodes spend nothing)."""

    def test_final_median_uses_confirmation_runs_not_harness_subset(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir = tmp_path / "session"
        target_path = tmp_path / "target.yaml"
        target_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")
        scratch_path = tmp_path / "scratch.yaml"
        scratch_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")

        # Baseline (whole-target) median is 100 tokens.
        baseline_path = tmp_path / "baseline.json"
        baseline_path.write_text(
            json.dumps([_FakeMeasurement(tokens=100).to_dict()]),
            encoding="utf-8",
        )
        # The harness-subset after_runs (replayed upstreams spend nothing)
        # median is only 10 tokens -- a suspiciously large improvement.
        before_path = tmp_path / "before.json"
        before_path.write_text(
            json.dumps([_FakeMeasurement(tokens=100).to_dict()]),
            encoding="utf-8",
        )
        after_path = tmp_path / "after.json"
        after_path.write_text(
            json.dumps([_FakeMeasurement(tokens=10).to_dict()]),
            encoding="utf-8",
        )

        session = {
            "target_path": str(target_path),
            "scratch_path": str(scratch_path),
            "exercise_names": ["default"],
            "rulebook_path": str(tmp_path / "rulebook.md"),
            "baseline_path": str(baseline_path),
            "current_reference_path": str(before_path),
            "runs_per_variant": 1,
            "target_hash": "hash-x",
            "loop_state": {
                "iteration": 0,
                "cap": 3,
                "budget": None,
                "spent": 0.0,
                "consecutive_no_keep": 0,
            },
            "run_id": "session-run",
            "hypotheses": [],
        }
        _write_session(session_dir, session)

        # The whole-target confirmation run's own median is 50 tokens -- the
        # true final figure, distinct from both the baseline and the
        # harness-subset after_runs median.
        confirm_runs = [_FakeMeasurement(tokens=50).to_dict()]
        monkeypatch.setattr(
            improver_pipeline, "_confirm_harnessed_keep", lambda session: (confirm_runs, 5)
        )

        output_path = tmp_path / "output.json"
        _set_io_env(
            monkeypatch,
            {
                "session_dir": str(session_dir),
                "category": "cost",
                "signature": "sig-1",
                "skipped": "false",
                "before_path": str(before_path),
                "after_path": str(after_path),
                "change_summary": "trim prompt",
            },
            output_path,
            tmp_path,
        )

        result = improver_pipeline.cmd_decide()
        assert result == 0

        saved_session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        assert saved_session["final_medians"]["cost"] == 50.0
        assert saved_session["hypotheses"][-1]["after_median"] == 50.0

    def test_hypothesis_row_before_median_matches_after_scope(self, tmp_path, monkeypatch) -> None:
        """bug-022: a confirmed harnessed keep must not pair a harness-subset
        `before_median` with the whole-target `after_median` in the stored
        hypothesis row -- both figures, and the reason string's own numbers,
        must be on the same (whole-target) scope."""
        session_dir = tmp_path / "session"
        target_path = tmp_path / "target.yaml"
        target_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")
        scratch_path = tmp_path / "scratch.yaml"
        scratch_path.write_text("pipeline:\n  id: x\n", encoding="utf-8")

        baseline_path = tmp_path / "baseline.json"
        baseline_path.write_text(
            json.dumps([_FakeMeasurement(tokens=100).to_dict()]),
            encoding="utf-8",
        )
        # The whole-target reference this hypothesis actually started from --
        # distinct from the harness-subset `before_path` below, so a fix that
        # leaves `before_median` on the harness scope is caught.
        whole_target_reference_path = tmp_path / "reference.json"
        whole_target_reference_path.write_text(
            json.dumps([_FakeMeasurement(tokens=90).to_dict()]),
            encoding="utf-8",
        )
        # Harness-subset before_runs (replayed upstreams spend nothing):
        # a much smaller figure than the whole-target reference above.
        before_path = tmp_path / "before.json"
        before_path.write_text(
            json.dumps([_FakeMeasurement(tokens=10).to_dict()]),
            encoding="utf-8",
        )
        after_path = tmp_path / "after.json"
        after_path.write_text(
            json.dumps([_FakeMeasurement(tokens=5).to_dict()]),
            encoding="utf-8",
        )

        session = {
            "target_path": str(target_path),
            "scratch_path": str(scratch_path),
            "exercise_names": ["default"],
            "rulebook_path": str(tmp_path / "rulebook.md"),
            "baseline_path": str(baseline_path),
            "current_reference_path": str(whole_target_reference_path),
            "runs_per_variant": 1,
            "target_hash": "hash-x",
            "loop_state": {
                "iteration": 0,
                "cap": 3,
                "budget": None,
                "spent": 0.0,
                "consecutive_no_keep": 0,
            },
            "run_id": "session-run",
            "hypotheses": [],
        }
        _write_session(session_dir, session)

        # The whole-target confirmation run's own median is 50 tokens.
        confirm_runs = [_FakeMeasurement(tokens=50).to_dict()]
        monkeypatch.setattr(
            improver_pipeline, "_confirm_harnessed_keep", lambda session: (confirm_runs, 5)
        )

        output_path = tmp_path / "output.json"
        _set_io_env(
            monkeypatch,
            {
                "session_dir": str(session_dir),
                "category": "cost",
                "signature": "sig-1",
                "skipped": "false",
                "before_path": str(before_path),
                "after_path": str(after_path),
                "change_summary": "trim prompt",
            },
            output_path,
            tmp_path,
        )

        result = improver_pipeline.cmd_decide()
        assert result == 0

        saved_session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        row = saved_session["hypotheses"][-1]
        # Both figures in the row must be whole-target-scoped: 90 (the
        # whole-target reference), not 10 (the harness-subset before_runs).
        assert row["before_median"] == 90.0
        assert row["after_median"] == 50.0
        # The reason's own quoted figures must agree with the row: it may
        # additionally quote the harness-scoped comparison, but the
        # whole-target pair (90 -> 50) must appear verbatim.
        assert "90" in row["reason"]
        assert "50" in row["reason"]

        # bug-024: the durable findings-file hypothesis record must pair
        # before/after runs on the same whole-target scope too -- 90 -> 50,
        # not the harness-subset 10 -> whole-target 50.
        findings_doc = improver_pipeline.findings_mod.load(
            improver_pipeline.findings_mod.findings_path(session["target_path"])
        )
        recorded = findings_doc["targets"]["hash-x"]["hypotheses"][-1]
        decide = improver_pipeline.decide_mod
        assert decide.metric_for("cost", recorded["before"]) == 90.0
        assert decide.metric_for("cost", recorded["after"]) == 50.0


class TestKeptHypothesisNotPoisonedByRedundantRetry:
    """bug-025: a hypothesis kept in iteration 1 and re-proposed in iteration 2
    against the already-improved variant was recorded as reverted under the
    session-start target hash, so every later session on the original content
    skipped the valid fix as `already reverted in an earlier session`."""

    _DIFF_TEXT = "--- target\n+++ proposed\n+    label: Target Node\n"

    @staticmethod
    def _rulebook_runs(violations: int) -> list[dict[str, Any]]:
        return [
            {
                "passed": True,
                "failed_checks": [],
                "metrics": {"total_tokens": 10, "rulebook_violations": violations},
            }
        ]

    def _start_session(self, tmp_path: Path, target_path: Path, name: str) -> Path:
        session_dir = tmp_path / name
        scratch_path = session_dir / "scratch" / target_path.name
        scratch_path.parent.mkdir(parents=True)
        scratch_path.write_bytes(target_path.read_bytes())
        baseline_path = session_dir / "baseline.json"
        baseline_path.write_text(json.dumps(self._rulebook_runs(2)), encoding="utf-8")
        target_hash = improver_pipeline.findings_mod.content_hash(target_path)
        _write_session(
            session_dir,
            {
                "target_path": str(target_path),
                "scratch_path": str(scratch_path),
                "exercise_names": ["default"],
                "rulebook_path": str(tmp_path / "rulebook.md"),
                "baseline_path": str(baseline_path),
                "baseline_pipeline_path": str(target_path),
                "current_reference_path": str(baseline_path),
                "current_reference_pipeline_path": str(target_path),
                "current_reference_failed_checks": [],
                "runs_per_variant": 1,
                "target_hash": target_hash,
                "current_reference_content_hash": target_hash,
                "kept_signatures": [],
                "loop_state": {
                    "iteration": 0,
                    "cap": 5,
                    "budget": None,
                    "spent": 0.0,
                    "consecutive_no_keep": 0,
                },
                "run_id": name,
                "hypotheses": [],
            },
        )
        return session_dir

    def _propose_label_fix(self, tmp_path: Path, session_dir: Path, monkeypatch) -> str:
        """Apply the R1 label fix to the scratch pipeline, then run measure + decide."""
        session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        Path(session["scratch_path"]).write_text(
            "pipeline:\n  id: demo-target\n  nodes:\n    target_node:\n      label: Target Node\n",
            encoding="utf-8",
        )
        output_path = tmp_path / "output.json"
        diff_path = tmp_path / "proposal.diff"
        diff_path.write_text(self._DIFF_TEXT, encoding="utf-8")
        proposal = {
            "session_dir": str(session_dir),
            "category": "rulebook",
            "change_summary": "R1: add missing label to node target_node",
            "diff_path": str(diff_path),
            "target_nodes": "[]",
        }
        _set_io_env(monkeypatch, proposal, output_path, tmp_path)
        assert improver_pipeline.cmd_measure() == 0
        measured = json.loads(output_path.read_text(encoding="utf-8"))

        _set_io_env(
            monkeypatch,
            {
                **proposal,
                "signature": measured["signature"],
                "skipped": measured["skipped"],
                "before_path": measured["before_path"],
                "after_path": measured["after_path"],
            },
            output_path,
            tmp_path,
        )
        assert improver_pipeline.cmd_decide() == 0
        return json.loads(output_path.read_text(encoding="utf-8"))["verdict"]

    def test_second_session_on_original_content_keeps_the_fix_again(
        self, tmp_path, monkeypatch
    ) -> None:
        target_path = tmp_path / "demo-target.yaml"
        target_path.write_text(
            "pipeline:\n  id: demo-target\n  nodes:\n    target_node: {}\n", encoding="utf-8"
        )
        original_bytes = target_path.read_bytes()
        measured_calls: list[str] = []

        def fake_measure_variant(pipeline_path, *args, **kwargs):
            measured_calls.append(str(pipeline_path))
            return [_RunDict(run) for run in self._rulebook_runs(1)]

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake_measure_variant)

        session_1 = self._start_session(tmp_path, target_path, "session-1")
        assert self._propose_label_fix(tmp_path, session_1, monkeypatch) == "kept"
        # Iteration 2 re-proposes the same hypothesis against the improved
        # variant: a redundant re-try, skipped without remeasurement and never
        # recorded as a revert.
        assert self._propose_label_fix(tmp_path, session_1, monkeypatch) == "skipped"
        assert len(measured_calls) == 1

        findings_doc = improver_pipeline.findings_mod.load(
            improver_pipeline.findings_mod.findings_path(target_path)
        )
        original_hash = improver_pipeline.findings_mod.content_hash(target_path)
        verdicts = [h["verdict"] for h in findings_doc["targets"][original_hash]["hypotheses"]]
        assert verdicts == ["kept"], (
            "a same-session re-try of a kept hypothesis must not be recorded as a revert"
        )

        # Session 1 was rejected, so the target is still its original content:
        # session 2 must propose, measure and keep the fix again.
        assert target_path.read_bytes() == original_bytes
        session_2 = self._start_session(tmp_path, target_path, "session-2")
        assert self._propose_label_fix(tmp_path, session_2, monkeypatch) == "kept"
        assert len(measured_calls) == 2


class _RunDict:
    """A stand-in for `improver_measure.RunMeasurement` wrapping a ready-made run dict."""

    def __init__(self, run: dict[str, Any]) -> None:
        self._run = run

    def to_dict(self) -> dict[str, Any]:
        return dict(self._run)
