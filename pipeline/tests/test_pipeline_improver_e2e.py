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

"""End-to-end integration test for the pipeline improver (REQ-PLATFORM-052 task 08).

Drives the real `pipeline-improver.yaml` under the `artalized` pack, deployed
into a real workspace (`deploy_pack`) and triggered as a real
`artalized-engine run` subprocess under `--binding-profile mock` -- the
improver's own two agent nodes (`propose`, and any simulated-user HITL
answering inside a measurement run) are mocked, but everything else is real:
the engine subprocess, the isolated per-hypothesis measurement subprocesses
it spawns in turn, the SQLite state DBs, and the git snapshot each
measurement run clones from.

The target pipeline under improvement is a tiny script-only pipeline
(`begin -> target_node`) with `target_node` missing a `label` -- an R1
rulebook violation the improver's own `improver-propose` mock workflow
(task 03) always proposes fixing by adding one. Every measurement run under
`--binding-profile mock` for the target reuses the *default* profile
internally (`improver_pipeline.py`'s `cmd_baseline`/`cmd_measure` hardcode
`"default"` for the pipeline being measured, since the improver measures a
pipeline as it is meant to really run) which is fine here: the target has no
agent nodes at all, so no binding resolution is needed for it either way.

Every subprocess this test starts is bounded by a wall-clock timeout so a
hang degrades to a clear assertion failure rather than an unbounded pytest
hang (memory note: engine e2e tests can hang).
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_findings as findings_mod  # noqa: E402

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from artalized_pipeline.drained_process import DrainedProcess  # noqa: E402
from artalized_pipeline.run_launcher import (  # noqa: E402
    build_worker_command,
    create_test_run,
    finish_test_run,
)
from tests._improver_exercise_helpers import exercise_body, write_exercises  # noqa: E402

_TARGET_ID = "improver-e2e-target"
_RUN_TIMEOUT_SECONDS = 300
_POLL_INTERVAL_SECONDS = 0.2
_REVIEW_CONTENT_BLOCK_TYPE = "review"

_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    response TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    run_id TEXT,
    node_run_id TEXT,
    node_label TEXT,
    turn_index INTEGER NOT NULL DEFAULT 0,
    content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT
);
"""


def _write_target_pipeline(
    workspace: Path,
    *,
    pipeline_id: str = _TARGET_ID,
    target_node_label: str | None = None,
) -> Path:
    """A script-only pipeline whose `target_node` has no `label` (R1 violation) by default.

    ``target_node_label`` lets a caller pre-set the label the mock propose
    workflow always proposes adding (``"Target Node"``), so the proposed
    edit is a no-op and the rulebook metric does not improve -- a
    deterministic way to force a "reverted" verdict without a live LLM.
    """
    target_node: dict = {"type": "script", "script": "echo hello", "outputs": {"output": "stdout"}}
    if target_node_label is not None:
        target_node["label"] = target_node_label
    config = {
        "pipeline": {
            "id": pipeline_id,
            "pack": "artalized/reference",
            "user_invocable": True,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "target_node": target_node,
            },
        }
    }
    pipelines_dir = workspace / ".artalized" / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    path = pipelines_dir / f"{pipeline_id}.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    write_exercises(path)
    return path


def _pipeline_improver_yaml(workspace: Path) -> Path:
    return (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "artalized"
        / "pipelines"
        / "pipeline-improver.yaml"
    )


def _ensure_hitl_schema(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(_HITL_ITEMS_SCHEMA)
        conn.commit()
    finally:
        conn.close()


def _pending_review_items(db_path: Path) -> list[dict]:
    if not db_path.exists():
        return []
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM hitl_items WHERE status = 'pending'").fetchall()
    finally:
        conn.close()
    items = []
    for row in rows:
        blocks = row["content_blocks"]
        if not blocks:
            continue
        try:
            parsed = json.loads(blocks)
        except (json.JSONDecodeError, ValueError):
            continue
        if isinstance(parsed, list) and any(
            isinstance(b, dict) and b.get("type") == _REVIEW_CONTENT_BLOCK_TYPE for b in parsed
        ):
            items.append(dict(row))
    return items


def _resolve_review_item(db_path: Path, item_id: str, decision: str, feedback: str | None) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? WHERE id = ?",
            (
                json.dumps({"decision": decision, "feedback": feedback}),
                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                item_id,
            ),
        )
        conn.commit()
    finally:
        conn.close()


# On a busy computer a run can take seconds longer than the one it is compared with, which the
# default tolerance rightly calls a regression. These tests are about something else.
_REGRESSION_TOLERANCE = "10"


def _run_improver(
    workspace: Path,
    db_path: Path,
    decisions: list[tuple[str, str | None]],
    *,
    iteration_cap: int = 2,
    runs_per_variant: int = 2,
    target_pipeline_id: str = _TARGET_ID,
    token_budget: str | None = "200000",
) -> int:
    """Run pipeline-improver.yaml to completion, resolving each gate review in turn.

    `decisions` is consumed in order as successive gate reviews appear (the
    reject loop-back re-runs `report`, which opens a fresh review item); any
    review beyond the supplied decisions defaults to an approval, so a
    caller only needs to name the decisions it cares about.
    """
    _ensure_hitl_schema(db_path)
    env = dict(os.environ)
    env["ARTALIZED_SANDBOX"] = "disabled"

    improver_yaml = _pipeline_improver_yaml(workspace)
    run_inputs = {
        "target_pipeline": target_pipeline_id,
        "iteration_cap": str(iteration_cap),
        "runs_per_variant": str(runs_per_variant),
        "regression_tolerance": _REGRESSION_TOLERANCE,
    }
    budget_args: list[str] = []
    if token_budget is not None:
        run_inputs["token_budget"] = token_budget
        budget_args = ["--input", f"token_budget={token_budget}"]
    run_id = create_test_run(
        improver_yaml, workspace, db_path, inputs=run_inputs, binding_profile="mock"
    )
    process = DrainedProcess(
        build_worker_command(
            run_id,
            improver_yaml,
            workspace,
            db_path,
            [
                "--binding-profile",
                "mock",
                "--input",
                f"target_pipeline={target_pipeline_id}",
                "--input",
                f"iteration_cap={iteration_cap}",
                "--input",
                f"runs_per_variant={runs_per_variant}",
                "--input",
                f"regression_tolerance={_REGRESSION_TOLERANCE}",
                *budget_args,
            ],
        ),
        cwd=workspace,
        env=env,
    )

    resolved_ids: set[str] = set()
    remaining = list(decisions)
    deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
    try:
        while True:
            if process.poll() is not None:
                finish_test_run(
                    db_path,
                    run_id,
                    None if process.returncode == 0 else RuntimeError("improver run failed"),
                )
                return process.returncode
            for item in _pending_review_items(db_path):
                if item["id"] in resolved_ids:
                    continue
                decision, feedback = remaining.pop(0) if remaining else ("approved", None)
                _resolve_review_item(db_path, item["id"], decision, feedback)
                resolved_ids.add(item["id"])
            if time.monotonic() > deadline:
                process.kill()
                process.wait()
                raise AssertionError(
                    f"improver run exceeded {_RUN_TIMEOUT_SECONDS}s wall-clock cap"
                )
            time.sleep(_POLL_INTERVAL_SECONDS)
    finally:
        process.stop()


def _run_row(db_path: Path, pipeline_id: str) -> tuple[str | None, str | None]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT id, status FROM runs WHERE pipeline_id = ? ORDER BY rowid DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()
    finally:
        conn.close()
    return (row["id"], row["status"]) if row else (None, None)


def _node_output(db_path: Path, run_id: str, short_id: str) -> str | None:
    """The named output channel's value from a script node's recorded `output` JSON."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT output FROM node_runs WHERE run_id = ? AND short_id = ? ORDER BY rowid DESC LIMIT 1",
            (run_id, short_id),
        ).fetchone()
    finally:
        conn.close()
    if row is None or row["output"] is None:
        return None
    try:
        parsed = json.loads(row["output"])
    except (json.JSONDecodeError, ValueError):
        return row["output"]
    return parsed.get(short_id) if short_id in parsed else parsed


def _baseline_run_dir_count(workspace: Path) -> int:
    """Count leaf measurement run directories for the whole-target (baseline) variant.

    `measure_variant`'s scratch dir is named after the *measured* pipeline
    file's own stem: the baseline step measures `baseline_pipeline_path`
    (the target itself, `f"{_TARGET_ID}.yaml"`), while every hypothesis
    measurement instead measures a `harness.yaml` (once `target_nodes` is
    non-empty) -- a different stem -- so counting only the target-id variant
    isolates baseline measurement activity from hypothesis remeasurement.
    """
    improver_root = workspace / ".artalized" / "improver"
    if not improver_root.is_dir():
        return 0
    count = 0
    for session_dir in improver_root.iterdir():
        variant_dir = session_dir / "runs" / _TARGET_ID
        if variant_dir.is_dir():
            count += sum(1 for p in variant_dir.iterdir() if p.is_dir())
    return count


def _hypothesis_variant_run_dir_count(workspace: Path, variant_stem: str) -> int:
    """Count leaf measurement run directories for a hypothesis variant (e.g. a harness).

    Mirrors `_baseline_run_dir_count`'s shape but for a named hypothesis
    variant rather than the whole-target baseline -- used to assert that a
    known-reverted hypothesis is skipped without remeasurement in a later
    session (bug-001).
    """
    improver_root = workspace / ".artalized" / "improver"
    if not improver_root.is_dir():
        return 0
    count = 0
    for session_dir in improver_root.iterdir():
        variant_dir = session_dir / "runs" / variant_stem
        if variant_dir.is_dir():
            count += sum(1 for p in variant_dir.iterdir() if p.is_dir())
    return count


@pytest.fixture()
def _e2e_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    _write_target_pipeline(workspace)

    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

    db_path = workspace / ".artalized" / "improver-e2e-state.db"

    return workspace, db_path


class TestApprovedSession:
    """AC 2-4, AC-7, AC-8: a keepable hypothesis, approved at the gate."""

    def test_approval_applies_the_diff_and_writes_findings(self, _e2e_workspace) -> None:
        workspace, db_path = _e2e_workspace
        target_path = workspace / ".artalized" / "pipelines" / f"{_TARGET_ID}.yaml"
        before_bytes = target_path.read_bytes()

        returncode = _run_improver(workspace, db_path, decisions=[("approved", None)])
        assert returncode == 0

        run_id, status = _run_row(db_path, "pipeline-improver")
        assert status == "completed"

        report = _node_output(db_path, run_id, "report") or ""
        assert report.startswith(f"# Proposal for {_TARGET_ID}")
        assert "Stop reason:" in report
        assert "Session spend:" in report

        after_bytes = target_path.read_bytes()
        assert after_bytes != before_bytes, "approval should have applied the proposed edit"
        after_doc = yaml.safe_load(after_bytes)
        assert after_doc["pipeline"]["nodes"]["target_node"]["label"] == "Target Node"

        findings_path = findings_mod.findings_path(target_path)
        assert findings_path.exists()
        findings_doc = findings_mod.load(findings_path)
        targets = findings_doc.get("targets", {})
        assert targets, "expected at least one target entry in the findings file"
        hypotheses = next(iter(targets.values())).get("hypotheses", [])
        assert len(hypotheses) >= 1
        for hypothesis in hypotheses:
            for field_name in (
                "iteration",
                "category",
                "change_summary",
                "signature",
                "verdict",
                "reason",
                "session",
            ):
                assert field_name in hypothesis, (
                    f"hypothesis missing documented field {field_name!r}"
                )

        # Every workspace file outside the approved target, its findings
        # sidecar and its (read-only) exercises file is untouched by the session -- the improver's own scratch
        # state lives entirely under `.artalized/improver/`.
        caller_owned = {
            p
            for p in workspace.rglob("*")
            if p.is_file()
            and ".artalized/improver" not in p.as_posix()
            and ".artalized/improver-e2e-state.db" not in p.as_posix()
        }
        unexpected = {
            p
            for p in caller_owned
            if p != target_path
            and p != findings_path
            and not p.name.endswith(".exercises.json")
            and "packs-fetched" not in p.as_posix()
        }
        assert not unexpected, f"unexpected workspace mutation: {unexpected}"


class TestRejectedSession:
    """AC 8: rejecting leaves the target byte-identical; findings still written."""

    def test_rejection_leaves_target_unchanged_then_closes_on_approval(
        self, _e2e_workspace
    ) -> None:
        workspace, db_path = _e2e_workspace
        target_path = workspace / ".artalized" / "pipelines" / f"{_TARGET_ID}.yaml"
        before_bytes = target_path.read_bytes()

        # First gate review rejects with feedback (the reject loop-back
        # re-runs `report` and opens a second review item); the second
        # review approves to close the now-unchanged session.
        returncode = _run_improver(
            workspace,
            db_path,
            decisions=[("rejected", "not yet"), ("approved", None)],
        )
        assert returncode == 0

        run_id, status = _run_row(db_path, "pipeline-improver")
        assert status == "completed"

        after_bytes = target_path.read_bytes()
        assert after_bytes == before_bytes, (
            "a rejected session must leave the target byte-identical"
        )

        findings_path = findings_mod.findings_path(target_path)
        assert findings_path.exists(), "findings must be written even when the session is rejected"


class TestSecondSessionReusesBaseline:
    """AC 7: a second session on the unchanged target reuses the cached baseline."""

    def test_no_new_baseline_measurement_on_an_unchanged_target(self, _e2e_workspace) -> None:
        workspace, db_path = _e2e_workspace

        # First session: reject so the target stays byte-identical afterwards.
        _run_improver(
            workspace,
            db_path,
            decisions=[("rejected", "not yet"), ("approved", None)],
        )
        baseline_runs_after_first = _baseline_run_dir_count(workspace)
        assert baseline_runs_after_first > 0, "the first session must have measured a real baseline"

        # Second session: same unchanged target, same exercises -- the baseline
        # cache (keyed by target hash + exercises hash + runs_per_variant) must
        # be reused rather than re-measured.
        target_path = workspace / ".artalized" / "pipelines" / f"{_TARGET_ID}.yaml"
        target_hash = findings_mod.content_hash(target_path)
        findings_path = findings_mod.findings_path(target_path)
        baselines_after_first = findings_mod.load(findings_path)["targets"][target_hash][
            "baselines"
        ]
        assert len(baselines_after_first) == 1

        db_path_2 = workspace / ".artalized" / "improver-e2e-state-2.db"
        _run_improver(workspace, db_path_2, decisions=[("approved", None)])

        # Counted from the findings file's baseline records rather than from
        # whole-target run directories: a harnessed keep's whole-target
        # confirmation run shares the target's file stem, and the second
        # session legitimately re-measures (and confirms) the fix the first,
        # rejected session kept (bug-025) -- only a cache miss appends a
        # baseline record.
        baselines_after_second = findings_mod.load(findings_path)["targets"][target_hash][
            "baselines"
        ]
        assert baselines_after_second == baselines_after_first, (
            "a second session on an unchanged target measured a new baseline "
            "instead of reusing the cached one"
        )


class TestSecondSessionSkipsRevertedHypothesis:
    """bug-001: a hypothesis reverted in one session is not re-attempted in a later one.

    The mock `improver-propose` workflow always proposes the same edit
    (adding ``label: Target Node`` to ``target_node``). Pre-setting that
    exact label on the target makes the proposed edit a no-op: the rulebook
    metric does not improve, so `decide` reverts it deterministically,
    without needing a live LLM to produce a different, worse edit.
    """

    _REVERT_TARGET_ID = "improver-e2e-revert-target"

    def test_reverted_hypothesis_skipped_without_remeasurement_next_session(self, tmp_path) -> None:
        workspace = tmp_path / "caller"
        workspace.mkdir()
        deploy_pack(_REPO_ROOT, "artalized", workspace)
        target_path = _write_target_pipeline(
            workspace, pipeline_id=self._REVERT_TARGET_ID, target_node_label="Target Node"
        )
        before_bytes = target_path.read_bytes()

        db_path_1 = workspace / ".artalized" / "improver-revert-state-1.db"
        returncode = _run_improver(
            workspace,
            db_path_1,
            decisions=[("approved", None)],
            target_pipeline_id=self._REVERT_TARGET_ID,
        )
        assert returncode == 0
        assert target_path.read_bytes() == before_bytes, "a no-op edit reverts to byte-identical"

        findings_path = findings_mod.findings_path(target_path)
        findings_doc = findings_mod.load(findings_path)
        target_hash = findings_mod.content_hash(target_path)
        hypotheses = findings_doc["targets"][target_hash]["hypotheses"]
        # `iteration_cap=2` with the mock always proposing the same no-op
        # edit stops the session (2 consecutive non-kept attempts) after
        # exactly 2 recorded hypotheses -- the second one is *already* a
        # same-session skip (`is_known_reverted` fires as soon as the first
        # attempt's revert is recorded), the same signature-matching path
        # bug-001 is about, just within one session instead of across two.
        assert len(hypotheses) == 2
        assert all(h["verdict"] == "reverted" for h in hypotheses), (
            "the no-op label edit must not have measured as an improvement"
        )
        assert hypotheses[0]["signature"] == hypotheses[1]["signature"]

        harness_runs_after_first_session = _hypothesis_variant_run_dir_count(
            workspace, "harness_after"
        )
        assert harness_runs_after_first_session > 0, (
            "the first attempt must have measured the hypothesis for real"
        )

        # Second, independent session against the same (still byte-identical)
        # target: the identical proposed edit must hash to the same
        # signature (bug-001 -- previously the diff embedded the
        # per-session scratch path and never matched across sessions) and
        # every attempt in this session must be skipped without
        # remeasurement, so no new harness run directories appear.
        db_path_2 = workspace / ".artalized" / "improver-revert-state-2.db"
        returncode = _run_improver(
            workspace,
            db_path_2,
            decisions=[("approved", None)],
            target_pipeline_id=self._REVERT_TARGET_ID,
        )
        assert returncode == 0

        harness_runs_after_second_session = _hypothesis_variant_run_dir_count(
            workspace, "harness_after"
        )
        assert harness_runs_after_second_session == harness_runs_after_first_session, (
            "a hypothesis already reverted in an earlier session was remeasured instead of skipped"
        )

        findings_doc = findings_mod.load(findings_path)
        hypotheses = findings_doc["targets"][target_hash]["hypotheses"]
        assert len(hypotheses) == 4
        assert all(h["verdict"] == "reverted" for h in hypotheses)
        assert all(h["signature"] == hypotheses[0]["signature"] for h in hypotheses), (
            "the identical proposed edit must hash to the same signature across sessions"
        )


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))


class TestEveryExerciseMeasured:
    """REQ-PLATFORM-060 AC-005: only target + run count are inputs; every exercise is measured."""

    def test_baseline_and_variants_run_every_exercise(self, tmp_path, monkeypatch) -> None:
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        workspace = tmp_path / "caller"
        workspace.mkdir()
        deploy_pack(_REPO_ROOT, "artalized", workspace)
        target_path = _write_target_pipeline(workspace)
        write_exercises(
            target_path,
            {
                "first": exercise_body(),
                "second": exercise_body(
                    checks=[
                        {"type": "node_output_contains", "node": "target_node", "text": "hello"}
                    ]
                ),
            },
        )

        db_path = workspace / ".artalized" / "improver-every-exercise.db"
        returncode = _run_improver(workspace, db_path, decisions=[("approved", None)])
        assert returncode == 0

        findings_doc = findings_mod.load(findings_mod.findings_path(target_path))
        section = next(iter(findings_doc["targets"].values()))
        baseline_runs = section["baselines"][0]["runs"]
        assert sorted(run["exercise"] for run in baseline_runs) == [
            "first",
            "first",
            "second",
            "second",
        ]
        assert section["hypotheses"], "a variant must have been measured against the exercises"
