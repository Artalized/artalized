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

"""REQ-PLATFORM-061 task 05: the evaluate gate in `decide`, `evaluate_prepare` and the pipeline wiring."""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_decide  # noqa: E402
import improver_findings  # noqa: E402
import improver_pipeline  # noqa: E402

_PIPELINE_PATH = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "pipeline-improver.yaml"


def _run(tokens: int, trace: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "run_id": "r",
        "status": "completed",
        "passed": True,
        "failed_checks": [],
        "metrics": {"total_tokens": tokens, "cost": float(tokens), "wall_clock_seconds": 1.0},
        "trace": trace,
    }


def _setup(
    tmp_path: Path, monkeypatch, inputs: dict[str, str], extra_session: dict[str, Any] | None = None
):
    session_dir = tmp_path / "session"
    session_dir.mkdir()
    (tmp_path / "target.yaml").write_text("pipeline: {id: t}\n", encoding="utf-8")
    (tmp_path / "scratch.yaml").write_text("pipeline: {id: t}\n", encoding="utf-8")
    (session_dir / "before.json").write_text(json.dumps([_run(100)]), encoding="utf-8")
    (session_dir / "after.json").write_text(json.dumps([_run(10)]), encoding="utf-8")
    session = {
        "target_path": str(tmp_path / "target.yaml"),
        "scratch_path": str(tmp_path / "scratch.yaml"),
        "baseline_path": str(session_dir / "before.json"),
        "current_reference_path": str(session_dir / "before.json"),
        "target_hash": "h",
        "run_id": "session-run",
        "hypotheses": [],
        "runs_per_variant": 1,
        "loop_state": {
            "iteration": 0,
            "cap": 3,
            "budget": None,
            "spent": 0.0,
            "consecutive_no_keep": 0,
        },
    }
    session.update(extra_session or {})
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
    base = {
        "session_dir": str(session_dir),
        "category": "cost",
        "signature": "sig",
        "skipped": "false",
        "after_path": str(session_dir / "after.json"),
        "change_summary": "trim",
    }
    base.update(inputs)
    input_path = tmp_path / "input.json"
    input_path.write_text(json.dumps(base), encoding="utf-8")
    output_path = tmp_path / "output.json"
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_path))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
    monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
    return session_dir, output_path


def _saved(session_dir: Path) -> dict[str, Any]:
    return json.loads((session_dir / "session.json").read_text(encoding="utf-8"))


class TestDecideEvaluationGate:
    def test_degraded_overrides_kept_metrics(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "degraded",
                "high_level_verdict": "achieved",
                "evaluation_reason": "in-depth: confirmed effect missing",
                "evaluation_effects": json.dumps(
                    [{"id": "file_written:run:out.md", "status": "missing"}]
                ),
            },
        )
        assert improver_pipeline.cmd_decide() == 0
        hypothesis = _saved(session_dir)["hypotheses"][-1]
        assert hypothesis["verdict"] == "reverted"
        assert hypothesis["reason"].startswith("evaluation: in-depth: confirmed effect missing")
        assert "file_written:run:out.md" in hypothesis["reason"]
        assert "metrics:" in hypothesis["reason"]

    def test_high_level_degraded_reverts(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "ok",
                "high_level_verdict": "degraded",
                "evaluation_reason": "purpose lost",
            },
        )
        improver_pipeline.cmd_decide()
        assert _saved(session_dir)["hypotheses"][-1]["verdict"] == "reverted"

    def test_ok_evaluation_keeps_improved_variant(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "ok",
                "high_level_verdict": "achieved",
                "evaluation_reason": "fine",
            },
        )
        improver_pipeline.cmd_decide()
        hypothesis = _saved(session_dir)["hypotheses"][-1]
        assert hypothesis["verdict"] == "kept"
        assert hypothesis["evaluation"]["overall"] == "ok"

    def test_not_evaluated_on_measured_run_fails_closed(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "not_evaluated",
                "high_level_verdict": "not_evaluated",
                "evaluation_reason": "no evidence",
            },
        )
        improver_pipeline.cmd_decide()
        hypothesis = _saved(session_dir)["hypotheses"][-1]
        assert hypothesis["verdict"] == "reverted"
        assert "failing closed" in hypothesis["reason"]

    def test_the_propose_rationale_is_recorded_in_the_findings_hypothesis(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "rationale": "Plan reads one file and needs no deep reasoning.",
                "evaluation_overall": "ok",
                "high_level_verdict": "achieved",
                "evaluation_reason": "fine",
            },
        )

        improver_pipeline.cmd_decide()

        findings = improver_findings.load(improver_pipeline._findings_path(_saved(session_dir)))
        hypothesis = findings["targets"]["h"]["hypotheses"][-1]
        assert hypothesis["rationale"] == "Plan reads one file and needs no deep reasoning."

    def test_a_decide_without_a_rationale_records_none(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "ok",
                "high_level_verdict": "achieved",
                "evaluation_reason": "fine",
            },
        )

        improver_pipeline.cmd_decide()

        findings = improver_findings.load(improver_pipeline._findings_path(_saved(session_dir)))
        assert "rationale" not in findings["targets"]["h"]["hypotheses"][-1]

    def test_evaluate_tokens_charged_to_budget_not_medians(self, tmp_path, monkeypatch) -> None:
        db_path = tmp_path / "state.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE node_runs (run_id TEXT, short_id TEXT, attempt INTEGER, usage_input_tokens INTEGER, "
            "usage_output_tokens INTEGER, usage_cache_creation_tokens INTEGER, usage_cache_read_tokens INTEGER, "
            "usage_thinking_tokens INTEGER)"
        )
        conn.execute("INSERT INTO node_runs VALUES ('rid', 'evaluate', 1, 700, 300, 0, 0, 0)")
        conn.commit()
        conn.close()
        session_dir, _ = _setup(
            tmp_path,
            monkeypatch,
            {
                "evaluation_overall": "ok",
                "high_level_verdict": "achieved",
                "evaluation_reason": "fine",
            },
        )
        monkeypatch.setenv("ARTALIZED_DB_PATH", str(db_path))
        monkeypatch.setenv("ARTALIZED_RUN_ID", "rid")
        improver_pipeline.cmd_decide()
        saved = _saved(session_dir)
        assert saved["loop_state"]["spent"] == 1010.0  # 10 measured + 1000 evaluate
        assert [e for e in saved["attempt_ledger"] if e["kind"] == "evaluate"][0]["tokens"] == 1000
        assert saved["final_cross_medians"]["tokens"] == 10
        assert saved["hypotheses"][-1]["tokens_median"] == "100 -> 10"


class TestEvaluatePrepare:
    def _trace(self, with_file: bool) -> dict[str, Any]:
        files = [{"path": "out.md", "sha256": "a" * 64}] if with_file else []
        return {
            "files_written": files,
            "git_operations": {},
            "declared_outputs": {},
            "human_interactions": [],
            "decision_points": [],
        }

    def test_missing_effect_ids_reach_precheck_and_decide_reason(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, output_path = _setup(tmp_path, monkeypatch, {})
        inventory = {
            "exercise": "fixture",
            "effects": [
                {
                    "id": "file_written:run:out.md",
                    "kind": "file_written",
                    "node": "run",
                    "key": "out.md",
                    "confirmed": True,
                }
            ],
        }
        (session_dir / "inventory.json").write_text(json.dumps(inventory), encoding="utf-8")
        (session_dir / "after.json").write_text(
            json.dumps([_run(10, self._trace(False))]), encoding="utf-8"
        )
        (session_dir / "before.json").write_text(
            json.dumps([_run(100, self._trace(True))]), encoding="utf-8"
        )
        session = _saved(session_dir)
        session["inventory_path"] = str(session_dir / "inventory.json")
        (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
        monkeypatch.setenv(
            "ARTALIZED_INPUT_FILE",
            _rewrite_input(
                tmp_path,
                {
                    "step": "evaluate_prepare",
                    "session_dir": str(session_dir),
                    "after_path": str(session_dir / "after.json"),
                    "skipped": "false",
                },
            ),
        )
        assert improver_pipeline.cmd_evaluate_prepare() == 0
        outputs = json.loads(output_path.read_text(encoding="utf-8"))
        assert '"status": "missing"' in outputs["precheck"]
        assert "file_written:run:out.md" in outputs["precheck"]
        evidence = json.loads(Path(outputs["evidence_path"]).read_text(encoding="utf-8"))
        assert evidence["scope"] == "target" and "overlap" in evidence
        assert _saved(session_dir)["last_precheck_missing"] == ["file_written:run:out.md"]

    def test_a_partial_run_is_judged_beside_the_same_partial_run(
        self, tmp_path, monkeypatch
    ) -> None:
        """A step that was left out on purpose must not read as a step that lost its result."""
        session_dir, output_path = _setup(tmp_path, monkeypatch, {})
        effects = [
            {"id": f"tool:{node}", "kind": "tool", "node": node, "key": node, "confirmed": True}
            for node in ("write", "save")
        ]
        partial_before, partial_after = self._trace(False), self._trace(False)
        for name, content in {
            "inventory.json": {"exercise": "fixture", "effects": effects},
            "before.json": [_run(100, self._trace(True))],
            "before_harness.json": [_run(100, partial_before)],
            "after.json": [_run(10, partial_after)],
            "session.json": {
                **_saved(session_dir),
                "inventory_path": str(session_dir / "inventory.json"),
                "last_target_nodes": ["write"],
            },
        }.items():
            (session_dir / name).write_text(json.dumps(content), encoding="utf-8")
        inputs = {
            "step": "evaluate_prepare",
            "session_dir": str(session_dir),
            "after_path": str(session_dir / "after.json"),
            "skipped": "false",
        }
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", _rewrite_input(tmp_path, inputs))

        assert improver_pipeline.cmd_evaluate_prepare() == 0

        outputs = json.loads(output_path.read_text(encoding="utf-8"))
        evidence = json.loads(Path(outputs["evidence_path"]).read_text(encoding="utf-8"))
        assert evidence["scope"] == "harness"
        assert evidence["baseline_traces"] == [partial_before]
        assert [effect["id"] for effect in evidence["inventory"]["effects"]] == ["tool:write"]

    def test_skipped_measurement_is_marked_skipped(self, tmp_path, monkeypatch) -> None:
        session_dir, output_path = _setup(tmp_path, monkeypatch, {})
        monkeypatch.setenv(
            "ARTALIZED_INPUT_FILE",
            _rewrite_input(
                tmp_path,
                {
                    "step": "evaluate_prepare",
                    "session_dir": str(session_dir),
                    "skipped": "true",
                    "after_path": str(session_dir / "after.json"),
                },
            ),
        )
        assert improver_pipeline.cmd_evaluate_prepare() == 0
        outputs = json.loads(output_path.read_text(encoding="utf-8"))
        assert outputs["precheck"] == "skipped"
        evidence = json.loads(Path(outputs["evidence_path"]).read_text(encoding="utf-8"))
        assert evidence["skipped"] is True


def _rewrite_input(tmp_path: Path, data: dict[str, str]) -> str:
    path = tmp_path / "input2.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return str(path)


class TestReport:
    def test_report_shows_overlap_evaluation_and_evaluate_spend(self) -> None:
        session = {
            "hypotheses": [
                {
                    "iteration": 1,
                    "category": "cost",
                    "summary": "s",
                    "before_median": 1,
                    "after_median": 1,
                    "verdict": "kept",
                    "reason": "r",
                    "evaluation": {
                        "overall": "ok",
                        "high_level": "achieved",
                        "overlap": {"n.k": 0.5, "mean": 0.5},
                    },
                }
            ],
            "attempt_ledger": [{"kind": "evaluate", "tokens": 42, "iteration": 1}],
        }
        text = improver_decide.render_report({}, "h", session, "cap", "")
        assert "| Overlap | Evaluation |" in text
        assert "0.50 (n.k=0.50)" in text and "ok / achieved" in text
        assert "evaluate 42 tokens" in text


class TestPipelineTopology:
    def _nodes(self) -> dict[str, Any]:
        return yaml.safe_load(_PIPELINE_PATH.read_text(encoding="utf-8"))["pipeline"]["nodes"]

    def test_evaluate_is_blind_fresh_and_feeds_decide(self) -> None:
        nodes = self._nodes()
        evaluate = nodes["evaluate"]
        assert evaluate["context"] == "fresh" and evaluate["contract"] == "improver-evaluate"
        assert "model" not in evaluate and "base_session" not in evaluate
        references = json.dumps([nodes["evaluate"]["input"], nodes["evaluate_prepare"]["input"]])
        assert "nodes.propose." not in references and "nodes.apply_proposal." not in references
        assert nodes["evaluate_prepare"]["input"]["step"] == "evaluate_prepare"
        decide_inputs = json.dumps(nodes["decide"]["input"])
        assert (
            "nodes.evaluate.overall" in decide_inputs
            and "nodes.evaluate.high_level_verdict" in decide_inputs
        )
        assert nodes["decide"]["retry"]["from"] == "context"

    def test_decide_receives_the_propose_rationale_and_the_blind_evaluate_does_not(self) -> None:
        nodes = self._nodes()

        assert nodes["decide"]["input"]["rationale"] == "${nodes.propose.rationale}"
        assert "rationale" not in json.dumps(
            [nodes["evaluate"]["input"], nodes["evaluate_prepare"]["input"]]
        )

    def test_the_propose_context_tells_the_agent_to_state_a_tier_reason_in_its_rationale(
        self,
    ) -> None:
        context = (
            _REPO_ROOT / "packs" / "artalized" / "nodes" / "improver-propose" / "context.md"
        ).read_text(encoding="utf-8")

        flattened = " ".join(context.split())
        assert (
            "A tier change edits `model:` only and states why in `rationale`, never as a `model_reason:` line"
            in flattened
        )
