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
"""skill-to-pipeline closing report, driven through its `report` step (REQ-PLATFORM-053 AC-003, AC-004)."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

_SCRIPTS = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "skill-to-pipeline"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS))

import skill_to_pipeline as driver_mod  # noqa: E402

_SELECTION = {"exercises_hash": "sha256:ex", "runs_per_variant": 1, "binding_profile": ""}


def _hash(text: str) -> str:
    return f"sha256:{hashlib.sha256(text.encode('utf-8')).hexdigest()}"


def _run(tokens: int | None, seconds: float = 5.0) -> dict[str, Any]:
    return {
        "exercise": "ex",
        "passed": True,
        "failed_checks": [],
        "trace": {},
        "metrics": {"total_tokens": tokens, "wall_clock_seconds": seconds},
    }


def _pipeline_text(**nodes: dict[str, Any]) -> str:
    document = {"pipeline": {"id": "vetted", "nodes": {"begin": {"type": "start"}, **nodes}}}
    return yaml.safe_dump(document, sort_keys=False)


class _Vetting:
    """A workspace as the improver leaves it: pipeline, baseline and findings file."""

    def __init__(self, directory: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.directory = directory
        self.monkeypatch = monkeypatch
        self.generated = directory / "vetted.yaml"
        self.baseline = directory / "vetted-skill-baseline.yaml"
        self.baseline.write_text("pipeline: {id: base}\n", encoding="utf-8")
        self.targets: dict[str, Any] = {}
        self.staged_hash = ""

    def section(
        self,
        text: str,
        *,
        baseline: list[dict[str, Any]] | None = None,
        measured: list[dict[str, Any]] | None = None,
        hypotheses: list[dict[str, Any]] | None = None,
        review: str = "approved",
        session: str = "s1",
        stop_reason: str = "iteration cap reached",
    ) -> None:
        """Record one target version's history and make it the staged pipeline."""
        self.staged_hash = _hash(text)
        self.generated.write_text(text, encoding="utf-8")
        records = [{"baseline_hash": _hash(self.baseline.read_text()), "runs": baseline}]
        self.targets[self.staged_hash] = {
            "baselines": [{**_SELECTION, **r} for r in records] if baseline else [],
            "target_measurements": [{**_SELECTION, "runs": measured}] if measured else [],
            "hypotheses": hypotheses or [],
            "sessions": [
                {**_SELECTION, "session": session, "stop_reason": stop_reason, "review": review}
            ],
        }

    def report(self, applied: str = "true", **inputs: str) -> str:
        findings = {"version": 1, "pipeline_id": "vetted", "targets": self.targets}
        (self.directory / "vetted.findings.yaml").write_text(yaml.safe_dump(findings))
        code, report = self.run_step(applied, **inputs)
        assert code == 0
        return report

    def run_step(self, applied: str = "true", **inputs: str) -> tuple[int, str]:
        input_file, output_file = self.directory / "in.json", self.directory / "out.json"
        values = {
            "generated_path": str(self.generated),
            "baseline_path": str(self.baseline),
            "target_hash": self.staged_hash,
            "applied": applied,
            "baseline_tier": "",
            "baseline_tiers": "[]",
            **inputs,
        }
        input_file.write_text(json.dumps(values), encoding="utf-8")
        self.monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        self.monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        code = driver_mod.main(["report"])
        return code, json.loads(output_file.read_text())["report"] if code == 0 else ""


@pytest.fixture()
def vetting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Vetting:
    return _Vetting(tmp_path, monkeypatch)


def _hypothesis(tokens: int, verdict: str, variant: str, session: str = "s1") -> dict[str, Any]:
    return {
        "id": "h1",
        "verdict": verdict,
        "measured": True,
        "session": session,
        "variant_hash": _hash(variant),
        "after": [_run(tokens)],
    }


def test_figures_are_medians_of_the_measured_runs(vetting: _Vetting) -> None:
    vetting.section(
        _pipeline_text(),
        baseline=[_run(400, 5.0), _run(400, 7.0)],
        measured=[_run(900, 11.0), _run(900, 13.0)],
    )
    report = vetting.report()
    assert "| Median tokens | 900 | 400 |" in report
    assert "| Median wall-clock seconds | 12 | 6 |" in report
    assert "ex: 2/2 runs passed" in report
    assert report.endswith("Start the pipeline with: ai vetted\n")


def test_extra_cost_names_the_nodes_that_back_each_item(vetting: _Vetting) -> None:
    text = _pipeline_text(
        review={"type": "review"},
        build={"type": "script"},
        ask={"type": "script", "interactive": True},
        sub={"type": "pipeline"},
        plain={"type": "agent"},
    )
    vetting.section(text, baseline=[_run(400)], measured=[_run(900)])
    report = vetting.report()
    assert "- supervision: review, ask\n" in report
    assert "- determinism: build, ask\n" in report
    assert "- reach: sub" in report
    assert "does not earn its cost" not in report


def test_an_agent_router_node_backs_reach(vetting: _Vetting) -> None:
    text = _pipeline_text(route={"type": "agent_router"})
    vetting.section(text, baseline=[_run(400)], measured=[_run(900)])
    assert "- reach: route" in vetting.report()


def test_costlier_pipeline_with_no_backing_node_does_not_earn_its_cost(vetting: _Vetting) -> None:
    vetting.section(
        _pipeline_text(plain={"type": "agent"}), baseline=[_run(400)], measured=[_run(900)]
    )
    assert "does not earn its cost" in vetting.report()


def test_cheaper_pipeline_states_no_extra_cost(vetting: _Vetting) -> None:
    vetting.section(_pipeline_text(), baseline=[_run(400)], measured=[_run(300)])
    assert "do not exceed the baseline's" in vetting.report()


def test_missing_token_figures_state_no_comparison(vetting: _Vetting) -> None:
    vetting.section(_pipeline_text(), baseline=[_run(None)], measured=[_run(None)])
    assert "no cost comparison" in vetting.report()


def test_an_applied_change_is_reported_with_its_own_measurement(vetting: _Vetting) -> None:
    variant = _pipeline_text(plain={"type": "agent", "model": "haiku"})
    vetting.section(
        _pipeline_text(plain={"type": "agent"}),
        baseline=[_run(100)],
        measured=[_run(300)],
        hypotheses=[_hypothesis(50, "kept", variant)],
    )
    vetting.generated.write_text(variant, encoding="utf-8")
    assert "| Median tokens | 50 | 100 |" in vetting.report()


def test_a_rejected_change_never_supplies_the_figures(vetting: _Vetting) -> None:
    variant = _pipeline_text(plain={"type": "agent", "model": "haiku"})
    vetting.section(
        _pipeline_text(plain={"type": "agent"}),
        baseline=[_run(100)],
        measured=[_run(300)],
        hypotheses=[_hypothesis(50, "kept", variant)],
        review="rejected",
    )
    report = vetting.report(applied="false")
    assert "| Median tokens | 300 | 100 |" in report
    assert "rejected" in report


def test_a_reverted_variant_never_stands_in_for_the_pipeline(vetting: _Vetting) -> None:
    stop = "token budget would be exceeded by the next measured step"
    vetting.section(
        _pipeline_text(),
        baseline=[_run(100)],
        hypotheses=[_hypothesis(50, "reverted", "other")],
        stop_reason=stop,
    )
    report = vetting.report()
    assert "| Median tokens | not measured | 100 |" in report
    assert stop in report
    assert "do not exceed" not in report


def test_an_unmeasured_baseline_is_reported_not_failed(vetting: _Vetting) -> None:
    vetting.section(_pipeline_text(), stop_reason="token budget would be exceeded")
    code, _ = vetting.run_step()
    assert code == 1, "a missing findings file stays an error"
    report = vetting.report()
    assert "| Median tokens | not measured | not measured |" in report
    assert "token budget would be exceeded" in report


def test_the_reason_the_target_was_not_measured_is_reported(vetting: _Vetting) -> None:
    vetting.section(_pipeline_text(), baseline=[_run(100)])
    session = vetting.targets[vetting.staged_hash]["sessions"][0]
    session["target_not_measured"] = "run timed out after 60s"
    assert "The unmodified pipeline was not measured: run timed out after 60s." in vetting.report()


def test_a_repeat_run_reads_the_current_version_and_session(vetting: _Vetting) -> None:
    version_a, version_b = _pipeline_text(), _pipeline_text(plain={"type": "agent"})
    vetting.section(
        version_a,
        baseline=[_run(100)],
        measured=[_run(50)],
        hypotheses=[_hypothesis(7, "kept", version_a, session="earlier")],
    )
    vetting.section(version_b, baseline=[_run(100)], measured=[_run(900)])
    vetting.generated.write_text(version_a, encoding="utf-8")
    vetting.staged_hash = _hash(version_a)
    assert "| Median tokens | 50 | 100 |" in vetting.report()


def test_the_tier_is_the_one_the_baseline_was_staged_with(vetting: _Vetting) -> None:
    vetting.section(
        _pipeline_text(plain={"type": "agent", "model": "haiku"}),
        baseline=[_run(2)],
        measured=[_run(1)],
    )
    report = vetting.report(baseline_tier="opus", baseline_tiers='["sonnet", "opus"]')
    assert "use tiers sonnet, opus" in report
    assert "the baseline uses the highest, opus" in report


def test_a_tier_that_cannot_be_ranked_is_named(vetting: _Vetting) -> None:
    vetting.section(_pipeline_text(), baseline=[_run(2)], measured=[_run(1)])
    report = vetting.report(baseline_tier="haiku", baseline_tiers='["haiku", "house-model"]')
    assert "cannot be ranked: house-model" in report
