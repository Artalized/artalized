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

"""REQ-PLATFORM-065: the improver measures its target on a caller-chosen binding profile.

A target such as `acme-breakdown` declares `binding_profile: mock`, so an
improver session that always measured the target on its declared profile
recorded scripted-mock runs with no provider tokens even when the caller
wanted a real session. `target_binding_profile` selects the profile every
target measurement runs on, and is part of the baseline cache key so a mock
baseline is never reused for a real session.
"""

from __future__ import annotations

import json
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_findings as findings  # noqa: E402
import improver_pipeline  # noqa: E402

from tests.test_pipeline_improver_pipeline import _DriverHarness  # noqa: E402

_PIPELINE_PATH = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "pipeline-improver.yaml"


class _Measurement:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload

    def to_dict(self) -> dict[str, Any]:
        return self._payload


def _measured_run(run_id: str) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "status": "completed",
        "passed": True,
        "failed_checks": [],
        "trace": {},
        "metrics": {"total_tokens": 10, "cost": None, "wall_clock_seconds": 1.0},
    }


def _write_target(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "target-pipeline.yaml"
    doc = {"pipeline": {"id": "target-pipeline", "nodes": {"begin": {"type": "start"}}}}
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return path


def _baseline_session(tmp_path: Path, profile: str | None) -> tuple[Path, dict[str, Any]]:
    target_path = _write_target(tmp_path / ".artalized" / "pipelines")
    session_dir = tmp_path / ".artalized" / "improver" / "run-1"
    session_dir.mkdir(parents=True)
    session: dict[str, Any] = {
        "target_path": str(target_path),
        "baseline_pipeline_path": str(target_path),
        "target_hash": findings.content_hash(target_path),
        "exercises_hash": "sha256:exercises",
        "exercise_names": ["smoke"],
        "runs_per_variant": 1,
        "rulebook_path": str(tmp_path / "rulebook.md"),
        "workspace_root": "",
        "loop_state": {"iteration": 0, "cap": 1, "budget": 100.0, "spent": 0.0},
    }
    if profile is not None:
        session["target_binding_profile"] = profile
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
    return session_dir, session


def _baseline_step(
    monkeypatch, tmp_path: Path, session_dir: Path, measure: Callable[..., Any]
) -> int:
    input_file = tmp_path / f"input-{uuid.uuid4().hex}.json"
    input_file.write_text(json.dumps({"session_dir": str(session_dir)}), encoding="utf-8")
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(tmp_path / f"output-{uuid.uuid4().hex}.json"))
    monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", measure)
    monkeypatch.setattr(improver_pipeline.inventory_mod, "build_inventory", lambda *a, **k: {})
    return improver_pipeline.main(["baseline"])


def _run_baseline(
    monkeypatch, tmp_path: Path, session_dir: Path, seen_paths: list[str] | None = None
) -> list[str]:
    seen_profiles: list[str] = []

    def fake_measure(pipeline_path, exercises, runs, binding_profile, caller_workspace, **kwargs):
        seen_profiles.append(binding_profile)
        if seen_paths is not None:
            seen_paths.append(Path(pipeline_path).name)
        return [_Measurement(_measured_run(f"run-{len(seen_profiles)}"))]

    assert _baseline_step(monkeypatch, tmp_path, session_dir, fake_measure) == 0
    return seen_profiles


class TestValidate:
    def test_refuses_an_unknown_target_binding_profile(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()
        code, _ = harness.run(
            {"target_pipeline": "target-pipeline", "target_binding_profile": "bogus"},
            monkeypatch,
            tmp_path,
        )
        assert code != 0
        error = capsys.readouterr().err
        assert "target_binding_profile" in error and "bogus" in error

    @pytest.mark.parametrize("profile", ["", "default", "mock"])
    def test_persists_an_accepted_target_binding_profile(
        self, tmp_path, monkeypatch, profile
    ) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()
        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "target_binding_profile": profile},
            monkeypatch,
            tmp_path,
        )
        assert code == 0, outputs
        session = json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )
        assert session["target_binding_profile"] == profile


class TestBaselineMeasurement:
    def test_baseline_runs_on_the_session_profile(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _baseline_session(tmp_path, "default")
        assert _run_baseline(monkeypatch, tmp_path, session_dir) == ["default"]

    def test_a_mock_baseline_is_not_reused_for_a_default_session(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, _ = _baseline_session(tmp_path, "mock")
        assert _run_baseline(monkeypatch, tmp_path, session_dir) == ["mock"]

        session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        session["target_binding_profile"] = "default"
        (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
        assert _run_baseline(monkeypatch, tmp_path, session_dir) == ["default"]

        findings_doc = findings.load(findings.findings_path(session["target_path"]))
        recorded = [
            b["binding_profile"]
            for b in findings_doc["targets"][session["target_hash"]]["baselines"]
        ]
        assert recorded == ["mock", "default"]

    def test_a_cached_baseline_on_the_same_profile_is_reused(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _baseline_session(tmp_path, "default")
        assert _run_baseline(monkeypatch, tmp_path, session_dir) == ["default"]
        assert _run_baseline(monkeypatch, tmp_path, session_dir) == []


class TestBaselineCacheKey:
    def _doc_with_baseline(self, tmp_path: Path, **profile: str) -> tuple[dict[str, Any], str]:
        target_hash = findings.content_hash(_write_target(tmp_path))
        doc = findings.load(tmp_path / "target-pipeline.findings.yaml")
        findings.record_baseline(
            doc,
            target_hash,
            baseline_hash="sha256:b",
            exercises_hash="sha256:e",
            runs_per_variant=1,
            runs=[_measured_run("r")],
            **profile,
        )
        return doc, target_hash

    def test_cache_hit_requires_a_matching_profile(self, tmp_path) -> None:
        doc, target_hash = self._doc_with_baseline(tmp_path, binding_profile="mock")
        lookup = {"baseline_hash": "sha256:b", "exercises_hash": "sha256:e", "runs_per_variant": 1}
        assert (
            findings.cached_baseline(doc, target_hash, binding_profile="mock", **lookup) is not None
        )
        assert (
            findings.cached_baseline(doc, target_hash, binding_profile="default", **lookup) is None
        )
        assert findings.cached_baseline(doc, target_hash, binding_profile="", **lookup) is None

    def test_a_legacy_record_without_a_profile_matches_only_blank(self, tmp_path) -> None:
        doc, target_hash = self._doc_with_baseline(tmp_path)
        del doc["targets"][target_hash]["baselines"][0]["binding_profile"]
        lookup = {"baseline_hash": "sha256:b", "exercises_hash": "sha256:e", "runs_per_variant": 1}
        assert findings.cached_baseline(doc, target_hash, binding_profile="", **lookup) is not None
        assert (
            findings.cached_baseline(doc, target_hash, binding_profile="default", **lookup) is None
        )


def test_pipeline_wires_the_input_into_validate() -> None:
    doc = yaml.safe_load(_PIPELINE_PATH.read_text(encoding="utf-8"))["pipeline"]
    assert doc["inputs"]["target_binding_profile"]["default"] == ""
    assert (
        doc["nodes"]["validate"]["input"]["target_binding_profile"]
        == "${pipeline.target_binding_profile}"
    )


def _separate_baseline_session(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    session_dir, session = _baseline_session(tmp_path, None)
    baseline_path = Path(session["target_path"]).with_name("other-baseline.yaml")
    baseline_path.write_text("pipeline: {id: other-baseline}\n", encoding="utf-8")
    session["baseline_pipeline_path"] = str(baseline_path)
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
    return session_dir, session


class TestUnmodifiedTargetMeasurement:
    """A separate baseline pipeline leaves the target itself unmeasured unless it is measured too."""

    def test_the_target_is_measured_once_beside_a_separate_baseline(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, session = _separate_baseline_session(tmp_path)
        paths: list[str] = []
        _run_baseline(monkeypatch, tmp_path, session_dir, paths)
        assert paths == ["other-baseline.yaml", "target-pipeline.yaml"]

        doc = findings.load(findings.findings_path(session["target_path"]))
        section = doc["targets"][session["target_hash"]]
        assert len(section["baselines"]) == 1
        assert len(section["target_measurements"]) == 1

        paths.clear()
        _run_baseline(monkeypatch, tmp_path, session_dir, paths)
        assert paths == []

    def test_the_first_change_is_compared_with_the_target_itself(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, session = _separate_baseline_session(tmp_path)

        def measure(pipeline_path, *_args, **_kwargs):
            run = _measured_run(Path(pipeline_path).stem)
            is_target = Path(pipeline_path).name == "target-pipeline.yaml"
            return [
                _Measurement(
                    run | {"passed": not is_target, "failed_checks": ["changelog"] * is_target}
                )
            ]

        assert _baseline_step(monkeypatch, tmp_path, session_dir, measure) == 0

        state = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        reference = json.loads(Path(state["current_reference_path"]).read_text(encoding="utf-8"))
        assert [run["run_id"] for run in reference] == ["target-pipeline"]
        assert state["current_reference_pipeline_path"] == session["target_path"]
        assert state["last_failed_checks"] == ["changelog"]

    def test_a_refused_target_measurement_leaves_the_session_running(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, session = _separate_baseline_session(tmp_path)
        _run_baseline(monkeypatch, tmp_path, session_dir)
        findings_path = findings.findings_path(session["target_path"])
        doc = findings.load(findings_path)
        section = doc["targets"][session["target_hash"]]
        section["target_measurements"] = []
        entry = {"kind": "target", "iteration": 0, "tokens": 500}
        section["sessions"] = [
            {
                "session": "earlier",
                "exercises_hash": "sha256:exercises",
                "runs_per_variant": 1,
                "recorded_at": "2026-01-01",
                "attempt_ledger": [entry],
            }
        ]
        findings.save(findings_path, doc)
        (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
        paths: list[str] = []
        _run_baseline(monkeypatch, tmp_path, session_dir, paths)
        assert paths == []
        state = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        assert "budget_refusal" not in state
        assert "500 projected" in state["target_not_measured"]

    def test_a_failed_target_measurement_leaves_the_session_running(
        self, tmp_path, monkeypatch
    ) -> None:
        session_dir, session = _separate_baseline_session(tmp_path)
        attempt = {"run_id": "t", "status": "timeout", "tokens": 7}

        def measure(pipeline_path, *_args, **_kwargs):
            if Path(pipeline_path).name == "target-pipeline.yaml":
                raise improver_pipeline.measure_mod.MeasurementError("run timed out", [attempt])
            return [_Measurement(_measured_run("b"))]

        code = _baseline_step(monkeypatch, tmp_path, session_dir, measure)
        assert code == 0
        state = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        assert "run timed out" in state["target_not_measured"]
        assert state["loop_state"]["spent"] == 17
        assert [entry["tokens"] for entry in state["attempt_ledger"]] == [10, 7]
        doc = findings.load(findings.findings_path(session["target_path"]))
        assert "target_measurements" not in doc["targets"][session["target_hash"]]

    def test_an_isolation_breach_still_fails_the_step(self, tmp_path, monkeypatch) -> None:
        session_dir, _ = _separate_baseline_session(tmp_path)
        breach = improver_pipeline.measure_mod.IsolationBreached

        def measure(pipeline_path, *_args, **_kwargs):
            if Path(pipeline_path).name == "target-pipeline.yaml":
                raise breach("caller workspace changed")
            return [_Measurement(_measured_run("b"))]

        with pytest.raises(breach):
            _baseline_step(monkeypatch, tmp_path, session_dir, measure)
