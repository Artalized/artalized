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

"""REQ-PLATFORM-068 AC-3: approval of a pack target never writes the installed pack copy."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_backport as backport_mod  # noqa: E402
import improver_findings as findings_mod  # noqa: E402
import improver_pipeline  # noqa: E402

_PACK = "targetpack"
_PIPELINE_ID = "pack-target"
_HANDLER = "fake-pack:fake-backport"
_RUN_ID = "run-apply-1"


def _pipeline_document(*, provenance: bool, description: str) -> dict:
    pipeline: dict = {
        "id": _PIPELINE_ID,
        "description": description,
        "nodes": {"begin": {"type": "start", "run_lane": "main"}},
    }
    if provenance:
        pipeline["provenance"] = {
            "generator": "some-generator",
            "sources": ["sources/a"],
            "backport_handler": _HANDLER,
        }
    return {"pipeline": pipeline}


def _digest_tree(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


class _Session:
    """An approved-pending improver session against an installed pack pipeline."""

    def __init__(self, workspace: Path, *, provenance: bool, pack: str | None = _PACK) -> None:
        self.workspace = workspace
        self.pack_root = workspace / ".artalized" / "packs" / _PACK
        pipelines = self.pack_root / "pipelines"
        pipelines.mkdir(parents=True)
        (self.pack_root / "manifest.json").write_text(json.dumps({"name": _PACK}))
        self.target_path = pipelines / f"{_PIPELINE_ID}.yaml"
        self.target_path.write_text(
            yaml.safe_dump(
                _pipeline_document(provenance=provenance, description="before"), sort_keys=False
            )
        )
        self.session_dir = workspace / ".artalized" / "improver" / "sessions" / _RUN_ID
        scratch_dir = self.session_dir / "scratch"
        scratch_dir.mkdir(parents=True)
        self.scratch_path = scratch_dir / self.target_path.name
        self.scratch_path.write_text(
            yaml.safe_dump(
                _pipeline_document(provenance=provenance, description="after"), sort_keys=False
            )
        )
        session = {
            "target_pipeline_id": _PIPELINE_ID,
            "target_pack": pack,
            "target_path": str(self.target_path),
            "scratch_path": str(self.scratch_path),
            "target_hash": findings_mod.content_hash(self.target_path),
            "run_id": _RUN_ID,
            "stop_reason": "iteration cap",
            "review": "pending",
            "workspace_root": str(workspace),
            "hypotheses": [],
        }
        (self.session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")

    def run(self, step: str, monkeypatch, tmp_path: Path) -> dict:
        input_file = tmp_path / f"{step}-input.json"
        output_file = tmp_path / f"{step}-output.json"
        input_file.write_text(json.dumps({"session_dir": str(self.session_dir)}), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(self.workspace))
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        assert improver_pipeline.main([step]) == 0
        return json.loads(output_file.read_text(encoding="utf-8"))

    def findings_beside_installed(self) -> list[Path]:
        return sorted(self.pack_root.rglob("*.findings.yaml"))

    def findings_file(self) -> Path:
        return (
            self.workspace
            / ".artalized"
            / "improver"
            / "findings"
            / _PACK
            / f"{_PIPELINE_ID}.findings.yaml"
        )


@pytest.fixture
def backport_calls(monkeypatch) -> list[dict]:
    calls: list[dict] = []

    def fake_backport(workspace, provenance, *, before_text, improved_text, label, findings_entry):
        calls.append(
            {
                "provenance": provenance,
                "before_text": before_text,
                "improved_text": improved_text,
                "label": label,
                "findings_entry": findings_entry,
            }
        )
        return {
            "generator": provenance.get("generator"),
            "backport_handler": provenance.get("backport_handler"),
            "status": fake_backport.status,
            "regeneration": "match",
            "overlay": "",
            "source_changes": "",
            "upstream_reference": "",
            "fragment_format_gap": False,
            "reason": "",
        }

    fake_backport.status = backport_mod.STATUS_BACKPORTED
    monkeypatch.setattr(improver_pipeline.backport_mod, "backport", fake_backport)
    monkeypatch.fake_backport = fake_backport  # type: ignore[attr-defined]
    return calls


class TestPackTargetWithProvenance:
    def test_apply_backports_the_installed_to_scratch_diff_and_leaves_the_pack_untouched(
        self, tmp_path, monkeypatch, backport_calls
    ):
        session = _Session(tmp_path / "ws", provenance=True)
        before = _digest_tree(session.pack_root)

        outputs = session.run("apply", monkeypatch, tmp_path)

        assert outputs == {"applied": "true"}
        assert len(backport_calls) == 1
        assert "description: before" in backport_calls[0]["before_text"]
        assert "description: after" in backport_calls[0]["improved_text"]
        assert backport_calls[0]["provenance"]["backport_handler"] == _HANDLER
        assert _digest_tree(session.pack_root) == before

    def test_the_findings_entry_names_the_session_being_backported(
        self, tmp_path, monkeypatch, backport_calls
    ):
        session = _Session(tmp_path / "ws", provenance=True)

        session.run("apply", monkeypatch, tmp_path)

        assert backport_calls[0]["findings_entry"]["session"] == _RUN_ID

    def test_findings_live_outside_the_installed_pack(self, tmp_path, monkeypatch, backport_calls):
        session = _Session(tmp_path / "ws", provenance=True)

        session.run("apply", monkeypatch, tmp_path)

        assert session.findings_beside_installed() == []
        findings = findings_mod.load(session.findings_file())
        target_section = next(iter(findings["targets"].values()))
        assert target_section["backports"][0]["status"] == backport_mod.STATUS_BACKPORTED
        assert target_section["sessions"][0]["review"] == "approved"

    @pytest.mark.parametrize(
        ("status", "applied"),
        [
            (backport_mod.STATUS_BACKPORTED, "true"),
            (backport_mod.STATUS_OVERLAY_ONLY, "true"),
            (backport_mod.STATUS_INEXPRESSIBLE, "false"),
            ("failed", "false"),
        ],
    )
    def test_applied_reflects_whether_the_change_was_carried(
        self, status, applied, tmp_path, monkeypatch, backport_calls
    ):
        monkeypatch.fake_backport.status = status  # type: ignore[attr-defined]
        session = _Session(tmp_path / "ws", provenance=True)

        assert session.run("apply", monkeypatch, tmp_path) == {"applied": applied}

    def test_report_names_the_backport_handler_and_findings_path(self, tmp_path, monkeypatch):
        session = _Session(tmp_path / "ws", provenance=True)

        report = session.run("report", monkeypatch, tmp_path)["report"]

        assert f"routed to backport handler {_HANDLER}" in report
        assert str(session.findings_file()) in report
        assert session.findings_beside_installed() == []


class TestPackTargetWithoutProvenance:
    def test_apply_records_the_diff_as_not_applied(self, tmp_path, monkeypatch, backport_calls):
        session = _Session(tmp_path / "ws", provenance=False)
        before = _digest_tree(session.pack_root)

        outputs = session.run("apply", monkeypatch, tmp_path)

        assert outputs == {"applied": "false"}
        assert backport_calls == []
        assert _digest_tree(session.pack_root) == before
        findings = findings_mod.load(session.findings_file())
        record = next(iter(findings["targets"].values()))["not_applied"][0]
        assert record["reason"] == "no generator or backport route"
        assert "-  description: before" in record["diff"]
        assert "+  description: after" in record["diff"]

    def test_apply_prints_the_diff(self, tmp_path, monkeypatch, capsys):
        session = _Session(tmp_path / "ws", provenance=False)

        session.run("apply", monkeypatch, tmp_path)

        assert "+  description: after" in capsys.readouterr().out

    def test_report_says_not_applied_and_names_the_findings_file(self, tmp_path, monkeypatch):
        session = _Session(tmp_path / "ws", provenance=False)

        report = session.run("report", monkeypatch, tmp_path)["report"]

        assert "not applied: no generator or backport route" in report
        assert str(session.findings_file()) in report
        assert session.findings_beside_installed() == []


class TestBareTargetRegression:
    def test_report_adds_no_apply_routing_section(self, tmp_path, monkeypatch):
        session = _Session(tmp_path / "ws", provenance=False, pack=None)

        report = session.run("report", monkeypatch, tmp_path)["report"]

        assert "Applying approval" not in report
        assert (session.target_path.parent / f"{_PIPELINE_ID}.findings.yaml").is_file()


class TestPackTargetThatKeptNothing:
    def test_apply_records_the_approval_without_a_backport_attempt(
        self, tmp_path, monkeypatch, backport_calls
    ):
        session = _Session(tmp_path / "ws", provenance=True)
        session.scratch_path.write_text(
            session.target_path.read_text(encoding="utf-8"), encoding="utf-8"
        )

        outputs = session.run("apply", monkeypatch, tmp_path)

        assert outputs == {"applied": "false"}
        assert backport_calls == []
        target_section = next(iter(findings_mod.load(session.findings_file())["targets"].values()))
        assert "backports" not in target_section
        assert "not_applied" not in target_section
        assert target_section["sessions"][0]["review"] == "approved"
