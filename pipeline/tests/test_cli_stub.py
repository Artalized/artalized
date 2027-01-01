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

"""CLI-level tests for `artalized-engine stub-run` / `stub-coverage-generate`.

REQ-PIPELINE-071 AC-007: the mode is reachable from the CLI on the same
terms as the server API -- these tests drive the real `main()` entry point
end to end against a real (fast, stubbed) pipeline run, not a mocked one.
"""

import json

import pytest

import tests._helpers as h
from artalized_pipeline.cli import main

_minimal_pipeline = h.minimal_pipeline
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline


def _write_logic_pipeline(tmp_path):
    _write_model_mapping(tmp_path)
    return _write_pipeline(
        tmp_path,
        _minimal_pipeline(
            {
                "gate": {
                    "type": "agent_router",
                    "contract": "noop:pass",
                    "input": {"raw_text": "choose"},
                    "additional_context": "choose a branch",
                },
                "left": {
                    "type": "script",
                    "script": "echo left",
                    "input": {"upstream_output": "${nodes.gate.approve}"},
                },
                "right": {
                    "type": "script",
                    "script": "echo right",
                    "input": {"upstream_output": "${nodes.gate.reject}"},
                },
            }
        ),
    )


class TestStubRunCommand:
    def test_missing_pipeline_exits_non_zero(self, tmp_path, monkeypatch):
        monkeypatch.setattr(
            "sys.argv",
            ["artalized-engine", "stub-run", str(tmp_path / "nonexistent.yaml")],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0

    def test_missing_workspace_exits_non_zero(self, tmp_path, monkeypatch):
        pipeline_path = _write_logic_pipeline(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path / "nonexistent-workspace"),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0

    def test_human_format_exits_zero_and_reports_both_paths(self, tmp_path, monkeypatch, capsys):
        pipeline_path = _write_logic_pipeline(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        out = capsys.readouterr().out
        assert "gate=approve" in out
        assert "gate=reject" in out
        assert "PASS" in out

    def test_json_format_is_valid_and_matches_report_shape(self, tmp_path, monkeypatch, capsys):
        pipeline_path = _write_logic_pipeline(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--format",
                "json",
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["ok"] is True
        assert payload["path_count"] == 2
        assert {p["path_id"] for p in payload["paths"]} == {"gate=approve", "gate=reject"}

    def test_invalid_pipeline_reports_startup_error_and_exits_non_zero(
        self, tmp_path, monkeypatch, capsys
    ):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.b.output}"},
                    }
                }
            ),
        )
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0
        assert "stub-run" in capsys.readouterr().err


class TestStubCoverageGenerateCommand:
    def test_writes_artifact_beside_the_pipeline(self, tmp_path, monkeypatch, capsys):
        pipeline_path = _write_logic_pipeline(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-coverage-generate",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        artifact_path = pipeline_path.parent / f"{pipeline_path.stem}.stub-coverage.json"
        assert artifact_path.is_file()
        content = json.loads(artifact_path.read_text())
        assert set(content["paths"]) == {"gate=approve", "gate=reject"}
        out = capsys.readouterr().out
        assert "added" in out

    def test_json_format_reports_findings(self, tmp_path, monkeypatch, capsys):
        pipeline_path = _write_logic_pipeline(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-coverage-generate",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--format",
                "json",
            ],
        )
        with pytest.raises(SystemExit):
            main()
        payload = json.loads(capsys.readouterr().out)
        assert len(payload["findings"]) == 2
        assert all(f["kind"] == "added" for f in payload["findings"])

    def test_missing_pipeline_exits_non_zero(self, tmp_path, monkeypatch):
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "stub-coverage-generate",
                str(tmp_path / "nonexistent.yaml"),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code != 0
