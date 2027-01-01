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
"""Tests for the pipeline-edit helpers shared by the improver and the fix helper."""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-edit-common"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import pipeline_edit_common as common  # noqa: E402


def _write_pipeline(workspace: Path, *, valid: bool = True) -> Path:
    config = {
        "pipeline": {
            "id": "edit-common-target",
            "pack": "artalized/reference",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "work": {
                    "type": "script",
                    "script": "echo hi",
                    "outputs": {"output": "stdout"},
                    "label": "Work",
                },
            },
        }
    }
    path = workspace / ".artalized" / "pipelines" / "edit-common-target.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return path


def test_text_diff_matches_path_diff(tmp_path):
    before = tmp_path / "before.yaml"
    after = tmp_path / "after.yaml"
    before.write_text("a: 1\nb: 2\n", encoding="utf-8")
    after.write_text("a: 1\nb: 3\n", encoding="utf-8")

    from_paths = common.unified_diff_text(before, after, fromfile="x", tofile="y")
    from_text = common.unified_diff_from_text(
        before.read_text(encoding="utf-8"),
        after.read_text(encoding="utf-8"),
        fromfile="x",
        tofile="y",
    )

    assert from_text == from_paths
    assert "-b: 2" in from_text and "+b: 3" in from_text


def test_text_diff_of_identical_content_is_empty():
    assert common.unified_diff_from_text("a\n", "a\n", fromfile="x", tofile="y") == ""


def test_revalidate_accepts_a_valid_pipeline(tmp_path):
    ok, report = common.revalidate_pipeline(_write_pipeline(tmp_path), tmp_path)

    assert ok, report


def test_revalidate_reports_failure_for_a_broken_pipeline(tmp_path):
    path = _write_pipeline(tmp_path)
    path.write_text("pipeline: [unterminated\n", encoding="utf-8")

    ok, report = common.revalidate_pipeline(path, tmp_path)

    assert not ok
    assert report
