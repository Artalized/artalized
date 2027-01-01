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
"""REQ-PLATFORM-062 task-02: administration classifier against a recorded run."""

from __future__ import annotations

import json
import sys
from pathlib import Path

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_admin as admin  # noqa: E402

_FIXTURE = Path(__file__).parent / "fixtures" / "improver_admin" / "recorded_run_chunks.json"


def _recorded():
    return json.loads(_FIXTURE.read_text(encoding="utf-8"))


def _calls(chunks):
    return [parsed for parsed in map(admin.parse_tool_chunk, chunks) if parsed is not None]


def test_each_recorded_call_is_classified_with_its_evidence():
    recorded = _recorded()
    calls = _calls(recorded["chunks"])
    assert len(calls) == len(recorded["expected"])
    for (name, tool_input), expected, result in zip(
        calls, recorded["expected"], admin.classify_calls(calls)
    ):
        assert name == expected["tool"]
        assert result["category"] == expected["category"], expected
        assert result["kind"] == ("task" if expected["category"] is None else "administration")
        assert result["evidence"]["tool"] == expected["tool"]
        assert (
            json.loads(result["evidence"]["input"]) == expected["input"]
            or len(result["evidence"]["input"]) == 200
        )


def test_administration_list_keeps_only_administration_with_counts():
    calls = _calls(_recorded()["chunks"])
    listing = admin.administration_list(admin.classify_calls(calls))
    assert len(listing["entries"]) == 8
    assert all(entry["kind"] == "administration" for entry in listing["entries"])
    assert listing["counts"]["cli_discovery"] == 2
    assert set(listing["counts"]) <= set(admin.CATEGORIES)


def test_parse_tool_chunk_ignores_results_and_prose():
    assert admin.parse_tool_chunk("[tool result] ok") is None
    assert admin.parse_tool_chunk("plain assistant text") is None
    assert admin.parse_tool_chunk('[tool] Read {"file_path": "a"}') == ("Read", {"file_path": "a"})
    assert admin.parse_tool_chunk("[tool] Bash") == ("Bash", None)


def test_worktree_rule_wins_over_generic_git_and_gh_pr_create_is_gh():
    assert (
        admin.classify_call("Bash", {"command": "git checkout -b feat"})["category"]
        == "worktree_branch"
    )
    assert admin.classify_call("Bash", "gh pr create --draft")["category"] == "gh"
    assert admin.classify_call("Bash", {"command": "digit foo"})["kind"] == "task"
    assert admin.classify_call("read_input", None)["category"] == "input_reading"


def _category(tool_name, tool_input):
    return admin.classify_call(tool_name, tool_input)["category"]


def test_progress_and_state_rules_name_conventions_not_a_framework():
    assert _category("Bash", {"command": "wf progress mark-complete REQ-X task-01"}) == "progress"
    assert _category("Bash", {"command": ".venv/bin/wf progress show"}) == "progress"
    assert _category("Bash", {"command": "echo making progress now"}) is None
    assert _category("Edit", {"file_path": "a.py", "new_string": "show progress bar"}) is None
    assert _category("Read", {"file_path": "/w/.wf/state/run.json"}) == "feedback_state"
    assert _category("Bash", {"command": "cat .wf/state/run.json"}) == "feedback_state"
    assert _category("Bash", {"command": "cat pkg.mod/state"}) is None
