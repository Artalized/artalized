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
"""REQ-CLI-037: a gate turn stores a recommended default, checked against its offered set."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path
from unittest.mock import patch

from artalized_pipeline.gate_recommendation import check_recommended
from artalized_pipeline.runner import _handle_dialog_pause

_CHOICES = ["approve", "reject"]


def test_value_in_choices_is_kept_with_its_reason():
    assert check_recommended("approve", "tests pass", _CHOICES, None, "gate") == (
        "approve",
        "tests pass",
        None,
    )


def test_value_outside_choices_is_dropped_with_a_warning_naming_the_set():
    value, reason, warning = check_recommended("maybe", "why", _CHOICES, None, "gate")
    assert (value, reason) == (None, None)
    assert warning is not None and "gate" in warning and "maybe" in warning
    assert "approve, reject" in warning


def test_choice_block_option_values_form_the_closed_set():
    blocks = [{"type": "choice", "options": [{"value": "go", "label": "Go"}, "stop"]}]
    assert check_recommended("go", None, None, blocks, "gate")[0] == "go"
    assert check_recommended("nope", None, None, blocks, "gate")[2] is not None


def test_free_text_turn_accepts_any_value_and_absent_stores_nothing():
    assert check_recommended("anything", None, None, None, "gate") == ("anything", None, None)
    assert check_recommended(None, "orphan reason", _CHOICES, None, "gate") == (None, None, None)


def _make_db(tmp_path: Path) -> Path:
    db = tmp_path / "state.db"
    conn = sqlite3.connect(str(db))
    conn.execute(
        "CREATE TABLE hitl_items (id TEXT, pipeline_id TEXT, content TEXT, status TEXT,"
        " response TEXT, created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
        " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT,"
        " reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
    )
    conn.execute("CREATE TABLE node_runs (id TEXT, status TEXT)")
    conn.execute("CREATE TABLE pipelines (id TEXT, workspace_path TEXT)")
    conn.execute("CREATE TABLE runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)")
    conn.execute("INSERT INTO pipelines VALUES (?, ?)", ("pipe-1", str(tmp_path.resolve())))
    conn.execute("INSERT INTO node_runs VALUES (?, ?)", ("nr-1", "running"))
    conn.commit()
    conn.close()
    return db


def _run_one_turn(tmp_path: Path, request: dict, answers: list[str]) -> list[tuple]:
    """Run the pause cycle, answering each opened turn in order; return the rows written."""
    db = _make_db(tmp_path)

    async def scenario() -> None:
        task = asyncio.create_task(
            _handle_dialog_pause(
                dialog_dir=tmp_path,
                request_data=request,
                node_id="gate",
                run_id="run-1",
                node_run_id="nr-1",
                db_path=db,
                workspace_root=tmp_path,
            )
        )
        for turn, answer in enumerate(answers):
            while True:
                conn = sqlite3.connect(str(db))
                count = conn.execute("SELECT COUNT(*) FROM hitl_items").fetchone()[0]
                conn.close()
                if count > turn:
                    break
                await asyncio.sleep(0.01)
            conn = sqlite3.connect(str(db))
            conn.execute(
                "UPDATE hitl_items SET status = 'resolved', response = ? WHERE turn_index = ?",
                (answer, turn),
            )
            conn.commit()
            conn.close()
        await asyncio.wait_for(task, timeout=10)

    with patch("artalized_pipeline.runner._DIALOG_ITEM_POLL_INTERVAL", 0.01):
        asyncio.run(scenario())
    conn = sqlite3.connect(str(db))
    rows = conn.execute(
        "SELECT recommended, recommended_reason FROM hitl_items ORDER BY turn_index"
    ).fetchall()
    conn.close()
    return rows


def test_script_writer_stores_recommendation_on_every_turn_including_reprompt(tmp_path):
    request = {
        "prompt": "Ship?",
        "type": "choice",
        "choices": _CHOICES,
        "recommended": "approve",
        "recommended_reason": "green build",
    }
    rows = _run_one_turn(tmp_path, request, ["bogus", "approve"])
    assert rows == [("approve", "green build")] * 2


def test_script_writer_drops_a_value_outside_the_choices_and_warns(tmp_path, capsys):
    request = {"prompt": "Ship?", "type": "choice", "choices": _CHOICES, "recommended": "maybe"}
    rows = _run_one_turn(tmp_path, request, ["approve"])
    assert rows == [(None, None)]
    assert "maybe" in capsys.readouterr().err


def test_script_writer_without_a_recommendation_stores_nulls(tmp_path):
    rows = _run_one_turn(tmp_path, {"prompt": "Go?", "type": "text"}, ["ok"])
    assert rows == [(None, None)]
