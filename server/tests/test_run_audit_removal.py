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

"""REQ-PIPELINE-152 AC-005: the per-run audit writers are gone, its recorded history stays.

The trigger refusal itself is covered in `test_api.py`
(`test_trigger_pipeline_carrying_an_audit_key_is_refused_and_creates_no_run`).
"""

from __future__ import annotations

import inspect
from pathlib import Path

from artalized_server import api as api_module
from artalized_server import core as core_module
from artalized_server import run_audit
from artalized_server.run_monitor import RunMonitorStore
from tests.legacy_audit_rows import get_run_audit, upsert_run_audit


def test_no_per_run_audit_service_or_launch_path_remains() -> None:
    assert not hasattr(run_audit, "RunAuditService")
    assert not hasattr(run_audit, "audit_items_file")
    assert not hasattr(api_module, "_resolve_audit_option")


def test_the_server_core_wires_no_run_audit_listener_or_resume() -> None:
    source = inspect.getsource(core_module)

    assert "RunAuditService" not in source
    assert "_run_audit" not in source
    assert "_deep_audit.resume" in source


def test_the_store_keeps_no_writer_that_schedules_or_marks_a_per_run_audit() -> None:
    assert not hasattr(RunMonitorStore, "list_unaudited_terminal_run_ids")
    assert not hasattr(RunMonitorStore, "set_run_audit_option")
    assert not hasattr(RunMonitorStore, "upsert_run_audit")
    assert not hasattr(RunMonitorStore, "insert_audit_verdict")


def test_recorded_audit_history_stays_readable(tmp_path: Path) -> None:
    store = RunMonitorStore(tmp_path / "state.db")
    branch = store.get_or_create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", "snap-1")
    upsert_run_audit(store, run["id"], "completed", scopes=["intent"], agent_sample=3)

    assert get_run_audit(store, run["id"])["status"] == "completed"
    assert store.list_run_audit_states([run["id"]])[run["id"]]["status"] == "completed"
