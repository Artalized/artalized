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

"""REQ-SERVER-039 AC-007: the server's variable store stores large inputs by reference."""

import sqlite3
from pathlib import Path

from artalized_pipeline.history_blobs import blob_digest_of, blobs_total_bytes
from artalized_server.store import SQLiteStateStore


def test_server_variable_store_blobs_large_node_input(tmp_path: Path, monkeypatch) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nhistory_blob_threshold_bytes = 100\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    store = SQLiteStateStore(tmp_path / "state.db")
    store.open()
    store.set_variable("run1", "nodes.a.input", "big", "q" * 400, "string")
    store.set_variables("run1", "nodes.b.output", [("big", "r" * 400, "string")])

    conn = sqlite3.connect(tmp_path / "state.db")
    stored = [row[0] for row in conn.execute("SELECT value FROM run_variables ORDER BY scope")]
    conn.close()
    assert all(blob_digest_of(value) is not None for value in stored)
    assert store.get_variable("run1", "nodes.a.input", "big") == "q" * 400
    assert store.list_variables("run1", "nodes.b.output") == {"big": "r" * 400}
    assert blobs_total_bytes(tmp_path / "blobs") == 800
